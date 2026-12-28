"""M2-PUB-1's read SQL against the migration-built publication-review schema (``pub_review_ingest_20261108``).

So schema drift before R fails CI rather than the look. Runs on the throwaway CI database (``GRID_TEST_DB_URL``) in a
fresh schema; with ``REQUIRE_M2_PG=1`` (the CI contract step) a skip is a failure. Every row is a made-up fixture.
"""

from __future__ import annotations

import importlib
import json
import os
from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, make_url, text

from analysis import m2_pub_1 as P

pytestmark = pytest.mark.xdist_group("postgres")

MIGRATION = importlib.import_module("migrations.versions.pub_review_ingest_20261108")
_REQUIRE_ENV = "REQUIRE_M2_PG"
DAY = date(2027, 1, 4)
SHA = "a" * 64


@pytest.fixture()
def db():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        if os.environ.get(_REQUIRE_ENV) == "1":
            pytest.fail(f"GRID_TEST_DB_URL is required for the M2 PostgreSQL contract ({_REQUIRE_ENV}=1)")
        pytest.skip("GRID_TEST_DB_URL is required for the M2 read-SQL proof")
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("the M2 read-SQL proof requires a local disposable test database")
    schema = f"m2_pub_read_{uuid4().hex[:12]}"
    admin = create_engine(url)
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        from alembic.migration import MigrationContext
        from alembic.operations import Operations
        with engine.begin() as conn:
            real_op = MIGRATION.op
            MIGRATION.op = Operations(MigrationContext.configure(conn))
            try:
                MIGRATION.upgrade()
            finally:
                MIGRATION.op = real_op
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        admin.dispose()


_RUN = text("INSERT INTO publication_review_runs (publication_day, review_sha256, packet_sha256, schema_version, "
            "grader, graded_at, accepted_rows, rejected_rows, supersedes_run_id) VALUES (:day, :rs, :ps, 'v1', "
            "CAST(:grader AS jsonb), :graded, 1, 0, :sup) RETURNING id")
_CLAIM = text("INSERT INTO publication_claim_verdicts (run_id, publication_day, channel, publication_id, source_row_id, "
              "publication_sha256, stated_at, claim_span, claim_sha256, claim_type, instrument, horizon_end, verdict, "
              "evidence, thesis_direction, actual_direction, root_cause) VALUES (:run, :day, 'thesis_snapshots', "
              ":pub, 1, :ps, :stated, 'SPY up', :cs, 'direction', 'SPY', :h, :v, CAST(:ev AS jsonb), 'bullish', "
              "'bullish', NULL) RETURNING id")


def _seed(engine) -> dict[str, int]:
    graded = datetime(2027, 1, 10, 11, 35, tzinfo=UTC)
    ev = json.dumps([{"source": "grader", "observed": "+1.200% 2027-01-04 -> 2027-01-07; band ±0.5%"}])
    with engine.begin() as conn:
        old = conn.execute(_RUN, {"day": DAY, "rs": "1" * 64, "ps": SHA, "grader": json.dumps({"extraction_models": ["m"]}),
                                  "graded": graded, "sup": None}).scalar_one()
        head = conn.execute(_RUN, {"day": DAY, "rs": "2" * 64, "ps": SHA, "grader": json.dumps({"extraction_models": ["m"]}),
                                   "graded": graded + timedelta(hours=1), "sup": old}).scalar_one()
        common = {"day": DAY, "ps": SHA, "stated": datetime(2027, 1, 4, 14, tzinfo=UTC),
                  "h": datetime(2027, 1, 7, 21, tzinfo=UTC), "ev": ev}
        conn.execute(_CLAIM, {**common, "run": old, "pub": "thesis_snapshots:1", "cs": "3" * 64, "v": "refuted"})
        claim = conn.execute(_CLAIM, {**common, "run": head, "pub": "thesis_snapshots:1", "cs": "4" * 64,
                                      "v": "confirmed"}).scalar_one()
    return {"old": old, "head": head, "claim": claim}


def test_witness_and_registered_read_run_on_the_real_schema(db, monkeypatch) -> None:
    ids = _seed(db)
    witness_runs, witness_at = P.witness_read(db)                   # now is before the registered R
    assert sorted(r.run_id for r in witness_runs) == [ids["old"], ids["head"]]
    assert witness_runs[1].grader == {"extraction_models": ["m"]} and witness_runs[1].supersedes_run_id == ids["old"]
    assert witness_at.tzinfo is not None

    # the registered read needs a snapshot at or after R: move R to just after the witness, for this proof only
    monkeypatch.setattr(P, "R", witness_at + timedelta(microseconds=1))
    head = next(r for r in witness_runs if r.run_id == ids["head"])
    receipts = {DAY: P.DayReceipts(True, {"state": "WRITTEN", "ingest_confirmation": {
        "run_id": head.run_id, "review_sha256": head.review_sha256}})}
    order = []
    sel, frozen, manifest, outcomes = P.read_at_r(db, witness_runs=witness_runs, witness_at=witness_at,
                                                  receipts=receipts, write_frozen=order.append)
    assert sel.heads[DAY].run_id == ids["head"] and [c.row_id for c in frozen] == [ids["claim"]]
    assert order == [manifest] and set(outcomes) == {ids["claim"]}
    got = outcomes[ids["claim"]]
    assert got.verdict == "confirmed" and P.recorded_move_pct(got.evidence) == pytest.approx(1.2)
    rows = P.derive_rows(sel, frozen, outcomes)
    # R was moved to today for this proof, before the 2027 horizon, so the row is still PENDING at that R
    assert rows[0].state == "PENDING" and rows[0].ident.horizon_end.tzinfo is not None


def test_the_reads_are_read_only(db) -> None:
    with P.readonly_rr(db).connect() as conn:
        assert conn.execute(text("SELECT current_setting('transaction_read_only')")).scalar_one() == "on"
        assert conn.execute(text("SELECT current_setting('transaction_isolation')")).scalar_one() == "repeatable read"
