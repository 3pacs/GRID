"""Real-PostgreSQL proof for migrations/versions/gateway_decision_rec_20261211.py (GRID #1422).

Runs in a throwaway schema (random name, dropped afterwards) on
``GRID_TEST_DB_URL``; CI runs it in its own step with
``REQUIRE_GATEWAY_RECORD_PG=1``, so a missing database fails instead of
skipping. Proves, against a real database:

* upgrade creates the table; a decision made by the real gateway stack
  (the #1352 witness's offline composition) is written through the real
  writer and read back byte-equal as JSON, and its replay matches both
  stored verdicts;
* UPDATE, DELETE and TRUNCATE are refused (insert-only), so a stored
  decision cannot be changed;
* the same record written twice is one row with one id;
* the typed-column checks refuse an unknown verdict, a timezone status that
  disagrees with ``decision_as_of``, a malformed hash, and a ticket that is
  both issued and not attempted;
* the grid role is granted SELECT and INSERT; where another role owns the
  table it holds no UPDATE, DELETE or TRUNCATE either (an owner or a
  superuser holds every privilege, so there insert-only rests on the
  triggers alone);
* the grant gives ``grid`` SELECT and INSERT only, read from the table's
  ACL with the migration run as a separate owner role (so neither
  ownership nor superuser status masks the grant);
* the replay reports the stored hash even where JSONB rewrites a number;
* downgrade on an empty table drops it, and refuses while rows exist;
* ``recorded_at`` is the insert statement's clock (``clock_timestamp()``),
  not the transaction start (``now()``).
"""

from __future__ import annotations

import importlib
import json
import os
from typing import Any, Iterator
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError

from intelligence import decision_gateway as dg
from intelligence import gateway_decision_record as gdr
from tests import test_1352_option_b_release_witness as witness

_MIGRATION = "migrations.versions.gateway_decision_rec_20261211"

# The witness's gateway composition stubs every data read; its network guard
# fixture is not used here, because this test connects to PostgreSQL.


@pytest.fixture()
def scratch() -> Iterator[Engine]:
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        if os.environ.get("REQUIRE_GATEWAY_RECORD_PG") == "1":
            pytest.fail("GRID_TEST_DB_URL is required for the gateway decision record PostgreSQL proof")
        pytest.skip("GRID_TEST_DB_URL is not configured")
    admin = create_engine(url, pool_pre_ping=True)
    schema = f"gdr_{uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url.update_query_dict({"options": f"-csearch_path={schema}"}))
    try:
        _run(engine, "upgrade")
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        admin.dispose()


def _run(engine: Engine, fn_name: str, *, role: str | None = None) -> None:
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    migration = importlib.import_module(_MIGRATION)
    with engine.connect() as conn:
        trans = conn.begin()
        if role is not None:
            conn.execute(text(f'SET LOCAL ROLE "{role}"'))  # test-only role name, generated here
        try:
            real_op = migration.op
            migration.op = Operations(MigrationContext.configure(conn))
            try:
                getattr(migration, fn_name)()
            finally:
                migration.op = real_op
            trans.commit()
        except Exception:
            trans.rollback()
            raise


def _decide(monkeypatch: pytest.MonkeyPatch, engine: Engine, *, receipts: bool) -> dg.DecisionResponse:
    """A real offline gateway decision whose record goes to ``engine``."""
    real_persist = gdr.persist_decision_record
    monkeypatch.setattr(gdr, "persist_decision_record", lambda _e, record: real_persist(engine, record))
    return witness._gateway(receipts=receipts)


def _refused(engine: Engine, sql: str, params: dict[str, Any] | None = None) -> str:
    with pytest.raises(DBAPIError) as info:
        with engine.begin() as conn:
            conn.execute(text(sql), params or {})
    return str(info.value)


@pytest.mark.parametrize("receipts", [False, True])
def test_a_real_decision_is_stored_read_back_and_replays(
    scratch: Engine, monkeypatch: pytest.MonkeyPatch, receipts: bool,
) -> None:
    resp = _decide(monkeypatch, scratch, receipts=receipts)
    assert resp.decision_record_error is None
    assert isinstance(resp.decision_record_id, int)

    stored = gdr.load_decision_record(scratch, resp.decision_record_id)
    assert stored is not None
    with scratch.connect() as conn:
        row = conn.execute(text(
            "SELECT ticker, unified_verdict, provenance_verdict, ticket_issued, decision_as_of, "
            "decision_clock_status, price_used, price_source, record_sha256, caller, schema_version "
            "FROM gateway_decision_records WHERE id = :id"
        ), {"id": resp.decision_record_id}).one()
    assert row.ticker == "NVDA"
    assert row.unified_verdict == resp.unified_verdict
    assert row.provenance_verdict == resp.provenance_report.verdict
    assert row.ticket_issued is (resp.trade_ticket is not None)
    assert row.decision_clock_status == "aware"
    assert row.decision_as_of.isoformat() == resp.provenance_report.decision_clock
    assert row.price_used == witness._PRICE and row.price_source == gdr.PRICE_SOURCE_CALLER_UNNAMED
    assert row.caller == gdr.CALLER_UNSPECIFIED and row.schema_version == gdr.RECORD_SCHEMA
    assert row.record_sha256 == gdr.record_sha256(stored)

    replay = gdr.replay_stored_decision(scratch, resp.decision_record_id)
    assert replay is not None and replay.live is False and replay.mode == gdr.REPLAY_MODE
    assert replay.record_sha256 == row.record_sha256 and replay.record_sha256_source == "stored_column"
    assert replay.required_stages_match is True and replay.chained_unified_matches is True
    assert replay.provenance_matches is True and replay.unified_matches is True
    assert replay.reasons_match is True
    assert replay.ticket_issued is (resp.trade_ticket is not None)
    # Floats survive JSONB exactly: the unrounded verdict inputs read back equal.
    inputs = stored["provenance"]["verdict_inputs"]
    assert inputs["aggregate_conviction"] == resp.provenance_report.aggregate_conviction
    assert inputs["confidence"] == resp.provenance_report.confidence
    assert inputs["evidence_coverage"] == resp.provenance_report.evidence_coverage


def test_stored_decisions_cannot_be_updated_deleted_or_truncated(
    scratch: Engine, monkeypatch: pytest.MonkeyPatch,
) -> None:
    resp = _decide(monkeypatch, scratch, receipts=False)
    rid = resp.decision_record_id
    for sql in (
        "UPDATE gateway_decision_records SET unified_verdict = 'high' WHERE id = :id",
        "UPDATE gateway_decision_records SET record = '{}'::jsonb WHERE id = :id",
        "DELETE FROM gateway_decision_records WHERE id = :id",
    ):
        message = _refused(scratch, sql, {"id": rid})
        assert "insert-only" in message
    assert "insert-only" in _refused(scratch, "TRUNCATE gateway_decision_records")
    with scratch.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM gateway_decision_records")).scalar_one() == 1
        verdict = conn.execute(
            text("SELECT unified_verdict FROM gateway_decision_records WHERE id = :id"), {"id": rid}
        ).scalar_one()
    assert verdict == resp.unified_verdict


def test_the_same_record_twice_is_one_row(scratch: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[dict[str, Any]] = []
    real_persist = gdr.persist_decision_record

    def _persist(_e: Any, record: dict[str, Any]) -> Any:
        captured.append(record)
        return real_persist(scratch, record)

    monkeypatch.setattr(gdr, "persist_decision_record", _persist)
    first = witness._gateway()
    again = gdr.persist_decision_record(scratch, captured[0])
    assert again == (first.decision_record_id, None)
    with scratch.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM gateway_decision_records")).scalar_one() == 1


def _row(**overrides: Any) -> dict[str, Any]:
    row = {
        "schema_version": gdr.RECORD_SCHEMA, "record_sha256": "a" * 64, "ticker": "NVDA",
        "horizon_days": 7, "caller": "test", "generated_at": "2026-12-11T20:00:00+00:00",
        "decision_as_of": "2026-12-11T19:59:00+00:00", "decision_clock_status": "aware",
        "unified_verdict": "low", "provenance_verdict": "low", "ticket_issued": False,
        "ticket_not_attempted": None, "price_used": None, "price_source": None, "record": "{}",
    }
    row.update(overrides)
    return row


_INSERT_ROW = (
    "INSERT INTO gateway_decision_records (schema_version, record_sha256, ticker, horizon_days, caller, "
    "generated_at, decision_as_of, decision_clock_status, unified_verdict, provenance_verdict, "
    "ticket_issued, ticket_not_attempted, price_used, price_source, record) VALUES (:schema_version, "
    ":record_sha256, :ticker, :horizon_days, :caller, :generated_at, :decision_as_of, "
    ":decision_clock_status, :unified_verdict, :provenance_verdict, :ticket_issued, "
    ":ticket_not_attempted, :price_used, :price_source, CAST(:record AS JSONB))"
)


@pytest.mark.parametrize("overrides", [
    {"unified_verdict": "maybe"},
    {"provenance_verdict": "strong"},
    {"record_sha256": "not-a-hash"},
    {"decision_as_of": None},                                  # status says aware
    {"decision_clock_status": "decision_clock_missing"},       # but an instant is set
    {"ticket_issued": True, "ticket_not_attempted": "ranking_only: x"},
])
def test_typed_columns_refuse_inconsistent_rows(scratch: Engine, overrides: dict[str, Any]) -> None:
    message = _refused(scratch, _INSERT_ROW, _row(**overrides))
    assert "violates check constraint" in message


def test_a_consistent_row_is_accepted(scratch: Engine) -> None:
    with scratch.begin() as conn:
        conn.execute(text(_INSERT_ROW), _row())
        conn.execute(text(_INSERT_ROW), _row(
            record_sha256="b" * 64, decision_as_of=None, decision_clock_status="decision_clock_missing",
            unified_verdict="no_trade", provenance_verdict=None,
        ))


def test_grid_role_is_granted_select_and_insert(scratch: Engine) -> None:
    with scratch.connect() as conn:
        grid_super = conn.execute(text("SELECT rolsuper FROM pg_roles WHERE rolname = 'grid'")).first()
        if grid_super is None:
            pytest.skip("no grid role in this database")
        owner = conn.execute(text(
            "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'gateway_decision_records'::regclass"
        )).scalar_one()
        privileges = {
            p: conn.execute(
                text("SELECT has_table_privilege('grid', 'gateway_decision_records', :p)"), {"p": p}
            ).scalar_one()
            for p in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
        }
    assert privileges["SELECT"] and privileges["INSERT"]
    if owner != "grid" and not grid_super[0]:
        # The grant narrows grid only where another role owns the table (and
        # grid is no superuser, which holds every privilege).
        assert not (privileges["UPDATE"] or privileges["DELETE"] or privileges["TRUNCATE"])


def test_the_grant_gives_grid_select_and_insert_only_under_another_owner() -> None:
    """Run the migration as a throwaway owner role and read the grid grants
    from the table's ACL: the footer grants SELECT and INSERT, nothing else."""
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        if os.environ.get("REQUIRE_GATEWAY_RECORD_PG") == "1":
            pytest.fail("GRID_TEST_DB_URL is required for the gateway decision record PostgreSQL proof")
        pytest.skip("GRID_TEST_DB_URL is not configured")
    admin = create_engine(url, pool_pre_ping=True)
    with admin.connect() as conn:
        me = conn.execute(text(
            "SELECT rolsuper OR rolcreaterole FROM pg_roles WHERE rolname = current_user"
        )).scalar_one()
        has_grid = conn.execute(text("SELECT 1 FROM pg_roles WHERE rolname = 'grid'")).first() is not None
    if not has_grid:
        if os.environ.get("REQUIRE_GATEWAY_RECORD_PG") == "1":
            pytest.fail("the grid role is required for the grant proof")
        pytest.skip("no grid role in this database")
    if not me:
        if os.environ.get("REQUIRE_GATEWAY_RECORD_PG") == "1":
            pytest.fail("the grant proof needs a connection that may create roles")
        pytest.skip("this connection may not create roles")
    suffix = uuid4().hex[:12]
    schema, owner = f"gdr_acl_{suffix}", f"gdr_owner_{suffix}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE ROLE "{owner}" NOLOGIN'))
        conn.execute(text(f'GRANT "{owner}" TO current_user'))
        conn.execute(text(f'CREATE SCHEMA "{schema}" AUTHORIZATION "{owner}"'))
    engine = create_engine(admin.url.update_query_dict({"options": f"-csearch_path={schema}"}))
    try:
        _run(engine, "upgrade", role=owner)
        with engine.connect() as conn:
            table_owner = conn.execute(text(
                "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'gateway_decision_records'::regclass"
            )).scalar_one()
            granted = {
                r[0] for r in conn.execute(text(
                    "SELECT a.privilege_type FROM pg_class c, aclexplode(c.relacl) a "
                    "WHERE c.oid = 'gateway_decision_records'::regclass AND a.grantee = 'grid'::regrole"
                ))
            }
            seq_granted = {
                r[0] for r in conn.execute(text(
                    "SELECT a.privilege_type FROM pg_class c, aclexplode(c.relacl) a "
                    "WHERE c.oid = 'gateway_decision_records_id_seq'::regclass AND a.grantee = 'grid'::regrole"
                ))
            }
        assert table_owner == owner
        assert granted == {"SELECT", "INSERT"}
        assert seq_granted == {"USAGE", "SELECT"}
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            conn.execute(text(f'DROP OWNED BY "{owner}"'))
            conn.execute(text(f'DROP ROLE IF EXISTS "{owner}"'))
        admin.dispose()


def test_replay_reports_the_stored_hash_when_jsonb_rewrites_a_number(
    scratch: Engine, monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: list[dict[str, Any]] = []
    monkeypatch.setattr(gdr, "persist_decision_record", lambda _e, record: (captured.append(record) or (1, None)))
    witness._gateway()
    monkeypatch.undo()
    record = dict(captured[0])
    record["account_size_usd"] = 1e16  # JSONB reads this back as an integer
    rid, err = gdr.persist_decision_record(scratch, record)
    assert err is None and rid is not None
    stored_sha = gdr.record_sha256(record)
    read_back = gdr.load_decision_record(scratch, rid)
    assert read_back is not None
    assert gdr.record_sha256(read_back) != stored_sha  # JSONB changed the bytes, not the value
    replay = gdr.replay_stored_decision(scratch, rid)
    assert replay is not None
    assert replay.record_sha256 == stored_sha and replay.record_sha256_source == "stored_column"


def test_downgrade_refuses_while_records_exist(scratch: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    resp = _decide(monkeypatch, scratch, receipts=False)
    assert resp.decision_record_id is not None
    with pytest.raises(RuntimeError, match="downgrade refused"):
        _run(scratch, "downgrade")
    with scratch.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM gateway_decision_records")).scalar_one() == 1


def test_downgrade_refuses_when_an_insert_commits_while_it_waits(scratch: Engine) -> None:
    """An insert in flight when the downgrade starts commits first and is
    counted: the downgrade takes the table lock before it counts."""
    import threading
    import time

    outcome: dict[str, Any] = {}

    def downgrade() -> None:
        try:
            _run(scratch, "downgrade")
            outcome["result"] = "dropped"
        except Exception as exc:  # noqa: BLE001
            outcome["result"] = str(exc)

    with scratch.connect() as writer:
        tx = writer.begin()
        writer.execute(text(_INSERT_ROW), _row())
        worker = threading.Thread(target=downgrade)
        worker.start()
        time.sleep(1.0)  # the downgrade is now waiting on the writer's lock
        tx.commit()
    worker.join(timeout=30)
    assert "downgrade refused" in outcome.get("result", ""), outcome
    with scratch.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM gateway_decision_records")).scalar_one() == 1


def test_downgrade_drops_an_empty_table(scratch: Engine) -> None:
    _run(scratch, "downgrade")
    with scratch.connect() as conn:
        assert conn.execute(text("SELECT to_regclass('gateway_decision_records')")).scalar_one() is None
    _run(scratch, "upgrade")  # and upgrade again is clean


def test_upgrade_is_idempotent(scratch: Engine) -> None:
    _run(scratch, "upgrade")
    with scratch.connect() as conn:
        triggers = {
            r[0] for r in conn.execute(text(
                "SELECT tgname FROM pg_trigger WHERE tgrelid = 'gateway_decision_records'::regclass "
                "AND NOT tgisinternal"
            ))
        }
    assert triggers == {
        "trg_gateway_decision_records_insert_only",
        "trg_gateway_decision_records_no_truncate",
    }



def test_recorded_at_is_the_insert_statements_clock_not_the_transactions(scratch: Engine) -> None:
    """``recorded_at`` defaults to ``clock_timestamp()``: two inserts in one
    transaction, 50 ms apart, get different stamps, both after the
    transaction's start (``now()``). A ``now()`` default would stamp both with
    the transaction start."""
    with scratch.begin() as conn:
        started = conn.execute(text("SELECT now()")).scalar_one()
        conn.execute(text("SELECT pg_sleep(0.05)"))
        first = conn.execute(text(_INSERT_ROW + " RETURNING recorded_at"), _row()).scalar_one()
        conn.execute(text("SELECT pg_sleep(0.05)"))
        second = conn.execute(
            text(_INSERT_ROW + " RETURNING recorded_at"), _row(record_sha256="c" * 64)
        ).scalar_one()
        default = conn.execute(text(
            "SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d "
            "JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum "
            "WHERE d.adrelid = 'gateway_decision_records'::regclass AND a.attname = 'recorded_at'"
        )).scalar_one()
    assert started < first < second
    assert default == "clock_timestamp()"


def test_the_past_patterns_forward_test_reads_its_own_sundays(scratch: Engine) -> None:
    """Only the scheduled job's first 90-day row stored in the registered hours, and only the ids it lists."""
    from datetime import datetime, timezone

    from analysis import pattern_forward as pf
    from intelligence.universe_ranker import ensure_ranking_table

    reg = pf.load_registration()
    ensure_ranking_table(scratch)
    with scratch.begin() as conn:
        a, b = (
            conn.execute(text(_INSERT_ROW + " RETURNING id"), _row(
                record_sha256=c * 64, caller=reg["caller"],
                record=json.dumps({"pattern": {"report": {"trial": "another"}}}))).scalar_one()
            for c in "ab"
        )
        for hour, horizon, trigger, ids in (
            (4, 90, "weekly_sweep", {"NVDA": b}), (6, 7, "weekly_sweep", {"NVDA": b}),
            (6, 90, None, {"NVDA": b}),                  # by hand, stored first in the same hours
            (6, 90, "weekly_sweep", {"NVDA": a, "GONE": None}),
            (7, 90, "weekly_sweep", {"NVDA": b}), (9, 90, "weekly_sweep", {"NVDA": b}),
        ):
            at = datetime(2027, 1, 24, hour, tzinfo=timezone.utc)
            conn.execute(text(
                "INSERT INTO universe_ranking_history (generated_at, universe_name, horizon_days, "
                "tickers_attempted, tickers_succeeded, regime_signature, top_k, sector_distributions, "
                "concentration_alerts, narrative, verdict_counts) VALUES (:at, 'x', :horizon, 2, 1, 'x', "
                "'[]', '[]', '[]', '', CAST(:counts AS JSONB))"
            ), {"at": at, "horizon": horizon, "counts": json.dumps(
                {"decision_record_ids": ids, "trigger": trigger, "stored_at": at.isoformat()})})
    first, second = pf.read_cohort(scratch, reg, until=datetime(2027, 1, 31, 12, tzinfo=timezone.utc))
    assert first.run_id == 4 and first.names_in_run == 2 and first.forecasts == ()
    # The listed decision was found; it was stored today, not on that Sunday.
    assert first.left_out == {"decision not stored": 1, "not saved during the sweep": 1}
    assert second == pf.Week(datetime(2027, 1, 31).date())
    assert len(pf.read_cohort(scratch, reg)) == reg["weeks"]


def test_a_stored_ranking_says_what_started_it_and_when(scratch: Engine) -> None:
    from intelligence import universe_ranker as ur

    report = ur.UniverseRankingReport(
        universe_name="x", tickers_attempted=0, tickers_succeeded=0, top_k=[], all_rankings=[], sector_distributions=[],
        concentration_alerts=[], regime_signature="mixed", narrative="", horizon_days=90,
        verdict_counts={"high": 0, "decision_record_ids": {"NVDA": 1}})
    ids = [ur.persist_ranking(scratch, report), ur.persist_ranking(scratch, report, trigger=ur.TRIGGER_WEEKLY_SWEEP)]
    with scratch.connect() as conn:
        rows = conn.execute(text(
            "SELECT verdict_counts, CAST(verdict_counts->>'stored_at' AS TIMESTAMPTZ) <= clock_timestamp() "
            "FROM universe_ranking_history WHERE id = ANY(:ids) ORDER BY id"), {"ids": ids}).all()
    assert [r[0]["trigger"] for r in rows] == [None, "weekly_sweep"]
    assert all(r[1] and r[0]["high"] == 0 and r[0]["decision_record_ids"] == {"NVDA": 1} for r in rows)
