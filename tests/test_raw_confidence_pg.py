"""The nightly raw-confidence rebuild on a real PostgreSQL table: what it reads and what it keeps.

Uses the shared pg_engine only when the database name ends in ``_test``; each
test owns a temporary schema. No production data.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.schema import CreateSchema, DropSchema

from intelligence import confidence_calibration as cc
from intelligence import raw_confidence as rc
from store.options_provenance import ORACLE_PRIVATE_USE_KEY, ORACLE_PRIVATE_USE_SCHWAB

_DDL = """
CREATE TABLE oracle_predictions (
    id SERIAL PRIMARY KEY, created_at TIMESTAMPTZ, ticker TEXT, direction TEXT, expiry DATE,
    confidence DOUBLE PRECISION, model_name TEXT, flow_context JSONB, verdict TEXT,
    scored_at TIMESTAMPTZ, dedup_keep BOOLEAN DEFAULT TRUE, recording_policy TEXT
)
"""


@pytest.fixture
def pg(pg_engine: Engine):
    if not (pg_engine.url.database or "").endswith("_test"):
        pytest.skip("needs a database name ending in _test")
    schema = "confidence_pg_" + uuid4().hex
    with pg_engine.begin() as conn:
        conn.execute(CreateSchema(schema))
    engine = create_engine(
        pg_engine.url, connect_args={"options": "-c search_path=" + schema + " -c statement_timeout=5000"})
    rc.invalidate_cache()
    try:
        with engine.begin() as conn:
            conn.execute(text(_DDL))
        yield engine
    finally:
        rc.invalidate_cache()
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(DropSchema(schema, cascade=True))


def _seed(engine: Engine, *, early: bool = False, late: bool = False, private: bool = False) -> int:
    """Eight months of calls: model ``m`` at raw 0.65 is right far more often than the rest, which hit one in four."""
    rows = []
    today = datetime.now(timezone.utc).date()
    for month in range(1, 9):
        expiry = today - timedelta(days=30 * month)
        graded = datetime.combine(expiry, datetime.min.time(), timezone.utc) + timedelta(days=-3 if early else 2)
        for day in range(4):
            created = datetime.combine(
                expiry - timedelta(days=5 + day), datetime.min.time(), timezone.utc)
            if late:  # made after the close it is graded on
                created = graded - timedelta(hours=1 + day)
            for k in range(20):
                skilled = k >= 12
                hit = (month % 2 == 0 or (k + day) % 4 != 0) if skilled else (k + day) % 4 == 0
                context = {rc.RAW_KEY: 0.65} if skilled else {}
                if private:
                    context[ORACLE_PRIVATE_USE_KEY] = ORACLE_PRIVATE_USE_SCHWAB
                rows.append({"c": created, "t": f"T{k}", "e": expiry, "m": "m" if skilled else "rest",
                             "f": json.dumps(context), "v": "hit" if hit else "miss", "s": graded})
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO oracle_predictions (created_at, ticker, direction, expiry, confidence, model_name,"
            " flow_context, verdict, scored_at) VALUES (:c, :t, 'CALL', :e, 0.05, :m, CAST(:f AS JSONB), :v, :s)"), rows)
    return len(rows)


def _table(engine: Engine) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(
            "SELECT model_name, bucket_lower, n_predictions, n_hits FROM confidence_reliability_curves"))]


def test_the_nightly_job_keeps_both_tables_apart(pg: Engine):
    n = _seed(pg)
    summary = rc.build_raw_cells(pg)
    assert (summary["failed"], summary["calls"], summary["calls_with_raw"]) == (False, n, 8 * 4 * 8)
    [(name, lower, calls, hits)] = _table(pg)
    assert (name, lower, calls) == (rc.RAW_CURVE_PREFIX + "m", 0.6, 256)
    assert rc.confidence_context(0.65, "m", pg) == {
        "confidence_raw": 0.65, "confidence_status": "measured",
        "confidence_measured": pytest.approx(hits / calls)}
    cc.invalidate_cache()
    assert cc.calibrate_confidence(0.65, "m", pg) == 0.65  # the operational lookup is unchanged

    # The operational rebuild empties the table and writes its own rows; the diagnostic runs after it.
    assert cc.build_reliability_curves(pg)["rows_written"] == 2
    rc.build_raw_cells(pg)
    assert sorted(r[0] for r in _table(pg)) == ["m", rc.RAW_CURVE_PREFIX + "m", "rest"]


@pytest.mark.parametrize("left_out", [{"early": True}, {"late": True}, {"private": True}])
def test_early_graded_late_made_and_private_rows_teach_nothing(pg: Engine, left_out: dict):
    _seed(pg, **left_out)
    summary = rc.build_raw_cells(pg)
    assert not summary["failed"] and summary["calls"] == 0 and _table(pg) == []
    assert rc.confidence_context(0.65, "m", pg)["confidence_status"] == "unproven"
