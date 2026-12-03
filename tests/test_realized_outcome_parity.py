"""scripts/realized_outcome_parity.py: v2 (read_window) vs v2_1 (read_completed_closes).

On a SQLite stand-in of raw_series / oracle_predictions: an unchanged
prediction is identical; a payload-labelled TIINGO print the old reader took
changes the outcome (the KPTI class); a same-verdict prediction whose old
close came from a labelled TIINGO print and whose new close is the yfinance
one counts as a price/provenance delta, apart from changed outcomes. Nothing
is written.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import date, datetime, time, timezone
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text

import evaluation.realized_outcomes as ro
from scripts.realized_outcome_parity import parity

NY = ZoneInfo("America/New_York")
UTC = timezone.utc
TUE = date(2026, 11, 24)
NOW = datetime(2026, 12, 1, 7, 40, tzinfo=UTC)

sqlite3.register_adapter(date, date.isoformat)
sqlite3.register_adapter(datetime, lambda d: d.isoformat(sep=" "))
sqlite3.register_converter("DATE", lambda b: date.fromisoformat(b.decode()))


def _engine():
    eng = create_engine("sqlite://", connect_args={"detect_types": sqlite3.PARSE_DECLTYPES})
    with eng.begin() as c:
        c.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)"))
        c.execute(text(
            "CREATE TABLE raw_series (id INTEGER PRIMARY KEY, series_id TEXT, source_id INTEGER, "
            "obs_date DATE, value DOUBLE PRECISION, pull_timestamp TEXT, pull_status TEXT, "
            "raw_payload TEXT)"
        ))
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (1, 'TIINGO'), (2, 'yfinance')"))
        c.execute(text(
            "CREATE TABLE oracle_predictions (id TEXT PRIMARY KEY, ticker TEXT, direction TEXT, "
            "entry_price DOUBLE PRECISION, expiry DATE, created_at TEXT, "
            "expected_move_pct DOUBLE PRECISION, null_write_policy TEXT, model_name TEXT, "
            "confidence DOUBLE PRECISION, verdict TEXT, score_notes TEXT)"
        ))
    return eng


def _close(c, ticker: str, src: int, value: float, hh: int, payload: dict | None = None) -> None:
    c.execute(text(
        "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, "
        "pull_status, raw_payload) VALUES (:s, :src, :d, :v, :p, 'SUCCESS', :pl)"
    ), {"s": ro.close_series_id(ticker), "src": src, "d": TUE, "v": value,
        "p": datetime.combine(TUE, time(hh), NY).astimezone(UTC),
        "pl": json.dumps(payload) if payload else None})


def _pred(c, pid: str, ticker: str, direction: str = "CALL") -> None:
    c.execute(text(
        "INSERT INTO oracle_predictions VALUES (:id, :t, :dir, 100.0, :x, "
        "'2026-11-10 15:00:00', 2.0, NULL, 'm', 0.6, 'miss', 'old')"
    ), {"id": pid, "t": ticker, "dir": direction, "x": TUE})


def test_parity_separates_changed_outcomes_from_price_and_provenance_deltas():
    eng = _engine()
    unknown = {"capture_state": "UNKNOWN"}
    with eng.begin() as c:
        _pred(c, "same", "AAA")
        _close(c, "AAA", 1, 103.0, 19)                        # both readers: TIINGO 103 (hit)
        _pred(c, "changed", "BBB")
        _close(c, "BBB", 1, 99.0, 19, unknown)                 # v2: miss on a labelled print
        _close(c, "BBB", 2, 102.5, 21)                         # v2_1: yfinance, hit
        _pred(c, "delta", "CCC")
        _close(c, "CCC", 1, 103.0, 19, unknown)                # v2: labelled TIINGO 103 (hit)
        _close(c, "CCC", 2, 103.2, 21)                         # v2_1: yfinance 103.2 (hit)
        _pred(c, "outside", "DDD")
        c.execute(text("UPDATE oracle_predictions SET expiry = '2026-09-01' WHERE id = 'outside'"))
        _pred(c, "bull", "EEE", "BULLISH")                     # graded as CALL: in the denominator
        _close(c, "EEE", 1, 103.0, 19)
        _pred(c, "neutral", "FFF", "NEUTRAL")                  # not gradeable: not counted
        _close(c, "FFF", 1, 103.0, 19)
    before = {r[0]: tuple(r) for r in eng.connect().execute(text("SELECT * FROM oracle_predictions"))}

    report = parity(eng, days=45, now=NOW)

    assert report["counts"] == {"predictions": 4, "identical": 2, "outcome_differs": 1,
                                "same_outcome_other_price_or_provenance": 1}
    assert report["predictions_by_direction"] == {"BULLISH": 1, "CALL": 3}
    assert report["directions"] == ["BEARISH", "BULLISH", "CALL", "PUT"]
    assert report["changed_outcomes"] == {"miss->hit": 1}
    assert report["same_outcome_deltas"] == {"close": 1, "received_at": 1, "source": 1,
                                             "stored_move": 1}
    assert abs(report["max_close_rel_diff"] - 0.2 / 103.0) < 1e-12
    assert abs(report["max_move_diff_pp"] - 0.2) < 1e-9
    assert [e["id"] for e in report["changed_examples"]] == ["changed"]
    assert report["same_outcome_examples"][0]["old"][:2] == [103.0, "TIINGO"]
    assert report["same_outcome_examples"][0]["new"][:2] == [103.2, "yfinance"]
    after = {r[0]: tuple(r) for r in eng.connect().execute(text("SELECT * FROM oracle_predictions"))}
    assert after == before


# ── PostgreSQL: one snapshot for every read ────────────────────────────────

def test_postgres_parity_reads_one_snapshot_while_a_close_lands_mid_run(pg_engine, monkeypatch):
    """A close committed between the reads must not show up as reader drift.

    The old reader runs, then another connection commits a newer TIINGO
    vintage, then the new reader runs. In one REPEATABLE READ snapshot both
    readers see the same rows (identical). The control, READ COMMITTED,
    shows the drift this guards against (hit -> miss).
    """
    from uuid import uuid4

    from sqlalchemy.schema import CreateSchema, DropSchema

    import scripts.realized_outcome_parity as rop

    if not (pg_engine.url.database or "").endswith("_test"):
        pytest.skip("parity snapshot proof requires a disposable _test database")
    schema = "parity_pg_" + uuid4().hex
    with pg_engine.begin() as c:
        c.execute(CreateSchema(schema))
    eng = create_engine(pg_engine.url, connect_args={"options": "-csearch_path=" + schema})
    try:
        with eng.begin() as c:
            c.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)"))
            c.execute(text(
                "CREATE TABLE raw_series (id BIGSERIAL PRIMARY KEY, series_id TEXT, source_id INTEGER, "
                "obs_date DATE, value DOUBLE PRECISION, pull_timestamp TIMESTAMPTZ, "
                "pull_status TEXT, raw_payload JSONB)"
            ))
            c.execute(text("INSERT INTO source_catalog (id, name) VALUES (1, 'TIINGO'), (2, 'yfinance')"))
            c.execute(text(
                "CREATE TABLE oracle_predictions (id TEXT PRIMARY KEY, ticker TEXT, direction TEXT, "
                "entry_price DOUBLE PRECISION, expiry DATE, created_at TIMESTAMPTZ, "
                "expected_move_pct DOUBLE PRECISION, null_write_policy TEXT, model_name TEXT, "
                "confidence DOUBLE PRECISION, verdict TEXT, score_notes TEXT)"
            ))
            c.execute(text(
                "INSERT INTO oracle_predictions VALUES ('p', 'SPY', 'BULLISH', 100.0, :x, "
                "'2026-11-10 15:00:00+00', 2.0, NULL, 'm', 0.6, 'hit', 'old')"), {"x": TUE})
            c.execute(text(
                "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, "
                "pull_status) VALUES ('YF:SPY:close', 1, :d, 103.0, :p, 'SUCCESS')"
            ), {"d": TUE, "p": datetime.combine(TUE, time(19), NY)})

        def run(snapshot_sql: str) -> dict:
            real_new = rop._new_market
            landed = {"n": 0}

            def new_market_after_an_ingest(conn, *args, **kwargs):
                with eng.begin() as other:      # another session commits a later vintage
                    other.execute(text(
                        "INSERT INTO raw_series (series_id, source_id, obs_date, value, "
                        "pull_timestamp, pull_status) VALUES ('YF:SPY:close', 1, :d, 97.0, :p, 'SUCCESS')"
                    ), {"d": TUE, "p": datetime.combine(TUE, time(22), NY)})
                landed["n"] += 1
                return real_new(conn, *args, **kwargs)

            monkeypatch.setattr(rop, "_new_market", new_market_after_an_ingest)
            monkeypatch.setattr(rop, "_SNAPSHOT_SQL", snapshot_sql)
            try:
                report = rop.parity(eng, days=45, now=NOW)
            finally:
                with eng.begin() as c:
                    c.execute(text("DELETE FROM raw_series WHERE value = 97.0"))
            assert landed["n"] == 1
            return report

        snap = run("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        assert snap["snapshot"] == "repeatable_read_read_only"
        assert snap["counts"] == {"predictions": 1, "identical": 1}
        assert snap["predictions_by_direction"] == {"BULLISH": 1}

        drift = run("SET TRANSACTION READ ONLY")           # control: READ COMMITTED
        assert drift["counts"] == {"predictions": 1, "outcome_differs": 1}
        assert drift["changed_outcomes"] == {"hit->miss": 1}
    finally:
        eng.dispose()
        with pg_engine.begin() as c:
            c.execute(DropSchema(schema, cascade=True))
