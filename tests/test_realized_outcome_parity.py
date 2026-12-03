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


def _pred(c, pid: str, ticker: str) -> None:
    c.execute(text(
        "INSERT INTO oracle_predictions VALUES (:id, :t, 'CALL', 100.0, :x, "
        "'2026-11-10 15:00:00', 2.0, NULL, 'm', 0.6, 'miss', 'old')"
    ), {"id": pid, "t": ticker, "x": TUE})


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
    before = {r[0]: tuple(r) for r in eng.connect().execute(text("SELECT * FROM oracle_predictions"))}

    report = parity(eng, days=45, now=NOW)

    assert report["counts"] == {"predictions": 3, "identical": 1, "outcome_differs": 1,
                                "same_outcome_other_price_or_provenance": 1}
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
