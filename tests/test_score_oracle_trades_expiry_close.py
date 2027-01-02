"""S1: the callers of the realized-outcome grader, and the frozen hindsight rescore.

The bug (griddb, 2026-11-06): every one of the 15,792 dedup_keep rows noted
"No price data at expiry" was stamped on its own expiry date between 00:00
and 01:59 UTC: a missing close was turned into a final no_data. The rule that
fixed it (oracle_expiry_close_v2) now lives in evaluation/realized_outcomes.py
as oracle_expiry_close_v2_1 (same rule, closes read through
read_completed_closes) and is tested at that module's interface
(tests/test_realized_outcomes.py).

Pinned here:

* the scheduled engine (``OracleEngine.score_expired_predictions``) grades
  through that module over raw_series: it waits for the settled close, never
  substitutes an old price, honours the weekend / post-close creation
  boundary, and counts a verdict once;
* two real PostgreSQL scorers racing for one row count and emit it once;
* the frozen 2026-11 rescore is additive (oracle_predictions untouched),
  idempotent, and every rescored row is marked exploratory hindsight / not
  official.
"""

from __future__ import annotations

import sqlite3
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import IntegrityError

import evaluation.realized_outcomes as ro
import oracle.engine  # noqa: F401  (import the real oracle package first; see test_oracle_null_readers)
import scripts.score_oracle_trades as sot
from evaluation.realized_outcomes import grade_due_predictions

REPO_ROOT = Path(__file__).resolve().parents[1]
NY = ZoneInfo("America/New_York")
UTC = timezone.utc

sqlite3.register_adapter(date, date.isoformat)
sqlite3.register_adapter(datetime, lambda d: d.isoformat(sep=" "))
sqlite3.register_converter("DATE", lambda b: date.fromisoformat(b.decode()))

# 2026-10-30 Fri, 10-31 Sat, 11-01 Sun, 11-02 Mon, 11-03 Tue.
FRI, SAT, SUN, MON, TUE = (date(2026, 10, 30), date(2026, 10, 31), date(2026, 11, 1),
                           date(2026, 11, 2), date(2026, 11, 3))


CREATED = datetime(2026, 10, 20, 14, 0, tzinfo=UTC)


# ── raw_series + oracle_predictions on a SQLite stand-in ──────────────────

def _price_engine():
    eng = create_engine("sqlite://", connect_args={"detect_types": sqlite3.PARSE_DECLTYPES})

    @event.listens_for(eng, "connect")
    def _now(dbapi_conn, _record):
        dbapi_conn.create_function("NOW", 0, lambda: "2026-11-06 00:00:00")

    with eng.begin() as c:
        c.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)"))
        c.execute(text(
            "CREATE TABLE raw_series (id INTEGER PRIMARY KEY, series_id TEXT, source_id INTEGER, "
            "obs_date DATE, value DOUBLE PRECISION, pull_timestamp TEXT, pull_status TEXT, "
            "raw_payload TEXT)"
        ))
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (1, 'TIINGO'), (2, 'yfinance')"))
    return eng


def _raw(c, sid: str, src: int, d: date, value: float, pulled: datetime, status: str = "SUCCESS"):
    c.execute(text(
        "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, pull_status) "
        "VALUES (:s, :src, :d, :v, :p, :st)"
    ), {"s": sid, "src": src, "d": d, "v": value, "p": pulled.astimezone(UTC), "st": status})


def _ny(d: date, hh: int, mm: int = 0) -> datetime:
    return datetime.combine(d, time(hh, mm), NY)


# ── the scheduled engine grades through evaluation.realized_outcomes ───────

_PRED_DDL = """
CREATE TABLE oracle_predictions (
    id TEXT PRIMARY KEY, created_at TEXT, ticker TEXT NOT NULL, prediction_type TEXT,
    direction TEXT NOT NULL, target_price DOUBLE PRECISION, entry_price DOUBLE PRECISION,
    expiry DATE NOT NULL, confidence DOUBLE PRECISION, expected_move_pct DOUBLE PRECISION,
    model_name TEXT, signals TEXT, verdict TEXT DEFAULT 'pending',
    actual_price DOUBLE PRECISION, actual_move_pct DOUBLE PRECISION, pnl_pct DOUBLE PRECISION,
    scored_at TEXT, score_notes TEXT, dedup_keep BOOLEAN NOT NULL DEFAULT 1,
    null_write_policy TEXT, flow_context TEXT, recording_policy TEXT
)
"""


def _pred_engine():
    eng = _price_engine()
    with eng.begin() as c:
        c.execute(text(_PRED_DDL))
        c.execute(text(
            "CREATE TABLE oracle_models (name TEXT PRIMARY KEY, predictions_made INTEGER DEFAULT 0, "
            "hits INTEGER DEFAULT 0, misses INTEGER DEFAULT 0, partials INTEGER DEFAULT 0, "
            "cumulative_pnl DOUBLE PRECISION DEFAULT 0, last_updated TEXT)"
        ))
        c.execute(text("INSERT INTO oracle_models (name) VALUES ('m')"))
    return eng


def _pred(c, pid: str, ticker: str, expiry: date, *, entry: float = 100.0, direction: str = "CALL",
          verdict: str = "pending", notes: str | None = None, keep: int = 1,
          created: str = "2026-10-20 14:00:00", expected: float = 2.0) -> None:
    c.execute(text(
        "INSERT INTO oracle_predictions (id, created_at, ticker, direction, entry_price, expiry, "
        "confidence, expected_move_pct, model_name, signals, verdict, score_notes, dedup_keep) "
        "VALUES (:id, :cr, :t, :dir, :e, :x, 0.6, :exp, 'm', '{}', :v, :n, :k)"
    ), {"id": pid, "cr": created, "t": ticker, "dir": direction, "e": entry, "x": expiry,
        "exp": expected, "v": verdict, "n": notes, "k": keep})


def _scheduled_oracle(eng):
    """Real scheduled scorer, no schema bootstrapping or model calls."""
    obj = object.__new__(oracle.engine.OracleEngine)
    obj.engine = eng
    obj.models = []
    obj._write_verdict_lessons = lambda verdicts: 0
    return obj


def test_scheduled_engine_waits_for_settled_close_and_scores_once():
    eng = _pred_engine()
    with eng.begin() as c:
        _pred(c, "live", "SPY", TUE)
        _raw(c, "YF:SPY:close", 1, MON, 130.0, _ny(MON, 19))
        _raw(c, "YF:SPY:close", 1, TUE, 120.0, _ny(TUE, 11))
        _raw(c, "YF:SPY:adj_close", 1, TUE, 70.0, _ny(TUE, 19))
        # Present in the fixture but unavailable to a preclose scoring clock.
        _raw(c, "YF:SPY:close", 1, TUE, 101.0, _ny(TUE, 19))
    obj = _scheduled_oracle(eng)
    before = obj.score_expired_predictions(now=_ny(TUE, 12))
    assert before["pending_price"] == 1 and before["total"] == 0
    with eng.connect() as c:
        assert c.execute(text("SELECT verdict FROM oracle_predictions")).scalar() == "pending"
    after = obj.score_expired_predictions(now=_ny(TUE, 20))
    repeated = obj.score_expired_predictions(now=_ny(TUE, 21))
    assert after["hits"] == 1 and repeated["total"] == 0
    with eng.connect() as c:
        row = c.execute(text("SELECT actual_price, score_notes FROM oracle_predictions")).one()
        assert row[0] == 101.0
        assert "close 2026-11-03 TIINGO" in row[1]
        assert c.execute(text("SELECT predictions_made FROM oracle_models")).scalar() == 1


def test_scheduled_engine_weekend_and_postclose_creation_boundary():
    eng = _pred_engine()
    with eng.begin() as c:
        _pred(c, "before", "SPY", SUN)
        _pred(c, "after", "SPY", SUN, created="2026-10-31 09:00:00")
        _raw(c, "YF:SPY:close", 1, FRI, 101.0, _ny(FRI, 19))
    counts = _scheduled_oracle(eng).score_expired_predictions(now=_ny(MON, 8))
    assert counts["hits"] == 1 and counts["no_data"] == 1
    with eng.connect() as c:
        rows = {r[0]: r for r in c.execute(text("SELECT id, verdict, score_notes FROM oracle_predictions"))}
    assert rows["before"][1] == "hit"
    assert rows["after"][1:] == ("no_data", ro.no_data_note(
        ro.NOTE_NO_SESSION, "oracle_expiry_close_v3", "no_session", FRI))


def test_scheduled_engine_missing_close_grace_does_not_substitute_old_price():
    eng = _pred_engine()
    with eng.begin() as c:
        _pred(c, "missing", "SPY", TUE)
        _raw(c, "YF:SPY:close", 1, MON, 150.0, _ny(MON, 19))
    obj = _scheduled_oracle(eng)
    assert obj.score_expired_predictions(now=_ny(TUE, 20))["pending_price"] == 1
    assert obj.score_expired_predictions(now=_ny(TUE + timedelta(days=5), 20))["no_data"] == 1
    with eng.connect() as c:
        row = c.execute(text("SELECT verdict, actual_price, score_notes FROM oracle_predictions")).one()
    assert row == ("no_data", None, ro.no_data_note(
        ro.NOTE_NO_PRICE, "oracle_expiry_close_v3", "no_price", TUE))


def test_stale_selected_row_cannot_double_count_or_overwrite_verdict():
    """Replay the stale SELECT an overlapping worker held before the winner committed."""
    from contextlib import contextmanager
    from types import SimpleNamespace

    eng = _pred_engine()
    now = _ny(TUE, 20)
    with eng.begin() as c:
        _pred(c, "race", "SPY", TUE)
        _raw(c, "YF:SPY:close", 1, TUE, 101.0, _ny(TUE, 19))
        stale = c.execute(text(
            "SELECT id, ticker, direction, entry_price, expiry, created_at, expected_move_pct, "
            "null_write_policy, model_name, confidence FROM oracle_predictions")).fetchall()
    obj = _scheduled_oracle(eng)
    assert obj.score_expired_predictions(now=now)["hits"] == 1

    class StaleSelection:
        def __init__(self, conn):
            self.conn = conn
        def execute(self, stmt, params=None):
            sql = str(stmt)
            if sql.lstrip().startswith("SELECT id,") and "FROM oracle_predictions" in sql:
                return SimpleNamespace(fetchall=lambda: stale)
            return self.conn.execute(stmt, params or {})
        def __getattr__(self, key):
            return getattr(self.conn, key)

    @contextmanager
    def stale_begin():
        with eng.begin() as conn:
            yield StaleSelection(conn)

    lessons = []
    obj.engine = SimpleNamespace(begin=stale_begin)
    obj._write_verdict_lessons = lambda rows: lessons.extend(rows) or len(rows)
    counts = obj.score_expired_predictions(now=now)
    assert (counts["total"], counts["hits"], counts["lost_race"]) == (0, 0, 1)
    assert lessons == []
    with eng.connect() as c:
        assert c.execute(text("SELECT predictions_made, hits FROM oracle_models")).one() == (1, 1)


def test_generation_passes_database_engine_to_calibration(monkeypatch):
    obj = _scheduled_oracle(_pred_engine())
    obj._store_predictions = lambda rows: rows
    obj._load_models = lambda: [oracle.engine.OracleModel("m", "1", "fixture", [])]
    obj._oracle_one_ticker = lambda *args, **kwargs: []
    captured = []
    monkeypatch.setattr("oracle.hallucination_guard.verify_predictions", lambda rows, **kw:
                        (captured.append(kw["calibration_report"]) or rows, []))
    assert obj.generate_predictions(["SPY"]) == []
    assert captured[0] is not None
    assert captured[0].label == "insufficient_data"


def test_decision_timestamp_is_after_guard_inputs_and_only_committed_rows_return(monkeypatch):
    from dataclasses import replace
    from types import SimpleNamespace

    oe = oracle.engine
    before = datetime(2026, 11, 10, 20, 59, tzinfo=UTC)
    after = datetime(2026, 11, 10, 21, 1, tzinfo=UTC)
    clock = {"now": before}

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock["now"]

    model = oe.OracleModel("fixture", "1", "fixture", [])
    prediction = oe.OraclePrediction(
        id="candidate", timestamp=before, ticker="SPY",
        prediction_type=oe.PredictionType.DIRECTION, direction="CALL",
        target_price=110, current_price=100, expiry=date(2026, 11, 13),
        confidence=0.6, expected_move_pct=10, model_name="fixture",
    )
    obj = oe.OracleEngine.__new__(oe.OracleEngine)
    obj.engine = object()
    obj._load_models = lambda: [model]
    obj._oracle_one_ticker = lambda *a, **kw: [prediction]
    captured = []

    def guard(rows, **kwargs):
        clock["now"] = after
        return rows, []

    def store(rows):
        captured.extend(rows)
        return [replace(rows[0], id="committed")]

    obj._store_predictions = store
    monkeypatch.setenv("GRID_ORACLE_PARALLELISM", "1")
    monkeypatch.setattr(oe, "datetime", Clock)
    monkeypatch.setattr("oracle.calibration.compute_calibration", lambda engine: SimpleNamespace())
    monkeypatch.setattr("oracle.hallucination_guard.verify_predictions", guard)
    result = obj.generate_predictions(["SPY"])
    assert captured[0].timestamp == after
    assert captured[0].timestamp > ro.session_close_utc("SPY", before.date())
    assert [p.id for p in result] == ["committed"]


@pytest.mark.parametrize("competitor", ["scheduled", "hourly"])
def test_postgres_competing_scorers_count_and_emit_once(pg_engine, competitor):
    """Two real PG transactions select pending before either updates it.

    "scheduled" is OracleEngine.score_expired_predictions; "hourly" is the
    CLI's call, grade_due_predictions with a lesson callback. Both read the
    close from a real raw_series through the Postgres adapter.
    """
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from uuid import uuid4

    from sqlalchemy.schema import CreateSchema, DropSchema

    if not (pg_engine.url.database or "").endswith("_test"):
        pytest.skip("Scorer concurrency proof requires a disposable _test database")
    schema = "oracle_race_" + uuid4().hex
    with pg_engine.begin() as c:
        assert c.execute(text("SELECT current_database()")).scalar_one().endswith("_test")
        c.execute(CreateSchema(schema))
    eng = create_engine(pg_engine.url, connect_args={
        "options": "-csearch_path=" + schema + " -cstatement_timeout=10000 -clock_timeout=5000",
    })
    try:
        with eng.begin() as c:
            c.execute(text(_PRED_DDL.replace("DEFAULT 1", "DEFAULT TRUE")))
            c.execute(text(
                "CREATE TABLE oracle_models (name TEXT PRIMARY KEY, predictions_made INTEGER DEFAULT 0, "
                "hits INTEGER DEFAULT 0, misses INTEGER DEFAULT 0, partials INTEGER DEFAULT 0, "
                "cumulative_pnl DOUBLE PRECISION DEFAULT 0, last_updated TIMESTAMPTZ)"
            ))
            c.execute(text("INSERT INTO oracle_models (name) VALUES ('m')"))
            c.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)"))
            c.execute(text(
                "CREATE TABLE raw_series (id SERIAL PRIMARY KEY, series_id TEXT, source_id INTEGER, "
                "obs_date DATE, value DOUBLE PRECISION, pull_timestamp TIMESTAMPTZ, "
                "pull_status TEXT, raw_payload JSONB)"
            ))
            c.execute(text("INSERT INTO source_catalog (id, name) VALUES (1, 'TIINGO'), (2, 'yfinance')"))
            _raw(c, "YF:SPY:close", 1, TUE, 101.0, _ny(TUE, 19))
            _pred(c, "race", "SPY", TUE, keep=True)
        lessons = []
        barrier = Barrier(2, timeout=5)

        @event.listens_for(eng, "after_cursor_execute")
        def after_select(conn, cursor, statement, parameters, context, executemany):
            if statement.lstrip().startswith("SELECT id,") and "FROM oracle_predictions" in statement:
                barrier.wait()

        def run(which):
            if which == "hourly":
                return grade_due_predictions(
                    eng, now=_ny(TUE, 20), on_committed=lessons.extend,
                ).summary()["total"]
            obj = _scheduled_oracle(eng)
            obj._write_verdict_lessons = lambda rows: lessons.extend(rows) or len(rows)
            return obj.score_expired_predictions(now=_ny(TUE, 20))["total"]

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(run, "scheduled"), pool.submit(run, competitor)]
            assert sorted(f.result(timeout=15) for f in futures) == [0, 1]
        assert len(lessons) == 1
        with eng.connect() as c:
            assert c.execute(text("SELECT predictions_made, hits FROM oracle_models")).one() == (1, 1)
            assert c.execute(text("SELECT actual_price, verdict FROM oracle_predictions")).one() == (101.0, "hit")
    finally:
        eng.dispose()
        with pg_engine.begin() as c:
            c.execute(DropSchema(schema, cascade=True))


# ── hindsight rescore ───────────────────────────────────────────────────────

def _seed_rescore(eng) -> None:
    with eng.begin() as c:
        bug = sot.NOTE_NO_PRICE
        _pred(c, "r-hit", "SPY", SAT, verdict="no_data", notes=bug, entry=750.0, expected=0.5)
        _pred(c, "r-miss", "SPY", TUE, verdict="no_data", notes=bug, entry=760.0)
        _pred(c, "r-dup", "SPY", TUE, verdict="no_data", notes=bug, entry=700.0, keep=0)
        _pred(c, "r-none", "ZZZ", TUE, verdict="no_data", notes=bug)              # no closes
        _pred(c, "r-neutral", "SPY", TUE, verdict="no_data", direction="NEUTRAL",
              notes="NEUTRAL direction is unscorable")
        _pred(c, "r-official", "SPY", MON, verdict="hit", entry=740.0)
        _raw(c, "YF:SPY:close", 1, FRI, 755.72, _ny(FRI, 19, 30))
        _raw(c, "YF:SPY:close", 1, MON, 752.10, _ny(MON, 19, 30))
        _raw(c, "YF:SPY:close", 1, TUE, 754.35, _ny(TUE, 19, 30))


def _snapshot(eng) -> list[tuple]:
    with eng.connect() as c:
        return [tuple(r) for r in c.execute(text("SELECT * FROM oracle_predictions ORDER BY id"))]


RUN = datetime(2026, 11, 20, tzinfo=UTC)


def test_rescore_dry_run_projects_and_writes_nothing():
    eng = _pred_engine()
    _seed_rescore(eng)
    before = _snapshot(eng)
    proj = sot.rescore_no_data(eng, apply=False, now=RUN)
    assert proj["mode"] == "dry_run" and proj["rows_appended"] == 0
    assert proj["tally"]["dedup_keep"] == {"candidates": 3, "hit": 1, "miss": 1, "still_no_price": 1}
    assert proj["tally"]["other"] == {"candidates": 1, "hit": 1}
    assert proj["official_scored_expiry_dates"] == 1
    assert proj["rescored_expiry_dates"] == 2
    assert proj["expiry_dates_scored_combined"] == 3
    assert proj["rows_to_append"] == 3
    assert _snapshot(eng) == before
    with eng.connect() as c:
        assert not sot._rescore_table_exists(c)


def test_rescore_apply_is_additive_idempotent_and_marked_hindsight():
    eng = _pred_engine()
    _seed_rescore(eng)
    before = _snapshot(eng)
    first = sot.rescore_no_data(eng, apply=True, now=RUN)
    second = sot.rescore_no_data(eng, apply=True, now=RUN)
    assert first["rows_appended"] == 3
    assert second["rows_appended"] == 0 and second["rows_to_append"] == 0
    assert second["tally"]["dedup_keep"]["already_rescored"] == 2
    assert _snapshot(eng) == before, "oracle_predictions must never be updated by a rescore"
    with eng.connect() as c:
        rows = c.execute(text(
            "SELECT prediction_id, verdict, score_class, official, scoring_version, "
            "price_session_date, actual_price, expiry_rule FROM oracle_prediction_rescores "
            "ORDER BY prediction_id"
        )).fetchall()
        models = c.execute(text("SELECT predictions_made FROM oracle_models")).scalar()
    assert [r[0] for r in rows] == ["r-dup", "r-hit", "r-miss"]
    by_id = {r[0]: r for r in rows}
    assert by_id["r-hit"][1] == "hit" and by_id["r-hit"][6] == 755.72   # Saturday -> Friday close
    assert str(by_id["r-hit"][5]) == "2026-10-30"
    assert by_id["r-miss"][1] == "miss"
    for r in rows:
        assert r[2] == "exploratory_hindsight" and not r[3]
        assert r[4] == sot.RESCORE_SCORING_VERSION and r[7] == sot.EXPIRY_CLOSE_RULE
    assert models == 0, "a rescore must never touch oracle_models"


def test_frozen_rescore_still_selects_no_price_rows_with_the_graders_tag():
    """The frozen query matched NOTE_NO_PRICE by equality; tagged notes still match.

    A row the grader closes as No data stores ``<legacy note> [rule, reason=..]``.
    The candidate query matches the legacy note bare or followed by the tag,
    and nothing else that merely starts with the same words.
    """
    eng = _pred_engine()
    with eng.begin() as c:
        _pred(c, "tagged", "SPY", TUE, entry=750.0)
        _pred(c, "bare", "SPY", TUE, entry=750.0, verdict="no_data", notes=sot.NOTE_NO_PRICE)
        _pred(c, "lookalike", "SPY", TUE, entry=750.0, verdict="no_data",
              notes=sot.NOTE_NO_PRICE + " (checked by hand)")
    graded = grade_due_predictions(eng, now=_ny(TUE + timedelta(days=5), 20)).summary()
    assert graded["no_data_by_reason"] == {"no_price": 1}
    with eng.connect() as c:
        tagged = c.execute(text("SELECT score_notes FROM oracle_predictions WHERE id = 'tagged'")).scalar()
    assert tagged.startswith(sot.NOTE_NO_PRICE + " [oracle_expiry_close_v3, reason=no_price")
    with eng.begin() as c:
        _raw(c, "YF:SPY:close", 1, TUE, 754.35, _ny(TUE, 19, 30))
    proj = sot.rescore_no_data(eng, apply=False, now=RUN)
    assert proj["tally"]["dedup_keep"] == {"candidates": 2, "partial": 2}   # 750 -> 754.35
    assert proj["rows_to_append"] == 2


def test_rescore_table_refuses_an_official_row():
    eng = _pred_engine()
    with eng.begin() as c:
        c.execute(text(sot._RESCORE_DDL))
    row = {
        "prediction_id": "x", "scoring_version": "v", "prior_verdict": "no_data",
        "prior_score_notes": None, "verdict": "hit", "entry_price": 1.0, "actual_price": 2.0,
        "actual_move_pct": 100.0, "pnl_pct": 100.0, "price_session_date": FRI,
        "price_source": "TIINGO", "price_pull_timestamp": None, "expiry_rule": "r",
        "notes": None, "rescored_at": RUN,
    }
    official = sot._RESCORE_INSERT.replace(":score_class, FALSE", ":score_class, TRUE")
    with pytest.raises(IntegrityError), eng.begin() as c:
        c.execute(text(official), {**row, "score_class": sot.RESCORE_SCORE_CLASS})
    with pytest.raises(IntegrityError), eng.begin() as c:
        c.execute(text(sot._RESCORE_INSERT), {**row, "score_class": "official"})


def test_e2_scoreboard_never_reads_rescored_rows():
    hits = [p for p in (REPO_ROOT / "evals").rglob("*")
            if p.is_file() and sot.RESCORE_TABLE in p.read_text(encoding="utf-8", errors="ignore")]
    assert hits == []


def test_apply_requires_rescore_mode():
    with pytest.raises(SystemExit):
        sot._parse_args(["--apply"])
