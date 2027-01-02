"""inference/timesfm_service.py: what TimesFM reads, and which forecasts count (R1, #1084).

``resolved_series`` holds one row per pull of a day. ``_extract_signals`` used to
return every one of them, rows retracted in ``resolved_series_retractions`` and
days after today included, so a day pulled ten times read as ten days of history.

Each full run is stored whole as one edition, and readers use the newest edition
of the current method only. The old ``signal_forecasts`` table must have no say.
The forecasts come from a stand-in model. Skips without PostgreSQL
(``GRID_TEST_DB_URL``).
"""

from __future__ import annotations

import importlib.util
import sys
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import numpy as np
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from analysis.thesis_scorer import _score_timesfm_consensus
from inference import timesfm_service
from timeseries import _model_pool

_DDL = (
    """CREATE TABLE feature_registry (
           id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, family TEXT NOT NULL,
           model_eligible BOOLEAN NOT NULL)""",
    """CREATE TABLE resolved_series (
           id BIGSERIAL PRIMARY KEY, feature_id INTEGER NOT NULL REFERENCES feature_registry(id),
           obs_date DATE NOT NULL, release_date DATE NOT NULL, vintage_date DATE NOT NULL,
           value DOUBLE PRECISION NOT NULL, UNIQUE (feature_id, obs_date, vintage_date))""",
    """CREATE TABLE resolved_series_retractions (
           feature_id INTEGER NOT NULL, obs_date DATE NOT NULL, vintage_date DATE NOT NULL,
           retracted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), reason TEXT NOT NULL, run_tag TEXT NOT NULL,
           UNIQUE (feature_id, obs_date, vintage_date))""",
)
ROOT = Path(__file__).resolve().parents[1]
MIGRATION = ROOT / "migrations/versions/signal_fc_editions_20261230.py"
OLD_TABLE = ROOT / "migrations/add_signal_forecasts.sql"
TODAY = datetime.now(timezone.utc).date()
DAYS = [TODAY - timedelta(days=n) for n in range(80, 0, -1)]


def _upgrade(conn) -> None:
    """Run the real migration's upgrade() on this connection."""
    pytest.importorskip("alembic")
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    spec = importlib.util.spec_from_file_location("signal_fc_editions_20261230", MIGRATION)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with Operations.context(MigrationContext.configure(conn)):
        module.upgrade()


@pytest.fixture()
def db(pg_engine: Engine):
    schema = f"timesfm_inputs_{uuid4().hex[:12]}"
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(pg_engine.url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        with engine.begin() as conn:
            for ddl in _DDL:
                conn.execute(text(ddl))
            conn.exec_driver_sql(OLD_TABLE.read_text(encoding="utf-8"))
            _upgrade(conn)
        yield engine
    finally:
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))


def _feature(engine: Engine, name: str, eligible: bool = True) -> int:
    with engine.begin() as conn:
        return conn.execute(
            text("INSERT INTO feature_registry (name, family, model_eligible) VALUES (:n, 'equity', :e) RETURNING id"),
            {"n": name, "e": eligible}).scalar_one()


def _put(engine: Engine, fid: int, rows: list[tuple[date, date, float]]) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO resolved_series (feature_id, obs_date, release_date, vintage_date, value) "
                 "VALUES (:f, :o, :v, :v, :x)"),
            [{"f": fid, "o": o, "v": v, "x": x} for o, v, x in rows])


def _retract(engine: Engine, fid: int, obs: date, vintage: date) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO resolved_series_retractions (feature_id, obs_date, vintage_date, reason, run_tag) "
                 "VALUES (:f, :o, :v, 'wrong price', 'test')"), {"f": fid, "o": obs, "v": vintage})


def test_each_day_is_one_observation_with_its_newest_value(db):
    fid = _feature(db, "xlp_full")
    _put(db, fid, [(d, d, 100.0 + i) for i, d in enumerate(DAYS)])
    _put(db, fid, [(d, TODAY, 200.0 + i) for i, d in enumerate(DAYS)])

    (signal,) = timesfm_service._extract_signals(db).signals

    assert signal["dates"] == DAYS
    assert signal["values"] == [200.0 + i for i in range(len(DAYS))]
    assert (signal["feature_id"], signal["name"], signal["family"]) == (fid, "xlp_full", "equity")


def test_a_retracted_row_gives_way_to_the_row_under_it(db):
    """gold_full's case: a stock's price sits on top of a correct gold price."""
    fid = _feature(db, "gold_full")
    _put(db, fid, [(d, d, 4500.0) for d in DAYS])
    _put(db, fid, [(DAYS[-1], TODAY, 42.0)])
    _retract(db, fid, DAYS[-1], TODAY)

    (signal,) = timesfm_service._extract_signals(db).signals

    assert signal["values"] == [4500.0] * len(DAYS)


def test_a_day_with_only_retracted_rows_is_absent(db):
    fid = _feature(db, "xlre_full")
    _put(db, fid, [(d, d, 40.0) for d in DAYS])
    _retract(db, fid, DAYS[10], DAYS[10])

    (signal,) = timesfm_service._extract_signals(db).signals

    assert signal["dates"] == DAYS[:10] + DAYS[11:]


def test_repeat_pulls_do_not_make_a_short_series_long_enough(db):
    fid = _feature(db, "new_listing_full")
    short = DAYS[-10:]
    _put(db, fid, [(d, d + timedelta(days=k), 10.0) for d in short for k in range(10)
                   if d + timedelta(days=k) <= TODAY])
    _put(db, fid, [(d, TODAY + timedelta(days=30), 10.0) for d in short])

    assert timesfm_service._extract_signals(db, min_length=len(short) + 1).signals == []
    assert len(timesfm_service._extract_signals(db, min_length=len(short)).signals) == 1


def test_only_eligible_features_unless_ids_are_given_and_batches_keep_them_apart(db, monkeypatch):
    monkeypatch.setattr(timesfm_service, "EXTRACT_BATCH_FEATURES", 2)
    fids = [_feature(db, f"f{i}") for i in range(5)]
    hidden = _feature(db, "retired", eligible=False)
    empty = _feature(db, "no_rows")
    for i, fid in enumerate([*fids, hidden]):
        _put(db, fid, [(d, d, float(i)) for d in DAYS])

    got = timesfm_service._extract_signals(db).signals
    assert [(s["feature_id"], set(s["values"])) for s in got] == [(f, {float(i)}) for i, f in enumerate(fids)]
    assert [s["feature_id"] for s in timesfm_service._extract_signals(db, feature_ids=[hidden, empty]).signals] == [hidden]


def test_days_after_today_are_not_history(db):
    """ephemeris_* features store computed values out to 2100."""
    fid = _feature(db, "ephemeris_tithi_index")
    _put(db, fid, [(d, d, 21.0) for d in DAYS])
    _put(db, fid, [(TODAY + timedelta(days=n), TODAY, 0.0) for n in range(1, 40)])

    (signal,) = timesfm_service._extract_signals(db).signals

    assert signal["dates"] == DAYS
    assert signal["values"][-1] == 21.0


def test_nan_and_infinite_values_are_left_out_and_counted(db):
    fid = _feature(db, "xlb_full")
    _put(db, fid, [(d, d, 100.0) for d in DAYS])
    _put(db, fid, [(DAYS[0], TODAY, float("nan")), (DAYS[1], TODAY, float("inf"))])
    read = timesfm_service._extract_signals(db)
    assert read.nonfinite == 2
    assert read.signals[0]["dates"] == DAYS[2:]
    assert read.read_started_at <= read.read_finished_at
    assert timesfm_service._extract_signals(db, min_length=len(DAYS)).withheld == {"xlb_full": "78 usable days, 80 needed"}


# ── Editions ─────────────────────────────────────────────────────────


class _Model:
    """Forecasts a constant multiple of each series' last value."""

    def __init__(self, factor: float = 1.1) -> None:
        self.factor = factor
        self.runs = 0

    def forecast(self, horizon: int, inputs: list[np.ndarray]):
        self.runs += 1
        point = np.array([[a[-1] * self.factor] * horizon for a in inputs])
        return point, np.repeat(point[:, :, None], 10, axis=2)


@pytest.fixture()
def model(monkeypatch) -> _Model:
    fake = _Model()
    monkeypatch.setattr(_model_pool, "_model", fake)
    monkeypatch.setattr(_model_pool, "_model_version", timesfm_service.MODEL_VERSION)
    monkeypatch.setattr(_model_pool, "_model_context", timesfm_service.DEFAULT_CONTEXT)
    return fake


def _long(engine: Engine, name: str) -> int:
    fid = _feature(engine, name)
    _put(engine, fid, [(d, d, 100.0) for d in DAYS])
    return fid


def _old_writer(engine: Engine, fid: int, name: str, direction: str = "DOWN") -> None:
    """What a process on the release before this change writes."""
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO signal_forecasts (feature_id, feature_name, horizon, point_forecast, quantile_10, "
            "quantile_50, quantile_90, last_observed, last_obs_date, forecast_start_date, direction, "
            "expected_move_pct, confidence_band_pct, generated_at) "
            "VALUES (:f, :n, 30, '{1}', '{1}', '{1}', '{1}', 1, :d, :d, :dir, -50, 1, NOW()) "
            "ON CONFLICT (feature_id) DO UPDATE SET direction = EXCLUDED.direction, generated_at = NOW()"),
            {"f": fid, "n": name, "d": TODAY, "dir": direction})


def _count(engine: Engine, table: str) -> int:
    with engine.connect() as conn:
        return conn.execute(text(f'SELECT count(*) FROM "{table}"')).scalar_one()


def test_a_fresh_old_row_neither_votes_nor_stops_the_first_new_run(db, model):
    fid = _long(db, "aapl_full")
    _old_writer(db, fid, "aapl_full")
    before = timesfm_service.get_forecast_summary(db)
    assert (before["total_forecasted"], before["consensus"], before["up_pct"]) == (0, "UNKNOWN", None)
    assert timesfm_service.get_forecast(db, "aapl_full") is None
    assert timesfm_service.get_forecasts_by_family(db, "equity") == []
    assert _score_timesfm_consensus(db, 0.5)["status"] == "no_data"

    assert len(timesfm_service.forecast_signals(db)) == 1
    after = timesfm_service.get_forecast_summary(db)
    assert after["direction_counts"] == {"UP": {"count": 1, "avg_move": 10.0, "avg_band": 0.0}}
    assert after["edition"]["method"] == timesfm_service.INPUT_METHOD
    assert after["edition"]["context"] == 512
    assert _count(db, "signal_forecasts") == 1  # history stays


def test_an_old_writer_after_the_new_run_changes_nothing(db, model):
    fid = _long(db, "aapl_full")
    timesfm_service.forecast_signals(db)
    _old_writer(db, fid, "aapl_full")
    assert timesfm_service.get_forecast_summary(db)["down_pct"] == 0
    assert timesfm_service.get_forecast(db, "aapl_full")["direction"] == "UP"


def test_a_feature_that_drops_out_is_named_and_loses_its_vote(db, model):
    keep, drop = _long(db, "keep_full"), _long(db, "tga_drawdown")
    timesfm_service.forecast_signals(db)
    assert timesfm_service.get_forecast_summary(db)["total_forecasted"] == 2
    for day in DAYS[:40]:
        _retract(db, drop, day, day)
    timesfm_service.forecast_signals(db, force=True)
    summary = timesfm_service.get_forecast_summary(db)
    assert summary["total_forecasted"] == 1
    assert summary["without_forecast"] == {"tga_drawdown": "40 usable days, 64 needed"}
    assert timesfm_service.get_forecast(db, "tga_drawdown") is None
    assert timesfm_service.get_forecast(db, "keep_full")["feature_id"] == keep


def test_eligibility_is_read_now_not_when_the_run_was_made(db, model):
    gone = _long(db, "gone_full")
    _long(db, "keep_full")
    timesfm_service.forecast_signals(db)
    with db.begin() as conn:
        conn.execute(text("UPDATE feature_registry SET model_eligible = false WHERE id = :f"), {"f": gone})
    _long(db, "new_full")
    summary = timesfm_service.get_forecast_summary(db)
    assert summary["total_forecasted"] == 1
    assert summary["without_forecast"] == {"new_full": "not in the latest run"}
    assert timesfm_service.get_forecast(db, "gone_full") is None
    assert [f["feature_name"] for f in timesfm_service.get_forecasts_by_family(db, "equity")] == ["keep_full"]


def test_a_run_that_fails_halfway_leaves_the_last_edition_whole(db, model, monkeypatch):
    _long(db, "a_full")
    bad = _long(db, "b_full")
    timesfm_service.forecast_signals(db)
    first = timesfm_service.get_forecast_summary(db)["edition"]["id"]
    monkeypatch.setattr(model, "factor", 0.5)
    with db.begin() as conn:  # the second forecast of the next run cannot be stored
        conn.execute(text(f"ALTER TABLE signal_forecast_edition_values ADD CHECK (feature_id <> {bad} OR direction = 'UP')"))
    with pytest.raises(Exception, match="violates check constraint"):
        timesfm_service.forecast_signals(db, force=True)
    summary = timesfm_service.get_forecast_summary(db)
    assert (summary["edition"]["id"], summary["up_pct"], summary["total_forecasted"]) == (first, 100.0, 2)
    assert _count(db, "signal_forecast_editions") == 1


@pytest.mark.parametrize(("column", "value"), [
    ("input_method", "every-stored-row/0"), ("model_version", "v1:x"), ("context_length", 2048), ("horizon", 7),
])
def test_an_edition_made_another_way_is_not_read(db, model, column, value):
    _long(db, "a_full")
    timesfm_service.forecast_signals(db)
    with db.begin() as conn:
        conn.execute(text(f"UPDATE signal_forecast_editions SET {column} = :v"), {"v": value})
    assert timesfm_service.get_forecast_summary(db)["total_forecasted"] == 0
    assert len(timesfm_service.forecast_signals(db)) == 1  # and does not count as fresh


def test_a_fresh_edition_is_not_repeated_and_an_old_one_is_not_used(db, model):
    _long(db, "a_full")
    timesfm_service.forecast_signals(db)
    assert timesfm_service.forecast_signals(db) == []
    assert model.runs == 1
    with db.begin() as conn:
        conn.execute(text("UPDATE signal_forecast_editions SET read_started_at = NOW() - INTERVAL '25 hours'"))
    assert timesfm_service.get_forecast_summary(db)["consensus"] == "UNKNOWN"
    assert timesfm_service.get_forecast(db, "a_full") is None


def test_only_a_full_default_run_is_stored(db, model):
    fid = _long(db, "a_full")
    assert len(timesfm_service.forecast_signals(db, feature_ids=[fid])) == 1
    assert len(timesfm_service.forecast_signals(db, horizon=7)) == 1
    assert _count(db, "signal_forecast_editions") == 0


def test_a_model_loaded_with_another_context_is_refused(db, model, monkeypatch):
    _long(db, "a_full")
    monkeypatch.setattr(_model_pool, "_model_context", 2048)
    with pytest.raises(RuntimeError, match="context 2048"):
        timesfm_service.forecast_signals(db)
    monkeypatch.setattr(_model_pool, "_model_context", 512)
    monkeypatch.setattr(_model_pool, "_model_version", "v1:google/timesfm-1.0-200m-pytorch")
    with pytest.raises(RuntimeError, match="v1:google"):
        timesfm_service.forecast_signals(db)
    assert _count(db, "signal_forecast_editions") == 0


def test_a_non_finite_forecast_is_withheld_not_flat(db, model, monkeypatch):
    _long(db, "a_full")
    monkeypatch.setattr(model, "factor", float("nan"))
    assert timesfm_service.forecast_signals(db) == []
    summary = timesfm_service.get_forecast_summary(db)
    assert summary["total_forecasted"] == 0
    assert summary["without_forecast"] == {"a_full": "the model returned a non-finite forecast"}


def test_older_inputs_stored_later_do_not_win(db, model, monkeypatch):
    """Hermes and the cron job can overlap: the first to read may be the last to store."""
    _long(db, "a_full")
    timesfm_service.forecast_signals(db)
    newest = timesfm_service.get_forecast_summary(db)["edition"]["id"]
    late = timesfm_service._extract_signals(db)
    early = late.read_started_at - timedelta(hours=1)
    slow = replace(late, read_started_at=early, read_finished_at=early)
    monkeypatch.setattr(timesfm_service, "_extract_signals", lambda *a, **k: slow)
    monkeypatch.setattr(model, "factor", 0.5)
    timesfm_service.forecast_signals(db, force=True)
    summary = timesfm_service.get_forecast_summary(db)
    assert _count(db, "signal_forecast_editions") == 2
    assert (summary["edition"]["id"], summary["up_pct"]) == (newest, 100.0)


def test_age_counts_from_the_read_not_from_the_store(db, model):
    _long(db, "a_full")
    timesfm_service.forecast_signals(db)
    with db.begin() as conn:
        conn.execute(text("UPDATE signal_forecast_editions SET read_started_at = NOW() - INTERVAL '5 hours', "
                          "generated_at = NOW()"))
    assert timesfm_service.get_forecast(db, "a_full")["age_hours"] == 5.0
    assert len(timesfm_service.forecast_signals(db)) == 1


@pytest.mark.parametrize("column", ["read_finished_at", "generated_at"])
def test_an_edition_from_the_future_is_refused(db, model, column):
    _long(db, "a_full")
    timesfm_service.forecast_signals(db)
    with db.begin() as conn:
        conn.execute(text(f"UPDATE signal_forecast_editions SET {column} = NOW() + INTERVAL '1 hour'"))
    assert timesfm_service.get_forecast_summary(db)["consensus"] == "UNKNOWN"


def test_the_thesis_verdict_names_its_run_and_what_is_missing(db, model):
    _long(db, "a_full")
    timesfm_service.forecast_signals(db)
    whole = _score_timesfm_consensus(db, 0.5)
    assert whole["data_point"] == "1 of 1 eligible signals: 100% UP, 0% DOWN"
    assert whole["receipt"]["partial"] is False

    _feature(db, "no_rows")
    timesfm_service.forecast_signals(db, force=True)
    part = _score_timesfm_consensus(db, 0.5)
    assert part["data_point"] == "1 of 2 eligible signals (partial): 100% UP, 0% DOWN"
    assert (part["status"], part["score"]) == ("active", whole["score"])
    receipt = part["receipt"]
    assert (receipt["eligible_features"], receipt["forecast_features"], receipt["withheld_features"]) == (2, 1, 1)
    assert (receipt["method"], receipt["model"]) == (timesfm_service.INPUT_METHOD, timesfm_service.MODEL_VERSION)
    assert receipt["read_started_at"] <= receipt["read_finished_at"]


def test_the_pool_reports_the_context_the_library_compiled(monkeypatch):
    loaded = SimpleNamespace(forecast_config=SimpleNamespace(max_context=1024))
    for name in ("_model", "_model_version", "_model_context"):
        monkeypatch.setattr(_model_pool, name, None)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(set_float32_matmul_precision=lambda _p: None))
    monkeypatch.setattr(_model_pool, "_try_load_v25", lambda *a: (loaded, timesfm_service.MODEL_VERSION))
    _model_pool.get_timesfm_model(context_len=1000)
    assert _model_pool.loaded_context_length() == 1024
