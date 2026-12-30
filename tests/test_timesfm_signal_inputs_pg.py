"""inference/timesfm_service.py feeds TimesFM one current value per day (R1, #1084).

``resolved_series`` holds one row per pull of a day. ``_extract_signals`` used to
return every one of them, rows retracted in ``resolved_series_retractions`` and
days after today included, so a day pulled ten times read as ten days of history.
Skips without PostgreSQL (``GRID_TEST_DB_URL``).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from inference import timesfm_service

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
TODAY = datetime.now(timezone.utc).date()
DAYS = [TODAY - timedelta(days=n) for n in range(80, 0, -1)]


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

    (signal,) = timesfm_service._extract_signals(db)

    assert signal["dates"] == DAYS
    assert signal["values"] == [200.0 + i for i in range(len(DAYS))]
    assert (signal["feature_id"], signal["name"], signal["family"]) == (fid, "xlp_full", "equity")


def test_a_retracted_row_gives_way_to_the_row_under_it(db):
    """gold_full's case: a stock's price sits on top of a correct gold price."""
    fid = _feature(db, "gold_full")
    _put(db, fid, [(d, d, 4500.0) for d in DAYS])
    _put(db, fid, [(DAYS[-1], TODAY, 42.0)])
    _retract(db, fid, DAYS[-1], TODAY)

    (signal,) = timesfm_service._extract_signals(db)

    assert signal["values"] == [4500.0] * len(DAYS)


def test_a_day_with_only_retracted_rows_is_absent(db):
    fid = _feature(db, "xlre_full")
    _put(db, fid, [(d, d, 40.0) for d in DAYS])
    _retract(db, fid, DAYS[10], DAYS[10])

    (signal,) = timesfm_service._extract_signals(db)

    assert signal["dates"] == DAYS[:10] + DAYS[11:]


def test_repeat_pulls_do_not_make_a_short_series_long_enough(db):
    fid = _feature(db, "new_listing_full")
    short = DAYS[-10:]
    _put(db, fid, [(d, d + timedelta(days=k), 10.0) for d in short for k in range(10)
                   if d + timedelta(days=k) <= TODAY])
    _put(db, fid, [(d, TODAY + timedelta(days=30), 10.0) for d in short])

    assert timesfm_service._extract_signals(db, min_length=len(short) + 1) == []
    assert len(timesfm_service._extract_signals(db, min_length=len(short))) == 1


def test_only_eligible_features_unless_ids_are_given_and_batches_keep_them_apart(db, monkeypatch):
    monkeypatch.setattr(timesfm_service, "EXTRACT_BATCH_FEATURES", 2)
    fids = [_feature(db, f"f{i}") for i in range(5)]
    hidden = _feature(db, "retired", eligible=False)
    empty = _feature(db, "no_rows")
    for i, fid in enumerate([*fids, hidden]):
        _put(db, fid, [(d, d, float(i)) for d in DAYS])

    got = timesfm_service._extract_signals(db)
    assert [(s["feature_id"], set(s["values"])) for s in got] == [(f, {float(i)}) for i, f in enumerate(fids)]
    assert [s["feature_id"] for s in timesfm_service._extract_signals(db, feature_ids=[hidden, empty])] == [hidden]


def test_days_after_today_are_not_history(db):
    """ephemeris_* features store computed values out to 2100."""
    fid = _feature(db, "ephemeris_tithi_index")
    _put(db, fid, [(d, d, 21.0) for d in DAYS])
    _put(db, fid, [(TODAY + timedelta(days=n), TODAY, 0.0) for n in range(1, 40)])

    (signal,) = timesfm_service._extract_signals(db)

    assert signal["dates"] == DAYS
    assert signal["values"][-1] == 21.0
