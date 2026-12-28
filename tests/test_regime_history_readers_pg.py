"""The AstroGrid and baseline-prediction readers of ``regime_history``, on the table schema.sql declares.

Until 2026-12-21 they selected ``regime_label``, ``label`` and ``detected_at``, columns the table has never had,
and hid the error, so AstroGrid always showed no market regime and the baseline prompt never carried one.
"""

from __future__ import annotations

import asyncio
import importlib
import inspect
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

ROOT = Path(__file__).resolve().parents[1]
COPIES = ("api.routers.astrogrid", "astrogrid_api.astrogrid")   # the standalone app keeps its own copy


def _module(copy: str, part: str):
    return importlib.import_module(f"{copy}_{part}")


@pytest.fixture()
def engine(pg_engine: Engine):
    """A throwaway schema holding schema.sql's ``regime_history`` and ``regime_history_revisions``."""
    schema_sql = (ROOT / "schema.sql").read_text(encoding="utf-8")
    schema = f"regime_readers_{uuid4().hex[:12]}"
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    scratch = create_engine(pg_engine.url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        with scratch.begin() as conn:
            for table in ("regime_history", "regime_history_revisions"):
                ddl = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \(.*?\n\);", schema_sql, re.S).group(0)
                conn.execute(text(ddl))
        yield scratch
    finally:
        scratch.dispose()
        with pg_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))


def _label(engine: Engine, day: date, regime: str, *, written: datetime, confidence: float | None = 0.8,
           data_as_of: date | None = None) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO regime_history (obs_date, regime, confidence, source, data_as_of, created_at) "
                 "VALUES (:day, :regime, :confidence, 'test', :data_as_of, :written)"),
            {"day": day, "regime": regime, "confidence": confidence, "data_as_of": data_as_of, "written": written},
        )


def _at(day: date, hour: int = 16) -> datetime:
    return datetime(day.year, day.month, day.day, hour, tzinfo=timezone.utc)


MON, TUE, WED = date(2026, 12, 14), date(2026, 12, 15), date(2026, 12, 16)


@pytest.mark.parametrize("copy", COPIES)
def test_market_regime_is_the_newest_label_for_the_day_or_before(engine: Engine, copy: str) -> None:
    read = _module(copy, "helpers")._get_market_regime
    assert read(engine, WED) == (None, None)
    _label(engine, MON, "GROWTH", written=_at(MON))
    _label(engine, TUE, "NEUTRAL", written=_at(TUE))
    assert read(engine, MON - timedelta(days=1)) == (None, None)
    assert read(engine, MON) == ("GROWTH", None)      # no bias number is defined for this label
    assert read(engine, TUE) == ("NEUTRAL", 0.0)
    assert read(engine, WED) == ("NEUTRAL", 0.0)


@pytest.mark.parametrize("copy", COPIES)
def test_market_regime_of_a_past_day_ignores_what_was_written_later(engine: Engine, copy: str) -> None:
    read = _module(copy, "helpers")._get_market_regime
    _label(engine, MON, "GROWTH", written=_at(MON))
    _label(engine, TUE, "CRISIS", written=_at(WED))   # Tuesday's label, replaced on Wednesday
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO regime_history_revisions (obs_date, regime, created_at, superseded_at, "
                 "superseded_by_xid, operation, reason, run_tag, attributed) "
                 "VALUES (:day, 'FRAGILE', :written, :superseded, '1', 'UPDATE', 'test', 'test', TRUE)"),
            {"day": TUE, "written": _at(TUE), "superseded": _at(WED)},
        )
    assert read(engine, TUE)[0] == "FRAGILE"
    assert read(engine, WED)[0] == "CRISIS"


@pytest.mark.parametrize("copy", COPIES)
def test_market_regime_backfilled_later_is_not_a_past_days_label(engine: Engine, copy: str) -> None:
    read = _module(copy, "helpers")._get_market_regime
    _label(engine, MON, "GROWTH", written=_at(WED))
    assert read(engine, MON) == (None, None)
    assert read(engine, WED)[0] == "GROWTH"


@pytest.mark.parametrize("copy", COPIES)
def test_timeline_lists_each_change_of_label_once(engine: Engine, copy: str, monkeypatch) -> None:
    celestial = _module(copy, "celestial")
    monkeypatch.setattr(celestial, "get_db_engine", lambda: engine)
    for day, label in ((MON, "GROWTH"), (TUE, "growth"), (WED, "FRAGILE")):
        _label(engine, day, label, written=_at(day))
    out = celestial.get_timeline(start=str(MON), end=str(WED), types="regime", _token="test")
    if inspect.isawaitable(out):
        out = asyncio.run(out)
    assert [(e["date"], e["description"]) for e in out["events"]] == [
        (str(MON), "Market regime: GROWTH"), (str(WED), "Market regime: FRAGILE"),
    ]


def test_baseline_context_carries_the_regime_past_a_failed_read(engine: Engine, monkeypatch) -> None:
    baseline = importlib.import_module("scripts.baseline_predictions")
    monkeypatch.setattr(baseline, "engine", engine)
    _label(engine, MON, "GROWTH", written=_at(MON))
    _label(engine, TUE, "FRAGILE", written=_at(TUE), confidence=0.71, data_as_of=MON)
    # The scratch schema has no signal or gamma table, so the reads around this one fail and must not take it down.
    assert baseline.get_grid_context("SPY") == (
        "LATEST REGIME: FRAGILE (conf=71%, label for 2026-12-15, computed from data through 2026-12-14)\n"
        "DEALER GAMMA: not available (the read failed)"
    )
    _label(engine, WED, "CRISIS", written=_at(WED), confidence=None)
    assert "CRISIS (conf=unknown, label for 2026-12-16, computed from data through an unrecorded date)" in (
        baseline.get_grid_context("SPY")
    )


@pytest.mark.parametrize("copy", COPIES)
@pytest.mark.parametrize(("label", "bias", "direction"), [
    ("NEUTRAL", 0.0, "flat"), ("CRISIS", None, None), ("bull", 0.8, "up"), ("bear", -0.85, "down"),
])
def test_a_label_without_a_bias_number_shows_none_not_zero(copy: str, label: str, bias, direction) -> None:
    helpers = _module(copy, "helpers")
    _, field = helpers._build_signal_field({}, {}, [], [], {}, label, bias, {})
    [entry] = [row for row in field if row["key"] == "market_regime"]
    assert (entry["label"], entry["value"], entry["direction"]) == (label, bias, direction)


@pytest.mark.parametrize("copy", COPIES)
def test_a_failed_regime_read_is_logged(copy: str, monkeypatch) -> None:
    helpers = _module(copy, "helpers")
    warnings: list[str] = []
    monkeypatch.setattr(helpers.log, "warning", lambda message, **kw: warnings.append(message.format(**kw)))

    class _Dead:
        def connect(self):
            raise RuntimeError("no database")

    assert helpers._get_market_regime(_Dead(), WED) == (None, None)
    assert warnings == ["AstroGrid: market regime query failed: no database"]
