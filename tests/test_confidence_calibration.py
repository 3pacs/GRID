"""Tests for ``intelligence.confidence_calibration``.

The pure helpers (``_bucket_for``) are tested directly. The DB-touching
paths use a minimal FakeEngine that stores rows in a dict so the full
lookup loop is exercised without postgres.
"""

from __future__ import annotations

import random
import re
from contextlib import contextmanager
from dataclasses import replace
from datetime import date
from typing import Any

import pytest

from intelligence.confidence_calibration import (
    RAW_CURVE_PREFIX,
    UNPROVEN_CEILING,
    GradedCall,
    _bucket_for,
    build_reliability_curves,
    calibrate_confidence,
    calibrate_confidence_default,
    invalidate_cache,
    proven_cells,
    publish_confidence,
)

# ── Pure helper: _bucket_for ─────────────────────────────────────────────


class TestBucketFor:
    def test_lower_edge(self):
        assert _bucket_for(0.0) == (0.0, 0.10)

    def test_mid_buckets(self):
        assert _bucket_for(0.25) == (0.20, 0.30)
        assert _bucket_for(0.55) == (0.50, 0.60)
        assert _bucket_for(0.95) == (0.90, 1.0001)

    def test_upper_edge(self):
        # raw=1.0 lands in the top bucket
        lower, upper = _bucket_for(1.0)
        assert lower == 0.90
        assert upper == 1.0001

    def test_out_of_range_clamped(self):
        # Negative → bottom bucket
        assert _bucket_for(-0.5) == (0.0, 0.10)
        # >1 → top bucket
        assert _bucket_for(1.5) == (0.90, 1.0001)

    def test_bucket_boundaries_are_inclusive_lower(self):
        # 0.5 should land in [0.50, 0.60), not [0.40, 0.50)
        assert _bucket_for(0.50) == (0.50, 0.60)


# ── Fake engine: curve rows by stored (prefixed) model name ──────────────


class _Result:
    def __init__(self, rows: list[Any]) -> None:
        self._rows = list(rows)

    def fetchall(self) -> list[Any]:
        return list(self._rows)


class _FakeEngine:
    """Holds curve rows and graded predictions; a failed ``begin`` block rolls back."""

    def __init__(self, curves=None, predictions=None, fail_on: str | None = None) -> None:
        self.curves = dict(curves or {})
        self.predictions = list(predictions or [])
        self.fail_on = fail_on
        self.queries: list[str] = []

    @contextmanager
    def connect(self):
        yield self

    @contextmanager
    def begin(self):
        before = dict(self.curves)
        try:
            yield self
        except Exception:
            self.curves = before
            raise

    def execute(self, sql: Any, params: dict[str, Any] | None = None) -> Any:
        statement, params = str(sql).strip(), params or {}
        self.queries.append(statement)
        if self.fail_on and statement.startswith(self.fail_on):
            raise RuntimeError("planted failure")
        if statement.startswith("TRUNCATE"):
            self.curves.clear()
        elif statement.startswith("INSERT INTO confidence_reliability_curves"):
            self.curves[(params["m"], params["lo"])] = (params["n"], params["h"], params["r"])
        elif "FROM confidence_reliability_curves" in statement:
            return _Result([(lo, *v) for (m, lo), v in self.curves.items() if m == params["m"]])
        elif "oracle_predictions" in statement:
            return _Result(self.predictions)
        return _Result([])


@pytest.fixture(autouse=True)
def _clear_cache():
    invalidate_cache()
    yield
    invalidate_cache()


PROVEN = {(RAW_CURVE_PREFIX + "m", 0.60): (200, 140, 0.70)}


class TestPublishConfidence:
    def test_unproven_states_no_edge_and_keeps_the_raw_value(self):
        for raw in (0.51, 0.72, 0.95):
            value, context = publish_confidence(raw, "m", _FakeEngine())
            assert value == UNPROVEN_CEILING
            assert context == {"confidence_raw": raw, "confidence_status": "unproven"}

    def test_unproven_never_raises_a_low_confidence(self):
        assert publish_confidence(0.2, "m", _FakeEngine())[0] == 0.2

    def test_a_proven_cell_states_its_realized_rate(self):
        value, context = publish_confidence(0.63, "m", _FakeEngine(PROVEN))
        assert value == pytest.approx(0.70)
        assert context == {"confidence_raw": 0.63, "confidence_status": "measured"}

    def test_only_the_proven_cell_of_that_model_counts(self):
        assert publish_confidence(0.75, "m", _FakeEngine(PROVEN))[0] == UNPROVEN_CEILING
        assert publish_confidence(0.63, "other", _FakeEngine(PROVEN))[0] == UNPROVEN_CEILING

    def test_rows_of_the_old_self_fed_table_are_ignored(self):
        engine = _FakeEngine({("m", 0.60): (500, 450, 0.90)})
        assert publish_confidence(0.63, "m", engine) == (
            UNPROVEN_CEILING, {"confidence_raw": 0.63, "confidence_status": "unproven"})

    def test_an_unreadable_table_counts_as_unproven(self):
        engine = _FakeEngine(PROVEN, fail_on="SELECT")
        assert publish_confidence(0.63, "m", engine)[0] == UNPROVEN_CEILING


class TestCalibrateConfidence:
    def test_returns_raw_where_nothing_is_proven(self):
        assert calibrate_confidence(0.95, None, _FakeEngine()) == 0.95
        assert calibrate_confidence(0.95, "unknown", _FakeEngine()) == 0.95

    def test_returns_the_rate_of_a_proven_cell_clamped(self):
        assert calibrate_confidence(0.63, "m", _FakeEngine(PROVEN)) == pytest.approx(0.70)
        invalidate_cache()
        assert calibrate_confidence(0.63, "m", _FakeEngine({(RAW_CURVE_PREFIX + "m", 0.60): (9, 9, 1.5)})) == 1.0

    def test_a_running_process_sees_a_rebuild_once_the_cache_ages_out(self, monkeypatch):
        import intelligence.confidence_calibration as mod

        clock = [1000.0]
        monkeypatch.setattr(mod.time, "monotonic", lambda: clock[0])
        engine = _FakeEngine(PROVEN)
        assert calibrate_confidence(0.63, "m", engine) == pytest.approx(0.70)
        engine.curves.clear()
        assert calibrate_confidence(0.63, "m", engine) == pytest.approx(0.70)
        clock[0] += mod.CURVE_CACHE_SECONDS + 1
        assert calibrate_confidence(0.63, "m", engine) == 0.63


# ── Which cells are proven ───────────────────────────────────────────────


def _calls(skilled_raw: float | None, months: int = 8, days: int = 5, seed: int = 0, model: str = "m",
           month_only: int | None = None) -> list[GradedCall]:
    """Each day 30 tickers are called; ``model`` calls 6 of them, right 80% of the time at ``skilled_raw``.

    The market itself swings by month, so a hit rate alone says nothing.
    """
    rng = random.Random(seed)
    calls = []
    for month in range(1, months + 1):
        base = rng.choice((0.25, 0.75))
        for day in range(1, days + 1):
            created, expiry = date(2027, month, day), date(2027, month, 26)
            for k in range(30):
                calls.append(GradedCall("rest", None, rng.random() < base, f"T{k}", True, created, expiry))
            for k in range(30, 36):
                knows = skilled_raw is not None and month_only in (None, month)
                raw = skilled_raw if skilled_raw is not None else 0.65
                calls.append(GradedCall(model, raw, rng.random() < (min(0.98, base + 0.23) if knows else base),
                                        f"T{k}", True, created, expiry))
    return calls


class TestProvenCells:
    def test_a_cell_that_beats_the_other_calls_is_proven(self):
        cells, judged = proven_cells(_calls(0.65))
        assert judged == 1 and list(cells) == [("m", 0.60)]
        n, hits = cells[("m", 0.60)]
        assert n == 8 * 5 * 6 and 0 < hits < n

    def test_a_rising_market_or_luck_is_rarely_proven(self):
        """5% is the design rate; 1,000 other worlds gave 3.9%."""
        assert sum(bool(proven_cells(_calls(None, seed=s))[0]) for s in range(1000, 1200)) <= 18
        everyone_right = [replace(c, hit=True) for c in _calls(0.65)]
        assert proven_cells(everyone_right)[0] == {}

    def test_one_great_month_or_too_few_months_is_not_proof(self):
        assert proven_cells(_calls(0.65, month_only=3))[0] == {}
        assert proven_cells(_calls(0.65, months=5, days=8)) == ({}, 0)

    def test_calls_without_a_raw_value_set_the_bar_but_never_a_cell(self):
        cells, judged = proven_cells([replace(c, raw=None) for c in _calls(0.65)])
        assert cells == {} and judged == 0

    def test_too_few_other_tickers_means_no_comparison(self):
        assert proven_cells([c for c in _calls(0.65) if c.model_name == "m"]) == ({}, 0)

    def test_row_order_does_not_matter(self):
        calls = _calls(0.65)
        shuffled = random.Random(1).sample(calls, len(calls))
        assert proven_cells(shuffled) == proven_cells(calls)


class TestBuildReliabilityCurves:
    @staticmethod
    def _rows(calls):
        return [(c.model_name, None if c.raw is None else str(c.raw), c.hit, c.ticker, c.is_long, c.created, c.expiry)
                for c in calls]

    def test_writes_proven_cells_under_the_raw_name_and_the_oracle_reads_them(self):
        engine = _FakeEngine({("m", 0.60): (99, 99, 1.0)}, self._rows(_calls(0.65)))
        summary = build_reliability_curves(engine)
        assert summary["rows_written"] == 1 and not summary["failed"]
        assert list(engine.curves) == [(RAW_CURVE_PREFIX + "m", 0.60)]
        n, hits, rate = engine.curves[(RAW_CURVE_PREFIX + "m", 0.60)]
        assert rate == pytest.approx(hits / n)
        assert publish_confidence(0.65, "m", engine)[0] == pytest.approx(rate)

    def test_a_table_never_learns_from_what_it_published(self):
        """The stored, already adjusted confidence is not even read."""
        engine = _FakeEngine(predictions=self._rows(_calls(0.65)))
        build_reliability_curves(engine)
        query = next(q for q in engine.queries if "oracle_predictions" in q)
        assert ":raw_key" in query
        assert not re.search(r"(?<![_\w])confidence(?![_\w])", query)

    def test_a_failed_rebuild_keeps_the_previous_table(self):
        engine = _FakeEngine(PROVEN, self._rows(_calls(0.65)), fail_on="INSERT")
        assert build_reliability_curves(engine)["failed"]
        assert engine.curves == PROVEN

    def test_a_malformed_raw_value_is_no_raw_value(self):
        rows = [(m, "NaN" if raw else raw, *rest) for m, raw, *rest in self._rows(_calls(0.65))]
        summary = build_reliability_curves(_FakeEngine(predictions=rows))
        assert summary["calls_with_raw"] == 0 and summary["rows_written"] == 0


# ── calibrate_confidence_default (engine-less wrapper) ───────────────────


class TestCalibrateConfidenceDefault:
    def test_no_model_name_returns_raw(self):
        assert calibrate_confidence_default(0.72, None) == pytest.approx(0.72)
        assert calibrate_confidence_default(0.42, "") == pytest.approx(0.42)

    def test_engine_import_failure_falls_back_to_raw(self, monkeypatch):
        # Simulate `db.get_engine` raising — the wrapper must swallow and
        # return the raw value, never crash the hot path.
        def _boom(*a, **kw):
            raise RuntimeError("db unavailable")

        # Patch the lazy import target so the wrapper's try/except catches it.
        monkeypatch.setitem(
            __import__("sys").modules,
            "db",
            type("M", (), {"get_engine": _boom})(),
        )
        assert calibrate_confidence_default(0.81, "any_model") == pytest.approx(0.81)
