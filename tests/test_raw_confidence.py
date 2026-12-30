"""Tests for ``intelligence.raw_confidence``: the record, and which cells count as proven."""

from __future__ import annotations

import random
import re
from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, time, timezone
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from intelligence import admin_confidence as ac
from intelligence import confidence_calibration as cc
from intelligence import raw_confidence as rc
from intelligence.raw_confidence import GradedCall, build_raw_cells, confidence_context, judge_cells

NY = ZoneInfo("America/New_York")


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
        if statement.startswith("DELETE FROM confidence_reliability_curves"):
            self.curves = {k: v for k, v in self.curves.items() if not k[0].startswith(params["prefix"])}
        elif statement.startswith("INSERT INTO confidence_reliability_curves"):
            self.curves[(params["m"], params["lo"])] = (params["n"], params["h"], params["r"])
        elif "FROM confidence_reliability_curves" in statement:
            return _Result([(lo, *v) for (m, lo), v in self.curves.items() if m == params["m"]])
        elif "oracle_predictions" in statement:
            return _Result(self.predictions)
        return _Result([])


@pytest.fixture(autouse=True)
def _clear_caches():
    rc.invalidate_cache()
    cc.invalidate_cache()
    yield
    rc.invalidate_cache()
    cc.invalidate_cache()


PROVEN = {(rc.RAW_CURVE_PREFIX + "m", 0.60): (200, 140, 0.70)}


def _context(raw, status, measured):
    return {"confidence_raw": raw, "confidence_status": status, "confidence_measured": measured}


class TestConfidenceContext:
    def test_unproven_is_a_label_and_carries_no_number(self):
        assert confidence_context(0.95, "m", _FakeEngine()) == _context(0.95, "unproven", None)

    def test_a_proven_cell_reports_its_realized_rate(self):
        engine = _FakeEngine(PROVEN)
        assert confidence_context(0.63, "m", engine) == _context(0.63, "measured", 0.70)
        assert confidence_context(0.75, "m", engine) == _context(0.75, "unproven", None)
        assert confidence_context(0.63, "other", engine) == _context(0.63, "unproven", None)

    def test_the_self_fed_curve_never_counts_as_measured(self):
        assert confidence_context(0.63, "m", _FakeEngine({("m", 0.60): (500, 450, 0.90)})) == \
            _context(0.63, "unproven", None)

    def test_an_unreadable_table_still_records_the_raw_value(self):
        assert confidence_context(0.63, "m", _FakeEngine(PROVEN, fail_on="SELECT")) == _context(0.63, "unproven", None)

    def test_a_bad_value_never_raises(self):
        for bad in (float("nan"), None, "x"):
            assert confidence_context(bad, "m", _FakeEngine()) == _context(None, "unproven", None)

    def test_the_operational_lookup_never_sees_a_raw_cell(self):
        assert cc.calibrate_confidence(0.63, "m", _FakeEngine(PROVEN)) == 0.63

    def test_a_running_process_sees_a_rebuild_once_the_cache_ages_out(self, monkeypatch):
        clock = [1000.0]
        monkeypatch.setattr(rc.time, "monotonic", lambda: clock[0])
        engine = _FakeEngine(PROVEN)
        assert rc.measured_rate(0.63, "m", engine) == 0.70
        engine.curves.clear()
        assert rc.measured_rate(0.63, "m", engine) == 0.70
        clock[0] += rc.CACHE_SECONDS + 1
        assert rc.measured_rate(0.63, "m", engine) is None


def _calls(skilled_raw: float | None, months: int = 8, days: int = 5, seed: int = 0, model: str = "m",
           month_only: int | None = None) -> list[GradedCall]:
    """Each day 36 tickers are called; ``model`` calls 6 of them, more often right when it has skill.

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


def _proven(calls) -> list[tuple[str, float]]:
    return [(c.model_name, c.bucket_lower) for c in judge_cells(calls) if c.status == "proven"]


class TestJudgeCells:
    def test_a_cell_that_beats_the_other_calls_is_proven(self):
        [cell] = judge_cells(_calls(0.65))
        assert (cell.model_name, cell.bucket_lower, cell.status) == ("m", 0.60, "proven")
        assert (cell.calls, cell.days, cell.months) == (8 * 5 * 6, 40, 8)
        assert cell.excess > 0.1 and cell.p < rc.PROOF_ALPHA

    def test_a_rising_market_or_luck_is_rarely_proven(self):
        """5% is the design rate; 1,000 other worlds gave 3.9%."""
        assert sum(bool(_proven(_calls(None, seed=s))) for s in range(1000, 1200)) <= 18
        assert _proven([replace(c, hit=True) for c in _calls(0.65)]) == []

    def test_one_great_month_is_not_proof(self):
        assert _proven(_calls(0.65, month_only=3)) == []

    def test_a_thin_cell_is_reported_as_provisional_with_its_coverage(self):
        [cell] = judge_cells(_calls(0.65, months=5, days=8))
        assert (cell.status, cell.p, cell.months, cell.calls) == ("provisional", None, 5, 240)
        assert cell.excess > 0

    def test_calls_without_a_raw_value_set_the_bar_but_never_a_cell(self):
        assert judge_cells([replace(c, raw=None) for c in _calls(0.65)]) == []

    def test_too_few_other_tickers_means_no_comparison(self):
        assert judge_cells([c for c in _calls(0.65) if c.model_name == "m"]) == []

    def test_row_order_does_not_matter(self):
        calls = _calls(0.65)
        assert judge_cells(random.Random(1).sample(calls, len(calls))) == judge_cells(calls)


@pytest.mark.parametrize("created,scored,ok", [
    ((2026, 11, 20, 15, 59), (2026, 11, 20, 18, 0), True),
    ((2026, 11, 20, 16, 0), (2026, 11, 20, 18, 0), False),   # made at the close
    ((2026, 11, 20, 17, 0), (2026, 11, 20, 18, 0), False),   # made after it, graded after it
    ((2026, 11, 19, 10, 0), (2026, 11, 20, 12, 0), False),   # graded before it
])
def test_only_calls_made_before_and_graded_after_their_close_count(created, scored, ok):
    at = [datetime(*t, tzinfo=NY) for t in (created, scored)]
    assert rc._made_before_and_graded_after_the_close("SPY", date(2026, 11, 20), *at) is ok


def test_a_half_day_and_a_weekend_expiry_use_the_real_session_close():
    late = datetime(2026, 11, 30, 18, 0, tzinfo=NY)
    half_day = date(2026, 11, 27)  # the day after Thanksgiving closes at 13:00
    for expiry in (half_day, date(2026, 11, 28)):
        check = rc._made_before_and_graded_after_the_close
        assert check("SPY", expiry, datetime(2026, 11, 27, 12, 59, tzinfo=NY), late)
        assert not check("SPY", expiry, datetime(2026, 11, 27, 13, 30, tzinfo=NY), late)


class TestBuildRawCells:
    @staticmethod
    def _rows(calls):
        return [(c.model_name, None if c.raw is None else str(c.raw), c.hit, c.ticker, c.is_long,
                 datetime.combine(c.created, time(10), timezone.utc), c.expiry,
                 datetime.combine(c.expiry, time(20), NY), c.private) for c in calls]

    def test_stores_proven_cells_and_leaves_the_operational_rows_alone(self):
        engine = _FakeEngine({("m", 0.60): (99, 99, 1.0), (rc.RAW_CURVE_PREFIX + "old", 0.2): (1, 1, 1.0)},
                             self._rows(_calls(0.65)))
        summary = build_raw_cells(engine)
        assert (summary["proven"], summary["failed"]) == (1, False)
        assert set(engine.curves) == {("m", 0.60), (rc.RAW_CURVE_PREFIX + "m", 0.60)}
        n, hits, rate = engine.curves[(rc.RAW_CURVE_PREFIX + "m", 0.60)]
        assert confidence_context(0.65, "m", engine)["confidence_measured"] == pytest.approx(rate) == hits / n

    def test_it_never_reads_the_stored_confidence(self):
        engine = _FakeEngine(predictions=self._rows(_calls(0.65)))
        build_raw_cells(engine)
        query = next(q for q in engine.queries if "oracle_predictions" in q)
        assert ":raw_key" in query and not re.search(r"(?<![_\w])confidence(?![_\w])", query)

    def test_calls_graded_early_teach_nothing(self):
        rows = [(*row[:7], row[5], row[8]) for row in self._rows(_calls(0.65))]  # graded the day they were made
        summary = build_raw_cells(_FakeEngine(predictions=rows))
        assert (summary["calls"], summary["cells"], summary["failed"]) == (0, [], False)

    def test_a_failed_rebuild_keeps_the_previous_rows(self):
        engine = _FakeEngine(PROVEN, self._rows(_calls(0.65)), fail_on="INSERT")
        assert build_raw_cells(engine)["failed"]
        assert engine.curves == PROVEN

    def test_a_malformed_raw_value_is_no_raw_value(self):
        rows = [(m, "NaN" if raw else raw, *rest) for m, raw, *rest in self._rows(_calls(0.65))]
        summary = build_raw_cells(_FakeEngine(predictions=rows))
        assert summary["calls_with_raw"] == 0 and summary["proven"] == 0


def test_the_nightly_job_runs_both_and_fails_when_the_diagnostic_fails(monkeypatch):
    import db

    order: list[str] = []
    monkeypatch.setattr(db, "get_engine", lambda: "engine")
    monkeypatch.setattr(cc, "build_reliability_curves", lambda *_a, **_k: order.append("operational") or {})
    failed = [False]
    monkeypatch.setattr(rc, "build_raw_cells", lambda *_a, **_k: order.append("raw") or {"failed": failed[0]})
    monkeypatch.setattr(ac, "build_admin_cells", lambda *_a, **_k: order.append("admin") or {"failed": False})
    assert cc.main([]) == 0
    failed[0] = True
    assert cc.main([]) == 1
    assert order == ["operational", "raw", "admin"] * 2
