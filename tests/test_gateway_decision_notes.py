"""Which stored gateway decisions count as "past-patterns result never measured".

The rule is checked on the shape the faulty check really stored: its report
objects, written through the record's own JSON conversion.
"""

from __future__ import annotations

import copy
import math
from collections.abc import Callable
from typing import Any

import pytest

from intelligence.gateway_decision_notes import (
    OTHER,
    UNCLASSIFIED,
    UNMEASURED,
    PatternScan,
    classify_pattern,
)
from intelligence.gateway_decision_record import _jsonable
from intelligence.pattern_library import compute_base_rate
from scripts import note_gateway_decisions as script

HORIZONS = (1, 7, 30, 90)


def stored_pattern(returns: list[float], *, confidence: float | None = 0.0) -> dict[str, Any]:
    """A stored ``pattern`` value whose analogs had ``returns`` at every horizon,
    with NaN counted as flat, as the check did before GRID #1940."""
    return _jsonable({"confidence": confidence, "report": {
        "analog_count": len(returns),
        "confidence_signal": confidence,
        "top_k_analogs": [
            {"date": "2025-01-02", "forward_returns": dict.fromkeys(HORIZONS, r),
             "forward_outcomes": dict.fromkeys(HORIZONS, "flat")}
            for r in returns
        ],
        "base_rates": {h: compute_base_rate(returns, horizon_days=h) for h in HORIZONS},
    }})


MADE_UP = stored_pattern([math.nan] * 50)


def test_the_made_up_result_is_matched() -> None:
    rate = MADE_UP["report"]["base_rates"]["7"]
    assert (rate["n_analogs"], rate["flat_pct"], rate["sufficient_sample"]) == (50, 1.0, True)
    assert classify_pattern(MADE_UP) == UNMEASURED


@pytest.mark.parametrize("returns", [
    [0.0] * 50,                    # really flat: the prices were read
    [math.nan] * 49 + [0.0],       # one window was read
    [math.nan] * 49 + [3.0],
])
def test_a_result_with_a_real_return_is_not(returns: list[float]) -> None:
    assert classify_pattern(stored_pattern(returns)) == OTHER


def test_a_result_that_carried_a_confidence_is_not() -> None:
    assert classify_pattern(stored_pattern([math.nan] * 50, confidence=0.2)) == OTHER


def _edit(change: Callable[[dict[str, Any]], Any]) -> dict[str, Any]:
    pattern = copy.deepcopy(MADE_UP)
    change(pattern["report"])
    return pattern


@pytest.mark.parametrize("change", [
    lambda r: r["base_rates"].pop("90"),
    lambda r: r["base_rates"].update({"14": r["base_rates"]["7"]}),
    lambda r: r["top_k_analogs"][3]["forward_returns"].pop("90"),
    lambda r: r["top_k_analogs"][3].update(forward_returns={}),
    lambda r: r["top_k_analogs"][3].update(forward_returns=[1, 2]),
    lambda r: r["top_k_analogs"][3]["forward_returns"].update({"7": None}),
    lambda r: r["top_k_analogs"].__setitem__(3, "x"),
    lambda r: r["top_k_analogs"].pop(),                      # 49 analogs, count says 50
    lambda r: r.update(top_k_analogs={"0": 1}),
    lambda r: r.update(top_k_analogs=[], analog_count=0),
    lambda r: r.update(analog_count=49),
    lambda r: r.update(base_rates=[]),
    lambda r: r["base_rates"].update({"7": "flat"}),
    lambda r: r["base_rates"]["7"].update(n_analogs=49),
    lambda r: r["base_rates"]["7"].update(win_pct=False),    # not a number
    lambda r: r["base_rates"]["7"].update(flat_pct=True),
    lambda r: r["base_rates"]["7"].pop("std_return_pct"),
    lambda r: r.update(confidence_signal=None),
])
def test_a_partial_or_malformed_report_is_unclassified(change: Callable[[dict[str, Any]], Any]) -> None:
    assert classify_pattern(_edit(change)) == UNCLASSIFIED


@pytest.mark.parametrize("pattern", [
    None, [], "x", {}, {"confidence": 0.0}, {"confidence": 0.0, "report": None},
    {**MADE_UP, "confidence": None}, {**MADE_UP, "confidence": False},
])
def test_a_decision_without_a_report_is_unclassified(pattern: Any) -> None:
    assert classify_pattern(pattern) == UNCLASSIFIED


def test_the_digest_covers_ids_and_hashes() -> None:
    base = PatternScan(((1, "a" * 64), (2, "b" * 64)), 0, 0)
    assert base.digest == PatternScan(base.unmeasured, 5, 6).digest
    assert base.digest != PatternScan(((1, "a" * 64), (3, "b" * 64)), 0, 0).digest
    assert base.digest != PatternScan(((1, "a" * 64), (2, "c" * 64)), 0, 0).digest


@pytest.mark.parametrize("argv", [["--apply"], ["--apply", "--expect", "287"], ["--apply", "--digest", "x"]])
def test_apply_needs_the_count_and_the_digest(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        script.main(argv)
