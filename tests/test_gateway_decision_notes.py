"""Which stored gateway decisions count as "past-patterns result never measured".

The rule is checked on the shape the faulty check really stored: its report
objects, written through the record's own JSON conversion.
"""

from __future__ import annotations

import copy
import math
from typing import Any

import pytest

from intelligence.gateway_decision_notes import has_unmeasured_pattern
from intelligence.gateway_decision_record import _jsonable
from intelligence.pattern_library import FORWARD_HORIZONS_DAYS, compute_base_rate


def stored_record(returns: list[float], *, confidence: float | None = 0.0) -> dict[str, Any]:
    """A stored record whose analogs had ``returns`` at every horizon, with NaN
    counted as flat, as the check did before GRID #1940."""
    return _jsonable({"pattern": {"confidence": confidence, "report": {
        "analog_count": len(returns),
        "top_k_analogs": [
            {"date": "2025-01-02", "forward_returns": {h: r for h in FORWARD_HORIZONS_DAYS},
             "forward_outcomes": {h: "flat" for h in FORWARD_HORIZONS_DAYS}}
            for r in returns
        ],
        "base_rates": {h: compute_base_rate(returns, horizon_days=h) for h in FORWARD_HORIZONS_DAYS},
    }}})


UNMEASURED = stored_record([math.nan] * 50)


def test_the_made_up_result_is_matched() -> None:
    rate = UNMEASURED["pattern"]["report"]["base_rates"]["7"]
    assert (rate["n_analogs"], rate["flat_pct"], rate["sufficient_sample"]) == (50, 1.0, True)
    assert has_unmeasured_pattern(UNMEASURED)


@pytest.mark.parametrize("returns", [
    [0.0] * 50,                    # really flat: the prices were read
    [math.nan] * 49 + [0.0],       # one window was read
    [math.nan] * 49 + [3.0],
    [],
])
def test_a_result_with_a_real_return_or_no_analogs_is_not(returns: list[float]) -> None:
    assert not has_unmeasured_pattern(stored_record(returns))


def test_windows_left_out_instead_of_called_flat_are_not() -> None:
    """The repaired check: no return stored, and no analog counted."""
    record = copy.deepcopy(UNMEASURED)
    report = record["pattern"]["report"]
    for analog in report["top_k_analogs"]:
        analog["forward_returns"] = {}
    report["base_rates"] = _jsonable({h: compute_base_rate([], horizon_days=h) for h in FORWARD_HORIZONS_DAYS})
    assert not has_unmeasured_pattern(record)


@pytest.mark.parametrize("confidence", [None, 0.2])
def test_a_result_that_reached_the_verdict_or_has_no_confidence_is_not(confidence: float | None) -> None:
    assert not has_unmeasured_pattern(stored_record([math.nan] * 50, confidence=confidence))


@pytest.mark.parametrize("record", [
    {}, {"pattern": None}, {"pattern": {"confidence": 0.0, "report": None}},
    {"pattern": {"confidence": 0.0, "report": {"base_rates": {}, "top_k_analogs": []}}},
])
def test_a_record_without_a_report_is_not(record: dict[str, Any]) -> None:
    assert not has_unmeasured_pattern(record)
