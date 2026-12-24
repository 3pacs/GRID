"""A losing options trade blames the signals that backed it, and no others (owner decision 2026-12-23)."""
from __future__ import annotations

import pytest

from intelligence.postmortem import InMemoryEmit, PostMortem, _emit_trade_postmortem

CALL_TRADE = {
    "decision_signals": [
        {"name": "pcr", "score": 2.0, "direction": "bullish"},
        {"name": "charm", "score": 1.0, "direction": "CALL"},
        {"name": "iv_percentile", "score": 1.5, "direction": "neutral"},
        {"name": "term_structure", "score": 0.5},
    ],
    "decision_signals_opposing": [{"name": "max_pain", "score": 1.0, "direction": "bearish"}],
}


def _sources(direction: str, data: dict) -> list[str]:
    pm = PostMortem(
        trade_id=7, ticker="AAPL", direction=direction, outcome="LOSS", actual_return=-0.5,
        data_at_decision=data, thesis_at_decision="", sanity_results_at_decision={},
        what_actually_happened="", price_path=[], failure_category="wrong_signal", root_cause="moved down",
        # The stored lists carry the opposite reading for a trade and must not be what is sent.
        which_signals_were_wrong=["pcr_was_bearish", "sanity_DEALER_FLOW_failed"],
        which_signals_were_right=["pcr_bullish"],
        what_we_missed="", recommended_fix="", confidence_in_analysis=0.5, generated_at="2026-12-23T00:00:00+00:00",
    )
    sent = InMemoryEmit()
    _emit_trade_postmortem(pm=pm, trade_id=7, emit=sent)
    (evt,) = sent.events
    assert evt.contributing_signal_ids == [r.signal_id for r in evt.signals_used]
    return [r.source for r in evt.signals_used]


def test_backers_were_wrong_warners_were_right_and_the_rest_are_not_named():
    assert _sources("CALL", CALL_TRADE) == ["right:max_pain", "wrong:pcr", "wrong:charm"]


def test_a_put_reads_the_same_signals_the_other_way():
    data = {
        "decision_signals": [{"name": "max_pain", "score": 1.0, "direction": "bearish"}],
        "decision_signals_opposing": [{"name": "pcr", "score": 2.0, "direction": "bullish"}],
    }
    assert _sources("PUT", data) == ["right:pcr", "wrong:max_pain"]


@pytest.mark.parametrize("data", [
    {}, {"decision_signals": None}, {"decision_signals": {"pcr": 1}}, {"decision_signals": ["pcr", {"score": 1}]},
])
def test_a_trade_without_usable_signals_blames_nothing(data):
    assert _sources("CALL", data) == []


def test_a_trade_with_no_side_blames_nothing():
    assert _sources("STRADDLE", CALL_TRADE) == []
