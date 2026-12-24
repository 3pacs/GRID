"""A losing options trade says which side each signal was on, and lowers trust in none of them.

Owner decision 2026-12-23: only signals that were wrong lose trust. An option can lose while the
underlying moves the predicted way, so a loss alone doesn't show that a signal was wrong.
"""
from __future__ import annotations

import pytest

from contracts.handlers import trust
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


def _event(direction: str, data: dict, category: str = "wrong_signal", outcome: str = "LOSS", ret: float = -0.5):
    pm = PostMortem(
        trade_id=7, ticker="AAPL", direction=direction, outcome=outcome, actual_return=ret,
        data_at_decision=data, thesis_at_decision="", sanity_results_at_decision={},
        what_actually_happened="", price_path=[], failure_category=category, root_cause="moved down",
        # The stored lists carry the opposite reading for a trade and must not be what is sent.
        which_signals_were_wrong=["pcr_was_bearish", "sanity_DEALER_FLOW_failed"],
        which_signals_were_right=["pcr_bullish"],
        what_we_missed="", recommended_fix="", confidence_in_analysis=0.5, generated_at="2026-12-23T00:00:00+00:00",
    )
    sent = InMemoryEmit()
    _emit_trade_postmortem(pm=pm, trade_id=7, emit=sent)
    (evt,) = sent.events
    assert evt.contributing_signal_ids == [r.signal_id for r in evt.signals_used]
    return evt


def _sources(direction: str, data: dict) -> list[str]:
    return [r.source for r in _event(direction, data).signals_used]


def test_backers_and_warners_are_named_by_side_and_the_rest_are_left_out():
    assert _sources("CALL", CALL_TRADE) == ["opposed_loss:max_pain", "backed_loss:pcr", "backed_loss:charm"]


def test_a_put_reads_the_same_signals_the_other_way():
    data = {
        "decision_signals": [{"name": "max_pain", "score": 1.0, "direction": "bearish"}],
        "decision_signals_opposing": [{"name": "pcr", "score": 2.0, "direction": "bullish"}],
    }
    assert _sources("PUT", data) == ["opposed_loss:pcr", "backed_loss:max_pain"]


@pytest.mark.parametrize("data", [
    {}, {"decision_signals": None}, {"decision_signals": {"pcr": 1}}, {"decision_signals": ["pcr", {"score": 1}]},
])
def test_a_trade_without_usable_signals_names_nothing(data):
    assert _sources("CALL", data) == []


def test_a_trade_with_no_side_names_nothing():
    assert _sources("STRADDLE", CALL_TRADE) == []


def test_only_an_explicit_direction_on_one_side_counts():
    data = {
        "decision_signals": [
            {"name": "both", "direction": "bullish"}, {"name": " pcr ", "direction": "Bullish"},
            {"name": 7, "direction": "bullish"}, {"name": "  ", "direction": "bullish"},
        ],
        "decision_signals_opposing": [
            {"name": "both", "direction": "bearish"}, {"name": "flat", "direction": "neutral"},
            {"name": "odd", "direction": "sideways"},
        ],
    }
    assert _sources("CALL", data) == ["backed_loss:pcr"]


@pytest.mark.parametrize("category", [
    "right_signal_wrong_timing", "insufficient_data", "external_shock", "wrong_signal"])
def test_no_losing_trade_lowers_trust_without_a_graded_direction(category):
    class NoWrites:
        def begin(self):
            raise AssertionError("trust was written")

    evt = _event("CALL", CALL_TRADE, category)
    assert evt.signals_used and evt.verdict == "MISS" and evt.realized_pnl < 0
    trust.on_postmortem_completed(evt, engine=NoWrites())


@pytest.mark.parametrize("outcome,ret", [("WIN", 0.4), ("LOSS", 0.0), ("LOSS", 0.2), ("WIN", -0.1)])
def test_only_a_loss_names_backers_and_opponents(outcome, ret):
    evt = _event("CALL", CALL_TRADE, outcome=outcome, ret=ret)
    assert evt.signals_used == [] and evt.contributing_signal_ids == []


def test_a_name_stored_twice_on_one_side_is_sent_once():
    twice = [{"name": "pcr", "direction": "bullish"}]
    assert _sources("CALL", {"decision_signals": twice, "decision_signals_opposing": twice}) == ["backed_loss:pcr"]
