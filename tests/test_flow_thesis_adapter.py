"""The flow-thesis signal and image prompt carry each thesis's live state."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

import pytest

import analysis.flow_thesis_scoring as scoring
from analysis.flow_thesis import FLOW_KNOWLEDGE
from intelligence.adapters.flow_thesis_adapter import FlowThesisAdapter
from intelligence.image_gen import _build_thesis_summary


def _boom(_engine):
    raise RuntimeError("database is away")


@pytest.fixture
def states(monkeypatch):
    """Two theses with a reading, one without, one whose read fails; the rest have no updater."""
    monkeypatch.setattr(scoring, "_STATE_UPDATERS", {
        "fed_liquidity": lambda _e: {"direction": "bullish", "value": 5.0, "detail": "Net liq up"},
        "vanna_charm": lambda _e: {"direction": "bearish", "value": -2.0, "detail": "Above max pain"},
        "dealer_gamma": lambda _e: {"direction": "neutral", "value": None, "detail": "No GEX data"},
        "congressional_signal": _boom,
    })
    monkeypatch.setattr(scoring, "_load_learned_weights", lambda _e: {})


def test_the_unified_signal_lists_the_theses_behind_it(states):
    signals = FlowThesisAdapter().extract_signals(MagicMock())

    assert [s.provenance for s in signals] == ["flow_thesis:unified"]
    theses = signals[0].metadata["theses"]
    assert {t["key"]: t["direction"] for t in theses} == {
        "fed_liquidity": "bullish", "vanna_charm": "bearish"}
    assert theses[0]["detail"] == "Net liq up"
    assert len(theses) == signals[0].metadata["active_theses"]
    json.dumps(signals[0].metadata)  # the registry stores it as JSON


def test_single_theses_do_not_vote_beside_the_view_they_make_up(states):
    """One market-wide row per run: flow_momentum counts it on every ticker."""
    assert len(FlowThesisAdapter().extract_signals(MagicMock())) == 1


def test_no_readings_leaves_the_list_empty(monkeypatch):
    monkeypatch.setattr(scoring, "_STATE_UPDATERS", {})
    monkeypatch.setattr(scoring, "_load_learned_weights", lambda _e: {})
    signal, = FlowThesisAdapter().extract_signals(MagicMock())
    assert signal.metadata["theses"] == []
    assert signal.value == 0.0


def test_the_image_prompt_shows_live_states_only(states):
    summary = _build_thesis_summary(MagicMock())
    assert "- fed_liquidity: bullish (high) — Net liq up" in summary
    assert "- vanna_charm: bearish" in summary
    assert "dealer_gamma" not in summary
    assert "database is away" not in summary


def test_the_image_prompt_says_when_nothing_has_a_reading(monkeypatch):
    monkeypatch.setattr(scoring, "_STATE_UPDATERS", {})
    assert "No thesis has a current reading" in _build_thesis_summary(MagicMock())


def test_the_knowledge_base_itself_never_holds_a_state(states):
    """Why reading ``current_state`` from FLOW_KNOWLEDGE always came back empty."""
    scoring.update_current_states(MagicMock())
    assert all(t.get("current_state") is None for t in FLOW_KNOWLEDGE.values())
