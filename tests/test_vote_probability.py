"""A weak vote is no edge, and a missing Brier is no track record (agent-handoffs#9)."""

from __future__ import annotations

import math
from contextlib import ExitStack

import pytest

from api.routers.surfacer import _merge_track_records, _scorecard_from_row
from features import per_signal_brier, regime_conditional_brier
from features.per_signal_brier import brier_or_none, compute_conviction_weight
from intelligence.bayesian_evidence import from_oracle_votes
from intelligence.counterfactual_stress import _effective_weight
from intelligence.signal_provenance import SignalEvidence
from oracle.engine import EnsemblePredictor
from oracle.uncertainty import _vote_signed_probabilities
from oracle.vote_probability import vote_p_up
from tests.test_fp_ensemble_risk_fixes import _make_predictor, _neutral_context_patches

GRID = [i / 100 for i in range(101)]


@pytest.mark.parametrize("c", GRID)
def test_a_vote_never_lands_on_the_other_side(c):
    bull, bear = vote_p_up("bullish", c), vote_p_up("bearish", c)
    assert bull >= 0.5 >= bear
    assert bull + bear == pytest.approx(1.0)


def test_more_confidence_never_weakens_a_vote():
    ups = [vote_p_up("bullish", c) for c in GRID]
    assert ups == sorted(ups)


def test_confidence_from_half_up_is_unchanged():
    for c in (0.5, 0.5333, 0.7, 0.9206, 1.0):
        assert vote_p_up("bullish", c) == c
        assert vote_p_up("bearish", c) == 1.0 - c


@pytest.mark.parametrize("c", [None, "x", math.nan, math.inf, -math.inf, -1.0, 0.0])
@pytest.mark.parametrize("side", ["bullish", "bearish", "neutral", "", None])
def test_unusable_confidence_is_no_edge(side, c):
    assert vote_p_up(side, c) == 0.5


def test_every_reader_uses_the_same_mapping():
    for side in ("bullish", "bearish"):
        for c in (0.0, 0.2, 0.49, 0.5, 0.8, 1.0):
            vote = {"direction": side, "confidence": c, "model_name": "m"}
            want = vote_p_up(side, c)
            assert EnsemblePredictor._vote_p_up(side, c) == want
            assert _vote_signed_probabilities([vote]) == [want]
            assert from_oracle_votes([vote]).evidence[0].probability == want


@pytest.mark.parametrize("side", ["bullish", "bearish"])
def test_unanimous_weak_heads_never_call_the_other_side(side, monkeypatch):
    monkeypatch.setattr("oracle.model_factory.ModelFactory.active_model_names",
                        lambda conn, names, **kw: set(names))
    predictor = _make_predictor([(side, 0.2), (side, 0.2)])
    with ExitStack() as stack:
        for p in _neutral_context_patches():
            stack.enter_context(p)
        out = predictor.predict("AAPL")
    assert out.direction == "neutral"
    assert out.confidence == pytest.approx(0.5)
    assert all(v["p_up"] == 0.5 for v in out.model_votes)


# ── a missing Brier is unknown, not perfect ─────────────────────────────

UNUSABLE = [None, "x", math.nan, math.inf, -0.1, 1.1]


@pytest.mark.parametrize("brier", UNUSABLE)
def test_unusable_brier_is_neutral_weight(brier):
    assert brier_or_none(brier) is None
    assert compute_conviction_weight(brier, 500) == 1.0


@pytest.mark.parametrize("brier", UNUSABLE)
def test_unusable_brier_row_is_uncalibrated(brier):
    flat = per_signal_brier._row_to_scorecard(("s", 7, 50, brier, 0.1, 25, None))
    regime = regime_conditional_brier._row_to_scorecard((50, brier, 0.1, 25, None), "s", 7)
    for card in (flat, regime):
        assert card.running_brier is None
        assert card.is_calibrated is False
        assert card.conviction_weight == 1.0
        assert card.to_dict()["running_brier"] is None
        # Nothing measured, so nothing for the stress test to take away.
        assert _effective_weight(SignalEvidence("s", 1.0, card, "cold_start"), -2.0) is None


def test_a_measured_zero_is_still_a_score():
    card = per_signal_brier._row_to_scorecard(("s", 7, 50, 0.0, 0.0, 50, None))
    assert card.running_brier == 0.0 and card.conviction_weight == 1.5


def _surfacer_card(brier, samples=50):
    row = {"horizon_days": 7, "scored_count": samples, "running_brier": brier,
           "running_ece": 0.1, "hit_count": samples // 2, "last_updated": None}
    return _scorecard_from_row(row, "s", 7)


def test_surfacer_does_not_weight_or_average_an_unknown_brier():
    unknown, known = _surfacer_card(None), _surfacer_card(0.2)
    assert unknown["conviction_weight"] == 0.0
    assert unknown["running_brier"] is None and unknown["calibrated"] is False
    assert _merge_track_records({}, [unknown])["signal_brier"] is None
    assert _merge_track_records({}, [unknown, known])["signal_brier"] == pytest.approx(0.2)
