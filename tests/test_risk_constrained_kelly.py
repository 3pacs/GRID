"""Tests for trading/risk_constrained_kelly.py (arXiv:1603.06183)."""

from __future__ import annotations

import math

import numpy as np
import pytest

from trading.risk_constrained_kelly import (
    RiskConstrainedKellyResult,
    risk_constrained_kelly,
    risk_exponent,
    simulate_drawdown_probability,
)


def _coin(win_share: float, n: int = 1000, win: float = 1.0, loss: float = -1.0) -> np.ndarray:
    """Even-money style bet with an exact share of wins."""
    wins = round(win_share * n)
    return np.array([win] * wins + [loss] * (n - wins), dtype=float)


def _bound(x: np.ndarray, b: float, lam: float) -> float:
    return float(np.mean((1.0 + b * x) ** -lam))


class TestRiskExponent:
    def test_paper_example(self) -> None:
        # alpha 0.7, beta 0.1 is the paper's worked example.
        assert risk_exponent(0.7, 0.1) == pytest.approx(6.456, abs=1e-3)

    @pytest.mark.parametrize("level,prob", [
        (0.0, 0.1), (1.0, 0.1), (0.7, 0.0), (0.7, 1.0),
        (-0.1, 0.1), (0.7, 1.5), (math.nan, 0.1), (0.7, math.inf),
    ])
    def test_rejects_values_outside_open_unit_interval(self, level: float, prob: float) -> None:
        with pytest.raises(ValueError):
            risk_exponent(level, prob)


class TestKellyLeg:
    def test_even_money_coin_matches_closed_form(self) -> None:
        # p 0.6 at even money: Kelly = p - q = 0.2.
        res = risk_constrained_kelly(_coin(0.6))
        assert res.kelly_fraction == pytest.approx(0.2, abs=1e-6)

    def test_skewed_payoff_matches_closed_form(self) -> None:
        # p 0.5, win 3, lose 1: Kelly = (p*b - q) / b = 1/3.
        res = risk_constrained_kelly(_coin(0.5, win=3.0))
        assert res.kelly_fraction == pytest.approx(1.0 / 3.0, abs=1e-6)


class TestDrawdownConstraint:
    def test_size_is_below_kelly_and_sits_on_the_bound(self) -> None:
        x = _coin(0.6)
        res = risk_constrained_kelly(x)
        assert 0.0 < res.fraction < res.kelly_fraction
        assert res.drawdown_binding is True
        assert res.bound_value == pytest.approx(1.0, abs=1e-6)
        assert res.reason == "drawdown limit sets the size"
        # Independent check: just above the size, the bound is broken.
        assert _bound(x, res.fraction * 1.01, res.risk_exponent) > 1.0
        assert _bound(x, res.fraction * 0.99, res.risk_exponent) < 1.0

    def test_growth_is_given_up_for_the_limit(self) -> None:
        res = risk_constrained_kelly(_coin(0.6))
        assert 0.0 < res.growth_rate < res.kelly_growth_rate

    def test_tighter_limit_gives_smaller_size(self) -> None:
        x = _coin(0.6)
        sizes = [
            risk_constrained_kelly(x, drawdown_probability=p).fraction
            for p in (0.5, 0.2, 0.1, 0.05, 0.01)
        ]
        assert sizes == sorted(sizes, reverse=True)
        assert len(set(sizes)) == len(sizes)

    def test_higher_floor_gives_smaller_size(self) -> None:
        x = _coin(0.6)
        loose = risk_constrained_kelly(x, drawdown_level=0.5).fraction
        tight = risk_constrained_kelly(x, drawdown_level=0.9).fraction
        assert tight < loose

    def test_very_loose_limit_recovers_kelly(self) -> None:
        # beta near 1 sends the risk exponent to 0, which is plain Kelly.
        res = risk_constrained_kelly(_coin(0.6), drawdown_probability=0.9999)
        assert res.fraction == pytest.approx(res.kelly_fraction, rel=1e-3)

    def test_simulated_drawdown_respects_the_limit(self) -> None:
        x = _coin(0.6)
        res = risk_constrained_kelly(x, drawdown_level=0.7, drawdown_probability=0.1)
        at_size = simulate_drawdown_probability(
            x, res.fraction, drawdown_level=0.7, horizon=1000, n_paths=4000, seed=7)
        at_kelly = simulate_drawdown_probability(
            x, res.kelly_fraction, drawdown_level=0.7, horizon=1000, n_paths=4000, seed=7)
        assert at_size < 0.1
        assert at_kelly > 0.4

    def test_continuous_outcomes(self) -> None:
        rng = np.random.default_rng(3)
        x = rng.normal(0.02, 0.2, size=5000).clip(-0.95, None)
        res = risk_constrained_kelly(x)
        assert 0.0 < res.fraction < res.kelly_fraction
        assert _bound(x, res.fraction, res.risk_exponent) == pytest.approx(1.0, abs=1e-6)


class TestNoBet:
    def test_negative_mean_gives_zero(self) -> None:
        res = risk_constrained_kelly(_coin(0.45))
        assert res.fraction == 0.0
        assert res.kelly_fraction == 0.0
        assert res.reason == "mean outcome is not positive"

    def test_zero_mean_gives_zero(self) -> None:
        assert risk_constrained_kelly(_coin(0.5)).fraction == 0.0

    def test_empty_gives_zero(self) -> None:
        res = risk_constrained_kelly([])
        assert res.fraction == 0.0
        assert res.reason == "no outcomes"

    @pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
    def test_non_finite_outcome_gives_zero(self, bad: float) -> None:
        x = np.append(_coin(0.6), bad)
        res = risk_constrained_kelly(x)
        assert res.fraction == 0.0
        assert "missing or infinite" in res.reason

    def test_too_few_outcomes_gives_zero(self) -> None:
        res = risk_constrained_kelly([0.5] * 29)
        assert res.fraction == 0.0
        assert "fewer than the 30" in res.reason
        assert res.n == 29

    def test_min_observations_can_be_lowered(self) -> None:
        res = risk_constrained_kelly([0.5, -0.2, 0.3, 0.1], min_observations=4)
        assert res.fraction > 0.0


class TestLimits:
    def test_max_fraction_caps_the_size(self) -> None:
        res = risk_constrained_kelly(_coin(0.6), max_fraction=0.05)
        assert res.fraction == pytest.approx(0.05)
        assert res.drawdown_binding is False
        assert res.reason == "max_fraction sets the size"

    def test_bet_that_cannot_lose_takes_max_fraction(self) -> None:
        res = risk_constrained_kelly([0.01, 0.02, 0.03] * 20, max_fraction=0.5)
        assert res.fraction == pytest.approx(0.5)

    def test_size_never_reaches_ruin(self) -> None:
        # Worst outcome loses twice the stake: the size must stay under 0.5.
        x = np.array([0.6] * 95 + [-2.0] * 5, dtype=float)
        res = risk_constrained_kelly(x)
        assert 0.0 < res.fraction < 0.5
        assert math.isfinite(res.growth_rate)
        assert math.isfinite(res.bound_value)

    @pytest.mark.parametrize("kwargs", [
        {"max_fraction": 0.0}, {"max_fraction": -1.0}, {"max_fraction": math.nan},
        {"mean_shrink_z": -0.5}, {"mean_shrink_z": math.inf},
        {"drawdown_level": 1.2}, {"drawdown_probability": 0.0},
    ])
    def test_invalid_settings_raise(self, kwargs: dict[str, float]) -> None:
        with pytest.raises(ValueError):
            risk_constrained_kelly(_coin(0.6), **kwargs)


class TestMeanShrink:
    def test_shrinking_the_mean_reduces_the_size(self) -> None:
        x = _coin(0.6)
        plain = risk_constrained_kelly(x)
        shrunk = risk_constrained_kelly(x, mean_shrink_z=1.645)
        assert 0.0 < shrunk.fraction < plain.fraction
        expected_shift = 1.645 * float(np.std(x, ddof=1)) / math.sqrt(x.size)
        assert shrunk.mean_shift == pytest.approx(expected_shift)
        assert shrunk.mean_outcome == pytest.approx(float(np.mean(x)) - expected_shift)

    def test_thin_edge_shrinks_to_zero(self) -> None:
        # 52 % of 200 even-money bets: the lower bound of the mean is negative.
        res = risk_constrained_kelly(_coin(0.52, n=200), mean_shrink_z=1.645)
        assert res.fraction == 0.0
        assert res.reason == "mean outcome is not positive"
        assert res.mean_shift > 0.0


class TestSimulation:
    def test_same_seed_same_answer(self) -> None:
        x = _coin(0.6)
        a = simulate_drawdown_probability(x, 0.1, horizon=200, n_paths=500, seed=1)
        b = simulate_drawdown_probability(x, 0.1, horizon=200, n_paths=500, seed=1)
        assert a == b

    def test_zero_stake_never_draws_down(self) -> None:
        assert simulate_drawdown_probability(_coin(0.6), 0.0, horizon=50, n_paths=100) == 0.0

    def test_chunked_paths_are_all_counted(self) -> None:
        # horizon large enough to force more than one chunk.
        p = simulate_drawdown_probability(
            _coin(0.4), 0.2, horizon=5000, n_paths=900, seed=2)
        assert p == pytest.approx(1.0, abs=0.01)

    @pytest.mark.parametrize("kwargs", [
        {"fraction": -0.1}, {"fraction": 1.0}, {"fraction": 0.1, "drawdown_level": 1.0},
        {"fraction": 0.1, "horizon": 0}, {"fraction": 0.1, "n_paths": 0},
    ])
    def test_invalid_inputs_raise(self, kwargs: dict[str, float]) -> None:
        with pytest.raises(ValueError):
            simulate_drawdown_probability(_coin(0.6), **kwargs)

    def test_bad_outcomes_raise(self) -> None:
        with pytest.raises(ValueError):
            simulate_drawdown_probability([], 0.1)
        with pytest.raises(ValueError):
            simulate_drawdown_probability([0.1, math.nan], 0.1)


def test_result_serialises_to_plain_dict() -> None:
    res = risk_constrained_kelly(_coin(0.6))
    assert isinstance(res, RiskConstrainedKellyResult)
    d = res.to_dict()
    assert d["fraction"] == res.fraction
    assert set(d) >= {"fraction", "kelly_fraction", "risk_exponent", "reason", "n"}


@pytest.mark.parametrize("bad", [float("nan"), 0, -5, 2.5, 30.0, True, "30", None])
def test_a_sample_floor_that_is_not_a_whole_number_of_at_least_one_is_refused(bad) -> None:
    """Review of 7297f206 (B1): ``n < nan`` and ``n < -5`` are False, so the floor was off and
    ``[0.5, 0.2]`` came back with a full stake."""
    with pytest.raises(ValueError, match="min_observations"):
        risk_constrained_kelly([0.5, 0.2], min_observations=bad)


def test_a_floor_of_one_is_allowed_and_a_numpy_integer_is_read_as_a_count() -> None:
    assert risk_constrained_kelly([0.5], min_observations=1).fraction > 0.0
    res = risk_constrained_kelly([0.5, 0.2], min_observations=np.int64(3))
    assert res.fraction == 0.0 and "fewer than the 3 needed" in res.reason


def test_the_stake_never_reaches_ruin_when_the_cap_is_above_it() -> None:
    """With limit 0.5 / 0.25 the exponent is the integer 2, so ``(1 + b*x) ** -2`` stays finite and
    small past the point where the worst outcome wipes wealth out. Only the ruin cap stops the search
    there: without it this sample returned the 3.0 cap."""
    outcomes = [-1.0] + [1.0] * 9
    res = risk_constrained_kelly(outcomes, drawdown_level=0.5, drawdown_probability=0.25,
                                 max_fraction=3.0, min_observations=1)
    assert 0.0 < res.fraction < 1.0
    assert 1.0 + res.fraction * min(outcomes) > 0.0
