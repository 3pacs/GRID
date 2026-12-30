"""Direct tests of the statistics inside ``NewsMomentumAnalyzer.analyze``.

``test_physics.py`` runs ``analyze`` end to end but never asserts which label a
series earns, so a flipped threshold or a shifted lag would pass unnoticed.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from physics.momentum import NewsMomentumAnalyzer

DATES = pd.bdate_range("2024-01-01", periods=60)


@pytest.fixture
def analyzer() -> NewsMomentumAnalyzer:
    return NewsMomentumAnalyzer(MagicMock(), MagicMock())


@pytest.mark.parametrize(("slope", "direction"), [(0.05, "rising"), (-0.05, "falling")])
def test_trend_reads_the_sign_of_a_clear_slope(analyzer, slope: float, direction: str) -> None:
    ripple = 0.1 * np.where(np.arange(40) % 2, 1.0, -1.0)
    series = pd.Series(slope * np.arange(40) + ripple)

    trend = analyzer._compute_trend(series)

    assert trend["direction"] == direction
    assert trend["slope"] == pytest.approx(slope, abs=0.001)
    assert trend["p_value"] < 0.1
    assert trend["latest_value"] == pytest.approx(slope * 39 + 0.1)


def test_trend_of_noise_is_neutral_even_though_its_slope_is_not_zero(analyzer) -> None:
    series = pd.Series([1.0, -1.0] * 20)

    trend = analyzer._compute_trend(series)

    assert trend["slope"] != 0
    assert trend["p_value"] > 0.1
    assert trend["direction"] == "neutral"


@pytest.mark.parametrize(
    ("curve", "direction"),
    [
        (lambda t: 0.01 * t**2, "accelerating"),
        (lambda t: -0.01 * (t - 40.0) ** 2, "decelerating"),  # still rising, ever slower
        (lambda t: 0.5 * t, "stable"),  # moving fast, at a constant speed
    ],
)
def test_momentum_reads_the_second_derivative_not_the_first(analyzer, curve, direction: str) -> None:
    t = np.arange(30, dtype=float)

    momentum = analyzer._compute_momentum(pd.Series(curve(t)))

    assert momentum["direction"] == direction
    # Over a 5-step window: v = (f(t) - f(t-5)) / 5, a = (v(t) - v(t-5)) / 5.
    assert momentum["velocity"] == pytest.approx((curve(29.0) - curve(24.0)) / 5)
    assert momentum["acceleration"] == pytest.approx(
        (curve(29.0) - 2 * curve(24.0) + curve(19.0)) / 25, abs=1e-6)


def test_momentum_of_a_series_too_short_to_difference_is_stable(analyzer) -> None:
    assert analyzer._compute_momentum(pd.Series([1.0, 5.0, 9.0])) == {
        "velocity": 0.0, "acceleration": 0.0, "direction": "stable"}


def _alternating(sizes: list[float]) -> pd.Series:
    """A series whose successive changes have these sizes and alternating signs."""
    signs = np.where(np.arange(len(sizes)) % 2, -1.0, 1.0)
    return pd.Series(np.concatenate([[0.0], np.cumsum(signs * np.array(sizes))]))


@pytest.mark.parametrize(
    ("sizes", "state", "kinetic_energy"),
    [
        ([0.1] * 30 + [2.0] * 10, "high", 2.0),
        ([2.0] * 30 + [0.1] * 10, "low", 0.005),
        ([1.0] * 40, "medium", 0.5),
    ],
)
def test_energy_compares_the_latest_ten_days_with_the_windows_own_quartiles(
    analyzer, sizes: list[float], state: str, kinetic_energy: float,
) -> None:
    energy = analyzer._compute_energy(_alternating(sizes))

    assert energy["state"] == state
    assert energy["kinetic_energy"] == pytest.approx(kinetic_energy)  # mean of v^2 / 2


def _correlate(analyzer, tone: np.ndarray, returns: np.ndarray) -> dict:
    prices = pd.DataFrame({7: 100.0 * np.cumprod(1.0 + returns)}, index=DATES)
    analyzer.pit_store.get_feature_matrix.return_value = prices
    return analyzer._cross_correlate(
        pd.Series(tone, index=DATES), {"sp500_full": 7}, date(2024, 1, 1), date(2024, 3, 22))


def test_cross_correlation_finds_tone_that_leads_price_by_two_days(analyzer) -> None:
    """Lag n pairs today's tone with the return n sessions LATER, never earlier."""
    tone = np.random.default_rng(5).normal(0.0, 1.0, 60)
    leads = np.concatenate([[0.0, 0.0], 0.01 * tone[:-2]])

    result = _correlate(analyzer, tone, leads)

    assert result["strongest_lag"] == "lag_2"
    assert result["strongest_correlation"] == pytest.approx(1.0, abs=1e-3)
    assert abs(result["lag_correlations"]["lag_0"]) < 0.5


def test_cross_correlation_does_not_credit_tone_that_follows_price(analyzer) -> None:
    returns = 0.01 * np.random.default_rng(6).normal(0.0, 1.0, 60)
    follows = np.concatenate([[0.0, 0.0], 100.0 * returns[:-2]])

    result = _correlate(analyzer, follows, returns)

    assert max(abs(v) for v in result["lag_correlations"].values()) < 0.6


def test_cross_correlation_keeps_the_sign_and_reads_prices_as_of_the_same_day(analyzer) -> None:
    tone = np.random.default_rng(7).normal(0.0, 1.0, 60)

    result = _correlate(analyzer, tone, -0.01 * tone)

    assert result["strongest_lag"] == "lag_0"
    assert result["strongest_correlation"] == pytest.approx(-1.0, abs=1e-3)
    read = analyzer.pit_store.get_feature_matrix.call_args.kwargs
    assert read["as_of_date"] == read["end_date"] == date(2024, 3, 22)
