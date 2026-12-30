"""No alpha signal may use a price or reading from after the day it is for.

``panel_builder`` keeps the inputs point in time; these tests cover the step
after it. Each signal is computed on the full history and again on the history
cut at a day. If the values up to that day differ, the signal looked ahead and
any backtest of it is worthless.

Also the direct tests ``alpha_research/signals/macro_regime.py`` never had.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from alpha_research.signals import macro_regime as mr
from alpha_research.signals import quanta_alpha as qa

DATES = pd.bdate_range("2024-01-01", periods=260)
TICKERS = pd.Index(["AAA", "BBB", "CCC", "DDD"])
CUTS = [130, 200, 258]


def _walk(seed: int, columns: int) -> np.ndarray:
    steps = np.random.default_rng(seed).normal(0.0005, 0.02, (len(DATES), columns))
    return 100.0 * np.cumprod(1.0 + steps, axis=0)


PRICES = pd.DataFrame(_walk(1, len(TICKERS)), index=DATES, columns=TICKERS)
VOLUME = pd.DataFrame(_walk(2, len(TICKERS)) * 1e4, index=DATES, columns=TICKERS)
LEVEL = pd.Series(_walk(3, 1)[:, 0], index=DATES)


# ── no lookahead ──────────────────────────────────────────────────────────

PRICE_SIGNALS = {
    "vol_regime_adaptive_momentum": lambda p, v: qa.vol_regime_adaptive_momentum(p),
    "dual_horizon_momentum": lambda p, v: qa.dual_horizon_momentum(p),
    "trend_volume_gate": qa.trend_volume_gate,
    "trend_volume_gate_no_volume": lambda p, v: qa.trend_volume_gate(p),
    "vol_price_divergence": qa.vol_price_divergence,
    "vol_price_divergence_no_volume": lambda p, v: qa.vol_price_divergence(p),
    "vol_regime_adaptive_equity": lambda p, v: qa.vol_regime_adaptive_equity(p),
    "dual_horizon_equity": lambda p, v: qa.dual_horizon_equity(p),
    "sector_dispersion_signal": lambda p, v: mr.sector_dispersion_signal(p),
    "relative_strength_signal": lambda p, v: mr.relative_strength_signal(p),
}

LEVEL_SIGNALS = [
    mr.vix_regime_signal, mr.vix_momentum_signal, mr.credit_spread_signal,
    mr.credit_momentum_signal, mr.yield_curve_signal, mr.financial_stress_signal,
    mr.skew_signal,
]


@pytest.mark.parametrize("cut", CUTS)
@pytest.mark.parametrize("name", PRICE_SIGNALS)
def test_price_signal_is_unchanged_by_later_prices(name: str, cut: int) -> None:
    signal = PRICE_SIGNALS[name]
    full = signal(PRICES, VOLUME)
    known = signal(PRICES.iloc[:cut], VOLUME.iloc[:cut])

    assert known.iloc[-1].notna().all()  # compares values, not blanks
    pd.testing.assert_frame_equal(known, full.iloc[:cut], check_freq=False)


@pytest.mark.parametrize("cut", CUTS)
@pytest.mark.parametrize("signal", LEVEL_SIGNALS, ids=lambda f: f.__name__)
def test_macro_signal_is_unchanged_by_later_readings(signal, cut: int) -> None:
    full = signal(LEVEL, DATES, TICKERS)
    known = signal(LEVEL.iloc[:cut], DATES[:cut], TICKERS)

    assert known.iloc[-1].notna().all()
    pd.testing.assert_frame_equal(known, full.iloc[:cut], check_freq=False)


# ── direction: a rise reads as a rise ─────────────────────────────────────


@pytest.mark.parametrize("signal", LEVEL_SIGNALS, ids=lambda f: f.__name__)
@pytest.mark.parametrize("jump", [1.5, 1 / 1.5])
def test_macro_signal_has_the_sign_of_the_move(signal, jump: float) -> None:
    """A VIX or spread jump must read positive (stress), a fall negative."""
    noise = np.random.default_rng(4).normal(0.0, 0.1, len(DATES))
    level = pd.Series(20.0 + noise, index=DATES)
    level.iloc[-3:] *= jump

    latest = signal(level, DATES, TICKERS).iloc[-1]

    assert latest.nunique() == 1  # one market-wide value for every ticker
    assert np.sign(latest.iloc[0]) == np.sign(jump - 1.0)
    assert abs(latest.iloc[0]) > 1.0


def test_relative_strength_ranks_the_biggest_gainer_highest() -> None:
    growth = np.array([1.004, 0.999, 1.001, 0.996])
    prices = pd.DataFrame(100.0 * growth ** np.arange(40)[:, None], index=DATES[:40], columns=TICKERS)

    latest = mr.relative_strength_signal(prices).iloc[-1]

    assert latest.to_dict() == {"AAA": 1.0, "CCC": 0.75, "BBB": 0.5, "DDD": 0.25}


# ── _broadcast_to_panel and _zscore_rolling ───────────────────────────────


def test_broadcast_carries_a_reading_five_sessions_and_no_further() -> None:
    """A series that stopped must go blank, not hold its last value for ever."""
    index = DATES[:10]
    out = mr._broadcast_to_panel(pd.Series([7.0], index=index[[1]]), index, TICKERS)

    assert out.shape == (10, 4)
    assert out["AAA"].isna().tolist() == [True] + [False] * 6 + [True] * 3
    assert (out.iloc[1:7] == 7.0).all(axis=None)


def test_broadcast_keeps_the_last_of_two_readings_for_one_date() -> None:
    index = DATES[:3]
    series = pd.Series([1.0, 2.0, 3.0], index=[index[0], index[0], index[1]])

    out = mr._broadcast_to_panel(series, index, TICKERS)

    assert out["AAA"].tolist() == [2.0, 3.0, 3.0]


def test_zscore_waits_for_half_a_window_and_matches_a_hand_value() -> None:
    values = pd.Series([1.0, 2.0, 3.0, 4.0, 10.0])

    assert mr._zscore_rolling(values, 20).isna().all()  # needs 10 readings
    z = mr._zscore_rolling(values, 5)
    assert z.iloc[:4].isna().all()
    # mean 4, sample standard deviation sqrt(50 / 4)
    assert z.iloc[4] == pytest.approx((10.0 - 4.0) / np.sqrt(12.5), rel=1e-6)


def test_zscore_of_a_flat_series_is_zero_not_infinite() -> None:
    assert mr._zscore_rolling(pd.Series([5.0] * 12), 10).dropna().tolist() == [0.0] * 8
