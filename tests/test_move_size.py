"""analysis/move_size.py on made-up prices: no look-ahead, right answers where the answer is known, honest ranges."""
from __future__ import annotations

import numpy as np
import pytest

from analysis import move_size as ms


def world(seed: int, t: int = 2600, names: int = 3, constant: bool = False, steps: int = 78):
    """Intraday paths of ``steps`` steps with a slow volatility, so range, close and true variance agree."""
    rng = np.random.default_rng(seed)
    logvol = np.zeros((t, names))
    for i in range(1, t):
        logvol[i] = 0.98 * logvol[i - 1] + (0.0 if constant else 0.12) * rng.standard_normal(names)
    var = np.exp(2 * logvol)                                # percent squared a session
    over = np.sqrt(0.2 * var) * rng.standard_normal((t, names))
    path = np.cumsum(np.sqrt(0.8 * var / steps)[None] * rng.standard_normal((steps, t, names)), axis=0)
    r = over + path[-1]
    close = 100 * np.exp(np.cumsum(r, axis=0) / 100)
    open_ = close * np.exp(-path[-1] / 100)
    high = open_ * np.exp(np.maximum(path.max(axis=0), 0) / 100)
    low = open_ * np.exp(np.minimum(path.min(axis=0), 0) / 100)
    vix = np.sqrt(252 * var.mean(axis=1))
    return open_, high, low, close, var, vix


@pytest.fixture(scope="module")
def w():
    o, h, lo, c, var, vix = world(1)
    v, r = ms.daily_variance(o, h, lo, c, c)
    return {"bars": (o, h, lo, c), "var": var, "vix": vix, "v": v, "r": r}


def test_daily_variance_is_close_to_the_truth():
    o, h, lo, c, var, _ = world(7, t=1500, constant=True, steps=2000)
    v, r = ms.daily_variance(o, h, lo, c, c)
    assert np.nanmean(v) == pytest.approx(var.mean(), rel=0.06)      # a path seen in steps misses a little of its range
    assert np.nanvar(r) == pytest.approx(var.mean(), rel=0.08)


def test_split_and_dividend_leave_no_jump(w):
    o, h, lo, c = (x.copy() for x in w["bars"])
    adj = c.copy()
    for x in (o, h, lo, c):
        x[1000:] /= 4.0                                      # a 4-for-1 split: raw prices fall, adjusted do not
    v, r = ms.daily_variance(o, h, lo, c, adj)
    np.testing.assert_allclose(v, w["v"], rtol=1e-9)
    np.testing.assert_allclose(r, w["r"], rtol=1e-9)


def test_a_bad_bar_has_no_variance(w):
    o, h, lo, c = (x.copy() for x in w["bars"])
    h[500, 0], c[600, 1], o[700, 2] = np.nan, h[600, 1] * 1.2, 0.0
    v, _ = ms.daily_variance(o, h, lo, c, c)
    assert np.isnan(v[500, 0]) and np.isnan(v[501, 0])       # the next overnight move needs it too
    assert np.isnan(v[600, 1]) and np.isnan(v[700, 2])
    assert np.isfinite(v[502, 0])


def test_future_sum_and_todays_grid_estimate(w):
    r = w["r"]
    assert ms.future_sum(r, 5)[100, 0] == pytest.approx(r[101:106, 0].sum())
    assert np.isnan(ms.future_sum(r, 5)[-5:]).all()
    assert ms.grid_today(r, 5)[300, 1] == pytest.approx(5 * np.var(r[281:301, 1], ddof=1))


@pytest.mark.parametrize("form", ms.FORMS)
@pytest.mark.parametrize("inputs", ms.INPUTS)
def test_nothing_after_the_close_changes_a_forecast(w, form, inputs):
    """Replace every price after session 2000 with garbage: forecasts and ranges through 2000 must not move."""
    spec, cut = ms.Spec(form, inputs, 630), 2000
    base = ms.forecast(w["v"], w["r"], w["vix"], spec)
    v, r, vix = w["v"].copy(), w["r"].copy(), w["vix"].copy()
    v[cut + 1:], r[cut + 1:], vix[cut + 1:] = v[cut + 1:] * 50, 9.0, 80.0
    moved = ms.forecast(v, r, vix, spec)
    for h in ms.HORIZONS:
        for k in ("variance", "half"):
            np.testing.assert_allclose(base[h][k][:cut + 1], moved[h][k][:cut + 1], rtol=1e-9)
            assert np.isfinite(base[h][k][cut]).all()
        assert not np.allclose(base[h]["variance"][cut + 30:cut + 60], moved[h]["variance"][cut + 30:cut + 60])


def test_a_regression_matches_plain_least_squares(w):
    spec, h, t = ms.Spec("log", "har_vix", 630), 5, 1500
    x, _ = ms._design(w["v"], w["r"], ms.vix_variance(w["vix"], 3), spec)
    y = np.log(ms.future_sum(w["v"], h) / h)
    rows = slice(t - ms.GAP - 629, t - ms.GAP + 1)
    b = np.linalg.lstsq(x[rows, 0], y[rows, 0], rcond=None)[0]
    got = ms.har_forecast(w["v"], w["r"], ms.vix_variance(w["vix"], 3), h, spec)[t, 0]
    assert got == pytest.approx(h * np.exp(x[t, 0] @ b), rel=1e-5)


def test_a_horizon_past_the_gap_is_refused(w):
    with pytest.raises(ValueError):
        ms.har_forecast(w["v"], w["r"], ms.vix_variance(w["vix"], 3), ms.GAP + 1, ms.Spec())


@pytest.mark.parametrize("form", ms.FORMS)
def test_it_beats_the_20_day_estimate_when_volatility_can_be_forecast(w, form):
    f = ms.forecast(w["v"], w["r"], w["vix"], ms.Spec(form, "har", 630))
    for h in ms.HORIZONS if form == "log" else (1, 5):       # 630 rows hold 30 separate months: too few for levels
        y = ms.future_sum(w["v"], h)
        good = np.isfinite(f[h]["variance"]) & np.isfinite(y)
        assert ms.qlike(y, f[h]["variance"])[good].mean() < 0.95 * ms.qlike(y, ms.grid_today(w["r"], h))[good].mean()


def test_ranges_hold_what_they_say(w):
    f = ms.forecast(w["v"], w["r"], w["vix"], ms.Spec("log", "har", 630))
    for h, tol in ((1, 0.02), (5, 0.03), (21, 0.06)):
        move, half = ms.future_sum(w["r"], h), f[h]["half"]
        good = np.isfinite(move) & np.isfinite(half)
        assert good.sum() > 3000
        assert (np.abs(move) <= half)[good].mean() == pytest.approx(0.80, abs=tol)


def test_the_loss_is_zero_when_right_and_harsher_on_too_small():
    assert ms.qlike(np.array(2.0), np.array(2.0)) == 0
    assert ms.qlike(np.array(2.0), np.array(1.0)) > ms.qlike(np.array(2.0), np.array(4.0))
