"""Move-size forecast: how big the next 1, 5 and 21 sessions' move is likely to be, never which way.

The Oracle's expected move is the standard deviation of the last 20 daily returns (``oracle/engine.py``). This module
forecasts the variance instead, with a HAR regression (Corsi 2009: last day, last week, last month) on a daily variance
built from open, high, low and close, optionally with VIX, and puts an 80 % range around no change.

Rules, pass bar and the one look: ``docs/research/move-size-v2-protocol.md``. Pure numpy: no database, no network, no
writes. Every array is ``sessions x names``; row t uses data through the close of session t only.

The daily variance follows Garman and Klass (1980) plus the squared overnight move. The set of range formulas was
taken from vivek-v-rao/OHLC-Vol (MIT, Copyright (c) 2026 Vivek Rao) and rewritten here.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

HORIZONS = (1, 5, 21)
GAP = 21                  # fitting rows end this many sessions before the forecast; at least the longest horizon
SCALE_WINDOW, SCALE_MIN = 630, 126
RANGE_WINDOW, RANGE_MIN = 252, 126       # v1 used 504 and a step of 0.005: too slow to forget 2022
RANGE_LEVEL, ACI_GAMMA = 0.80, 0.01
FLOOR_WINDOW, FLOOR_SHARE = 252, 0.01
MIN_FIT_SHARE = 0.8
PCT2 = 1e4                # variances are held in percent squared, so no regressor is tiny
GK_C = 2.0 * np.log(2.0) - 1.0

FORMS = ("log", "level")
INPUTS = ("har", "har_vix", "har_vix_down")
WINDOWS = (630, 1000)


@dataclass(frozen=True)
class Spec:
    """One configuration of the candidate."""

    form: str = "log"
    inputs: str = "har_vix"
    window: int = 630

    def __post_init__(self) -> None:
        if self.form not in FORMS or self.inputs not in INPUTS or self.window < 100:
            raise ValueError(f"unknown move-size configuration: {self}")

    @property
    def name(self) -> str:
        return f"{self.form}-{self.inputs}-{self.window}"


def _rolling_sum(x: np.ndarray, n: int) -> np.ndarray:
    """Sum of the last ``n`` rows ending at each row (fewer at the start). ``x`` must be finite."""
    c = np.cumsum(x, axis=0)
    out = c.copy()
    out[n:] = c[n:] - c[:-n]
    return out


def rolling_mean(x: np.ndarray, n: int, min_n: int | None = None) -> np.ndarray:
    """Mean of the finite values among the last ``n`` rows; NaN with fewer than ``min_n`` of them (default ``n``)."""
    ok = np.isfinite(x)
    cnt = _rolling_sum(ok.astype(float), n)
    tot = _rolling_sum(np.where(ok, x, 0.0), n)
    need = n if min_n is None else min_n
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(cnt >= need, tot / cnt, np.nan)


def lead(x: np.ndarray, h: int) -> np.ndarray:
    """Row t holds row t+h; the last ``h`` rows are NaN."""
    out = np.full_like(x, np.nan, dtype=float)
    if h < len(x):
        out[:-h] = x[h:]
    return out


def lag(x: np.ndarray, h: int) -> np.ndarray:
    out = np.full_like(x, np.nan, dtype=float)
    if h < len(x):
        out[h:] = x[:-h]
    return out


def daily_variance(open_: np.ndarray, high: np.ndarray, low: np.ndarray, close: np.ndarray, adj_close: np.ndarray,
                   ) -> tuple[np.ndarray, np.ndarray]:
    """``(v, r)``: each session's variance in percent squared, and its adjusted close-to-close log return in percent.

    A bar with a price that is missing, not positive or outside the day's range has no variance."""
    with np.errstate(invalid="ignore", divide="ignore"):
        good = np.isfinite(open_ * high * low * close * adj_close) & (low > 0) & (adj_close > 0)
        tol = 1e-6
        good &= (open_ >= low * (1 - tol)) & (open_ <= high * (1 + tol)) & (close >= low * (1 - tol)) & (close <= high * (1 + tol))
        o, hi, lo, c, a = (np.where(good, x, np.nan) for x in (open_, high, low, close, adj_close))
        overnight = np.log(o * a / c) - np.log(lag(a, 1))
        gk = 0.5 * np.log(hi / lo) ** 2 - GK_C * np.log(c / o) ** 2
        v = PCT2 * (overnight ** 2 + np.maximum(gk, 0.0))
        r = 100.0 * (np.log(a) - np.log(lag(a, 1)))
    floor = FLOOR_SHARE * lag(rolling_mean(v, FLOOR_WINDOW, 21), 1)
    return np.where(np.isfinite(floor), np.maximum(v, floor), np.where(v > 0, v, np.nan)), r


def future_sum(x: np.ndarray, h: int) -> np.ndarray:
    """Sum of rows t+1 .. t+h at row t; NaN when any of them is missing."""
    return lead(rolling_mean(x, h) * h, h)


def grid_today(r: np.ndarray, h: int, window: int = 20) -> np.ndarray:
    """The Oracle's current estimate: the sample variance of the last ``window`` daily returns, times ``h``."""
    m = rolling_mean(r, window)
    return h * (rolling_mean(r ** 2, window) - m ** 2) * window / (window - 1)


def vix_variance(vix: np.ndarray, n_names: int) -> np.ndarray:
    """VIX (one value a session) as a daily variance in percent squared, one column per name."""
    return np.repeat((np.asarray(vix, dtype=float) ** 2 / 252.0)[:, None], n_names, axis=1)


def _design(v: np.ndarray, r: np.ndarray, vixv: np.ndarray, spec: Spec) -> tuple[np.ndarray, np.ndarray]:
    """``(X, unit)``: regressors, and the size the level form divides by (ones for the log form)."""
    m5, m22 = rolling_mean(v, 5), rolling_mean(v, 22)
    down = np.minimum(r, 0.0)
    with np.errstate(invalid="ignore", divide="ignore"):
        if spec.form == "log":
            cols = [np.ones_like(v), np.log(v), np.log(m5), np.log(m22)]
            if spec.inputs != "har":
                cols.append(np.log(vixv))
            if spec.inputs == "har_vix_down":
                cols.append(-down / np.sqrt(m22))
            return np.stack(cols, axis=-1), np.ones_like(v)
        cols = [1.0 / m22, v / m22, m5 / m22, np.where(np.isfinite(m22), 1.0, np.nan)]
        if spec.inputs != "har":
            cols.append(vixv / m22)
        if spec.inputs == "har_vix_down":
            cols.append(down ** 2 / m22)
        return np.stack(cols, axis=-1), m22


def har_forecast(v: np.ndarray, r: np.ndarray, vixv: np.ndarray, h: int, spec: Spec) -> np.ndarray:
    """The regression's variance for the next ``h`` sessions, before the trailing scale. Refit every session on the
    ``spec.window`` rows that end ``GAP`` sessions earlier, so every target it learned from had already happened."""
    if h > GAP:
        raise ValueError("a horizon longer than the gap would train on outcomes that have not happened")
    x, unit = _design(v, r, vixv, spec)
    y = future_sum(v, h) / h
    with np.errstate(invalid="ignore", divide="ignore"):
        target = np.log(y) if spec.form == "log" else y / unit
    ok = np.isfinite(target) & np.isfinite(x).all(axis=-1)
    xz, yz = np.where(ok[..., None], x, 0.0), np.where(ok, target, 0.0)
    n = _rolling_sum(ok.astype(float), spec.window)
    xx = _rolling_sum(np.einsum("tni,tnj->tnij", xz, xz), spec.window)
    xy = _rolling_sum(xz * yz[..., None], spec.window)
    k = x.shape[-1]
    ridge = np.einsum("tnii->tni", xx).clip(min=1e-12) * 1e-9
    enough = n >= MIN_FIT_SHARE * spec.window
    eye = np.eye(k)
    beta = np.full(xy.shape, np.nan)
    if enough.any():
        beta[enough] = np.linalg.solve(xx[enough] + eye * ridge[enough][:, None, :], xy[enough][..., None])[..., 0]
    fit = np.einsum("tni,tni->tn", x[GAP:], beta[:-GAP])
    with np.errstate(over="ignore", invalid="ignore"):
        raw = np.exp(np.clip(fit, -20, 20)) if spec.form == "log" else fit * unit[GAP:]
    out = np.full(v.shape, np.nan)
    # keep a forecast inside what the fitting window saw: an extrapolated or negative variance is not a forecast
    lo, hi = _rolling_extremes(np.where(ok, y, np.nan), spec.window)
    out[GAP:] = np.clip(raw, lo[:-GAP], hi[:-GAP])
    return out * h


def _rolling_extremes(x: np.ndarray, n: int) -> tuple[np.ndarray, np.ndarray]:
    import pandas as pd

    roll = pd.DataFrame(x).rolling(n, min_periods=int(MIN_FIT_SHARE * n))
    return roll.min().to_numpy(), roll.max().to_numpy()


def trailing_scale(f: np.ndarray, y: np.ndarray, h: int) -> np.ndarray:
    """``f`` times the mean of outcome over forecast across the last finished forecasts (outcome known at row t)."""
    with np.errstate(invalid="ignore", divide="ignore"):
        return f * lag(rolling_mean(y / f, SCALE_WINDOW, SCALE_MIN), h)


def ranges(move: np.ndarray, f: np.ndarray, h: int, level: float = RANGE_LEVEL) -> np.ndarray:
    """Half-width, in percent, of the range around no change that should hold ``level`` of moves.

    Split conformal on ``|move| / sqrt(f)`` over the last finished forecasts, with the adaptive step of Gibbs and
    Candes (2021). ``move`` at row t is the return over t+1 .. t+h, so it enters the scores h rows later. A name whose
    level asks for more than its scores can give has an infinite range."""
    t_n, n_n = f.shape
    with np.errstate(invalid="ignore", divide="ignore"):
        score = np.abs(move) / np.sqrt(f)
    alpha0 = 1.0 - level
    alpha = np.full(n_n, alpha0)
    half = np.full(f.shape, np.nan)
    for t in range(t_n):
        done = t - h
        if done >= 0:      # the forecast made h sessions ago is settled at today's close
            m, w = move[done], half[done]
            settled = np.isfinite(m) & ~np.isnan(w)
            miss = (np.abs(m) > w).astype(float)
            alpha = np.where(settled, alpha + ACI_GAMMA * (alpha0 - miss), alpha)
        if done + 1 < RANGE_MIN:
            continue
        s = np.sort(score[max(0, done + 1 - RANGE_WINDOW):done + 1], axis=0)     # NaN sorts last
        n = np.isfinite(s).sum(axis=0)
        rank = np.ceil((n + 1) * (1.0 - alpha)).astype(int)
        q = s[np.clip(rank, 1, len(s)) - 1, np.arange(n_n)]
        q = np.where(rank > n, np.inf, np.where(rank < 1, 0.0, q))
        half[t] = np.where(n >= RANGE_MIN, q * np.sqrt(f[t]), np.nan)
    return half


def qlike(y: np.ndarray, f: np.ndarray) -> np.ndarray:
    """Zero for a perfect forecast; punishes a forecast that is too small harder than one that is too big."""
    with np.errstate(invalid="ignore", divide="ignore"):
        q = y / f
        return q - np.log(q) - 1.0


def qlike_noisy(y: np.ndarray, f: np.ndarray) -> np.ndarray:
    """The same ranking for an outcome that can be zero (a squared return)."""
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.log(f) + y / f


def forecast(v: np.ndarray, r: np.ndarray, vix: np.ndarray, spec: Spec, horizons: tuple = HORIZONS) -> dict:
    """``{h: {"variance", "half"}}``: the scaled forecast and the 80 % half-width in percent, for every session."""
    vixv = vix_variance(vix, v.shape[1])
    out = {}
    for h in horizons:
        y = future_sum(v, h)
        f = trailing_scale(har_forecast(v, r, vixv, h, spec), y, h)
        out[h] = {"variance": f, "half": ranges(future_sum(r, h), f, h)}
    return out
