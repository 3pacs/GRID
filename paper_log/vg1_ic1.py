"""VG1 (volatility gap) and IC1 (implied-correlation crowding): forward paper-log evaluator.

Both tests are pre-registered in ``docs/paper_log/vg1-volatility-gap-v1-preregistration.md`` and
``docs/paper_log/ic1-implied-correlation-v1-preregistration.md``. The UTF-8 LF body strictly between each file's
body markers is pinned here by SHA-256 (:data:`VG1_BODY_SHA256`, :data:`IC1_BODY_SHA256`), the pattern of
``analysis/gex_intraday_prereg.py``. The git commit that adds a file is its registration record.

Start: each test has a ``*_START`` constant, ``None`` until the owner sets it, after the merge, to the first NYSE
regular session strictly after the merge's New York date (one code line; the pinned body does not change). While
it is ``None``, :func:`status` reports "not started" and :func:`evaluate_vg1` / :func:`evaluate_ic1` refuse.

Until a test has :data:`EVAL_N` valid sessions after its start, :func:`status` returns counts only (sessions
decided, valid, pending, exclusions by reason code) and the evaluate functions raise :class:`NotEvaluable` before
any outcome value is computed. The look uses the first :data:`EVAL_N` valid sessions in date order, so a repeat
call gives the same verdict.

Point in time. Every input for decision day ``t`` (the value at ``t`` and the trailing history behind it) is the
value GRID held at :func:`cutoff` ``(t)``: 09:00 America/New_York on the next NYSE session, by ``raw_series``
receipt (``pull_timestamp``). Each outcome value dated ``d`` is the value held at ``cutoff(d)``. SPY prices are
completed captures only (``store.observations.read_completed_closes`` with
``evaluation.prices.us_listed_close_boundary``); VIX and COR3M are Cboe's own closes (``CBOE:VIX``,
``CBOE:COR3M``, source ``CBOE``). ``resolved_series`` is not read: it has no write clock.

Read-only. Nothing here writes to the database, places an order or changes a weight, signal or briefing.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

# The logger config.py exports (``from config import log``) is this one; importing config needs DB settings.
from loguru import logger as log
from sqlalchemy import text

from ingestion.market_calendar import is_market_open

REPO = Path(__file__).resolve().parents[1]
NY = ZoneInfo("America/New_York")
BODY_START = "<!-- PREREG-BODY-START -->"
BODY_END = "<!-- PREREG-BODY-END -->"

VG1_ID = "vg1-volatility-gap-v1"
IC1_ID = "ic1-implied-correlation-v1"
VG1_PREREG_PATH = Path("docs/paper_log/vg1-volatility-gap-v1-preregistration.md")
IC1_PREREG_PATH = Path("docs/paper_log/ic1-implied-correlation-v1-preregistration.md")
VG1_BODY_SHA256 = "1d45d2b77d950cb19e5721bae58adc5ea42a147b2200a8fb54419973f179f8c5"
IC1_BODY_SHA256 = "e874119ee74ac34b017926806e16846507bd8c456789be2e03b9af269a1fe805"
REGISTERED_ON = date(2026, 12, 17)

#: Set by the owner after the merge: the first NYSE regular session strictly after the merge's New York date.
VG1_START: date | None = date(2026, 12, 23)  # #1789 merged 2026-12-22 18:25 ET; set by the owner 2026-12-22
IC1_START: date | None = date(2026, 12, 23)  # #1789 merged 2026-12-22 18:25 ET; set by the owner 2026-12-22

EVAL_N = 250                    # valid sessions at the one look
TRAIL = 252                     # trailing sessions behind terciles and percentiles
MIN_TRAIL = 200                 # of those, at least this many must be computable
RV_WINDOW = 20                  # daily log returns in RV20
VG1_H = 21                      # VG1 outcome horizon, sessions
IC1_H = 5                       # IC1 outcome horizon, sessions
NW_LAGS = 21                    # Newey-West (Bartlett) lags
STALE_RUN = 5                   # identical consecutive prints that mark a series stale
CLOSE_REL_TOL = 5e-4            # held SPY vintages of one label that disagree beyond this are ambiguous
CUTOFF_TIME = time(9, 0)        # America/New_York, on the next session
VG1_MIN_TERCILE = 40
IC1_MIN_CROWDED = 20
IC1_PERCENTILE = 20.0
IC1_DRAWDOWN = -0.02
BOOT_B = 10_000
BOOT_BLOCK = 5
BOOT_SEED = 20261217
ALPHA = 0.05
STOP_AT = 30                    # stop rule: the first 30 sessions after START in date order, a fixed cohort
STOP_EXCLUDED_FRACTION = 0.10
HISTORY_DAYS = 420              # calendar days of input history read before START (>= 272 sessions)
VINTAGE_LIMIT = 200_000
SPY = "SPY"
VIX_ID = "CBOE:VIX"
ICORR_ID = "CBOE:COR3M"
CBOE_SOURCE = "CBOE"
UNAVAILABLE = "UNAVAILABLE"
AMBIGUOUS = "ambiguous"

Vintages = Mapping[date, Sequence[tuple[datetime, float]]]


class PreregError(ValueError):
    """A pre-registration body does not match its pin."""


class NotStarted(RuntimeError):
    """The test's START constant is unset: nothing is counted or evaluated."""


class NotEvaluable(RuntimeError):
    """Fewer than :data:`EVAL_N` valid sessions: no outcome may be computed yet."""

    def __init__(self, status: dict[str, Any]) -> None:
        super().__init__(f"{status['hypothesis']}: {status['valid']} of {EVAL_N} valid sessions; no look yet")
        self.status = status


# ── Registration pins ────────────────────────────────────────────────────────

def prereg_body(text: str) -> str:
    text = text.replace("\r\n", "\n")
    if text.count(BODY_START) != 1 or text.count(BODY_END) != 1:
        raise PreregError("pre-registration needs exactly one body start and end marker")
    start, end = text.index(BODY_START) + len(BODY_START), text.index(BODY_END)
    if end <= start:
        raise PreregError("pre-registration body markers are out of order")
    return text[start:end]


def body_sha256(body: str) -> str:
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def check_prereg(which: str, repo_root: Path = REPO) -> str:
    """The body's SHA-256, or :class:`PreregError` when it differs from the pin."""
    path, pinned = {"vg1": (VG1_PREREG_PATH, VG1_BODY_SHA256), "ic1": (IC1_PREREG_PATH, IC1_BODY_SHA256)}[which]
    actual = body_sha256(prereg_body((Path(repo_root) / path).read_text(encoding="utf-8")))
    if actual != pinned:
        raise PreregError(f"{which} pre-registration body sha256 {actual} != pinned {pinned}")
    return actual


# ── Sessions and the availability cutoff ────────────────────────────────────

def sessions(start: date, end: date) -> list[date]:
    """NYSE regular sessions in ``[start, end]`` (``ingestion.market_calendar.is_market_open``)."""
    out, d = [], start
    while d <= end:
        if is_market_open(d):
            out.append(d)
        d += timedelta(days=1)
    return out


def next_session(d: date) -> date:
    d += timedelta(days=1)
    while not is_market_open(d):
        d += timedelta(days=1)
    return d


def cutoff(d: date) -> datetime:
    """09:00 America/New_York on the first session after ``d``, as an aware UTC instant."""
    return datetime.combine(next_session(d), CUTOFF_TIME, tzinfo=NY).astimezone(UTC)


def _utc(ts: datetime) -> datetime:
    return ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)


def held(vintages: Vintages, d: date, cut: datetime, *, tol: float | None = None) -> float | str | None:
    """The newest vintage of label ``d`` received at or before ``cut``; :data:`AMBIGUOUS` when the held
    vintages disagree beyond ``tol``; ``None`` when none was received by then."""
    rows = sorted(((_utc(ts), float(x)) for ts, x in vintages.get(d, ()) if _utc(ts) <= cut), key=lambda r: r[0])
    rows = [r for r in rows if math.isfinite(r[1])]
    if not rows:
        return None
    if tol is not None:
        lo, hi = min(x for _, x in rows), max(x for _, x in rows)
        if lo <= 0 or (hi - lo) / lo > tol:
            return AMBIGUOUS
    return rows[-1][1]


def _held_array(vintages: Vintages, days: Sequence[date], cut: datetime,
                tol: float | None = None) -> tuple[np.ndarray, np.ndarray]:
    """Values held at ``cut`` for ``days`` (NaN when missing or ambiguous) and the ambiguity mask."""
    vals = np.full(len(days), np.nan)
    amb = np.zeros(len(days), dtype=bool)
    for k, d in enumerate(days):
        v = held(vintages, d, cut, tol=tol)
        if v == AMBIGUOUS:
            amb[k] = True
        elif v is not None:
            vals[k] = float(v)
    return vals, amb


# ── Definitions (pure arithmetic) ────────────────────────────────────────────

def realized_vol(closes: Sequence[float]) -> float:
    """sqrt(252) x sample standard deviation (ddof 1) of the daily log returns between consecutive closes."""
    c = np.asarray(closes, dtype=float)
    if len(c) < 3 or not np.all(np.isfinite(c)) or np.any(c <= 0):
        return float("nan")
    return float(math.sqrt(252.0) * np.std(np.diff(np.log(c)), ddof=1))


def rolling_rv(closes: np.ndarray, window: int = RV_WINDOW) -> np.ndarray:
    """RV over the ``window`` returns ending at each position (NaN where any of its closes is missing)."""
    c = np.asarray(closes, dtype=float)
    out = np.full(len(c), np.nan)
    if len(c) < window + 1:
        return out
    with np.errstate(invalid="ignore", divide="ignore"):
        r = np.diff(np.log(np.where(c > 0, c, np.nan)))
    win = np.lib.stride_tricks.sliding_window_view(r, window)
    ok = np.all(np.isfinite(win), axis=1)
    sd = np.full(len(win), np.nan)
    if ok.any():
        sd[ok] = np.std(win[ok], axis=1, ddof=1) * math.sqrt(252.0)
    out[window:] = sd
    return out


def max_drawdown_5(close_t: float, lows: Sequence[float]) -> float:
    """MDD5 = min(low over t+1..t+5) / close_t - 1."""
    return float(min(lows) / close_t - 1.0)


def range_5(highs: Sequence[float], lows: Sequence[float]) -> float:
    """RNG5 = ln(max high / min low over t+1..t+5)."""
    return float(math.log(max(highs) / min(lows)))


def tercile_bounds(trailing: np.ndarray) -> tuple[float, float]:
    x = trailing[np.isfinite(trailing)]
    q1, q2 = np.percentile(x, [100.0 / 3.0, 200.0 / 3.0])
    return float(q1), float(q2)


def tercile_of(x: float, q1: float, q2: float) -> str:
    return "bottom" if x <= q1 else ("top" if x > q2 else "middle")


def _stale(values: np.ndarray) -> bool:
    tail = values[-STALE_RUN:]
    return len(tail) == STALE_RUN and bool(np.all(np.isfinite(tail))) and bool(np.all(tail == tail[-1]))


# ── Panel and per-session decisions ──────────────────────────────────────────

@dataclass(frozen=True)
class Panel:
    """Every received vintage (receipt instant, value) per label date, per input."""

    close: Vintages
    high: Vintages = field(default_factory=dict)
    low: Vintages = field(default_factory=dict)
    vix: Vintages = field(default_factory=dict)
    icorr: Vintages = field(default_factory=dict)


@dataclass(frozen=True)
class Decision:
    day: date
    status: str                                   # valid | excluded | pending
    reason: str | None = None
    features: dict[str, Any] = field(default_factory=dict)
    outcome_days: tuple[date, ...] = ()


def _calendar(start: date, evaluated_at: datetime) -> tuple[list[date], dict[date, int]]:
    end = evaluated_at.astimezone(NY).date() + timedelta(days=60)
    days = sessions(start - timedelta(days=HISTORY_DAYS), end)
    return days, {d: i for i, d in enumerate(days)}


def _outcome_ready(vintages: Iterable[Vintages], days: Sequence[date]) -> bool:
    for d in days:
        cut = cutoff(d)
        for v in vintages:
            x = held(v, d, cut, tol=CLOSE_REL_TOL)
            if x is None or x == AMBIGUOUS:
                return False
    return True


def _close_check(c: np.ndarray, camb: np.ndarray) -> str | None:
    if camb[-1]:
        return "ambiguous_close"
    if not np.isfinite(c[-1]):
        return "missing_close"
    return None


def vg1_decisions(panel: Panel, start: date, evaluated_at: datetime) -> list[Decision]:
    """One decision per session from ``start`` whose cutoff has passed at ``evaluated_at``. No outcome value is
    computed here: outcome dates are only checked for a held, unambiguous close."""
    days, _ = _calendar(start, evaluated_at)
    lookback = TRAIL + RV_WINDOW
    out: list[Decision] = []
    for i, t in enumerate(days):
        if t < start:
            continue
        cut = cutoff(t)
        if cut > evaluated_at:
            break
        if i < lookback:
            out.append(Decision(t, "excluded", "short_history"))
            continue
        window = days[i - lookback:i + 1]
        c, camb = _held_array(panel.close, window, cut, CLOSE_REL_TOL)
        v, _ = _held_array(panel.vix, window, cut)
        reason = _close_check(c, camb)
        if reason is None and not np.isfinite(v[-1]):
            reason = "missing_vix"
        if reason is None and _stale(v):
            reason = "stale_vix"
        rv = rolling_rv(c)
        gap = v / 100.0 - rv
        if reason is None and not np.isfinite(gap[-1]):
            reason = "short_history"
        trailing = gap[-1 - TRAIL:-1]
        if reason is None and int(np.isfinite(trailing).sum()) < MIN_TRAIL:
            reason = "short_history"
        if reason is not None:
            out.append(Decision(t, "excluded", reason))
            continue
        q1, q2 = tercile_bounds(trailing)
        feats = {"vix": float(v[-1]), "rv20": float(rv[-1]), "gap": float(gap[-1]),
                 "q1": q1, "q2": q2, "tercile": tercile_of(float(gap[-1]), q1, q2)}
        horizon = tuple(days[i + 1:i + 1 + VG1_H])
        if cutoff(horizon[-1]) > evaluated_at:
            out.append(Decision(t, "pending", "horizon_open", feats, horizon))
        elif not _outcome_ready([panel.close], horizon):
            out.append(Decision(t, "excluded", "missing_outcome", feats, horizon))
        else:
            out.append(Decision(t, "valid", None, feats, horizon))
    return out


def ic1_decisions(panel: Panel, start: date, evaluated_at: datetime) -> list[Decision]:
    """As :func:`vg1_decisions`, for IC1: percentiles over the prior :data:`TRAIL` sessions only."""
    days, _ = _calendar(start, evaluated_at)
    out: list[Decision] = []
    for i, t in enumerate(days):
        if t < start:
            continue
        cut = cutoff(t)
        if cut > evaluated_at:
            break
        if i < TRAIL:
            out.append(Decision(t, "excluded", "short_history"))
            continue
        window = days[i - TRAIL:i + 1]
        c, camb = _held_array(panel.close, window[-1:], cut, CLOSE_REL_TOL)
        v, _ = _held_array(panel.vix, window, cut)
        ic, _ = _held_array(panel.icorr, window, cut)
        reason = _close_check(c, camb)
        for name, arr in (("vix", v), ("icorr", ic)):
            if reason is None and not np.isfinite(arr[-1]):
                reason = f"missing_{name}"
            if reason is None and _stale(arr):
                reason = f"stale_{name}"
        v_prior, ic_prior = v[:-1], ic[:-1]
        if reason is None and (int(np.isfinite(v_prior).sum()) < MIN_TRAIL
                               or int(np.isfinite(ic_prior).sum()) < MIN_TRAIL):
            reason = "short_history"
        if reason is not None:
            out.append(Decision(t, "excluded", reason))
            continue
        v_p20 = float(np.percentile(v_prior[np.isfinite(v_prior)], IC1_PERCENTILE))
        ic_p20 = float(np.percentile(ic_prior[np.isfinite(ic_prior)], IC1_PERCENTILE))
        q1, q2 = tercile_bounds(v_prior)
        feats = {"close": float(c[-1]), "vix": float(v[-1]), "icorr": float(ic[-1]), "vix_p20": v_p20,
                 "icorr_p20": ic_p20, "crowded": bool(ic[-1] <= ic_p20 and v[-1] <= v_p20),
                 "vix_tercile": tercile_of(float(v[-1]), q1, q2)}
        horizon = tuple(days[i + 1:i + 1 + IC1_H])
        if cutoff(horizon[-1]) > evaluated_at:
            out.append(Decision(t, "pending", "horizon_open", feats, horizon))
        elif not _outcome_ready([panel.high, panel.low], horizon):
            out.append(Decision(t, "excluded", "missing_outcome", feats, horizon))
        else:
            out.append(Decision(t, "valid", None, feats, horizon))
    return out


_DECIDERS: dict[str, Callable[[Panel, date, datetime], list[Decision]]] = {"vg1": vg1_decisions, "ic1": ic1_decisions}
_IDS = {"vg1": VG1_ID, "ic1": IC1_ID}


def _start_for(which: str) -> date | None:
    return {"vg1": VG1_START, "ic1": IC1_START}[which]


def _check_start(start: date) -> None:
    if start <= REGISTERED_ON or not is_market_open(start):
        raise ValueError(f"START {start} must be an NYSE session after the registration date {REGISTERED_ON}")


def status(which: str, panel: Panel, *, start: date | None, evaluated_at: datetime) -> dict[str, Any]:
    """Counts only: never an outcome, a mean, a slope or a p-value."""
    if start is None:
        return {"hypothesis": _IDS[which], "started": False, "valid": 0, "needed": EVAL_N,
                "reason": "START is not set; the owner sets it after the merge"}
    _check_start(start)
    decisions = _DECIDERS[which](panel, start, evaluated_at)
    excluded: dict[str, int] = {}
    for d in decisions:
        if d.status == "excluded":
            excluded[d.reason or "unknown"] = excluded.get(d.reason or "unknown", 0) + 1
    # The cohort is the first STOP_AT sessions in date order, pending or not, so a later session's input
    # failure can never stand in for an earlier session whose horizon is still open. An exclusion is final
    # (inputs and outcomes are read as held at their own cutoffs), so the count only grows: the rule fires as
    # soon as it is exceeded, and is cleared only once every cohort session has resolved.
    cohort = decisions[:STOP_AT]
    cohort_excluded = sum(1 for d in cohort if d.status == "excluded")
    resolved = len(cohort) == STOP_AT and all(d.status != "pending" for d in cohort)
    triggered = cohort_excluded > STOP_EXCLUDED_FRACTION * STOP_AT
    valid = sum(1 for d in decisions if d.status == "valid")
    return {
        "hypothesis": _IDS[which], "started": True, "start": start.isoformat(),
        "evaluated_at": evaluated_at.astimezone(UTC).isoformat(),
        "sessions": len(decisions), "valid": valid, "pending": sum(1 for d in decisions if d.status == "pending"),
        "excluded": dict(sorted(excluded.items())), "needed": EVAL_N, "evaluable": valid >= EVAL_N,
        "stop_rule": {"checked_on": sum(1 for d in cohort if d.status != "pending"), "cohort": len(cohort),
                      "excluded": cohort_excluded, "resolved": resolved, "triggered": triggered},
    }


def _sample(which: str, panel: Panel, start: date | None, evaluated_at: datetime) -> list[Decision]:
    """The first :data:`EVAL_N` valid sessions, or :class:`NotStarted` / :class:`NotEvaluable` before any
    outcome is computed."""
    if start is None:
        raise NotStarted(f"{_IDS[which]}: START is not set")
    st = status(which, panel, start=start, evaluated_at=evaluated_at)
    if st["stop_rule"]["triggered"]:
        raise NotEvaluable({**st, "reason": "stop rule triggered: fix in a v2 with a new start"})
    if not st["evaluable"] or not st["stop_rule"]["resolved"]:
        raise NotEvaluable(st)
    return [d for d in _DECIDERS[which](panel, start, evaluated_at) if d.status == "valid"][:EVAL_N]


# ── Statistics ───────────────────────────────────────────────────────────────

def ols_nw(y: np.ndarray, X: np.ndarray, lags: int = NW_LAGS) -> tuple[np.ndarray, np.ndarray]:
    """OLS coefficients and Newey-West (Bartlett kernel, ``lags`` lags, no small-sample factor) standard errors.

    Rows are in date order; excluded sessions leave gaps that are treated as adjacent. NaN when ``X`` is singular.
    """
    y = np.asarray(y, dtype=float)
    X = np.asarray(X, dtype=float)
    k = X.shape[1]
    try:
        xtx_inv = np.linalg.inv(X.T @ X)
    except np.linalg.LinAlgError:
        return np.full(k, np.nan), np.full(k, np.nan)
    beta = xtx_inv @ X.T @ y
    u = X * (y - X @ beta)[:, None]
    s = u.T @ u
    for lag in range(1, min(lags, len(y) - 1) + 1):
        g = u[lag:].T @ u[:-lag]
        s += (1.0 - lag / (lags + 1.0)) * (g + g.T)
    cov = xtx_inv @ s @ xtx_inv
    return beta, np.sqrt(np.maximum(np.diag(cov), 0.0))


def one_sided_p(estimate: float, se: float) -> float:
    """P(Z >= estimate / se) under the standard normal; NaN without a positive finite SE."""
    if not (math.isfinite(estimate) and math.isfinite(se) and se > 0):
        return float("nan")
    return 0.5 * math.erfc(estimate / se / math.sqrt(2.0))


def mbb_indices(n: int, block: int, draws: int, rng: np.random.Generator) -> np.ndarray:
    """Moving-block bootstrap row indices, shape (draws, n): blocks of ``block`` consecutive rows with uniform
    starts in [0, n - block], concatenated and cut to n."""
    block = max(1, min(block, n))
    nb = -(-n // block)
    starts = rng.integers(0, n - block + 1, size=(draws, nb))
    return (starts[:, :, None] + np.arange(block)).reshape(draws, nb * block)[:, :n]


def _tercile_dummies(terciles: Sequence[str]) -> np.ndarray:
    return np.array([[t == "bottom", t == "middle", t == "top"] for t in terciles], dtype=float)


def _vg1_block(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Report (a) and (b) on a set of rows: slope of VRPfwd on gap, means by tercile with NW SEs."""
    n = len(rows)
    out: dict[str, Any] = {"n": n, "by_tercile": {}}
    if n == 0:
        return out
    gap = np.array([r["gap"] for r in rows])
    vrp = np.array([r["vrp_fwd"] for r in rows])
    r21 = np.array([r["r21"] for r in rows])
    terc = [r["tercile"] for r in rows]
    if n >= 3:
        b, se = ols_nw(vrp, np.column_stack([np.ones(n), gap]))
        out["vrp_slope_on_gap"] = {"slope": float(b[1]), "nw_se": float(se[1]), "intercept": float(b[0])}
    d = _tercile_dummies(terc)
    present = d.sum(axis=0) > 0
    mv, sv = ols_nw(vrp, d[:, present]) if present.any() else (np.array([]), np.array([]))
    mr, sr = ols_nw(r21, d[:, present]) if present.any() else (np.array([]), np.array([]))
    k = 0
    for j, name in enumerate(("bottom", "middle", "top")):
        if not present[j]:
            out["by_tercile"][name] = {"n": 0}
            continue
        out["by_tercile"][name] = {"n": int(d[:, j].sum()), "mean_vrp_fwd": float(mv[k]), "vrp_nw_se": float(sv[k]),
                                   "mean_r21": float(mr[k]), "r21_nw_se": float(sr[k])}
        k += 1
    return out


def evaluate_vg1(panel: Panel, *, start: date | None = None, evaluated_at: datetime,
                 regimes: Callable[[Sequence[date]], Mapping[date, str]] | None = None) -> dict[str, Any]:
    """The one VG1 look. Raises before any outcome is computed unless :data:`EVAL_N` valid sessions exist."""
    start = VG1_START if start is None else start
    sample = _sample("vg1", panel, start, evaluated_at)
    regime = dict(regimes([d.day for d in sample])) if regimes is not None else {}
    rows: list[dict[str, Any]] = []
    for d in sample:
        c_t = held(panel.close, d.day, cutoff(d.day), tol=CLOSE_REL_TOL)
        closes = [float(c_t)] + [float(held(panel.close, x, cutoff(x), tol=CLOSE_REL_TOL)) for x in d.outcome_days]
        rv_fwd = realized_vol(closes)
        rows.append({"day": d.day, "gap": d.features["gap"], "tercile": d.features["tercile"],
                     "vrp_fwd": d.features["vix"] / 100.0 - rv_fwd, "r21": math.log(closes[-1] / closes[0]),
                     "regime": regime.get(d.day, UNAVAILABLE)})
    n = len(rows)
    terc = [r["tercile"] for r in rows]
    n_top, n_bottom = terc.count("top"), terc.count("bottom")
    vrp = np.array([r["vrp_fwd"] for r in rows])
    b, se = ols_nw(vrp, np.column_stack([np.ones(n), [t == "middle" for t in terc], [t == "top" for t in terc]]))
    diff, diff_se = float(b[2]), float(se[2])
    p = one_sided_p(diff, diff_se)
    if n_top < VG1_MIN_TERCILE or n_bottom < VG1_MIN_TERCILE or not math.isfinite(p):
        verdict = "INCONCLUSIVE"
    else:
        verdict = "PASS" if diff > 0 and p < ALPHA else "FAIL"
    regimes_seen = sorted({r["regime"] for r in rows})
    return {
        "hypothesis": VG1_ID, "prereg_sha256": VG1_BODY_SHA256, "start": start.isoformat() if start else None,
        "window": [rows[0]["day"].isoformat(), rows[-1]["day"].isoformat()], "n": n,
        "report_a_b": _vg1_block(rows),
        "by_regime": {g: _vg1_block([r for r in rows if r["regime"] == g]) for g in regimes_seen},
        "report_b_note": "R21 by tercile is underpowered (about 12 independent 21-session windows); reported, never judged",
        "h_a": {"top_minus_bottom_vrp_fwd": diff, "nw_se": diff_se, "nw_lags": NW_LAGS, "one_sided_p": p,
                "n_top": n_top, "n_bottom": n_bottom, "alpha": ALPHA, "verdict": verdict},
    }


def _ic1_groups(flag: np.ndarray, mdd: np.ndarray, rng5: np.ndarray, hit: np.ndarray) -> dict[str, float]:
    out: dict[str, float] = {}
    for name, m in (("crowded", flag), ("not_crowded", ~flag)):
        k = int(m.sum())
        out[f"n_{name}"] = k
        out[f"mean_mdd5_{name}"] = float(mdd[m].mean()) if k else float("nan")
        out[f"mean_rng5_{name}"] = float(rng5[m].mean()) if k else float("nan")
        out[f"p_drawdown_{name}"] = float(hit[m].mean()) if k else float("nan")
    for stat in ("mean_mdd5", "mean_rng5", "p_drawdown"):
        out[f"{stat}_diff"] = out[f"{stat}_crowded"] - out[f"{stat}_not_crowded"]
    return out


def _ic1_cis(flag: np.ndarray, mdd: np.ndarray, rng5: np.ndarray, hit: np.ndarray) -> dict[str, Any]:
    """95% percentile CIs from a joint moving-block bootstrap of the rows (own generator, seed BOOT_SEED)."""
    n = len(flag)
    if n == 0:
        return {}
    idx = mbb_indices(n, BOOT_BLOCK, BOOT_B, np.random.default_rng(BOOT_SEED))
    f = flag[idx].astype(float)
    nc, nn = f.sum(axis=1), (1.0 - f).sum(axis=1)
    ok = (nc > 0) & (nn > 0)
    cis: dict[str, Any] = {"draws_used": int(ok.sum()), "draws_dropped": int((~ok).sum())}
    if not ok.any():
        return cis
    for stat, x in (("mean_mdd5", mdd), ("mean_rng5", rng5), ("p_drawdown", hit.astype(float))):
        xs = x[idx]
        crowded = (xs * f).sum(axis=1)[ok] / nc[ok]
        other = (xs * (1.0 - f)).sum(axis=1)[ok] / nn[ok]
        for name, val in (("crowded", crowded), ("not_crowded", other), ("diff", crowded - other)):
            lo, hi = np.percentile(val, [2.5, 97.5])
            cis[f"{stat}_{name}"] = [float(lo), float(hi)]
    return cis


def ic1_null_p(flag: np.ndarray, hit: np.ndarray, observed: float) -> float:
    """One-sided p for P(hit | crowded) - P(hit | not crowded): flags stay in place, the hit series is
    moving-block resampled (block 5, B draws, own generator seeded BOOT_SEED); p = (1 + #{d* >= d}) / (B + 1)."""
    n_c, n_n = int(flag.sum()), int((~flag).sum())
    if n_c == 0 or n_n == 0 or not math.isfinite(observed):
        return float("nan")
    idx = mbb_indices(len(hit), BOOT_BLOCK, BOOT_B, np.random.default_rng(BOOT_SEED))
    hs = hit.astype(float)[idx]
    f = flag.astype(float)
    d_star = hs @ f / n_c - hs @ (1.0 - f) / n_n
    return float((1 + int(np.sum(d_star >= observed - 1e-12))) / (BOOT_B + 1))


def evaluate_ic1(panel: Panel, *, start: date | None = None, evaluated_at: datetime) -> dict[str, Any]:
    """The one IC1 look. Raises before any outcome is computed unless :data:`EVAL_N` valid sessions exist."""
    start = IC1_START if start is None else start
    sample = _sample("ic1", panel, start, evaluated_at)
    mdd, rng5 = [], []
    for d in sample:
        highs = [float(held(panel.high, x, cutoff(x), tol=CLOSE_REL_TOL)) for x in d.outcome_days]
        lows = [float(held(panel.low, x, cutoff(x), tol=CLOSE_REL_TOL)) for x in d.outcome_days]
        mdd.append(max_drawdown_5(d.features["close"], lows))
        rng5.append(range_5(highs, lows))
    flag = np.array([d.features["crowded"] for d in sample], dtype=bool)
    mdd_a, rng_a = np.array(mdd), np.array(rng5)
    hit = mdd_a <= IC1_DRAWDOWN
    groups = _ic1_groups(flag, mdd_a, rng_a, hit)
    observed = groups["p_drawdown_diff"]
    p = ic1_null_p(flag, hit, observed)
    if groups["n_crowded"] < IC1_MIN_CROWDED or not math.isfinite(p):
        verdict = "INCONCLUSIVE"
    else:
        verdict = "PASS" if observed > 0 and p < ALPHA else "FAIL"
    terc = np.array([d.features["vix_tercile"] for d in sample])
    by_vix = {}
    for name in ("bottom", "middle", "top"):
        m = terc == name
        by_vix[name] = {**_ic1_groups(flag[m], mdd_a[m], rng_a[m], hit[m]),
                        "ci95": _ic1_cis(flag[m], mdd_a[m], rng_a[m], hit[m])}
    return {
        "hypothesis": IC1_ID, "prereg_sha256": IC1_BODY_SHA256, "start": start.isoformat() if start else None,
        "window": [sample[0].day.isoformat(), sample[-1].day.isoformat()], "n": len(sample),
        "report": {**groups, "ci95": _ic1_cis(flag, mdd_a, rng_a, hit)}, "by_vix_tercile": by_vix,
        "test": {"p_drawdown_diff": observed, "one_sided_p": p, "bootstrap": {"block": BOOT_BLOCK, "draws": BOOT_B,
                 "seed": BOOT_SEED}, "n_crowded": groups["n_crowded"], "alpha": ALPHA, "verdict": verdict},
    }


# ── Read-only loaders ────────────────────────────────────────────────────────

def _completed(conn: Any, field_name: str, start: date, end: date, evaluated_at: datetime) -> dict[date, list]:
    from evaluation.prices import COMPLETED_CLOSE_SOURCES, us_listed_close_boundary
    from store.observations import read_completed_closes

    got = read_completed_closes(conn, f"YF:{SPY}:{field_name}", start=start, end=end,
                                boundary=us_listed_close_boundary, source=COMPLETED_CLOSE_SOURCES,
                                as_of_ts=evaluated_at)
    return {d: list(cc.vintages) for d, cc in got.items()}


def _cboe(conn: Any, series_id: str, start: date, end: date, evaluated_at: datetime) -> dict[date, list]:
    from store.observations import read_vintages

    obs = read_vintages(conn, series_id, start=start, end=end, limit=VINTAGE_LIMIT)
    if len(obs) >= VINTAGE_LIMIT:
        raise RuntimeError(f"{series_id}: vintage read hit its limit {VINTAGE_LIMIT}; refusing a truncated read")
    out: dict[date, list] = {}
    for o in obs:
        if (o.source or "").lower() != CBOE_SOURCE.lower() or o.pull_timestamp is None:
            continue
        ts = _utc(o.pull_timestamp)
        if ts <= evaluated_at:
            out.setdefault(o.obs_date, []).append((ts, float(o.value)))
    return out


def load_panel(conn: Any, which: str, *, start: date, evaluated_at: datetime) -> Panel:
    """Every received vintage the test reads, from ``start - HISTORY_DAYS`` to the evaluation date. Read-only."""
    lo, hi = start - timedelta(days=HISTORY_DAYS), evaluated_at.astimezone(NY).date()
    close = _completed(conn, "close", lo, hi, evaluated_at)
    vix = _cboe(conn, VIX_ID, lo, hi, evaluated_at)
    if which == "vg1":
        return Panel(close=close, vix=vix)
    return Panel(close=close, vix=vix, icorr=_cboe(conn, ICORR_ID, lo, hi, evaluated_at),
                 high=_completed(conn, "high", lo, hi, evaluated_at), low=_completed(conn, "low", lo, hi, evaluated_at))


def gamma_regimes(engine: Any) -> Callable[[Sequence[date]], dict[date, str]]:
    """Regime_t = ``gamma_state.regime`` of the ``market_state_daily`` record for session t as it stood at
    ``cutoff(t)`` (``market_state_reader.read_decision_record``); :data:`UNAVAILABLE` otherwise."""
    from intelligence.regime.market_state_reader import read_decision_record

    def read(days: Sequence[date]) -> dict[date, str]:
        out: dict[date, str] = {}
        for t in days:
            got = read_decision_record(engine, on_or_before=t, known_at=cutoff(t))
            rec = got.record
            gs = (rec.record.get("gamma_state") or {}) if rec is not None and rec.session == t else {}
            out[t] = str(gs["regime"]) if gs.get("status") == "ok" and gs.get("regime") else UNAVAILABLE
        return out

    return read


def run(which: str, mode: str, engine: Any, *, evaluated_at: datetime | None = None) -> dict[str, Any]:
    check_prereg(which)
    now = evaluated_at or datetime.now(UTC)
    start = _start_for(which)
    if start is None:
        if mode == "evaluate":
            raise NotStarted(f"{_IDS[which]}: START is not set")
        return status(which, Panel(close={}), start=None, evaluated_at=now)
    with engine.connect() as conn:
        if conn.dialect.name == "postgresql":
            conn.execute(text("SET TRANSACTION READ ONLY"))
        panel = load_panel(conn, which, start=start, evaluated_at=now)
    if mode == "status":
        return status(which, panel, start=start, evaluated_at=now)
    if which == "vg1":
        return evaluate_vg1(panel, start=start, evaluated_at=now, regimes=gamma_regimes(engine))
    return evaluate_ic1(panel, start=start, evaluated_at=now)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m paper_log.vg1_ic1", description=__doc__.splitlines()[0])
    ap.add_argument("mode", choices=("status", "evaluate"))
    ap.add_argument("which", choices=("vg1", "ic1"))
    args = ap.parse_args(argv)
    from db import get_engine

    try:
        result = run(args.which, args.mode, get_engine())
    except (NotStarted, NotEvaluable) as exc:
        log.info("vg1_ic1: {e}", e=str(exc))
        print(json.dumps(getattr(exc, "status", {"refused": str(exc)}), indent=2, default=str))
        return 2
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
