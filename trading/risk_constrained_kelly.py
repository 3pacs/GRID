"""
GRID — risk-constrained Kelly sizing for one repeated bet.

Source: Busseti, Ryu and Boyd, "Risk-Constrained Kelly Gambling" (2016),
arXiv:1603.06183.

The Kelly helpers elsewhere in ``trading/`` size a win-or-lose bet from a
hit rate and a payoff ratio, then apply a fixed cap or a fixed fraction.
This module sizes a bet from its whole outcome distribution and replaces
the fixed fraction with a stated drawdown limit:

    "at most a ``drawdown_probability`` chance that wealth ever falls
    below ``drawdown_level`` of where it started"

With ``x`` the net return per unit staked and ``b`` the fraction of wealth
staked on each bet, wealth is multiplied by ``1 + b*x`` each time.  The
size returned is the largest growth rate subject to the paper's bound:

    maximise    mean(log(1 + b*x))
    subject to  mean((1 + b*x) ** -lam) <= 1,   0 <= b <= max_fraction
    where       lam = log(drawdown_probability) / log(drawdown_level)

When the bound holds and bets are independent draws from the outcome
distribution, the drawdown limit holds over any number of bets.

What this does not do
---------------------
- It does not find edge.  A bet whose mean outcome is zero or negative
  gets size 0.
- The guarantee is only as good as the outcome sample.  A small sample
  overstates how well the mean is known; ``mean_shrink_z`` sizes against
  a lower confidence bound of the mean instead of the sample mean.
- Outcomes are treated as independent.  Losses that cluster (by regime,
  by week) make real drawdowns worse than the bound.
- It sizes one bet at a time.  The portfolio form in the paper needs a
  convex solver and is not implemented here.
- It does not apply GRID's per-ticket cap.  Callers that write tickets
  pass ``max_fraction=MAX_KELLY_PER_TICKET``.

Pure functions, no database or network access.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from typing import Any

import numpy as np

# Paper's worked example: at most a 10 % chance of ever falling below 70 %.
DEFAULT_DRAWDOWN_LEVEL: float = 0.7
DEFAULT_DRAWDOWN_PROBABILITY: float = 0.1

# Below this many outcomes the distribution is too thin to size from.
DEFAULT_MIN_OBSERVATIONS: int = 30

# Stay this far inside the size at which the worst outcome wipes out wealth.
_RUIN_MARGIN: float = 1e-9
_BISECTION_STEPS: int = 200


@dataclass(frozen=True)
class RiskConstrainedKellyResult:
    """Outcome of one sizing call.

    ``fraction`` is the size to use; ``0.0`` means do not bet, and
    ``reason`` says why.  The Kelly figures are reported for comparison
    and are computed on the same (possibly shrunk) outcomes.
    """

    fraction: float
    kelly_fraction: float
    growth_rate: float
    kelly_growth_rate: float
    drawdown_level: float
    drawdown_probability: float
    risk_exponent: float
    bound_value: float
    drawdown_binding: bool
    max_fraction: float
    mean_shrink_z: float
    mean_shift: float
    n: int
    mean_outcome: float
    worst_outcome: float
    reason: str

    def to_dict(self) -> dict[str, Any]:
        """Plain dict for JSON output."""
        return asdict(self)


def risk_exponent(drawdown_level: float, drawdown_probability: float) -> float:
    """Return ``lam = log(beta) / log(alpha)`` for a drawdown limit.

    Parameters:
        drawdown_level: Wealth floor as a fraction of starting wealth,
            strictly between 0 and 1 (``alpha``).
        drawdown_probability: Largest accepted chance of ever falling
            below that floor, strictly between 0 and 1 (``beta``).

    Raises:
        ValueError: If either argument is outside (0, 1) or not finite.
    """
    for name, value in (
        ("drawdown_level", drawdown_level),
        ("drawdown_probability", drawdown_probability),
    ):
        if not math.isfinite(value) or not 0.0 < value < 1.0:
            raise ValueError(f"{name} must be strictly between 0 and 1, got {value!r}")
    return math.log(drawdown_probability) / math.log(drawdown_level)


def _largest_true(predicate: Callable[[float], bool], hi: float) -> float:
    """Largest ``b`` in ``[0, hi]`` with ``predicate(b)`` true.

    Requires a predicate that is true on ``[0, b*]`` and false above it,
    which holds for both uses below (a concave growth rate's slope and a
    convex bound).
    """
    if predicate(hi):
        return hi
    lo = 0.0
    for _ in range(_BISECTION_STEPS):
        mid = 0.5 * (lo + hi)
        if predicate(mid):
            lo = mid
        else:
            hi = mid
    return lo


def _growth_rate(x: np.ndarray, b: float) -> float:
    return float(np.mean(np.log1p(b * x)))


def _bound_value(x: np.ndarray, b: float, lam: float) -> float:
    with np.errstate(over="ignore", divide="ignore", invalid="ignore"):
        value = float(np.mean(np.power(1.0 + b * x, -lam)))
    return value if not math.isnan(value) else math.inf


def risk_constrained_kelly(
    outcomes: Sequence[float] | np.ndarray,
    drawdown_level: float = DEFAULT_DRAWDOWN_LEVEL,
    drawdown_probability: float = DEFAULT_DRAWDOWN_PROBABILITY,
    max_fraction: float = 1.0,
    mean_shrink_z: float = 0.0,
    min_observations: int = DEFAULT_MIN_OBSERVATIONS,
) -> RiskConstrainedKellyResult:
    """Size one repeated bet under a drawdown limit.

    Parameters:
        outcomes: Net return per unit staked, one entry per past bet.
            ``-1.0`` loses the whole stake, ``0.25`` returns the stake
            plus a quarter.  For a defined-risk option position this is
            P&L divided by the maximum loss.
        drawdown_level: Wealth floor as a fraction of starting wealth.
        drawdown_probability: Largest accepted chance of ever falling
            below ``drawdown_level``.
        max_fraction: Upper limit on the stake as a fraction of wealth.
        mean_shrink_z: Standard errors to subtract from every outcome
            before sizing, so the sizing mean is a lower confidence bound
            of the sample mean (1.645 is a one-sided 95 % bound).  ``0``
            sizes on the sample as given, as the paper does.
        min_observations: Fewer outcomes than this returns size 0.

    Returns:
        RiskConstrainedKellyResult.  ``fraction`` is 0 with a ``reason``
        when the sample is unusable or the bet has no positive mean.

    Raises:
        ValueError: If the drawdown limit, ``max_fraction``,
            ``mean_shrink_z`` or ``min_observations`` is invalid.  Bad outcome data does not
            raise; it returns size 0.
    """
    lam = risk_exponent(drawdown_level, drawdown_probability)
    if not math.isfinite(max_fraction) or max_fraction <= 0.0:
        raise ValueError(f"max_fraction must be positive, got {max_fraction!r}")
    if not math.isfinite(mean_shrink_z) or mean_shrink_z < 0.0:
        raise ValueError(f"mean_shrink_z must be zero or positive, got {mean_shrink_z!r}")
    # A floor that is NaN, zero, negative or fractional would switch the
    # sample check off (``n < nan`` is always False) and let a one-bet
    # sample return a full stake.
    if isinstance(min_observations, bool) or not isinstance(min_observations, (int, np.integer)) \
            or min_observations < 1:
        raise ValueError(f"min_observations must be a whole number of at least 1, got {min_observations!r}")

    x = np.asarray(outcomes, dtype=float).ravel()
    n = int(x.size)

    def _skip(reason: str, mean: float = math.nan, worst: float = math.nan,
              shift: float = 0.0) -> RiskConstrainedKellyResult:
        return RiskConstrainedKellyResult(
            fraction=0.0, kelly_fraction=0.0, growth_rate=0.0, kelly_growth_rate=0.0,
            drawdown_level=drawdown_level, drawdown_probability=drawdown_probability,
            risk_exponent=lam, bound_value=1.0, drawdown_binding=False,
            max_fraction=max_fraction, mean_shrink_z=mean_shrink_z, mean_shift=shift,
            n=n, mean_outcome=mean, worst_outcome=worst, reason=reason,
        )

    if n == 0:
        return _skip("no outcomes")
    if not np.all(np.isfinite(x)):
        return _skip("outcomes contain a missing or infinite value")
    if n < min_observations:
        return _skip(
            f"{n} outcomes, fewer than the {min_observations} needed",
            mean=float(np.mean(x)), worst=float(np.min(x)),
        )

    shift = 0.0
    if mean_shrink_z > 0.0:
        if n < 2:
            return _skip("one outcome cannot give a standard error",
                         mean=float(np.mean(x)), worst=float(np.min(x)))
        shift = mean_shrink_z * float(np.std(x, ddof=1)) / math.sqrt(n)
        x = x - shift

    mean = float(np.mean(x))
    worst = float(np.min(x))
    if mean <= 0.0:
        return _skip("mean outcome is not positive", mean=mean, worst=worst, shift=shift)

    # Largest stake that leaves wealth positive after the worst outcome.
    hi = max_fraction
    if worst < 0.0:
        hi = min(hi, (1.0 - _RUIN_MARGIN) / -worst)

    def _growth_still_rising(b: float) -> bool:
        return float(np.mean(x / (1.0 + b * x))) > 0.0

    def _within_drawdown_bound(b: float) -> bool:
        return _bound_value(x, b, lam) <= 1.0

    kelly = _largest_true(_growth_still_rising, hi)
    limit = _largest_true(_within_drawdown_bound, hi)
    fraction = min(kelly, limit)
    binding = limit < kelly

    if binding:
        reason = "drawdown limit sets the size"
    elif fraction >= max_fraction:
        reason = "max_fraction sets the size"
    else:
        reason = "growth sets the size; the drawdown limit is not reached"

    return RiskConstrainedKellyResult(
        fraction=fraction,
        kelly_fraction=kelly,
        growth_rate=_growth_rate(x, fraction),
        kelly_growth_rate=_growth_rate(x, kelly),
        drawdown_level=drawdown_level,
        drawdown_probability=drawdown_probability,
        risk_exponent=lam,
        bound_value=_bound_value(x, fraction, lam),
        drawdown_binding=binding,
        max_fraction=max_fraction,
        mean_shrink_z=mean_shrink_z,
        mean_shift=shift,
        n=n,
        mean_outcome=mean,
        worst_outcome=worst,
        reason=reason,
    )


def simulate_drawdown_probability(
    outcomes: Sequence[float] | np.ndarray,
    fraction: float,
    drawdown_level: float = DEFAULT_DRAWDOWN_LEVEL,
    horizon: int = 1000,
    n_paths: int = 10_000,
    seed: int = 0,
) -> float:
    """Share of simulated paths whose wealth falls below ``drawdown_level``.

    Each path draws ``horizon`` outcomes independently, with replacement,
    and stakes ``fraction`` of current wealth on every bet.  This checks a
    size against the outcome sample itself; it says nothing about outcomes
    the sample does not contain or about losses that cluster.

    Parameters:
        outcomes: Net return per unit staked, as for
            ``risk_constrained_kelly``.
        fraction: Stake as a fraction of wealth.
        drawdown_level: Wealth floor as a fraction of starting wealth.
        horizon: Bets per path.
        n_paths: Paths to simulate.
        seed: Random seed; the same seed gives the same answer.

    Raises:
        ValueError: If inputs are invalid or the stake can lose all wealth.
    """
    x = np.asarray(outcomes, dtype=float).ravel()
    if x.size == 0 or not np.all(np.isfinite(x)):
        raise ValueError("outcomes must be non-empty and finite")
    if not math.isfinite(fraction) or fraction < 0.0:
        raise ValueError(f"fraction must be zero or positive, got {fraction!r}")
    if not 0.0 < drawdown_level < 1.0:
        raise ValueError(f"drawdown_level must be strictly between 0 and 1, got {drawdown_level!r}")
    if horizon < 1 or n_paths < 1:
        raise ValueError("horizon and n_paths must be at least 1")
    if not np.all(1.0 + fraction * x > 0.0):
        raise ValueError("fraction loses all wealth on the worst outcome")
    steps = np.log1p(fraction * x)

    rng = np.random.default_rng(seed)
    floor = math.log(drawdown_level)
    breached = 0
    chunk = max(1, min(n_paths, 2_000_000 // horizon))
    done = 0
    while done < n_paths:
        size = min(chunk, n_paths - done)
        draws = rng.integers(0, x.size, size=(size, horizon))
        lowest = np.min(np.cumsum(steps[draws], axis=1), axis=1)
        breached += int(np.count_nonzero(lowest < floor))
        done += size
    return breached / n_paths


__all__ = [
    "DEFAULT_DRAWDOWN_LEVEL",
    "DEFAULT_DRAWDOWN_PROBABILITY",
    "DEFAULT_MIN_OBSERVATIONS",
    "RiskConstrainedKellyResult",
    "risk_constrained_kelly",
    "risk_exponent",
    "simulate_drawdown_probability",
]
