"""
GRID Pattern Library — Independent Conviction Layer via Historical Analog Matching.

Encodes the current market state as four numbers (yield curve, VIX, BBB credit
spread, dollar index), finds the K=50 nearest
historical analogs by cosine similarity, returns the empirical distribution of
forward outcomes. The "this setup looks like 47 prior setups, played out
positively 68% of the time" read.

On trial (``TRIAL_ID``): the outcomes after similar days are reported next to
the ticker's ordinary ones, and no call is marked down for them.
``confidence_signal`` stays 0.0. A registered forward test first asks whether
similar days say more than ordinary ones
(``docs/research/past-patterns-forward-1-protocol.md``).

Pipeline:
    load_state_inputs(engine, now): the market inputs GRID held at ``now``
        -> build_state_vector(...) for today
        -> query_historical_states(...) for every session of the last 5 years
        -> find_nearest_analogs(...) on the inputs that have data
        -> read_forward_returns(engine, ticker, dates, as_of_ts=now)
        -> compute_base_rate(returns) for each horizon, over every analog and
           over every past session it was picked from
        -> independent_returns(...) for the call's horizon, non-overlapping
           windows only, which is what held_signal is computed from
        -> PatternMatchReport with analogs + per-horizon base rates
"""

from __future__ import annotations

import ast
import hashlib
import math
from bisect import bisect_left
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
from itertools import accumulate
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from loguru import logger as log
from sqlalchemy.engine import Engine

from store.observations import MixedSourceError, PublicationLag, read_window_known_at


# ── Constants ─────────────────────────────────────────────────────────────

STATE_VECTOR_DIM: int = 4
DEFAULT_K_NEAREST: int = 50
MIN_ANALOGS_FOR_BASE_RATE: int = 20
LOOKBACK_DAYS_DEFAULT: int = 1825  # ~5 years
FORWARD_HORIZONS_DAYS: tuple[int, ...] = (1, 7, 30, 90)

# Win/loss/flat classification threshold (in pct points). A forward return
# whose absolute value is below this threshold is classified as "flat".
DEFAULT_OUTCOME_THRESHOLD_PCT: float = 0.5

# Two-sided 95% normal quantile, for the interval in
# ``confidence_signal_from_base_rates``.
_Z_95: float = 1.959964

# Z-score lookback for normalization (matches cross_reference.py)
ZSCORE_LOOKBACK_DAYS: int = 504
MIN_OBSERVATIONS_FOR_ZSCORE: int = 20

# A market input whose newest value is older than this is missing, not current.
# The slowest one, the Fed's dollar index, is posted a week at a time.
MAX_STATE_AGE_DAYS: int = 14

# Every market input must have data. "Similar" is claimed on all four of them.
MIN_STATE_COVERAGE: float = 1.0

# The forward test the check is on. Any change to this file is another check
# (``rule_sha256``): it ends the running trial, so give it a new id and a new
# registration (``docs/research/past-patterns-forward-1.json``).
TRIAL_ID: str = "past-patterns-forward/1"

# While True no call is marked down for its history: ``confidence_signal`` is
# 0.0 and the estimate is only kept as ``held_signal``. Turning it off takes a
# registered test of ``held_signal`` itself and the owner's word.
ESTIMATE_ON_HOLD: bool = True

# Stated in every report: which version of the market inputs past days are
# compared on.
STATE_HISTORY_BASIS: str = "latest_revision_held_at_decision_from_modeled_publication_day"

# A window ends on the first close at or after its horizon. Past this many days
# there is a hole in the prices and the window is unknown.
FORWARD_GRACE_DAYS: int = 4

_NEW_YORK = ZoneInfo("America/New_York")

# State vector feature specifications. Each spec tells the builder which
# series_id to read and how to normalize. The order is load-bearing — it
# defines the dimensions of every MarketStateVector and historical state.
# Until 2026-12-30 there were eight more, none of which GRID ever stored (the
# owner's choice: drop them). Another input comes in only if it adds
# information, and under a new trial.
STATE_VECTOR_FEATURES: tuple[dict[str, Any], ...] = (
    {
        "name": "yield_curve_slope_pct",
        "series_id": "T10Y2Y",
        "kind": "clamp_div",
        "lo": -2.0,
        "hi": 2.0,
        "scale": 2.0,
    },
    {
        "name": "vix_level_z",
        "series_id": "VIXCLS",
        "kind": "zscore",
        "clamp": 3.0,
    },
    {
        "name": "credit_spread_bbb_z",
        "series_id": "BAMLC0A4CBBB",
        "kind": "zscore",
        "clamp": 3.0,
    },
    {
        "name": "dxy_z",
        "series_id": "DTWEXBGS",
        "kind": "zscore",
        "clamp": 3.0,
    },
)

assert len(STATE_VECTOR_FEATURES) == STATE_VECTOR_DIM, (
    "STATE_VECTOR_FEATURES length must equal STATE_VECTOR_DIM"
)

# When a value that GRID backfilled later was public. Same lags as
# ``analysis.research_real_panel.PUBLICATIONS`` (reviewer-verified). A series
# not listed counts only from the day GRID pulled it.
_NEXT_BUSINESS_DAY = PublicationLag(1, "business", "posted to FRED the next business day")
STATE_PUBLICATION_LAGS: dict[str, PublicationLag] = {
    "T10Y2Y": _NEXT_BUSINESS_DAY,
    "VIXCLS": _NEXT_BUSINESS_DAY,
    "BAMLC0A4CBBB": _NEXT_BUSINESS_DAY,
    "DTWEXBGS": PublicationLag(8, "calendar", "H.10: a week of daily rates, posted the next Monday"),
}


# ── Data Classes ──────────────────────────────────────────────────────────

@dataclass(frozen=True)
class MarketStateVector:
    """Snapshot of market state encoded as a fixed-length normalized vector."""

    as_of: date
    vector: tuple[float | None, ...]  # None: no data for that input
    feature_names: tuple[str, ...]
    coverage: float  # fraction of features that have data

    def to_dict(self) -> dict[str, Any]:
        return {
            "as_of": self.as_of.isoformat(),
            "vector": list(self.vector),
            "feature_names": list(self.feature_names),
            "coverage": self.coverage,
        }


@dataclass(frozen=True)
class HistoricalAnalog:
    """A single past date that resembles the current state."""

    date: date
    similarity: float  # cosine similarity, in [-1, 1]
    forward_returns: dict[int, float]  # horizon_days -> forward return (pct)
    # horizon_days -> 'win' / 'loss' / 'flat', or 'unknown' when the window has
    # no price or had not closed by the query date
    forward_outcomes: dict[int, str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "date": self.date.isoformat(),
            "similarity": self.similarity,
            "forward_returns": {str(k): v for k, v in self.forward_returns.items()},
            "forward_outcomes": {str(k): v for k, v in self.forward_outcomes.items()},
        }


@dataclass(frozen=True)
class BaseRateDistribution:
    """Empirical distribution of forward outcomes among matched analogs."""

    horizon_days: int
    n_analogs: int
    win_pct: float
    loss_pct: float
    flat_pct: float
    median_return_pct: float
    p05_return_pct: float
    p95_return_pct: float
    mean_return_pct: float
    std_return_pct: float
    sufficient_sample: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class PatternMatchReport:
    """Full analog-matching report for a query state."""

    ticker: str | None
    query_date: date
    query_state: MarketStateVector
    analog_count: int
    top_k_analogs: tuple[HistoricalAnalog, ...]
    base_rates: dict[int, BaseRateDistribution]
    # What the gateway reads. 0.0 is "no estimate", always so while
    # ``ESTIMATE_ON_HOLD``.
    confidence_signal: float
    generated_at: str
    # What ``held_signal`` is about.
    direction: str | None = None
    horizon_days: int = 7
    # Non-overlapping windows ``held_signal`` was computed from.
    independent_windows: int = 0
    # Market inputs without data, each with why, and the reason there is no
    # estimate. Not a stage error: the gateway turns those into ``no_trade``,
    # and this check is optional.
    missing_inputs: tuple[str, ...] = ()
    no_estimate_reason: str | None = None
    # Past days are not on the values first published then.
    state_history_basis: str = STATE_HISTORY_BASIS
    # The same rates over every past session the analogs were picked from: what
    # this ticker ordinarily does. The forward test compares the two.
    ordinary_rates: dict[int, BaseRateDistribution] = field(default_factory=dict)
    # The estimate the check would have given: upper 95% bound of how often
    # analogs that moved went the call's way, over windows that don't overlap
    # (``confidence_signal_from_base_rates``). No verdict reads it.
    held_signal: float = 0.0
    trial: str = TRIAL_ID
    rule_sha256: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticker": self.ticker,
            "query_date": self.query_date.isoformat(),
            "query_state": self.query_state.to_dict(),
            "analog_count": self.analog_count,
            "top_k_analogs": [a.to_dict() for a in self.top_k_analogs],
            "base_rates": {str(k): v.to_dict() for k, v in self.base_rates.items()},
            "confidence_signal": self.confidence_signal,
            "generated_at": self.generated_at,
            "direction": self.direction,
            "horizon_days": self.horizon_days,
            "independent_windows": self.independent_windows,
            "missing_inputs": list(self.missing_inputs),
            "no_estimate_reason": self.no_estimate_reason,
            "state_history_basis": self.state_history_basis,
            "ordinary_rates": {str(k): v.to_dict() for k, v in self.ordinary_rates.items()},
            "held_signal": self.held_signal,
            "trial": self.trial,
            "rule_sha256": self.rule_sha256,
        }


@dataclass(frozen=True)
class ForwardWindow:
    """One forward return and the session its later price is from."""

    return_pct: float
    end_date: date


# ── Pure helpers (math + normalization) ───────────────────────────────────

def cosine_similarity(a: tuple[float, ...], b: tuple[float, ...]) -> float:
    """Cosine similarity between two equal-length vectors.

    Formula: dot(a, b) / (||a|| * ||b||).
    Returns 0.0 when either vector has zero norm or the vectors differ in
    length. Result is in [-1.0, 1.0] for non-degenerate inputs.
    """
    if len(a) != len(b) or not a:
        return 0.0
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for x, y in zip(a, b):
        dot += x * y
        norm_a += x * x
        norm_b += y * y
    if norm_a <= 0.0 or norm_b <= 0.0:
        return 0.0
    denom = math.sqrt(norm_a) * math.sqrt(norm_b)
    if denom <= 0.0:
        return 0.0
    return dot / denom


def normalize_zscore(
    value: float | None,
    mean: float,
    std: float,
    clamp: float = 3.0,
) -> float:
    """Convert a raw value to a clamped z-score, divided by clamp.

    Returns 0.0 if value is None or std is non-positive.
    Output is in [-1.0, 1.0].
    """
    if value is None or std is None or std <= 0.0:
        return 0.0
    z = (value - mean) / std
    if z > clamp:
        z = clamp
    elif z < -clamp:
        z = -clamp
    return z / clamp if clamp > 0 else 0.0


def normalize_clamp_div(
    value: float | None,
    lo: float,
    hi: float,
    scale: float,
) -> float:
    """Clamp a value into [lo, hi] then divide by scale.

    Returns 0.0 if value is None or scale is zero.
    """
    if value is None or scale == 0.0:
        return 0.0
    if value > hi:
        value = hi
    elif value < lo:
        value = lo
    return value / scale


def _percentile(sorted_values: list[float], pct: float) -> float:
    """Linear-interpolation percentile of a pre-sorted list."""
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    if pct <= 0.0:
        return sorted_values[0]
    if pct >= 1.0:
        return sorted_values[-1]
    rank = pct * (len(sorted_values) - 1)
    lo_idx = int(math.floor(rank))
    hi_idx = int(math.ceil(rank))
    if lo_idx == hi_idx:
        return sorted_values[lo_idx]
    frac = rank - lo_idx
    return sorted_values[lo_idx] * (1.0 - frac) + sorted_values[hi_idx] * frac


def compute_base_rate(
    returns: list[float],
    threshold_pct: float = DEFAULT_OUTCOME_THRESHOLD_PCT,
    horizon_days: int = 0,
) -> BaseRateDistribution:
    """Compute win/loss/flat distribution and percentile stats.

    A return r is classified as:
        win   if r >  +threshold_pct
        loss  if r <  -threshold_pct
        flat  otherwise (|r| <= threshold_pct, or NaN)

    NaN returns are excluded from percentile/mean/std stats but counted as
    flat for the win/loss/flat tally to avoid dropping data silently.
    """
    if not returns:
        return BaseRateDistribution(
            horizon_days=horizon_days,
            n_analogs=0,
            win_pct=0.0,
            loss_pct=0.0,
            flat_pct=0.0,
            median_return_pct=0.0,
            p05_return_pct=0.0,
            p95_return_pct=0.0,
            mean_return_pct=0.0,
            std_return_pct=0.0,
            sufficient_sample=False,
        )

    valid = [r for r in returns if r is not None and not math.isnan(r)]
    n_total = len(returns)

    wins = sum(1 for r in valid if r > threshold_pct)
    losses = sum(1 for r in valid if r < -threshold_pct)
    flats = n_total - wins - losses

    if valid:
        sorted_vals = sorted(valid)
        median = _percentile(sorted_vals, 0.5)
        p05 = _percentile(sorted_vals, 0.05)
        p95 = _percentile(sorted_vals, 0.95)
        mean = sum(valid) / len(valid)
        if len(valid) > 1:
            var = sum((x - mean) ** 2 for x in valid) / (len(valid) - 1)
            std = math.sqrt(var)
        else:
            std = 0.0
    else:
        median = p05 = p95 = mean = std = 0.0

    return BaseRateDistribution(
        horizon_days=horizon_days,
        n_analogs=n_total,
        win_pct=wins / n_total if n_total > 0 else 0.0,
        loss_pct=losses / n_total if n_total > 0 else 0.0,
        flat_pct=flats / n_total if n_total > 0 else 0.0,
        median_return_pct=median,
        p05_return_pct=p05,
        p95_return_pct=p95,
        mean_return_pct=mean,
        std_return_pct=std,
        sufficient_sample=n_total >= MIN_ANALOGS_FOR_BASE_RATE,
    )


def find_nearest_analogs(
    query_vector: tuple[float, ...],
    historical_states: list[tuple[date, tuple[float, ...]]],
    k: int = DEFAULT_K_NEAREST,
) -> list[tuple[date, float]]:
    """Pure: return top-k (date, similarity) pairs sorted by similarity desc."""
    if not historical_states or k <= 0:
        return []
    scored = [
        (d, cosine_similarity(query_vector, vec))
        for d, vec in historical_states
        if len(vec) == len(query_vector)
    ]
    scored.sort(key=lambda x: x[1], reverse=True)
    return scored[:k]


def confidence_signal_from_base_rates(
    base_rates: dict[int, BaseRateDistribution],
    horizon: int = 7,
    *,
    direction: str | None,
) -> float:
    """The best case the analogs leave for a call in ``direction``, in [0, 1].

    Among the analogs that moved past the win/loss threshold at ``horizon``,
    take the share that moved the call's way, and return the upper end of its
    95% Wilson interval. A low number therefore means the history is against
    the call by more than chance; a small sample gives a high one, because it
    can't say much either way.

    Returns 0.0, which readers treat as "no estimate", for a call that is not
    bullish or bearish, a horizon that was not read, or fewer than
    ``MIN_ANALOGS_FOR_BASE_RATE`` analogs that moved. Flat and unreadable
    analogs are evidence for neither side and are not counted.

    Until 2026-12-28 this was the share of rises times a sample-size ramp, for
    every call. 70% rises over 50 analogs came out as 0.26, which the gateway
    reads as disagreement below 0.3, and a bearish call was marked down for a
    history of falls.

    The interval treats the analogs as independent, so ``base_rates`` has to
    come from windows that don't overlap (``independent_returns``). Twenty
    neighbouring days share one move and would read as twenty.
    """
    from oracle.uncertainty import _wilson_interval

    dist = base_rates.get(horizon)
    side = str(direction or "").strip().lower()
    if dist is None or side not in ("bullish", "bearish"):
        return 0.0
    rises = round(dist.win_pct * dist.n_analogs)
    falls = round(dist.loss_pct * dist.n_analogs)
    moved = rises + falls
    if moved < MIN_ANALOGS_FOR_BASE_RATE:
        return 0.0
    _, upper, _ = _wilson_interval(
        (rises if side == "bullish" else falls) / moved, moved, _Z_95
    )
    return upper


def independent_returns(
    nearest: list[tuple[date, float]],
    windows: dict[date, dict[int, ForwardWindow]],
    horizon: int,
) -> list[float]:
    """Returns over ``horizon`` from analogs whose windows share no day.

    Most similar analog first, earlier date on a tie, and a window is kept
    only if it meets none already kept. A window runs from the analog's date
    to the session its later price is from, not to the date asked for. What
    the return was plays no part in the choice.
    """
    kept: list[tuple[date, date]] = []
    returns: list[float] = []
    for start, _ in sorted(nearest, key=lambda a: (-a[1], a[0])):
        window = windows.get(start, {}).get(horizon)
        if window is None:
            continue
        if any(start <= end and window.end_date >= begin for begin, end in kept):
            continue
        kept.append((start, window.end_date))
        returns.append(window.return_pct)
    return returns


# ── Market inputs ─────────────────────────────────────────────────────────

@dataclass(frozen=True)
class StateInput:
    """One market input as GRID held it at the decision instant, oldest first.

    ``known`` is the day each value was public, never earlier than for the
    value before it, so a prefix of the lists is what a past day could see.
    ``missing`` says why there is no data.
    """

    dates: tuple[date, ...] = ()
    known: tuple[date, ...] = ()
    values: tuple[float, ...] = ()
    missing: str | None = None
    # Running sums of the values and of their squares, for the z-scores.
    _sums: tuple[tuple[float, ...], tuple[float, ...]] = ((0.0,), (0.0,))

    @classmethod
    def of(cls, rows: list[tuple[date, date, float]]) -> StateInput:
        """From ``(observation date, day it was public, value)`` rows."""
        rows = sorted(r for r in rows if math.isfinite(r[2]))
        if not rows:
            return cls(missing="no data")
        dates, known, values = zip(*rows)
        # Sums are taken around the first value to keep the variance exact.
        shifted = [v - values[0] for v in values]
        return cls(
            dates, tuple(accumulate(known, max)), values, None,
            (tuple(accumulate(shifted, initial=0.0)),
             tuple(accumulate((v * v for v in shifted), initial=0.0))),
        )

    def window_stats(self, lo: int, hi: int) -> tuple[float, float]:
        """Mean and population standard deviation of ``values[lo:hi]``."""
        n = hi - lo
        first, second = self._sums
        mean = (first[hi] - first[lo]) / n
        variance = (second[hi] - second[lo]) / n - mean * mean
        return mean + self.values[0], math.sqrt(max(0.0, variance))


def _input_value(spec: dict[str, Any], series: StateInput, day: date, seen: int) -> float | None:
    """The normalized input on ``day`` from its first ``seen`` values.

    None when there is nothing to normalize: no value, only a stale one, or too
    short or flat a history for a z-score. It is never a neutral number.
    """
    if seen == 0 or (day - series.dates[seen - 1]).days > MAX_STATE_AGE_DAYS:
        return None
    latest = series.values[seen - 1]
    kind = spec.get("kind")
    if kind == "zscore":
        lo = bisect_left(series.dates, day - timedelta(days=ZSCORE_LOOKBACK_DAYS), 0, seen)
        if seen - lo < MIN_OBSERVATIONS_FOR_ZSCORE:
            return None
        mean, std = series.window_stats(lo, seen)
        if std < 1e-9:
            return None
        return normalize_zscore(latest, mean, std, clamp=spec.get("clamp", 3.0))
    if kind == "clamp_div":
        return normalize_clamp_div(latest, spec["lo"], spec["hi"], spec["scale"])
    raise ValueError(f"unknown input kind: {kind!r}")


def load_state_inputs(
    engine: Engine | None, as_of_ts: datetime, lookback_days: int = LOOKBACK_DAYS_DEFAULT,
) -> tuple[StateInput, ...]:
    """Every market input as GRID held it at ``as_of_ts``, one per feature.

    Only values pulled by then count, the newest pull of each date, and only
    for dates that had begun in New York: the UTC day is ahead in the evening.
    Never raises: an input that can't be read says why in ``missing``.
    """
    cutoff = as_of_ts.astimezone(timezone.utc)
    today = as_of_ts.astimezone(_NEW_YORK).date()
    start = cutoff.date() - timedelta(days=lookback_days + ZSCORE_LOOKBACK_DAYS)
    out: list[StateInput] = []
    for spec in STATE_VECTOR_FEATURES:
        sid = spec["series_id"]
        if engine is None:
            out.append(StateInput(missing="no database"))
            continue
        try:
            with engine.connect() as conn:
                rows = read_window_known_at(
                    conn, sid, as_of=cutoff.date(), lag=STATE_PUBLICATION_LAGS.get(sid),
                    start=start, as_of_ts=cutoff, id_tiebreak=True,
                )
            out.append(StateInput.of(
                [(o.obs_date, o.known_at, o.value) for o in rows if o.obs_date <= today]))
        except MixedSourceError:
            out.append(StateInput(missing="stored by more than one source"))
        except Exception as exc:  # noqa: BLE001
            log.warning("pattern_library: {s} could not be read: {e}", s=sid, e=str(exc)[:200])
            out.append(StateInput(missing=f"read failed ({type(exc).__name__})"))
    return tuple(out)


def build_state_vector(inputs: tuple[StateInput, ...], as_of: date) -> MarketStateVector:
    """Today's market state from everything in ``inputs``. Missing is None."""
    vector = tuple(
        _input_value(spec, series, as_of, len(series.dates))
        for spec, series in zip(STATE_VECTOR_FEATURES, inputs)
    )
    return MarketStateVector(
        as_of=as_of,
        vector=vector,
        feature_names=tuple(s["name"] for s in STATE_VECTOR_FEATURES),
        coverage=sum(v is not None for v in vector) / STATE_VECTOR_DIM,
    )


def query_historical_states(
    inputs: tuple[StateInput, ...],
    as_of: date,
    lookback_days: int = LOOKBACK_DAYS_DEFAULT,
) -> list[tuple[date, tuple[float | None, ...]]]:
    """The market state on each past trading session, from what was public then.

    A session sees only values public before it, and its z-scores use the same
    trailing window as today's. Values revised since then are the revised ones.
    """
    from ingestion.market_calendar import trading_days_between

    sessions = trading_days_between(as_of - timedelta(days=lookback_days), as_of - timedelta(days=1))
    return [
        (day, tuple(
            _input_value(spec, series, day, bisect_left(series.known, day))
            for spec, series in zip(STATE_VECTOR_FEATURES, inputs)
        ))
        for day in sessions
    ]


def comparable_states(
    query: tuple[float | None, ...],
    history: list[tuple[date, tuple[float | None, ...]]],
) -> tuple[tuple[float, ...], list[tuple[date, tuple[float, ...]]]]:
    """``query`` and ``history`` on the inputs today has data for.

    A past day without one of them is left out: it can't be compared.
    """
    dims = [i for i, v in enumerate(query) if v is not None]
    if not dims:
        return (), []
    return tuple(query[i] for i in dims), [
        (day, tuple(vector[i] for i in dims))
        for day, vector in history
        if all(vector[i] is not None for i in dims)
    ]


# ── Past prices ───────────────────────────────────────────────────────────

class PriceHistoryUnavailable(Exception):
    """There are no stored closes to measure past outcomes with."""


def read_forward_returns(
    engine: Engine | None,
    ticker: str | None,
    dates: list[date],
    horizons: tuple[int, ...] = FORWARD_HORIZONS_DAYS,
    *,
    as_of_ts: datetime,
) -> dict[date, dict[int, ForwardWindow]]:
    """Forward returns at each horizon for a list of base dates, as known at
    ``as_of_ts``.

    Prices are GRID's stored completed closes, through the reader that grades
    hypotheses (``intelligence.hypothesis_trials.load_completed_closes``): only
    closes captured after their session ended and by ``as_of_ts``, all on one
    share basis, so a split is not a price move. Dividends are not added.
    Labels the sources disagree on are left out.

    Only sessions before ``as_of_ts``'s New York date are read. A window with
    no price, or one that had not closed by then, is absent: it is neither a
    flat nor a miss.

    ticker=None falls back to SPY. Raises :class:`PriceHistoryUnavailable` when
    the prices can't be read or there are none.

    Until 2026-12-29 this read a table named ``ohlcv``, which nothing in GRID
    creates, and swallowed the error, so every window came back empty.
    """
    if not dates:
        return {}
    if engine is None:
        raise PriceHistoryUnavailable("no database")
    symbol = (ticker or "SPY").upper()
    last = as_of_ts.astimezone(_NEW_YORK).date() - timedelta(days=1)
    try:
        from intelligence.hypothesis_trials import load_completed_closes

        with engine.connect() as conn:
            closes = load_completed_closes(conn, symbol, min(dates), last, as_of_ts)
    except Exception as exc:  # noqa: BLE001
        log.warning("pattern_library: {t} closes could not be read: {e}", t=symbol, e=str(exc)[:200])
        raise PriceHistoryUnavailable(
            f"{symbol} closes could not be read ({type(exc).__name__})") from exc
    if not closes:
        raise PriceHistoryUnavailable(f"no usable {symbol} close since {min(dates)}")

    sessions = sorted(closes)
    out: dict[date, dict[int, ForwardWindow]] = {}
    for base in dates:
        row: dict[int, ForwardWindow] = {}
        if base in closes:
            for h in horizons:
                target = base + timedelta(days=h)
                i = bisect_left(sessions, target)
                if i == len(sessions) or (sessions[i] - target).days > FORWARD_GRACE_DAYS:
                    continue
                move = closes[sessions[i]] / closes[base] - 1.0
                row[h] = ForwardWindow(move * 100.0, sessions[i])
        out[base] = row
    return out


def _classify_outcome(ret_pct: float | None, threshold_pct: float) -> str:
    """Classify a single return as win/loss/flat; no return is 'unknown'."""
    if ret_pct is None or math.isnan(ret_pct):
        return "unknown"
    if ret_pct > threshold_pct:
        return "win"
    if ret_pct < -threshold_pct:
        return "loss"
    return "flat"


def _decision_instant(as_of: date | None, as_of_ts: datetime | None) -> tuple[date, datetime]:
    """The query's New York date and the instant GRID's knowledge is cut at.

    ``as_of`` alone means before that New York day began.
    """
    if as_of_ts is not None:
        if as_of is not None:
            raise ValueError("pass as_of or as_of_ts, not both")
        if as_of_ts.utcoffset() is None:
            raise ValueError("as_of_ts must be timezone-aware")
    elif as_of is not None:
        return as_of, datetime.combine(as_of, time.min, _NEW_YORK).astimezone(timezone.utc)
    else:
        as_of_ts = datetime.now(timezone.utc)
    return as_of_ts.astimezone(_NEW_YORK).date(), as_of_ts.astimezone(timezone.utc)


_REPO = Path(__file__).resolve().parents[1]

# Left out of the hash: a list of facts, not a rule. The exchange can close on
# a day nobody planned, and that day must not end the trial.
_FACTS_NOT_RULES: frozenset[str] = frozenset({"ingestion.market_calendar.SPECIAL_CLOSURES"})


@lru_cache(maxsize=None)
def _module_names(module: str) -> dict[str, list[tuple[str, ast.AST]]] | None:
    """Each top-level name of a GRID module with the source that defines it; None outside GRID."""
    base = _REPO.joinpath(*module.split("."))
    path = next((p for p in (base.with_suffix(".py"), base / "__init__.py") if p.is_file()), None)
    if path is None:
        return None
    source = path.read_text(encoding="utf-8")
    lines, names = source.splitlines(), {}
    todo: list[ast.stmt] = list(ast.parse(source).body)
    while todo:
        node = todo.pop(0)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            found = [node.name]
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:      # each name alone: another name on the line is no change
                one = (ast.ImportFrom(node.module, [alias], node.level) if isinstance(node, ast.ImportFrom)
                       else ast.Import([alias]))
                names.setdefault(alias.asname or alias.name.split(".")[0], []).append((ast.unparse(one), one))
            continue
        elif isinstance(node, (ast.If, ast.Try, ast.With)):
            todo += [n for n in ast.walk(node) if isinstance(n, ast.stmt) and n is not node]
            continue
        else:
            found = [n.id for n in ast.walk(node) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)]
        first = min([node.lineno, *(d.lineno for d in getattr(node, "decorator_list", []))])
        for name in found:
            names.setdefault(name, []).append(("\n".join(lines[first - 1:node.end_lineno]), node))
    return names


def rule_sources() -> dict[str, str]:
    """The source of everything in GRID this check runs on, by ``module.name``.

    This file, and from each name it imports every function, class and constant
    that one refers to in turn: the readers, their SQL, the splits rule and the
    market calendar. Outcomes are read through the same functions.
    """
    out: dict[str, str] = {}

    def follow_import(node: ast.AST) -> None:
        if isinstance(node, ast.ImportFrom):
            if node.level:
                raise ValueError(f"relative import not followed: {ast.unparse(node)}")
            for alias in node.names:
                follow(node.module, alias.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                whole_file(alias.name)

    def whole_file(module: str) -> None:
        for name in _module_names(module) or {}:
            follow(module, name)

    def follow(module: str, name: str) -> None:
        key, names = f"{module}.{name}", _module_names(module)
        if key in out or key in _FACTS_NOT_RULES or names is None:
            return
        if name not in names:
            whole_file(key)      # ``from package import module``
            return
        out[key] = "\n".join(source for source, _ in names[name])
        for _, defined in names[name]:
            for node in ast.walk(defined):
                if isinstance(node, (ast.Import, ast.ImportFrom)):
                    follow_import(node)
                elif isinstance(node, ast.Name) and node.id in names:
                    follow(module, node.id)

    whole_file("intelligence.pattern_library")
    out["intelligence.pattern_library"] = "\n".join(Path(__file__).read_text(encoding="utf-8").splitlines())
    return out


@lru_cache(maxsize=1)
def rule_sha256() -> str:
    """Hash of the code that decides what the check forecasts and how it is scored.

    A change to any of :func:`rule_sources` is another check: its reports carry
    another hash and don't count in the running trial.
    """
    return hashlib.sha256("\0".join(
        f"{name}\0{source}" for name, source in sorted(rule_sources().items())).encode()).hexdigest()


def build_pattern_match_report(
    engine: Engine | None,
    ticker: str | None = None,
    as_of: date | None = None,
    k: int = DEFAULT_K_NEAREST,
    threshold_pct: float = DEFAULT_OUTCOME_THRESHOLD_PCT,
    *,
    direction: str | None = None,
    horizon_days: int = 7,
    as_of_ts: datetime | None = None,
) -> PatternMatchReport:
    """End-to-end: state vector -> nearest analogs -> base rates -> report.

    ``direction`` and ``horizon_days`` are the call being checked. The horizon
    is read in addition to ``FORWARD_HORIZONS_DAYS`` when it is not one of
    them. Without a direction the report has base rates but no
    ``held_signal``. ``confidence_signal`` is 0.0 while the check is on trial.

    ``as_of_ts`` replays the check as GRID could have run it at that instant;
    ``as_of`` does so for the start of a day. The default is now.

    Data that can't be read never raises. The report then has no estimate
    (``confidence_signal`` 0.0, which leaves a call alone), and
    ``no_estimate_reason`` and ``missing_inputs`` say what was missing.
    """
    query_date, cutoff = _decision_instant(as_of, as_of_ts)

    # 1. The market now and on every past session, from one read of the inputs
    inputs = load_state_inputs(engine, cutoff)
    query_state = build_state_vector(inputs, query_date)
    history = query_historical_states(inputs, query_date)
    missing = tuple(
        f"{spec['name']}: {series.missing or 'too old, too short or flat'}"
        for spec, series, value in zip(STATE_VECTOR_FEATURES, inputs, query_state.vector)
        if value is None
    )

    # 2. Nearest past days, on the inputs that have data today
    vector, comparable = comparable_states(query_state.vector, history)
    nearest = find_nearest_analogs(vector, comparable, k=k)

    # 3. What this ticker did after every past day, where the window had closed
    own_horizon = int(horizon_days)
    horizons = tuple(sorted({*FORWARD_HORIZONS_DAYS, own_horizon}))
    price_problem: str | None = None
    windows: dict[date, dict[int, ForwardWindow]] = {}
    try:
        windows = read_forward_returns(
            engine, ticker, [d for d, _ in comparable], horizons, as_of_ts=cutoff)
    except PriceHistoryUnavailable as exc:
        price_problem = str(exc)

    # 4. Base rates over every analog whose outcome is known. One that is
    #    unread or unfinished is left out, not counted as flat.
    horizon_returns: dict[int, list[float]] = {h: [] for h in horizons}
    analog_records: list[HistoricalAnalog] = []
    for d, sim in nearest:
        returns = {h: w.return_pct for h, w in windows.get(d, {}).items() if h in horizons}
        for h, r in returns.items():
            horizon_returns[h].append(r)
        analog_records.append(
            HistoricalAnalog(
                date=d,
                similarity=sim,
                forward_returns=returns,
                forward_outcomes={
                    h: _classify_outcome(returns.get(h), threshold_pct) for h in horizons},
            )
        )
    base_rates = {
        h: compute_base_rate(horizon_returns[h], threshold_pct=threshold_pct, horizon_days=h)
        for h in horizons
    }
    ordinary_rates = {
        h: compute_base_rate(
            [row[h].return_pct for row in windows.values() if h in row],
            threshold_pct=threshold_pct, horizon_days=h)
        for h in horizons
    }

    # 5. What the analogs leave for this call, at its own horizon, counting
    #    only windows that don't overlap
    independent = independent_returns(nearest, windows, own_horizon)
    reason: str | None = None
    if query_state.coverage < MIN_STATE_COVERAGE:
        have = STATE_VECTOR_DIM - len(missing)
        reason = f"only {have} of {STATE_VECTOR_DIM} market inputs have data"
    elif price_problem is not None:
        reason = price_problem
    usable = (
        {own_horizon: compute_base_rate(independent, threshold_pct, own_horizon)}
        if reason is None
        else {}
    )
    held = confidence_signal_from_base_rates(
        usable, horizon=own_horizon, direction=direction)
    if reason is None and held == 0.0:
        reason = (
            f"{len(independent)} separate past windows, and at least "
            f"{MIN_ANALOGS_FOR_BASE_RATE} must have moved"
            if str(direction or "").strip().lower() in ("bullish", "bearish")
            else "the call has no direction"
        )
    if reason is None and ESTIMATE_ON_HOLD:
        reason = f"on trial ({TRIAL_ID}): kept as held_signal, no verdict uses it"

    return PatternMatchReport(
        ticker=ticker,
        query_date=query_date,
        query_state=query_state,
        analog_count=len(analog_records),
        top_k_analogs=tuple(analog_records),
        base_rates=base_rates,
        confidence_signal=0.0 if ESTIMATE_ON_HOLD else held,
        generated_at=datetime.now(timezone.utc).isoformat(),
        direction=direction,
        horizon_days=own_horizon,
        independent_windows=len(independent),
        missing_inputs=missing,
        no_estimate_reason=reason,
        ordinary_rates=ordinary_rates,
        held_signal=held,
        rule_sha256=(
            rule_sha256() if (k, threshold_pct) == (DEFAULT_K_NEAREST, DEFAULT_OUTCOME_THRESHOLD_PCT) else ""
        ),
    )


__all__ = [
    "STATE_VECTOR_DIM",
    "DEFAULT_K_NEAREST",
    "MIN_ANALOGS_FOR_BASE_RATE",
    "LOOKBACK_DAYS_DEFAULT",
    "FORWARD_HORIZONS_DAYS",
    "MIN_STATE_COVERAGE",
    "DEFAULT_OUTCOME_THRESHOLD_PCT",
    "TRIAL_ID",
    "ESTIMATE_ON_HOLD",
    "STATE_VECTOR_FEATURES",
    "MarketStateVector",
    "HistoricalAnalog",
    "BaseRateDistribution",
    "ForwardWindow",
    "PatternMatchReport",
    "PriceHistoryUnavailable",
    "StateInput",
    "cosine_similarity",
    "normalize_zscore",
    "normalize_clamp_div",
    "compute_base_rate",
    "find_nearest_analogs",
    "confidence_signal_from_base_rates",
    "independent_returns",
    "comparable_states",
    "load_state_inputs",
    "build_state_vector",
    "query_historical_states",
    "read_forward_returns",
    "rule_sha256",
    "build_pattern_match_report",
]
