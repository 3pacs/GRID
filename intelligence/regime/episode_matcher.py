"""
Episode matching engine for the regime analog system.

Finds historically analogous macro environments using weighted cosine
similarity with quality adjustments — completeness penalties, staleness
penalties, temporal diversity bonuses, and exclusion windows to prevent
clustered matches.

Like units (#1304). The stored vector mixes scales: z-scores, a 0-1
percentile, a moving-average ratio near 1.0, raw percentage points and
fractions. Cosine similarity on those values gives every vector a shared
constant direction, which pushes all pairs toward "similar". So before the
similarity every dimension is centered and scaled against the vector
library itself (:func:`library_scale`): the mean and standard deviation of
that dimension over the cached vectors dated on or before the query date.
A dimension the library cannot scale does not enter the similarity. The
scaling lives here, not in the stored vector, because the classifier reads
several dimensions in their stored units.

A dimension whose unit changed between vector versions
(``DIM_UNIT_CHANGED_AT``) is compared only between vectors on the same side
of the change; on the other side it is treated as missing.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import numpy as np
import pandas as pd
from loguru import logger as log
from sqlalchemy.engine import Engine

from intelligence.regime.state_vector import (
    StateVector,
    DIM_NAMES,
    DIM_UNIT_CHANGED_AT,
    DIM_WEIGHTS,
    load_cached_vectors,
)

SCALING_METHOD = "library_zscore/1"
# Fewest library values a dimension needs before its mean and standard
# deviation are used. Below this the dimension is left out of the similarity.
MIN_SCALE_OBS = 30
_MIN_SCALE_STD = 1e-9


@dataclass(frozen=True)
class MatchedEpisode:
    """A single historical episode matched to the query state."""
    as_of_date: date
    similarity_score: float         # raw cosine similarity (0-1)
    match_quality: float            # adjusted score after penalties/bonuses
    dimension_contributions: dict[str, float]  # which dims drove this match
    forward_returns: dict[str, dict[int, float]]  # ticker -> {horizon_days: return}
    vector_version: int | None = None  # unit version of the matched stored vector

    def to_dict(self) -> dict[str, Any]:
        return {
            'as_of_date': self.as_of_date.isoformat(),
            'vector_version': self.vector_version,
            'similarity_score': round(self.similarity_score, 4),
            'match_quality': round(self.match_quality, 4),
            'top_drivers': dict(sorted(
                self.dimension_contributions.items(),
                key=lambda x: x[1], reverse=True,
            )[:8]),
            'forward_returns': {
                t: {str(h): round(r, 4) for h, r in hrs.items()}
                for t, hrs in self.forward_returns.items()
            },
        }


@dataclass(frozen=True)
class MatchResult:
    """Complete result of an episode matching query."""
    query_date: date
    query_vector: StateVector
    episodes: list[MatchedEpisode]
    mean_quality: float
    effective_sample_size: float     # penalized N when one period dominates
    dimension_importance: dict[str, float]  # aggregate dim importance across matches
    # How the dimensions were put on one scale for this query: method, the
    # library size, and which dimensions were left out and why.
    scaling: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            'query_date': self.query_date.isoformat(),
            'vector_version': self.query_vector.vector_version,
            'scaling': self.scaling,
            'n_matches': len(self.episodes),
            'mean_quality': round(self.mean_quality, 4),
            'effective_sample_size': round(self.effective_sample_size, 1),
            'top_dimensions': dict(sorted(
                self.dimension_importance.items(),
                key=lambda x: x[1], reverse=True,
            )[:10]),
            'episodes': [e.to_dict() for e in self.episodes],
        }


# ── Like units ───────────────────────────────────────────────────────────

@dataclass(frozen=True)
class LibraryScale:
    """Per-dimension center and scale taken from the vector library.

    ``center`` and ``scale`` are NaN for a dimension that cannot be scaled;
    :meth:`apply` then returns NaN for it, so it does not enter the
    similarity.
    """
    center: np.ndarray
    scale: np.ndarray
    counts: tuple[int, ...]
    n_library: int
    query_version: int

    def apply(self, sv: StateVector) -> np.ndarray:
        """``sv`` on the library's scale: (value - center) / scale, NaN where not comparable."""
        return (_like_unit_array(sv, self.query_version) - self.center) / self.scale

    @property
    def unscaled_dimensions(self) -> list[str]:
        return [DIM_NAMES[i] for i in range(len(DIM_NAMES)) if not np.isfinite(self.scale[i])]

    def to_dict(self, uncompared_dimensions: list[str] | None = None) -> dict[str, Any]:
        """``uncompared_dimensions``: the dimensions no evaluated candidate shared with the query.

        A dimension can have a scale and still be compared with nothing: the
        scale comes from the whole library, while candidates are at least 128
        days older than the query. With no candidates evaluated, every
        dimension is uncompared.
        """
        return {
            'method': SCALING_METHOD,
            'n_library': self.n_library,
            'min_obs': MIN_SCALE_OBS,
            'unscaled_dimensions': self.unscaled_dimensions,
            'uncompared_dimensions': list(DIM_NAMES) if uncompared_dimensions is None else uncompared_dimensions,
            'version_bound_dimensions': sorted(DIM_UNIT_CHANGED_AT),
        }


def _same_unit(dim: str, version_a: int, version_b: int) -> bool:
    """Whether ``dim`` holds the same unit at both vector versions."""
    changed_at = DIM_UNIT_CHANGED_AT.get(dim)
    if changed_at is None:
        return True
    return (version_a >= changed_at) == (version_b >= changed_at)


def _like_unit_array(sv: StateVector, query_version: int) -> np.ndarray:
    """``sv.array`` with NaN wherever its unit differs from the query's version, or the value is not finite."""
    arr = sv.array.copy()
    arr[~np.isfinite(arr)] = np.nan
    for i, name in enumerate(DIM_NAMES):
        if not _same_unit(name, sv.vector_version, query_version):
            arr[i] = np.nan
    return arr


def library_scale(library: list[StateVector], query_version: int) -> LibraryScale:
    """Mean and standard deviation of each dimension over ``library``.

    The caller passes only vectors dated on or before the query date, so the
    scale uses nothing later than the query. A dimension with fewer than
    :data:`MIN_SCALE_OBS` like-unit values, or with no spread, gets NaN.
    """
    n_dims = len(DIM_NAMES)
    center = np.full(n_dims, np.nan)
    scale = np.full(n_dims, np.nan)
    counts = [0] * n_dims
    if library:
        matrix = np.vstack([_like_unit_array(v, query_version) for v in library])
        for i in range(n_dims):
            col = matrix[:, i]
            col = col[np.isfinite(col)]
            counts[i] = int(col.size)
            if col.size < MIN_SCALE_OBS:
                continue
            std = float(col.std())
            if not np.isfinite(std) or std < _MIN_SCALE_STD:
                continue
            center[i] = float(col.mean())
            scale[i] = std
    return LibraryScale(center=center, scale=scale, counts=tuple(counts),
                        n_library=len(library), query_version=query_version)


# ── Similarity computation ───────────────────────────────────────────────

def _weighted_cosine_similarity(
    v1: np.ndarray,
    v2: np.ndarray,
    weights: np.ndarray,
) -> tuple[float, np.ndarray]:
    """Weighted cosine similarity handling NaN values.

    Only computes over mutually non-null dimensions.
    Returns (similarity, per-dimension contributions).
    """
    mask = np.isfinite(v1) & np.isfinite(v2)
    if mask.sum() < 5:  # need at least 5 shared dimensions
        return 0.0, np.zeros(len(v1))

    v1m = np.where(mask, v1, 0.0)
    v2m = np.where(mask, v2, 0.0)
    wm = np.where(mask, weights, 0.0)

    # Weighted dot product
    wv1 = v1m * wm
    wv2 = v2m * wm
    dot = np.sum(wv1 * wv2)
    norm1 = np.sqrt(np.sum(wv1 ** 2))
    norm2 = np.sqrt(np.sum(wv2 ** 2))

    if norm1 < 1e-10 or norm2 < 1e-10:
        return 0.0, np.zeros(len(v1))

    sim = dot / (norm1 * norm2)
    sim = max(0.0, min(1.0, (sim + 1.0) / 2.0))  # map [-1,1] to [0,1]

    # Per-dimension contribution: how much each dim helped the match
    contributions = np.zeros(len(v1))
    for i in range(len(v1)):
        if mask[i]:
            # Contribution = weight * (1 - normalized distance)
            diff = abs(v1[i] - v2[i])
            max_range = max(abs(v1[i]), abs(v2[i]), 1.0)
            contributions[i] = wm[i] * max(0, 1.0 - diff / max_range)

    return float(sim), contributions


# ── Forward returns ──────────────────────────────────────────────────────

_FORWARD_TICKERS = {
    'SPY': 'YF:SPY:adj_close',
    'QQQ': 'YF:QQQ:adj_close',
    'IWM': 'YF:IWM:adj_close',
    'TLT': 'YF:TLT:adj_close',
    'GLD': 'YF:GLD:adj_close',
    'XLE': 'YF:XLE:adj_close',
    'XLF': 'YF:XLF:adj_close',
    'VIX': 'VIXCLS',
    'HY_SPREAD': 'BAMLH0A0HYM2',
}

_FORWARD_HORIZONS = [7, 14, 30, 60, 90, 128]

# One source per series, tried in order (store.observations: SUCCESS rows,
# latest vintage per date). Reading raw_series by series_id alone mixed every
# source and vintage and kept whichever row came last: yfinance's YF:*:close
# holds wrong-instrument SUCCESS rows around 2026-03-30 (GLD 40.41/105.77,
# TLT 414.95 = GLD's price), so the best-matching analog episode showed
# GLD +103% and TLT +88% in 7 days and flipped both forecasts BULLISH
# (seen live 2026-11-08). Returns need split-adjusted prices: TIINGO's raw
# YF:*:close halves on a split day (XLE 92.22 -> 45.92 on 2025-12-05), so
# ETFs read TIINGO's adj_close (canonical, 2006+), falling back to yfinance's
# YF:*:close, which yfinance stores split-adjusted.
_FORWARD_SOURCES: dict[str, tuple[tuple[str | None, str], ...]] = {
    "VIX": ((None, "FRED"),),
    "HY_SPREAD": ((None, "FRED"),),
}


def _price_reads(label: str, series_id: str) -> tuple[tuple[str, str], ...]:
    """(series_id, source) pairs to try in order for one forward-return series."""
    if label in _FORWARD_SOURCES:
        return tuple((sid or series_id, src) for sid, src in _FORWARD_SOURCES[label])
    return ((series_id, "TIINGO"), (series_id.replace(":adj_close", ":close"), "yfinance"))


def _read_forward_prices(conn: Any, label: str, series_id: str, start: date, end: date) -> pd.Series:
    """Prices for ``series_id`` in ``[start, end]`` from the first (series, source) that has any."""
    from store import observations

    for sid, source in _price_reads(label, series_id):
        obs = observations.read_window(conn, sid, source=source, start=start, as_of=end)
        if obs:
            return pd.Series({o.obs_date: float(o.value) for o in obs}, dtype=float).sort_index()
    return pd.Series(dtype=float)


def _compute_forward_returns(
    engine: Engine,
    as_of: date,
    horizons: list[int] | None = None,
) -> dict[str, dict[int, float]]:
    """Compute what actually happened after a historical date."""
    horizons = horizons or _FORWARD_HORIZONS
    max_horizon = max(horizons)
    end_date = as_of + timedelta(days=int(max_horizon * 1.5))  # buffer for weekends

    results: dict[str, dict[int, float]] = {}

    for label, series_id in _FORWARD_TICKERS.items():
        with engine.connect() as conn:
            prices = _read_forward_prices(conn, label, series_id, as_of, end_date)

        if prices.empty:
            continue

        base_val = prices.iloc[0]
        if abs(base_val) < 1e-8:
            continue

        horizon_returns: dict[int, float] = {}
        for h in horizons:
            target_date = as_of + timedelta(days=h)
            # Find closest available date
            future = prices[prices.index >= target_date]
            if future.empty:
                continue
            future_val = future.iloc[0]
            # For spreads/VIX, use absolute change not pct
            if label in ('VIX', 'HY_SPREAD'):
                horizon_returns[h] = float(future_val - base_val)
            else:
                horizon_returns[h] = float((future_val - base_val) / base_val)

        if horizon_returns:
            results[label] = horizon_returns

    return results


# ── Main matching function ───────────────────────────────────────────────

def find_analogous_episodes(
    engine: Engine,
    query_vector: StateVector,
    n: int = 20,
    min_quality: float = 0.5,
    exclusion_window_days: int = 30,
    max_candidates: int = 5000,
) -> MatchResult:
    """Find the N most similar historical macro environments.

    Quality adjustments beyond raw cosine similarity:
      1. Completeness penalty — matches with missing dims penalized
      2. Staleness penalty — dims with stale data reduce quality
      3. Temporal diversity — slight bonus for matches from different decades
      4. Exclusion window — prevents clustering matches in one period
      5. Recency cap — excludes episodes too recent to have forward returns

    Args:
        engine: Database engine.
        query_vector: Current state to match against.
        n: Number of matches to return.
        min_quality: Minimum adjusted quality threshold.
        exclusion_window_days: Min days between matched episodes.
        max_candidates: Max historical vectors to evaluate.
    """
    log.info("Finding analogous episodes for {dt}", dt=query_vector.as_of_date)

    # Load historical vectors
    library = load_cached_vectors(engine)
    # The scale uses only vectors dated on or before the query date.
    library = [c for c in library if c.as_of_date <= query_vector.as_of_date]
    candidates = library
    if not candidates:
        log.warning("No cached state vectors — run backfill first")
        return MatchResult(
            query_date=query_vector.as_of_date,
            query_vector=query_vector,
            episodes=[],
            mean_quality=0.0,
            effective_sample_size=0.0,
            dimension_importance={},
            scaling=library_scale([], query_vector.vector_version).to_dict(),
        )

    scale = library_scale(library, query_vector.vector_version)

    # Filter: exclude vectors within 128 days of today (need forward returns)
    max_date = query_vector.as_of_date - timedelta(days=128)
    candidates = [c for c in candidates if c.as_of_date <= max_date]

    if len(candidates) > max_candidates:
        # Sample evenly across time
        step = len(candidates) // max_candidates
        candidates = candidates[::step]

    query_arr = scale.apply(query_vector)
    query_decade = query_vector.as_of_date.year // 10

    # Score all candidates
    scored: list[tuple[float, float, StateVector, np.ndarray]] = []
    # Per dimension: how many evaluated candidates shared a value with the query.
    shared_counts = np.zeros(len(DIM_NAMES), dtype=int)
    for cand in candidates:
        cand_arr = scale.apply(cand)
        shared_counts += (np.isfinite(query_arr) & np.isfinite(cand_arr)).astype(int)
        sim, contributions = _weighted_cosine_similarity(query_arr, cand_arr, DIM_WEIGHTS)

        if sim < 0.3:  # skip obviously poor matches
            continue

        # ── Quality adjustments ──
        quality = sim

        # 1. Completeness penalty
        shared_completeness = min(query_vector.completeness, cand.completeness)
        quality *= (0.5 + 0.5 * shared_completeness)  # floor at 50% of sim

        # 2. Staleness penalty
        stale_count = len(cand.stale_dimensions)
        quality -= 0.015 * stale_count

        # 3. Temporal diversity bonus
        cand_decade = cand.as_of_date.year // 10
        if cand_decade != query_decade:
            quality += 0.01  # small bonus for cross-decade matches

        # 4. Data density bonus — more shared dims = more reliable match
        shared_dims = np.isfinite(query_arr) & np.isfinite(cand_arr)
        quality *= (0.7 + 0.3 * (shared_dims.sum() / len(DIM_NAMES)))

        quality = max(0.0, quality)
        scored.append((quality, sim, cand, contributions))

    # Sort by quality descending
    scored.sort(key=lambda x: x[0], reverse=True)

    # Apply exclusion window — greedy selection
    selected: list[tuple[float, float, StateVector, np.ndarray]] = []
    selected_dates: list[date] = []

    for quality, sim, cand, contribs in scored:
        if quality < min_quality:
            break
        if len(selected) >= n:
            break

        # Check exclusion window
        too_close = False
        for sel_date in selected_dates:
            if abs((cand.as_of_date - sel_date).days) < exclusion_window_days:
                too_close = True
                break
        if too_close:
            continue

        selected.append((quality, sim, cand, contribs))
        selected_dates.append(cand.as_of_date)

    # Build episodes with forward returns
    episodes: list[MatchedEpisode] = []
    agg_contributions = np.zeros(len(DIM_NAMES))

    for quality, sim, cand, contribs in selected:
        dim_contribs = {DIM_NAMES[i]: float(contribs[i]) for i in range(len(DIM_NAMES)) if contribs[i] > 0.01}

        forward = _compute_forward_returns(engine, cand.as_of_date)

        episode = MatchedEpisode(
            as_of_date=cand.as_of_date,
            similarity_score=sim,
            match_quality=quality,
            dimension_contributions=dim_contribs,
            forward_returns=forward,
            vector_version=cand.vector_version,
        )
        episodes.append(episode)
        agg_contributions += contribs

    # Compute aggregate statistics
    mean_quality = np.mean([e.match_quality for e in episodes]) if episodes else 0.0

    # Effective sample size: penalize when one match dominates
    if episodes:
        qualities = np.array([e.match_quality for e in episodes])
        weights = qualities / qualities.sum() if qualities.sum() > 0 else np.ones(len(qualities)) / len(qualities)
        ess = 1.0 / np.sum(weights ** 2)  # Kish's effective sample size
    else:
        ess = 0.0

    # Aggregate dimension importance
    dim_importance = {}
    if agg_contributions.sum() > 0:
        normalized = agg_contributions / agg_contributions.sum()
        dim_importance = {DIM_NAMES[i]: float(normalized[i]) for i in range(len(DIM_NAMES)) if normalized[i] > 0.01}

    result = MatchResult(
        query_date=query_vector.as_of_date,
        query_vector=query_vector,
        episodes=episodes,
        mean_quality=float(mean_quality),
        effective_sample_size=float(ess),
        dimension_importance=dim_importance,
        scaling=scale.to_dict([DIM_NAMES[i] for i in range(len(DIM_NAMES)) if shared_counts[i] == 0]),
    )

    log.info(
        "Found {n} analogous episodes (mean quality={q:.3f}, ESS={e:.1f})",
        n=len(episodes), q=mean_quality, e=ess,
    )
    return result
