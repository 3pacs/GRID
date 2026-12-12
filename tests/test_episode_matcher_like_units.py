"""The analog matcher compares like units (#1304).

Three things are held here:

1. Every dimension that enters the similarity is centered and scaled against
   the vector library; a dimension the library cannot scale does not enter.
2. A dimension whose unit changed between vector versions is never compared
   across the change, and the served result carries the vector version.
3. The stored vector's version round-trips through the cache, and
   ``breakeven_5y`` is a z-score of T5YIE or missing, never the raw percent.
"""
from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import date, timedelta
from unittest.mock import patch

import numpy as np
import pytest

from intelligence.regime import episode_matcher as em
from intelligence.regime import state_vector as sv_mod
from intelligence.regime.state_vector import (
    DIM_NAMES,
    DIM_UNIT_CHANGED_AT,
    DIM_WEIGHTS,
    LEGACY_VECTOR_VERSION,
    VECTOR_VERSION,
    StateVector,
)

N = len(DIM_NAMES)
QUERY_DATE = date(2026, 6, 1)
BREAKEVEN = DIM_NAMES.index("breakeven_5y")
# Offsets and spreads as unlike as the stored vector's: a ratio near 1.0, a
# 0-1 percentile, raw percentage points, fractions and z-scores.
_OFFSETS = np.array([(-3.0, 0.0, 1.0, 0.5, 2.2, 40.0)[i % 6] for i in range(N)])
_SPREADS = np.array([(1.0, 0.05, 0.3, 0.02, 1.7, 9.0)[i % 6] for i in range(N)])


def _vector(day: date, values, *, version: int = VECTOR_VERSION) -> StateVector:
    vals = tuple(None if v is None or (isinstance(v, float) and np.isnan(v)) else float(v) for v in values)
    return StateVector(
        as_of_date=day, values=vals,
        completeness=sum(v is not None for v in vals) / N,
        stale_dimensions=(), cached=True, vector_version=version,
    )


def _library(n: int = 400, *, seed: int = 7, version: int = VECTOR_VERSION, end: date | None = None) -> list[StateVector]:
    rng = np.random.default_rng(seed)
    end = end or QUERY_DATE - timedelta(days=200)
    return [
        _vector(end - timedelta(days=5 * i), _OFFSETS + _SPREADS * rng.standard_normal(N), version=version)
        for i in range(n)
    ][::-1]


def _query(seed: int = 99, *, version: int = VECTOR_VERSION, day: date = QUERY_DATE) -> StateVector:
    rng = np.random.default_rng(seed)
    return _vector(day, _OFFSETS + _SPREADS * rng.standard_normal(N), version=version)


def _find(library, query, **kw):
    with patch.object(em, "load_cached_vectors", return_value=list(library)), \
         patch.object(em, "_compute_forward_returns", return_value={}):
        return em.find_analogous_episodes(None, query, **kw)


# ── 1. Every dimension entering the similarity is centered and scaled ─────


def test_library_scale_centers_and_scales_every_dimension():
    library = _library()
    scale = em.library_scale(library, VECTOR_VERSION)
    scaled = np.vstack([scale.apply(v) for v in library])
    assert scale.unscaled_dimensions == []
    assert np.all(np.isfinite(scaled))
    np.testing.assert_allclose(scaled.mean(axis=0), 0.0, atol=1e-9)
    np.testing.assert_allclose(scaled.std(axis=0), 1.0, atol=1e-9)


def test_every_array_handed_to_the_similarity_is_on_the_library_scale():
    """The matcher itself, not just the helper: spy on what reaches the similarity."""
    library = _library()
    seen: list[np.ndarray] = []
    real = em._weighted_cosine_similarity

    def spy(v1, v2, weights):
        seen.append(np.array(v2))
        return real(v1, v2, weights)

    with patch.object(em, "_weighted_cosine_similarity", side_effect=spy):
        _find(library, _query())
    assert len(seen) == len(library)          # all are older than the 128-day cap
    stacked = np.vstack(seen)
    np.testing.assert_allclose(stacked.mean(axis=0), 0.0, atol=1e-9)
    np.testing.assert_allclose(stacked.std(axis=0), 1.0, atol=1e-9)


def test_the_query_is_scaled_with_the_same_center_and_scale():
    library = _library()
    query = _query()
    seen: list[np.ndarray] = []
    real = em._weighted_cosine_similarity

    def spy(v1, v2, weights):
        seen.append(np.array(v1))
        return real(v1, v2, weights)

    with patch.object(em, "_weighted_cosine_similarity", side_effect=spy):
        _find(library, query)
    scale = em.library_scale(library, VECTOR_VERSION)
    np.testing.assert_allclose(seen[0], (query.array - scale.center) / scale.scale)


def test_offsets_no_longer_push_unrelated_vectors_toward_similar():
    library = _library()
    query = _query()
    raw = np.array([em._weighted_cosine_similarity(query.array, v.array, DIM_WEIGHTS)[0] for v in library])
    scale = em.library_scale(library, VECTOR_VERSION)
    q = scale.apply(query)
    scaled = np.array([em._weighted_cosine_similarity(q, scale.apply(v), DIM_WEIGHTS)[0] for v in library])
    # Independent draws: unrelated on a centered scale is 0.5. The shared
    # offsets alone make the raw values look like near-perfect analogs.
    assert np.median(raw) > 0.95
    assert abs(np.median(scaled) - 0.5) < 0.05


@pytest.mark.parametrize("n_values", [0, 1, em.MIN_SCALE_OBS - 1])
def test_a_dimension_with_too_few_library_values_does_not_enter(n_values):
    library = _library()
    thin = 3
    library = [
        _vector(v.as_of_date, [None if (j == thin and i >= n_values) else x for j, x in enumerate(v.values)])
        for i, v in enumerate(library)
    ]
    scale = em.library_scale(library, VECTOR_VERSION)
    assert scale.unscaled_dimensions == [DIM_NAMES[thin]]
    assert scale.counts[thin] == n_values
    assert np.isnan(scale.apply(_query())[thin])
    assert np.all(np.isfinite(np.delete(scale.apply(_query()), thin)))


def test_exactly_the_minimum_count_is_enough():
    library = _library()
    thin = 3
    library = [
        _vector(v.as_of_date, [None if (j == thin and i >= em.MIN_SCALE_OBS) else x for j, x in enumerate(v.values)])
        for i, v in enumerate(library)
    ]
    assert em.library_scale(library, VECTOR_VERSION).unscaled_dimensions == []


def test_a_dimension_with_no_spread_does_not_enter():
    flat = 5
    library = [_vector(v.as_of_date, [1.0 if j == flat else x for j, x in enumerate(v.values)]) for v in _library()]
    scale = em.library_scale(library, VECTOR_VERSION)
    assert scale.unscaled_dimensions == [DIM_NAMES[flat]]
    assert np.isnan(scale.apply(_query())[flat])


def test_non_finite_stored_values_are_missing_not_scaled():
    library = _library()
    bad = _vector(library[0].as_of_date, [float("inf")] + list(library[0].values[1:]))
    object.__setattr__(bad, "values", (float("inf"),) + tuple(library[0].values[1:]))
    scale = em.library_scale([bad] + library[1:], VECTOR_VERSION)
    assert scale.counts[0] == len(library) - 1
    assert np.isfinite(scale.center[0]) and np.isfinite(scale.scale[0])
    assert np.isnan(scale.apply(bad)[0])


def test_empty_library_scales_nothing():
    scale = em.library_scale([], VECTOR_VERSION)
    assert scale.unscaled_dimensions == list(DIM_NAMES)
    assert scale.n_library == 0


def test_vectors_after_the_query_date_do_not_move_the_scale_or_the_matches():
    library = _library()
    query = _query()
    base = _find(library, query)
    later = [_vector(QUERY_DATE + timedelta(days=i + 1), _OFFSETS + 1000.0) for i in range(60)]
    with_later = _find(library + later, query)
    assert [(e.as_of_date, e.similarity_score) for e in with_later.episodes] == \
           [(e.as_of_date, e.similarity_score) for e in base.episodes]
    assert with_later.scaling == base.scaling
    assert base.scaling["n_library"] == len(library)


def test_a_vector_dated_on_the_query_date_is_in_the_scale():
    library = _library()
    same_day = _vector(QUERY_DATE, _OFFSETS + 3.0)
    assert _find(library + [same_day], _query()).scaling["n_library"] == len(library) + 1


# ── 2. Vector versions ───────────────────────────────────────────────────


def test_breakeven_is_the_dimension_whose_unit_changed_at_version_2():
    assert DIM_UNIT_CHANGED_AT == {"breakeven_5y": 2}
    assert (VECTOR_VERSION, LEGACY_VECTOR_VERSION) == (2, 1)


@pytest.mark.parametrize("query_version, lib_version", [(2, 1), (1, 2)])
def test_a_changed_unit_is_not_compared_across_versions(query_version, lib_version):
    library = _library(version=lib_version)
    query = _query(version=query_version)
    result = _find(library, query)
    assert result.scaling["unscaled_dimensions"] == ["breakeven_5y"]
    seen: list[tuple[np.ndarray, np.ndarray]] = []
    real = em._weighted_cosine_similarity

    def spy(v1, v2, weights):
        seen.append((np.array(v1), np.array(v2)))
        return real(v1, v2, weights)

    with patch.object(em, "_weighted_cosine_similarity", side_effect=spy):
        _find(library, query)
    assert all(np.isnan(a[BREAKEVEN]) and np.isnan(b[BREAKEVEN]) for a, b in seen)
    assert all(np.isfinite(np.delete(b, BREAKEVEN)).all() for _, b in seen)


@pytest.mark.parametrize("version", [1, 2])
def test_the_same_version_on_both_sides_compares_the_dimension(version):
    result = _find(_library(version=version), _query(version=version))
    assert result.scaling["unscaled_dimensions"] == []


def test_mixed_library_scales_the_dimension_from_like_unit_rows_only():
    old = _library(200, seed=1, version=1, end=QUERY_DATE - timedelta(days=1400))
    new = _library(200, seed=2, version=2)
    # Old rows hold the raw percent (around 2), new rows a z-score (around 0).
    old = [_vector(v.as_of_date, [2.0 + 0.5 * (i % 7) if j == BREAKEVEN else x for j, x in enumerate(v.values)], version=1)
           for i, v in enumerate(old)]
    scale = em.library_scale(old + new, VECTOR_VERSION)
    assert scale.counts[BREAKEVEN] == len(new)
    new_vals = np.array([v.values[BREAKEVEN] for v in new])
    assert scale.center[BREAKEVEN] == pytest.approx(new_vals.mean())
    assert scale.scale[BREAKEVEN] == pytest.approx(new_vals.std())
    assert all(np.isnan(scale.apply(v)[BREAKEVEN]) for v in old)
    assert all(np.isfinite(scale.apply(v)[BREAKEVEN]) for v in new)
    # Seen from a version-1 query, it is the other way round.
    legacy = em.library_scale(old + new, LEGACY_VECTOR_VERSION)
    assert legacy.counts[BREAKEVEN] == len(old)


def test_served_result_carries_the_vector_version_and_the_scaling():
    old = _library(200, seed=1, version=1, end=QUERY_DATE - timedelta(days=1400))
    new = _library(200, seed=2, version=2)
    result = _find(old + new, _query(), n=40, min_quality=0.0, exclusion_window_days=0)
    payload = result.to_dict()
    assert payload["vector_version"] == VECTOR_VERSION
    assert payload["scaling"] == {
        "method": "library_zscore/1", "n_library": 400, "min_obs": em.MIN_SCALE_OBS,
        "unscaled_dimensions": [], "uncompared_dimensions": [], "version_bound_dimensions": ["breakeven_5y"],
    }
    by_date = {v.as_of_date: v.vector_version for v in old + new}
    assert payload["episodes"]
    assert {e["vector_version"] for e in payload["episodes"]} <= {1, 2}
    for e in payload["episodes"]:
        assert e["vector_version"] == by_date[date.fromisoformat(e["as_of_date"])]
    json.dumps(payload)


@pytest.mark.parametrize("version", [1, 2, 3])
def test_the_result_carries_the_query_vectors_own_version(version):
    assert _find(_library(), _query(version=version)).to_dict()["vector_version"] == version


def test_a_scaled_dimension_no_candidate_shares_is_reported_as_uncompared():
    """Recent version-2 rows give ``breakeven_5y`` a scale, but every candidate (128+ days old) is version 1."""
    old = _library(400, seed=1, version=1)
    recent = [_vector(QUERY_DATE - timedelta(days=i + 1), _OFFSETS + _SPREADS * 0.1 * (i % 9), version=2)
              for i in range(40)]
    result = _find(old + recent, _query())
    assert result.scaling["unscaled_dimensions"] == []
    assert result.scaling["uncompared_dimensions"] == ["breakeven_5y"]
    assert result.episodes and {e.vector_version for e in result.episodes} == {1}


def test_same_version_candidates_leave_nothing_uncompared():
    assert _find(_library(), _query()).scaling["uncompared_dimensions"] == []


def test_a_dimension_the_query_lacks_is_uncompared():
    query = _query()
    query = _vector(query.as_of_date, [None if j == 2 else x for j, x in enumerate(query.values)])
    assert _find(_library(), query).scaling["uncompared_dimensions"] == [DIM_NAMES[2]]


def test_candidates_all_inside_the_128_day_cap_leave_every_dimension_uncompared():
    recent = _library(60, end=QUERY_DATE - timedelta(days=1))
    recent = [v for v in recent if v.as_of_date > QUERY_DATE - timedelta(days=128)]
    result = _find(recent, _query())
    assert result.episodes == [] and result.scaling["uncompared_dimensions"] == list(DIM_NAMES)


def test_a_library_under_the_minimum_count_returns_no_matches_and_says_why():
    small = _library(em.MIN_SCALE_OBS - 1)
    result = _find(small, _query())
    assert result.episodes == []
    assert result.scaling["unscaled_dimensions"] == list(DIM_NAMES)
    assert result.scaling["uncompared_dimensions"] == list(DIM_NAMES)


def test_no_library_still_reports_its_scaling():
    payload = _find([], _query()).to_dict()
    assert payload["n_matches"] == 0
    assert payload["vector_version"] == VECTOR_VERSION
    assert payload["scaling"]["n_library"] == 0
    assert payload["scaling"]["unscaled_dimensions"] == list(DIM_NAMES)
    assert payload["scaling"]["uncompared_dimensions"] == list(DIM_NAMES)


def test_a_freshly_computed_vector_is_labelled_with_the_current_version(monkeypatch):
    class _Empty(sv_mod._AsOfReader):
        def __init__(self, *_a, **_k):
            self.engine = None

        def window(self, *_a, **_k):
            return sv_mod.pd.Series(dtype=float)

        def full(self, *_a, **_k):
            return sv_mod.pd.Series(dtype=float)

    monkeypatch.setattr(sv_mod, "_AsOfReader", _Empty)
    monkeypatch.setattr(sv_mod, "_resolve_vix_series", lambda r: None)
    monkeypatch.setattr(sv_mod, "_fetch_spy_prices", lambda e, a: (sv_mod.pd.Series(dtype=float), None))
    monkeypatch.setattr(sv_mod, "VECTOR_VERSION", 7)
    assert sv_mod.compute_state_vector(None, date(2026, 1, 5)).vector_version == 7


# ── 3. The stored vector ─────────────────────────────────────────────────


class _RecordingEngine:
    def __init__(self):
        self.params: list[dict] = []

    @contextmanager
    def begin(self):
        yield self

    def execute(self, _stmt, params=None):
        self.params.append(params or {})


@pytest.mark.parametrize("version", [1, 2, 3])
def test_the_cache_writer_stores_the_vector_version(monkeypatch, version):
    monkeypatch.setattr(sv_mod, "_ensure_cache_table", lambda e: None)
    engine = _RecordingEngine()
    sv_mod.cache_state_vector(engine, _vector(date(2026, 1, 5), [0.1] * N, version=version))
    stored = json.loads(engine.params[-1]["vec"])
    assert stored["__vector_version__"] == version
    read_back = sv_mod._row_to_state_vector((date(2026, 1, 5), stored, 1.0, []), cached=True)
    assert read_back.vector_version == version


@pytest.mark.parametrize("raw", ["absent", None, True, 0, -1, "2", 2.0, [2]])
def test_a_row_without_a_usable_version_key_is_version_1(raw):
    vec = {name: 0.1 for name in DIM_NAMES}
    if raw != "absent":
        vec["__vector_version__"] = raw
    assert sv_mod._row_to_state_vector((date(2026, 1, 5), vec, 1.0, []), cached=True).vector_version == 1


def test_to_dict_and_a_fresh_vector_carry_the_current_version():
    fresh = StateVector(as_of_date=date(2026, 1, 5), values=tuple([0.0] * N), completeness=1.0, stale_dimensions=())
    assert fresh.vector_version == VECTOR_VERSION
    assert fresh.to_dict()["vector_version"] == VECTOR_VERSION


class _Reader(sv_mod._AsOfReader):
    """An as-of reader over fixed series, so no database is involved."""

    def __init__(self, series: dict):
        self._series = series
        self.engine = None

    def window(self, series_id, **_kw):
        return self._series.get(series_id, sv_mod.pd.Series(dtype=float))

    def full(self, series_id, **_kw):
        return self._series.get(series_id, sv_mod.pd.Series(dtype=float))


def _t5yie(values) -> sv_mod.pd.Series:
    days = [date(2024, 1, 1) + timedelta(days=i) for i in range(len(values))]
    return sv_mod.pd.Series(values, index=days, dtype=float)


def _breakeven(reader) -> float | None:
    dim = next(d for d in sv_mod.STATE_DIMENSIONS if d.name == "breakeven_5y")
    stats = sv_mod._get_normalization_stats(None, date(2026, 1, 5), reader)
    return sv_mod._compute_dimension(reader, dim, date(2026, 1, 5), stats, sv_mod.pd.Series(dtype=float))


def test_breakeven_is_the_z_score_of_t5yie_against_its_own_history():
    series = _t5yie([2.0 + 0.01 * (i % 37) for i in range(300)] + [0.53])
    value = _breakeven(_Reader({"T5YIE": series}))
    assert value == pytest.approx((0.53 - series.mean()) / series.std())
    assert value < -3          # 0.53 % is far below a history near 2.2 %, not "0.53"


def test_normalization_stats_include_t5yie():
    series = _t5yie([2.0 + 0.01 * (i % 37) for i in range(300)])
    stats = sv_mod._get_normalization_stats(None, date(2026, 1, 5), _Reader({"T5YIE": series}))
    assert stats["T5YIE"] == pytest.approx((series.mean(), series.std()))


@pytest.mark.parametrize("values", [[2.2] * 19, [2.2] * 300])
def test_breakeven_without_usable_stats_is_missing_not_the_raw_percent(values):
    """Too little history for stats, or a history with no spread."""
    assert _breakeven(_Reader({"T5YIE": _t5yie(values)})) is None


def test_breakeven_with_no_t5yie_is_missing():
    assert _breakeven(_Reader({})) is None
