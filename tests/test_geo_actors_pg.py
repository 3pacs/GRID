"""Real-PostgreSQL proof for /api/v1/geo/actors' 0-1 influence scale.

actors.influence_score holds two scales (0-1, and percents from one import),
and PostgreSQL numeric also allows NULL, NaN and +/-Infinity. NaN sorts above
every number there, so only a real database shows what the query ranks,
filters and returns. The test creates and drops its own schema in the
disposable database named by GRID_TEST_DB_URL; it skips without one, and fails
instead when REQUIRE_GEO_ACTORS_PG=1 (CI).
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import uuid

import pytest
from sqlalchemy import create_engine, text

_TEST_DB_URL = os.environ.get("GRID_TEST_DB_URL")
_REQUIRED = os.environ.get("REQUIRE_GEO_ACTORS_PG") == "1"

if not _TEST_DB_URL and not _REQUIRED:
    pytestmark = pytest.mark.skip(reason="requires GRID_TEST_DB_URL (a disposable database)")

US = json.dumps({"jurisdiction": "US"})

# name -> stored influence_score (None = NULL); every row has a US location.
ROWS = {
    "frac_055": "0.55",
    "pct_55": "55",
    "pct_95": "95",
    "frac_020": "0.2",
    "pct_20": "20",
    "one": "1",
    "pct_150": "150",
    "null": None,
    "nan": "NaN",
    "inf": "Infinity",
    "neg_inf": "-Infinity",
    "neg": "-0.1",
}


def _resolve(value):
    if not inspect.isawaitable(value):
        return value
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(value)
    finally:
        loop.close()


@pytest.fixture
def actors_engine():
    if not _TEST_DB_URL:
        pytest.fail("REQUIRE_GEO_ACTORS_PG=1 but GRID_TEST_DB_URL is not set")
    schema = f"geo_actors_{uuid.uuid4().hex}"
    admin = create_engine(_TEST_DB_URL, pool_pre_ping=True)
    engine = create_engine(
        _TEST_DB_URL,
        connect_args={"options": f"-csearch_path={schema}"},
        pool_pre_ping=True,
    )
    try:
        with admin.begin() as conn:
            conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        with engine.begin() as conn:
            # The columns the route reads, typed as in schema.sql, and the
            # index it is meant to walk.
            conn.execute(text(
                "CREATE TABLE actors ("
                " id SERIAL PRIMARY KEY, name TEXT NOT NULL, category TEXT, tier TEXT,"
                " influence_score NUMERIC, net_worth_estimate NUMERIC, metadata JSONB)"
            ))
            conn.execute(text(
                "CREATE INDEX idx_actors_influence ON actors (influence_score DESC)"
            ))
            for name, score in ROWS.items():
                conn.execute(
                    text(
                        "INSERT INTO actors (name, category, tier, influence_score, metadata)"
                        " VALUES (:name, :cat, 'regional', CAST(:score AS NUMERIC), CAST(:meta AS JSONB))"
                    ),
                    {
                        "name": name,
                        "cat": "billionaire" if name.startswith("pct") else "institutional",
                        "score": score,
                        "meta": US,
                    },
                )
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        admin.dispose()


def _actors(engine, **kwargs):
    from api.routers.geo import get_geo_actors

    args = {"min_influence": 0, "category": None, "limit": 100}
    args.update(kwargs)
    result = _resolve(get_geo_actors(engine=engine, _=None, **args))
    return {a["name"]: a["influence"] for a in result["actors"]}


def test_threshold_ranks_mixed_scales_on_one_0_1_value(actors_engine):
    got = _actors(actors_engine, min_influence=0.3)
    assert got == {
        "pct_150": 1.0,
        "one": 1.0,
        "pct_95": 0.95,
        "frac_055": 0.55,
        "pct_55": 0.55,
    }


def test_null_nan_infinities_and_negatives_never_returned(actors_engine):
    got = _actors(actors_engine, min_influence=0)
    for name in ("null", "nan", "inf", "neg_inf", "neg"):
        assert name not in got
    assert got["frac_020"] == 0.2
    assert got["pct_20"] == 0.2
    assert all(0.0 <= v <= 1.0 for v in got.values())


def test_limit_keeps_the_highest_0_1_values_not_the_raw_ones(actors_engine):
    # Raw ordering would put NaN, Infinity and every percent row first.
    got = _actors(actors_engine, min_influence=0.3, limit=3)
    assert set(got) == {"pct_150", "one", "pct_95"}

    got = _actors(actors_engine, min_influence=0.3, limit=4)
    assert len(got) == 4
    assert {"pct_150", "one", "pct_95"} <= set(got)
    assert set(got) - {"pct_150", "one", "pct_95"} <= {"frac_055", "pct_55"}


def test_category_applies_to_both_scales(actors_engine):
    got = _actors(actors_engine, min_influence=0.3, category="billionaire")
    assert got == {"pct_150": 1.0, "pct_95": 0.95, "pct_55": 0.55}

    got = _actors(actors_engine, min_influence=0.3, category="institutional")
    assert got == {"one": 1.0, "frac_055": 0.55}


def test_threshold_is_inclusive_on_both_scales_at_an_exact_value(actors_engine):
    # 0.55 * 100.0 in binary float is 55.00000000000001: a float-bound percent
    # threshold would drop stored 55 while keeping stored 0.55.
    got = _actors(actors_engine, min_influence=0.55, limit=1000)
    assert {"frac_055", "pct_55"} <= set(got)
    assert got["frac_055"] == got["pct_55"] == 0.55

    got = _actors(actors_engine, min_influence=0.56, limit=1000)
    assert "frac_055" not in got
    assert "pct_55" not in got
    assert got == {"pct_150": 1.0, "one": 1.0, "pct_95": 0.95}


# --- only placed actors count toward LIMIT (GRID follow-up to #1610) ---

# name -> (influence_score, metadata, name override). Metadata is stored as
# given; a str is stored as a JSON string (as a double-encoded import would).
EXTRA = {
    "unplaced_099": ("0.99", {}, "Nobody In Particular"),
    "named_fed_097": ("0.97", {}, "Fed Reserve Desk"),
    "pct_unknown_country_99": ("99", {"country": "XX"}, None),
    "panama_jurisdiction_060": ("0.6", {"jurisdiction": "Panama"}, None),
    "unplaced_pct_80": ("80", {}, "Some Holding"),
    # Pass the SQL prefilter, but _extract_geo cannot place them.
    "bad_coords_pct_98": ("98", {"lat": "bad", "lng": "12"}, None),
    "bad_coords_frac_096": ("0.96", {"lat": "north", "lng": "west"}, None),
    "junk_string_pct_97": ("97", "not json at all", None),
    "junk_string_frac_095": ("0.95", "{\"lat\": ", None),
    "earlier_unknown_key_pct_96": ("96", {"jurisdiction": "XX", "country": "US"}, None),
    "earlier_unknown_key_frac_094": ("0.94", {"jurisdiction": "Mars", "country": "US"}, None),
    # Placed by _extract_geo; the old single-COALESCE filter dropped the first four.
    "falsey_null_then_country_045": ("0.45", {"jurisdiction": None, "country": "US"}, None),
    "falsey_false_then_country_044": ("0.44", {"jurisdiction": False, "country": "JP"}, None),
    "falsey_zero_then_hq_043": ("0.43", {"jurisdiction": 0, "headquarters_country": "UK"}, None),
    "falsey_empty_list_then_country_42": ("42", {"jurisdiction": [], "country": "SG"}, None),
    "encoded_dict_frac_041": ("0.41", '{"jurisdiction": "HK"}', None),
    "encoded_coords_pct_40": ("40", '{"lat": 10.5, "lng": 20.25}', None),
    "true_coords_frac_039": ("0.39", {"lat": True, "lng": "7"}, None),
    # Direct coordinates _extract_geo rejects (non-finite, out of range), with
    # and without a country to fall back to; and a real 0,0 position.
    "nan_coords_pct_93": ("93", {"lat": "NaN", "lng": "12"}, None),
    "inf_coords_frac_092": ("0.92", {"lat": "Infinity", "lng": "-Infinity"}, None),
    "out_of_range_frac_091": ("0.91", {"lat": 91, "lng": 0}, None),
    "nan_coords_with_country_034": ("0.34", {"lat": "nan", "lng": "1", "country": "CH"}, None),
    "zero_zero_033": ("0.33", {"lat": 0, "lng": 0}, None),
    "long_s_country_038": ("0.38", {"country": "\u017fa"}, None),
    "kelvin_name_037": ("0.37", {}, "Ni\u212a\u212aei 225 Desk"),
    "dotless_i_country_036": ("0.36", {"country": "\u0131n"}, None),
}


def _add_extra(engine, extra=EXTRA, category="extra"):
    with engine.begin() as conn:
        for key, (score, meta, name) in extra.items():
            conn.execute(
                text(
                    "INSERT INTO actors (name, category, tier, influence_score, metadata)"
                    " VALUES (:name, :cat, 'regional', CAST(:score AS NUMERIC), CAST(:meta AS JSONB))"
                ),
                {"name": name or key, "cat": category, "score": score, "meta": json.dumps(meta)},
            )


def _oracle(engine, min_influence, category, limit):
    """Brute force: every row through _extract_geo, ranked, top `limit` (name, influence)."""
    from decimal import Decimal

    from api.routers.geo import _extract_geo

    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT id, name, category, influence_score, metadata FROM actors")
        ).mappings().all()
    out = []
    for r in rows:
        s = r["influence_score"]
        if s is None or not s.is_finite() or s < 0:
            continue
        v = min(s / 100, Decimal(1)) if s > 1 else s
        if v < Decimal(str(min_influence)) or (category and r["category"] != category):
            continue
        if _extract_geo(r["metadata"], r["name"]):
            out.append(((v, s, r["id"]), r["name"], float(v)))
    out.sort(reverse=True)
    return [(name, v) for _, name, v in out[:limit]]


def _ranked(engine, **kwargs):
    from api.routers.geo import get_geo_actors

    args = {"min_influence": 0, "category": None, "limit": 100}
    args.update(kwargs)
    result = _resolve(get_geo_actors(engine=engine, _=None, **args))
    assert result["count"] == len(result["actors"])
    return result, [(a["name"], a["influence"]) for a in result["actors"]]


CASES = [
    (0.3, None, 1), (0.3, None, 3), (0.3, None, 4), (0.3, None, 6), (0.3, None, 100),
    (0.0, None, 2), (0.0, None, 1000), (0.55, None, 100), (0.3, "extra", 1),
    (0.3, "extra", 5), (0.3, "extra", 100), (0.0, "extra", 1000), (0.3, "billionaire", 2),
]


@pytest.mark.parametrize("fetch", [50, 1], ids=["fetch-50", "fetch-1"])
@pytest.mark.parametrize(("min_influence", "category", "limit"), CASES)
def test_returns_the_top_placed_actors_like_a_full_scan(
    actors_engine, monkeypatch, fetch, min_influence, category, limit
):
    # fetch=1 makes the cursor fetch one row at a time, so the read stops
    # exactly where the answer is settled.
    import api.routers.geo as geo

    monkeypatch.setattr(geo, "_FETCH", fetch)
    _add_extra(actors_engine)
    result, got = _ranked(actors_engine, min_influence=min_influence, category=category, limit=limit)
    assert got == _oracle(actors_engine, min_influence, category, limit)
    assert result["truncated"] is False


def test_unplaceable_actors_do_not_take_a_slot(actors_engine):
    _add_extra(actors_engine)
    _, got = _ranked(actors_engine, min_influence=0.3, limit=3)
    # Rank order offers 0.99 "Nobody", the bad-coordinate, junk-string and
    # unknown-country percent rows first; none can be placed, so none fills a slot.
    assert got == [("pct_150", 1.0), ("one", 1.0), ("Fed Reserve Desk", 0.97)]


def test_bad_coordinates_cannot_raise_the_floor(actors_engine):
    # Codex's case: limit 1, a 0.99-ranked row the prefilter keeps but
    # _extract_geo rejects, and a truly placeable 0.90 row below it.
    _add_extra(
        actors_engine,
        {
            "bad_99": ("99", {"lat": "bad", "lng": "12"}, None),
            "good_090": ("0.9", {"jurisdiction": "US"}, None),
        },
        category="codex",
    )
    _, got = _ranked(actors_engine, min_influence=0.3, category="codex", limit=1)
    assert got == [("good_090", 0.9)]


def test_falsey_earlier_country_key_falls_back_like_extract_geo(actors_engine):
    _add_extra(actors_engine)
    _, got = _ranked(actors_engine, min_influence=0.0, category="extra", limit=1000)
    names = {n for n, _ in got}
    assert {
        "falsey_null_then_country_045",
        "falsey_false_then_country_044",
        "falsey_zero_then_hq_043",
        "falsey_empty_list_then_country_42",
        "encoded_dict_frac_041",
        "encoded_coords_pct_40",
        "nan_coords_with_country_034",
        "zero_zero_033",
    } <= names
    for skipped in (
        "bad_coords_pct_98", "bad_coords_frac_096", "junk_string_pct_97",
        "junk_string_frac_095", "earlier_unknown_key_pct_96", "earlier_unknown_key_frac_094",
        "true_coords_frac_039", "nan_coords_pct_93", "inf_coords_frac_092",
        "out_of_range_frac_091",
    ):
        assert skipped not in names


def test_prefilter_keeps_every_row_extract_geo_places(actors_engine):
    """The SQL prefilter is a superset of _extract_geo, row by row."""
    from api.routers.geo import _FRAC_SQL, _extract_geo, _locatable_params

    _add_extra(actors_engine)
    prefilter = _FRAC_SQL[_FRAC_SQL.index("AND (jsonb_typeof"):_FRAC_SQL.index("ORDER BY")]
    with actors_engine.connect() as conn:
        rows = conn.execute(text("SELECT id, name, metadata FROM actors")).mappings().all()
        kept = {
            r[0]
            for r in conn.execute(
                text("SELECT id FROM actors WHERE TRUE " + prefilter).bindparams(  # nosec B608
                    **_locatable_params()
                )
            )
        }
    placed = {r["id"] for r in rows if _extract_geo(r["metadata"], r["name"])}
    assert placed, "fixture places nothing"
    assert placed <= kept


@pytest.mark.parametrize(("max_scan", "limit"), [(1, 5), (2, 5), (3, 100), (5, 1000)])
def test_a_stopped_walk_returns_a_correct_prefix_and_says_so(
    actors_engine, monkeypatch, max_scan, limit
):
    import api.routers.geo as geo

    monkeypatch.setattr(geo, "_MAX_SCAN", max_scan)
    monkeypatch.setattr(geo, "_FETCH", 1)
    _add_extra(actors_engine)
    result, got = _ranked(actors_engine, min_influence=0.0, limit=limit)
    full = _oracle(actors_engine, 0.0, None, limit)
    assert result["truncated"] is True
    assert got == full[: len(got)]


@pytest.mark.parametrize("limit", [1, 3, 7, 100])
def test_reads_through_a_large_tied_score(actors_engine, monkeypatch, limit):
    # Most 0-1 rows share a few scores. Reading past many tied rows the
    # prefilter keeps and _extract_geo rejects, no row repeats or is lost.
    import api.routers.geo as geo

    monkeypatch.setattr(geo, "_FETCH", 1)
    extra = {}
    for i in range(40):
        meta = {"jurisdiction": "US"} if i % 5 == 0 else {"lat": "bad", "lng": "1"}
        extra[f"tie_{i:02d}"] = ("0.5", meta, None)
    _add_extra(actors_engine, extra, category="tie")
    placeable = {k for i, k in enumerate(sorted(extra)) if i % 5 == 0}

    result, got = _ranked(actors_engine, min_influence=0.3, category="tie", limit=limit)
    names = [n for n, _ in got]
    assert len(names) == len(set(names)) == min(limit, len(placeable))
    assert set(names) <= placeable
    assert all(v == 0.5 for _, v in got)
    assert result["truncated"] is False


@pytest.mark.parametrize(
    "bad_meta",
    [
        {"lat": "NaN", "lng": "12"},
        {"lat": "Infinity", "lng": "1"},
        {"lat": "12", "lng": "-Infinity"},
        {"lat": 91, "lng": 0},
        {"lat": 0, "lng": 180.5},
        {"lat": True, "lng": 7},
    ],
    ids=["nan", "inf", "neg-inf", "lat-91", "lng-180.5", "bool"],
)
def test_unusable_coordinates_cannot_take_the_only_slot(actors_engine, bad_meta):
    # Codex's second case: limit 1, a higher-ranked actor whose only location
    # is an unusable coordinate pair, above a lower actor at a real position.
    _add_extra(
        actors_engine,
        {"bad_99": ("99", bad_meta, None), "valid_080": ("0.8", {"lat": 0, "lng": -180}, None)},
        category="coords",
    )
    result, got = _ranked(actors_engine, min_influence=0.3, category="coords", limit=1)
    assert got == [("valid_080", 0.8)]
    assert (result["actors"][0]["lat"], result["actors"][0]["lng"]) == (0.0, -180.0)


def test_unusable_coordinates_fall_back_to_the_country(actors_engine):
    from api.routers.geo import FINANCIAL_CENTERS

    _add_extra(
        actors_engine,
        {"nan_with_country_99": ("99", {"lat": "NaN", "lng": "1", "jurisdiction": "SG"}, None)},
        category="fallback",
    )
    result, got = _ranked(actors_engine, min_influence=0.3, category="fallback", limit=1)
    assert got == [("nan_with_country_99", 0.99)]
    sg = FINANCIAL_CENTERS["SG"]
    assert (result["actors"][0]["lat"], result["actors"][0]["lng"]) == (sg["lat"], sg["lng"])


def test_response_is_strict_json(actors_engine):
    _add_extra(actors_engine)
    result, _ = _ranked(actors_engine, min_influence=0.0, limit=1000)
    assert result["count"] > 0
    json.dumps(result, allow_nan=False, default=str)
