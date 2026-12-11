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
