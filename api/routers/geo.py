"""Geo-spatial data endpoints for flow visualization."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text

from api.auth import require_auth
from api.dependencies import get_db_engine

router = APIRouter(prefix="/api/v1/geo", tags=["geo"])


# Known financial center coordinates (fallback for actors without geocoded locations)
FINANCIAL_CENTERS: dict[str, dict[str, Any]] = {
    "US": {"lat": 40.7128, "lng": -74.0060, "name": "New York"},
    "UK": {"lat": 51.5074, "lng": -0.1278, "name": "London"},
    "JP": {"lat": 35.6762, "lng": 139.6503, "name": "Tokyo"},
    "CN": {"lat": 31.2304, "lng": 121.4737, "name": "Shanghai"},
    "HK": {"lat": 22.3193, "lng": 114.1694, "name": "Hong Kong"},
    "SG": {"lat": 1.3521, "lng": 103.8198, "name": "Singapore"},
    "DE": {"lat": 50.1109, "lng": 8.6821, "name": "Frankfurt"},
    "CH": {"lat": 47.3769, "lng": 8.5417, "name": "Zurich"},
    "AE": {"lat": 25.2048, "lng": 55.2708, "name": "Dubai"},
    "AU": {"lat": -33.8688, "lng": 151.2093, "name": "Sydney"},
    "CA": {"lat": 43.6532, "lng": -79.3832, "name": "Toronto"},
    "BR": {"lat": -23.5505, "lng": -46.6333, "name": "Sao Paulo"},
    "IN": {"lat": 19.0760, "lng": 72.8777, "name": "Mumbai"},
    "KR": {"lat": 37.5665, "lng": 126.9780, "name": "Seoul"},
    "RU": {"lat": 55.7558, "lng": 37.6173, "name": "Moscow"},
    "SA": {"lat": 24.7136, "lng": 46.6753, "name": "Riyadh"},
    "PA": {"lat": 8.9824, "lng": -79.5199, "name": "Panama City"},
    "VG": {"lat": 18.4207, "lng": -64.6400, "name": "British Virgin Islands"},
    "KY": {"lat": 19.3133, "lng": -81.2546, "name": "Cayman Islands"},
    "LU": {"lat": 49.6117, "lng": 6.1300, "name": "Luxembourg"},
    "BM": {"lat": 32.3078, "lng": -64.7505, "name": "Bermuda"},
    "IE": {"lat": 53.3498, "lng": -6.2603, "name": "Dublin"},
    "NL": {"lat": 52.3676, "lng": 4.9041, "name": "Amsterdam"},
}


# Name fragments that place an actor at a financial center when its metadata
# does not, checked in this order. /actors filters on these in SQL too
# (_ACTORS_SQL, via _locatable_params), so the two cannot drift apart.
NAME_HINTS: tuple[tuple[tuple[str, ...], str], ...] = (
    (("federal reserve", "fed ", "treasury", "sec ", "congress"), "US"),
    (("bank of england", "boe", "ftse"), "UK"),
    (("bank of japan", "boj", "nikkei"), "JP"),
    (("pboc", "china", "shanghai"), "CN"),
    (("ecb", "european central"), "DE"),
)

# /actors: the top :lim placeable actors by influence_01 (see get_geo_actors).
# "Placeable" mirrors _extract_geo: string metadata, lat+lng, a jurisdiction /
# country / headquarters_country whose first two letters are a FINANCIAL_CENTERS
# key, or a NAME_HINTS fragment in the name. It may admit a row _extract_geo
# then drops (e.g. a lat of 0), never the reverse for string-valued keys, so
# _extract_geo stays the final word. Written as one literal (no string
# building); the same predicate appears in both branches.
_ACTORS_SQL = """
    WITH pct AS (
        SELECT id, name, category, tier, net_worth_estimate, metadata,
               LEAST(influence_score / 100.0, 1) AS influence_01
        FROM actors
        WHERE influence_score > 1 AND influence_score < 'Infinity'
          AND influence_score >= :min_pct
          AND (:cat IS NULL OR category = :cat)
          AND (jsonb_typeof(metadata) = 'string'
               OR (NULLIF(metadata->>'lat', '') IS NOT NULL
                   AND NULLIF(metadata->>'lng', '') IS NOT NULL)
               OR upper(left(COALESCE(NULLIF(metadata->>'jurisdiction', ''),
                                      NULLIF(metadata->>'country', ''),
                                      NULLIF(metadata->>'headquarters_country', '')),
                             2)) = ANY(:center_codes)
               OR lower(name) LIKE ANY(:name_like))
        ORDER BY influence_score DESC
        LIMIT :lim
    ),
    cut AS (
        SELECT COALESCE(
            (SELECT min(influence_01) FROM pct HAVING count(*) >= :lim),
            :min_inf
        ) AS v
    ),
    frac AS (
        SELECT id, name, category, tier, net_worth_estimate, metadata,
               influence_score AS influence_01
        FROM actors
        WHERE influence_score <= 1
          AND influence_score >= :min_inf
          AND influence_score >= (SELECT v FROM cut)
          AND (:cat IS NULL OR category = :cat)
          AND (jsonb_typeof(metadata) = 'string'
               OR (NULLIF(metadata->>'lat', '') IS NOT NULL
                   AND NULLIF(metadata->>'lng', '') IS NOT NULL)
               OR upper(left(COALESCE(NULLIF(metadata->>'jurisdiction', ''),
                                      NULLIF(metadata->>'country', ''),
                                      NULLIF(metadata->>'headquarters_country', '')),
                             2)) = ANY(:center_codes)
               OR lower(name) LIKE ANY(:name_like))
        ORDER BY influence_score DESC
        LIMIT :lim
    )
    SELECT id, name, category, tier, influence_01, net_worth_estimate, metadata
    FROM (SELECT * FROM pct UNION ALL SELECT * FROM frac) ranked
    ORDER BY influence_01 DESC
    LIMIT :lim
"""


def _locatable_params() -> dict[str, list[str]]:
    """Binds for _ACTORS_SQL's placeable test, from FINANCIAL_CENTERS and NAME_HINTS."""
    fragments = [x for patterns, _ in NAME_HINTS for x in patterns]
    return {
        "center_codes": list(FINANCIAL_CENTERS),
        "name_like": [f"%{x}%" for x in fragments],
    }


def _extract_geo(metadata: Any, name: str) -> dict[str, float] | None:
    """Extract geographic coordinates from actor metadata or infer from name/jurisdiction."""
    if metadata:
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except (json.JSONDecodeError, TypeError):
                metadata = {}

        if isinstance(metadata, dict):
            # Direct coordinates
            if metadata.get("lat") and metadata.get("lng"):
                try:
                    return {"lat": float(metadata["lat"]), "lng": float(metadata["lng"])}
                except (ValueError, TypeError):
                    pass

            # Jurisdiction/country code
            country = (
                metadata.get("jurisdiction")
                or metadata.get("country")
                or metadata.get("headquarters_country")
            )
            if country and isinstance(country, str):
                code = country.upper()[:2]
                if code in FINANCIAL_CENTERS:
                    fc = FINANCIAL_CENTERS[code]
                    return {"lat": fc["lat"], "lng": fc["lng"]}

    # Infer from common names/patterns
    name_lower = (name or "").lower()
    for patterns, code in NAME_HINTS:
        if any(x in name_lower for x in patterns):
            fc = FINANCIAL_CENTERS[code]
            return {"lat": fc["lat"], "lng": fc["lng"]}

    return None


@router.get("/flows")
def get_geo_flows(
    flow_type: str = Query("capital", description="capital|commodity|military"),
    days: int = Query(90, ge=1, le=365),
    min_amount: float = Query(0, ge=0),
    engine=Depends(get_db_engine),
    _=Depends(require_auth),
):
    """Get geo-coded capital flows for map visualization."""
    flows: list[dict[str, Any]] = []

    with engine.connect() as conn:
        # Query wealth_flows for capital flows between actors with known jurisdictions
        rows = conn.execute(
            text("""
                SELECT wf.from_actor, wf.to_entity, wf.amount_estimate, wf.confidence,
                       wf.flow_date, wf.evidence,
                       a1.category AS from_category, a1.metadata AS from_meta,
                       a2.category AS to_category, a2.metadata AS to_meta
                FROM wealth_flows wf
                LEFT JOIN actors a1 ON LOWER(a1.name) = LOWER(wf.from_actor)
                LEFT JOIN actors a2 ON LOWER(a2.name) = LOWER(wf.to_entity)
                WHERE wf.flow_date >= NOW() - MAKE_INTERVAL(days => :days)
                AND (:min_amount = 0 OR wf.amount_estimate >= :min_amount)
                ORDER BY wf.amount_estimate DESC NULLS LAST
                LIMIT 500
            """).bindparams(days=days, min_amount=min_amount),
        ).mappings().all()

        for r in rows:
            from_geo = _extract_geo(r.get("from_meta"), r.get("from_actor", ""))
            to_geo = _extract_geo(r.get("to_meta"), r.get("to_entity", ""))

            if from_geo and to_geo:
                flows.append({
                    "from_lat": from_geo["lat"],
                    "from_lng": from_geo["lng"],
                    "from_name": r.get("from_actor", ""),
                    "to_lat": to_geo["lat"],
                    "to_lng": to_geo["lng"],
                    "to_name": r.get("to_entity", ""),
                    "amount": r.get("amount_estimate"),
                    "confidence": r.get("confidence", "estimated"),
                    "date": str(r.get("flow_date", "")),
                    "type": flow_type,
                })

        # Also query dollar_flows for more coverage
        rows2 = conn.execute(
            text("""
                SELECT source_type, actor_name, ticker, amount_usd, direction,
                       confidence, flow_date
                FROM dollar_flows
                WHERE flow_date >= NOW() - MAKE_INTERVAL(days => :days)
                AND (:min_amount = 0 OR ABS(amount_usd) >= :min_amount)
                ORDER BY ABS(amount_usd) DESC NULLS LAST
                LIMIT 300
            """).bindparams(days=days, min_amount=min_amount),
        ).mappings().all()

        us_default = FINANCIAL_CENTERS["US"]

        for r in rows2:
            from_geo = _extract_geo(None, r.get("actor_name", ""))
            if from_geo:
                flows.append({
                    "from_lat": from_geo["lat"],
                    "from_lng": from_geo["lng"],
                    "from_name": r.get("actor_name", ""),
                    "to_lat": us_default["lat"],
                    "to_lng": us_default["lng"],
                    "to_name": r.get("ticker", "US Markets"),
                    "amount": abs(r.get("amount_usd", 0) or 0),
                    "confidence": r.get("confidence", "estimated"),
                    "date": str(r.get("flow_date", "")),
                    "type": r.get("source_type", flow_type),
                })

    return {"flows": flows, "flow_type": flow_type, "count": len(flows)}


@router.get("/actors")
def get_geo_actors(
    min_influence: float = Query(0, ge=0, le=1),
    category: str | None = None,
    limit: int = Query(200, ge=1, le=1000),
    engine=Depends(get_db_engine),
    _=Depends(require_auth),
):
    """Get actors with geographic coordinates for map scatter plot."""
    actors: list[dict[str, Any]] = []

    with engine.connect() as conn:
        # influence_score is stored on two scales: almost every row is 0-1, but
        # one import (2026-07-12) wrote tier defaults as percents (35-95). The
        # map ranks, filters and shows one 0-1 value, influence_01:
        #   - 0 <= score <= 1: the score itself;
        #   - 1 < score < Infinity: score / 100, at most 1.
        # NULL, NaN, +/-Infinity and negative scores are not returned (the old
        # predicate already dropped NULL and, at min_influence > 0, negatives).
        # PostgreSQL sorts NaN above Infinity, so "< 'Infinity'" drops both.
        #
        # Only actors the map can place count toward LIMIT (_ACTORS_SQL);
        # otherwise the top rows are mostly unplaceable and the map shows a
        # handful. Placeable 0-1 rows are sparse (about 5,300 of 2 million at
        # 0.3 on 2026-12-11), so a filtered walk of the whole 0-1 range is
        # slow. Instead the percent rows go first: they are few and almost
        # all placeable. If they fill LIMIT, the lowest of them is a floor
        # no 0-1 row below can beat, and the 0-1 branch only walks
        # idx_actors_influence down to that floor. The answer is the same
        # top LIMIT by influence_01 either way.
        # Decimal, not float: 0.55 * 100.0 is 55.00000000000001, which would
        # drop a stored NUMERIC 55 at the exact threshold while 0.55 passes.
        threshold = Decimal(str(min_influence))
        params: dict[str, Any] = {
            "min_inf": threshold,
            "min_pct": threshold * 100,
            "cat": category or None,
            "lim": limit,
            **_locatable_params(),
        }

        rows = conn.execute(text(_ACTORS_SQL).bindparams(**params)).mappings().all()

        for r in rows:
            geo = _extract_geo(r.get("metadata"), r.get("name", ""))
            if geo:
                actors.append({
                    "id": r["id"],
                    "name": r["name"],
                    "lat": geo["lat"],
                    "lng": geo["lng"],
                    "category": r.get("category"),
                    "tier": r.get("tier"),
                    "influence": float(r["influence_01"]),
                    "net_worth": r.get("net_worth_estimate"),
                })

    return {"actors": actors, "count": len(actors)}


@router.get("/signals/density")
def get_signal_density(
    days: int = Query(30, ge=1, le=365),
    engine=Depends(get_db_engine),
    _=Depends(require_auth),
):
    """Get signal density by geographic region for heatmap."""
    density: list[dict[str, Any]] = []

    with engine.connect() as conn:
        # Group signals by actor -> look up actor jurisdiction
        rows = conn.execute(
            text("""
                SELECT sd.actor, COUNT(*) as signal_count,
                       a.metadata, a.category
                FROM signal_data sd
                LEFT JOIN actors a ON LOWER(a.name) = LOWER(sd.actor)
                WHERE sd.signal_date >= NOW() - MAKE_INTERVAL(days => :days)
                AND sd.actor IS NOT NULL
                GROUP BY sd.actor, a.metadata, a.category
                HAVING COUNT(*) >= 2
                ORDER BY signal_count DESC
                LIMIT 500
            """).bindparams(days=days),
        ).mappings().all()

        for r in rows:
            geo = _extract_geo(r.get("metadata"), r.get("actor", ""))
            if geo:
                density.append({
                    "lat": geo["lat"],
                    "lng": geo["lng"],
                    "weight": r["signal_count"],
                    "actor": r.get("actor"),
                    "category": r.get("category"),
                })

    return {"density": density, "count": len(density)}
