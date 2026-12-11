"""Geo-spatial data endpoints for flow visualization."""

from __future__ import annotations

import bisect
import json
import math
from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Depends, Query
from loguru import logger as log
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
# does not, checked in this order. /actors prefilters on these in SQL too
# (_PREFILTER, via _locatable_params), so the two cannot drift apart.
NAME_HINTS: tuple[tuple[tuple[str, ...], str], ...] = (
    (("federal reserve", "fed ", "treasury", "sec ", "congress"), "US"),
    (("bank of england", "boe", "ftse"), "UK"),
    (("bank of japan", "boj", "nikkei"), "JP"),
    (("pboc", "china", "shanghai"), "CN"),
    (("ecb", "european central"), "DE"),
)

# /actors reads each influence scale in rank order from a streamed cursor and
# keeps the rows _extract_geo places, stopping once the answer is settled (see
# get_geo_actors). The SQL prefilter only keeps the read off the ~2 million
# 0-1 rows that cannot be placed; it is a superset of what _extract_geo
# places, never the final word:
#   - metadata that is a JSON string (_extract_geo decodes it);
#   - an object with both "lat" and "lng" keys, whatever their values;
#   - any one of jurisdiction / country / headquarters_country whose first two
#     letters are a FINANCIAL_CENTERS key. _extract_geo uses the first truthy
#     key, so testing each key on its own also keeps a row whose earlier key
#     is null, false, 0 or "";
#   - a NAME_HINTS fragment in the lower-cased name.
# A row the prefilter keeps but _extract_geo cannot place (a bad, non-finite
# or out-of-range coordinate, an earlier unknown country, junk in an encoded
# string) is skipped and does not take a slot. Both queries are literals (no string building), with the
# prefilter written out in each. Ordering by score alone lets the index scan
# stop as soon as the cursor stops; LIMIT :max_scan bounds the work and keeps
# the planner on that index (an id tiebreak made PostgreSQL read every row of
# a tied score, and most 0-1 rows share a few values).
_PCT_SQL = """
    SELECT id, name, category, tier, net_worth_estimate, metadata, influence_score,
           LEAST(influence_score / 100.0, 1) AS influence_01
    FROM actors
    WHERE influence_score > 1 AND influence_score < 'Infinity'
      AND influence_score >= :min_pct
      AND (:cat IS NULL OR category = :cat)
      AND (jsonb_typeof(metadata) = 'string'
           OR (jsonb_typeof(metadata) = 'object' AND metadata ?& ARRAY['lat', 'lng'])
           OR upper(left(metadata->>'jurisdiction', 2)) = ANY(:center_codes)
           OR upper(left(metadata->>'country', 2)) = ANY(:center_codes)
           OR upper(left(metadata->>'headquarters_country', 2)) = ANY(:center_codes)
           OR lower(name) LIKE ANY(:name_like))
    ORDER BY influence_score DESC
    LIMIT :max_scan
"""

_FRAC_SQL = """
    SELECT id, name, category, tier, net_worth_estimate, metadata, influence_score,
           influence_score AS influence_01
    FROM actors
    WHERE influence_score <= 1 AND influence_score >= :min_inf
      AND influence_score > :above
      AND (:cat IS NULL OR category = :cat)
      AND (jsonb_typeof(metadata) = 'string'
           OR (jsonb_typeof(metadata) = 'object' AND metadata ?& ARRAY['lat', 'lng'])
           OR upper(left(metadata->>'jurisdiction', 2)) = ANY(:center_codes)
           OR upper(left(metadata->>'country', 2)) = ANY(:center_codes)
           OR upper(left(metadata->>'headquarters_country', 2)) = ANY(:center_codes)
           OR lower(name) LIKE ANY(:name_like))
    ORDER BY influence_score DESC
    LIMIT :max_scan
"""

# Most candidate rows one query may return (a stop cuts the answer where the
# read ended and sets "truncated", see get_geo_actors), and rows per cursor
# fetch: small, since every extra 0-1 row fetched means more index read.
_MAX_SCAN = 20_000
_FETCH = 50


def _locatable_params() -> dict[str, list[str]]:
    """Binds for the prefilter, from FINANCIAL_CENTERS and NAME_HINTS."""
    fragments = [x for patterns, _ in NAME_HINTS for x in patterns]
    return {
        "center_codes": list(FINANCIAL_CENTERS),
        "name_like": [f"%{x}%" for x in fragments],
    }


def _rank(row: Any) -> tuple[Any, Any]:
    """Map order: influence_01, then the stored score, both descending.

    Within one scale this is the queries' ORDER BY; across scales a
    percent row beats a 0-1 row at the same influence_01, as before. Rows
    with the same stored score tie; at the last slot either may be shown.
    """
    return (row["influence_01"], row["influence_score"])


def _walk_placed(
    conn: Any,
    sql: str,
    params: dict[str, Any],
    limit: int,
    ahead: list[tuple[Any, Any]],
) -> tuple[list[tuple[Any, dict[str, float]]], tuple[Any, Any] | None]:
    """Rows _extract_geo places from one branch, in rank order, until settled.

    `ahead` holds the ascending ranks of rows already placed from the other
    branch. The read stops once the rows it placed plus those of `ahead`
    that outrank the last one fill `limit`: nothing further down can get in.
    Returns (placed rows with their geo, frontier). The frontier is the rank
    of the last row read when the query ran out at _MAX_SCAN rows, else None:
    no row of the branch left unread ranks above it.
    """
    placed: list[tuple[Any, dict[str, float]]] = []
    stmt = text(sql).bindparams(**params, max_scan=_MAX_SCAN)
    result = conn.execute(stmt.execution_options(stream_results=True, yield_per=_FETCH))
    try:
        read = 0
        last = None
        for r in result.mappings():
            read += 1
            last = r
            geo = _extract_geo(r.get("metadata"), r.get("name", ""))
            if geo:
                placed.append((r, geo))
                outranked_by = len(ahead) - bisect.bisect_right(ahead, _rank(r))
                if len(placed) + outranked_by >= limit:
                    return placed, None
        if read >= _MAX_SCAN and last is not None:
            return placed, _rank(last)
        return placed, None
    finally:
        result.close()


def _coordinate(value: Any, bound: float) -> float | None:
    """A finite number in [-bound, bound], or None.

    Accepts an int, float or numeric string (0 included); rejects booleans,
    "NaN", "Infinity" and anything out of range, which would otherwise put an
    actor off the map or break strict JSON.
    """
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    if not math.isfinite(number) or not -bound <= number <= bound:
        return None
    return number


def _extract_geo(metadata: Any, name: str) -> dict[str, float] | None:
    """Extract geographic coordinates from actor metadata or infer from name/jurisdiction."""
    if metadata:
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except (json.JSONDecodeError, TypeError):
                metadata = {}

        if isinstance(metadata, dict):
            # Direct coordinates, only when both are real map positions;
            # otherwise fall through to the country and name inference.
            lat = _coordinate(metadata.get("lat"), 90)
            lng = _coordinate(metadata.get("lng"), 180)
            if lat is not None and lng is not None:
                return {"lat": lat, "lng": lng}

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
    # influence_score is stored on two scales: almost every row is 0-1, but
    # one import (2026-07-12) wrote tier defaults as percents (35-95). The
    # map ranks, filters and shows one 0-1 value, influence_01:
    #   - 0 <= score <= 1: the score itself;
    #   - 1 < score < Infinity: score / 100, at most 1.
    # NULL, NaN, +/-Infinity and negative scores are not returned. PostgreSQL
    # sorts NaN above Infinity, so "< 'Infinity'" drops both.
    #
    # The answer is the top `limit` actors _extract_geo places, by _rank. Only
    # a placed actor takes a slot. Placeable 0-1 rows are sparse (about 5,300
    # of 2 million at 0.3 on 2026-12-11), so the percent rows go first: they
    # are few and almost all placeable. If `limit` of them are placed, the
    # lowest sets a floor the 0-1 read stays above, since a 0-1 row at or below
    # it ranks under every one of them; the 0-1 read also stops as soon as the
    # rows above it fill `limit`.
    # Decimal, not float: 0.55 * 100.0 is 55.00000000000001, which would
    # drop a stored NUMERIC 55 at the exact threshold while 0.55 passes.
    threshold = Decimal(str(min_influence))
    common: dict[str, Any] = {"cat": category or None, **_locatable_params()}

    with engine.connect() as conn:
        pct, pct_stop = _walk_placed(
            conn, _PCT_SQL, {**common, "min_pct": threshold * 100}, limit, []
        )
        if len(pct) >= limit:
            above = pct[-1][0]["influence_01"]
        elif pct_stop is not None:
            above = pct_stop[0]
        else:
            above = Decimal(-1)
        frac, frac_stop = _walk_placed(
            conn,
            _FRAC_SQL,
            {**common, "min_inf": threshold, "above": above},
            limit,
            sorted(_rank(r) for r, _ in pct),
        )

    ranked = sorted(pct + frac, key=lambda p: _rank(p[0]), reverse=True)
    stops = [s for s in (pct_stop, frac_stop) if s is not None]
    if stops:
        # A query ran out early: anything below where it stopped could be
        # outranked by a row it never returned, so the answer ends there.
        cut = max(stops)
        ranked = [p for p in ranked if _rank(p[0]) >= cut]
        log.warning(
            "geo/actors: read stopped at {} rows (min_influence={}, category={}, limit={})",
            _MAX_SCAN, min_influence, category, limit,
        )

    actors = [
        {
            "id": r["id"],
            "name": r["name"],
            "lat": geo["lat"],
            "lng": geo["lng"],
            "category": r.get("category"),
            "tier": r.get("tier"),
            "influence": float(r["influence_01"]),
            "net_worth": r.get("net_worth_estimate"),
        }
        for r, geo in ranked[:limit]
    ]
    return {"actors": actors, "count": len(actors), "truncated": bool(stops)}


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
