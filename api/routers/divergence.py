"""Fundamental-vs-price divergence endpoints.

Thin FastAPI wrapper around the ``fundamental_divergence`` table. All
computation lives in ``intelligence.fundamental_divergence`` — this
router only reads pre-computed rows.

    GET /api/v1/divergence/{classification}?limit=20
    GET /api/v1/actors/{id}/divergence
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from loguru import logger as log
from sqlalchemy import text

from api.auth import require_auth
from api.dependencies import get_db_engine
from intelligence.financial_list_refresh import MAX_EDITION_LAG_DAYS, expected_scopes, list_status
from store.financial_generation import DIVERGENCE_LIST, latest_list_build
from utils.ttl_cache import TTLCache
from utils.financial_cache import FinancialCacheUnavailable, get_cached_financial

router = APIRouter(prefix="/api/v1", tags=["divergence"])

_CACHE: TTLCache = TTLCache(ttl=300.0, max_size=64)

_VALID_CLASSIFICATIONS: frozenset[str] = frozenset(
    {"long_candidate", "short_candidate", "aligned"}
)


def _table_exists(conn: Any, name: str) -> bool:
    try:
        row = conn.execute(
            text("SELECT to_regclass(:n)").bindparams(n=name)
        ).fetchone()
        return bool(row and row[0])
    except Exception:
        return False


def _row_to_dict(row: Any) -> dict[str, Any]:
    return {
        "ticker": row[0],
        "as_of": row[1].isoformat() if row[1] else None,
        "sector": row[2],
        "fundamental_score": float(row[3]) if row[3] is not None else None,
        "price_score": float(row[4]) if row[4] is not None else None,
        "divergence": float(row[5]) if row[5] is not None else None,
        "classification": row[6],
        "narrative": row[7],
    }


def _read_divergence_list(
    classification: str,
    limit: int = Query(20, ge=1, le=200),
    engine: Any = None,
) -> dict[str, Any]:
    """Return the top-N rows of one classification, newest snapshot,
    ranked by absolute divergence (largest first)."""
    if classification not in _VALID_CLASSIFICATIONS:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Invalid classification {classification!r}. Must be one of: "
                f"{sorted(_VALID_CLASSIFICATIONS)}"
            ),
        )

    try:
        with engine.connect() as conn:
            if not _table_exists(conn, "public.fundamental_divergence_current"):
                payload = {
                    "classification": classification,
                    "rows": [],
                    "count": 0,
                    "provenance": {
                        "source": "fallback",
                        "generated_at": datetime.now(timezone.utc).isoformat(),
                        "reason": "table_missing",
                    },
                }
                return payload

            # The view holds each sector's newest build only. Sectors are rebuilt
            # one by one, so their days can differ by MAX_EDITION_LAG_DAYS. The
            # newest day comes from the builds, because a build can have no rows.
            scopes = list(expected_scopes(DIVERGENCE_LIST).values())
            rows = conn.execute(
                text(
                    """
                    SELECT d.ticker, d.as_of, d.sector, d.fundamental_score,
                           d.price_score, d.divergence, d.classification, d.narrative
                    FROM fundamental_divergence_current d
                    WHERE d.classification = :c
                      AND d.sec_scope_id = ANY(:scopes)
                      AND d.as_of >= (SELECT MAX(as_of) FROM sec_financial_list_editions
                                      WHERE list_name = :list AND newest AND current
                                        AND scope_id = ANY(:scopes)) - CAST(:lag AS INTEGER)
                    ORDER BY ABS(d.divergence) DESC, d.ticker
                    LIMIT :lim
                    """
                ).bindparams(c=classification, lim=limit, lag=MAX_EDITION_LAG_DAYS, list=DIVERGENCE_LIST,
                             scopes=scopes)
            ).fetchall()
            coverage = list_status(conn, DIVERGENCE_LIST)
    except Exception as exc:
        log.warning(
            "divergence list endpoint failed for {c}: {e}",
            c=classification, e=str(exc),
        )
        raise HTTPException(
            status_code=500, detail="Failed to fetch divergence rows",
        ) from exc

    items = [_row_to_dict(r) for r in rows]
    payload: dict[str, Any] = {
        "classification": classification,
        "rows": items,
        "count": len(items),
        # An empty list means "nothing qualified" only when this is "current".
        "coverage": coverage,
        "provenance": {
            "source": "db",
            "generated_at": datetime.now(timezone.utc).isoformat(),
        },
    }
    return payload


def _read_actor_divergence(
    actor_id: str,
    engine: Any = None,
) -> dict[str, Any]:
    """Return the latest divergence row for one ticker/actor."""
    # Case-insensitive lookup — seed stores lowercase, map uses upper.
    variants = list({actor_id, actor_id.upper(), actor_id.lower()})

    try:
        with engine.connect() as conn:
            if not _table_exists(conn, "public.fundamental_divergence_current"):
                raise HTTPException(
                    status_code=404,
                    detail="fundamental_divergence table not available",
                )
            row = conn.execute(
                text(
                    """
                    SELECT ticker, as_of, sector, fundamental_score,
                           price_score, divergence, classification, narrative
                    FROM fundamental_divergence_current
                    WHERE ticker = ANY(:ids)
                      AND sec_scope_id = ANY(:scopes)
                      AND as_of >= (SELECT MAX(as_of) FROM sec_financial_list_editions
                                    WHERE list_name = :list AND newest AND current
                                      AND scope_id = ANY(:scopes)) - CAST(:lag AS INTEGER)
                    ORDER BY as_of DESC
                    LIMIT 1
                    """
                ).bindparams(ids=variants, lag=MAX_EDITION_LAG_DAYS, list=DIVERGENCE_LIST,
                             scopes=list(expected_scopes(DIVERGENCE_LIST).values()))
            ).fetchone()
    except HTTPException:
        raise
    except Exception as exc:
        log.warning(
            "divergence actor endpoint failed for {a}: {e}",
            a=actor_id, e=str(exc),
        )
        raise HTTPException(
            status_code=500, detail="Failed to fetch divergence row",
        ) from exc

    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"No divergence row found for {actor_id!r}",
        )

    payload: dict[str, Any] = {
        "actor": _row_to_dict(row),
        "provenance": {
            "source": "db",
            "generated_at": datetime.now(timezone.utc).isoformat(),
        },
    }
    return payload



def _list_version(engine: Any) -> int:
    """The last finished build, so that a cached answer ends with its build."""
    try:
        with engine.connect() as conn:
            return latest_list_build(conn, DIVERGENCE_LIST)
    except Exception as exc:
        raise FinancialCacheUnavailable("Divergence build unavailable") from exc


@router.get("/divergence/{classification}")
def list_divergence(classification: str, limit: int = Query(20, ge=1, le=200),
                    _token: str = Depends(require_auth)) -> dict[str, Any]:
    if classification not in _VALID_CLASSIFICATIONS:
        raise HTTPException(status_code=400, detail=f"Invalid classification {classification!r}")
    engine = get_db_engine()
    try:
        return get_cached_financial(_CACHE, f"list|{_list_version(engine)}|{classification}|{limit}", engine,
            lambda: _read_divergence_list(classification, limit, engine),
            # A list that waits for a rebuild must not outlive the rebuild.
            cache_if=lambda result: result.get('provenance', {}).get('source') == 'db'
            and result.get('coverage', {}).get('status') == 'current')
    except FinancialCacheUnavailable as exc:
        raise HTTPException(status_code=503, detail="Current financial source unavailable") from exc


@router.get("/actors/{actor_id}/divergence")
def get_actor_divergence(actor_id: str, _token: str = Depends(require_auth)) -> dict[str, Any]:
    engine = get_db_engine()
    try:
        return get_cached_financial(_CACHE, f"actor|{_list_version(engine)}|{actor_id}", engine,
            lambda: _read_actor_divergence(actor_id, engine))
    except FinancialCacheUnavailable as exc:
        raise HTTPException(status_code=503, detail="Current financial source unavailable") from exc
