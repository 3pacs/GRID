"""Rebuild the divergence and sector-health lists soon after new SEC filings.

Both lists hide a sector's rows once any of its companies has new SEC data
(``store/financial_generation.py``). The nightly jobs were the only thing that
brought them back, so a filing at 03:00 hid rows for most of a day (GRID #1990).
Hermes calls :func:`refresh_stale_lists` every cycle: it compares each sector's
latest recorded build with the current data and rebuilds only what moved. When
nothing moved it costs a few short reads.
"""
from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime
from typing import Any

from loguru import logger as log
from sqlalchemy.engine import Engine

from store.financial_generation import (
    DIVERGENCE_LIST,
    SECTOR_HEALTH_LIST,
    list_build_state,
    scope_id,
)


#: A sector whose newest day is further behind the list's newest day is not served.
MAX_EDITION_LAG_DAYS = 1


def expected_scopes(list_name: str) -> dict[str, str]:
    """{sector: scope id} under today's sector map.

    Every reader passes these to its query. A sector map that changed since the
    last build then hides the old rows at once, before any rebuild.
    """
    if list_name == DIVERGENCE_LIST:
        from intelligence.fundamental_divergence import _sector_members

        return {s: scope_id(t) for s, t in _sector_members().items()}
    if list_name == SECTOR_HEALTH_LIST:
        from analysis.sector_map import SECTOR_MAP
        from intelligence.sector_health import _sector_tickers

        return {s: scope_id(_sector_tickers(s)) for s in SECTOR_MAP}
    raise ValueError(f"Unknown list {list_name!r}")


def list_status(conn: Any, list_name: str) -> dict[str, Any]:
    """How much of a list is served, and which sectors wait for a rebuild.

    ``status`` is ``current`` (every sector), ``partial`` or ``withheld``
    (none). An empty list is a real "nothing qualified" only when ``current``.
    ``rows_total`` counts the rows that the served sectors' builds stored, over
    all classifications. A sector counts as served by the same rule that the
    readers use: current SEC data, today's companies, and not too far behind.
    """
    expected = expected_scopes(list_name)
    built = {s: b for s, b in list_build_state(conn, list_name).items()
             if s in expected and b["current"] and b["scope_id"] == expected[s]}
    newest = max((b["as_of"] for b in built.values()), default=None)
    served = {s: b for s, b in built.items()
              if (newest - b["as_of"]).days <= MAX_EDITION_LAG_DAYS}
    waiting = sorted(set(expected) - set(served))
    status = "current" if not waiting else "partial" if served else "withheld"
    return {
        "status": status,
        "sectors_total": len(expected),
        "sectors_waiting": waiting,
        "rows_total": sum(b["rows_served"] for b in served.values()),
        "newest_as_of": newest.isoformat() if newest else None,
        "oldest_as_of": min(b["as_of"] for b in served.values()).isoformat() if served else None,
        "reason": None if not waiting else
        "SEC data or the sector's companies changed after the last build; rebuild pending",
    }


def refresh_stale_lists(
    engine: Engine,
    *,
    as_of: date,
    snapshot_date: date,
    computed_at: datetime,
    should_continue: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Rebuild every sector whose SEC data moved since its last build.

    One list failing does not stop the other. ``failed`` is True only for a real
    error; data that moved again mid-build is left for the next cycle.
    """
    from intelligence import fundamental_divergence as fd
    from intelligence import sector_health as sh

    with engine.connect() as conn:
        waiting = {
            name: list_status(conn, name)["sectors_waiting"]
            for name in (DIVERGENCE_LIST, SECTOR_HEALTH_LIST)
        }
    out: dict[str, Any] = {"failed": False}
    builders: dict[str, Callable[[list[str]], dict[str, Any]]] = {
        DIVERGENCE_LIST: lambda s: fd.snapshot_all(
            engine, as_of=as_of, sectors=s, should_continue=should_continue),
        SECTOR_HEALTH_LIST: lambda s: sh.snapshot_all_sectors(
            engine, snapshot_date=snapshot_date, computed_at=computed_at,
            should_continue=should_continue, sectors=s),
    }
    for name, sectors in waiting.items():
        if not sectors:
            continue
        if should_continue is not None and not should_continue():
            break
        entry: dict[str, Any] = {"sectors": sectors}
        try:
            summary = builders[name](sectors)
            entry["written"] = summary.get("written", summary.get("snapshots_written"))
            entry["status"] = "stopped" if summary.get("aborted_stale") else "rebuilt"
        except (fd.FinancialGenerationRetry, sh.FinancialGenerationRetry) as exc:
            entry.update(status="sources_moved", detail=str(exc))
        except Exception as exc:
            entry.update(status="failed", detail=str(exc))
        if entry["status"] == "rebuilt":
            # A builder that logs and skips a failed write returns normally, so
            # judge by what was recorded, not by the lack of an exception.
            with engine.connect() as conn:
                left = set(list_status(conn, name)["sectors_waiting"]) & set(sectors)
            if left:
                entry.update(status="failed", detail=f"no finished build for {sorted(left)}")
        if entry["status"] == "stopped":
            entry["detail"] = "a newer attempt took over or the time was up"
        out["failed"] = out["failed"] or entry["status"] == "failed"
        level = log.warning if entry["status"] == "failed" else log.info
        level("financial_list_refresh: {n} {st} for {k} sector(s) {d}",
              n=name, st=entry["status"], k=len(sectors), d=entry.get("detail", ""))
        out[name] = entry
    return out
