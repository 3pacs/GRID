"""Fail-closed identity of the SEC data behind stored financial reports.

Two identities, one rule: a report is served only while the SEC data it was
computed from is still the current data.

* **Global** (``get_financial_generation(conn)``): every company's snapshot and
  TTM state. Caches of cross-company results use it.
* **Scoped** (``get_financial_generation(conn, actor_ids)``): the snapshots of
  one named set of companies. The divergence and sector-health lists use it, one
  scope per sector, because their scores rank a company against its sector. A
  change in one sector hides that sector's rows and no others.

Neither is a version of market prices or nonfinancial source tables. No
engine/default database discovery occurs here. Observation and compute
timestamps do not change either.
"""
from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable
from typing import Any

from sqlalchemy import text

#: Lists whose builds are recorded per sector.
DIVERGENCE_LIST = "fundamental_divergence"
SECTOR_HEALTH_LIST = "sector_health_snapshots"

_GENERATION_SQL = text("SELECT generation FROM sec_financial_generation")
_SCOPE_GENERATION_SQL = text("SELECT sec_scope_generation(CAST(:ids AS TEXT[]))")


def _verified_digest(value: Any) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{32}", value) is None:
        raise RuntimeError("Financial source generation is unavailable")
    return value


def scope_actors(tickers: Iterable[str]) -> list[str]:
    """The company ids of a scope: lower case (as stored), unique and sorted."""
    return sorted({t.strip().lower() for t in tickers if t and t.strip()})


def scope_id(actor_ids: Iterable[str]) -> str:
    """Content name of a scope. The same companies always give the same name."""
    return hashlib.md5("\n".join(scope_actors(actor_ids)).encode(), usedforsecurity=False).hexdigest()


def get_financial_generation(conn: Any, actor_ids: Iterable[str] | None = None) -> str:
    """Return a verified current financial generation; never invent a fallback.

    With ``actor_ids``, only those companies' snapshots count.
    """
    if actor_ids is None:
        return _verified_digest(conn.execute(_GENERATION_SQL).scalar_one())
    return _verified_digest(
        conn.execute(_SCOPE_GENERATION_SQL, {"ids": scope_actors(actor_ids)}).scalar_one())


def verified_financial_actors(conn: Any, tickers: Iterable[str]) -> set[str]:
    """Upper-case tickers, out of ``tickers``, that have a verified SEC snapshot.

    ``capital_flows_current`` still serves unmarked rows from before the period
    check for a company that never had a snapshot. No generation covers those
    rows, so a source-bound report must leave such a company out (GRID #1959).
    """
    rows = conn.execute(
        text("SELECT actor_id FROM sec_financial_snapshot_heads WHERE actor_id = ANY(:ids)"),
        {"ids": scope_actors(tickers)},
    ).fetchall()
    return {row[0].upper() for row in rows}


def register_scope(conn: Any, actor_ids: Iterable[str]) -> str:
    """Store a scope's company list once and return its id."""
    ids = scope_actors(actor_ids)
    sid = scope_id(ids)
    conn.execute(
        text("INSERT INTO sec_financial_scopes (scope_id, actor_ids) "
             "VALUES (:sid, CAST(:ids AS TEXT[])) ON CONFLICT (scope_id) DO NOTHING"),
        {"sid": sid, "ids": ids},
    )
    return sid


def record_list_build(
    conn: Any, list_name: str, sector: str, sid: str, generation: str, rows_served: int,
) -> None:
    """Add one finished sector build. Call it in the transaction that wrote the rows."""
    conn.execute(
        text("INSERT INTO sec_financial_list_builds "
             "(list_name, sector, scope_id, sec_generation, rows_served) "
             "VALUES (:list, :sector, :sid, :generation, :n)"),
        {"list": list_name, "sector": sector, "sid": sid,
         "generation": generation, "n": rows_served},
    )


def list_build_state(conn: Any, list_name: str) -> dict[str, dict[str, Any]]:
    """Per sector: its latest build, and whether the sources are still the same."""
    rows = conn.execute(
        text("""
            WITH latest AS (
                SELECT DISTINCT ON (sector) sector, scope_id, sec_generation, rows_served, built_at
                FROM sec_financial_list_builds
                WHERE list_name = :list
                ORDER BY sector, id DESC
            )
            SELECT l.sector, l.scope_id, l.rows_served, l.built_at,
                   l.sec_generation = g.generation AS current
            FROM latest l JOIN sec_financial_scope_generation g ON g.scope_id = l.scope_id
        """),
        {"list": list_name},
    ).fetchall()
    return {r[0]: {"scope_id": r[1], "rows_served": r[2], "built_at": r[3], "current": bool(r[4])}
            for r in rows}
