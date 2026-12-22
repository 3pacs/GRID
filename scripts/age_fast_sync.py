"""Fast AGE sync — individual MERGE per actor, then connections."""

from __future__ import annotations

import sys
import time
from collections.abc import Mapping
from typing import Any

sys.path.insert(0, ".")
from loguru import logger as log
from sqlalchemy import text
from db import get_engine
from store.graph import MERGE_ACTOR, MERGE_CONNECTION, execute_cypher, prepare_cypher


def _actor_params(r: Mapping[str, Any]) -> dict[str, Any]:
    """The ``MERGE_ACTOR`` values for one actors row."""
    return {
        "actor_id": str(r["id"]),
        "name": r["name"] or "",
        "tier": r["tier"] or "unknown",
        "category": r["category"] or "unknown",
        "title": r["title"],
        "influence_score": float(r["inf"] or 0),
        "trust_score": float(r["trust"] or 0.5),
        "credibility": r["cred"],
    }


def _connection_params(r: Mapping[str, Any]) -> dict[str, Any]:
    """The ``MERGE_CONNECTION`` values for one actor_connections row."""
    return {
        "actor_a": str(r["actor_a"]),
        "actor_b": str(r["actor_b"]),
        "relationship": r["relationship"] or "CONNECTS",
        "strength": float(r["strength"] or 0.5),
    }


def sync():
    engine = get_engine()

    # ── Actors ──────────────────────────────────────────────────
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT id, name, tier, category, COALESCE(title, '') as title, "
            "COALESCE(influence_score, 0) as inf, "
            "COALESCE(trust_score, 0.5) as trust, "
            "COALESCE(credibility, 'inferred') as cred "
            "FROM actors ORDER BY influence_score DESC NULLS LAST LIMIT 10000"
        )).fetchall()

    log.info("Syncing {n} actors to AGE...", n=len(rows))
    t0 = time.time()
    synced = 0
    errors = 0

    for row in rows:
        r = dict(row._mapping)
        try:
            with engine.begin() as conn:
                prepare_cypher(conn, MERGE_ACTOR)
                execute_cypher(conn, _actor_params(r))
            synced += 1
        except Exception as exc:
            errors += 1
            if errors <= 5:
                log.warning("Actor {id} failed: {e}", id=r["id"], e=str(exc)[:100])

        if synced % 1000 == 0 and synced > 0:
            elapsed = time.time() - t0
            log.info("  Actors: {n}/{t} ({r:.0f}/s, {e} errors)",
                     n=synced, t=len(rows), r=synced / elapsed, e=errors)

    elapsed = time.time() - t0
    log.info("Actors done: {n} synced in {t:.1f}s ({e} errors)",
             n=synced, t=elapsed, e=errors)

    # ── Connections ─────────────────────────────────────────────
    with engine.connect() as conn:
        conn_rows = conn.execute(text(
            "SELECT actor_a, actor_b, relationship, COALESCE(strength, 0.5) as strength "
            "FROM actor_connections LIMIT 50000"
        )).fetchall()

    log.info("Syncing {n} connections to AGE...", n=len(conn_rows))
    t1 = time.time()
    c_synced = 0
    c_errors = 0

    for row in conn_rows:
        r = dict(row._mapping)
        try:
            with engine.begin() as conn:
                prepare_cypher(conn, MERGE_CONNECTION)
                execute_cypher(conn, _connection_params(r))
            c_synced += 1
        except Exception as exc:
            c_errors += 1
            if c_errors <= 5:
                log.warning("Connection {a}->{b} failed: {e}",
                            a=r["actor_a"], b=r["actor_b"], e=str(exc)[:100])

        if c_synced % 5000 == 0 and c_synced > 0:
            elapsed = time.time() - t1
            log.info("  Connections: {n}/{t} ({r:.0f}/s, {e} errors)",
                     n=c_synced, t=len(conn_rows), r=c_synced / elapsed, e=c_errors)

    elapsed = time.time() - t1
    log.info("Connections done: {n} synced in {t:.1f}s ({e} errors)",
             n=c_synced, t=elapsed, e=c_errors)

    # ── Verify ──────────────────────────────────────────────────
    with engine.connect() as conn:
        conn.execute(text("SET search_path = ag_catalog, public"))
        actors = conn.execute(text(
            "SELECT * FROM cypher('grid_graph', $$ MATCH (a:Actor) RETURN count(a) $$) AS (cnt agtype)"
        )).fetchone()
        edges = conn.execute(text(
            "SELECT * FROM cypher('grid_graph', $$ MATCH ()-[r:CONNECTS]->() RETURN count(r) $$) AS (cnt agtype)"
        )).fetchone()
    log.info("AGE graph: {a} actors, {e} connections", a=actors[0], e=edges[0])


if __name__ == "__main__":
    sync()
