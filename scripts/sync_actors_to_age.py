"""Sync actors and connections from relational tables into Apache AGE graph.

Usage:
    python scripts/sync_actors_to_age.py [--limit N] [--batch-size N]

This creates Actor vertices from the `actors` table and CONNECTS edges
from the `actor_connections` table in the grid_graph.

Safe to re-run — uses MERGE (upsert) semantics.
"""

from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Mapping
from typing import Any

from loguru import logger as log
from sqlalchemy import text

sys.path.insert(0, ".")
from db import get_engine
from store.graph import MERGE_ACTOR, MERGE_CONNECTION, execute_cypher, prepare_cypher


def _actor_params(r: Mapping[str, Any]) -> dict[str, Any]:
    """The ``MERGE_ACTOR`` values for one actors row."""
    return {
        "actor_id": str(r["id"]),
        "name": r["name"] or "",
        "tier": r["tier"] or "unknown",
        "category": r["category"] or "unknown",
        "title": r.get("title") or "",
        "influence_score": float(r.get("influence_score") or 0),
        "trust_score": float(r.get("trust_score") or 0.5),
        "credibility": r.get("credibility") or "inferred",
    }


def _connection_params(r: Mapping[str, Any]) -> dict[str, Any]:
    """The ``MERGE_CONNECTION`` values for one actor_connections row."""
    return {
        "actor_a": str(r["actor_a"]),
        "actor_b": str(r["actor_b"]),
        "relationship": r["relationship"] or "CONNECTS",
        "strength": float(r.get("strength") or 0.5),
    }


def sync_actors(engine, limit: int | None = None, batch_size: int = 500) -> int:
    """Load actors into AGE Actor vertices."""
    log.info("Syncing actors to AGE graph...")

    with engine.connect() as conn:
        q = "SELECT id, name, tier, category, title, influence_score, trust_score, motivation_model, credibility FROM actors ORDER BY influence_score DESC"
        if limit:
            q += f" LIMIT {limit}"
        rows = conn.execute(text(q)).fetchall()

    total = len(rows)
    log.info("Found {n} actors to sync", n=total)
    synced = 0

    for i in range(0, total, batch_size):
        batch = rows[i : i + batch_size]
        try:
            with engine.begin() as conn:
                prepare_cypher(conn, MERGE_ACTOR)
                for row in batch:
                    execute_cypher(conn, _actor_params(row._mapping))
            synced += len(batch)
            if synced % 5000 == 0 or synced == total:
                log.info("Actors synced: {n}/{total}", n=synced, total=total)
        except Exception as exc:
            log.warning("Batch failed at offset {i}: {e}", i=i, e=str(exc))
            # Try individual inserts for failed batch
            for row in batch:
                try:
                    with engine.begin() as conn:
                        conn.execute(text("LOAD 'age'"))
                        prepare_cypher(conn, MERGE_ACTOR)
                        execute_cypher(conn, _actor_params(row._mapping))
                    synced += 1
                except Exception:
                    pass

    log.info("Actor sync complete: {n} synced", n=synced)
    return synced


def sync_connections(engine, limit: int | None = None, batch_size: int = 200) -> int:
    """Load connections into AGE edges."""
    log.info("Syncing connections to AGE graph...")

    with engine.connect() as conn:
        q = "SELECT actor_a, actor_b, relationship, strength FROM actor_connections ORDER BY id"
        if limit:
            q += f" LIMIT {limit}"
        rows = conn.execute(text(q)).fetchall()

    total = len(rows)
    log.info("Found {n} connections to sync", n=total)
    synced = 0

    for i in range(0, total, batch_size):
        batch = rows[i : i + batch_size]
        try:
            with engine.begin() as conn:
                prepare_cypher(conn, MERGE_CONNECTION)
                for row in batch:
                    execute_cypher(conn, _connection_params(row._mapping))
            synced += len(batch)
            if synced % 10000 == 0 or synced == total:
                log.info("Connections synced: {n}/{total}", n=synced, total=total)
        except Exception as exc:
            log.warning("Connection batch failed at {i}: {e}", i=i, e=str(exc))

    log.info("Connection sync complete: {n} synced", n=synced)
    return synced


def main():
    parser = argparse.ArgumentParser(description="Sync actors to AGE graph")
    parser.add_argument("--limit", type=int, default=None, help="Limit actors to sync")
    parser.add_argument("--batch-size", type=int, default=500, help="Batch size")
    parser.add_argument("--connections-limit", type=int, default=None, help="Limit connections")
    args = parser.parse_args()

    engine = get_engine()

    t0 = time.time()
    actors = sync_actors(engine, limit=args.limit, batch_size=args.batch_size)
    connections = sync_connections(engine, limit=args.connections_limit, batch_size=200)
    elapsed = time.time() - t0

    log.info(
        "AGE sync complete: {a} actors, {c} connections in {t:.1f}s",
        a=actors, c=connections, t=elapsed,
    )


if __name__ == "__main__":
    main()
