"""Check the bound Cypher queries against a real Apache AGE, and keep nothing.

Usage, from the root of a checkout with the GRID environment loaded:
    python scripts/check_age_queries.py

Merges two made-up actors and a connection between them, reads them back, and
rolls the transaction back. Then runs each ``GraphStore`` read once for a real
actor. Exit 0: values are bound and come back unchanged. Exit 1: they are not,
and the sync scripts must not be used. A read that fails is printed but does
not change the exit code: nothing in GRID calls those reads.
"""

from __future__ import annotations

import json
import sys

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

sys.path.insert(0, ".")
from db import get_engine
from store.graph import MERGE_ACTOR, MERGE_CONNECTION, GraphStore, execute_cypher, prepare_cypher

# Each of these characters would end or bend a value written into the query.
NAME = "O'Hara \"$$\" \\ $name é"
IDS = ("age-check-a", "age-check-b")


def check_writes(conn: Connection) -> None:
    """Merge, link and read back the made-up actors. Raises when a value differs."""
    actor = {"tier": "check", "category": "check", "title": "", "influence_score": 0.25,
             "trust_score": 0.5, "credibility": "check"}
    prepare_cypher(conn, MERGE_ACTOR)
    for actor_id in IDS:
        execute_cypher(conn, {**actor, "actor_id": actor_id, "name": NAME})
    prepare_cypher(conn, MERGE_CONNECTION)
    execute_cypher(conn, {"actor_a": IDS[0], "actor_b": IDS[1], "relationship": NAME, "strength": 0.75})
    prepare_cypher(conn, """
        MATCH (a:Actor {actor_id: $actor_a})-[r:CONNECTS]->(b:Actor {actor_id: $actor_b})
        RETURN a.name, r.relationship, r.strength
    """, ("name", "relationship", "strength"))
    rows = execute_cypher(conn, {"actor_a": IDS[0], "actor_b": IDS[1]}).fetchall()
    found = [[json.loads(str(value)) for value in row] for row in rows]
    if found != [[NAME, NAME, 0.75]]:
        raise AssertionError(f"read back {found!r}")


def check_reads(engine: Engine) -> None:
    """Run each ``GraphStore`` read once and print what came of it."""
    with engine.connect() as conn:
        row = conn.execute(text("SELECT id FROM actors ORDER BY influence_score DESC NULLS LAST LIMIT 1")).fetchone()
    if row is None:
        print("reads: skipped, the actors table is empty")
        return
    graph, actor_id = GraphStore(engine), str(row[0])
    warnings: list[str] = []
    sink = log.add(lambda message: warnings.append(message.record["message"]), level="WARNING")
    try:
        for name, args in (("expand", ()), ("shortest_path", (actor_id,)),
                           ("connected_actors_by_type", ("CONNECTS",)),
                           ("multi_hop_search", ("unknown",)), ("community_members", ())):
            warnings.clear()
            rows = getattr(graph, name)(actor_id, *args)
            print(f"read {name}: " + (f"failed, {warnings[0][:200]}" if warnings else f"ok, {len(rows)} rows"))
    finally:
        log.remove(sink)


def main() -> int:
    engine = get_engine()
    if not GraphStore(engine).available:
        print("FAILED: no grid_graph in this database")
        return 1
    with engine.connect() as conn:
        try:
            check_writes(conn)
        except Exception as exc:
            print(f"FAILED: {exc}")
            return 1
        finally:
            conn.rollback()
    print("OK: values are bound and come back unchanged; nothing was kept")
    check_reads(engine)
    return 0


if __name__ == "__main__":
    sys.exit(main())
