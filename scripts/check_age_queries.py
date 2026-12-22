"""Check the bound Cypher queries against a real Apache AGE, and keep nothing.

Usage, from the root of a checkout, with the DB settings pointing at a throwaway
database that runs the same PostgreSQL and AGE versions as the server:
    python scripts/check_age_queries.py

Use a throwaway database: the actors are rolled back, but AGE numbers its rows
from a sequence, and PostgreSQL doesn't hand those numbers back.

Merges two made-up actors and a connection between them, compares everything
stored with what was sent, rolls back, and looks for them again on a new
connection. Then runs each ``GraphStore`` read once for a real actor. Exit 0:
values are bound, come back unchanged and are gone after the rollback. Exit 1:
one of those failed, and the sync scripts must not be used. A read that fails is
printed but does not change the exit code: nothing in GRID calls those reads.
"""

from __future__ import annotations

import json
import sys
from uuid import uuid4

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

sys.path.insert(0, ".")
from db import get_engine
from store.graph import MERGE_ACTOR, MERGE_CONNECTION, GraphStore, execute_cypher, prepare_cypher

# Each of these characters would end or bend a value written into the query.
NAMES = ("O'Hara \"$$\" \\ $name é", "x'}) $$, NULL) -- \\\\ \"$tier\" 株")
RELATIONSHIP = "owns '50%' of \"$$\" \\ $strength"


def made_up_actors() -> list[dict]:
    """Two actors that differ in every property, under ids no graph holds."""
    run = uuid4().hex
    return [
        {"actor_id": f"age-check-{run}-{n}", "name": name, "tier": f"tier '{n}'",
         "category": f"category ${n}", "title": "" if n else "a \"title\"",
         "influence_score": 0.25 + n / 2, "trust_score": 0.5 + n / 4, "credibility": f"check $$ {n}"}
        for n, name in enumerate(NAMES)
    ]


def check_writes(conn: Connection, actors: list[dict]) -> None:
    """Merge, link and read back ``actors``. Raises when anything differs."""
    prepare_cypher(conn, MERGE_ACTOR)
    for actor in actors:
        execute_cypher(conn, actor)
    link = {"relationship": RELATIONSHIP, "strength": 0.75}
    ends = {"actor_a": actors[0]["actor_id"], "actor_b": actors[1]["actor_id"]}
    prepare_cypher(conn, MERGE_CONNECTION)
    execute_cypher(conn, {**ends, **link})
    prepare_cypher(conn, """
        MATCH (a:Actor {actor_id: $actor_a})-[r:CONNECTS]->(b:Actor {actor_id: $actor_b})
        RETURN properties(a), properties(r), properties(b)
    """, ("actor_a", "link", "actor_b"))
    rows = execute_cypher(conn, ends).fetchall()
    found = [[json.loads(str(value)) for value in row] for row in rows]
    if found != [[actors[0], link, actors[1]]]:
        raise AssertionError(f"read back {found!r}")


def check_gone(conn: Connection, actors: list[dict]) -> None:
    """Raise when the graph still holds either actor."""
    prepare_cypher(conn, """
        MATCH (a:Actor) WHERE a.actor_id = $actor_a OR a.actor_id = $actor_b
        RETURN count(a)
    """)
    row = execute_cypher(
        conn, {"actor_a": actors[0]["actor_id"], "actor_b": actors[1]["actor_id"]}
    ).fetchone()
    if row is None or json.loads(str(row[0])) != 0:
        raise AssertionError(f"still in the graph after the rollback: {row!r}")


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
    actors = made_up_actors()
    try:
        with engine.connect() as conn:
            try:
                check_writes(conn, actors)
            finally:
                conn.rollback()
        engine.dispose()  # so the next connection is a new one
        with engine.connect() as conn:
            check_gone(conn, actors)
    except Exception as exc:
        print(f"FAILED: {exc}")
        return 1
    print("OK: values are bound and come back unchanged; the actors are gone after the rollback")
    check_reads(engine)
    return 0


if __name__ == "__main__":
    sys.exit(main())
