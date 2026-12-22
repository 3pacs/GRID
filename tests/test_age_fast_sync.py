"""Cypher values reach Apache AGE as bound parameters, never as query text.

AGE takes values only as an agtype map given to a prepared statement, so
``store.graph.prepare_cypher`` prepares the query and ``execute_cypher`` binds
the map. Before this, the graph wrapper and both sync scripts wrote names and
ids into a ``$$``-quoted Cypher block, where a ``$$`` in a value closed the
block and ran the rest as SQL (docs/PUNCH-LIST-2026-05-13.md).
"""

from __future__ import annotations

import json
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

# The scripts import `db.get_engine` at module scope, which pulls in psycopg2.
# Stub it so this module can run without the DB driver installed.
sys.modules.setdefault("db", MagicMock(get_engine=MagicMock()))

from scripts import age_fast_sync, check_age_queries, sync_actors_to_age
from store.graph import (
    MERGE_ACTOR,
    MERGE_CONNECTION,
    GraphStore,
    execute_cypher,
    prepare_cypher,
)

HOSTILE = "x'}) $$, NULL) AS (r agtype); DROP TABLE actors; -- \\ $name é"


class _Conn:
    """Records ``(sql, params)``; the actors and connections reads return rows."""

    def __init__(self, tables=None, leftover=False, fail_on=None):
        self.calls: list[tuple[str, dict | None]] = []
        self.tables, self.leftover, self.fail_on = tables or {}, leftover, fail_on

    def execute(self, statement, params=None):
        sql = str(statement)
        self.calls.append((sql, params))
        if self.fail_on and params and self.fail_on in params.get("params", ""):
            raise RuntimeError("bad row")
        rows = next((r for name, r in self.tables.items() if f"FROM {name} " in sql), [])
        one = (1,) if "ag_graph" in sql or ("pg_prepared" in sql and self.leftover) else None
        if "AS (cnt agtype)" in sql:
            one = (0,)
        return SimpleNamespace(fetchall=lambda: rows, fetchone=lambda: one)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    # An engine that always hands out this connection.
    def connect(self):
        return self

    begin = connect

    def sent(self) -> list[dict]:
        """The value maps given to EXECUTE."""
        return [json.loads(p["params"]) for sql, p in self.calls if sql.startswith("EXECUTE")]

    def sql(self) -> str:
        return "\n".join(sql for sql, _ in self.calls)


def _row(**columns):
    return SimpleNamespace(_mapping=columns)


@pytest.mark.unit
def test_the_query_is_prepared_and_the_values_are_bound():
    conn = _Conn()
    prepare_cypher(conn, "MATCH (a {id: $id}) RETURN a, a.n", ("a", "n"))
    execute_cypher(conn, {"id": HOSTILE})

    sqls = [sql for sql, _ in conn.calls]
    assert sqls[-2] == (
        "PREPARE grid_cypher (agtype) AS SELECT * FROM cypher('grid_graph', "
        "$$ MATCH (a {id: $id}) RETURN a, a.n $$, $1) AS (a agtype, n agtype)"
    )
    assert sqls[-1] == "EXECUTE grid_cypher (:params)"
    assert conn.sent() == [{"id": HOSTILE}]
    assert "DEALLOCATE grid_cypher" not in sqls


@pytest.mark.unit
def test_a_query_left_on_the_session_is_replaced():
    conn = _Conn(leftover=True)
    prepare_cypher(conn, "MATCH (a) RETURN a")
    sqls = [sql for sql, _ in conn.calls]
    assert sqls.index("DEALLOCATE grid_cypher") == len(sqls) - 2


@pytest.mark.unit
@pytest.mark.parametrize("query", ["MATCH (a {id: 'x'})", 'MATCH (a {id: "x"})', "MATCH (a) $$ RETURN a"])
def test_a_value_written_into_the_query_is_refused(query):
    conn = _Conn()
    with pytest.raises(ValueError, match="bound"):
        prepare_cypher(conn, query)
    assert conn.calls == []


@pytest.mark.unit
@pytest.mark.parametrize("value", [float("nan"), float("inf")])
def test_a_number_cypher_cannot_hold_is_refused(value):
    with pytest.raises(ValueError):
        execute_cypher(_Conn(), {"strength": value})


@pytest.mark.unit
@pytest.mark.parametrize("query", [MERGE_ACTOR, MERGE_CONNECTION])
def test_no_part_of_the_cypher_reads_as_a_sqlalchemy_bind(query):
    from sqlalchemy import text

    assert text(query).compile().params == {}


@pytest.mark.unit
@pytest.mark.parametrize(("call", "bound"), [
    (lambda g: g.expand(HOSTILE, depth=2), {"actor_id": HOSTILE}),
    (lambda g: g.shortest_path(HOSTILE, "b"), {"from_id": HOSTILE, "to_id": "b"}),
    (lambda g: g.connected_actors_by_type("a", HOSTILE), {"actor_id": "a", "relationship": HOSTILE}),
    (lambda g: g.multi_hop_search("a", HOSTILE), {"actor_id": "a", "target_category": HOSTILE}),
    (lambda g: g.community_members(HOSTILE), {"actor_id": HOSTILE}),
])
def test_graph_store_binds_every_value(call, bound):
    conn = _Conn()
    call(GraphStore(conn))
    assert conn.sent() == [bound]
    assert "DROP TABLE" not in conn.sql()
    prepared = next(sql for sql, _ in conn.calls if sql.startswith("PREPARE"))
    assert all(f"${name}" in prepared for name in bound)


@pytest.mark.unit
def test_a_hop_count_must_be_a_number():
    conn = _Conn()
    with pytest.raises(ValueError):
        GraphStore(conn).expand("a", depth="1]-(b) DETACH DELETE b //")
    assert conn.calls == []


@pytest.mark.unit
@pytest.mark.parametrize("read", ["multi_hop_search", "community_members"])
def test_a_sort_key_is_not_an_alias_of_the_same_return(read):
    # Apache AGE refuses ORDER BY on an alias the same RETURN makes, and
    # length() on anything but a path (seen on the server, 2026-12-22).
    conn = _Conn()
    getattr(GraphStore(conn), read)("a", *(["fund"] if read == "multi_hop_search" else []))
    query = " ".join(next(sql for sql, _ in conn.calls if sql.startswith("PREPARE")).split())
    query, columns = query.split("$$")[1:3]
    before, returned = query.split(" RETURN ")
    returned, order = returned.split(" ORDER BY ")
    assert " AS " not in returned
    assert order.split()[0] == "distance" and "AS distance" in before
    assert "MATCH path = (" in before and "length(path)" in before
    assert "(actor agtype, distance agtype)" in columns


ACTOR = {
    "actor_id": "a1", "name": HOSTILE, "tier": "unknown", "category": "fund",
    "title": "", "influence_score": 0.25, "trust_score": 0.5, "credibility": "inferred",
}
CONNECTION = {"actor_a": "a1", "actor_b": HOSTILE, "relationship": "CONNECTS", "strength": 0.5}
CONNECTION_ROW = _row(actor_a="a1", actor_b=HOSTILE, relationship=None, strength=None)


@pytest.mark.unit
def test_fast_sync_binds_actors_and_connections(monkeypatch):
    conn = _Conn({
        "actors": [_row(id="a1", name=HOSTILE, tier=None, category="fund", title="",
                        inf=0.25, trust=None, cred="inferred")],
        "actor_connections": [CONNECTION_ROW],
    })
    monkeypatch.setattr(age_fast_sync, "get_engine", lambda: conn)
    age_fast_sync.sync()
    assert conn.sent() == [ACTOR, CONNECTION]
    assert "DROP TABLE" not in conn.sql()


def _actor_row(actor_id):
    return _row(id=actor_id, name=HOSTILE, tier=None, category="fund", title=None,
                influence_score=0.25, trust_score=None, motivation_model=None, credibility=None)


@pytest.mark.unit
def test_batch_sync_binds_actors_and_connections():
    conn = _Conn({"actors": [_actor_row("a1")], "actor_connections": [CONNECTION_ROW]})
    assert sync_actors_to_age.sync_actors(conn) == 1
    assert sync_actors_to_age.sync_connections(conn) == 1
    assert conn.sent() == [ACTOR, CONNECTION]
    assert "DROP TABLE" not in conn.sql()


@pytest.mark.unit
def test_one_bad_actor_costs_only_itself():
    conn = _Conn({"actors": [_actor_row("a1"), _actor_row("bad"), _actor_row("a3")]}, fail_on='"bad"')
    assert sync_actors_to_age.sync_actors(conn) == 2
    # The batch stops at the bad row; the retry writes the same properties row by row.
    assert [m["actor_id"] for m in conn.sent()] == ["a1", "bad", "a1", "bad", "a3"]
    assert {**conn.sent()[-1], "actor_id": "a1"} == ACTOR


class _Graph(_Conn):
    """Stores what the check merges. ``change`` alters the row it reads back."""

    def __init__(self, change=lambda row: [row], left=0):
        super().__init__({"actors": []})
        self.change, self.left, self.kept, self.disposed = change, left, True, False

    def execute(self, statement, params=None):
        result = super().execute(statement, params)
        if not (params and "params" in params):
            return result
        query = next(sql for sql, _ in reversed(self.calls) if sql.startswith("PREPARE"))
        if "properties(a)" in query:
            a, b, link = self.sent()[:3]
            link = {k: link[k] for k in ("relationship", "strength")}
            rows = self.change([a, link, b])
            result.fetchall = lambda: [tuple(json.dumps(v) for v in row) for row in rows]
        elif "count(a)" in query:
            assert self.kept is False and self.disposed
            result.fetchone = lambda: (str(self.left),)
        return result

    def rollback(self):
        self.kept = False

    def dispose(self):
        self.disposed = True


@pytest.mark.unit
@pytest.mark.parametrize(("graph", "code"), [
    (_Graph(), 0),
    (_Graph(lambda r: [[{**r[0], "name": "O'Hara"}, r[1], r[2]]]), 1),
    (_Graph(lambda r: [[r[0], r[1], {**r[2], "title": None}]]), 1),
    (_Graph(lambda r: [[r[0], {**r[1], "strength": "0.75"}, r[2]]]), 1),
    (_Graph(lambda r: [[r[2], r[1], r[0]]]), 1),
    (_Graph(lambda r: [r, r]), 1),
    (_Graph(lambda r: []), 1),
    (_Graph(left=1), 1),
], ids=["same", "name", "second-actor", "link", "direction", "twice", "missing", "left-behind"])
def test_the_age_check_keeps_nothing_and_fails_on_any_difference(monkeypatch, capsys, graph, code):
    monkeypatch.setattr(check_age_queries, "get_engine", lambda: graph)
    assert check_age_queries.main() == code
    assert graph.kept is False
    out = capsys.readouterr().out
    assert ("OK:" in out, "FAILED:" in out) == (code == 0, code == 1)
    assert [a["name"] for a in graph.sent()[:2]] == list(check_age_queries.NAMES)


@pytest.mark.unit
def test_the_age_check_uses_new_ids_each_run():
    first, second = check_age_queries.made_up_actors(), check_age_queries.made_up_actors()
    assert len({a["actor_id"] for a in first + second}) == 4
    assert set(first[0]) == set(ACTOR)
    assert all(first[0][k] != first[1][k] for k in first[0])
