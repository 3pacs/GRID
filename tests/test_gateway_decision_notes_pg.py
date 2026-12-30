"""gateway_decision_notes on real PostgreSQL: the migration, the rule over stored
rows, and the operator script. Runs in a throwaway schema on ``GRID_TEST_DB_URL``.
"""

from __future__ import annotations

import importlib
import json
import math
import os
from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError

from intelligence import gateway_decision_notes as notes
from intelligence.gateway_decision_record import record_sha256
from scripts import note_gateway_decisions as script
from tests.test_gateway_decision_notes import stored_record
from tests.test_gateway_decision_records_pg import _INSERT_ROW, _row

_DECISIONS = "migrations.versions.gateway_decision_rec_20261211"
_NOTES = "migrations.versions.gateway_decision_notes_20261230"


def _migrate(engine: Engine, module: str, fn_name: str) -> None:
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    migration = importlib.import_module(module)
    with engine.begin() as conn:
        real_op = migration.op
        migration.op = Operations(MigrationContext.configure(conn))
        try:
            getattr(migration, fn_name)()
        finally:
            migration.op = real_op


@pytest.fixture()
def scratch() -> Iterator[Engine]:
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        pytest.skip("GRID_TEST_DB_URL is not set")
    admin = create_engine(url)
    schema = f"gdn_{uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url.update_query_dict({"options": f"-csearch_path={schema}"}))
    try:
        _migrate(engine, _DECISIONS, "upgrade")
        _migrate(engine, _NOTES, "upgrade")
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        admin.dispose()


def _store(engine: Engine, record: dict[str, Any], n: int) -> str:
    sha = record_sha256({**record, "n": n})
    with engine.begin() as conn:
        conn.execute(text(_INSERT_ROW), _row(record_sha256=sha, record=json.dumps(record)))
    return sha


def _seed(engine: Engine) -> list[str]:
    """Two decisions with the made-up result, then one with real returns."""
    marked = [_store(engine, stored_record([math.nan] * 50), n) for n in (1, 2)]
    _store(engine, stored_record([1.0, -2.0, 0.0]), 3)
    return marked


def _count(engine: Engine) -> int:
    with engine.connect() as conn:
        return conn.execute(text("SELECT count(*) FROM gateway_decision_notes")).scalar_one()


def _decisions(engine: Engine) -> list[Any]:
    with engine.connect() as conn:
        return conn.execute(text("SELECT * FROM gateway_decision_records ORDER BY id")).all()


def test_apply_notes_only_the_matching_decisions_once(scratch: Engine) -> None:
    marked = _seed(scratch)
    before = _decisions(scratch)
    assert script.run(scratch, expect=2, apply=True) == 0
    assert script.run(scratch, expect=2, apply=True) == 0  # a second run adds nothing
    with scratch.connect() as conn:
        stored = conn.execute(text(
            "SELECT decision_record_id, record_sha256, note_code, affected_path FROM gateway_decision_notes "
            "ORDER BY id"
        )).all()
        assert [row.record_sha256 for row in stored] == marked
        assert {(row.note_code, row.affected_path) for row in stored} == {
            (notes.UNMEASURED_PATTERN, notes.UNMEASURED_PATTERN_PATH)
        }
        assert notes.load_notes(conn, stored[0].decision_record_id)[0]["detail"] == notes.UNMEASURED_PATTERN_DETAIL
        assert notes.load_notes(conn, before[2].id) == []
    assert _decisions(scratch) == before


def test_without_apply_or_with_another_count_nothing_is_written(
    scratch: Engine, capsys: pytest.CaptureFixture[str],
) -> None:
    _seed(scratch)
    assert script.run(scratch, expect=2, apply=False) == 0
    assert "decisions read: 3; past-patterns result never measured: 2" in capsys.readouterr().out
    assert script.run(scratch, expect=3, apply=True) == 1
    assert _count(scratch) == 0


@pytest.mark.parametrize("sql", [
    "UPDATE gateway_decision_notes SET detail = 'x'",
    "DELETE FROM gateway_decision_notes",
    "TRUNCATE gateway_decision_notes",
])
def test_a_note_cannot_be_changed_or_removed(scratch: Engine, sql: str) -> None:
    _seed(scratch)
    script.run(scratch, expect=2, apply=True)
    with pytest.raises(DBAPIError, match="insert-only"), scratch.begin() as conn:
        conn.execute(text(sql))
    assert _count(scratch) == 2


def test_a_note_needs_an_existing_decision(scratch: Engine) -> None:
    with pytest.raises(DBAPIError, match="foreign key"), scratch.begin() as conn:
        notes.add_notes(conn, [(999, "a" * 64)], code="x", path="y", detail="z")


def test_grid_gets_select_and_insert_only(scratch: Engine) -> None:
    with scratch.connect() as conn:
        if conn.execute(text("SELECT count(*) FROM pg_roles WHERE rolname = 'grid'")).scalar_one() == 0:
            pytest.skip("no grid role in this database")
        owner, granted = conn.execute(text(
            "SELECT pg_get_userbyid(c.relowner), array(SELECT a.privilege_type::text FROM aclexplode(c.relacl) a "
            "WHERE a.grantee = 'grid'::regrole ORDER BY 1) "
            "FROM pg_class c WHERE c.oid = 'gateway_decision_notes'::regclass"
        )).one()
    if owner == "grid":
        assert {"SELECT", "INSERT"} <= set(granted)  # an owner holds every privilege
    else:
        assert granted == ["INSERT", "SELECT"]


def test_upgrade_twice_then_downgrade_only_when_empty(scratch: Engine) -> None:
    _migrate(scratch, _NOTES, "upgrade")
    _migrate(scratch, _NOTES, "downgrade")
    _migrate(scratch, _NOTES, "upgrade")
    _seed(scratch)
    script.run(scratch, expect=2, apply=True)
    with pytest.raises(RuntimeError, match="holds 2 notes"):
        _migrate(scratch, _NOTES, "downgrade")
    assert _count(scratch) == 2
