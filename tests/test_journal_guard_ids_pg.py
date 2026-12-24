"""PostgreSQL proof of ``journal_guard_ids_20261224``: an existing journal gains the guard on ``id`` and
``source_contract_id``, an outcome can still be recorded, and a role that doesn't own the journal changes nothing."""
from __future__ import annotations

import importlib.util
import os
import re
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import DBAPIError

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = (ROOT / "schema.sql").read_text(encoding="utf-8")
EVENT = "00000000-0000-0000-0000-000000000001"
EDITS = ["id = id + 1", "source_contract_id = NULL", f"source_contract_id = '{EVENT[:-1]}2'"]


@pytest.fixture
def migration():
    pytest.importorskip("alembic")
    path = ROOT / "migrations/versions/journal_guard_ids_20261224.py"
    spec = importlib.util.spec_from_file_location("journal_guard_ids_20261224", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _statement(pattern: str) -> str:
    found = re.search(pattern, SCHEMA, re.DOTALL)
    assert found, pattern
    return found.group(0)


@pytest.fixture
def old_journal(migration):
    """The journal as it was before: the hand-added column, and a guard that names neither column."""
    db_url = os.environ.get("GRID_TEST_DB_URL")
    if not db_url:
        pytest.skip("GRID_TEST_DB_URL is not configured")
    admin = create_engine(db_url)
    schema = f"jguard_{uuid.uuid4().hex[:12]}"
    guard = re.sub(
        r"    IF OLD\.(id|source_contract_id) IS DISTINCT.*?END IF;\n", "", migration.GUARD_FUNCTION, flags=re.DOTALL)
    assert "OLD.id" not in guard and "OLD.source_contract_id" not in guard
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE model_registry (id INTEGER PRIMARY KEY)"))
            conn.execute(text("INSERT INTO model_registry VALUES (1)"))
            for sql in (
                _statement(r"CREATE TABLE IF NOT EXISTS decision_journal \(.*?\n\);"),
                migration.ADD_COLUMN,
                guard,
                _statement(r"CREATE TRIGGER trg_journal_immutability.*?;"),
            ):
                conn.exec_driver_sql(sql)
            conn.execute(text(
                "INSERT INTO decision_journal (id, model_version_id, inferred_state, state_confidence, "
                "transition_probability, grid_recommendation, baseline_recommendation, action_taken, counterfactual, "
                "operator_confidence, source_contract_id) "
                "VALUES (7, 1, 'GROWTH', 0.8, 0.2, 'BUY', 'HOLD', 'BUY', 'held', 'HIGH', :event)"), {"event": EVENT})
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def _upgrade(migration, monkeypatch, engine, role: str | None = None) -> None:
    with engine.begin() as conn:
        if role:
            conn.execute(text(f'SET LOCAL ROLE "{role}"'))
        monkeypatch.setattr(migration, "op", SimpleNamespace(
            execute=conn.exec_driver_sql,
            get_bind=lambda: conn,
            get_context=lambda: SimpleNamespace(as_sql=False),
        ))
        migration.upgrade()


def _edit(engine, change: str) -> None:
    with engine.begin() as conn:
        conn.execute(text(f"UPDATE decision_journal SET {change}"))


def _row(engine) -> tuple:
    with engine.connect() as conn:
        return tuple(conn.execute(text(
            "SELECT id, source_contract_id::text, verdict, outcome_value FROM decision_journal")).one())


def test_the_migration_and_schema_sql_install_the_same_statements(migration):
    for sql in (migration.GUARD_FUNCTION.strip(), migration.ADD_COLUMN, migration.ADD_INDEX):
        assert sql + ";" in SCHEMA


def test_the_old_guard_let_both_through(old_journal):
    _edit(old_journal, "id = 8, source_contract_id = NULL")
    assert _row(old_journal)[:2] == (8, None)


def test_the_upgrade_refuses_both_and_still_takes_an_outcome(migration, monkeypatch, old_journal):
    for _ in range(2):  # a second run changes nothing
        _upgrade(migration, monkeypatch, old_journal)

    for change in EDITS:
        with pytest.raises(DBAPIError, match="append-only: cannot modify (id|source_contract_id)"):
            _edit(old_journal, change)
    _edit(old_journal, "id = id, source_contract_id = source_contract_id")
    _edit(old_journal, "verdict = 'HELPED', outcome_value = 0.02, outcome_recorded_at = NOW()")
    assert _row(old_journal) == (7, EVENT, "HELPED", 0.02)


def test_an_empty_contract_id_cannot_be_filled_in_later(migration, monkeypatch, old_journal):
    _edit(old_journal, "source_contract_id = NULL")
    _upgrade(migration, monkeypatch, old_journal)
    with pytest.raises(DBAPIError, match="cannot modify source_contract_id"):
        _edit(old_journal, EDITS[2])


def test_a_missing_index_is_added_when_the_column_is_there(migration, monkeypatch, old_journal):
    query = text("SELECT to_regclass('idx_decision_journal_source_contract') IS NOT NULL")
    with old_journal.connect() as conn:
        assert conn.execute(query).scalar_one() is False
    _upgrade(migration, monkeypatch, old_journal)
    with old_journal.connect() as conn:
        assert conn.execute(query).scalar_one() is True


@pytest.mark.parametrize("change", [
    "ALTER TABLE decision_journal DISABLE TRIGGER trg_journal_immutability",
    "DROP TRIGGER trg_journal_immutability ON decision_journal",
    None,
], ids=["disabled", "missing", "active"])
def test_a_trigger_that_does_not_fire_is_reported(migration, monkeypatch, old_journal, change):
    said: list[str] = []
    monkeypatch.setattr(migration.log, "warning", lambda msg, *args: said.append(msg % args))
    if change:
        with old_journal.begin() as conn:
            conn.execute(text(change))
    _upgrade(migration, monkeypatch, old_journal)
    assert len(said) == (1 if change else 0)
    assert all("nothing is locked" in s for s in said)


def test_a_journal_without_the_column_gets_it_first(migration, monkeypatch, old_journal):
    with old_journal.begin() as conn:
        conn.execute(text("ALTER TABLE decision_journal DROP COLUMN source_contract_id"))
    _upgrade(migration, monkeypatch, old_journal)

    _edit(old_journal, "verdict = 'HELPED'")
    with pytest.raises(DBAPIError, match="cannot modify source_contract_id"):
        _edit(old_journal, EDITS[2])


def test_a_role_that_does_not_own_the_journal_changes_nothing_and_says_so(migration, monkeypatch, old_journal):
    said: list[str] = []
    monkeypatch.setattr(migration.log, "warning", lambda msg, *args: said.append(msg % args))
    role = f"jguard_{uuid.uuid4().hex[:12]}"
    with old_journal.begin() as conn:
        schema = conn.execute(text("SELECT current_schema()")).scalar_one()
        conn.execute(text(f'CREATE ROLE "{role}"'))
        conn.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"'))
    try:
        _upgrade(migration, monkeypatch, old_journal, role=role)
    finally:
        with old_journal.begin() as conn:
            conn.execute(text(f'DROP OWNED BY "{role}"'))
            conn.execute(text(f'DROP ROLE "{role}"'))

    assert len(said) == 1 and migration.GUARD_FUNCTION.strip() in said[0]
    _edit(old_journal, "id = 8")
