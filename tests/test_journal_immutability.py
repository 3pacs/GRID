"""The decision journal keeps what was decided and the first outcome recorded.

``test_journal.py`` covers a second outcome recorded after the first one, on
PostgreSQL. Here: two writers recording at the same time, and the database
trigger that protects the decision columns from any writer at all.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, text

from journal.log import DecisionJournal

SCHEMA = (Path(__file__).resolve().parents[1] / "schema.sql").read_text(encoding="utf-8")

#: The columns a recorded decision may still gain a value in.
OUTCOME_COLUMNS = {"outcome_value", "outcome_recorded_at", "verdict", "annotation"}


@pytest.fixture
def journal_db():
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE decision_journal (id INTEGER PRIMARY KEY, outcome_value REAL, "
            "outcome_recorded_at TEXT, verdict TEXT, annotation TEXT)"
        ))
        conn.execute(text("INSERT INTO decision_journal (id) VALUES (1)"))
    return engine


def _outcome(engine: Any) -> tuple:
    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT outcome_value, verdict, annotation FROM decision_journal WHERE id = 1"
        )).fetchone()
    return tuple(row)


class _OtherWriterFirst:
    """An engine on which another writer commits an outcome between the
    journal's check and its own write."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine

    def connect(self) -> Any:
        return self._engine.connect()

    def begin(self) -> Any:
        DecisionJournal(self._engine).record_outcome(1, 0.04, "HELPED", annotation="first")
        return self._engine.begin()


def test_an_outcome_recorded_between_check_and_write_is_not_overwritten(journal_db) -> None:
    late = DecisionJournal(_OtherWriterFirst(journal_db))

    with pytest.raises(ValueError, match="Outcome already recorded"):
        late.record_outcome(1, -0.09, "HARMED", annotation="second")

    assert _outcome(journal_db) == (0.04, "HELPED", "first")


def test_a_first_outcome_is_still_recorded(journal_db) -> None:
    assert DecisionJournal(journal_db).record_outcome(1, 0.02, "HELPED") is True
    assert _outcome(journal_db) == (0.02, "HELPED", None)


def test_an_unknown_decision_is_refused(journal_db) -> None:
    with pytest.raises(ValueError, match="not found"):
        DecisionJournal(journal_db).record_outcome(2, 0.02, "HELPED")


def _schema_block(pattern: str) -> str:
    found = re.search(pattern, SCHEMA, re.DOTALL)
    assert found, pattern
    return found.group(1)


def test_the_trigger_guards_every_decision_column() -> None:
    """A decision column added to the table without a guard would be editable
    after the fact; an outcome column with one could never be filled in."""
    table = _schema_block(r"CREATE TABLE IF NOT EXISTS decision_journal \((.*?)\n\);")
    columns = set(re.findall(r"^    ([a-z_]+) +[A-Z]", table, re.MULTILINE))
    columns |= set(re.findall(r"ALTER TABLE decision_journal ADD COLUMN IF NOT EXISTS (\w+)", SCHEMA))
    function = _schema_block(r"FUNCTION enforce_journal_immutability\(\)(.*?)\$\$ LANGUAGE")
    guarded = {
        old for old, new in re.findall(
            r"IF OLD\.(\w+) IS DISTINCT FROM NEW\.(\w+) THEN\s+RAISE EXCEPTION", function)
        if old == new
    }

    assert OUTCOME_COLUMNS | {"id", "source_contract_id"} <= columns
    assert guarded == columns - OUTCOME_COLUMNS
    assert re.search(
        r"BEFORE UPDATE ON decision_journal\s+FOR EACH ROW\s+"
        r"EXECUTE FUNCTION enforce_journal_immutability\(\);", SCHEMA)
    assert re.search(
        r"BEFORE DELETE ON decision_journal\s+FOR EACH ROW\s+"
        r"EXECUTE FUNCTION prevent_journal_delete\(\);", SCHEMA)
