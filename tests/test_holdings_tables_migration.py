"""``holdings_tables_20261222`` builds what the two raw SQL files built, and only where it is missing.

No database: the CI job for ``tests/test_holder_deal_overlap.py`` runs the
detector on a database made from schema.sql plus every alembic revision.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
RAW = {
    "institutional_holdings": "0020_institutional_holdings.sql",
    "holder_deal_overlap": "0034_holder_deal_overlap.sql",
}


@pytest.fixture()
def migration():
    pytest.importorskip("alembic")
    spec = importlib.util.spec_from_file_location(
        "holdings_tables_20261222", MIGRATIONS / "versions" / "holdings_tables_20261222.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _statements(sql: str) -> list[str]:
    bare = re.sub(r"--[^\n]*", "", sql)
    return [" ".join(s.split()) for s in bare.split(";") if s.strip()]


@pytest.mark.parametrize("table", sorted(RAW))
def test_the_ddl_is_the_raw_files(migration, table):
    raw = _statements((MIGRATIONS / RAW[table]).read_text(encoding="utf-8"))
    grants = [s for s in raw if s.startswith("GRANT")]
    assert _statements(migration.TABLES[table]) == [s for s in raw if s not in grants]
    assert re.findall(r"EXECUTE '(GRANT[^']+)'", migration.GRANTS[table]) == grants and len(grants) == 2


@pytest.mark.parametrize("present", [set(), {"institutional_holdings"}, set(RAW)])
def test_a_table_that_exists_is_not_touched(migration, monkeypatch, present):
    ran: list[str] = []

    class Bind:
        def execute(self, _statement, params):
            return SimpleNamespace(scalar=lambda: params["name"] if params["name"] in present else None)

    monkeypatch.setattr(migration, "op", SimpleNamespace(execute=ran.append, get_bind=Bind))
    migration.upgrade()

    ddl = [s for s in ran if not s.startswith("SET LOCAL")]
    missing = [t for t in migration.TABLES if t not in present]
    assert ddl == [s for t in missing for s in (migration.TABLES[t], migration.GRANTS[t])]
