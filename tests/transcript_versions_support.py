"""Create ``earnings_transcript_versions`` in a test database with the migration's own SQL."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import text

MIGRATION = Path(__file__).resolve().parents[1] / "migrations/versions/transcript_versions_20261229.py"


def create_versions_table(conn) -> None:
    spec = importlib.util.spec_from_file_location("transcript_versions_migration", MIGRATION)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.op = SimpleNamespace(execute=lambda sql: conn.execute(text(sql)))
    module.upgrade()
