"""regime_label_retire_20261222 retires only the stale regime_label feature."""
import importlib

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, text

revision = importlib.import_module("migrations.versions.regime_label_retire_20261222")


def _registry(conn) -> None:
    conn.exec_driver_sql(
        "CREATE TABLE feature_registry (name TEXT UNIQUE, model_eligible BOOLEAN, deprecated_at TIMESTAMP)"
    )
    rows = [
        ("regime_label", False, None),
        ("regime_label_v2", True, None),  # exact name match only
        ("vix_spot", True, None),
    ]
    for name, eligible, deprecated in rows:
        conn.execute(
            text("INSERT INTO feature_registry VALUES (:n, :e, :d)"),
            {"n": name, "e": eligible, "d": deprecated},
        )


def _rows(conn) -> dict:
    return {
        name: (bool(eligible), deprecated)
        for name, eligible, deprecated in conn.execute(
            text("SELECT name, model_eligible, deprecated_at FROM feature_registry")
        )
    }


def test_retires_only_regime_label_and_is_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        _registry(conn)
        monkeypatch.setattr(revision, "op", Operations(MigrationContext.configure(conn)))
        revision.upgrade()
        first = _rows(conn)["regime_label"]
        revision.upgrade()  # idempotent: the first deprecation date is kept
        rows = _rows(conn)
    assert first[0] is False and first[1] is not None
    assert rows["regime_label"] == first
    assert rows["regime_label_v2"] == (True, None)
    assert rows["vix_spot"] == (True, None)


def test_keeps_an_earlier_deprecation_date(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        _registry(conn)
        conn.execute(text("UPDATE feature_registry SET deprecated_at = '2026-01-01 00:00:00' WHERE name = 'regime_label'"))
        monkeypatch.setattr(revision, "op", Operations(MigrationContext.configure(conn)))
        revision.upgrade()
        deprecated = _rows(conn)["regime_label"][1]
    assert str(deprecated).startswith("2026-01-01")


def test_downgrade_is_refused() -> None:
    with pytest.raises(RuntimeError, match="refused"):
        revision.downgrade()


def test_revision_chain() -> None:
    assert revision.revision == "regime_label_retire_20261222"
    assert revision.down_revision == "holdings_tables_20261222"
