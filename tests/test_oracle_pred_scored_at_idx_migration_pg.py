"""PostgreSQL proof for migration op_scored_at_idx_20261129 and the Oracle's bootstrap (2026-11-29).

The postmortem readers start from predictions scored inside their window through
``idx_oracle_pred_scored_at``. These cases pin what Codex review 6102546607 asked for:
* the exact catalog postcondition (table, btree, the single key ``scored_at``, no predicate, valid
  and ready), after creation and on rerun;
* a same-name index of another shape is refused, never treated as good or dropped;
* a database migrated before the Oracle's first start ends with the index, through the real
  ``OracleEngine._ensure_tables`` boot path, and an existing table is never indexed inline;
* an interrupted build's INVALID leftover is rebuilt; downgrade removes only this index.
"""
from __future__ import annotations

import importlib
import os
import uuid
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text

from oracle import scored_at_index

MIGRATION = "migrations.versions.op_scored_at_idx_20261129"


@pytest.fixture
def pg():
    db_url = os.environ.get("GRID_TEST_DB_URL")
    if not db_url:
        if os.environ.get("REQUIRE_POSTMORTEM_PG") == "1":
            pytest.fail("GRID_TEST_DB_URL is required for the scored_at index migration proof")
        pytest.skip("GRID_TEST_DB_URL is not configured")
    admin = create_engine(db_url, pool_pre_ping=True)
    schema = f"pmidx_{uuid.uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def _run(engine, fn_name: str) -> None:
    """Run upgrade()/downgrade() as alembic's env.py does: one transaction, autocommit blocks inside."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    migration = importlib.import_module(MIGRATION)
    with engine.connect() as conn:
        ctx = MigrationContext.configure(conn, opts={"transactional_ddl": True})
        real_op = migration.op
        migration.op = Operations(ctx)
        try:
            with ctx.begin_transaction():
                getattr(migration, fn_name)()
        finally:
            migration.op = real_op
        conn.commit()


def _status(engine) -> str:
    with engine.connect() as conn:
        return scored_at_index.index_status(conn)


def _table(engine, rows: int = 500):
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE oracle_predictions (id text PRIMARY KEY, verdict text, scored_at timestamptz)"))
        conn.execute(text(f"INSERT INTO oracle_predictions SELECT 'p'||g, 'miss', now() - g * interval '1 hour'"
                          f" FROM generate_series(1, {rows}) g"))


def test_upgrade_builds_exactly_the_expected_index_and_a_rerun_keeps_it(pg):
    _table(pg)
    _run(pg, "upgrade")
    assert _status(pg) == "ready"
    with pg.connect() as conn:
        definition = conn.execute(text("SELECT pg_get_indexdef(to_regclass('idx_oracle_pred_scored_at'))")).scalar()
    assert definition.endswith("ON oracle_predictions USING btree (scored_at)") or "USING btree (scored_at)" in definition
    _run(pg, "upgrade")
    assert _status(pg) == "ready"


@pytest.mark.parametrize("wrong", [
    "CREATE INDEX idx_oracle_pred_scored_at ON oracle_predictions (verdict)",                    # wrong key
    "CREATE INDEX idx_oracle_pred_scored_at ON oracle_predictions (scored_at) WHERE verdict = 'miss'",  # partial
    "CREATE INDEX idx_oracle_pred_scored_at ON oracle_predictions (scored_at, id)",               # two keys
    "CREATE INDEX idx_oracle_pred_scored_at ON oracle_predictions USING hash (scored_at)",        # not btree
    "CREATE INDEX idx_oracle_pred_scored_at ON other_table (scored_at)",                          # other table
])
def test_a_same_name_index_of_another_shape_is_refused_and_not_dropped(pg, wrong):
    _table(pg)
    with pg.begin() as conn:
        conn.execute(text("CREATE TABLE other_table (scored_at timestamptz)"))
        conn.execute(text(wrong))
    assert _status(pg) == "wrong"
    with pytest.raises(RuntimeError, match="different definition"):
        _run(pg, "upgrade")
    with pg.connect() as conn:
        assert conn.execute(text("SELECT to_regclass('idx_oracle_pred_scored_at')")).scalar() is not None
    _run(pg, "downgrade")                                   # downgrade leaves an unrelated index alone
    with pg.connect() as conn:
        assert conn.execute(text("SELECT to_regclass('idx_oracle_pred_scored_at')")).scalar() is not None


def test_an_invalid_leftover_of_the_right_shape_is_rebuilt(pg):
    _table(pg)
    with pg.connect() as conn:
        conn.execute(text("CREATE INDEX idx_oracle_pred_scored_at ON oracle_predictions (scored_at)"))
        conn.execute(text("UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass('idx_oracle_pred_scored_at')"))
        conn.commit()
    assert _status(pg) == "invalid"
    _run(pg, "upgrade")
    assert _status(pg) == "ready"


def test_a_build_that_ends_not_ready_fails_the_migration(pg, monkeypatch):
    _table(pg)
    migration = importlib.import_module(MIGRATION)
    monkeypatch.setattr(migration, "DEFINITION", "ON oracle_predictions (verdict)")   # builds the wrong index
    with pytest.raises(RuntimeError, match="not 'ready'"):
        _run(pg, "upgrade")


def test_migrated_before_the_oracles_first_start_ends_with_the_index_via_the_real_boot_path(pg):
    from oracle.engine import OracleEngine

    _run(pg, "upgrade")                                      # no table yet: nothing to index
    assert _status(pg) == "absent"
    OracleEngine._ensure_tables(SimpleNamespace(engine=pg))  # the Oracle's own bootstrap
    assert _status(pg) == "ready"
    _run(pg, "upgrade")                                      # a later upgrade finds it as expected
    assert _status(pg) == "ready"


def test_a_fresh_boot_with_a_same_name_index_elsewhere_refuses_and_drops_nothing(pg):
    # Codex review 6102609101: IF NOT EXISTS would skip silently; the boot now requires 'ready'.
    from oracle.engine import OracleEngine

    with pg.begin() as conn:
        conn.execute(text("CREATE TABLE other_table (scored_at timestamptz)"))
        conn.execute(text("CREATE INDEX idx_oracle_pred_scored_at ON other_table (scored_at)"))
    _run(pg, "upgrade")                                      # no oracle_predictions: nothing to index
    with pytest.raises(RuntimeError, match="already exists \\(on other_table\\)"):
        OracleEngine._ensure_tables(SimpleNamespace(engine=pg))
    with pg.connect() as conn:
        assert conn.execute(text("SELECT to_regclass('oracle_predictions')")).scalar() is None   # rolled back
        owner = conn.execute(text(
            "SELECT indrelid::regclass::text FROM pg_index WHERE indexrelid = to_regclass('idx_oracle_pred_scored_at')"
        )).scalar()
    assert owner == "other_table"                            # the unrelated index is untouched


def test_the_operator_check_reports_the_exact_status(pg, monkeypatch, capsys):
    import db

    monkeypatch.setattr(db, "get_engine", lambda: pg)
    assert scored_at_index.main() == 2 and "no oracle_predictions table yet" in capsys.readouterr().out
    _table(pg)
    assert scored_at_index.main() == 1 and "absent" in capsys.readouterr().out
    _run(pg, "upgrade")
    assert scored_at_index.main() == 0 and "ready" in capsys.readouterr().out


def test_the_boot_path_never_builds_on_an_existing_table(pg):
    from oracle.engine import OracleEngine

    OracleEngine._ensure_tables(SimpleNamespace(engine=pg))  # the real table, created with its index
    with pg.begin() as conn:
        conn.execute(text("DROP INDEX idx_oracle_pred_scored_at"))   # an existing table without it
    OracleEngine._ensure_tables(SimpleNamespace(engine=pg))  # a later start
    assert _status(pg) == "absent"                           # reported, left to the migration
    _run(pg, "upgrade")
    assert _status(pg) == "ready"


def test_downgrade_drops_the_index(pg):
    _table(pg)
    _run(pg, "upgrade")
    _run(pg, "downgrade")
    assert _status(pg) == "absent"
