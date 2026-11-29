"""PostgreSQL proof for migration op_scored_at_idx_20261129 (2026-11-29).

The postmortem readers start from predictions scored inside their window through this index, so
their cost no longer grows with backfilled rows. The migration builds it CONCURRENTLY (outside a
transaction), is idempotent, rebuilds an INVALID leftover, skips a database without the table, and
downgrades cleanly.
"""
from __future__ import annotations

import importlib
import os
import uuid

import pytest
from sqlalchemy import create_engine, text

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
    """Run upgrade()/downgrade() the way alembic does, on a connection it may autocommit."""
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


def _state(engine):
    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid) FROM pg_index i"
            " WHERE i.indexrelid = to_regclass('idx_oracle_pred_scored_at')"
        )).fetchone()
    return None if row is None else (row[0], row[1])


def _table(engine):
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE oracle_predictions (id text PRIMARY KEY, verdict text, scored_at timestamptz)"))
        conn.execute(text("INSERT INTO oracle_predictions SELECT 'p'||g, 'miss', now() - g * interval '1 hour'"
                          " FROM generate_series(1, 500) g"))


def test_upgrade_builds_a_valid_index_on_scored_at_and_is_idempotent(pg):
    _table(pg)
    _run(pg, "upgrade")
    valid, definition = _state(pg)
    assert valid is True and definition.endswith("USING btree (scored_at)")
    _run(pg, "upgrade")                      # a second run leaves the valid index alone
    assert _state(pg)[0] is True


def test_an_invalid_leftover_is_rebuilt(pg):
    _table(pg)
    with pg.connect() as conn:
        conn.execute(text("CREATE INDEX idx_oracle_pred_scored_at ON oracle_predictions (scored_at)"))
        conn.execute(text("UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass('idx_oracle_pred_scored_at')"))
        conn.commit()
    assert _state(pg)[0] is False
    _run(pg, "upgrade")
    assert _state(pg)[0] is True


def test_a_database_without_the_table_is_skipped_and_downgrade_drops_the_index(pg):
    _run(pg, "upgrade")                      # schema.sql replay: the Oracle creates the table later
    assert _state(pg) is None
    _table(pg)
    _run(pg, "upgrade")
    assert _state(pg) is not None
    _run(pg, "downgrade")
    assert _state(pg) is None
