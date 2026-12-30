"""gateway_decision_notes: insert-only notes about stored gateway decisions.

Revision ID: gateway_decision_notes_20261230
Revises: confidence_admin_cells_20261229

Why
---
``gateway_decision_records`` is insert-only, so a stored decision found to
carry a wrong value can't be corrected, and should not be. The 287 decisions
stored on 2026-12-27 each hold a past-patterns result that was never measured
("50 analogs, 100% flat"): the check read prices from a table nothing creates
(repaired by GRID #1940). The owner chose on 2026-12-29 to mark them in a side
table and leave the rows alone.

What upgrade() does
-------------------
Creates ``gateway_decision_notes``: one row per decision and note code. It is
created empty. Nothing is written to it by this migration, by a deploy or by a
service; ``scripts/note_gateway_decisions.py`` fills it when an operator runs it
with ``--apply``.

A note names its decision by id and hash together: a foreign key on both, over a
new unique index on ``gateway_decision_records (id, record_sha256)``. No decision
row changes.

UPDATE, DELETE and TRUNCATE raise, as on the decision table. A note that turns
out wrong is answered by another note with its own code.

``grid`` gets SELECT and INSERT, and USAGE, SELECT on the id sequence.

downgrade() refuses while a note exists.
"""

import sqlalchemy as sa
from alembic import op

revision = "gateway_decision_notes_20261230"
down_revision = "confidence_admin_cells_20261229"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_gateway_decision_records_id_sha "
        "ON gateway_decision_records (id, record_sha256)"
    )
    op.execute("""
        CREATE TABLE IF NOT EXISTS gateway_decision_notes (
            id                 BIGSERIAL PRIMARY KEY,
            decision_record_id BIGINT NOT NULL,
            record_sha256      TEXT NOT NULL,
            note_code          TEXT NOT NULL CHECK (note_code ~ '^[a-z0-9_]+$'),
            affected_path      TEXT NOT NULL CHECK (affected_path <> ''),
            detail             TEXT NOT NULL CHECK (detail <> ''),
            noted_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            UNIQUE (decision_record_id, note_code),
            FOREIGN KEY (decision_record_id, record_sha256)
                REFERENCES gateway_decision_records (id, record_sha256)
        )
    """)
    op.execute("""
        CREATE OR REPLACE FUNCTION grid_reject_gateway_decision_note_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION '% is insert-only: % refused (add another note instead)',
                TG_TABLE_NAME, TG_OP USING ERRCODE = 'restrict_violation';
        END
        $$
    """)
    op.execute("DROP TRIGGER IF EXISTS trg_gateway_decision_notes_insert_only ON gateway_decision_notes")
    op.execute("""
        CREATE TRIGGER trg_gateway_decision_notes_insert_only
        BEFORE UPDATE OR DELETE ON gateway_decision_notes
        FOR EACH ROW EXECUTE FUNCTION grid_reject_gateway_decision_note_mutation()
    """)
    op.execute("DROP TRIGGER IF EXISTS trg_gateway_decision_notes_no_truncate ON gateway_decision_notes")
    op.execute("""
        CREATE TRIGGER trg_gateway_decision_notes_no_truncate
        BEFORE TRUNCATE ON gateway_decision_notes
        FOR EACH STATEMENT EXECUTE FUNCTION grid_reject_gateway_decision_note_mutation()
    """)
    # ====== GRANT FOOTER (REQUIRED — DO NOT SKIP) ======
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
                EXECUTE 'GRANT SELECT, INSERT ON gateway_decision_notes TO grid';
                EXECUTE 'GRANT USAGE, SELECT ON SEQUENCE gateway_decision_notes_id_seq TO grid';
            END IF;
        END
        $$
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    bind = op.get_bind()
    if bind.execute(sa.text("SELECT to_regclass('gateway_decision_notes')")).scalar() is not None:
        # Lock first, so an insert still in flight is counted, not dropped.
        op.execute("LOCK TABLE gateway_decision_notes IN ACCESS EXCLUSIVE MODE")
        rows = bind.execute(sa.text("SELECT COUNT(*) FROM gateway_decision_notes")).scalar()
        if rows:
            raise RuntimeError(f"downgrade refused: gateway_decision_notes holds {rows} notes")
    op.execute("DROP TABLE IF EXISTS gateway_decision_notes")
    op.execute("DROP FUNCTION IF EXISTS grid_reject_gateway_decision_note_mutation()")
    op.execute("DROP INDEX IF EXISTS uq_gateway_decision_records_id_sha")
