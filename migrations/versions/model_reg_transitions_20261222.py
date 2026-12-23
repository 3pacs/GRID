"""model_registry state changes go through one guarded, logged path (#1308).

Revision ID: model_reg_transitions_20261222
Revises: d1_forward_receipts_20261212
Create Date: 2026-12-22 00:00:00.000000

``governance/registry.py`` is the model lifecycle state machine, but nothing
recorded its transitions, two of its own paths (demoting the old PRODUCTION
model, and ``rollback()`` moving the predecessor to STAGING) were raw UPDATEs
outside its transition table, and a model could reach PRODUCTION without it
(``GRID-REGIME-v1`` is PRODUCTION with a null ``promoted_at``).

After this migration:

* ``model_registry_transitions`` (append-only) holds one row per state change:
  the model, ``from_state`` and ``to_state``, the entry point (``path``), the
  operator, the reason, the gate result (JSON), the related model (the model a
  demotion made way for, or the other side of a rollback), when it happened,
  and the transaction that wrote it. UPDATE, DELETE and TRUNCATE are refused.
* A CHECK holds the transition table: a logged edge must be one of
  ``governance.registry._VALID_TRANSITIONS`` (tests keep the two in step), and
  PRODUCTION -> SHADOW is logged only as a demotion.
* ``model_registry_guard_state`` (BEFORE UPDATE on model_registry) refuses a
  state change unless the same transaction has logged that exact edge for that
  model. ``ModelRegistry`` writes the log row, then the guarded UPDATE.
* ``model_registry_log_insert`` (AFTER INSERT on model_registry) logs each new
  row as ``path = 'created'``, so every row has a history from its first state.
* Backfill: each existing model_registry row gets one row with
  ``path = 'backfill'`` and ``backfilled = TRUE`` recording the state it was
  found in and what is known about how it got there. ``transitioned_at`` is
  the column that dates that state when one does (``created_at`` for
  CANDIDATE, ``promoted_at`` for PRODUCTION, ``retired_at`` for RETIRED) and
  NULL otherwise. A PRODUCTION row with no ``promoted_at`` is recorded as
  having reached PRODUCTION outside ``ModelRegistry.transition()``.

The two model_registry triggers need the TRIGGER privilege on model_registry.
Deploy runs this as the application role; where that role does not have it
(model_registry owned by another role), the upgrade still creates and backfills
the log, skips those two triggers and logs a warning naming the statements to
run as the owner. The Python path logs every change either way.

The application role owns the new table, so roles are not the boundary here;
the triggers are (the same position as ``regime_history_revisions``).

``schema.sql`` declares the same objects; every statement is idempotent.
``model_id`` has no foreign key on purpose: the history outlives a deleted
model row. Downgrade refuses while any non-backfill row exists.
"""

import logging
from typing import Sequence, Union

from alembic import op
from sqlalchemy import text


# revision identifiers, used by Alembic.
revision: str = "model_reg_transitions_20261222"
down_revision: Union[str, Sequence[str], None] = "d1_forward_receipts_20261212"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

log = logging.getLogger("alembic.runtime.migration")


# Blocks every model_registry writer (not readers) until the migration commits, so no state change can land
# between the backfill and the guard trigger. Waits at most lock_timeout (5 s) for open writers, then fails the
# upgrade. Not in schema.sql: a fresh database has no concurrent writers.
WRITE_LOCK = "LOCK TABLE model_registry IN SHARE ROW EXCLUSIVE MODE"
LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"

# Each statement below also appears verbatim in schema.sql (tests/test_model_registry_transitions_pg.py).
TRANSITIONS_TABLE = """
CREATE TABLE IF NOT EXISTS model_registry_transitions (
    id                BIGSERIAL PRIMARY KEY,
    model_id          INTEGER NOT NULL,
    from_state        TEXT,
    to_state          TEXT NOT NULL CHECK (to_state IN (
                          'CANDIDATE', 'SHADOW', 'STAGING', 'PRODUCTION', 'FLAGGED', 'RETIRED')),
    path              TEXT NOT NULL CHECK (path IN (
                          'transition', 'demotion', 'flag', 'rollback', 'created', 'backfill')),
    operator          TEXT NOT NULL CHECK (btrim(operator) <> ''),
    reason            TEXT NOT NULL CHECK (btrim(reason) <> ''),
    gate_result       JSONB NOT NULL CHECK (jsonb_typeof(gate_result) = 'object'),
    related_model_id  INTEGER,
    transitioned_at   TIMESTAMPTZ DEFAULT clock_timestamp(),
    recorded_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    txid              TEXT NOT NULL DEFAULT (pg_current_xact_id()::text),
    backfilled        BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT model_registry_transitions_edge CHECK (
        (from_state IS NULL AND path IN ('created', 'backfill'))
        OR (from_state, to_state) IN (
            ('CANDIDATE', 'SHADOW'), ('CANDIDATE', 'RETIRED'),
            ('SHADOW', 'STAGING'), ('SHADOW', 'RETIRED'),
            ('STAGING', 'PRODUCTION'), ('STAGING', 'RETIRED'),
            ('PRODUCTION', 'FLAGGED'), ('PRODUCTION', 'RETIRED'), ('PRODUCTION', 'SHADOW'),
            ('FLAGGED', 'PRODUCTION'), ('FLAGGED', 'RETIRED'))),
    CONSTRAINT model_registry_transitions_demotion CHECK (
        (path = 'demotion') = (from_state IS NOT DISTINCT FROM 'PRODUCTION' AND to_state = 'SHADOW')),
    CONSTRAINT model_registry_transitions_backfill CHECK (backfilled = (path = 'backfill')),
    CONSTRAINT model_registry_transitions_clock CHECK (backfilled OR transitioned_at IS NOT NULL)
)
"""

TRANSITIONS_INDEX = """
CREATE INDEX IF NOT EXISTS idx_model_registry_transitions_model
    ON model_registry_transitions (model_id, id)
"""

APPEND_ONLY_FUNCTION = """
CREATE OR REPLACE FUNCTION model_registry_transitions_append_only()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'model_registry_transitions is append-only: % refused', TG_OP;
END;
$$ LANGUAGE plpgsql
"""

GUARD_FUNCTION = """
CREATE OR REPLACE FUNCTION model_registry_guard_state()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.id IS DISTINCT FROM OLD.id THEN
        RAISE EXCEPTION 'model_registry: id % cannot change', OLD.id;
    END IF;
    IF NEW.state IS DISTINCT FROM OLD.state AND NOT EXISTS (
        SELECT 1 FROM model_registry_transitions t
         WHERE t.model_id = NEW.id
           AND t.from_state = OLD.state
           AND t.to_state = NEW.state
           AND t.txid = pg_current_xact_id()::text) THEN
        RAISE EXCEPTION 'model_registry %: state % -> % refused: a state change must be logged in '
                        'model_registry_transitions in the same transaction (use governance.registry.ModelRegistry)',
                        OLD.id, OLD.state, NEW.state;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql
"""

LOG_INSERT_FUNCTION = """
CREATE OR REPLACE FUNCTION model_registry_log_insert()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO model_registry_transitions
        (model_id, from_state, to_state, path, operator, reason, gate_result)
    VALUES
        (NEW.id, NULL, NEW.state, 'created', 'insert by role ' || current_user,
         'row created in state ' || NEW.state,
         jsonb_build_object('passed', NULL, 'gated', false,
                            'details', jsonb_build_array('created by INSERT; no gate applies')));
    RETURN NULL;
END;
$$ LANGUAGE plpgsql
"""

# CREATE OR REPLACE TRIGGER (PostgreSQL 14+) rather than DROP + CREATE: on a re-apply DROP TRIGGER takes ACCESS
# EXCLUSIVE on the table, which would block readers of model_registry; CREATE OR REPLACE takes SHARE ROW EXCLUSIVE.
LOG_TRIGGERS = (
    """CREATE OR REPLACE TRIGGER model_registry_transitions_no_mutation
    BEFORE UPDATE OR DELETE ON model_registry_transitions
    FOR EACH ROW EXECUTE FUNCTION model_registry_transitions_append_only()""",
    """CREATE OR REPLACE TRIGGER model_registry_transitions_no_truncate
    BEFORE TRUNCATE ON model_registry_transitions
    FOR EACH STATEMENT EXECUTE FUNCTION model_registry_transitions_append_only()""",
)

# These two attach to model_registry itself, so they need the TRIGGER privilege on it.
REGISTRY_TRIGGERS = (
    """CREATE OR REPLACE TRIGGER model_registry_guard_state
    BEFORE UPDATE ON model_registry
    FOR EACH ROW EXECUTE FUNCTION model_registry_guard_state()""",
    """CREATE OR REPLACE TRIGGER model_registry_log_insert
    AFTER INSERT ON model_registry
    FOR EACH ROW EXECUTE FUNCTION model_registry_log_insert()""",
)

# One row per model_registry row that has no history yet. Not in schema.sql (a fresh model_registry is empty).
BACKFILL = """
INSERT INTO model_registry_transitions
    (model_id, from_state, to_state, path, operator, reason, gate_result, transitioned_at, backfilled)
SELECT m.id, NULL, m.state, 'backfill', 'migration model_reg_transitions_20261222',
       CASE
           WHEN m.state = 'PRODUCTION' AND m.promoted_at IS NULL THEN
               'found in PRODUCTION with no promoted_at: it reached PRODUCTION outside '
               || 'ModelRegistry.transition(), by an unlogged write; how and when are unknown'
           WHEN m.state = 'PRODUCTION' THEN
               'found in PRODUCTION; promoted_at is set (promoted_by ' || coalesce(m.promoted_by, 'not recorded')
               || '); the transitions before it were not logged'
           WHEN m.state = 'RETIRED' THEN
               'found in RETIRED (retire_reason ' || coalesce(m.retire_reason, 'not recorded')
               || '); the transitions before it were not logged'
           WHEN m.state = 'CANDIDATE' THEN
               'found in CANDIDATE, the state rows are created in; no transition was made'
           ELSE
               'found in ' || m.state || '; the transitions that reached it were not logged'
       END,
       jsonb_build_object('passed', NULL, 'gated', false,
                          'details', jsonb_build_array('backfilled: no gate result was recorded')),
       CASE m.state
           WHEN 'CANDIDATE' THEN m.created_at
           WHEN 'PRODUCTION' THEN m.promoted_at
           WHEN 'RETIRED' THEN m.retired_at
       END,
       TRUE
FROM model_registry m
WHERE NOT EXISTS (SELECT 1 FROM model_registry_transitions t WHERE t.model_id = m.id)
ORDER BY m.id
"""

GRANTS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT SELECT, INSERT ON model_registry_transitions TO grid';
        EXECUTE 'GRANT USAGE, SELECT ON SEQUENCE model_registry_transitions_id_seq TO grid';
    END IF;
END
$$
"""

CAN_TRIGGER = "SELECT has_table_privilege('model_registry', 'TRIGGER')"


def upgrade() -> None:
    # Fail the deploy fast rather than wait behind an open model_registry writer (the repo's 5 s convention).
    op.execute(LOCK_TIMEOUT)
    op.execute(WRITE_LOCK)
    op.execute(TRANSITIONS_TABLE)
    op.execute(TRANSITIONS_INDEX)
    op.execute(APPEND_ONLY_FUNCTION)
    op.execute(GUARD_FUNCTION)
    op.execute(LOG_INSERT_FUNCTION)
    for statement in LOG_TRIGGERS:
        op.execute(statement)
    op.execute(BACKFILL)
    # Offline (--sql) mode has no connection to ask; emit the triggers and let the reader run them.
    if op.get_context().as_sql or op.get_bind().execute(text(CAN_TRIGGER)).scalar():
        for statement in REGISTRY_TRIGGERS:
            op.execute(statement)
    else:
        log.warning(
            "model_registry_transitions: this role cannot create triggers on model_registry, so the state guard "
            "and the insert log are not installed. ModelRegistry still logs every change. Run as the owner of "
            "model_registry: %s",
            "; ".join(" ".join(s.split()) for s in REGISTRY_TRIGGERS),
        )
    op.execute(GRANTS)


def downgrade() -> None:
    op.execute(LOCK_TIMEOUT)
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM model_registry_transitions WHERE NOT backfilled) THEN
                RAISE EXCEPTION 'downgrade refused: model_registry_transitions holds logged state changes, '
                                'and dropping it would destroy them';
            END IF;
        END
        $$
        """
    )
    op.execute("DROP TRIGGER IF EXISTS model_registry_guard_state ON model_registry")
    op.execute("DROP TRIGGER IF EXISTS model_registry_log_insert ON model_registry")
    op.execute("DROP TABLE IF EXISTS model_registry_transitions")
    op.execute("DROP FUNCTION IF EXISTS model_registry_guard_state()")
    op.execute("DROP FUNCTION IF EXISTS model_registry_log_insert()")
    op.execute("DROP FUNCTION IF EXISTS model_registry_transitions_append_only()")
