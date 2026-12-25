"""The decision journal guard also covers ``id`` and ``source_contract_id``.

Revision ID: journal_guard_ids_20261224
Revises: trade_signal_trust_20261224

Why
---
``enforce_journal_immutability`` refuses an edit to every column a decision was
made with, but let two others through: ``id``, which other tables cite, and
``source_contract_id``, the contract event the row was opened from. Rewriting
either one would tie a recorded decision, and its outcome, to something else.
Nothing in GRID updates them (owner decision 2026-12-23: lock both).

What upgrade() does
-------------------
Replaces that one function. The trigger already calls it by name, so it isn't
touched, and no row is read or written. ``source_contract_id`` came from a file
applied by hand (``migrations/0040``); a database that never had it gets the
column and its index first, because the guard can't name a missing column.

Replacing a function takes its owner. Deploy runs this as the application role;
where that role doesn't own the function or the table, the upgrade changes
nothing and logs a warning with the statement to run as the owner. The revision
is stamped either way, so on such a database the stamp doesn't mean the columns
are locked. The same goes for a journal whose trigger is missing or disabled:
the upgrade warns, and the owner puts the trigger back.

downgrade() keeps the stricter guard: no older code edits either column.
"""

import logging

from alembic import op
from sqlalchemy import text

revision = "journal_guard_ids_20261224"
down_revision = "trade_signal_trust_20261224"
branch_labels = None
depends_on = None

log = logging.getLogger("alembic.runtime.migration")

# Both statements also appear verbatim in schema.sql (tests/test_journal_guard_ids_pg.py).
ADD_COLUMN = "ALTER TABLE decision_journal ADD COLUMN IF NOT EXISTS source_contract_id UUID"
ADD_INDEX = """CREATE INDEX IF NOT EXISTS idx_decision_journal_source_contract
    ON decision_journal (source_contract_id)"""

GUARD_FUNCTION = """
CREATE OR REPLACE FUNCTION enforce_journal_immutability()
RETURNS TRIGGER AS $$
BEGIN
    -- Check each immutable column; raise if any changed
    IF OLD.id IS DISTINCT FROM NEW.id THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify id';
    END IF;
    IF OLD.source_contract_id IS DISTINCT FROM NEW.source_contract_id THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify source_contract_id';
    END IF;
    IF OLD.decision_timestamp IS DISTINCT FROM NEW.decision_timestamp THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify decision_timestamp';
    END IF;
    IF OLD.model_version_id IS DISTINCT FROM NEW.model_version_id THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify model_version_id';
    END IF;
    IF OLD.inferred_state IS DISTINCT FROM NEW.inferred_state THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify inferred_state';
    END IF;
    IF OLD.state_confidence IS DISTINCT FROM NEW.state_confidence THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify state_confidence';
    END IF;
    IF OLD.transition_probability IS DISTINCT FROM NEW.transition_probability THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify transition_probability';
    END IF;
    IF OLD.contradiction_flags IS DISTINCT FROM NEW.contradiction_flags THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify contradiction_flags';
    END IF;
    IF OLD.grid_recommendation IS DISTINCT FROM NEW.grid_recommendation THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify grid_recommendation';
    END IF;
    IF OLD.baseline_recommendation IS DISTINCT FROM NEW.baseline_recommendation THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify baseline_recommendation';
    END IF;
    IF OLD.action_taken IS DISTINCT FROM NEW.action_taken THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify action_taken';
    END IF;
    IF OLD.counterfactual IS DISTINCT FROM NEW.counterfactual THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify counterfactual';
    END IF;
    IF OLD.operator_confidence IS DISTINCT FROM NEW.operator_confidence THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify operator_confidence';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql
"""

HAS_COLUMN = """
SELECT EXISTS (
    SELECT 1 FROM pg_attribute
    WHERE attrelid = to_regclass('decision_journal') AND attname = 'source_contract_id' AND NOT attisdropped
)
"""

MAY_REPLACE = """
SELECT pg_has_role(c.relowner, 'USAGE') AND pg_has_role(p.proowner, 'USAGE')
FROM pg_class c, pg_proc p
WHERE c.oid = to_regclass('decision_journal')
  AND p.oid = to_regprocedure('enforce_journal_immutability()')
"""

# tgtype 19 = BEFORE (2) + UPDATE (16) + FOR EACH ROW (1). O and A fire in a normal session.
TRIGGER_ACTIVE = """
SELECT EXISTS (
    SELECT 1 FROM pg_trigger
    WHERE tgrelid = to_regclass('decision_journal') AND NOT tgisinternal
      AND tgfoid = to_regprocedure('enforce_journal_immutability()')
      AND tgtype = 19 AND tgenabled IN ('O', 'A') AND tgqual IS NULL
)
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # Offline (--sql) mode has no connection to ask, so it emits every statement.
    offline = op.get_context().as_sql
    if not offline and not op.get_bind().execute(text(MAY_REPLACE)).scalar():
        log.warning(
            "journal_guard_ids: this role doesn't own decision_journal and enforce_journal_immutability(), so "
            "id and source_contract_id are still editable. Run as their owner: %s; %s; %s",
            ADD_COLUMN, ADD_INDEX, GUARD_FUNCTION.strip(),
        )
        return
    if offline or not op.get_bind().execute(text(HAS_COLUMN)).scalar():
        op.execute(ADD_COLUMN)
    op.execute(ADD_INDEX)
    op.execute(GUARD_FUNCTION)
    if not offline and not op.get_bind().execute(text(TRIGGER_ACTIVE)).scalar():
        log.warning(
            "journal_guard_ids: the function is in place, but no enabled BEFORE UPDATE row trigger on "
            "decision_journal calls it, so nothing is locked. If trg_journal_immutability exists but is "
            "disabled, its owner runs: ALTER TABLE decision_journal ENABLE TRIGGER trg_journal_immutability. "
            "If it is missing, its owner runs the CREATE TRIGGER statement in schema.sql."
        )


def downgrade() -> None:
    """Keeps the stricter guard; see the module note."""
