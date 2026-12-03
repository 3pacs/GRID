"""oracle_prediction_rescores holds No data Rescores, with evidence, and stays append-only.

Revision ID: op_rescores_no_data_20261203
Revises: op_scored_at_idx_20261129

Why
---
A **Rescore** (GLOSSARY.md) is a later Realized outcome under a newer grading rule, kept beside
the original. ``evaluation.realized_outcomes.rescore_predictions`` runs rules as a shadow before
any live switch (ADR 0001); a rule that refuses a date as **No data** must be able to record
that, or the shadow counts only the predictions it could grade and hides its coverage cost.

Until now the table was created at run time by ``scripts/score_oracle_trades.py``
(``_RESCORE_DDL``, CREATE TABLE IF NOT EXISTS) and held only Verdicts: ``verdict`` NOT NULL and
CHECK IN ('hit', 'partial', 'miss'), and every price column NOT NULL.

What upgrade() does
-------------------
The table's shape is read first (``evaluation.rescore_table.table_status``: ``absent``,
``legacy``, ``ready`` or ``partial``). ``ready`` is a no-op; ``partial`` (a drifted or
half-applied table: any missing column, nullability, constraint, guard or trigger) is refused
before any change and never stamped; ``absent`` and ``legacy`` are upgraded, and the result must
read ``ready`` or the migration raises and rolls back. ``rescore_predictions(apply=True)`` writes
only to a ``ready`` table (the same check).

* No table yet (a fresh database: schema.sql does not create it): creates it in the
  ``_RESCORE_DDL`` shape first, so both paths end in the same place.
* Adds ``status`` (``verdict`` or ``no_data``; existing rows are Verdicts, and the default keeps
  the frozen 2026-11 CLI rescores, which do not name it, writing Verdicts), ``reason`` (the No
  data reason code) and ``evidence`` JSONB (every close vintage the outcome stands on).
* Drops NOT NULL from ``verdict``, ``entry_price``, ``actual_price``, ``actual_move_pct``,
  ``pnl_pct`` and ``price_session_date``, and binds them to ``status`` with one CHECK
  (``oracle_prediction_rescores_outcome_shape``): a Verdict row has a verdict and every price;
  a No data row has a reason and no verdict, move or PnL.
* Keeps ``score_class = 'exploratory_hindsight'``, ``official = FALSE`` and the verdict value
  CHECK, and the primary key ``(prediction_id, scoring_version)``.
* Makes append-only enforced, not just conventional: UPDATE, DELETE and TRUNCATE raise
  (``oracle_prediction_rescores_append_only_guard``). Nothing in the repository updates or
  deletes rescores.

Every existing row already satisfies the new CHECK (it is a Verdict with every price), so the
constraint is added NOT VALID and then validated, which reads the table without blocking
readers. ``lock_timeout`` 5 s, ``statement_timeout`` 10 min, all in one transaction.

Ownership: ALTER TABLE needs the table's owner. The table was created by whichever role ran the
CLI's ``--apply``. If the migrating role is not a member of the owner, upgrade raises before
changing anything and names the owner; a superuser then runs ``ALTER TABLE
oracle_prediction_rescores OWNER TO <app role>`` (or runs the migration as the owner).

Downgrade refuses while any No data row exists (the NOT NULL columns could not be restored
without deleting history). Otherwise it drops the triggers, the guard function, the CHECK and the
three columns, and restores the NOT NULLs.
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from evaluation.rescore_table import table_status

revision = "op_rescores_no_data_20261203"
down_revision = "op_scored_at_idx_20261129"
branch_labels = None
depends_on = None

TABLE = "oracle_prediction_rescores"

# The shape scripts/score_oracle_trades.py has created at run time since 2026-11-06.
_LEGACY_DDL = """
CREATE TABLE IF NOT EXISTS oracle_prediction_rescores (
    prediction_id TEXT NOT NULL,
    scoring_version TEXT NOT NULL,
    score_class TEXT NOT NULL CHECK (score_class = 'exploratory_hindsight'),
    official BOOLEAN NOT NULL DEFAULT FALSE CHECK (official = FALSE),
    prior_verdict TEXT NOT NULL,
    prior_score_notes TEXT,
    verdict TEXT NOT NULL CHECK (verdict IN ('hit', 'partial', 'miss')),
    entry_price DOUBLE PRECISION NOT NULL,
    actual_price DOUBLE PRECISION NOT NULL,
    actual_move_pct DOUBLE PRECISION NOT NULL,
    pnl_pct DOUBLE PRECISION NOT NULL,
    price_session_date DATE NOT NULL,
    price_source TEXT,
    price_pull_timestamp TIMESTAMPTZ,
    expiry_rule TEXT NOT NULL,
    notes TEXT,
    rescored_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (prediction_id, scoring_version)
)
"""


def _shape() -> tuple[str, list[str]]:
    return table_status(op.get_bind())


def _refuse(state: str, problems: list[str], when: str) -> None:
    raise RuntimeError(
        f"{TABLE} is {state} {when}: {'; '.join(problems) or 'unexpected shape'}. Nothing was "
        "changed by this step; inspect the table (\\d+ oracle_prediction_rescores) and resolve "
        "by hand, then rerun."
    )


def _require_owner() -> None:
    row = op.get_bind().execute(text(
        "SELECT c.relowner::regrole::text, pg_has_role(current_user, c.relowner, 'MEMBER') "
        "FROM pg_class c WHERE c.oid = to_regclass(:t)"
    ), {"t": TABLE}).fetchone()
    if row is not None and not row[1]:
        raise RuntimeError(
            f"{TABLE} is owned by {row[0]!r}, and the migrating role is not a member of it; "
            f"nothing was changed. A superuser runs: ALTER TABLE {TABLE} OWNER TO <app role>; "
            "then rerun the migration."
        )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '10min'")
    _require_owner()
    state, problems = _shape()
    if state == "ready":
        return  # every postcondition already holds (a rerun after a stamp)
    if state == "partial":
        _refuse(state, problems, "before upgrade")  # drifted or half-applied: never stamped
    if state == "absent":
        op.execute(_LEGACY_DDL)

    op.execute("""
        ALTER TABLE oracle_prediction_rescores
            ADD COLUMN status TEXT NOT NULL DEFAULT 'verdict'
                CONSTRAINT oracle_prediction_rescores_status_check CHECK (status IN ('verdict', 'no_data')),
            ADD COLUMN reason TEXT,
            ADD COLUMN evidence JSONB
    """)
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN verdict DROP NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN entry_price DROP NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN actual_price DROP NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN actual_move_pct DROP NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN pnl_pct DROP NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN price_session_date DROP NOT NULL")
    op.execute("""
        ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT oracle_prediction_rescores_outcome_shape CHECK (
            (status = 'verdict' AND verdict IS NOT NULL AND reason IS NULL
             AND entry_price IS NOT NULL AND actual_price IS NOT NULL
             AND actual_move_pct IS NOT NULL AND pnl_pct IS NOT NULL
             AND price_session_date IS NOT NULL)
            OR
            (status = 'no_data' AND verdict IS NULL AND reason IS NOT NULL
             AND actual_move_pct IS NULL AND pnl_pct IS NULL)
        ) NOT VALID
    """)
    op.execute("ALTER TABLE oracle_prediction_rescores VALIDATE CONSTRAINT oracle_prediction_rescores_outcome_shape")

    op.execute("""
        CREATE OR REPLACE FUNCTION oracle_prediction_rescores_append_only_guard() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'oracle_prediction_rescores is append-only: % on % refused',
                TG_OP, TG_TABLE_NAME USING ERRCODE = 'restrict_violation';
        END
        $$
    """)
    op.execute("""
        CREATE TRIGGER oracle_prediction_rescores_no_row_mutation
            BEFORE UPDATE OR DELETE ON oracle_prediction_rescores
            FOR EACH ROW EXECUTE FUNCTION oracle_prediction_rescores_append_only_guard()
    """)
    op.execute("""
        CREATE TRIGGER oracle_prediction_rescores_no_truncate
            BEFORE TRUNCATE ON oracle_prediction_rescores
            FOR EACH STATEMENT EXECUTE FUNCTION oracle_prediction_rescores_append_only_guard()
    """)
    state, problems = _shape()
    if state != "ready":
        _refuse(state, problems, "after upgrade")  # raises: the transaction rolls back


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '10min'")
    state, problems = _shape()
    if state in ("absent", "legacy"):
        return
    if state == "partial":
        _refuse(state, problems, "before downgrade")
    no_data = op.get_bind().execute(
        text("SELECT COUNT(*) FROM oracle_prediction_rescores WHERE status = 'no_data'")
    ).scalar()
    if no_data:
        raise RuntimeError(
            f"downgrade refused: {TABLE} holds {no_data} No data rows; the earlier shape cannot "
            "hold them and rescores are never deleted"
        )
    _require_owner()
    op.execute("DROP TRIGGER IF EXISTS oracle_prediction_rescores_no_truncate ON oracle_prediction_rescores")
    op.execute("DROP TRIGGER IF EXISTS oracle_prediction_rescores_no_row_mutation ON oracle_prediction_rescores")
    op.execute("DROP FUNCTION IF EXISTS oracle_prediction_rescores_append_only_guard()")
    op.execute("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT IF EXISTS oracle_prediction_rescores_outcome_shape")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN verdict SET NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN entry_price SET NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN actual_price SET NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN actual_move_pct SET NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN pnl_pct SET NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores ALTER COLUMN price_session_date SET NOT NULL")
    op.execute("ALTER TABLE oracle_prediction_rescores DROP COLUMN evidence, DROP COLUMN reason, DROP COLUMN status")
    state, problems = _shape()
    if state != "legacy":
        _refuse(state, problems, "after downgrade")
