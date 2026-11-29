"""Index oracle_predictions(scored_at), so postmortem readers start from the miss date.

Revision ID: op_scored_at_idx_20261129
Revises: hermes_repair_events_20261128

Why
---
Every windowed postmortem reader (``intelligence.postmortem.miss_on_or_after_sql``: the dashboard
count and top-5, the Lessons page, TraceEvolver, auto_improve) selects rows whose miss was scored
inside the window. Without an index on ``scored_at`` they had to start from ``trade_postmortems``
rows written inside the window and probe each one's prediction. The postmortem backfill writes
months-old misses today, so that probe set grew with every backfilled row: on 2026-11-29, after
40,513 backfilled rows, the production dashboard count took 1.09 s (0.21 s before), heading for
about 8 s with the remaining 277,386.

With this index the readers start from the predictions scored in the window (4,472 in the last 30
days on 2026-11-29), whatever was written when. Measured on a production-scale copy (2.3 M
predictions, 1.15 M postmortems): 62 ms for the count and 50 ms for the top-5, at 40 K and at 317 K
backfilled rows alike.

The index covers every verdict, not only misses: 130 stored postmortems belong to predictions
later rescored as hits, and the readers keep them exactly as before.

Cost (operator, read this)
--------------------------
* ``oracle_predictions`` is about 6.8 GB and 2.3 M rows. The index is built ``CONCURRENTLY``: it
  reads the whole table once, takes no lock that blocks reads or writes, and runs outside a
  transaction (``autocommit_block``) with no statement timeout. Expect minutes, not seconds.
* A concurrent build waits for every transaction older than it. It waits at most ``LOCK_WAIT``
  (10 minutes), then fails, leaving the index INVALID, and the deploy stops before it repoints.
  Finish or pause the postmortem backfill and any long Hermes job before deploying this revision.
* An index left INVALID by an interrupted build is dropped and rebuilt on the next run; a VALID
  one is left alone, so the upgrade is idempotent.
* A database without ``oracle_predictions`` (schema.sql replay: the Oracle creates the table on
  first start) is skipped.

Downgrade drops the index (``CONCURRENTLY``). No data is touched either way.
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

revision = "op_scored_at_idx_20261129"
down_revision = "hermes_repair_events_20261128"
branch_labels = None
depends_on = None

INDEX_NAME = "idx_oracle_pred_scored_at"
TABLE = "oracle_predictions"
DEFINITION = "ON oracle_predictions (scored_at)"
# How long the build may wait for older transactions (and locks) before it gives up.
LOCK_WAIT = "10min"


def _index_state(conn) -> str:
    """'absent', 'valid' or 'invalid'."""
    row = conn.execute(
        text("SELECT i.indisvalid FROM pg_index i WHERE i.indexrelid = to_regclass(:n)"),
        {"n": INDEX_NAME},
    ).fetchone()
    if row is None:
        return "absent"
    return "valid" if row[0] else "invalid"


def upgrade() -> None:
    conn = op.get_bind()
    if conn.execute(text("SELECT to_regclass(:t)"), {"t": TABLE}).scalar() is None:
        return
    state = _index_state(conn)
    if state == "valid":
        return
    with op.get_context().autocommit_block():
        # No statement timeout (the build reads the whole table), but a bounded wait for the
        # transactions a concurrent build must outlive: a long-running one makes the build fail
        # (the index is left INVALID, the deploy stops before it repoints, and the next run rebuilds)
        # rather than hold the deploy forever.
        conn.execute(text("SET statement_timeout = 0"))
        conn.execute(text(f"SET lock_timeout = '{LOCK_WAIT}'"))
        try:
            if state == "invalid":
                conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX_NAME}"))
            conn.execute(text(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {INDEX_NAME} {DEFINITION}"))
        finally:
            conn.execute(text("RESET statement_timeout"))
            conn.execute(text("RESET lock_timeout"))


def downgrade() -> None:
    conn = op.get_bind()
    with op.get_context().autocommit_block():
        conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX_NAME}"))
