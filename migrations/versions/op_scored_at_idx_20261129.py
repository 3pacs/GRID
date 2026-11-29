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
backfilled rows alike. The index covers every verdict: 130 stored postmortems belong to predictions
later rescored as hits, and the readers keep them.

What upgrade() guarantees
-------------------------
The shape is decided and confirmed by ``oracle.scored_at_index.index_status`` (on
``oracle_predictions``, btree, the single key ``scored_at``, no predicate, valid and ready):

* ``ready``: nothing to do.
* ``absent``: built CONCURRENTLY, then confirmed ``ready`` or the migration raises.
* ``invalid`` (the exact shape, left by an interrupted concurrent build): dropped CONCURRENTLY and
  rebuilt, then confirmed. An index still being built by another session (a manual run, a second
  deploy) also reads ``invalid``: the drop then waits for that build (up to ``LOCK_WAIT``) and
  rebuilds it, which is wasteful, not harmful; the deploy concurrency group makes it unlikely.
* ``wrong`` (an index of this name with another shape or on another table): the migration raises
  and drops nothing. An operator decides what that index is.
* No ``oracle_predictions`` table (a schema.sql replay, or a database migrated before the Oracle's
  first start): nothing to index, so nothing is done. The Oracle's ``_ensure_tables`` creates the
  index in the same transaction as the new, empty table, and refuses to start unless the result is
  ``ready`` (a same-name relation elsewhere is left in place, not dropped) (``tests/test_oracle_pred_scored_at_idx_
  migration_pg.py`` runs that path). On an existing table it never builds inline.

Cost and timing (operator, read this)
-------------------------------------
* ``oracle_predictions`` is about 6.8 GB and 2.3 M rows. A concurrent build takes no lock that
  blocks reads or writes. It scans the table twice and waits, between phases, for every transaction
  older than it.
* Bounds: ``statement_timeout = STATEMENT_WAIT`` (30 min) caps each statement's wall clock, the
  whole build included. ``lock_timeout = LOCK_WAIT`` (10 min) caps each single lock or
  old-transaction wait inside it; it is per acquisition, not a total. If either fires, the migration
  fails, ``alembic upgrade head`` exits non-zero, and the deploy stops before it repoints. A failure
  before the index enters the catalog leaves nothing; a later one leaves it ``invalid``, which the
  next run rebuilds.
* Before deploying, finish or pause the postmortem backfill and any long Hermes job (each is an
  older transaction the build must outlive).
* Progress: ``SELECT phase, blocks_done, blocks_total, lockers_done, lockers_total FROM
  pg_stat_progress_create_index``. Abort by hand: ``pg_cancel_backend(<pid>)`` from that view,
  with the same outcome as a timeout. Done means the exact postcondition, not only the validity
  flags: ``python -m oracle.scored_at_index`` prints ``ready`` and exits 0 (it runs
  ``index_status``: table, btree, single key ``scored_at``, no predicate, valid and ready); it
  exits 1 for any other status and 2 when there is no ``oracle_predictions`` table yet.

Downgrade drops the index (``CONCURRENTLY``, with the same bounds) only when it has this index's
exact shape. No data is touched either way.
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from oracle.scored_at_index import DEFINITION, INDEX_NAME, index_status, table_exists

revision = "op_scored_at_idx_20261129"
down_revision = "hermes_repair_events_20261128"
branch_labels = None
depends_on = None

# Wall-clock cap on each statement, the concurrent build included.
STATEMENT_WAIT = "30min"
# Cap on each single lock or older-transaction wait inside the build (per acquisition).
LOCK_WAIT = "10min"


def upgrade() -> None:
    conn = op.get_bind()
    if not table_exists(conn):
        return
    state = index_status(conn)
    if state == "ready":
        return
    if state == "wrong":
        raise RuntimeError(
            f"{INDEX_NAME} exists with a different definition than {DEFINITION} (or on another table); "
            "not dropping it. Inspect it (pg_get_indexdef) and resolve by hand, then rerun."
        )
    with op.get_context().autocommit_block():
        conn.execute(text(f"SET statement_timeout = '{STATEMENT_WAIT}'"))
        conn.execute(text(f"SET lock_timeout = '{LOCK_WAIT}'"))
        try:
            if state == "invalid":
                conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX_NAME}"))
            conn.execute(text(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {INDEX_NAME} {DEFINITION}"))
        finally:
            conn.execute(text("RESET statement_timeout"))
            conn.execute(text("RESET lock_timeout"))
    final = index_status(conn)
    if final != "ready":
        raise RuntimeError(f"{INDEX_NAME} is {final!r} after the build, not 'ready'; the release must not repoint")


def downgrade() -> None:
    conn = op.get_bind()
    if index_status(conn) not in ("ready", "invalid"):
        return
    with op.get_context().autocommit_block():
        # The same bounds as upgrade: a concurrent drop also waits for older transactions.
        conn.execute(text(f"SET statement_timeout = '{STATEMENT_WAIT}'"))
        conn.execute(text(f"SET lock_timeout = '{LOCK_WAIT}'"))
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX_NAME}"))
        finally:
            conn.execute(text("RESET statement_timeout"))
            conn.execute(text("RESET lock_timeout"))
