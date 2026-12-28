"""Create ``trade_signal_trust_events`` and the ``trade_signal_trust`` view.

Revision ID: trade_signal_trust_20261224
Revises: regime_label_retire_20261222

Why
---
After a losing trade ``intelligence.trust_scorer`` wrote to a table
``source_trust`` that nothing created, so every write failed and was dropped.

What upgrade() does
-------------------
Creates one append-only table, one row per losing trade and signal that was
wrong on it (owner decision 2026-12-23: only the wrong signals lose trust).
The primary key makes a redelivered event a no-op. The view adds the rows up:
0.5 plus the changes, held between 0 and 1. No existing row is read or written.

Read the view with care. Only losing trades write here, so a trust can only
fall, and a signal used on many trades falls further than one used on few. It
is a record. Nothing in GRID reads it, and nothing should size or gate a trade
on it before winning trades count too.

downgrade() drops the view and keeps the table, which may hold history.
"""

from alembic import op

revision = "trade_signal_trust_20261224"
down_revision = "regime_label_retire_20261222"
branch_labels = None
depends_on = None

TABLE = """
CREATE TABLE IF NOT EXISTS trade_signal_trust_events (
    prediction_id  UUID NOT NULL,
    signal         TEXT NOT NULL,
    delta          NUMERIC NOT NULL,
    notes          TEXT,
    recorded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (prediction_id, signal)
)
"""

INDEX = """
CREATE INDEX IF NOT EXISTS ix_trade_signal_trust_events_signal
    ON trade_signal_trust_events (signal)
"""

VIEW = """
CREATE OR REPLACE VIEW trade_signal_trust AS
SELECT signal,
       GREATEST(0, LEAST(1, 0.5 + SUM(delta))) AS trust_score,
       COUNT(*)                                AS events,
       MAX(recorded_at)                        AS last_updated
FROM trade_signal_trust_events
GROUP BY signal
"""

GRANTS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT SELECT, INSERT ON trade_signal_trust_events TO grid';
        EXECUTE 'GRANT SELECT ON trade_signal_trust TO grid';
    END IF;
END
$$
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in (TABLE, INDEX, VIEW, GRANTS):
        op.execute(statement)


def downgrade() -> None:
    op.execute("DROP VIEW IF EXISTS trade_signal_trust")
