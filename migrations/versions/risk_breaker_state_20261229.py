"""Create ``risk_breaker_state``: the overall kill switch, kept across restarts.

Revision ID: risk_breaker_state_20261229
Revises: confidence_admin_cells_20261229

Why
---
``oracle.risk.get_global_circuit_breaker`` kept the kill switch, its cooldown
and the day's losses in process memory. Every deploy restarts grid-api and
grid-hermes, so every deploy cleared them.

What upgrade() does
-------------------
Creates a one-row table and puts that row in, switched off, and the table of
every change to it. No process can hold a stop when this first runs: before
this revision no code outside tests called ``activate_kill_switch`` or the
breaker's ``record_outcome``, the only two ways to set one, and there was no
command or endpoint for it. The same must be checked on the live tree before
the first run (``.coordination``, "Before the merge"). The row has to exist:
``oracle.breaker_store`` treats a missing row as stopped, so a row that is lost
later stops new tickets. A re-run never touches a row that is there.

downgrade() keeps both tables. Dropping them would forget a stop.
"""

from alembic import op

revision = "risk_breaker_state_20261229"
down_revision = "confidence_admin_cells_20261229"
branch_labels = None
depends_on = None

TABLE = """
CREATE TABLE IF NOT EXISTS risk_breaker_state (
    id            SMALLINT PRIMARY KEY CHECK (id = 1),
    halted        BOOLEAN NOT NULL,
    halt_reason   TEXT NOT NULL DEFAULT '',
    last_halt_at  TIMESTAMPTZ,
    pnl_day       DATE,
    daily_pnl     DOUBLE PRECISION NOT NULL DEFAULT 0,
    total_pnl     DOUBLE PRECISION NOT NULL DEFAULT 0,
    positions     JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(positions) = 'object'),
    folder_ready  BOOLEAN NOT NULL DEFAULT FALSE,
    changed_by    TEXT NOT NULL DEFAULT '',
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
"""

EVENTS = """
CREATE TABLE IF NOT EXISTS risk_breaker_events (
    id             UUID PRIMARY KEY,
    kind           TEXT NOT NULL CHECK (kind IN ('stop', 'reset', 'outcome', 'folder')),
    reason         TEXT NOT NULL,
    changed_by     TEXT NOT NULL,
    regime         TEXT NOT NULL DEFAULT '',
    pnl            DOUBLE PRECISION NOT NULL DEFAULT 0,
    position_delta DOUBLE PRECISION NOT NULL DEFAULT 0,
    price          DOUBLE PRECISION NOT NULL DEFAULT 0,
    event_at       TIMESTAMPTZ NOT NULL,
    saved_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
"""

FIRST_ROW = """
INSERT INTO risk_breaker_state (id, halted, changed_by)
VALUES (1, FALSE, 'risk_breaker_state_20261229')
ON CONFLICT (id) DO NOTHING
"""

GRANTS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT SELECT, INSERT, UPDATE ON risk_breaker_state TO grid';
        EXECUTE 'GRANT SELECT, INSERT ON risk_breaker_events TO grid';
    END IF;
END
$$
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in (TABLE, EVENTS, FIRST_ROW, GRANTS):
        op.execute(statement)


def downgrade() -> None:
    pass
