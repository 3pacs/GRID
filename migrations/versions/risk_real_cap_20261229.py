"""Add ``risk_breaker_state.real_money_cap``: the owner's cap on real money at risk.

Revision ID: risk_real_cap_20261229
Revises: risk_order_book_20261229

Why
---
A setting is read when a process starts, so after a change an older process
would go on with the old amount. In the kill switch's own row the cap is read
under the same lock as every reservation, by every process, at once. It also
keeps the amount out of the public repository.

upgrade() adds the column at 0, which means that no new real order goes out
until the owner sets it (``scripts/kill_switch.py cap``), and allows the new
event kind ``cap``. A check refuses a negative, NaN, infinite or absurd amount
typed straight into the table. downgrade() keeps the column.
"""

from alembic import op

revision = "risk_real_cap_20261229"
down_revision = "risk_order_book_20261229"
branch_labels = None
depends_on = None

STATEMENTS = (
    "ALTER TABLE risk_breaker_state ADD COLUMN IF NOT EXISTS real_money_cap DOUBLE PRECISION NOT NULL DEFAULT 0",
    "ALTER TABLE risk_breaker_state DROP CONSTRAINT IF EXISTS risk_breaker_state_real_money_cap_check",
    "ALTER TABLE risk_breaker_state ADD CONSTRAINT risk_breaker_state_real_money_cap_check "
    "CHECK (real_money_cap >= 0 AND real_money_cap < 1e12)",
    "ALTER TABLE risk_breaker_events DROP CONSTRAINT IF EXISTS risk_breaker_events_kind_check",
    "ALTER TABLE risk_breaker_events ADD CONSTRAINT risk_breaker_events_kind_check "
    "CHECK (kind IN ('stop', 'reset', 'outcome', 'folder', 'order', 'cap'))",
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    pass
