"""Add ``risk_breaker_state.order_book``: what GRID has at risk at each venue.

Revision ID: risk_order_book_20261229
Revises: risk_breaker_state_20261229

Why
---
The exposure limit saw one order at a time. ``oracle.order_book`` now reserves
each real order before it is sent and keeps holdings at cost, in the same row
and under the same lock as the kill switch.

upgrade() adds the column and allows the new event kind ``order``. The book
starts empty and not opened: this revision cannot know what is held at each
venue. New real orders stay blocked until a person has entered it with
``scripts/kill_switch.py opening``. Exits and paper trades are not.

downgrade() keeps the column. Dropping it would forget open orders.
"""

from alembic import op

revision = "risk_order_book_20261229"
down_revision = "risk_breaker_state_20261229"
branch_labels = None
depends_on = None

STATEMENTS = (
    "ALTER TABLE risk_breaker_state ADD COLUMN IF NOT EXISTS order_book JSONB NOT NULL "
    "DEFAULT '{\"orders\": {}, \"holdings\": {}, \"clocks\": {}, \"opened\": \"\"}'",
    "ALTER TABLE risk_breaker_events DROP CONSTRAINT IF EXISTS risk_breaker_events_kind_check",
    "ALTER TABLE risk_breaker_events ADD CONSTRAINT risk_breaker_events_kind_check "
    "CHECK (kind IN ('stop', 'reset', 'outcome', 'folder', 'order'))",
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    pass
