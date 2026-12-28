"""Retire the resolved_series feature regime_label.

Revision ID: regime_label_retire_20261222
Revises: holdings_tables_20261222

The macro feature ``regime_label`` stops at 2026-03-29. As of 2026-12-22, no code in
this repository writes it to resolved_series or reads it by name: the regime state
lives in ``regime_state_vectors`` (v2, recomputed 2026-12-22). Its registry row was
already not model-eligible. On 2026-12-22 the owner chose to retire it rather than
give it a writer again, so that no reader that selects non-deprecated features can
pick up a series that has been stale for nine months.

Only the two registry flags change. History in resolved_series stays untouched. An
earlier deprecation date is kept (COALESCE), not overwritten.

Downgrade is refused. Write a forward migration that names the feature and its new
writer if it is ever brought back.
"""
from alembic import op
from sqlalchemy import text

revision = "regime_label_retire_20261222"
down_revision = "holdings_tables_20261222"
branch_labels = None
depends_on = None

FEATURE = "regime_label"

_RETIRE = text(
    "UPDATE feature_registry "
    "SET model_eligible = FALSE, deprecated_at = COALESCE(deprecated_at, CURRENT_TIMESTAMP) "
    "WHERE name = :name"
)


def upgrade() -> None:
    op.get_bind().execute(_RETIRE, {"name": FEATURE})


def downgrade() -> None:
    raise RuntimeError(
        "Downgrade of regime_label_retire_20261222 is refused: the feature has no "
        "writer. Write a forward migration that names its new writer to bring it back."
    )
