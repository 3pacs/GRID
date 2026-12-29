"""options_recommendations.entry_reference: the stock quote held when a recommendation was decided.

Revision ID: opt_rec_entry_ref_20261229
Revises: holdings_rebuild_20261225

A losing trade lowers trust only in the signals that were wrong about the stock's own move
(``intelligence.postmortem``), and that move starts at the price when the signal fired. The table held
only the option's price. A later lookup in ``options_capture_batches`` can't prove what was readable at
the decision, because ``registered_at`` is not the commit time. So the recommender now reads the quotes
before it stamps the decision and stores the receipt (``oracle.entry_price_policy.entry_reference``).

upgrade() adds the nullable JSONB column (no default, no rewrite of the table). Existing rows stay
NULL: unknown, and never backfilled. downgrade() refuses while any row has a reference.
"""

import sqlalchemy as sa
from alembic import op

revision = "opt_rec_entry_ref_20261229"
down_revision = "holdings_rebuild_20261225"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    op.execute("ALTER TABLE options_recommendations ADD COLUMN IF NOT EXISTS entry_reference JSONB")
    op.execute(
        "COMMENT ON COLUMN options_recommendations.entry_reference IS "
        "'The stock price the recommendation was decided on and the quote receipt read before it "
        "(oracle.entry_price_policy.entry_reference). NULL = quotes were not read, or the row is older "
        "than this column. Never backfilled.'"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("LOCK TABLE options_recommendations IN ACCESS EXCLUSIVE MODE")
    rows = op.get_bind().execute(sa.text(
        "SELECT COUNT(*) FROM options_recommendations WHERE entry_reference IS NOT NULL"
    )).scalar()
    if rows:
        raise RuntimeError(f"downgrade refused: {rows} options_recommendations rows hold an entry_reference")
    op.execute("ALTER TABLE options_recommendations DROP COLUMN IF EXISTS entry_reference")
