"""options_recommendations.settle_basis: the price a recommendation settled on (GRID #1583).

Revision ID: opt_rec_settle_basis_20261211
Revises: gateway_decision_rec_20261211

Why
---
``trading/options_tracker.py`` settled an expired recommendation on the
newest ``options_daily_signals`` spot near the expiry. That spot is the last
capture of the day, often intraday, and not the official close. Measured
read-only on 2026-12-11 over the 771 scored rows: 754 have a settled close
for their expiry session under the live grading rule
(``evaluation/realized_outcomes.py``, ``oracle_expiry_close_v3``), and 17 do
not.

The scorer now settles on that settled close. Only when there is simply no
close after the grace period (not a close the grader refused, and no split
since the recommendation was generated) does it fall back to the old chain.
Which price it used is written in ``settle_basis``. Rows scored before this column existed kept
NULL here. The owner later ruled to backfill them from evidence (#1583, 2026-12-12): see
``opt_rec_basis_legacy_20261212``.

What upgrade() does
-------------------
Adds the nullable TEXT column ``settle_basis`` (no default, no rewrite of
the table) with a CHECK on the known values, and a column comment.

downgrade() refuses while any row has a ``settle_basis``, so a downgrade
never deletes a stored basis; otherwise it drops the column.
"""

import sqlalchemy as sa
from alembic import op

revision = "opt_rec_settle_basis_20261211"
down_revision = "gateway_decision_rec_20261211"
branch_labels = None
depends_on = None

SETTLE_BASES = ("settled_close", "options_capture", "raw_close_window", "yfinance_download")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    op.execute("ALTER TABLE options_recommendations ADD COLUMN IF NOT EXISTS settle_basis TEXT")
    op.execute("ALTER TABLE options_recommendations DROP CONSTRAINT IF EXISTS options_recommendations_settle_basis_check")
    op.execute(
        "ALTER TABLE options_recommendations ADD CONSTRAINT options_recommendations_settle_basis_check"
        " CHECK (settle_basis IS NULL OR settle_basis IN"
        " ('settled_close', 'options_capture', 'raw_close_window', 'yfinance_download'))"
    )
    op.execute(
        "COMMENT ON COLUMN options_recommendations.settle_basis IS "
        "'GRID#1583: the price the outcome settled on. settled_close = the expiry session''s settled "
        "close under the live grading rule (evaluation/realized_outcomes.py); options_capture (newest "
        "options_daily_signals spot within 4 days, often intraday), raw_close_window, "
        "yfinance_download = the fallback chain, used only when no settled close exists after the "
        "grace period. NULL = scored before this column existed (unknown).'"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    bind = op.get_bind()
    has_column = bind.execute(sa.text(
        "SELECT 1 FROM information_schema.columns"
        " WHERE table_schema = current_schema()"
        " AND table_name = 'options_recommendations' AND column_name = 'settle_basis'"
    )).scalar()
    if has_column:
        op.execute("LOCK TABLE options_recommendations IN ACCESS EXCLUSIVE MODE")
        rows = bind.execute(sa.text(
            "SELECT COUNT(*) FROM options_recommendations WHERE settle_basis IS NOT NULL"
        )).scalar()
        if rows:
            raise RuntimeError(
                f"downgrade refused: {rows} options_recommendations rows record a settle_basis"
            )
    op.execute("ALTER TABLE options_recommendations DROP CONSTRAINT IF EXISTS options_recommendations_settle_basis_check")
    op.execute("ALTER TABLE options_recommendations DROP COLUMN IF EXISTS settle_basis")
