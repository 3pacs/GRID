"""options_recommendations.settle_basis: allow the legacy values of the #1583 backfill.

Revision ID: opt_rec_basis_legacy_20261212
Revises: opt_rec_settle_basis_20261211

Why
---
Owner's ruling on GRID #1583 (2026-12-12): "yes, backfill settle_basis on the 778 rows". Those
are the rows that existed before ``settle_basis`` did. 771 of them were scored by the old tracker
and 7 are still open; the live tracker writes the open rows' basis when it settles them.

The old tracker priced a row on the first leg of a fixed chain that had a price when it ran:
the newest ``options_daily_signals`` spot, then a ``raw_series`` YF close, then a live yfinance
download. None of these legs had a settle-gap bound. The live values mean the #1660 chain, which
is a settled close first and then fallbacks bounded to the settle gap. So the old rows get their
own values:

- ``legacy_options_capture``: shown to be the newest daily-signals spot that existed when the
  row was scored.
- ``legacy_raw_close``: shown to be the newest YF close pulled by then.
- ``unknown``: the evidence cannot show which price settled the row.

``scripts/backfill_settle_basis_1583.py`` derives each value from stored evidence and writes it.

What upgrade() does
-------------------
It replaces the CHECK on ``settle_basis`` with one that also allows the three legacy values, and
updates the column comment. No row is touched.

downgrade() refuses while any row has a legacy value. That way a downgrade never fails the
narrower CHECK and never deletes a stored basis. Otherwise it restores the narrower CHECK.
"""

import sqlalchemy as sa
from alembic import op

revision = "opt_rec_basis_legacy_20261212"
down_revision = "opt_rec_settle_basis_20261211"
branch_labels = None
depends_on = None

LIVE_BASES = ("settled_close", "options_capture", "raw_close_window", "yfinance_download")
LEGACY_BASES = ("legacy_options_capture", "legacy_raw_close", "unknown")

_DROP_CHECK = "ALTER TABLE options_recommendations DROP CONSTRAINT IF EXISTS options_recommendations_settle_basis_check"
_WIDE_CHECK = (
    "ALTER TABLE options_recommendations ADD CONSTRAINT options_recommendations_settle_basis_check"
    " CHECK (settle_basis IS NULL OR settle_basis IN"
    " ('settled_close', 'options_capture', 'raw_close_window', 'yfinance_download',"
    " 'legacy_options_capture', 'legacy_raw_close', 'unknown'))"
)
_LIVE_CHECK = (
    "ALTER TABLE options_recommendations ADD CONSTRAINT options_recommendations_settle_basis_check"
    " CHECK (settle_basis IS NULL OR settle_basis IN"
    " ('settled_close', 'options_capture', 'raw_close_window', 'yfinance_download'))"
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    op.execute(_DROP_CHECK)
    op.execute(_WIDE_CHECK)
    op.execute(
        "COMMENT ON COLUMN options_recommendations.settle_basis IS "
        "'GRID#1583: the price the outcome settled on. settled_close = the expiry session''s settled "
        "close under the live grading rule (evaluation/realized_outcomes.py); options_capture (newest "
        "options_daily_signals spot within 4 days, often intraday), raw_close_window, "
        "yfinance_download = the fallback chain, used only when no settled close exists after the "
        "grace period. legacy_options_capture / legacy_raw_close / unknown = rows scored by the old "
        "tracker before this column existed, backfilled from evidence (scripts/"
        "backfill_settle_basis_1583.py). NULL = not settled yet.'"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    bind = op.get_bind()
    op.execute("LOCK TABLE options_recommendations IN ACCESS EXCLUSIVE MODE")
    rows = bind.execute(
        sa.text("SELECT COUNT(*) FROM options_recommendations WHERE settle_basis IN :legacy")
        .bindparams(sa.bindparam("legacy", expanding=True)),
        {"legacy": list(LEGACY_BASES)},
    ).scalar()
    if rows:
        raise RuntimeError(f"downgrade refused: {rows} options_recommendations rows record a legacy settle_basis")
    op.execute(_DROP_CHECK)
    op.execute(_LIVE_CHECK)
