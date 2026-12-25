"""Create the side tables a 13F holdings rebuild writes to.

Revision ID: holdings_rebuild_20261225
Revises: journal_guard_ids_20261224

Why
---
The ``sec_13f_live`` rows of ``institutional_holdings`` were written before the
December 2026 reader fixes: values that look like thousands, option lines added
into shares, quarters taken from an amendment alone. ``ingestion/altdata/
rebuild_13f_holdings.py`` reads the filings again, and its rows need a place
where they can be compared with the stored ones first.

What upgrade() does
-------------------
Creates two empty tables for that comparison; nothing in GRID reads them.
``institutional_holdings`` is not read or changed.

downgrade() does nothing: a filled side table is hours of EDGAR reads.
"""

from alembic import op

revision = "holdings_rebuild_20261225"
down_revision = "journal_guard_ids_20261224"
branch_labels = None
depends_on = None

ROWS = """
CREATE TABLE IF NOT EXISTS institutional_holdings_rebuild (
    cik          TEXT NOT NULL,
    report_date  DATE NOT NULL,
    ticker       TEXT NOT NULL,
    holder_name  TEXT NOT NULL,
    cusip        TEXT,
    shares_held  BIGINT,
    value_usd    NUMERIC,
    reported_values TEXT,     -- JSON {accession: amount as that filing states it}, when value_usd is unknown
    filed_date   DATE,
    PRIMARY KEY (cik, report_date, ticker)
)
"""

QUARTERS = """
CREATE TABLE IF NOT EXISTS institutional_holdings_rebuild_quarters (
    cik               TEXT NOT NULL,
    report_date       DATE NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('read', 'carried', 'withheld', 'error')),
    reason            TEXT,
    accession         TEXT,
    form              TEXT,
    filed_date        DATE,
    unit_evidence     TEXT,   -- JSON: accession -> multiplier, basis, priced_lines, below_one
    rows_without_value INTEGER NOT NULL DEFAULT 0,
    option_lines      INTEGER NOT NULL DEFAULT 0,
    unmatched_lines   INTEGER NOT NULL DEFAULT 0,
    rows_written      INTEGER NOT NULL DEFAULT 0,
    stored_rows       INTEGER NOT NULL DEFAULT 0,
    rebuilt_at        TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (cik, report_date)
)
"""

GRANTS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT SELECT, INSERT ON institutional_holdings_rebuild TO grid';
        EXECUTE 'GRANT SELECT, INSERT, UPDATE ON institutional_holdings_rebuild_quarters TO grid';
    END IF;
END
$$
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in (ROWS, QUARTERS, GRANTS):
        op.execute(statement)


def downgrade() -> None:
    pass
