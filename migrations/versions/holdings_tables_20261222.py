"""Create the 13F holdings table and the deal-overlap table where they are missing.

Revision ID: holdings_tables_20261222
Revises: model_reg_transitions_20261222

Why
---
``institutional_holdings`` and ``holder_deal_overlap`` came only from
``migrations/0020_institutional_holdings.sql`` and
``migrations/0034_holder_deal_overlap.sql``. Those were applied to griddb by
hand (``migrations/RAW_SQL_LEDGER.md``) and nothing else runs them, so a
database built from ``schema.sql`` and alembic had neither table. The live 13F
writer then failed there, and its readers returned nothing.

What upgrade() does
-------------------
For each table: if it exists, nothing at all. Otherwise it creates the table
and its indexes from the raw file's own statements
(``tests/test_holdings_tables_migration.py`` keeps the two equal) and grants
the ``grid`` role what the raw file grants. No row is written.

An existing table is skipped as a whole, not re-run with ``IF NOT EXISTS``:
on griddb it may belong to the role that applied the raw file, and PostgreSQL
refuses ``CREATE INDEX IF NOT EXISTS`` to a role that does not own the table
even when the index is already there. That would fail the deploy.

downgrade() does nothing. It cannot tell a table that this revision created
from one that was there before, and either may hold filings.
"""

import logging

from alembic import op
from sqlalchemy import text

revision = "holdings_tables_20261222"
down_revision = "model_reg_transitions_20261222"
branch_labels = None
depends_on = None

log = logging.getLogger("alembic.runtime.migration")

INSTITUTIONAL_HOLDINGS = """
CREATE TABLE IF NOT EXISTS institutional_holdings (
    id            BIGSERIAL PRIMARY KEY,
    cik           TEXT,
    holder_name   TEXT NOT NULL,
    ticker        TEXT NOT NULL,
    cusip         TEXT,
    shares_held   BIGINT,
    value_usd     NUMERIC,
    report_date   DATE NOT NULL,
    filed_date    DATE,
    source        TEXT DEFAULT 'sec_13f',
    created_at    TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_inst_holdings_ticker
    ON institutional_holdings (ticker);
CREATE INDEX IF NOT EXISTS ix_inst_holdings_cik
    ON institutional_holdings (cik);
CREATE INDEX IF NOT EXISTS ix_inst_holdings_report_date
    ON institutional_holdings (report_date DESC);
CREATE INDEX IF NOT EXISTS ix_inst_holdings_holder_ticker
    ON institutional_holdings (holder_name, ticker);

-- Dedupe guard: one row per (holder, ticker, report_date).
CREATE UNIQUE INDEX IF NOT EXISTS ux_inst_holdings_holder_ticker_date
    ON institutional_holdings (holder_name, ticker, report_date);
"""

HOLDER_DEAL_OVERLAP = """
CREATE TABLE IF NOT EXISTS holder_deal_overlap (
    id                            SERIAL PRIMARY KEY,
    deal_announcement_date        DATE NOT NULL,
    acquirer_ticker               TEXT NOT NULL,
    target_ticker                 TEXT NOT NULL,
    filer_name                    TEXT NOT NULL,
    acquirer_position_value_usd   NUMERIC,
    target_position_value_usd     NUMERIC,
    holding_report_date           DATE,
    days_before_announcement      INT,
    pre_position_flag             BOOLEAN DEFAULT false,
    quick_exit_flag               BOOLEAN DEFAULT false,
    narrative                     TEXT,
    as_of                         TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (deal_announcement_date, acquirer_ticker, target_ticker, filer_name)
);

CREATE INDEX IF NOT EXISTS idx_holder_overlap_filer
    ON holder_deal_overlap(filer_name);
CREATE INDEX IF NOT EXISTS idx_holder_overlap_pre
    ON holder_deal_overlap(pre_position_flag) WHERE pre_position_flag = true;
CREATE INDEX IF NOT EXISTS idx_holder_overlap_acquirer
    ON holder_deal_overlap(acquirer_ticker);
CREATE INDEX IF NOT EXISTS idx_holder_overlap_target
    ON holder_deal_overlap(target_ticker);
CREATE INDEX IF NOT EXISTS idx_holder_overlap_deal_date
    ON holder_deal_overlap(deal_announcement_date DESC);
"""

TABLES = {
    "institutional_holdings": INSTITUTIONAL_HOLDINGS,
    "holder_deal_overlap": HOLDER_DEAL_OVERLAP,
}

# The GRANT footer of the two raw files, for a database that has the role.
GRANTS = {
    "institutional_holdings": """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT ALL ON institutional_holdings TO grid';
        EXECUTE 'GRANT USAGE, SELECT ON SEQUENCE institutional_holdings_id_seq TO grid';
    END IF;
END
$$
""",
    "holder_deal_overlap": """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT ALL ON holder_deal_overlap TO grid';
        EXECUTE 'GRANT USAGE, SELECT ON SEQUENCE holder_deal_overlap_id_seq TO grid';
    END IF;
END
$$
""",
}


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    bind = op.get_bind()
    for table, ddl in TABLES.items():
        if bind.execute(text("SELECT to_regclass(:name)"), {"name": table}).scalar() is not None:
            log.info("%s is already here; left as it is", table)
            continue
        op.execute(ddl)
        op.execute(GRANTS[table])


def downgrade() -> None:
    """Nothing: see the module docstring."""
