"""Create the archive and the quarter marks a 13F holdings replacement writes.

Revision ID: holdings_replace_20261228
Revises: opt_rec_entry_ref_20261229

Why
---
``institutional_holdings`` keeps only the newest value of a row. Before
``ingestion/altdata/replace_13f_holdings.py`` puts a rebuilt quarter in place of
a stored one, each row it changes needs a place where its old version stays,
with the time it was stored and the time it was replaced. The quarters that
could not be read again need a mark that says so.

What upgrade() does
-------------------
Creates two empty tables. ``institutional_holdings`` is not read or changed.

downgrade() does nothing: the archive is the only copy of the replaced rows.
"""

from alembic import op

revision = "holdings_replace_20261228"
down_revision = "opt_rec_entry_ref_20261229"
branch_labels = None
depends_on = None

REPLACED = """
CREATE TABLE IF NOT EXISTS institutional_holdings_replaced (
    run_id       TEXT NOT NULL,
    row_id       BIGINT NOT NULL,      -- institutional_holdings.id
    change       TEXT NOT NULL CHECK (change IN ('updated', 'deleted', 'inserted')),
    cik          TEXT NOT NULL,        -- for 'inserted' the row that was added, otherwise the row as it was
    report_date  DATE NOT NULL,
    holder_name  TEXT NOT NULL,
    ticker       TEXT NOT NULL,
    cusip        TEXT,
    shares_held  BIGINT,
    value_usd    NUMERIC,
    filed_date   DATE,
    source       TEXT,
    created_at   TIMESTAMPTZ,
    replaced_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, row_id)
)
"""

REPLACED_INDEX = """
CREATE INDEX IF NOT EXISTS ix_inst_holdings_replaced_quarter
    ON institutional_holdings_replaced (cik, report_date)
"""

CHECKS = """
CREATE TABLE IF NOT EXISTS institutional_holdings_checks (
    cik          TEXT NOT NULL,
    report_date  DATE NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('replaced', 'unverified')),
    reason       TEXT,
    filed_date   DATE,                 -- the mark covers rows filed up to here, not a later filing's
    before_sha   TEXT NOT NULL,        -- fingerprint of the quarter's stored rows when it was marked
    after_sha    TEXT NOT NULL,        -- and right after; undo needs the quarter to be exactly this
    rebuild_sha  TEXT NOT NULL,        -- the rebuild's record and rows this was decided on
    run_id       TEXT NOT NULL,
    checked_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (cik, report_date)
)
"""

GRANTS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT SELECT, INSERT ON institutional_holdings_replaced TO grid';
        EXECUTE 'GRANT SELECT, INSERT, UPDATE, DELETE ON institutional_holdings_checks TO grid';
    END IF;
END
$$
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in (REPLACED, REPLACED_INDEX, CHECKS, GRANTS):
        op.execute(statement)


def downgrade() -> None:
    pass
