"""Keep every received version of an earnings-call transcript.

Revision ID: transcript_versions_20261229
Revises: confidence_admin_cells_20261229

Why
---
``earnings_events`` keeps one row per ticker, event, filing date and quarter. A second
copy of a transcript replaced the first one's text and its receipt time, so a read "as of"
an earlier moment lost what GRID held then (GRID #1960).

What upgrade() does
-------------------
Creates one empty table that the database itself keeps append-only. ``earnings_events`` is
not read or changed. ``ingestion/transcript_versions.py`` is the only writer.

downgrade() does nothing: the table is the only copy of a replaced version.
"""

from alembic import op

revision = "transcript_versions_20261229"
down_revision = "confidence_admin_cells_20261229"
branch_labels = None
depends_on = None

TABLE = """
CREATE TABLE IF NOT EXISTS earnings_transcript_versions (
    id                      BIGSERIAL PRIMARY KEY,
    event_id                BIGINT NOT NULL,      -- earnings_events.id
    version_no              INTEGER NOT NULL CHECK (version_no >= 1),
    source                  TEXT NOT NULL,
    ticker                  TEXT NOT NULL,
    fiscal_quarter          TEXT NOT NULL,
    period_end              DATE NOT NULL,
    filing_date             DATE NOT NULL,        -- the matched SEC filing's date, not the call date
    fiscal_period_accession TEXT NOT NULL CHECK (btrim(fiscal_period_accession) <> ''),
    received_at             TIMESTAMPTZ NOT NULL, -- first durable receipt of this version; never moved
    receipt_basis           TEXT NOT NULL CHECK (receipt_basis IN ('provider_response', 'stored_row')),
    response                TEXT,                 -- the provider's answer as JSON; unknown for a 'stored_row'
    response_sha256         TEXT,
    full_text               TEXT NOT NULL,
    text_sha256             TEXT NOT NULL,
    raw_payload             JSONB NOT NULL,
    recorded_at             TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    CONSTRAINT earnings_transcript_versions_order UNIQUE (event_id, version_no),
    CONSTRAINT earnings_transcript_versions_text_hash
        CHECK (text_sha256 = encode(sha256(convert_to(full_text, 'UTF8')), 'hex')),
    CONSTRAINT earnings_transcript_versions_response
        CHECK ((receipt_basis = 'provider_response')
               = (response IS NOT NULL AND response_sha256 IS NOT NULL)),
    CONSTRAINT earnings_transcript_versions_response_hash
        CHECK (response_sha256 = encode(sha256(convert_to(response, 'UTF8')), 'hex')),
    CONSTRAINT earnings_transcript_versions_received CHECK (received_at <= recorded_at)
)
"""

FUNCTION = """
CREATE OR REPLACE FUNCTION earnings_transcript_versions_append_only() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'earnings_transcript_versions is append-only (% refused)', TG_OP;
END;
$$ LANGUAGE plpgsql
"""

TRIGGERS = (
    "DROP TRIGGER IF EXISTS earnings_transcript_versions_no_rewrite ON earnings_transcript_versions",
    """CREATE TRIGGER earnings_transcript_versions_no_rewrite
       BEFORE UPDATE OR DELETE ON earnings_transcript_versions
       FOR EACH ROW EXECUTE FUNCTION earnings_transcript_versions_append_only()""",
    "DROP TRIGGER IF EXISTS earnings_transcript_versions_no_truncate ON earnings_transcript_versions",
    """CREATE TRIGGER earnings_transcript_versions_no_truncate
       BEFORE TRUNCATE ON earnings_transcript_versions
       FOR EACH STATEMENT EXECUTE FUNCTION earnings_transcript_versions_append_only()""",
)

GRANTS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT SELECT, INSERT ON earnings_transcript_versions TO grid';
        EXECUTE 'GRANT USAGE, SELECT ON SEQUENCE earnings_transcript_versions_id_seq TO grid';
    END IF;
END
$$
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in (TABLE, FUNCTION, *TRIGGERS, GRANTS):
        op.execute(statement)


def downgrade() -> None:
    pass
