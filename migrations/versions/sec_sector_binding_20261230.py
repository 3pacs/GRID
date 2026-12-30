"""Match each financial list row to its own sector's filings, not to every company's.

Revision ID: sec_sector_binding_20261230
Revises: confidence_admin_cells_20261229

Why
---
``fundamental_divergence_current`` and ``sector_health_snapshots_current``
served a row only while one hash over EVERY company's SEC data was unchanged.
One company's new filing therefore hid every row until the next nightly run
(GRID #1990: the divergence list was empty for an estimated 21 to 24 hours on
4 of 9 days). Scores rank a company against its sector, so a row depends on the
companies of its sector and on no others.

What upgrade() does
-------------------
* ``sec_financial_scopes``: the exact company list a row was computed from,
  named by the hash of that list. Rows are only added.
* ``sec_scope_generation(ids)``: the hash of those companies' current SEC
  snapshots. A company with no snapshot is absent, so its first one changes it.
  TTM state is left out: both lists read annual rows only.
* ``sec_financial_list_builds``: one added row per finished build of one sector
  for one day, written in the transaction that wrote its rows. A build with no
  rows counts too: it replaces an earlier build that had some.
* ``sec_financial_list_editions``: the last build of each sector and day, and
  whether it is the newest and still current.
* Both list tables get ``sec_scope_id`` and ``sec_build_id``; ``sec_generation``
  now holds the hash for that scope. ``fundamental_divergence`` also gets
  ``computed_at``.
* Both ``_current`` views serve only rows of a current edition, so a company
  that a rebuild left out is not served from the earlier build. Divergence
  serves each sector's newest edition; sector health also keeps earlier days
  for the 30-day trend. Rows written before this have no build and stay hidden.
* ``sec_financial_list_versions``: the earlier contents of a list row, kept by
  a trigger, because a rebuild replaces the day's row.

No stored report row is changed or removed. Both lists are empty from this
migration until Hermes' next cycle rebuilds them.

downgrade() puts the old views back and drops the triggers. The added tables
and columns stay, because they hold evidence.
"""
from alembic import op

revision = "sec_sector_binding_20261230"
down_revision = "confidence_admin_cells_20261229"
branch_labels = None
depends_on = None

TABLES_SQL = """
CREATE TABLE IF NOT EXISTS sec_financial_scopes (
    scope_id   TEXT        PRIMARY KEY CHECK (scope_id ~ '^[0-9a-f]{32}$'),
    actor_ids  TEXT[]      NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sec_financial_list_builds (
    id             BIGSERIAL   PRIMARY KEY,
    list_name      TEXT        NOT NULL
                   CHECK (list_name IN ('fundamental_divergence', 'sector_health_snapshots')),
    sector         TEXT        NOT NULL,
    as_of          DATE        NOT NULL,
    scope_id       TEXT        NOT NULL REFERENCES sec_financial_scopes(scope_id),
    sec_generation TEXT        NOT NULL,
    rows_served    INTEGER     NOT NULL CHECK (rows_served >= 0),
    computed_at    TIMESTAMPTZ NOT NULL,
    built_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_sec_list_builds_latest
    ON sec_financial_list_builds(list_name, sector, as_of, id DESC);
CREATE TABLE IF NOT EXISTS sec_financial_list_versions (
    id          BIGSERIAL   PRIMARY KEY,
    list_name   TEXT        NOT NULL,
    row_id      BIGINT      NOT NULL,
    old_row     JSONB       NOT NULL,
    replaced_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS idx_sec_list_versions_row
    ON sec_financial_list_versions(list_name, row_id, id DESC)
"""

SCOPE_GENERATION_SQL = """
CREATE OR REPLACE FUNCTION sec_scope_generation(ids TEXT[]) RETURNS TEXT
LANGUAGE sql STABLE AS $$
    SELECT md5(COALESCE(
        jsonb_agg(jsonb_build_array(h.actor_id, h.snapshot_id)
                  ORDER BY h.actor_id COLLATE "C"), '[]'::jsonb)::text)
    FROM sec_financial_snapshot_heads h
    WHERE h.actor_id = ANY(ids)
$$
"""

SCOPE_VIEW_SQL = """
CREATE OR REPLACE VIEW sec_financial_scope_generation AS
SELECT scope_id, sec_scope_generation(actor_ids) AS generation
FROM sec_financial_scopes
"""

# One row per list, sector and day: the day's last finished build. ``newest`` is
# the sector's last day. ``current`` holds while that build's companies are the
# ones of the sector's newest build and their SEC data has not moved. The hash is
# computed once per sector, not once per stored build.
EDITIONS_VIEW_SQL = """
CREATE OR REPLACE VIEW sec_financial_list_editions AS
WITH editions AS (
    SELECT DISTINCT ON (list_name, sector, as_of)
           id AS build_id, list_name, sector, as_of, scope_id, sec_generation,
           rows_served, computed_at, built_at
    FROM sec_financial_list_builds
    ORDER BY list_name, sector, as_of, id DESC
), newest AS MATERIALIZED (
    SELECT n.list_name, n.sector, n.as_of, n.scope_id,
           sec_scope_generation(s.actor_ids) AS generation
    FROM (SELECT DISTINCT ON (list_name, sector) list_name, sector, as_of, scope_id
          FROM editions ORDER BY list_name, sector, as_of DESC) n
    JOIN sec_financial_scopes s ON s.scope_id = n.scope_id
)
SELECT e.*, e.as_of = n.as_of AS newest,
       e.scope_id = n.scope_id AND e.sec_generation = n.generation AS current
FROM editions e JOIN newest n ON n.list_name = e.list_name AND n.sector = e.sector
"""

VERSION_TRIGGER_SQL = """
CREATE OR REPLACE FUNCTION sec_keep_list_version() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO sec_financial_list_versions (list_name, row_id, old_row)
    VALUES (TG_TABLE_NAME, OLD.id, to_jsonb(OLD));
    RETURN NEW;
END $$
"""

GRANTS_SQL = """
DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='grid') THEN
    GRANT SELECT, INSERT ON sec_financial_scopes, sec_financial_list_builds,
        sec_financial_list_versions TO grid;
    GRANT USAGE, SELECT ON SEQUENCE sec_financial_list_builds_id_seq,
        sec_financial_list_versions_id_seq TO grid;
    GRANT EXECUTE ON FUNCTION sec_scope_generation(TEXT[]), sec_keep_list_version() TO grid;
    GRANT SELECT ON sec_financial_scope_generation, sec_financial_list_editions, fundamental_divergence_current,
        sector_health_snapshots_current TO grid;
END IF; END $$
"""


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in TABLES_SQL.split(";\n"):
        op.execute(statement)
    op.execute(SCOPE_GENERATION_SQL)
    op.execute(SCOPE_VIEW_SQL)
    op.execute(EDITIONS_VIEW_SQL)
    op.execute("ALTER TABLE fundamental_divergence ADD COLUMN IF NOT EXISTS sec_scope_id TEXT")
    op.execute("ALTER TABLE fundamental_divergence ADD COLUMN IF NOT EXISTS computed_at TIMESTAMPTZ")
    op.execute("ALTER TABLE fundamental_divergence ADD COLUMN IF NOT EXISTS sec_build_id BIGINT")
    op.execute("ALTER TABLE sector_health_snapshots ADD COLUMN IF NOT EXISTS sec_scope_id TEXT")
    op.execute("ALTER TABLE sector_health_snapshots ADD COLUMN IF NOT EXISTS sec_build_id BIGINT")
    op.execute("""CREATE OR REPLACE VIEW fundamental_divergence_current AS
        SELECT d.* FROM fundamental_divergence d
        JOIN sec_financial_list_editions e
          ON e.build_id = d.sec_build_id AND e.scope_id = d.sec_scope_id
         AND e.sec_generation = d.sec_generation
        WHERE e.list_name = 'fundamental_divergence' AND e.current AND e.newest""")
    op.execute("""CREATE OR REPLACE VIEW sector_health_snapshots_current AS
        SELECT s.* FROM sector_health_snapshots s
        JOIN sec_financial_list_editions e
          ON e.build_id = s.sec_build_id AND e.scope_id = s.sec_scope_id
         AND e.sec_generation = s.sec_generation
        WHERE e.list_name = 'sector_health_snapshots' AND e.current""")
    op.execute(VERSION_TRIGGER_SQL)
    op.execute("DROP TRIGGER IF EXISTS sec_keep_list_version ON fundamental_divergence")
    op.execute("""CREATE TRIGGER sec_keep_list_version BEFORE UPDATE ON fundamental_divergence
        FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION sec_keep_list_version()""")
    op.execute("DROP TRIGGER IF EXISTS sec_keep_list_version ON sector_health_snapshots")
    op.execute("""CREATE TRIGGER sec_keep_list_version BEFORE UPDATE ON sector_health_snapshots
        FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION sec_keep_list_version()""")
    op.execute(GRANTS_SQL)


def downgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TRIGGER IF EXISTS sec_keep_list_version ON fundamental_divergence")
    op.execute("DROP TRIGGER IF EXISTS sec_keep_list_version ON sector_health_snapshots")
    op.execute("DROP FUNCTION IF EXISTS sec_keep_list_version()")
    # Rows written after upgrade carry a scope hash, which never equals the
    # global hash, so the old views hide them instead of serving them wrongly.
    op.execute("""CREATE OR REPLACE VIEW fundamental_divergence_current AS
        SELECT d.* FROM fundamental_divergence d
        CROSS JOIN sec_financial_generation g WHERE d.sec_generation=g.generation""")
    op.execute("""CREATE OR REPLACE VIEW sector_health_snapshots_current AS
        SELECT s.* FROM sector_health_snapshots s
        CROSS JOIN sec_financial_generation g WHERE s.sec_generation=g.generation""")
    op.execute("DROP VIEW IF EXISTS sec_financial_list_editions")
    op.execute("DROP VIEW IF EXISTS sec_financial_scope_generation")
    op.execute("DROP FUNCTION IF EXISTS sec_scope_generation(TEXT[])")
