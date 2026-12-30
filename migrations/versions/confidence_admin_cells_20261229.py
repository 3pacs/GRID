"""Create ``confidence_admin_cells`` and ``confidence_admin_builds``.

Revision ID: confidence_admin_cells_20261229
Revises: holdings_replace_20261228

Why
---
Owner decision, 2026-12-29: the Oracle's private-use forecasts may teach a
confidence table that only admin surfaces read. ``confidence_reliability_curves``
keeps learning from the public cohort alone, so the rows learned from
private-use forecasts need a place of their own
(``intelligence/admin_confidence.py`` says why not prefixed rows there).

What upgrade() does
-------------------
Creates two empty tables. No existing table is read or changed.

* ``confidence_admin_cells``: one row per model and raw-confidence bucket,
  replaced by each nightly build. A cell below the minimum coverage is stored
  with ``measured = FALSE`` and no hits, excess or p. The constraint refuses a
  row that carries a number without the coverage (30 calls, 20 days, 6 expiry
  months: ``intelligence.raw_confidence``'s minimums on the day this was
  written, pinned to them by ``tests/test_admin_confidence.py``), or a number
  outside its range, so a small cell can never be read as a number.
* ``confidence_admin_builds``: one row per build, so an empty cell table can be
  told from a build that never ran.

Only ``intelligence/admin_confidence.py`` reads or writes them
(``tests/test_admin_confidence.py``).

downgrade() drops both. They hold nothing that the next build does not make again,
apart from the list of past builds.
"""

from alembic import op

revision = "confidence_admin_cells_20261229"
down_revision = "holdings_replace_20261228"
branch_labels = None
depends_on = None

CELLS = """
CREATE TABLE IF NOT EXISTS confidence_admin_cells (
    model_name        TEXT             NOT NULL,
    bucket_lower      DOUBLE PRECISION NOT NULL,
    bucket_upper      DOUBLE PRECISION NOT NULL,
    calls             INTEGER          NOT NULL CHECK (calls > 0),
    private_use_calls INTEGER          NOT NULL CHECK (private_use_calls BETWEEN 0 AND calls),
    created_days      INTEGER          NOT NULL CHECK (created_days > 0),
    expiry_months     INTEGER          NOT NULL CHECK (expiry_months > 0),
    measured          BOOLEAN          NOT NULL,
    hits              INTEGER,
    excess            DOUBLE PRECISION,
    p                 DOUBLE PRECISION,
    status            TEXT             NOT NULL CHECK (status IN ('proven', 'provisional')),
    built_at          TIMESTAMPTZ      NOT NULL,
    PRIMARY KEY (model_name, bucket_lower),
    CONSTRAINT confidence_admin_cells_small_cell_has_no_number CHECK (
        (measured AND calls >= 30 AND created_days >= 20 AND expiry_months >= 6
                  AND hits IS NOT NULL AND hits BETWEEN 0 AND calls
                  AND excess IS NOT NULL AND excess BETWEEN -1 AND 1
                  AND p IS NOT NULL AND p BETWEEN 0 AND 1)
        OR (NOT measured AND hits IS NULL AND excess IS NULL AND p IS NULL
                         AND status = 'provisional')
    )
)
"""

BUILDS = """
CREATE TABLE IF NOT EXISTS confidence_admin_builds (
    built_at          TIMESTAMPTZ NOT NULL PRIMARY KEY,
    window_days       INTEGER     NOT NULL,
    calls             INTEGER     NOT NULL,
    calls_with_raw    INTEGER     NOT NULL,
    private_use_calls INTEGER     NOT NULL,
    cells             INTEGER     NOT NULL,
    measured_cells    INTEGER     NOT NULL,
    proven_cells      INTEGER     NOT NULL
)
"""

GRANTS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT SELECT, INSERT, DELETE ON confidence_admin_cells TO grid';
        EXECUTE 'GRANT SELECT, INSERT ON confidence_admin_builds TO grid';
    END IF;
END
$$
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in (CELLS, BUILDS, GRANTS):
        op.execute(statement)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS confidence_admin_cells")
    op.execute("DROP TABLE IF EXISTS confidence_admin_builds")
