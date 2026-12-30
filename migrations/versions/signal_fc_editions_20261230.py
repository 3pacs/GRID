"""Create ``signal_forecast_editions`` and ``signal_forecast_edition_values``.

Revision ID: signal_fc_editions_20261230
Revises: confidence_admin_cells_20261229

Why
---
``signal_forecasts`` holds one row per feature and overwrites it. It cannot say
which input method made a row, so forecasts made from repeated and hidden rows
would have counted beside the corrected ones for up to a day (#1084). A column
would not fix that: a process still running the older release would overwrite
the numbers and leave the new label in place.

What upgrade() does
-------------------
Creates two empty tables that only the corrected forecaster writes
(``inference/timesfm_service.py``). A full run adds one edition, with the method,
model, context length and read times it used, and one row per forecast, in one
transaction. Rows are added, never changed. ``signal_forecasts`` is not read,
altered or emptied; its rows stay as history.

downgrade() drops both tables.
"""

from alembic import op

revision = "signal_fc_editions_20261230"
down_revision = "confidence_admin_cells_20261229"
branch_labels = None
depends_on = None

EDITIONS = """
CREATE TABLE IF NOT EXISTS signal_forecast_editions (
    id                 BIGSERIAL PRIMARY KEY,
    input_method       TEXT NOT NULL,
    model_version      TEXT NOT NULL,
    context_length     INTEGER NOT NULL CHECK (context_length > 0),
    horizon            INTEGER NOT NULL CHECK (horizon > 0),
    input_as_of        DATE NOT NULL,
    read_started_at    TIMESTAMPTZ NOT NULL,
    read_finished_at   TIMESTAMPTZ NOT NULL CHECK (read_finished_at >= read_started_at),
    read_batches       INTEGER NOT NULL,
    eligible_features  INTEGER NOT NULL,
    forecast_features  INTEGER NOT NULL,
    nonfinite_inputs   INTEGER NOT NULL,
    withheld           JSONB NOT NULL,
    generated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
"""

EDITIONS_INDEX = """
CREATE INDEX IF NOT EXISTS ix_signal_forecast_editions_method
    ON signal_forecast_editions (input_method, read_started_at DESC)
"""

VALUES = """
CREATE TABLE IF NOT EXISTS signal_forecast_edition_values (
    edition_id           BIGINT NOT NULL REFERENCES signal_forecast_editions(id),
    feature_id           INTEGER NOT NULL REFERENCES feature_registry(id),
    feature_name         TEXT NOT NULL,
    point_forecast       REAL[] NOT NULL,
    quantile_10          REAL[] NOT NULL,
    quantile_50          REAL[] NOT NULL,
    quantile_90          REAL[] NOT NULL,
    last_observed        DOUBLE PRECISION NOT NULL,
    last_obs_date        DATE NOT NULL,
    direction            TEXT NOT NULL CHECK (direction IN ('UP', 'DOWN', 'FLAT')),
    expected_move_pct    DOUBLE PRECISION NOT NULL,
    confidence_band_pct  DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (edition_id, feature_id)
)
"""

GRANTS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
        EXECUTE 'GRANT SELECT, INSERT ON signal_forecast_editions, signal_forecast_edition_values TO grid';
        EXECUTE 'GRANT USAGE, SELECT ON SEQUENCE signal_forecast_editions_id_seq TO grid';
    END IF;
END
$$
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for statement in (EDITIONS, EDITIONS_INDEX, VALUES, GRANTS):
        op.execute(statement)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS signal_forecast_edition_values")
    op.execute("DROP TABLE IF EXISTS signal_forecast_editions")
