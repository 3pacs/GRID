-- ============================================================
-- GRID — Database Schema
-- Execute with: psql -U grid_user -d grid -f schema.sql
-- Or via: python db.py
-- ============================================================

-- Enable TimescaleDB extension if available
-- -- CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- ============================================================
-- TABLE: source_catalog
-- Registry of all external data sources with quality metadata.
-- ============================================================
CREATE TABLE IF NOT EXISTS source_catalog (
    id                SERIAL PRIMARY KEY,
    name              TEXT NOT NULL UNIQUE,
    base_url          TEXT NOT NULL,
    cost_tier         TEXT NOT NULL CHECK (cost_tier IN ('FREE', 'LOW', 'PAID')),
    -- Seven values mirror the live griddb source_catalog_latency_class_check
    -- (widened out-of-band before 2026-10-20; re-read 2026-10-20). Readers:
    -- alerts/cadence.py _METADATA_CADENCE; pinned by tests/test_schema_latency_class_constraint.py.
    latency_class     TEXT NOT NULL CHECK (latency_class IN ('REALTIME', 'INTRADAY', 'EOD', 'WEEKLY', 'MONTHLY', 'QUARTERLY', 'ANNUAL')),
    pit_available     BOOLEAN NOT NULL DEFAULT FALSE,
    revision_behavior TEXT NOT NULL CHECK (revision_behavior IN ('NEVER', 'RARE', 'FREQUENT')),
    trust_score       TEXT NOT NULL CHECK (trust_score IN ('HIGH', 'MED', 'LOW')),
    priority_rank     INTEGER NOT NULL,
    active            BOOLEAN NOT NULL DEFAULT TRUE,
    last_pull_at      TIMESTAMPTZ,
    uptime_score      DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_source_catalog_priority_rank ON source_catalog (priority_rank);
CREATE INDEX IF NOT EXISTS idx_source_catalog_active ON source_catalog (active);
CREATE INDEX IF NOT EXISTS idx_source_catalog_trust_score ON source_catalog (trust_score);

-- ============================================================
-- TABLE: raw_series
-- Raw data as pulled from each source, before any resolution.
-- ============================================================
CREATE TABLE IF NOT EXISTS raw_series (
    id                BIGSERIAL PRIMARY KEY,
    series_id         TEXT NOT NULL,
    source_id         INTEGER NOT NULL REFERENCES source_catalog(id),
    obs_date          DATE NOT NULL,
    pull_timestamp    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    value             DOUBLE PRECISION NOT NULL,
    raw_payload       JSONB,
    -- QUARANTINED: a once-accepted row later found untrustworthy. It is not an
    -- observation (readers take SUCCESS only) and not a pull failure. Pullers
    -- never write it. Production got it via
    -- migrations/versions/raw_series_quarantined_20260926.py (added NOT VALID,
    -- same constraint name raw_series_pull_status_check).
    pull_status       TEXT NOT NULL CHECK (pull_status IN ('SUCCESS', 'PARTIAL', 'FAILED', 'QUARANTINED'))
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_raw_series_composite
    ON raw_series (series_id, source_id, obs_date, pull_timestamp);
CREATE INDEX IF NOT EXISTS idx_raw_series_series_obs
    ON raw_series (series_id, obs_date DESC);
CREATE INDEX IF NOT EXISTS idx_raw_series_source_pull
    ON raw_series (source_id, pull_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_raw_series_pull_status
    ON raw_series (pull_status);
CREATE INDEX IF NOT EXISTS idx_raw_series_obs_date
    ON raw_series (obs_date DESC);
CREATE INDEX IF NOT EXISTS idx_raw_series_series_id
    ON raw_series (series_id);
-- Drives the resolver's window (`pull_timestamp >= watermark`), which runs on
-- every Hermes cycle. Present on griddb since before 2026-09-11 but never
-- declared here, so a fresh database would sequential-scan the largest table
-- in the system (1.93B rows / 510 GB as of 2026-09-11) every five minutes.
CREATE INDEX IF NOT EXISTS idx_raw_series_pull_timestamp
    ON raw_series (pull_timestamp DESC);

-- ============================================================
-- TABLE: dad_ticker_summary_cache
-- Short-lived compact payload cache for Dad ticker first paint.
-- ============================================================
CREATE TABLE IF NOT EXISTS dad_ticker_summary_cache (
    ticker             TEXT PRIMARY KEY,
    payload_version    TEXT NOT NULL,
    generated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    research_db_path   TEXT,
    research_db_mtime  DOUBLE PRECISION,
    payload            JSONB NOT NULL,
    timings            JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_dad_summary_cache_generated
    ON dad_ticker_summary_cache (generated_at DESC);

-- ============================================================
-- TABLE: feature_registry
-- Canonical list of all features with transformation metadata.
-- ============================================================
CREATE TABLE IF NOT EXISTS feature_registry (
    id                    SERIAL PRIMARY KEY,
    name                  TEXT NOT NULL UNIQUE,
    family                TEXT NOT NULL CHECK (family IN (
                              'rates', 'credit', 'equity', 'vol', 'fx',
                              'commodity', 'sentiment', 'macro', 'crypto',
                              'alternative', 'flows', 'systemic', 'trade',
                              'breadth', 'earnings')),
    subfamily             TEXT,
    description           TEXT NOT NULL,
    transformation        TEXT NOT NULL,
    transformation_version INTEGER NOT NULL DEFAULT 1,
    lag_days              INTEGER NOT NULL DEFAULT 0,
    normalization         TEXT NOT NULL CHECK (normalization IN (
                              'ZSCORE', 'MINMAX', 'RAW', 'RANK')),
    missing_data_policy   TEXT NOT NULL CHECK (missing_data_policy IN (
                              'FORWARD_FILL', 'INTERPOLATE', 'NAN')),
    eligible_from_date    DATE NOT NULL,
    model_eligible        BOOLEAN NOT NULL DEFAULT FALSE,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deprecated_at         TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_feature_registry_family ON feature_registry (family);
-- Composite index covers both single-family lookups (prefix scan) and
-- family+subfamily taxonomy queries (autoresearch, taxonomy_fix, audit grouping).
CREATE INDEX IF NOT EXISTS idx_feature_registry_family_subfamily
    ON feature_registry (family, subfamily);
CREATE INDEX IF NOT EXISTS idx_feature_registry_model_eligible ON feature_registry (model_eligible);
CREATE INDEX IF NOT EXISTS idx_feature_registry_name ON feature_registry (name);

-- ============================================================
-- TABLE: resolved_series
-- Point-in-time resolved data with conflict tracking.
-- ============================================================
CREATE TABLE IF NOT EXISTS resolved_series (
    id                    BIGSERIAL PRIMARY KEY,
    feature_id            INTEGER NOT NULL REFERENCES feature_registry(id),
    obs_date              DATE NOT NULL,
    release_date          DATE NOT NULL,
    vintage_date          DATE NOT NULL,
    value                 DOUBLE PRECISION NOT NULL,
    source_priority_used  INTEGER NOT NULL REFERENCES source_catalog(id),
    conflict_flag         BOOLEAN NOT NULL DEFAULT FALSE,
    conflict_detail       JSONB,
    resolution_version    INTEGER NOT NULL DEFAULT 1,
    options_iv_metadata   JSONB
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_resolved_series_composite
    ON resolved_series (feature_id, obs_date, vintage_date);
CREATE INDEX IF NOT EXISTS idx_resolved_series_feature_obs
    ON resolved_series (feature_id, obs_date DESC);
CREATE INDEX IF NOT EXISTS idx_resolved_series_release_date
    ON resolved_series (release_date);
CREATE INDEX IF NOT EXISTS idx_resolved_series_vintage_date
    ON resolved_series (vintage_date);

-- Covering index for PIT DISTINCT ON queries — FIRST_RELEASE (vintage_date ASC)
CREATE INDEX IF NOT EXISTS idx_resolved_series_pit_covering
    ON resolved_series (feature_id, obs_date, vintage_date ASC)
    INCLUDE (value, release_date)
    WHERE release_date IS NOT NULL;

-- Covering index for PIT DISTINCT ON queries — LATEST_AS_OF (vintage_date DESC)
-- Required because DISTINCT ON with ORDER BY ... DESC cannot use an ASC index.
-- This is the hot path for live inference and most backtest runs.
CREATE INDEX IF NOT EXISTS idx_resolved_series_pit_latest
    ON resolved_series (feature_id, obs_date, vintage_date DESC)
    INCLUDE (value, release_date)
    WHERE release_date IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_resolved_series_conflict
    ON resolved_series (conflict_flag) WHERE conflict_flag = TRUE;

-- ============================================================
-- TABLE: resolved_series_retractions
-- Append-only point-in-time retractions of resolved_series rows
-- (migrations/versions/resolved_retractions_20260927.py). A retracted row is
-- hidden from PIT reads with as_of_ts >= retracted_at (a date as_of: the whole
-- UTC day of the retraction) and stays visible to earlier as_of, so replays
-- for as_of dates before the retraction's UTC date are reproduced exactly.
-- Nothing is deleted from resolved_series.
-- ============================================================
CREATE TABLE IF NOT EXISTS resolved_series_retractions (
    id            BIGSERIAL PRIMARY KEY,
    feature_id    INTEGER NOT NULL,
    obs_date      DATE NOT NULL,
    vintage_date  DATE NOT NULL,
    retracted_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reason        TEXT NOT NULL CHECK (btrim(reason) <> ''),
    run_tag       TEXT NOT NULL CHECK (btrim(run_tag) <> ''),
    CONSTRAINT uq_resolved_series_retractions_key
        UNIQUE (feature_id, obs_date, vintage_date) INCLUDE (retracted_at),
    CONSTRAINT fk_resolved_series_retractions_row
        FOREIGN KEY (feature_id, obs_date, vintage_date)
        REFERENCES resolved_series (feature_id, obs_date, vintage_date)
);

CREATE OR REPLACE FUNCTION resolved_series_retractions_guard()
RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.retracted_at < now() THEN
            RAISE EXCEPTION
                'resolved_series_retractions: retracted_at % is before now() %; '
                'a retraction cannot be backdated into already-served history',
                NEW.retracted_at, now();
        END IF;
        RETURN NEW;
    END IF;
    RAISE EXCEPTION
        'resolved_series_retractions is append-only (% refused)', TG_OP;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_resolved_series_retractions_guard ON resolved_series_retractions;
CREATE TRIGGER trg_resolved_series_retractions_guard
    BEFORE INSERT OR UPDATE OR DELETE ON resolved_series_retractions
    FOR EACH ROW
    EXECUTE FUNCTION resolved_series_retractions_guard();

-- ============================================================
-- TABLE: hypothesis_registry
-- Tracks hypotheses through their lifecycle.
-- ============================================================
CREATE TABLE IF NOT EXISTS hypothesis_registry (
    id                          SERIAL PRIMARY KEY,
    statement                   TEXT NOT NULL,
    layer                       TEXT NOT NULL CHECK (layer IN (
                                    'REGIME', 'TACTICAL', 'EXECUTION')),
    feature_ids                 INTEGER[] NOT NULL,
    lag_structure               JSONB NOT NULL,
    baseline_id                 INTEGER,
    proposed_metric             TEXT NOT NULL,
    proposed_threshold          DOUBLE PRECISION NOT NULL,
    state                       TEXT NOT NULL DEFAULT 'CANDIDATE'
                                CHECK (state IN (
                                    'CANDIDATE', 'TESTING', 'PASSED', 'FAILED', 'KILLED')),
    kill_reason                 TEXT,
    predecessor_hypothesis_id   INTEGER REFERENCES hypothesis_registry(id),
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_hypothesis_registry_layer ON hypothesis_registry (layer);
CREATE INDEX IF NOT EXISTS idx_hypothesis_registry_state ON hypothesis_registry (state);
CREATE INDEX IF NOT EXISTS idx_hypothesis_registry_created ON hypothesis_registry (created_at DESC);

-- ============================================================
-- TABLE: model_registry
-- Tracks model versions through their state machine lifecycle.
-- ============================================================
CREATE TABLE IF NOT EXISTS model_registry (
    id                    SERIAL PRIMARY KEY,
    name                  TEXT NOT NULL,
    layer                 TEXT NOT NULL CHECK (layer IN (
                              'REGIME', 'TACTICAL', 'EXECUTION')),
    version               TEXT NOT NULL,
    state                 TEXT NOT NULL DEFAULT 'CANDIDATE'
                          CHECK (state IN (
                              'CANDIDATE', 'SHADOW', 'STAGING',
                              'PRODUCTION', 'FLAGGED', 'RETIRED')),
    hypothesis_id         INTEGER NOT NULL REFERENCES hypothesis_registry(id),
    validation_run_id     INTEGER,
    feature_set           INTEGER[] NOT NULL,
    parameter_snapshot    JSONB NOT NULL,
    baseline_id           INTEGER,
    promoted_at           TIMESTAMPTZ,
    promoted_by           TEXT,
    retired_at            TIMESTAMPTZ,
    retire_reason         TEXT,
    predecessor_id        INTEGER REFERENCES model_registry(id),
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_model_registry_name_version
    ON model_registry (name, version);
CREATE INDEX IF NOT EXISTS idx_model_registry_layer_state
    ON model_registry (layer, state);
CREATE INDEX IF NOT EXISTS idx_model_registry_state
    ON model_registry (state);
CREATE INDEX IF NOT EXISTS idx_model_registry_hypothesis
    ON model_registry (hypothesis_id);

-- Enforce: only one PRODUCTION model per layer at a time
CREATE UNIQUE INDEX IF NOT EXISTS one_production_per_layer
    ON model_registry (layer)
    WHERE state = 'PRODUCTION';

-- model_registry state changes go through one guarded, logged path (#1308,
-- migrations/versions/model_reg_transitions_20261222.py). model_registry_transitions is
-- append-only: one row per state change (from, to, path, operator, reason, gate result, time,
-- transaction). A state change on model_registry is refused unless the same transaction logged
-- that edge (governance.registry.ModelRegistry does). New rows are logged as 'created'.
-- model_id has no foreign key: the history outlives a deleted model row.
CREATE TABLE IF NOT EXISTS model_registry_transitions (
    id                BIGSERIAL PRIMARY KEY,
    model_id          INTEGER NOT NULL,
    from_state        TEXT,
    to_state          TEXT NOT NULL CHECK (to_state IN (
                          'CANDIDATE', 'SHADOW', 'STAGING', 'PRODUCTION', 'FLAGGED', 'RETIRED')),
    path              TEXT NOT NULL CHECK (path IN (
                          'transition', 'demotion', 'flag', 'rollback', 'created', 'backfill')),
    operator          TEXT NOT NULL CHECK (btrim(operator) <> ''),
    reason            TEXT NOT NULL CHECK (btrim(reason) <> ''),
    gate_result       JSONB NOT NULL CHECK (jsonb_typeof(gate_result) = 'object'),
    related_model_id  INTEGER,
    transitioned_at   TIMESTAMPTZ DEFAULT clock_timestamp(),
    recorded_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    txid              TEXT NOT NULL DEFAULT (pg_current_xact_id()::text),
    backfilled        BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT model_registry_transitions_edge CHECK (
        (from_state IS NULL AND path IN ('created', 'backfill'))
        OR (from_state, to_state) IN (
            ('CANDIDATE', 'SHADOW'), ('CANDIDATE', 'RETIRED'),
            ('SHADOW', 'STAGING'), ('SHADOW', 'RETIRED'),
            ('STAGING', 'PRODUCTION'), ('STAGING', 'RETIRED'),
            ('PRODUCTION', 'FLAGGED'), ('PRODUCTION', 'RETIRED'), ('PRODUCTION', 'SHADOW'),
            ('FLAGGED', 'PRODUCTION'), ('FLAGGED', 'RETIRED'))),
    CONSTRAINT model_registry_transitions_demotion CHECK (
        (path = 'demotion') = (from_state IS NOT DISTINCT FROM 'PRODUCTION' AND to_state = 'SHADOW')),
    CONSTRAINT model_registry_transitions_backfill CHECK (backfilled = (path = 'backfill')),
    CONSTRAINT model_registry_transitions_clock CHECK (backfilled OR transitioned_at IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS idx_model_registry_transitions_model
    ON model_registry_transitions (model_id, id);

CREATE OR REPLACE FUNCTION model_registry_transitions_append_only()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'model_registry_transitions is append-only: % refused', TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION model_registry_guard_state()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.id IS DISTINCT FROM OLD.id THEN
        RAISE EXCEPTION 'model_registry: id % cannot change', OLD.id;
    END IF;
    IF NEW.state IS DISTINCT FROM OLD.state AND NOT EXISTS (
        SELECT 1 FROM model_registry_transitions t
         WHERE t.model_id = NEW.id
           AND t.from_state = OLD.state
           AND t.to_state = NEW.state
           AND t.txid = pg_current_xact_id()::text) THEN
        RAISE EXCEPTION 'model_registry %: state % -> % refused: a state change must be logged in '
                        'model_registry_transitions in the same transaction (use governance.registry.ModelRegistry)',
                        OLD.id, OLD.state, NEW.state;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION model_registry_log_insert()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO model_registry_transitions
        (model_id, from_state, to_state, path, operator, reason, gate_result)
    VALUES
        (NEW.id, NULL, NEW.state, 'created', 'insert by role ' || current_user,
         'row created in state ' || NEW.state,
         jsonb_build_object('passed', NULL, 'gated', false,
                            'details', jsonb_build_array('created by INSERT; no gate applies')));
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER model_registry_transitions_no_mutation
    BEFORE UPDATE OR DELETE ON model_registry_transitions
    FOR EACH ROW EXECUTE FUNCTION model_registry_transitions_append_only();

CREATE OR REPLACE TRIGGER model_registry_transitions_no_truncate
    BEFORE TRUNCATE ON model_registry_transitions
    FOR EACH STATEMENT EXECUTE FUNCTION model_registry_transitions_append_only();

CREATE OR REPLACE TRIGGER model_registry_guard_state
    BEFORE UPDATE ON model_registry
    FOR EACH ROW EXECUTE FUNCTION model_registry_guard_state();

CREATE OR REPLACE TRIGGER model_registry_log_insert
    AFTER INSERT ON model_registry
    FOR EACH ROW EXECUTE FUNCTION model_registry_log_insert();

-- ============================================================
-- TABLE: validation_results
-- Stores backtest / walk-forward validation run outputs.
-- ============================================================
CREATE TABLE IF NOT EXISTS validation_results (
    id                    SERIAL PRIMARY KEY,
    run_timestamp         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    hypothesis_id         INTEGER NOT NULL REFERENCES hypothesis_registry(id),
    model_version_id      INTEGER REFERENCES model_registry(id),
    vintage_policy        TEXT NOT NULL CHECK (vintage_policy IN (
                              'FIRST_RELEASE', 'LATEST_AS_OF')),
    era_results           JSONB NOT NULL,
    full_period_metrics   JSONB NOT NULL,
    baseline_comparison   JSONB NOT NULL,
    simplicity_comparison JSONB NOT NULL,
    walk_forward_splits   INTEGER NOT NULL,
    cost_assumption_bps   DOUBLE PRECISION NOT NULL,
    overall_verdict       TEXT NOT NULL CHECK (overall_verdict IN (
                              'PASS', 'FAIL', 'CONDITIONAL')),
    gate_detail           JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_validation_results_hypothesis
    ON validation_results (hypothesis_id);
CREATE INDEX IF NOT EXISTS idx_validation_results_verdict
    ON validation_results (overall_verdict);
CREATE INDEX IF NOT EXISTS idx_validation_results_timestamp
    ON validation_results (run_timestamp DESC);

-- ============================================================
-- TABLE: decision_journal
-- Append-only log of every decision the system makes.
-- ============================================================
CREATE TABLE IF NOT EXISTS decision_journal (
    id                      BIGSERIAL PRIMARY KEY,
    decision_timestamp      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    model_version_id        INTEGER NOT NULL REFERENCES model_registry(id),
    inferred_state          TEXT NOT NULL,
    state_confidence        DOUBLE PRECISION NOT NULL CHECK (
                                state_confidence BETWEEN 0 AND 1),
    transition_probability  DOUBLE PRECISION NOT NULL CHECK (
                                transition_probability BETWEEN 0 AND 1),
    contradiction_flags     JSONB NOT NULL DEFAULT '{}',
    grid_recommendation     TEXT NOT NULL,
    baseline_recommendation TEXT NOT NULL,
    action_taken            TEXT NOT NULL,
    counterfactual          TEXT NOT NULL,
    operator_confidence     TEXT NOT NULL CHECK (operator_confidence IN (
                                'LOW', 'MEDIUM', 'HIGH')),
    outcome_value           DOUBLE PRECISION,
    outcome_recorded_at     TIMESTAMPTZ,
    verdict                 TEXT CHECK (verdict IN (
                                'HELPED', 'HARMED', 'NEUTRAL', 'INSUFFICIENT_DATA')),
    annotation              TEXT
);

-- The contract event a row was opened from (contracts/handlers/journal.py). Added to
-- databases by migrations/0040 first; here so a fresh one has it before the guard below reads it.
ALTER TABLE decision_journal ADD COLUMN IF NOT EXISTS source_contract_id UUID;
CREATE INDEX IF NOT EXISTS idx_decision_journal_source_contract
    ON decision_journal (source_contract_id);

CREATE INDEX IF NOT EXISTS idx_decision_journal_timestamp
    ON decision_journal (decision_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_decision_journal_model
    ON decision_journal (model_version_id);
CREATE INDEX IF NOT EXISTS idx_decision_journal_verdict
    ON decision_journal (verdict);
CREATE INDEX IF NOT EXISTS idx_decision_journal_state
    ON decision_journal (inferred_state);
CREATE INDEX IF NOT EXISTS idx_decision_journal_confidence
    ON decision_journal (operator_confidence);
CREATE INDEX IF NOT EXISTS idx_decision_journal_outcome_recorded
    ON decision_journal (outcome_recorded_at);

-- ---------------------------------------------------------------------------
-- regime_history — the daily regime label, one row per observation date.
--
-- Written by scripts/auto_regime.py (daily via ingestion/scheduler.py, and by
-- its --backfill entry point). Read by api/routers/chat.py, api/routers/intel.py,
-- oracle/prediction_context.py, store/astrogrid.py and grid/signals/trial_signal.py.
--
-- ``regime`` carries auto_regime's own state names. That is what the 2026-03
-- rows on griddb hold (the load wrote decision_journal.inferred_state verbatim)
-- and what the readers that act on the value expect — trial_signal gates BUY on
-- {GROWTH, NEUTRAL} and stores the label into a CHECK-constrained column.
--
-- The table existed on griddb long before it was declared here, which is how
-- it came to have no writer in the repository at all.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regime_history (
    obs_date    DATE PRIMARY KEY,
    regime      TEXT NOT NULL CHECK (upper(regime) IN (
                    'GROWTH', 'NEUTRAL', 'FRAGILE', 'CRISIS')),
    confidence  DOUBLE PRECISION CHECK (confidence BETWEEN 0 AND 1),
    source      TEXT,
    -- Newest real observation behind the label, measured before any
    -- forward-fill. obs_date is the day the row was computed FOR (today, on a
    -- scheduled run); data_as_of is the day the data is actually from. They
    -- diverge whenever the pipeline stalls, and only this column makes that
    -- visible — a row whose inputs stopped in April still carries today's
    -- obs_date. Nullable: rows written before this column existed cannot have
    -- it reconstructed.
    data_as_of  DATE CONSTRAINT ck_regime_history_data_as_of
                     CHECK (data_as_of IS NULL OR data_as_of <= obs_date),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- regime_history keeps every version it replaces (#1302, migrations/versions/regime_history_revs_20261122.py).
-- The trigger owns every version clock (clock_timestamp() under the row lock, strictly increasing): a change
-- that alters a row copies the old version into regime_history_revisions; writers cannot set created_at.
-- Clocks are mutation times, not commit visibility (superseded_by_xid records the transaction). Writers name
-- a reason and run (set_config 'grid.regime_history_reason' / 'grid.regime_history_run', transaction-local);
-- a change without them is archived as unattributed. Versions written before regime_history_revision_epoch
-- have an unknown start (created_at NULL in their revision). obs_date changes and TRUNCATE are refused.
CREATE TABLE IF NOT EXISTS regime_history_revision_epoch (
    singleton       BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    revisions_from  TIMESTAMPTZ NOT NULL
);

INSERT INTO regime_history_revision_epoch (revisions_from)
SELECT clock_timestamp() WHERE NOT EXISTS (SELECT 1 FROM regime_history_revision_epoch);

CREATE TABLE IF NOT EXISTS regime_history_revisions (
    id             BIGSERIAL PRIMARY KEY,
    obs_date       DATE NOT NULL,
    regime         TEXT NOT NULL,
    confidence     DOUBLE PRECISION,
    source         TEXT,
    data_as_of     DATE,
    created_at     TIMESTAMPTZ,
    superseded_at  TIMESTAMPTZ NOT NULL,
    superseded_by_xid TEXT NOT NULL,
    operation      TEXT NOT NULL CHECK (operation IN ('UPDATE', 'DELETE')),
    reason         TEXT NOT NULL CHECK (btrim(reason) <> ''),
    run_tag        TEXT NOT NULL CHECK (btrim(run_tag) <> ''),
    attributed     BOOLEAN NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_regime_history_revisions_obs_date
    ON regime_history_revisions (obs_date, superseded_at);

CREATE OR REPLACE FUNCTION regime_history_keep_revisions()
RETURNS TRIGGER AS $$
DECLARE
    why TEXT := nullif(btrim(coalesce(current_setting('grid.regime_history_reason', true), '')), '');
    run TEXT := nullif(btrim(coalesce(current_setting('grid.regime_history_run', true), '')), '');
    app TEXT := nullif(btrim(coalesce(current_setting('application_name', true), '')), '');
    clock TIMESTAMPTZ := clock_timestamp();
    epoch TIMESTAMPTZ;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        RAISE EXCEPTION 'regime_history keeps every version: TRUNCATE refused';
    END IF;
    IF TG_OP = 'INSERT' THEN
        NEW.created_at := clock;
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' AND NEW.obs_date IS DISTINCT FROM OLD.obs_date THEN
        RAISE EXCEPTION 'regime_history: obs_date % cannot change', OLD.obs_date;
    END IF;
    IF TG_OP = 'UPDATE' AND (NEW.regime, NEW.confidence, NEW.source, NEW.data_as_of)
            IS NOT DISTINCT FROM (OLD.regime, OLD.confidence, OLD.source, OLD.data_as_of) THEN
        NEW.created_at := OLD.created_at;
        RETURN NEW;
    END IF;
    IF OLD.created_at IS NOT NULL AND clock <= OLD.created_at THEN
        clock := OLD.created_at + interval '1 microsecond';
    END IF;
    SELECT revisions_from INTO epoch FROM regime_history_revision_epoch;
    INSERT INTO regime_history_revisions
        (obs_date, regime, confidence, source, data_as_of, created_at, superseded_at, superseded_by_xid,
         operation, reason, run_tag, attributed)
    VALUES
        (OLD.obs_date, OLD.regime, OLD.confidence, OLD.source, OLD.data_as_of,
         CASE WHEN epoch IS NULL OR OLD.created_at IS NULL OR OLD.created_at < epoch
              THEN NULL ELSE OLD.created_at END,
         clock, pg_current_xact_id()::text,
         TG_OP, coalesce(why, 'unattributed: the writer named no grid.regime_history_reason'),
         coalesce(run, 'unattributed: application_name ' || coalesce(app, '(none)')),
         why IS NOT NULL AND run IS NOT NULL);
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    NEW.created_at := clock;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION regime_history_revisions_append_only()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % refused', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS regime_history_keep_revisions ON regime_history;
CREATE TRIGGER regime_history_keep_revisions
    BEFORE INSERT OR UPDATE OR DELETE ON regime_history
    FOR EACH ROW EXECUTE FUNCTION regime_history_keep_revisions();
DROP TRIGGER IF EXISTS regime_history_no_truncate ON regime_history;
CREATE TRIGGER regime_history_no_truncate
    BEFORE TRUNCATE ON regime_history
    FOR EACH STATEMENT EXECUTE FUNCTION regime_history_keep_revisions();
DROP TRIGGER IF EXISTS regime_history_revisions_no_mutation ON regime_history_revisions;
CREATE TRIGGER regime_history_revisions_no_mutation
    BEFORE UPDATE OR DELETE ON regime_history_revisions
    FOR EACH ROW EXECUTE FUNCTION regime_history_revisions_append_only();
DROP TRIGGER IF EXISTS regime_history_revisions_no_truncate ON regime_history_revisions;
CREATE TRIGGER regime_history_revisions_no_truncate
    BEFORE TRUNCATE ON regime_history_revisions
    FOR EACH STATEMENT EXECUTE FUNCTION regime_history_revisions_append_only();
DROP TRIGGER IF EXISTS regime_history_revision_epoch_no_mutation ON regime_history_revision_epoch;
CREATE TRIGGER regime_history_revision_epoch_no_mutation
    BEFORE UPDATE OR DELETE ON regime_history_revision_epoch
    FOR EACH ROW EXECUTE FUNCTION regime_history_revisions_append_only();
DROP TRIGGER IF EXISTS regime_history_revision_epoch_no_truncate ON regime_history_revision_epoch;
CREATE TRIGGER regime_history_revision_epoch_no_truncate
    BEFORE TRUNCATE ON regime_history_revision_epoch
    FOR EACH STATEMENT EXECUTE FUNCTION regime_history_revisions_append_only();

-- Partial index for conflict reporting
CREATE INDEX IF NOT EXISTS idx_resolved_series_conflict_detail
    ON resolved_series (feature_id, obs_date) WHERE conflict_flag = TRUE;

-- Composite index for filtered + sorted queries (journal pagination)
CREATE INDEX IF NOT EXISTS idx_decision_journal_verdict_ts
    ON decision_journal (verdict, decision_timestamp DESC);

-- Partial index for outcome statistics queries
CREATE INDEX IF NOT EXISTS idx_decision_journal_outcome_recorded
    ON decision_journal (outcome_recorded_at)
    WHERE outcome_recorded_at IS NOT NULL;

-- Validation results lookup by model (used in models router — get_one)
CREATE INDEX IF NOT EXISTS idx_validation_results_model_ts
    ON validation_results (model_version_id, run_timestamp DESC);

-- Validation results lookup by hypothesis + verdict (used in from-hypothesis endpoint)
-- Query: WHERE hypothesis_id = :hid AND overall_verdict = 'PASS' ORDER BY run_timestamp DESC LIMIT 1
CREATE INDEX IF NOT EXISTS idx_validation_results_hyp_verdict_ts
    ON validation_results (hypothesis_id, overall_verdict, run_timestamp DESC);

-- Partial index for conflict reporting (used in resolver conflict report)
CREATE INDEX IF NOT EXISTS idx_resolved_series_conflict
    ON resolved_series (feature_id, obs_date)
    WHERE conflict_flag = TRUE;

-- ============================================================
-- TRIGGER: enforce_journal_immutability
-- Only allow updates to annotation, outcome_value,
-- outcome_recorded_at, and verdict columns.
-- ============================================================
CREATE OR REPLACE FUNCTION enforce_journal_immutability()
RETURNS TRIGGER AS $$
BEGIN
    -- Check each immutable column; raise if any changed
    IF OLD.id IS DISTINCT FROM NEW.id THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify id';
    END IF;
    IF OLD.source_contract_id IS DISTINCT FROM NEW.source_contract_id THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify source_contract_id';
    END IF;
    IF OLD.decision_timestamp IS DISTINCT FROM NEW.decision_timestamp THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify decision_timestamp';
    END IF;
    IF OLD.model_version_id IS DISTINCT FROM NEW.model_version_id THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify model_version_id';
    END IF;
    IF OLD.inferred_state IS DISTINCT FROM NEW.inferred_state THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify inferred_state';
    END IF;
    IF OLD.state_confidence IS DISTINCT FROM NEW.state_confidence THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify state_confidence';
    END IF;
    IF OLD.transition_probability IS DISTINCT FROM NEW.transition_probability THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify transition_probability';
    END IF;
    IF OLD.contradiction_flags IS DISTINCT FROM NEW.contradiction_flags THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify contradiction_flags';
    END IF;
    IF OLD.grid_recommendation IS DISTINCT FROM NEW.grid_recommendation THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify grid_recommendation';
    END IF;
    IF OLD.baseline_recommendation IS DISTINCT FROM NEW.baseline_recommendation THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify baseline_recommendation';
    END IF;
    IF OLD.action_taken IS DISTINCT FROM NEW.action_taken THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify action_taken';
    END IF;
    IF OLD.counterfactual IS DISTINCT FROM NEW.counterfactual THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify counterfactual';
    END IF;
    IF OLD.operator_confidence IS DISTINCT FROM NEW.operator_confidence THEN
        RAISE EXCEPTION 'decision_journal is append-only: cannot modify operator_confidence';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_journal_immutability ON decision_journal;
CREATE TRIGGER trg_journal_immutability
    BEFORE UPDATE ON decision_journal
    FOR EACH ROW
    EXECUTE FUNCTION enforce_journal_immutability();

-- ============================================================
-- TRIGGER: prevent_journal_delete
-- Decision journal is append-only: no deletions allowed, EXCEPT when
-- the session has explicitly opted into test cleanup and the row carries
-- the TEST_JOURNAL annotation sentinel. Both conditions must hold.
-- Production code never sets the GUC or writes that annotation, so
-- production rows remain permanently immutable.
-- ============================================================
CREATE OR REPLACE FUNCTION prevent_journal_delete()
RETURNS TRIGGER AS $$
DECLARE
    testing_mode TEXT;
BEGIN
    testing_mode := current_setting('app.journal_testing', true);

    IF testing_mode = 'on' AND OLD.annotation = 'TEST_JOURNAL' THEN
        RETURN OLD;   -- permit DELETE of test-tagged rows in test sessions
    END IF;

    RAISE EXCEPTION 'decision_journal is append-only: DELETE is not permitted. '
                    'Row id=% cannot be deleted.', OLD.id;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_journal_no_delete ON decision_journal;
CREATE TRIGGER trg_journal_no_delete
    BEFORE DELETE ON decision_journal
    FOR EACH ROW
    EXECUTE FUNCTION prevent_journal_delete();

-- ============================================================
-- SEED DATA: source_catalog
-- ============================================================
INSERT INTO source_catalog (name, base_url, cost_tier, latency_class, pit_available, revision_behavior, trust_score, priority_rank, active)
VALUES
    ('FRED',           'https://api.stlouisfed.org/fred',           'FREE', 'EOD',      TRUE,  'RARE',   'HIGH', 1, TRUE),
    ('yfinance',       'https://query1.finance.yahoo.com',          'FREE', 'EOD',      FALSE, 'NEVER',  'HIGH', 2, TRUE),
    ('BLS',            'https://api.bls.gov/publicAPI/v2',          'FREE', 'MONTHLY',  TRUE,  'RARE',   'HIGH', 3, TRUE),
    ('Census',         'https://api.census.gov/data',               'FREE', 'MONTHLY',  TRUE,  'RARE',   'HIGH', 4, TRUE),
    ('CBOE',           'https://www.cboe.com/tradable_products/vix','FREE', 'EOD',      FALSE, 'NEVER',  'HIGH', 5, TRUE),
    ('AlphaVantage',   'https://www.alphavantage.co/query',         'FREE', 'EOD',      FALSE, 'NEVER',  'MED',  6, TRUE),
    ('UnusualWhales',  'https://api.unusualwhales.com',             'FREE', 'EOD',      FALSE, 'NEVER',  'MED',  7, FALSE),
    ('Reddit',         'https://oauth.reddit.com',                  'FREE', 'REALTIME', FALSE, 'NEVER',  'LOW',  8, FALSE),
    ('DexScreener',    'https://api.dexscreener.com',               'FREE', 'EOD',      FALSE, 'NEVER',  'MED',  20, TRUE),
    ('PumpFun',        'https://frontend-api-v3.pump.fun',          'FREE', 'REALTIME', FALSE, 'NEVER',  'LOW',  21, TRUE),
    ('finviz_fundamentals', 'https://finviz.com/quote.ashx',        'FREE', 'EOD',      FALSE, 'NEVER',  'MED',  45, TRUE),
    ('TradingView',    'https://tradingview.com',                   'FREE', 'REALTIME', FALSE, 'NEVER',  'MED',  25, TRUE)
ON CONFLICT (name) DO NOTHING;

-- ============================================================
-- SEED DATA: feature_registry
-- ============================================================
INSERT INTO feature_registry (name, family, description, transformation, transformation_version, lag_days, normalization, missing_data_policy, eligible_from_date, model_eligible)
VALUES
    ('yld_curve_2s10s',       'rates',     'US Treasury 2s10s yield spread',                   'T10Y2Y - T2Y (direct from FRED series T10Y2Y)',              1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('yld_curve_3m10y',       'rates',     'US Treasury 3m10y yield spread',                   'T10Y3M (direct from FRED)',                                  1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('fed_funds_rate',        'rates',     'Effective federal funds rate',                     'DFF (direct from FRED)',                                     1, 0,  'RAW',    'FORWARD_FILL', '1990-01-01', TRUE),
    ('fed_funds_3m_chg',      'rates',     '3-month change in fed funds rate',                 'DFF rolling 63-day difference',                              1, 63, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('hy_spread_proxy',       'credit',    'HY credit spread via HYG/LQD ratio',               'log(HYG_yield / LQD_yield) normalized',                      1, 0,  'ZSCORE', 'FORWARD_FILL', '2003-01-01', TRUE),
    ('ig_spread_proxy',       'credit',    'IG credit spread via LQD OAS proxy',                'LQD vs IEF yield differential',                              1, 0,  'ZSCORE', 'FORWARD_FILL', '2003-01-01', TRUE),
    ('hy_spread_3m_chg',      'credit',    '3-month change in HY spread proxy',                'hy_spread_proxy rolling 63-day difference',                  1, 63, 'ZSCORE', 'FORWARD_FILL', '2003-01-01', TRUE),
    ('sp500_pct_above_200ma', 'breadth',   'Pct of S&P 500 stocks above 200-day MA',          'Derived from individual constituent data or proxy ETF',      1, 0,  'RAW',    'FORWARD_FILL', '1999-01-01', FALSE),
    ('sp500_adline',          'breadth',   'S&P 500 advance-decline line cumulative',           'Cumulative sum of (advances - declines)',                    1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('sp500_adline_slope',    'breadth',   '20-day slope of advance-decline line',              'Linear regression slope of adline over 20 days',            1, 20, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('vix_spot',              'vol',       'CBOE VIX spot level',                              'VIXCLS from FRED',                                          1, 0,  'RAW',    'FORWARD_FILL', '1990-01-01', TRUE),
    ('vix_3m_ratio',          'vol',       'VIX spot / VIX3M ratio (term structure slope)',     'VIX / VIX3M: > 1 = backwardation / stress',                 1, 0,  'ZSCORE', 'FORWARD_FILL', '2007-01-01', TRUE),
    ('vix_1m_chg',            'vol',       '1-month change in VIX',                            'VIX rolling 21-day difference',                              1, 21, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('dxy_index',             'fx',        'US Dollar Index level',                            'DX-Y.NYB via yfinance',                                     1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('dxy_3m_chg',            'fx',        '3-month change in DXY',                            'DXY rolling 63-day pct change',                              1, 63, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('copper_gold_ratio',     'commodity', 'Copper / Gold price ratio',                        'HG=F / GC=F daily close via yfinance',                      1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('copper_gold_slope',     'commodity', '3-month slope of copper/gold ratio',                'Linear regression slope over 63 days',                       1, 63, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('sp500_mom_12_1',        'breadth',   'S&P 500 12-month minus 1-month momentum',          '(Close[t-21] / Close[t-252]) - 1',                          1, 21, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('sp500_mom_3m',          'breadth',   'S&P 500 3-month price momentum',                   '(Close[t] / Close[t-63]) - 1',                              1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('ism_pmi_mfg',           'macro',     'ISM Manufacturing PMI',                            'MANEMP proxy or scraped ISM data',                          1, 0,  'RAW',    'FORWARD_FILL', '1990-01-01', TRUE),
    ('ism_pmi_new_orders',    'macro',     'ISM Manufacturing New Orders sub-index',            'Leading component of PMI',                                  1, 0,  'RAW',    'FORWARD_FILL', '1990-01-01', TRUE),
    ('conf_board_lei',        'macro',     'Conference Board Leading Economic Index',            'USSLIND from FRED',                                         1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('conf_board_lei_slope',  'macro',     '3-month slope of LEI',                              '63-day linear regression slope',                             1, 63, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('cpi_yoy',               'macro',     'CPI year-over-year change',                        'CPIAUCSL 12-month pct change from FRED',                    1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('real_ffr',              'rates',     'Real federal funds rate',                           'DFF minus CPI_YOY',                                         1, 0,  'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    -- Crypto-native signals (DexScreener + Pump.fun)
    ('dex_sol_volume_24h',    'crypto',    'Total 24h USD volume across top Solana DEX pairs',  'Aggregate sum from DexScreener API',                         1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    ('dex_sol_liquidity',     'crypto',    'Total USD liquidity across top Solana DEX pairs',   'Aggregate sum of USD liquidity from DexScreener',            1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    ('dex_sol_buy_sell_ratio','crypto',    'Solana DEX 24h buy/sell transaction ratio',          'total_buys / total_sells from DexScreener',                  1, 0,  'RAW',    'FORWARD_FILL', '2024-01-01', TRUE),
    ('dex_sol_momentum_24h',  'crypto',    'Avg 24h price change across top Solana DEX pairs',  'Mean of h24 priceChange from DexScreener',                   1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    ('dex_sol_txn_count_24h', 'crypto',    'Total 24h transaction count on Solana DEXs',        'Sum of buys+sells from DexScreener',                         1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    ('dex_sol_boosted_tokens','crypto',    'Count of actively boosted tokens on DexScreener',   'Length of /token-boosts/top/v1 response',                    1, 0,  'RAW',    'FORWARD_FILL', '2024-01-01', TRUE),
    ('pump_new_tokens_count', 'crypto',    'New token launches on Pump.fun (memecoin mania)',    'Count from /coins/latest',                                   1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    ('pump_koth_mcap',        'crypto',    'Pump.fun king-of-the-hill market cap (USD)',         'usd_market_cap from /coins/king-of-the-hill',                1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    ('pump_graduated_count',  'crypto',    'Pump.fun bonding curve completion count',            'Count from /coins?complete=true',                            1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    ('pump_graduated_avg_mcap','crypto',   'Avg market cap of graduated Pump.fun tokens',       'Mean usd_market_cap of graduated tokens',                    1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    ('pump_latest_avg_mcap',  'crypto',    'Avg market cap of newest Pump.fun launches',        'Mean usd_market_cap of latest 50 tokens',                    1, 0,  'ZSCORE', 'FORWARD_FILL', '2024-01-01', TRUE),
    -- Google Trends sentiment (needs validation before model use)
    ('gt_recession_interest', 'sentiment', 'Google Trends search interest for "recession"',     'pytrends weekly data interpolated to daily (0-100)',          1, 0, 'RAW',    'FORWARD_FILL', '2004-01-01', FALSE),
    ('gt_unemployment_interest','sentiment','Google Trends search interest for "unemployment"', 'pytrends weekly interpolated to daily',                       1, 0, 'RAW',    'FORWARD_FILL', '2004-01-01', FALSE),
    ('gt_inflation_interest', 'sentiment', 'Google Trends search interest for "inflation"',     'pytrends weekly interpolated to daily',                       1, 0, 'RAW',    'FORWARD_FILL', '2004-01-01', FALSE),
    ('gt_stock_market_crash', 'sentiment', 'Google Trends search interest for "stock market crash"','pytrends weekly interpolated to daily',                    1, 0, 'RAW',    'FORWARD_FILL', '2004-01-01', FALSE),
    ('gt_housing_bubble',     'sentiment', 'Google Trends search interest for "housing bubble"','pytrends weekly interpolated to daily',                       1, 0, 'RAW',    'FORWARD_FILL', '2004-01-01', FALSE),
    ('gt_fed_rate_cut',       'sentiment', 'Google Trends search interest for "rate cut"',      'pytrends weekly interpolated to daily',                       1, 0, 'RAW',    'FORWARD_FILL', '2004-01-01', FALSE),
    ('gt_economic_composite', 'sentiment', 'Average of all Google Trends economic queries',     'Mean of gt_* keywords (fear/anxiety index)',                  1, 0, 'ZSCORE', 'FORWARD_FILL', '2004-01-01', FALSE),
    -- CBOE volatility indices
    ('skew_index',            'vol',       'CBOE SKEW index (tail risk pricing)',                'CBOE CSV download, >130 = elevated tail risk',               1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', TRUE),
    ('vvix',                  'vol',       'VIX of VIX (vol-of-vol)',                           'CBOE CSV download',                                          1, 0, 'ZSCORE', 'FORWARD_FILL', '2007-01-01', TRUE),
    ('put_call_ratio',        'vol',       'CBOE total exchange PUT/CALL volume ratio',         'CBOE CSV download',                                          1, 0, 'RAW',    'FORWARD_FILL', '2006-01-01', TRUE),
    ('correlation_index',     'vol',       'CBOE implied correlation index (ICJ)',               'CBOE CSV download',                                          1, 0, 'ZSCORE', 'FORWARD_FILL', '2007-01-01', TRUE),
    -- Federal Reserve communications (needs validation before model use)
    ('fomc_hawkish_score',    'sentiment', 'NLP-derived hawkishness score from Fed speeches',   'Keyword scoring: (hawkish-dovish)/total, range -1 to 1',     1, 0, 'RAW',    'FORWARD_FILL', '2015-01-01', FALSE),
    ('fomc_days_since_meeting','sentiment','Trading days since last FOMC decision',             'Computed from FOMC calendar',                                 1, 0, 'RAW',    'FORWARD_FILL', '2015-01-01', FALSE),
    ('fomc_days_to_meeting',  'sentiment', 'Trading days until next FOMC decision',             'Computed from FOMC calendar',                                 1, 0, 'RAW',    'FORWARD_FILL', '2015-01-01', FALSE),
    ('fed_speech_frequency',  'sentiment', 'Count of Fed speeches in last 7 days',              'Rolling 7-day count from Fed JSON feed',                     1, 0, 'RAW',    'FORWARD_FILL', '2015-01-01', FALSE),
    ('fed_tone_7d_avg',       'sentiment', 'Rolling 7-day average hawkishness score',           '7-day rolling mean of fomc_hawkish_score',                   1, 0, 'RAW',    'FORWARD_FILL', '2015-01-01', FALSE),
    -- Repo and money market stress indicators
    ('sofr_rate',             'rates',     'Secured Overnight Financing Rate',                  'SOFR from FRED',                                              1, 0, 'RAW',    'FORWARD_FILL', '2018-04-01', TRUE),
    ('sofr_spread_to_ffr',    'rates',     'SOFR minus effective federal funds rate',            'SOFR - DFF, positive = funding stress',                       1, 0, 'ZSCORE', 'FORWARD_FILL', '2018-04-01', TRUE),
    ('reverse_repo_usage',    'rates',     'Fed ON RRP facility usage (billions)',               'RRPONTSYD from FRED',                                         1, 0, 'ZSCORE', 'FORWARD_FILL', '2013-09-01', TRUE),
    ('rrp_as_pct_of_peak',    'rates',     'ON RRP usage as percentage of historical peak',     'RRPONTSYD / max(RRPONTSYD)',                                   1, 0, 'RAW',    'FORWARD_FILL', '2013-09-01', TRUE),
    ('treasury_bill_spread',  'rates',     '3M Treasury bill minus SOFR spread',                'DTB3 - SOFR',                                                 1, 0, 'ZSCORE', 'FORWARD_FILL', '2018-04-01', TRUE),
    -- Full yield curve (high signal — model eligible)
    ('yc_1y',                 'rates',     '1-year Treasury constant maturity yield',           'DGS1 from FRED',                                              1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', TRUE),
    ('yc_5y',                 'rates',     '5-year Treasury constant maturity yield',           'DGS5 from FRED',                                              1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', TRUE),
    ('yc_30y',                'rates',     '30-year Treasury constant maturity yield',          'DGS30 from FRED',                                             1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', TRUE),
    ('yc_5s30s_spread',       'rates',     '5s30s yield curve slope (long end steepness)',      'DGS30 - DGS5',                                                1, 0, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('yc_butterfly_2_5_10',   'rates',     'Yield curve butterfly: 2*5Y - (2Y + 10Y)',          'Curvature measure from DGS2, DGS5, DGS10',                   1, 0, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', TRUE),
    ('yc_real_10y',           'rates',     '10-year TIPS yield (real interest rate)',            'DFII10 from FRED',                                            1, 0, 'RAW',    'FORWARD_FILL', '2003-01-01', TRUE),
    ('yc_breakeven_10y',      'rates',     '10Y breakeven inflation rate (market expectations)','T10YIE from FRED',                                            1, 0, 'RAW',    'FORWARD_FILL', '2003-01-01', TRUE),
    ('yc_term_premium',       'rates',     'ACM 10-year term premium estimate',                 'THREEFYTP10 from FRED',                                       1, 0, 'ZSCORE', 'FORWARD_FILL', '1961-06-01', TRUE),
    -- Celestial / esoteric features (alternative family, model_eligible=FALSE until orthogonality audit)
    -- Lunar ephemeris
    ('lunar_phase',              'alternative', 'Lunar phase fraction (0=new, 0.5=full)',                 'Synodic month fraction from J2000 ref',               1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('lunar_illumination',       'alternative', 'Moon illumination percentage (0-100)',                    'Cosine transform of lunar phase',                     1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('days_to_new_moon',         'alternative', 'Calendar days until next new moon',                      'Phase distance to 0.0 * synodic month',               1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('days_to_full_moon',        'alternative', 'Calendar days until next full moon',                     'Phase distance to 0.5 * synodic month',               1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('lunar_eclipse_proximity',  'alternative', 'Days to nearest lunar eclipse',                          'Min abs distance to known eclipse dates',             1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('solar_eclipse_proximity',  'alternative', 'Days to nearest solar eclipse',                          'Min abs distance to known eclipse dates',             1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    -- Planetary ephemeris
    ('mercury_retrograde',       'alternative', 'Mercury retrograde indicator (1=retro, 0=direct)',       'Precomputed table + synodic fallback',                1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('jupiter_saturn_angle',     'alternative', 'Jupiter-Saturn angular separation (0-180 deg)',          'Geocentric longitude difference',                     1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('mars_volatility_index',    'alternative', 'Mars hard-aspect composite (Gann theory, 0-1)',          'Closeness to conjunction/square/opposition',          1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('planetary_stress_index',   'alternative', 'Count of active hard aspects among planets',             'Pairwise conjunction/square/opposition within 8 deg', 1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('venus_cycle_phase',        'alternative', 'Venus synodic cycle position (0-1)',                     'Days from ref inferior conjunction / 583.9',          1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    -- Vedic (Jyotish) astrology
    ('nakshatra_index',          'alternative', 'Lunar mansion index (0-26, 27 nakshatras)',              'Moon sidereal longitude / 13.333 deg',                1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('nakshatra_quality',        'alternative', 'Nakshatra quality (0=fixed, 1=movable, 2=dual)',         'Traditional quality mapping per nakshatra',           1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('tithi',                    'alternative', 'Vedic lunar day (1-30, waxing/waning)',                  'Moon-Sun angular distance / 12 deg',                  1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('rahu_ketu_axis',           'alternative', 'Rahu (North Node) sidereal longitude (deg)',             'J2000 ref + retrograde regression rate',              1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('dasha_cycle_phase',        'alternative', 'Vimshottari dasha major period indicator (0-1)',         'Moon nakshatra mapped to 120-year dasha cycle',       1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    -- Chinese calendar / Feng Shui
    ('chinese_zodiac_year',      'alternative', 'Chinese zodiac animal index (0-11, Rat to Pig)',         '(year - 4) mod 12',                                  1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('chinese_element',          'alternative', 'Chinese element index (0-4, Wood to Water)',             '((year - 4) mod 10) / 2',                             1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('chinese_yin_yang',         'alternative', 'Yin/Yang indicator (0=yang, 1=yin)',                     '(year - 4) mod 2',                                   1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('feng_shui_flying_star',    'alternative', 'Feng Shui Flying Star period number (1-9)',              '20-year period from 180-year grand cycle',            1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('chinese_lunar_month',      'alternative', 'Chinese lunar month (1-12)',                             'Synodic month count from CNY reference',              1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('iching_hexagram_of_day',   'alternative', 'Daily I Ching hexagram (1-64)',                          'Date numerology trigram derivation',                  1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    -- Solar activity (scientifically backed — geomagnetic/market correlation)
    ('sunspot_number',           'alternative', 'Daily sunspot count from NOAA SWPC',                    'Observed solar cycle indices',                        1, 0, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', FALSE),
    ('solar_flux_10_7cm',        'alternative', 'F10.7 solar radio flux (SFU)',                           'NOAA SWPC observed solar indices',                    1, 0, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', FALSE),
    ('geomagnetic_kp_index',     'alternative', 'Planetary Kp geomagnetic index (0-9)',                   'NOAA SWPC planetary K-index',                         1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('geomagnetic_ap_index',     'alternative', 'Planetary Ap geomagnetic index',                         'Derived from Kp via standard conversion',             1, 0, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', FALSE),
    ('solar_wind_speed',         'alternative', 'Solar wind speed (km/s)',                                'NOAA SWPC solar wind plasma data',                    1, 0, 'ZSCORE', 'FORWARD_FILL', '1990-01-01', FALSE),
    ('solar_storm_probability',  'alternative', 'Geomagnetic storm probability (0-100)',                  'Derived from Kp threshold mapping',                   1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),
    ('solar_cycle_phase',        'alternative', 'Position in ~11-year solar cycle (0-1)',                 'Days from Cycle 25 start / cycle length',             1, 0, 'RAW',    'FORWARD_FILL', '1990-01-01', FALSE),

    -- ── Unmapped FRED macro series ──────────────────────────────────────────
    ('nonfarm_payrolls',         'macro',     'Total nonfarm payrolls (thousands)',                    'PAYEMS from FRED',                                        1, 0,  'ZSCORE', 'FORWARD_FILL', '1939-01-01', TRUE),
    ('unemployment_rate',        'macro',     'US civilian unemployment rate (%)',                     'UNRATE from FRED',                                        1, 0,  'RAW',    'FORWARD_FILL', '1948-01-01', TRUE),
    ('housing_starts',           'macro',     'New privately owned housing units started (thousands)', 'HOUST from FRED',                                         1, 0,  'ZSCORE', 'FORWARD_FILL', '1959-01-01', TRUE),
    ('real_disp_income',         'macro',     'Real disposable personal income (billions 2017$)',      'DSPIC96 from FRED',                                       1, 0,  'ZSCORE', 'FORWARD_FILL', '1959-01-01', TRUE),
    ('m2_money_supply',          'macro',     'M2 money stock (billions)',                             'M2SL from FRED',                                          1, 0,  'ZSCORE', 'FORWARD_FILL', '1959-01-01', TRUE),
    ('fed_balance_sheet',        'macro',     'Federal Reserve total assets (millions)',                'WALCL from FRED',                                         1, 0,  'ZSCORE', 'FORWARD_FILL', '2002-12-01', TRUE),
    ('hy_oas_spread',            'credit',    'ICE BofA US High Yield OAS (bps)',                     'BAMLH0A0HYM2 from FRED',                                  1, 0,  'ZSCORE', 'FORWARD_FILL', '1996-12-31', TRUE),
    ('ig_oas_spread',            'credit',    'ICE BofA US Corporate OAS (bps)',                       'BAMLC0A0CM from FRED',                                    1, 0,  'ZSCORE', 'FORWARD_FILL', '1996-12-31', TRUE),
    ('ted_spread',               'rates',     'TED spread (3M LIBOR minus 3M T-bill)',                'TEDRATE from FRED',                                       1, 0,  'ZSCORE', 'FORWARD_FILL', '1986-01-02', TRUE),
    ('breakeven_5y',             'rates',     '5-year breakeven inflation rate',                       'T5YIE from FRED',                                         1, 0,  'RAW',    'FORWARD_FILL', '2003-01-02', TRUE),
    ('umich_sentiment',          'sentiment', 'University of Michigan consumer sentiment index',       'UMCSENT from FRED',                                       1, 0,  'ZSCORE', 'FORWARD_FILL', '1952-11-01', TRUE),
    ('initial_claims',           'macro',     'Initial jobless claims weekly (thousands)',              'ICSA from FRED',                                          1, 0,  'ZSCORE', 'FORWARD_FILL', '1967-01-07', TRUE),
    ('retail_sales_nsa',         'macro',     'Retail sales not seasonally adjusted (millions)',        'RETAILSMNSA from FRED',                                   1, 0,  'ZSCORE', 'FORWARD_FILL', '1992-01-01', TRUE),
    ('industrial_production',    'macro',     'Industrial production index (2017=100)',                'INDPRO from FRED',                                        1, 0,  'ZSCORE', 'FORWARD_FILL', '1919-01-01', TRUE),
    ('retail_sales_sa',          'macro',     'Advance retail sales SA (millions)',                    'RSAFS from FRED',                                         1, 0,  'ZSCORE', 'FORWARD_FILL', '1992-01-01', TRUE),
    ('trade_balance',            'macro',     'US trade balance goods and services (millions)',         'BOPGTB from FRED',                                        1, 0,  'ZSCORE', 'FORWARD_FILL', '1992-01-01', TRUE),
    ('treasury_general_acct',    'macro',     'US Treasury general account balance (billions)',         'WTREGEN from FRED',                                       1, 0,  'ZSCORE', 'FORWARD_FILL', '2002-01-01', TRUE),
    ('building_permits',         'macro',     'New private housing units authorized (thousands)',       'PERMIT from FRED',                                        1, 0,  'ZSCORE', 'FORWARD_FILL', '1960-01-01', TRUE),
    ('continued_claims',         'macro',     'Continued claims insured unemployment (thousands)',      'CCSA from FRED',                                          1, 0,  'ZSCORE', 'FORWARD_FILL', '1967-01-07', TRUE),
    ('pce_deflator',             'macro',     'Personal consumption expenditures price index',          'PCEPI from FRED',                                         1, 0,  'ZSCORE', 'FORWARD_FILL', '1959-01-01', TRUE),
    ('core_pce',                 'macro',     'Core PCE price index (ex food & energy)',                'PCEPILFE from FRED',                                      1, 0,  'ZSCORE', 'FORWARD_FILL', '1959-02-01', TRUE),
    ('capacity_utilization',     'macro',     'Total industry capacity utilization rate (%)',           'TCU from FRED',                                           1, 0,  'RAW',    'FORWARD_FILL', '1967-01-01', TRUE),
    ('manufacturing_employment', 'macro',     'Manufacturing employment level (thousands)',             'MANEMP from FRED',                                        1, 0,  'ZSCORE', 'FORWARD_FILL', '1939-01-01', TRUE),

    -- ── FRED FX series ──────────────────────────────────────────────────────
    ('eurusd_fred',              'fx',        'EUR/USD exchange rate from FRED',                       'DEXUSEU from FRED',                                       1, 0,  'RAW',    'FORWARD_FILL', '1999-01-04', TRUE),
    ('usdjpy_fred',              'fx',        'USD/JPY exchange rate from FRED',                       'DEXJPUS from FRED',                                       1, 0,  'RAW',    'FORWARD_FILL', '1971-01-04', TRUE),
    ('usdcad_fred',              'fx',        'USD/CAD exchange rate from FRED',                       'DEXCAUS from FRED',                                       1, 0,  'RAW',    'FORWARD_FILL', '1971-01-04', TRUE),
    ('usdchf_fred',              'fx',        'USD/CHF exchange rate from FRED',                       'DEXSZUS from FRED',                                       1, 0,  'RAW',    'FORWARD_FILL', '1971-01-04', TRUE),
    ('gbpusd_fred',              'fx',        'GBP/USD exchange rate from FRED',                       'DEXUSUK from FRED',                                       1, 0,  'RAW',    'FORWARD_FILL', '1971-01-04', TRUE),

    -- ── YFinance FX pairs ───────────────────────────────────────────────────
    ('eurusd',                   'fx',        'EUR/USD spot rate (yfinance)',                           'YF:EURUSD=X:close',                                       1, 0,  'RAW',    'FORWARD_FILL', '2003-12-01', TRUE),
    ('gbpusd',                   'fx',        'GBP/USD spot rate (yfinance)',                           'YF:GBPUSD=X:close',                                       1, 0,  'RAW',    'FORWARD_FILL', '2003-12-01', TRUE),
    ('usdjpy',                   'fx',        'USD/JPY spot rate (yfinance)',                           'YF:USDJPY=X:close',                                       1, 0,  'RAW',    'FORWARD_FILL', '2003-12-01', TRUE),
    ('audusd',                   'fx',        'AUD/USD spot rate (yfinance)',                           'YF:AUDUSD=X:close',                                       1, 0,  'RAW',    'FORWARD_FILL', '2003-12-01', TRUE),
    ('usdchf',                   'fx',        'USD/CHF spot rate (yfinance)',                           'YF:USDCHF=X:close',                                       1, 0,  'RAW',    'FORWARD_FILL', '2003-12-01', TRUE),
    ('usdcad',                   'fx',        'USD/CAD spot rate (yfinance)',                           'YF:USDCAD=X:close',                                       1, 0,  'RAW',    'FORWARD_FILL', '2003-12-01', TRUE),
    ('nzdusd',                   'fx',        'NZD/USD spot rate (yfinance)',                           'YF:NZDUSD=X:close',                                       1, 0,  'RAW',    'FORWARD_FILL', '2003-12-01', TRUE),

    -- ── Systemic stress features (derived from existing data) ───────────────
    ('systemic_stress_composite','systemic',  'Weighted avg of HY spread, VIX, TED spread z-scores',  'DERIVED: 0.4*z(HY) + 0.35*z(VIX) + 0.25*z(TED)',         1, 0,  'ZSCORE', 'FORWARD_FILL', '2005-01-01', TRUE),
    ('systemic_credit_stress',   'systemic',  'HY OAS spread / 2-year rolling median',                'DERIVED: BAMLH0A0HYM2 / rolling_median(504)',             1, 0,  'ZSCORE', 'FORWARD_FILL', '2005-01-01', TRUE),
    ('systemic_funding_stress',  'systemic',  'SOFR-FFR spread + inverted RRP trend',                 'DERIVED: z(SOFR-FFR) + z(-dRRP)',                         1, 0,  'ZSCORE', 'FORWARD_FILL', '2005-01-01', TRUE)

ON CONFLICT (name) DO NOTHING;

-- ============================================================
-- TABLE: feature_importance_log
-- Tracks feature importance scores across model versions and time.
-- ============================================================
CREATE TABLE IF NOT EXISTS feature_importance_log (
    id BIGSERIAL PRIMARY KEY,
    model_version_id INTEGER REFERENCES model_registry(id),
    feature_id INTEGER NOT NULL REFERENCES feature_registry(id),
    importance_score DOUBLE PRECISION NOT NULL,
    importance_method TEXT NOT NULL DEFAULT 'permutation',
    as_of_date DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_feature_importance_feature ON feature_importance_log (feature_id, as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_feature_importance_model ON feature_importance_log (model_version_id);

-- ============================================================
-- TABLE: agent_runs
-- Tracks TradingAgents multi-agent deliberation runs.
-- ============================================================
CREATE TABLE IF NOT EXISTS agent_runs (
    id                    BIGSERIAL PRIMARY KEY,
    run_timestamp         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ticker                TEXT NOT NULL,
    as_of_date            DATE NOT NULL,
    grid_regime_state     TEXT,
    grid_confidence       DOUBLE PRECISION,
    analyst_reports       JSONB NOT NULL DEFAULT '{}',
    bull_bear_debate      JSONB NOT NULL DEFAULT '{}',
    risk_assessment       JSONB NOT NULL DEFAULT '{}',
    final_decision        TEXT NOT NULL,
    decision_reasoning    TEXT NOT NULL,
    decision_journal_id   BIGINT REFERENCES decision_journal(id),
    llm_provider          TEXT NOT NULL,
    llm_model             TEXT NOT NULL,
    duration_seconds      DOUBLE PRECISION,
    error                 TEXT
);

CREATE INDEX IF NOT EXISTS idx_agent_runs_timestamp
    ON agent_runs (run_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_agent_runs_ticker
    ON agent_runs (ticker);
CREATE INDEX IF NOT EXISTS idx_agent_runs_journal
    ON agent_runs (decision_journal_id);

-- ============================================================
-- TABLE: options_snapshots_all  (append-only; migration options_append_only_20260930)
-- Every options chain capture batch, one row per contract per batch; rows
-- are immutable. options_capture_batches registers each complete batch and
-- the options_snapshots VIEW shows the latest complete batch per ticker/day
-- (what the old delete-then-insert table held).
-- Fresh installs only: the whole block is skipped when options_snapshots
-- already exists (table before the migration, view after it), so running
-- this file against an existing database never races the migration.
-- ============================================================
DO $options_store$
BEGIN
IF to_regclass('options_snapshots') IS NULL THEN
    CREATE TABLE options_snapshots_all (
        id              BIGSERIAL PRIMARY KEY,
        ticker          TEXT NOT NULL,
        snap_date       DATE NOT NULL,
        expiry          DATE NOT NULL,
        opt_type        TEXT NOT NULL CHECK (opt_type IN ('call', 'put')),
        strike          DOUBLE PRECISION NOT NULL,
        last_price      DOUBLE PRECISION,
        bid             DOUBLE PRECISION,
        ask             DOUBLE PRECISION,
        volume          INTEGER,
        open_interest   INTEGER,
        implied_vol     DOUBLE PRECISION,
        in_the_money    BOOLEAN,
        created_at      TIMESTAMPTZ DEFAULT NOW(),
        capture_batch_id TEXT,
        capture_ordinal BIGINT,
        capture_started_at TIMESTAMPTZ,
        capture_completed_at TIMESTAMPTZ,
        provider_regular_market_at TIMESTAMPTZ,
        clock_metadata JSONB
    );
    CREATE INDEX idx_opts_snap_ticker_date ON options_snapshots_all (ticker, snap_date);
    CREATE UNIQUE INDEX options_snapshots_all_batch_contract_key
        ON options_snapshots_all (capture_batch_id, expiry, opt_type, strike)
        WHERE capture_batch_id IS NOT NULL;
    CREATE TABLE options_capture_batches (
        capture_batch_id     TEXT PRIMARY KEY,
        ticker               TEXT NOT NULL,
        snap_date            DATE NOT NULL,
        capture_ordinal      BIGINT NOT NULL CHECK (capture_ordinal > 0),
        capture_started_at   TIMESTAMPTZ NOT NULL,
        capture_completed_at TIMESTAMPTZ NOT NULL,
        row_count            INTEGER NOT NULL CHECK (row_count > 0),
        spot_price           DOUBLE PRECISION,
        provider_regular_market_at TIMESTAMPTZ,
        spot_provider        TEXT,
        clock_metadata       JSONB,
        capture_source       TEXT NOT NULL,
        backfilled           BOOLEAN NOT NULL DEFAULT false,
        registered_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
        CHECK (capture_started_at <= capture_completed_at),
        CONSTRAINT options_capture_batches_identity_key
            UNIQUE (capture_batch_id, capture_ordinal, ticker, snap_date),
        CONSTRAINT options_capture_batches_day_ordinal_key
            UNIQUE (ticker, snap_date, capture_ordinal)
    );
    ALTER TABLE options_snapshots_all
        ADD CONSTRAINT options_snapshots_all_batch_required CHECK (
            capture_batch_id IS NOT NULL AND capture_ordinal IS NOT NULL
            AND capture_started_at IS NOT NULL
            AND capture_completed_at IS NOT NULL
            AND provider_regular_market_at IS NOT NULL
        ) NOT VALID;
    ALTER TABLE options_snapshots_all
        ADD CONSTRAINT options_snapshots_all_batch_fk
        FOREIGN KEY (capture_batch_id, capture_ordinal, ticker, snap_date)
        REFERENCES options_capture_batches
            (capture_batch_id, capture_ordinal, ticker, snap_date)
        NOT VALID;
    CREATE FUNCTION options_capture_append_only_guard() RETURNS trigger
    LANGUAGE plpgsql AS $guard$
    BEGIN
        RAISE EXCEPTION 'options capture history is append-only: % on % refused',
            TG_OP, TG_TABLE_NAME USING ERRCODE = 'restrict_violation';
    END
    $guard$;
    CREATE TRIGGER options_snapshots_all_no_row_mutation
        BEFORE UPDATE OR DELETE ON options_snapshots_all
        FOR EACH ROW EXECUTE FUNCTION options_capture_append_only_guard();
    CREATE TRIGGER options_snapshots_all_no_truncate
        BEFORE TRUNCATE ON options_snapshots_all
        FOR EACH STATEMENT EXECUTE FUNCTION options_capture_append_only_guard();
    CREATE TRIGGER options_capture_batches_no_row_mutation
        BEFORE UPDATE OR DELETE ON options_capture_batches
        FOR EACH ROW EXECUTE FUNCTION options_capture_append_only_guard();
    CREATE TRIGGER options_capture_batches_no_truncate
        BEFORE TRUNCATE ON options_capture_batches
        FOR EACH STATEMENT EXECUTE FUNCTION options_capture_append_only_guard();
    CREATE VIEW options_snapshots AS
    SELECT s.id, s.ticker, s.snap_date, s.expiry, s.opt_type, s.strike,
           s.last_price, s.bid, s.ask, s.volume, s.open_interest,
           s.implied_vol, s.in_the_money, s.created_at,
           s.capture_batch_id, s.capture_ordinal, s.capture_started_at,
           s.capture_completed_at, s.provider_regular_market_at
    FROM options_snapshots_all s
    WHERE NOT EXISTS (
        SELECT 1 FROM options_capture_batches b
        WHERE b.ticker = s.ticker
          AND b.snap_date = s.snap_date
          AND b.capture_batch_id IS DISTINCT FROM s.capture_batch_id
          AND b.capture_ordinal >= COALESCE(s.capture_ordinal, 0)
    );
END IF;
END
$options_store$;

-- ============================================================
-- TABLE: options_daily_signals
-- Computed daily options signals per ticker (PCR, IV skew, etc.)
-- ============================================================
CREATE TABLE IF NOT EXISTS options_daily_signals (
    id                      BIGSERIAL PRIMARY KEY,
    ticker                  TEXT NOT NULL,
    signal_date             DATE NOT NULL,
    put_call_ratio          DOUBLE PRECISION,
    max_pain                DOUBLE PRECISION,
    iv_skew                 DOUBLE PRECISION,
    total_oi                BIGINT,
    total_volume            BIGINT,
    near_expiry             DATE,
    spot_price              DOUBLE PRECISION,
    iv_atm                  DOUBLE PRECISION,
    iv_25d_put              DOUBLE PRECISION,
    iv_25d_call             DOUBLE PRECISION,
    iv_m90_put_v1           DOUBLE PRECISION,
    iv_m110_call_v1         DOUBLE PRECISION,
    wing_iv_metadata       JSONB,
    term_structure_slope    DOUBLE PRECISION,
    oi_concentration        DOUBLE PRECISION,
    created_at              TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (ticker, signal_date)
);

CREATE INDEX IF NOT EXISTS idx_opts_signals_ticker_date
    ON options_daily_signals (ticker, signal_date DESC);

-- ============================================================
-- TABLE: options_mispricing_scans
-- Persisted results from the 100x options scanner.
-- ============================================================
CREATE TABLE IF NOT EXISTS options_mispricing_scans (
    id              BIGSERIAL PRIMARY KEY,
    ticker          TEXT NOT NULL,
    scan_date       DATE NOT NULL,
    score           DOUBLE PRECISION NOT NULL,
    payoff_multiple DOUBLE PRECISION NOT NULL,
    direction       TEXT NOT NULL,
    thesis          TEXT NOT NULL,
    signals         JSONB,
    strikes         DOUBLE PRECISION[],
    expiry          DATE,
    spot_price      DOUBLE PRECISION,
    iv_atm          DOUBLE PRECISION,
    confidence      TEXT NOT NULL,
    is_100x         BOOLEAN NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (ticker, scan_date, direction)
);

CREATE INDEX IF NOT EXISTS idx_mispricing_score
    ON options_mispricing_scans (score DESC);
CREATE INDEX IF NOT EXISTS idx_mispricing_100x
    ON options_mispricing_scans (is_100x) WHERE is_100x = TRUE;

-- ============================================================
-- TABLE: model_artifacts
-- Trained model serialization metadata and provenance.
-- ============================================================
CREATE TABLE IF NOT EXISTS model_artifacts (
    id                  SERIAL PRIMARY KEY,
    model_id            INTEGER NOT NULL REFERENCES model_registry(id),
    artifact_path       TEXT NOT NULL,
    artifact_hash       TEXT NOT NULL,
    model_type          TEXT NOT NULL CHECK (model_type IN (
                            'xgboost', 'random_forest', 'rule_based', 'ensemble')),
    feature_names       TEXT[] NOT NULL,
    hyperparameters     JSONB NOT NULL DEFAULT '{}',
    training_metrics    JSONB NOT NULL DEFAULT '{}',
    trained_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    training_start_date DATE,
    training_end_date   DATE
);

CREATE INDEX IF NOT EXISTS idx_model_artifacts_model
    ON model_artifacts (model_id);
CREATE INDEX IF NOT EXISTS idx_model_artifacts_type
    ON model_artifacts (model_type);

-- ============================================================
-- TABLE: shadow_scores
-- Tracks SHADOW model predictions alongside PRODUCTION for comparison.
-- ============================================================
CREATE TABLE IF NOT EXISTS shadow_scores (
    id                      BIGSERIAL PRIMARY KEY,
    scored_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    as_of_date              DATE NOT NULL,
    production_model_id     INTEGER NOT NULL REFERENCES model_registry(id),
    shadow_model_id         INTEGER NOT NULL REFERENCES model_registry(id),
    production_state        TEXT NOT NULL,
    production_confidence   DOUBLE PRECISION NOT NULL,
    shadow_state            TEXT NOT NULL,
    shadow_confidence       DOUBLE PRECISION NOT NULL,
    agreement               BOOLEAN NOT NULL,
    feature_vector          JSONB NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_shadow_scores_date
    ON shadow_scores (as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_shadow_scores_models
    ON shadow_scores (production_model_id, shadow_model_id);

-- Add model_type column to model_registry if not present
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'model_registry' AND column_name = 'model_type'
    ) THEN
        ALTER TABLE model_registry ADD COLUMN model_type TEXT DEFAULT 'rule_based';
    END IF;
END $$;

-- ============================================================
-- TABLE: options_recommendations
-- Logged trade recommendations from the options recommender.
-- ============================================================
CREATE TABLE IF NOT EXISTS options_recommendations (
    id              SERIAL PRIMARY KEY,
    ticker          TEXT NOT NULL,
    direction       TEXT NOT NULL,
    strike          NUMERIC NOT NULL,
    expiry          DATE NOT NULL,
    entry_price     NUMERIC,
    target_price    NUMERIC,
    stop_loss       NUMERIC,
    expected_return NUMERIC,
    kelly_fraction  NUMERIC,
    confidence      NUMERIC,
    thesis          TEXT,
    dealer_context  TEXT,
    sanity_status   JSONB,
    generated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    outcome         TEXT,           -- WIN/LOSS/EXPIRED/OPEN
    actual_return   NUMERIC,
    closed_at       TIMESTAMPTZ,
    -- GRID#1583: the price the outcome settled on (alembic opt_rec_settle_basis_20261211). The
    -- legacy values are the old tracker's rows, backfilled from evidence
    -- (alembic opt_rec_basis_legacy_20261212, scripts/backfill_settle_basis_1583.py).
    settle_basis    TEXT CHECK (settle_basis IS NULL OR settle_basis IN
                        ('settled_close', 'options_capture', 'raw_close_window', 'yfinance_download',
                         'legacy_options_capture', 'legacy_raw_close', 'unknown')),
    -- The stock price and the quote receipt read before the decision (alembic opt_rec_entry_ref_20261229).
    entry_reference JSONB
);

CREATE INDEX IF NOT EXISTS idx_options_rec_ticker
    ON options_recommendations (ticker);
CREATE INDEX IF NOT EXISTS idx_options_rec_generated
    ON options_recommendations (generated_at DESC);
CREATE INDEX IF NOT EXISTS idx_options_rec_expiry_outcome
    ON options_recommendations (expiry) WHERE outcome IS NULL;

-- ============================================================
-- TABLE: scanner_weights
-- Tracks evolving signal weights for the options scanner.
-- Each row is a point-in-time weight snapshot; latest per signal is active.
-- ============================================================
CREATE TABLE IF NOT EXISTS scanner_weights (
    id          SERIAL PRIMARY KEY,
    signal_name TEXT NOT NULL,
    weight      NUMERIC NOT NULL DEFAULT 1.0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reason      TEXT
);

CREATE INDEX IF NOT EXISTS idx_scanner_weights_signal
    ON scanner_weights (signal_name, updated_at DESC);

-- ============================================================
-- TABLE: signal_sources
-- Trust scoring for intelligence edge signals (congressional
-- trades, insider filings, dark pool activity, social, etc.).
-- Tracks signal accuracy over time to build per-source trust.
-- ============================================================
CREATE TABLE IF NOT EXISTS signal_sources (
    id                  SERIAL PRIMARY KEY,
    source_type         TEXT NOT NULL,       -- 'congressional', 'insider', 'darkpool', 'social', etc.
    source_id           TEXT NOT NULL,       -- member name, insider name, account handle
    ticker              TEXT,
    signal_date         DATE NOT NULL,
    signal_type         TEXT NOT NULL,       -- 'BUY', 'SELL', 'CLUSTER_BUY', 'UNUSUAL_VOLUME'
    signal_value        JSONB,              -- details
    outcome             TEXT,               -- filled later: 'CORRECT', 'WRONG', 'PENDING'
    outcome_return      NUMERIC,            -- filled later
    scored_at           TIMESTAMPTZ,
    trust_score         NUMERIC DEFAULT 0.5,
    hit_count           INT DEFAULT 0,
    miss_count          INT DEFAULT 0,
    avg_lead_time_hours NUMERIC,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(source_type, source_id, ticker, signal_date, signal_type)
);

CREATE INDEX IF NOT EXISTS idx_signal_sources_ticker
    ON signal_sources (ticker);
CREATE INDEX IF NOT EXISTS idx_signal_sources_trust
    ON signal_sources (trust_score DESC);
CREATE INDEX IF NOT EXISTS idx_signal_sources_type
    ON signal_sources (source_type, signal_date DESC);

-- ============================================================
-- TABLE: lever_pullers
-- Tracks people and institutions whose actions predict market
-- moves. Populated by intelligence/lever_pullers.py.
-- ============================================================
CREATE TABLE IF NOT EXISTS lever_pullers (
    id                  SERIAL PRIMARY KEY,
    source_type         TEXT NOT NULL,
    source_id           TEXT NOT NULL UNIQUE,
    name                TEXT NOT NULL,
    category            TEXT NOT NULL,
    position            TEXT,
    influence_rank      NUMERIC DEFAULT 0.5,
    motivation_model    TEXT DEFAULT 'unknown',
    trust_score         NUMERIC DEFAULT 0.5,
    avg_lead_time_days  NUMERIC,
    total_signals       INT DEFAULT 0,
    correct_signals     INT DEFAULT 0,
    metadata            JSONB,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_lever_pullers_category
    ON lever_pullers (category);
CREATE INDEX IF NOT EXISTS idx_lever_pullers_influence
    ON lever_pullers (influence_rank DESC);

-- ============================================================
-- TABLE: cross_reference_checks
-- Historical tracking of cross-reference divergence checks
-- comparing official government statistics against physical
-- reality indicators (night lights, shipping, electricity, etc.).
-- ============================================================
CREATE TABLE IF NOT EXISTS cross_reference_checks (
    id                BIGSERIAL PRIMARY KEY,
    name              TEXT NOT NULL,
    category          TEXT NOT NULL,
    official_source   TEXT,
    official_value    DOUBLE PRECISION,
    physical_source   TEXT,
    physical_value    DOUBLE PRECISION,
    divergence_zscore DOUBLE PRECISION,
    assessment        TEXT,
    implication       TEXT,
    confidence        DOUBLE PRECISION,
    checked_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_crossref_category
    ON cross_reference_checks (category, checked_at DESC);
CREATE INDEX IF NOT EXISTS idx_crossref_assessment
    ON cross_reference_checks (assessment, checked_at DESC);

-- ============================================================
-- TABLE: actors
-- Named individuals and entities in the global financial power
-- structure — central bankers, politicians, fund managers,
-- insiders, activists, sovereign wealth funds.
-- ============================================================
CREATE TABLE IF NOT EXISTS actors (
    id                  TEXT PRIMARY KEY,
    name                TEXT NOT NULL,
    tier                TEXT NOT NULL,
    category            TEXT NOT NULL,
    title               TEXT,
    net_worth_estimate  NUMERIC,
    aum                 NUMERIC,
    influence_score     NUMERIC DEFAULT 0.5,
    trust_score         NUMERIC DEFAULT 0.5,
    motivation_model    TEXT DEFAULT 'unknown',
    connections         JSONB DEFAULT '[]',
    known_positions     JSONB DEFAULT '[]',
    board_seats         JSONB DEFAULT '[]',
    political_affiliations JSONB DEFAULT '[]',
    data_sources        JSONB DEFAULT '[]',
    credibility         TEXT DEFAULT 'inferred',
    metadata            JSONB DEFAULT '{}',
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_actors_tier
    ON actors (tier);
CREATE INDEX IF NOT EXISTS idx_actors_influence
    ON actors (influence_score DESC);

-- ============================================================
-- TABLE: wealth_flows
-- Tracked capital movements between actors, sectors, and
-- companies with confidence levels and evidence provenance.
-- ============================================================
CREATE TABLE IF NOT EXISTS wealth_flows (
    id              SERIAL PRIMARY KEY,
    from_actor      TEXT REFERENCES actors(id),
    to_entity       TEXT NOT NULL,
    amount_estimate NUMERIC,
    confidence      TEXT DEFAULT 'inferred',
    evidence        JSONB DEFAULT '[]',
    flow_date       DATE,
    implication     TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_wealth_flows_date
    ON wealth_flows (flow_date DESC);
CREATE INDEX IF NOT EXISTS idx_wealth_flows_actor
    ON wealth_flows (from_actor);

-- ============================================================
-- TABLE: dollar_flows
-- Normalized USD amounts for all signal sources. Converts
-- congressional trades, insider filings, dark pool activity,
-- 13F, ETF flows, whale options, and prediction markets into
-- a single comparable dollar figure.
-- ============================================================
CREATE TABLE IF NOT EXISTS dollar_flows (
    id              SERIAL PRIMARY KEY,
    source_type     TEXT NOT NULL,
    actor_name      TEXT,
    ticker          TEXT,
    amount_usd      NUMERIC NOT NULL,
    direction       TEXT NOT NULL,          -- 'inflow' or 'outflow'
    confidence      TEXT DEFAULT 'estimated',
    evidence        JSONB,
    flow_date       DATE NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    -- 13F is non-directional (owner decision 2026-11-23); existing databases
    -- get this from alembic revision df_13f_observed_20261127.
    CONSTRAINT dollar_flows_13f_observed_only CHECK (source_type <> '13f' OR direction = 'observed'),
    -- ETF dollar volume is unsigned: an etf_flow row names its direction_basis and
    -- is 'neutral' on 'unsigned_volume'; existing databases get this from alembic
    -- revision df_etf_flow_basis_20261128.
    CONSTRAINT dollar_flows_etf_flow_direction_basis CHECK (source_type <> 'etf_flow' OR (COALESCE(jsonb_typeof(evidence -> 'direction_basis'), '') = 'string' AND evidence ->> 'direction_basis' <> '' AND (direction = 'neutral' OR evidence ->> 'direction_basis' <> 'unsigned_volume')))
);

CREATE INDEX IF NOT EXISTS idx_dollar_flows_ticker
    ON dollar_flows (ticker, flow_date DESC);
CREATE INDEX IF NOT EXISTS idx_dollar_flows_source
    ON dollar_flows (source_type, flow_date DESC);
CREATE INDEX IF NOT EXISTS idx_dollar_flows_date
    ON dollar_flows (flow_date DESC);
CREATE INDEX IF NOT EXISTS idx_dollar_flows_amount
    ON dollar_flows (amount_usd DESC);

-- ============================================================
-- TABLE: source_accuracy
-- Pairwise source comparison results for redundant features.
-- ============================================================
CREATE TABLE IF NOT EXISTS source_accuracy (
    id                    SERIAL PRIMARY KEY,
    feature_name          TEXT NOT NULL,
    source_a              TEXT NOT NULL,
    source_b              TEXT NOT NULL,
    correlation           NUMERIC,
    mean_deviation        NUMERIC,
    max_deviation         NUMERIC,
    timeliness_winner     TEXT,
    completeness_winner   TEXT,
    accuracy_winner       TEXT,
    overall_winner        TEXT,
    checked_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_source_accuracy_feature
    ON source_accuracy (feature_name, checked_at DESC);

-- ============================================================
-- TABLE: source_discrepancies
-- Active discrepancy log with third-source resolution.
-- ============================================================
CREATE TABLE IF NOT EXISTS source_discrepancies (
    id                    SERIAL PRIMARY KEY,
    feature_name          TEXT NOT NULL,
    source_a              TEXT NOT NULL,
    value_a               NUMERIC,
    source_b              TEXT NOT NULL,
    value_b               NUMERIC,
    deviation             NUMERIC,
    third_source          TEXT,
    third_value           NUMERIC,
    resolution            TEXT,
    detected_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_discrepancies_date
    ON source_discrepancies (detected_at DESC);

-- ============================================================
-- TABLE: thesis_snapshots
-- Versioned archive of unified thesis states over time.
-- ============================================================
CREATE TABLE IF NOT EXISTS thesis_snapshots (
    id                    SERIAL PRIMARY KEY,
    timestamp             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    overall_direction     TEXT NOT NULL,
    conviction            NUMERIC,
    key_drivers           JSONB,
    risk_factors          JSONB,
    model_states          JSONB,
    narrative             TEXT,
    outcome               TEXT,
    actual_market_move    NUMERIC,
    scored_at             TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_thesis_snapshots_ts
    ON thesis_snapshots (timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_thesis_snapshots_unscored
    ON thesis_snapshots (timestamp) WHERE outcome IS NULL;

-- ============================================================
-- TABLE: thesis_postmortems
-- Post-mortem analysis for wrong or partially-correct theses.
-- ============================================================
CREATE TABLE IF NOT EXISTS thesis_postmortems (
    id                    SERIAL PRIMARY KEY,
    snapshot_id           INT REFERENCES thesis_snapshots(id),
    thesis_direction      TEXT,
    actual_direction      TEXT,
    models_right          JSONB,
    models_wrong          JSONB,
    what_we_missed        TEXT,
    root_cause            TEXT,
    lesson                TEXT,
    generated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_thesis_pm_snapshot
    ON thesis_postmortems (snapshot_id);

-- ============================================================
-- SCHEMA: astrogrid
-- Separate write boundary for AstroGrid-derived state.
-- AstroGrid may read from shared GRID inputs, but it writes only here.
-- ============================================================
CREATE SCHEMA IF NOT EXISTS astrogrid;

-- New SPY close evidence only. Legacy resolved rows have no receipt and are
-- deliberately not promoted or backfilled.
CREATE TABLE IF NOT EXISTS astrogrid.price_close_receipt (
    id                  BIGSERIAL PRIMARY KEY,
    contract_version    TEXT NOT NULL CHECK (contract_version = 'spy_close_v1'),
    raw_series_id       BIGINT NOT NULL UNIQUE REFERENCES raw_series(id),
    resolved_series_id  BIGINT NOT NULL UNIQUE REFERENCES resolved_series(id),
    feature_id          INTEGER NOT NULL REFERENCES feature_registry(id),
    obs_date            DATE NOT NULL,
    price_basis         TEXT NOT NULL CHECK (price_basis = 'YF:SPY:close'),
    available_at        TIMESTAMPTZ NOT NULL,
    value               DOUBLE PRECISION NOT NULL CHECK (value > 0 AND value < 'Infinity'::float8),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (contract_version, feature_id, obs_date)
);
CREATE INDEX IF NOT EXISTS idx_price_close_receipt_available
    ON astrogrid.price_close_receipt (feature_id, obs_date, available_at);

CREATE TABLE IF NOT EXISTS astrogrid.grid_input_allowlist (
    id            BIGSERIAL PRIMARY KEY,
    input_kind    TEXT NOT NULL CHECK (input_kind IN ('feature', 'table', 'view', 'briefing', 'series')),
    object_name   TEXT NOT NULL,
    purpose       TEXT NOT NULL,
    notes         TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deprecated_at TIMESTAMPTZ,
    UNIQUE (input_kind, object_name)
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_allowlist_kind
    ON astrogrid.grid_input_allowlist (input_kind);
CREATE INDEX IF NOT EXISTS idx_astrogrid_allowlist_active
    ON astrogrid.grid_input_allowlist (input_kind, object_name) WHERE deprecated_at IS NULL;

CREATE TABLE IF NOT EXISTS astrogrid.celestial_object_registry (
    id              BIGSERIAL PRIMARY KEY,
    object_key      TEXT NOT NULL UNIQUE,
    display_name    TEXT NOT NULL,
    object_class    TEXT NOT NULL CHECK (object_class IN (
                        'luminary', 'planet', 'node', 'asteroid',
                        'fixed_star', 'satellite', 'surface', 'region',
                        'mission', 'field')),
    source          TEXT NOT NULL,
    precision_label TEXT NOT NULL CHECK (precision_label IN (
                        'authoritative', 'derived', 'approximate', 'mixed')),
    visual_priority INTEGER NOT NULL DEFAULT 0,
    track_mode      TEXT NOT NULL CHECK (track_mode IN ('reliable', 'experimental', 'derived')),
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deprecated_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_object_registry_class
    ON astrogrid.celestial_object_registry (object_class);
CREATE INDEX IF NOT EXISTS idx_astrogrid_object_registry_enabled
    ON astrogrid.celestial_object_registry (enabled);

CREATE TABLE IF NOT EXISTS astrogrid.lens_set (
    id               BIGSERIAL PRIMARY KEY,
    lens_set_key     TEXT NOT NULL,
    version          INTEGER NOT NULL CHECK (version > 0),
    name             TEXT NOT NULL,
    mode             TEXT NOT NULL CHECK (mode IN ('solo', 'chorus', 'intersection', 'shadow')),
    allowed_lenses   TEXT[] NOT NULL DEFAULT '{}'::text[],
    forbidden_lenses TEXT[] NOT NULL DEFAULT '{}'::text[],
    weighting        JSONB NOT NULL DEFAULT '{}'::jsonb,
    doctrine         TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (lens_set_key, version)
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_lens_set_key
    ON astrogrid.lens_set (lens_set_key, version DESC);

CREATE TABLE IF NOT EXISTS astrogrid.sky_snapshot (
    id                   BIGSERIAL PRIMARY KEY,
    snapshot_date        DATE NOT NULL,
    snapshot_ts          TIMESTAMPTZ NOT NULL,
    location_key         TEXT NOT NULL DEFAULT 'geocentric',
    source_mode          TEXT NOT NULL CHECK (source_mode IN ('grid', 'local', 'archive', 'hybrid')),
    precision_label      TEXT NOT NULL CHECK (precision_label IN (
                             'authoritative', 'derived', 'approximate', 'mixed')),
    source_trace         JSONB NOT NULL DEFAULT '{}'::jsonb,
    bodies_payload       JSONB NOT NULL DEFAULT '[]'::jsonb,
    aspects_payload      JSONB NOT NULL DEFAULT '[]'::jsonb,
    cycles_payload       JSONB NOT NULL DEFAULT '{}'::jsonb,
    events_payload       JSONB NOT NULL DEFAULT '[]'::jsonb,
    signals_payload      JSONB NOT NULL DEFAULT '{}'::jsonb,
    grid_overlay_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (snapshot_ts, location_key, source_mode)
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_snapshot_date
    ON astrogrid.sky_snapshot (snapshot_date DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_snapshot_source
    ON astrogrid.sky_snapshot (source_mode, snapshot_date DESC);

CREATE TABLE IF NOT EXISTS astrogrid.engine_run (
    id                    BIGSERIAL PRIMARY KEY,
    sky_snapshot_id       BIGINT NOT NULL REFERENCES astrogrid.sky_snapshot(id),
    lens_set_id           BIGINT REFERENCES astrogrid.lens_set(id),
    engine_key            TEXT NOT NULL,
    engine_family         TEXT NOT NULL,
    provider_mode         TEXT NOT NULL CHECK (provider_mode IN ('deterministic', 'llm', 'hybrid')),
    model_name            TEXT,
    direction_label       TEXT,
    confidence            DOUBLE PRECISION CHECK (confidence BETWEEN 0 AND 1),
    horizon_label         TEXT,
    reading               TEXT NOT NULL,
    omen                  TEXT,
    prediction            TEXT,
    claim_payload         JSONB NOT NULL DEFAULT '[]'::jsonb,
    rationale_payload     JSONB NOT NULL DEFAULT '[]'::jsonb,
    contradiction_payload JSONB NOT NULL DEFAULT '[]'::jsonb,
    feature_trace         JSONB NOT NULL DEFAULT '{}'::jsonb,
    citation_payload      JSONB NOT NULL DEFAULT '[]'::jsonb,
    raw_output            JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_engine_run_snapshot
    ON astrogrid.engine_run (sky_snapshot_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_engine_run_key
    ON astrogrid.engine_run (engine_key, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.seer_run (
    id                     BIGSERIAL PRIMARY KEY,
    sky_snapshot_id        BIGINT NOT NULL REFERENCES astrogrid.sky_snapshot(id),
    lens_set_id            BIGINT REFERENCES astrogrid.lens_set(id),
    merge_mode             TEXT NOT NULL CHECK (merge_mode IN ('solo', 'chorus', 'intersection', 'shadow')),
    supporting_lenses      TEXT[] NOT NULL DEFAULT '{}'::text[],
    source_engine_runs     JSONB NOT NULL DEFAULT '[]'::jsonb,
    convergence_map        JSONB NOT NULL DEFAULT '{}'::jsonb,
    contradiction_map      JSONB NOT NULL DEFAULT '{}'::jsonb,
    world_overlay_payload  JSONB NOT NULL DEFAULT '{}'::jsonb,
    reading                TEXT NOT NULL,
    prediction             TEXT NOT NULL,
    confidence             DOUBLE PRECISION CHECK (confidence BETWEEN 0 AND 1),
    confidence_band        TEXT CHECK (confidence_band IN ('low', 'medium', 'high', 'extreme')),
    key_factors            JSONB NOT NULL DEFAULT '[]'::jsonb,
    conflict_payload       JSONB NOT NULL DEFAULT '[]'::jsonb,
    action_bias            TEXT,
    window_label           TEXT,
    raw_output             JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_seer_run_snapshot
    ON astrogrid.seer_run (sky_snapshot_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_seer_run_conf_band
    ON astrogrid.seer_run (confidence_band, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.persona_run (
    id               BIGSERIAL PRIMARY KEY,
    seer_run_id      BIGINT REFERENCES astrogrid.seer_run(id),
    lens_set_id      BIGINT REFERENCES astrogrid.lens_set(id),
    persona_key      TEXT NOT NULL,
    provider_mode    TEXT NOT NULL CHECK (provider_mode IN ('deterministic', 'llm', 'hybrid')),
    model_name       TEXT,
    question         TEXT NOT NULL,
    declared_lens    TEXT,
    allowed_lenses   TEXT[] NOT NULL DEFAULT '{}'::text[],
    excluded_lenses  TEXT[] NOT NULL DEFAULT '{}'::text[],
    answer_text      TEXT NOT NULL,
    answer_payload   JSONB NOT NULL DEFAULT '{}'::jsonb,
    citation_payload JSONB NOT NULL DEFAULT '[]'::jsonb,
    raw_output       JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_persona_run_seer
    ON astrogrid.persona_run (seer_run_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_persona_run_key
    ON astrogrid.persona_run (persona_key, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.hypothesis_log (
    id                 BIGSERIAL PRIMARY KEY,
    sky_snapshot_id    BIGINT NOT NULL REFERENCES astrogrid.sky_snapshot(id),
    seer_run_id        BIGINT REFERENCES astrogrid.seer_run(id),
    hypothesis_key     TEXT NOT NULL,
    title              TEXT NOT NULL,
    statement          TEXT NOT NULL,
    action_label       TEXT NOT NULL,
    window_start       TIMESTAMPTZ,
    window_end         TIMESTAMPTZ,
    confidence         DOUBLE PRECISION CHECK (confidence BETWEEN 0 AND 1),
    supporting_lenses  TEXT[] NOT NULL DEFAULT '{}'::text[],
    supporting_runs    JSONB NOT NULL DEFAULT '[]'::jsonb,
    feature_payload    JSONB NOT NULL DEFAULT '{}'::jsonb,
    event_payload      JSONB NOT NULL DEFAULT '[]'::jsonb,
    outcome_state      TEXT NOT NULL DEFAULT 'open' CHECK (outcome_state IN (
                           'open', 'confirmed', 'mixed', 'failed', 'expired')),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_hypothesis_snapshot
    ON astrogrid.hypothesis_log (sky_snapshot_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_hypothesis_state
    ON astrogrid.hypothesis_log (outcome_state, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_hypothesis_key
    ON astrogrid.hypothesis_log (hypothesis_key, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.world_state (
    id                   BIGSERIAL PRIMARY KEY,
    sky_snapshot_id      BIGINT NOT NULL REFERENCES astrogrid.sky_snapshot(id),
    seer_run_id          BIGINT REFERENCES astrogrid.seer_run(id),
    atlas_payload        JSONB NOT NULL DEFAULT '{}'::jsonb,
    observatory_payload  JSONB NOT NULL DEFAULT '{}'::jsonb,
    coordinate_payload   JSONB NOT NULL DEFAULT '{}'::jsonb,
    capital_flow_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_world_state_snapshot
    ON astrogrid.world_state (sky_snapshot_id, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.outcome_log (
    id               BIGSERIAL PRIMARY KEY,
    target_kind      TEXT NOT NULL CHECK (target_kind IN (
                         'engine_run', 'seer_run', 'persona_run', 'hypothesis')),
    target_id        BIGINT NOT NULL,
    horizon_label    TEXT,
    observed_at      TIMESTAMPTZ NOT NULL,
    outcome_state    TEXT NOT NULL CHECK (outcome_state IN (
                         'open', 'confirmed', 'mixed', 'failed', 'expired')),
    observed_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    score            DOUBLE PRECISION,
    notes            TEXT,
    provenance       JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_outcome_target
    ON astrogrid.outcome_log (target_kind, target_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_outcome_state
    ON astrogrid.outcome_log (outcome_state, observed_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.session_log (
    id              BIGSERIAL PRIMARY KEY,
    session_key     TEXT NOT NULL,
    event_type      TEXT NOT NULL CHECK (event_type IN (
                        'open', 'view', 'config', 'sync', 'question', 'close')),
    page_key        TEXT,
    lens_set_id     BIGINT REFERENCES astrogrid.lens_set(id),
    sky_snapshot_id BIGINT REFERENCES astrogrid.sky_snapshot(id),
    seer_run_id     BIGINT REFERENCES astrogrid.seer_run(id),
    persona_run_id  BIGINT REFERENCES astrogrid.persona_run(id),
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_session_key
    ON astrogrid.session_log (session_key, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_session_event
    ON astrogrid.session_log (event_type, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.weight_version (
    id                BIGSERIAL PRIMARY KEY,
    version_key       TEXT NOT NULL UNIQUE,
    status            TEXT NOT NULL CHECK (status IN ('active', 'shadow', 'retired')),
    grid_weights      JSONB NOT NULL DEFAULT '{}'::jsonb,
    mystical_weights  JSONB NOT NULL DEFAULT '{}'::jsonb,
    notes             TEXT,
    approved_by       TEXT,
    approved_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_weight_version_status
    ON astrogrid.weight_version (status, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.prediction_run (
    id                          BIGSERIAL PRIMARY KEY,
    prediction_id               TEXT NOT NULL UNIQUE,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    as_of_ts                    TIMESTAMPTZ NOT NULL,
    horizon_label               TEXT NOT NULL CHECK (horizon_label IN ('macro', 'swing')),
    target_universe             TEXT NOT NULL,
    scoring_class               TEXT NOT NULL DEFAULT 'liquid_market'
        CHECK (scoring_class IN ('liquid_market', 'illiquid_real_asset', 'macro_narrative', 'unscored_experimental')),
    target_symbols              JSONB NOT NULL DEFAULT '[]'::jsonb,
    question                    TEXT NOT NULL,
    call                        TEXT NOT NULL,
    timing                      TEXT NOT NULL,
    setup                       TEXT NOT NULL,
    invalidation                TEXT NOT NULL,
    note                        TEXT,
    seer_summary                TEXT,
    market_overlay_snapshot     JSONB NOT NULL DEFAULT '{}'::jsonb,
    mystical_feature_payload    JSONB NOT NULL DEFAULT '{}'::jsonb,
    grid_feature_payload        JSONB NOT NULL DEFAULT '{}'::jsonb,
    weight_version              TEXT NOT NULL,
    model_version               TEXT NOT NULL,
    live_or_local               TEXT NOT NULL CHECK (live_or_local IN ('live', 'local', 'archive', 'hybrid')),
    status                      TEXT NOT NULL CHECK (status IN ('pending', 'scored', 'invalidated', 'expired')),
    comparable_publish_status   TEXT NOT NULL DEFAULT 'not_attempted' CHECK (comparable_publish_status IN ('not_attempted', 'published', 'failed')),
    comparable_prediction_ref   TEXT,
    comparable_publish_payload  JSONB NOT NULL DEFAULT '{}'::jsonb,
    lens_set_id                 BIGINT REFERENCES astrogrid.lens_set(id),
    sky_snapshot_id             BIGINT REFERENCES astrogrid.sky_snapshot(id),
    seer_run_id                 BIGINT REFERENCES astrogrid.seer_run(id),
    persona_run_id              BIGINT REFERENCES astrogrid.persona_run(id)
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_run_created
    ON astrogrid.prediction_run (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_run_status
    ON astrogrid.prediction_run (status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_run_horizon
    ON astrogrid.prediction_run (horizon_label, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_run_scoring_class
    ON astrogrid.prediction_run (scoring_class, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.prediction_postmortem (
    id                          BIGSERIAL PRIMARY KEY,
    prediction_run_id           BIGINT NOT NULL UNIQUE REFERENCES astrogrid.prediction_run(id),
    state                       TEXT NOT NULL CHECK (state IN ('pending', 'scored', 'finalized')),
    summary                     TEXT NOT NULL,
    dominant_grid_drivers       JSONB NOT NULL DEFAULT '[]'::jsonb,
    dominant_mystical_drivers   JSONB NOT NULL DEFAULT '[]'::jsonb,
    invalidation_rule           TEXT,
    feature_family_summary      JSONB NOT NULL DEFAULT '{}'::jsonb,
    raw_payload                 JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_postmortem_state
    ON astrogrid.prediction_postmortem (state, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.prediction_score (
    id                          BIGSERIAL PRIMARY KEY,
    prediction_run_id           BIGINT NOT NULL UNIQUE REFERENCES astrogrid.prediction_run(id),
    scored_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    benchmark_symbol            TEXT,
    realized_return             DOUBLE PRECISION,
    benchmark_return            DOUBLE PRECISION,
    alpha_vs_benchmark          DOUBLE PRECISION,
    verdict                     TEXT CHECK (verdict IN ('hit', 'miss', 'partial', 'invalidated', 'expired')),
    invalidation_status         TEXT CHECK (invalidation_status IN ('respected', 'violated', 'not_triggered', 'unknown')),
    max_favorable_excursion     DOUBLE PRECISION,
    max_adverse_excursion       DOUBLE PRECISION,
    regime_context              JSONB NOT NULL DEFAULT '{}'::jsonb,
    attribution_grid            JSONB NOT NULL DEFAULT '[]'::jsonb,
    attribution_mystical        JSONB NOT NULL DEFAULT '[]'::jsonb,
    attribution_noise           JSONB NOT NULL DEFAULT '[]'::jsonb,
    raw_payload                 JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_score_scored
    ON astrogrid.prediction_score (scored_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_score_verdict
    ON astrogrid.prediction_score (verdict, scored_at DESC);

-- Legacy grid-crypto-v1 rescores and bounded scorer skips
-- (migrations/versions/ag_legacy_rescore_20261105.py).
CREATE TABLE IF NOT EXISTS astrogrid.prediction_score_legacy_rescore (
    id                          BIGSERIAL PRIMARY KEY,
    prediction_run_id           BIGINT NOT NULL UNIQUE REFERENCES astrogrid.prediction_run(id),
    score_version               TEXT NOT NULL,
    superseded_score_id         BIGINT REFERENCES astrogrid.prediction_score(id),
    target_symbols              JSONB NOT NULL,
    scored_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    benchmark_symbol            TEXT,
    realized_return             DOUBLE PRECISION,
    benchmark_return            DOUBLE PRECISION,
    alpha_vs_benchmark          DOUBLE PRECISION,
    verdict                     TEXT CHECK (verdict IN ('hit', 'miss', 'partial', 'invalidated', 'expired')),
    invalidation_status         TEXT CHECK (invalidation_status IN ('respected', 'violated', 'not_triggered', 'unknown')),
    max_favorable_excursion     DOUBLE PRECISION,
    max_adverse_excursion       DOUBLE PRECISION,
    regime_context              JSONB NOT NULL DEFAULT '{}'::jsonb,
    attribution_grid            JSONB NOT NULL DEFAULT '[]'::jsonb,
    attribution_mystical        JSONB NOT NULL DEFAULT '[]'::jsonb,
    attribution_noise           JSONB NOT NULL DEFAULT '[]'::jsonb,
    raw_payload                 JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS astrogrid.prediction_score_skip (
    id                          BIGSERIAL PRIMARY KEY,
    prediction_run_id           BIGINT NOT NULL REFERENCES astrogrid.prediction_run(id),
    attempt_date                DATE NOT NULL,
    reason                      TEXT NOT NULL,
    permanent                   BOOLEAN NOT NULL DEFAULT FALSE,
    detail                      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (prediction_run_id, attempt_date)
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_score_legacy_rescore_scored
    ON astrogrid.prediction_score_legacy_rescore (scored_at DESC);
CREATE INDEX IF NOT EXISTS idx_astrogrid_prediction_score_skip_run
    ON astrogrid.prediction_score_skip (prediction_run_id, attempt_date DESC);

CREATE TABLE IF NOT EXISTS astrogrid.backtest_run (
    id                          BIGSERIAL PRIMARY KEY,
    run_key                     TEXT NOT NULL UNIQUE,
    strategy_variant            TEXT NOT NULL CHECK (strategy_variant IN ('grid_only', 'grid_plus_mystical', 'mystical_only')),
    horizon_label               TEXT NOT NULL CHECK (horizon_label IN ('macro', 'swing')),
    target_universe             TEXT NOT NULL,
    started_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at                TIMESTAMPTZ,
    status                      TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    window_start                DATE,
    window_end                  DATE,
    params_payload              JSONB NOT NULL DEFAULT '{}'::jsonb,
    summary_payload             JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_backtest_run_variant
    ON astrogrid.backtest_run (strategy_variant, started_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.backtest_result (
    id                          BIGSERIAL PRIMARY KEY,
    backtest_run_id             BIGINT NOT NULL REFERENCES astrogrid.backtest_run(id),
    result_key                  TEXT NOT NULL,
    strategy_variant            TEXT NOT NULL CHECK (strategy_variant IN ('grid_only', 'grid_plus_mystical', 'mystical_only')),
    target_symbol               TEXT,
    as_of_date                  DATE,
    alpha_vs_benchmark          DOUBLE PRECISION,
    metrics_payload             JSONB NOT NULL DEFAULT '{}'::jsonb,
    attribution_grid            JSONB NOT NULL DEFAULT '[]'::jsonb,
    attribution_mystical        JSONB NOT NULL DEFAULT '[]'::jsonb,
    attribution_noise           JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (backtest_run_id, result_key)
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_backtest_result_variant
    ON astrogrid.backtest_result (strategy_variant, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.review_run (
    id                          BIGSERIAL PRIMARY KEY,
    review_key                  TEXT NOT NULL UNIQUE,
    provider_mode               TEXT NOT NULL CHECK (provider_mode IN ('deterministic', 'llm', 'hybrid')),
    model_name                  TEXT,
    based_on_prediction_count   INTEGER NOT NULL DEFAULT 0,
    based_on_backtest_window    JSONB NOT NULL DEFAULT '{}'::jsonb,
    input_payload               JSONB NOT NULL DEFAULT '{}'::jsonb,
    review_payload              JSONB NOT NULL DEFAULT '{}'::jsonb,
    status                      TEXT NOT NULL CHECK (status IN ('pending', 'completed', 'failed')),
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_review_run_created
    ON astrogrid.review_run (created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.weight_proposal (
    id                          BIGSERIAL PRIMARY KEY,
    weight_proposal_id          TEXT NOT NULL UNIQUE,
    review_run_id               BIGINT REFERENCES astrogrid.review_run(id),
    based_on_prediction_count   INTEGER NOT NULL DEFAULT 0,
    based_on_backtest_window    JSONB NOT NULL DEFAULT '{}'::jsonb,
    proposed_grid_weights       JSONB NOT NULL DEFAULT '{}'::jsonb,
    proposed_mystical_weights   JSONB NOT NULL DEFAULT '{}'::jsonb,
    reasoning_summary           TEXT,
    confidence                  DOUBLE PRECISION CHECK (confidence BETWEEN 0 AND 1),
    status                      TEXT NOT NULL CHECK (status IN ('pending_review', 'approved', 'rejected', 'superseded')),
    approved_weight_version_id  BIGINT REFERENCES astrogrid.weight_version(id),
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_weight_proposal_status
    ON astrogrid.weight_proposal (status, created_at DESC);

CREATE TABLE IF NOT EXISTS astrogrid.weight_proposal_decision (
    id                          BIGSERIAL PRIMARY KEY,
    decision_key                TEXT NOT NULL UNIQUE,
    weight_proposal_id          TEXT NOT NULL REFERENCES astrogrid.weight_proposal(weight_proposal_id),
    decision                    TEXT NOT NULL CHECK (decision IN ('approved', 'rejected', 'superseded')),
    decided_by                  TEXT,
    notes                       TEXT,
    approved_weight_version_id  BIGINT REFERENCES astrogrid.weight_version(id),
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_astrogrid_weight_proposal_decision_created
    ON astrogrid.weight_proposal_decision (weight_proposal_id, created_at DESC);

CREATE OR REPLACE FUNCTION astrogrid.prevent_log_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not permitted on id=%',
        TG_TABLE_NAME, TG_OP, COALESCE(OLD.id, NEW.id);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_astrogrid_lens_set_no_mutation ON astrogrid.lens_set;
CREATE TRIGGER trg_astrogrid_lens_set_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.lens_set
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_sky_snapshot_no_mutation ON astrogrid.sky_snapshot;
CREATE TRIGGER trg_astrogrid_sky_snapshot_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.sky_snapshot
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_engine_run_no_mutation ON astrogrid.engine_run;
CREATE TRIGGER trg_astrogrid_engine_run_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.engine_run
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_seer_run_no_mutation ON astrogrid.seer_run;
CREATE TRIGGER trg_astrogrid_seer_run_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.seer_run
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_persona_run_no_mutation ON astrogrid.persona_run;
CREATE TRIGGER trg_astrogrid_persona_run_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.persona_run
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_hypothesis_log_no_mutation ON astrogrid.hypothesis_log;
CREATE TRIGGER trg_astrogrid_hypothesis_log_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.hypothesis_log
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_world_state_no_mutation ON astrogrid.world_state;
CREATE TRIGGER trg_astrogrid_world_state_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.world_state
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_outcome_log_no_mutation ON astrogrid.outcome_log;
CREATE TRIGGER trg_astrogrid_outcome_log_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.outcome_log
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_session_log_no_mutation ON astrogrid.session_log;
CREATE TRIGGER trg_astrogrid_session_log_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.session_log
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_weight_version_no_mutation ON astrogrid.weight_version;
CREATE TRIGGER trg_astrogrid_weight_version_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.weight_version
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_prediction_run_no_mutation ON astrogrid.prediction_run;
CREATE TRIGGER trg_astrogrid_prediction_run_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.prediction_run
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_prediction_postmortem_no_mutation ON astrogrid.prediction_postmortem;
CREATE TRIGGER trg_astrogrid_prediction_postmortem_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.prediction_postmortem
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_prediction_score_no_mutation ON astrogrid.prediction_score;
CREATE TRIGGER trg_astrogrid_prediction_score_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.prediction_score
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_prediction_score_legacy_rescore_no_mutation ON astrogrid.prediction_score_legacy_rescore;
CREATE TRIGGER trg_astrogrid_prediction_score_legacy_rescore_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.prediction_score_legacy_rescore
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_prediction_score_skip_no_mutation ON astrogrid.prediction_score_skip;
CREATE TRIGGER trg_astrogrid_prediction_score_skip_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.prediction_score_skip
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_backtest_run_no_mutation ON astrogrid.backtest_run;
CREATE TRIGGER trg_astrogrid_backtest_run_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.backtest_run
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_backtest_result_no_mutation ON astrogrid.backtest_result;
CREATE TRIGGER trg_astrogrid_backtest_result_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.backtest_result
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_review_run_no_mutation ON astrogrid.review_run;
CREATE TRIGGER trg_astrogrid_review_run_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.review_run
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_weight_proposal_no_mutation ON astrogrid.weight_proposal;
CREATE TRIGGER trg_astrogrid_weight_proposal_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.weight_proposal
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

DROP TRIGGER IF EXISTS trg_astrogrid_weight_proposal_decision_no_mutation ON astrogrid.weight_proposal_decision;
CREATE TRIGGER trg_astrogrid_weight_proposal_decision_no_mutation
    BEFORE UPDATE OR DELETE ON astrogrid.weight_proposal_decision
    FOR EACH ROW EXECUTE FUNCTION astrogrid.prevent_log_mutation();

INSERT INTO astrogrid.grid_input_allowlist (input_kind, object_name, purpose, notes)
VALUES
    ('feature', 'geomagnetic_kp_index', 'Solar weather overlay for AstroGrid timing state.', 'Read-only input from public.resolved_series.'),
    ('feature', 'geomagnetic_ap_index', 'Secondary geomagnetic overlay.', 'Read-only input from public.resolved_series.'),
    ('feature', 'sunspot_number', 'Solar-cycle context for AstroGrid signal state.', 'Read-only input from public.resolved_series.'),
    ('feature', 'solar_flux_10_7cm', 'Solar radio flux overlay.', 'Read-only input from public.resolved_series.'),
    ('feature', 'solar_wind_speed', 'Solar wind overlay.', 'Read-only input from public.resolved_series.'),
    ('feature', 'solar_storm_probability', 'Storm-risk overlay.', 'Read-only input from public.resolved_series.'),
    ('feature', 'solar_cycle_phase', 'Solar-cycle phase overlay.', 'Read-only input from public.resolved_series.'),
    ('feature', 'nakshatra_index', 'Cross-check for historical nakshatra studies.', 'Read-only input from public.resolved_series.'),
    ('feature', 'spy_full', 'Market overlay for retrospective scoring and correlation only.', 'AstroGrid may read this; it must not write derived outputs back into GRID market tables.'),
    ('table', 'regime_history', 'Read-only regime overlay when available.', 'Optional upstream table outside astrogrid schema.'),
    ('table', 'briefings', 'Legacy celestial briefing cache if present.', 'Optional upstream table outside astrogrid schema.'),
    ('table', 'celestial_briefings', 'Preferred celestial briefing cache if present.', 'Optional upstream table outside astrogrid schema.')
ON CONFLICT (input_kind, object_name) DO NOTHING;

INSERT INTO astrogrid.celestial_object_registry (
    object_key, display_name, object_class, source, precision_label, visual_priority, track_mode, metadata
)
VALUES
    ('sun', 'Sun', 'luminary', 'analysis.ephemeris', 'derived', 100, 'reliable', '{"glyph":"Su"}'::jsonb),
    ('moon', 'Moon', 'luminary', 'analysis.ephemeris', 'derived', 95, 'reliable', '{"glyph":"Mo"}'::jsonb),
    ('mercury', 'Mercury', 'planet', 'analysis.ephemeris', 'derived', 90, 'reliable', '{"glyph":"Me"}'::jsonb),
    ('venus', 'Venus', 'planet', 'analysis.ephemeris', 'derived', 88, 'reliable', '{"glyph":"Ve"}'::jsonb),
    ('mars', 'Mars', 'planet', 'analysis.ephemeris', 'derived', 86, 'reliable', '{"glyph":"Ma"}'::jsonb),
    ('jupiter', 'Jupiter', 'planet', 'analysis.ephemeris', 'derived', 84, 'reliable', '{"glyph":"Ju"}'::jsonb),
    ('saturn', 'Saturn', 'planet', 'analysis.ephemeris', 'derived', 82, 'reliable', '{"glyph":"Sa"}'::jsonb),
    ('uranus', 'Uranus', 'planet', 'analysis.ephemeris', 'derived', 76, 'reliable', '{"glyph":"Ur"}'::jsonb),
    ('neptune', 'Neptune', 'planet', 'analysis.ephemeris', 'derived', 74, 'reliable', '{"glyph":"Ne"}'::jsonb),
    ('pluto', 'Pluto', 'planet', 'analysis.ephemeris', 'derived', 72, 'reliable', '{"glyph":"Pl"}'::jsonb),
    ('rahu', 'Rahu', 'node', 'analysis.ephemeris', 'derived', 68, 'reliable', '{"glyph":"Ra"}'::jsonb),
    ('ketu', 'Ketu', 'node', 'analysis.ephemeris', 'derived', 66, 'reliable', '{"glyph":"Ke"}'::jsonb)
ON CONFLICT (object_key) DO NOTHING;

-- ============================================================
-- TABLE: signal_data
-- Large-trade signals, anomalies, and intelligence events from
-- parsed bulk datasets (congressional trades, FEC, sanctions).
-- ============================================================
CREATE TABLE IF NOT EXISTS signal_data (
    id              BIGSERIAL PRIMARY KEY,
    signal_type     TEXT NOT NULL,
    signal_date     DATE NOT NULL,
    ticker          TEXT,
    actor           TEXT,
    direction       TEXT,
    magnitude       DOUBLE PRECISION,
    description     TEXT,
    data            JSONB DEFAULT '{}',
    confidence      TEXT NOT NULL DEFAULT 'derived',
    source_id       TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_signal_type ON signal_data(signal_type);
CREATE INDEX IF NOT EXISTS idx_signal_date ON signal_data(signal_date);
CREATE INDEX IF NOT EXISTS idx_signal_ticker ON signal_data(ticker);
CREATE INDEX IF NOT EXISTS idx_signal_actor ON signal_data(actor);
CREATE INDEX IF NOT EXISTS idx_signal_date_type ON signal_data(signal_date, signal_type);

-- ============================================================
-- TABLE: signal_registry
-- Typed, temporal, PIT-correct signal store for all intelligence
-- modules.
-- ============================================================
CREATE TABLE IF NOT EXISTS signal_registry (
    id              BIGSERIAL PRIMARY KEY,
    signal_id       TEXT NOT NULL,
    source_module   TEXT NOT NULL,
    signal_type     TEXT NOT NULL,
    ticker          TEXT,
    direction       TEXT NOT NULL,
    value           DOUBLE PRECISION NOT NULL,
    z_score         DOUBLE PRECISION,
    confidence      DOUBLE PRECISION NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    valid_from      TIMESTAMPTZ NOT NULL,
    valid_until     TIMESTAMPTZ,
    freshness_hours DOUBLE PRECISION,
    metadata        JSONB,
    provenance      TEXT,
    UNIQUE (signal_id, valid_from)
);
CREATE INDEX IF NOT EXISTS idx_signal_reg_ticker ON signal_registry (ticker, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_signal_reg_source ON signal_registry (source_module, signal_type);
CREATE INDEX IF NOT EXISTS idx_signal_reg_pit    ON signal_registry (valid_from, valid_until);

-- ============================================================
-- TABLE: realtime_candles
-- 5-minute OHLCV candles from real-time feeds (Binance WS,
-- Yahoo Finance, DEX scanners). 90-day retention.
-- ============================================================
CREATE TABLE IF NOT EXISTS realtime_candles (
    symbol       TEXT NOT NULL,
    asset_class  TEXT NOT NULL,
    interval     TEXT NOT NULL DEFAULT '5m',
    ts           TIMESTAMPTZ NOT NULL,
    open         DOUBLE PRECISION,
    high         DOUBLE PRECISION,
    low          DOUBLE PRECISION,
    close        DOUBLE PRECISION,
    volume       DOUBLE PRECISION,
    vwap         DOUBLE PRECISION,
    trade_count  INTEGER DEFAULT 0,
    source       TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, interval, ts)
);

CREATE INDEX IF NOT EXISTS idx_rt_candles_ts ON realtime_candles (ts);
CREATE INDEX IF NOT EXISTS idx_rt_candles_asset_class ON realtime_candles (asset_class, ts);
CREATE INDEX IF NOT EXISTS idx_rt_candles_source ON realtime_candles (source, ts);

-- Reference verification audit log (arxiv 2604.03173)
CREATE TABLE IF NOT EXISTS ref_verification_log (
    id              SERIAL PRIMARY KEY,
    source_module   TEXT NOT NULL,
    content_hash    TEXT NOT NULL,
    url             TEXT NOT NULL,
    classification  TEXT NOT NULL,
    http_status     INTEGER,
    wayback_url     TEXT,
    checked_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    latency_ms      INTEGER
);

CREATE INDEX IF NOT EXISTS idx_ref_log_url ON ref_verification_log(url);
CREATE INDEX IF NOT EXISTS idx_ref_log_classification ON ref_verification_log(classification);
CREATE INDEX IF NOT EXISTS idx_ref_log_checked_at ON ref_verification_log(checked_at);

-- ---------------------------------------------------------------------------
-- market_briefings: written by ollama/market_briefing.py (which also creates it
-- lazily at runtime). Declared here because the Alembic revision
-- god_view_market_tables_20260918 builds the materialized view
-- market_god_view_daily on top of it, so a fresh install that applies
-- schema.sql and then runs `alembic upgrade head` must already have it.
-- DDL identical to ollama/market_briefing.py; idempotent.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS market_briefings (
    id              SERIAL PRIMARY KEY,
    briefing_type   TEXT NOT NULL,
    briefing_date   DATE NOT NULL,
    content         TEXT NOT NULL,
    sentiment_score REAL,
    sentiment_label TEXT,
    sentiment_data  JSONB,
    snapshot_data   JSONB,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_market_briefings_date
    ON market_briefings (briefing_date DESC);
CREATE INDEX IF NOT EXISTS idx_market_briefings_type
    ON market_briefings (briefing_type, briefing_date DESC);

-- ---------------------------------------------------------------------------
-- insider_trades: normally created by revision f1a2b3c4d5e6_capital_flow_tables
-- (and lazily by ingestion/flow_materializer.py). Declared here too because a
-- database built from schema.sql and stamped at a later revision skips that
-- revision, and the god-view materialized view (revision
-- god_view_market_tables_20260918) reads insider_trades. DDL identical to the
-- revision; idempotent.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS insider_trades (
    id              BIGSERIAL PRIMARY KEY,
    ticker          TEXT NOT NULL,
    trade_date      DATE NOT NULL,
    insider_name    TEXT NOT NULL,
    insider_title   TEXT,
    trade_type      TEXT NOT NULL,
    shares          NUMERIC,
    value           NUMERIC,
    price_per_share NUMERIC,
    filing_date     DATE,
    is_cluster_buy  BOOLEAN DEFAULT FALSE,
    signal_source_id INTEGER,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (ticker, trade_date, insider_name, trade_type)
);
CREATE INDEX IF NOT EXISTS ix_insider_trades_ticker_date
    ON insider_trades (ticker, trade_date DESC);
CREATE INDEX IF NOT EXISTS ix_insider_trades_value
    ON insider_trades (value DESC NULLS LAST);
CREATE INDEX IF NOT EXISTS ix_insider_trades_cluster_buy
    ON insider_trades (is_cluster_buy)
    WHERE is_cluster_buy = TRUE;

-- ---------------------------------------------------------------------------
-- market_state_provisional (#1312, migrations/versions/market_state_prov_20261122.py): the display-only
-- market-state record computed at a session's close, from the inputs GRID held at the close. Never read by a
-- decision path; the decision record stays in market_state_daily. A non-provisional row cannot exist (CHECK).
-- DDL identical to the revision; idempotent.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS market_state_provisional (
    as_of_date   DATE PRIMARY KEY,
    rule         TEXT NOT NULL,
    record       JSONB NOT NULL,
    computed_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    provisional  BOOLEAN NOT NULL DEFAULT TRUE CHECK (provisional)
);

-- ---------------------------------------------------------------------------
-- market_state_daily keeps every version it replaces (#1191, migrations/versions/market_state_revs_20261125.py).
-- ensure_table (intelligence/regime/market_state.py) used to be the table's only definition. The trigger owns
-- every version clock (clock_timestamp() AT TIME ZONE 'UTC'; computed_at stays naive UTC): a change that alters
-- rule or record copies the old version into market_state_daily_revisions, and writers cannot set computed_at.
-- Each change takes its session's advisory lock (held to commit) before it reads the clock, and the clock must be
-- later than the epoch, the version it replaces and every superseded_at already archived for that session, or the
-- change is refused: one session's versions never overlap. Clocks are mutation times, not commit visibility
-- (superseded_by_xid records the transaction). Writers name a reason and run (set_config
-- 'grid.market_state_reason' / 'grid.market_state_run', transaction-local); a change without them is archived as
-- unattributed. The epoch is stamped once and refuses rows already stamped at or after it, so
-- computed_at_by_trigger (computed_at >= epoch) is true exactly for the trigger's clocks. Only the trigger writes
-- revisions; as_of_date changes and TRUNCATE are refused.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS market_state_daily (
    as_of_date   DATE PRIMARY KEY,
    rule         TEXT NOT NULL,
    record       JSONB NOT NULL,
    computed_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS market_state_daily_revision_epoch (
    singleton       BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    revisions_from  TIMESTAMP NOT NULL
);

DO $$
DECLARE
    stamped TIMESTAMP;
    ahead BIGINT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM market_state_daily_revision_epoch) THEN
        stamped := clock_timestamp() AT TIME ZONE 'UTC';
        SELECT count(*) INTO ahead FROM market_state_daily WHERE computed_at >= stamped;
        IF ahead > 0 THEN
            RAISE EXCEPTION 'market_state_daily: % row(s) stamped at or after the revisions epoch %; refused',
                ahead, stamped;
        END IF;
        INSERT INTO market_state_daily_revision_epoch (revisions_from) VALUES (stamped);
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS market_state_daily_revisions (
    id                      BIGSERIAL PRIMARY KEY,
    as_of_date              DATE NOT NULL,
    rule                    TEXT NOT NULL,
    record                  JSONB NOT NULL,
    computed_at             TIMESTAMP NOT NULL,
    computed_at_by_trigger  BOOLEAN NOT NULL,
    superseded_at           TIMESTAMP NOT NULL,
    superseded_by_xid       TEXT NOT NULL,
    operation               TEXT NOT NULL CHECK (operation IN ('UPDATE', 'DELETE')),
    reason                  TEXT NOT NULL CHECK (btrim(reason) <> ''),
    run_tag                 TEXT NOT NULL CHECK (btrim(run_tag) <> ''),
    attributed              BOOLEAN NOT NULL,
    CHECK (superseded_at > computed_at)
);

CREATE INDEX IF NOT EXISTS idx_market_state_daily_revisions_as_of
    ON market_state_daily_revisions (as_of_date, superseded_at);

CREATE OR REPLACE FUNCTION market_state_daily_keep_revisions()
RETURNS TRIGGER AS $$
DECLARE
    why TEXT := nullif(btrim(coalesce(current_setting('grid.market_state_reason', true), '')), '');
    run TEXT := nullif(btrim(coalesce(current_setting('grid.market_state_run', true), '')), '');
    app TEXT := nullif(btrim(coalesce(current_setting('application_name', true), '')), '');
    clock TIMESTAMP;
    epoch TIMESTAMP;
    latest TIMESTAMP;
    session_day DATE;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        RAISE EXCEPTION 'market_state_daily keeps every version: TRUNCATE refused';
    END IF;
    IF TG_OP = 'INSERT' THEN
        session_day := NEW.as_of_date;
    ELSE
        session_day := OLD.as_of_date;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.as_of_date IS DISTINCT FROM OLD.as_of_date THEN
            RAISE EXCEPTION 'market_state_daily: as_of_date % cannot change', OLD.as_of_date;
        END IF;
        IF (NEW.rule, NEW.record) IS NOT DISTINCT FROM (OLD.rule, OLD.record) THEN
            NEW.computed_at := OLD.computed_at;
            RETURN NEW;
        END IF;
    END IF;
    -- One session's changes, one at a time: the lock is held to commit and the clock is read after it.
    PERFORM pg_advisory_xact_lock(hashtext('market_state_daily'), session_day - DATE '2000-01-01');
    clock := clock_timestamp() AT TIME ZONE 'UTC';
    SELECT revisions_from INTO epoch FROM market_state_daily_revision_epoch;
    IF epoch IS NULL THEN
        RAISE EXCEPTION 'market_state_daily: no revisions epoch; refused';
    END IF;
    SELECT max(superseded_at) INTO latest FROM market_state_daily_revisions WHERE as_of_date = session_day;
    latest := greatest(epoch, latest);
    IF TG_OP <> 'INSERT' THEN
        latest := greatest(latest, OLD.computed_at);
    END IF;
    IF clock <= latest THEN
        RAISE EXCEPTION 'market_state_daily %: database clock % is not later than %, already recorded for it; refused',
            session_day, clock, latest;
    END IF;
    IF TG_OP = 'INSERT' THEN
        NEW.computed_at := clock;
        RETURN NEW;
    END IF;
    INSERT INTO market_state_daily_revisions
        (as_of_date, rule, record, computed_at, computed_at_by_trigger, superseded_at, superseded_by_xid,
         operation, reason, run_tag, attributed)
    VALUES
        (OLD.as_of_date, OLD.rule, OLD.record, OLD.computed_at, OLD.computed_at >= epoch,
         clock, pg_current_xact_id()::text,
         TG_OP, coalesce(why, 'unattributed: the writer named no grid.market_state_reason'),
         coalesce(run, 'unattributed: application_name ' || coalesce(app, '(none)')),
         why IS NOT NULL AND run IS NOT NULL);
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    NEW.computed_at := clock;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION market_state_daily_revisions_append_only()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % refused', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION market_state_daily_revisions_from_trigger()
RETURNS TRIGGER AS $$
BEGIN
    IF pg_trigger_depth() < 2 THEN
        RAISE EXCEPTION 'market_state_daily_revisions is written only by market_state_daily_keep_revisions: '
                        'direct INSERT refused';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS market_state_daily_keep_revisions ON market_state_daily;
CREATE TRIGGER market_state_daily_keep_revisions
    BEFORE INSERT OR UPDATE OR DELETE ON market_state_daily
    FOR EACH ROW EXECUTE FUNCTION market_state_daily_keep_revisions();
DROP TRIGGER IF EXISTS market_state_daily_no_truncate ON market_state_daily;
CREATE TRIGGER market_state_daily_no_truncate
    BEFORE TRUNCATE ON market_state_daily
    FOR EACH STATEMENT EXECUTE FUNCTION market_state_daily_keep_revisions();
DROP TRIGGER IF EXISTS market_state_daily_revisions_from_trigger ON market_state_daily_revisions;
CREATE TRIGGER market_state_daily_revisions_from_trigger
    BEFORE INSERT ON market_state_daily_revisions
    FOR EACH ROW EXECUTE FUNCTION market_state_daily_revisions_from_trigger();
DROP TRIGGER IF EXISTS market_state_daily_revisions_no_mutation ON market_state_daily_revisions;
CREATE TRIGGER market_state_daily_revisions_no_mutation
    BEFORE UPDATE OR DELETE ON market_state_daily_revisions
    FOR EACH ROW EXECUTE FUNCTION market_state_daily_revisions_append_only();
DROP TRIGGER IF EXISTS market_state_daily_revisions_no_truncate ON market_state_daily_revisions;
CREATE TRIGGER market_state_daily_revisions_no_truncate
    BEFORE TRUNCATE ON market_state_daily_revisions
    FOR EACH STATEMENT EXECUTE FUNCTION market_state_daily_revisions_append_only();
DROP TRIGGER IF EXISTS market_state_daily_revision_epoch_no_mutation ON market_state_daily_revision_epoch;
CREATE TRIGGER market_state_daily_revision_epoch_no_mutation
    BEFORE UPDATE OR DELETE ON market_state_daily_revision_epoch
    FOR EACH ROW EXECUTE FUNCTION market_state_daily_revisions_append_only();
DROP TRIGGER IF EXISTS market_state_daily_revision_epoch_no_truncate ON market_state_daily_revision_epoch;
CREATE TRIGGER market_state_daily_revision_epoch_no_truncate
    BEFORE TRUNCATE ON market_state_daily_revision_epoch
    FOR EACH STATEMENT EXECUTE FUNCTION market_state_daily_revisions_append_only();
