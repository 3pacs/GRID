"""PostgreSQL proof for migration op_rescores_no_data_20261203 and the append-only rescore write.

* On the table the CLI created (``_RESCORE_DDL``, with a Verdict row): upgrade keeps the row as a
  Verdict, accepts No data rows, binds the columns to ``status`` with one CHECK, keeps the
  ``score_class`` / ``official`` / verdict CHECKs, and refuses UPDATE, DELETE and TRUNCATE. The
  frozen 2026-11 CLI insert, which does not name ``status``, still writes a Verdict.
* On a database with no table yet, upgrade creates the same end state; a rerun changes nothing.
* A role that does not own the table is refused before anything changes.
* Downgrade refuses while No data rows exist and otherwise restores the earlier shape.
* ``rescore_predictions(apply=True)`` appends Verdict and No data rows with JSONB evidence, once.
Each case runs in its own schema of the database named by ``GRID_TEST_DB_URL``.
"""

from __future__ import annotations

import importlib
import json
import os
import uuid
from datetime import date, datetime, time, timezone
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import DBAPIError

MIGRATION = "migrations.versions.op_rescores_no_data_20261203"
NY = ZoneInfo("America/New_York")
UTC = timezone.utc
TUE = date(2026, 11, 3)


@pytest.fixture
def pg():
    db_url = os.environ.get("GRID_TEST_DB_URL")
    if not db_url:
        if os.environ.get("REQUIRE_RESCORES_PG") == "1":
            pytest.fail("GRID_TEST_DB_URL is required for the rescore migration proof")
        pytest.skip("GRID_TEST_DB_URL is not configured")
    admin = create_engine(db_url, pool_pre_ping=True)
    if not (admin.url.database or "").endswith("_test"):
        pytest.skip("rescore migration proof requires a disposable _test database")
    schema = f"rescore_mig_{uuid.uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url, connect_args={"options": f"-csearch_path={schema}"})
    engine.info_schema = schema
    try:
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def _run(engine, fn_name: str, *, role: str | None = None) -> None:
    """Run upgrade()/downgrade() as alembic's env.py does: one transaction."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    migration = importlib.import_module(MIGRATION)
    with engine.connect() as conn:
        if role is not None:
            conn.execute(text(f'SET ROLE "{role}"'))
        ctx = MigrationContext.configure(conn, opts={"transactional_ddl": True})
        real_op = migration.op
        migration.op = Operations(ctx)
        try:
            with ctx.begin_transaction():
                getattr(migration, fn_name)()
        finally:
            migration.op = real_op
        conn.commit()


def _legacy_table(engine) -> None:
    import scripts.score_oracle_trades as sot

    with engine.begin() as conn:
        conn.execute(text(sot._RESCORE_DDL))
        conn.execute(text(sot._RESCORE_INSERT), _verdict_row("legacy"))


def _verdict_row(pid: str, **over) -> dict:
    row = {
        "prediction_id": pid, "scoring_version": "v", "score_class": "exploratory_hindsight",
        "prior_verdict": "no_data", "prior_score_notes": None, "verdict": "hit",
        "entry_price": 100.0, "actual_price": 103.0, "actual_move_pct": 3.0, "pnl_pct": 3.0,
        "price_session_date": TUE, "price_source": "TIINGO", "price_pull_timestamp": None,
        "expiry_rule": "r", "notes": None, "rescored_at": datetime(2026, 12, 3, tzinfo=UTC),
    }
    row.update(over)
    return row


_INSERT_NEW = """
    INSERT INTO oracle_prediction_rescores (
        prediction_id, scoring_version, score_class, prior_verdict, status, verdict, reason,
        entry_price, actual_price, actual_move_pct, pnl_pct, price_session_date,
        expiry_rule, evidence, rescored_at)
    VALUES (:pid, 'v', :sc, 'miss', :status, :verdict, :reason, 100.0, :ap, :am, :pnl, :sd,
            'r', CAST(:ev AS JSONB), now())
"""


def _insert_new(engine, pid: str, **over) -> None:
    params = {"pid": pid, "sc": "exploratory_hindsight", "status": "no_data", "verdict": None,
              "reason": "no_price", "ap": None, "am": None, "pnl": None, "sd": TUE,
              "ev": json.dumps({"vintages": []})}
    params.update(over)
    with engine.begin() as conn:
        conn.execute(text(_INSERT_NEW), params)


def _columns(engine) -> dict[str, str]:
    with engine.connect() as conn:
        return dict(conn.execute(text(
            "SELECT column_name, is_nullable FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = 'oracle_prediction_rescores'"
        )).fetchall())


def test_upgrade_on_the_cli_table_keeps_verdicts_admits_no_data_and_is_append_only(pg):
    _legacy_table(pg)
    _run(pg, "upgrade")
    cols = _columns(pg)
    assert {"status", "reason", "evidence"} <= set(cols)
    for name in ("verdict", "entry_price", "actual_price", "actual_move_pct", "pnl_pct",
                 "price_session_date"):
        assert cols[name] == "YES", name
    with pg.connect() as conn:
        assert conn.execute(text(
            "SELECT status, verdict, reason, evidence FROM oracle_prediction_rescores")).one() == (
            "verdict", "hit", None, None)
        assert conn.execute(text(
            "SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema() "
            "AND table_name = 'oracle_prediction_rescores' AND column_name = 'evidence'")).scalar() == "jsonb"

    _insert_new(pg, "nd-1")                                           # a No data row
    _insert_new(pg, "v-1", status="verdict", verdict="miss", reason=None, ap=99.0, am=-1.0, pnl=-1.0)
    refused = [
        dict(status="no_data", verdict="hit"),                       # No data with a verdict
        dict(status="no_data", reason=None),                         # No data without a reason
        dict(status="no_data", am=1.0),                              # No data with a move
        dict(status="verdict", verdict="hit", reason=None, ap=None, am=1.0, pnl=1.0),  # no price
        dict(status="verdict", verdict="win", reason=None, ap=1.0, am=1.0, pnl=1.0),   # bad verdict
        dict(status="maybe"),                                        # unknown status
        dict(sc="official"),                                         # score_class CHECK kept
    ]
    for i, over in enumerate(refused):
        with pytest.raises(DBAPIError):
            _insert_new(pg, f"bad-{i}", **over)
    import scripts.score_oracle_trades as sot

    with pytest.raises(DBAPIError):                                  # official CHECK kept
        with pg.begin() as conn:
            conn.execute(text(sot._RESCORE_INSERT.replace(":score_class, FALSE", ":score_class, TRUE")),
                         _verdict_row("official"))
    with pg.begin() as conn:                                         # the frozen CLI insert still works
        conn.execute(text(sot._RESCORE_INSERT), _verdict_row("frozen-cli"))
        assert conn.execute(text(
            "SELECT status FROM oracle_prediction_rescores WHERE prediction_id = 'frozen-cli'")).scalar() == "verdict"
    for stmt in ("UPDATE oracle_prediction_rescores SET notes = 'x'",
                 "DELETE FROM oracle_prediction_rescores WHERE prediction_id = 'nd-1'",
                 "TRUNCATE oracle_prediction_rescores"):
        with pytest.raises(DBAPIError, match="append-only"):
            with pg.begin() as conn:
                conn.execute(text(stmt))
    with pg.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM oracle_prediction_rescores")).scalar() == 4

    _run(pg, "upgrade")                                              # rerun: nothing changes
    with pytest.raises(RuntimeError, match="No data rows"):
        _run(pg, "downgrade")


def test_upgrade_on_a_fresh_database_creates_the_table_and_downgrade_restores_the_old_shape(pg):
    _run(pg, "upgrade")
    assert {"status", "reason", "evidence", "prior_verdict"} <= set(_columns(pg))
    _insert_new(pg, "v-1", status="verdict", verdict="hit", reason=None, ap=103.0, am=3.0, pnl=3.0)
    _run(pg, "downgrade")
    cols = _columns(pg)
    assert "status" not in cols and "evidence" not in cols
    assert cols["verdict"] == "NO" and cols["actual_price"] == "NO"
    with pg.begin() as conn:                                         # triggers gone with the downgrade
        conn.execute(text("DELETE FROM oracle_prediction_rescores"))


def test_a_role_that_does_not_own_the_table_is_refused_before_any_change(pg):
    owner, app = f"rs_owner_{uuid.uuid4().hex[:8]}", f"rs_app_{uuid.uuid4().hex[:8]}"
    with pg.begin() as conn:
        conn.execute(text(f'CREATE ROLE "{owner}" NOLOGIN'))
        conn.execute(text(f'CREATE ROLE "{app}" NOLOGIN'))
    try:
        _legacy_table(pg)
        with pg.begin() as conn:
            conn.execute(text(f'GRANT USAGE ON SCHEMA "{pg.info_schema}" TO "{app}"'))
            conn.execute(text(f'ALTER TABLE oracle_prediction_rescores OWNER TO "{owner}"'))
        with pytest.raises(RuntimeError, match=f"owned by '{owner}'"):
            _run(pg, "upgrade", role=app)
    finally:
        pg.dispose()                                                 # drop the connection that SET ROLE
        assert "status" not in _columns(pg)
        with pg.begin() as conn:
            conn.execute(text('DROP TABLE IF EXISTS oracle_prediction_rescores'))
            conn.execute(text(f'REVOKE ALL ON SCHEMA "{pg.info_schema}" FROM "{app}"'))
            conn.execute(text(f'DROP ROLE IF EXISTS "{app}"'))
            conn.execute(text(f'DROP ROLE IF EXISTS "{owner}"'))


def test_rescore_apply_appends_verdict_and_no_data_rows_with_jsonb_evidence_once(pg):
    import evaluation.realized_outcomes as ro

    _run(pg, "upgrade")
    with pg.begin() as conn:
        conn.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)"))
        conn.execute(text(
            "CREATE TABLE raw_series (id BIGSERIAL PRIMARY KEY, series_id TEXT, source_id INTEGER, "
            "obs_date DATE, value DOUBLE PRECISION, pull_timestamp TIMESTAMPTZ, pull_status TEXT, "
            "raw_payload JSONB)"))
        conn.execute(text("INSERT INTO source_catalog VALUES (1, 'TIINGO'), (2, 'yfinance')"))
        conn.execute(text(
            "CREATE TABLE oracle_predictions (id TEXT PRIMARY KEY, ticker TEXT, direction TEXT, "
            "entry_price DOUBLE PRECISION, expiry DATE, created_at TIMESTAMPTZ, "
            "expected_move_pct DOUBLE PRECISION, null_write_policy TEXT, model_name TEXT, "
            "confidence DOUBLE PRECISION, verdict TEXT, score_notes TEXT)"))
        for pid, ticker in (("graded", "SPY"), ("missing", "IWM")):
            conn.execute(text(
                "INSERT INTO oracle_predictions VALUES (:id, :t, 'CALL', 100.0, :x, "
                "'2026-10-20 14:00+00', 2.0, NULL, 'm', 0.6, 'miss', 'old')"), {"id": pid, "t": ticker, "x": TUE})
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, pull_status) "
            "VALUES ('YF:SPY:close', 1, :d, 103.0, :p, 'SUCCESS')"),
            {"d": TUE, "p": datetime.combine(TUE, time(19), NY)})
    now = datetime(2026, 12, 3, tzinfo=UTC)
    first = ro.rescore_predictions(pg, rule=ro.LIVE_RULE, scoring_version="t_v1", now=now, apply=True)
    second = ro.rescore_predictions(pg, rule=ro.LIVE_RULE, scoring_version="t_v1", now=now, apply=True)
    assert (first.rows_appended, second.rows_appended) == (2, 0)
    with pg.connect() as conn:
        rows = {r[0]: r[1:] for r in conn.execute(text(
            "SELECT prediction_id, status, verdict, reason, actual_price, evidence "
            "FROM oracle_prediction_rescores"))}
    assert rows["graded"][:4] == ("verdict", "hit", None, 103.0)
    assert rows["graded"][4]["vintages"][0]["source"] == "TIINGO"      # JSONB comes back as a dict
    assert rows["missing"][:4] == ("no_data", None, "no_price", None)
    assert rows["missing"][4]["vintages"] == []


# ── Codex HOLD 6167618616: partial or drifted shapes are refused, never stamped ─

def _status(engine) -> tuple[str, list[str]]:
    from evaluation.rescore_table import table_status

    with engine.connect() as conn:
        return table_status(conn)


def _rescore_apply(engine) -> None:
    import evaluation.realized_outcomes as ro

    ro.rescore_predictions(engine, rule=ro.LIVE_RULE, now=datetime(2026, 12, 3, tzinfo=UTC), apply=True)


def test_table_status_reads_absent_legacy_and_ready(pg):
    assert _status(pg) == ("absent", [])
    _legacy_table(pg)
    assert _status(pg) == ("legacy", [])
    _run(pg, "upgrade")
    assert _status(pg) == ("ready", [])


def test_a_partial_table_with_only_status_is_refused_by_the_migration_and_the_writer(pg):
    _legacy_table(pg)
    with pg.begin() as conn:
        conn.execute(text(
            "ALTER TABLE oracle_prediction_rescores ADD COLUMN status TEXT NOT NULL DEFAULT 'verdict'"))
    state, problems = _status(pg)
    assert state == "partial"
    assert "missing column reason" in problems and "missing column evidence" in problems
    assert "missing trigger oracle_prediction_rescores_no_row_mutation" in problems
    with pytest.raises(RuntimeError, match="partial before upgrade"):
        _run(pg, "upgrade")
    cols = _columns(pg)
    assert "reason" not in cols and "evidence" not in cols and cols["verdict"] == "NO"   # nothing changed
    with pytest.raises(RuntimeError, match="is partial, not the shape migration op_rescores_no_data_20261203"):
        _rescore_apply(pg)
    with pg.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM oracle_prediction_rescores")).scalar() == 1


@pytest.mark.parametrize("drift, problem", [
    ("DROP TRIGGER oracle_prediction_rescores_no_row_mutation ON oracle_prediction_rescores",
     "missing trigger oracle_prediction_rescores_no_row_mutation"),
    ("ALTER TABLE oracle_prediction_rescores DISABLE TRIGGER oracle_prediction_rescores_no_truncate",
     "trigger oracle_prediction_rescores_no_truncate is not enabled"),
    ("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT oracle_prediction_rescores_outcome_shape ;; "
     "ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT oracle_prediction_rescores_outcome_shape "
     "CHECK (status IS NOT NULL) NOT VALID",
     "constraint oracle_prediction_rescores_outcome_shape is not validated"),
    # Codex HOLD 6167819371: names are not enough -- definitions and identities count.
    ("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT oracle_prediction_rescores_outcome_shape ;; "
     "ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT oracle_prediction_rescores_outcome_shape "
     "CHECK (true)",                                                       # validated tautology
     "constraint oracle_prediction_rescores_outcome_shape definition differs"),
    ("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT oracle_prediction_rescores_verdict_check ;; "
     "ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT oracle_prediction_rescores_verdict_check "
     "CHECK (verdict IS NULL OR verdict <> '')",
     "constraint oracle_prediction_rescores_verdict_check definition differs"),
    ("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT oracle_prediction_rescores_pkey ;; "
     "ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT oracle_prediction_rescores_pkey "
     "PRIMARY KEY (prediction_id, scoring_version, rescored_at)",
     "constraint oracle_prediction_rescores_pkey definition differs"),
    ("CREATE OR REPLACE FUNCTION oracle_prediction_rescores_append_only_guard() RETURNS trigger "
     "LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END $$",                    # same name, no refusal
     "function oracle_prediction_rescores_append_only_guard() body differs"),
    # Codex HOLD 6168327112: a literal is compared exactly, never case- or space-folded.
    ("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT oracle_prediction_rescores_status_check ;; "
     "ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT oracle_prediction_rescores_status_check "
     "CHECK (status IN ('verdict', 'No_data'))",
     "constraint oracle_prediction_rescores_status_check definition differs"),
    ("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT oracle_prediction_rescores_score_class_check ;; "
     "ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT oracle_prediction_rescores_score_class_check "
     "CHECK (score_class = 'exploratory hindsight')",
     "constraint oracle_prediction_rescores_score_class_check definition differs"),
    ("CREATE OR REPLACE FUNCTION oracle_prediction_rescores_append_only_guard() RETURNS trigger "
     "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'ORACLE_PREDICTION_RESCORES IS APPEND-ONLY: % on % refused', "
     "TG_OP, TG_TABLE_NAME USING ERRCODE = 'restrict_violation'; END $$",
     "function oracle_prediction_rescores_append_only_guard() body differs"),
    ("ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT extra_check CHECK (notes IS NULL OR notes <> '')",
     "unexpected constraint extra_check"),
    ("ALTER TABLE oracle_prediction_rescores ALTER COLUMN reason TYPE VARCHAR(20)",
     "reason is character varying(20), expected text"),
    ("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT oracle_prediction_rescores_official_check",
     "missing constraint oracle_prediction_rescores_official_check"),
])
def test_a_drifted_migrated_table_is_partial_and_neither_restamped_nor_written(pg, drift, problem):
    _run(pg, "upgrade")
    with pg.begin() as conn:
        for stmt in drift.split(" ;; "):
            conn.execute(text(stmt))
    state, problems = _status(pg)
    assert state == "partial" and any(p.startswith(problem) for p in problems), problems
    with pytest.raises(RuntimeError, match="partial before upgrade"):
        _run(pg, "upgrade")
    with pytest.raises(RuntimeError, match="is partial"):
        _rescore_apply(pg)


def test_correct_shape_check_left_not_valid_is_partial(pg):
    from evaluation.rescore_table import NEW_CONSTRAINTS, SHAPE_CHECK

    _run(pg, "upgrade")
    definition = NEW_CONSTRAINTS[SHAPE_CHECK][1]
    with pg.begin() as conn:
        conn.execute(text("ALTER TABLE oracle_prediction_rescores DROP CONSTRAINT " + SHAPE_CHECK))
        conn.execute(text("ALTER TABLE oracle_prediction_rescores ADD CONSTRAINT " + SHAPE_CHECK
                          + " " + definition + " NOT VALID"))
    state, problems = _status(pg)
    assert state == "partial" and problems == [f"constraint {SHAPE_CHECK} is not validated"]


def test_a_trigger_bound_to_a_same_name_guard_in_another_schema_is_partial(pg):
    from evaluation.rescore_table import GUARD_BODY

    _run(pg, "upgrade")
    other = f"other_{uuid.uuid4().hex[:8]}"
    with pg.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{other}"'))
        conn.execute(text(
            f'CREATE FUNCTION "{other}".oracle_prediction_rescores_append_only_guard() RETURNS trigger '
            "LANGUAGE plpgsql AS $g$" + GUARD_BODY + "$g$"))
        conn.execute(text("DROP TRIGGER oracle_prediction_rescores_no_truncate ON oracle_prediction_rescores"))
        conn.execute(text(
            "CREATE TRIGGER oracle_prediction_rescores_no_truncate BEFORE TRUNCATE ON oracle_prediction_rescores "
            f'FOR EACH STATEMENT EXECUTE FUNCTION "{other}".oracle_prediction_rescores_append_only_guard()'))
    try:
        state, problems = _status(pg)
        assert state == "partial"
        assert problems == ["trigger oracle_prediction_rescores_no_truncate does not call this schema's "
                            "oracle_prediction_rescores_append_only_guard()"]
        with pytest.raises(RuntimeError, match="is partial"):
            _rescore_apply(pg)
    finally:
        with pg.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{other}" CASCADE'))
