"""``migrations/0064_eligibility_change_log_owner.sql`` on real PostgreSQL (#1301, vault D-0260).

griddb's deploy ran the ``eligibility_core_20261122`` alembic revision as the application role ``grid``, so
``grid`` owns ``feature_eligibility_changes``, its sequence and its trigger function, and
``scripts/apply_eligibility_change.py`` refuses every write. 0064 is the superuser's one-time fix. These tests run
the file exactly as psql would (one autocommit connection, the whole script), with only its three role constants
and schema renamed to this test's throwaway ones, and prove: the apply refuses before and writes after; ``grid`` keeps
SELECT and nothing else; a second run changes nothing; a non-superuser run and a run where ``grid`` is a member of
the owner both fail with nothing changed. Uses the ``db`` fixture of ``test_apply_eligibility_change_pg.py``.
"""
from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import ProgrammingError

from scripts import apply_eligibility_change as elig
from tests import test_apply_eligibility_change_pg as base
from tests.test_apply_eligibility_change_pg import (
    FIRST_SET,
    Db,
    _apply,
    _as_app,
    _ddl,
    _log,
    _migrate,
    _set,
)

db = base.db  # the throwaway schema and roles fixture

SQL_FILE = Path(__file__).resolve().parents[1] / "migrations" / "0064_eligibility_change_log_owner.sql"
CONSTANTS = {
    "target_schema": "    target_schema CONSTANT text := 'public';",
    "app_role": "    app_role      CONSTANT text := 'grid';",
    "owner_role": "    owner_role    CONSTANT text := 'grid_eligibility_owner';",
    "operator_role": "    operator_role CONSTANT text := 'grid_eligibility_operator';",
}


def _script(app: str, owner: str, operator: str, schema: str) -> str:
    sql = SQL_FILE.read_text(encoding="utf-8")
    for key, name in (("target_schema", schema), ("app_role", app), ("owner_role", owner),
                      ("operator_role", operator)):
        line = CONSTANTS[key]
        assert sql.count(line) == 1, line
        sql = sql.replace(line, line.rsplit("'", 2)[0] + f"'{name}';")
    return sql


def _run_script(engine: Engine, sql: str) -> None:
    """As ``psql -f`` runs it: one session, autocommit, the file's own BEGIN/COMMIT."""
    raw = engine.raw_connection()
    try:
        raw.autocommit = True
        with raw.cursor() as cur:
            cur.execute(sql)
    finally:
        raw.close()


def _owner_of(engine: Engine, relation: str) -> str:
    with engine.connect() as conn:
        return conn.execute(text("SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = to_regclass(:r)"),
                            {"r": relation}).scalar_one()


@pytest.fixture()
def fix_roles(db: Db):
    """Fresh owner and operator names the script creates; dropped afterwards."""
    tag = uuid.uuid4().hex[:8]
    owner, operator = f"elig_logowner_{tag}", f"elig_operator_{tag}"
    try:
        yield owner, operator
    finally:
        with db.admin.begin() as conn:
            for role in (operator, owner):
                if conn.execute(text("SELECT 1 FROM pg_roles WHERE rolname = :r"), {"r": role}).first():
                    _ddl(conn, "DROP OWNED BY %I CASCADE", role)
                    _ddl(conn, "DROP ROLE %I", role)


def _as_role(db: Db, role: str) -> Engine:
    url = db.admin.url.update_query_dict({"options": f"-csearch_path={db.schema} -crole={role}"})
    return create_engine(url)


def test_the_file_names_the_tools_example_owner():
    assert "grid_eligibility_owner" in elig.OWNERSHIP_FIX_SQL[1]
    for line in CONSTANTS.values():
        assert SQL_FILE.read_text(encoding="utf-8").count(line) == 1


def test_0064_turns_a_refused_apply_into_one_that_writes(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)                                   # as griddb's deploy did: the app role owns the log
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role
    refused = _apply(db.app)
    assert refused["status"] == "refused" and refused["authority"]["ownership_fix_sql"]

    _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == owner
    assert _owner_of(db.admin, "feature_eligibility_changes_id_seq") == owner

    op_engine = _as_role(db, operator)
    try:
        report = _apply(op_engine)
        assert report["status"] == "applied" and report["authority"]["ok"], report["refusals"]
        assert _set(db.admin, report["change_set"]) == FIRST_SET
    finally:
        op_engine.dispose()

    with db.app.connect() as conn:                     # the application still reads the log
        assert conn.execute(text("SELECT count(*) FROM feature_eligibility_changes")).scalar_one() == 4
    for sql in ("INSERT INTO feature_eligibility_changes (change_set, action, feature_id, name, old_eligible, "
                "new_eligible, plan) VALUES (gen_random_uuid(), 'apply', 1, 'x', false, true, 'p')",
                "SELECT nextval('feature_eligibility_changes_id_seq')",
                "CREATE OR REPLACE FUNCTION feature_eligibility_changes_append_only() RETURNS trigger "
                "LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$"):
        with pytest.raises(ProgrammingError):
            _as_app(db, sql)
    assert len(_log(db.admin)) == 4


def test_0064_runs_twice_without_change(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    script = _script(db.app_role, owner, operator, db.schema)
    _run_script(db.admin, script)
    _run_script(db.admin, script)
    assert _owner_of(db.admin, "feature_eligibility_changes") == owner
    with db.admin.connect() as conn:
        assert conn.execute(text("SELECT pg_has_role(:op, :owner, 'MEMBER')"),
                            {"op": operator, "owner": owner}).scalar_one()


def test_0064_refuses_a_non_superuser_and_changes_nothing(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    with pytest.raises(Exception, match="run as a superuser"):
        _run_script(db.app, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role
    with db.admin.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM pg_roles WHERE rolname IN (:a, :b)"),
                            {"a": owner, "b": operator}).scalar_one() == 0


def test_0064_refuses_when_the_app_role_is_a_member_of_the_owner(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    with db.admin.begin() as conn:
        _ddl(conn, "CREATE ROLE %I NOLOGIN", owner)
        _ddl(conn, "GRANT %I TO %I", owner, db.app_role)
    with pytest.raises(Exception, match="is a member of"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role
    assert _log(db.admin) == []


# ── the security review's cases: untrusted state, a replaced function, other triggers, function dependencies ──


def test_0064_refuses_rows_written_while_the_app_role_owned_the_log(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "INSERT INTO feature_eligibility_changes (change_set, action, feature_id, name, old_eligible, "
                "new_eligible, plan) VALUES (gen_random_uuid(), 'apply', 11, 'vix_spot', true, false, 'forged')")
    with pytest.raises(Exception, match="cannot be trusted as pre-images"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_0064_replaces_a_function_the_app_role_changed(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE OR REPLACE FUNCTION feature_eligibility_changes_append_only() RETURNS trigger "
                "LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$")      # would let UPDATE through
    _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    op_engine = _as_role(db, operator)
    try:
        assert _apply(op_engine)["status"] == "applied"
        with op_engine.begin() as conn, pytest.raises(Exception, match="append-only"):
            conn.execute(text("UPDATE feature_eligibility_changes SET plan = 'x'"))
    finally:
        op_engine.dispose()


def test_0064_refuses_another_trigger_on_the_log(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE TRIGGER extra AFTER INSERT ON feature_eligibility_changes FOR EACH ROW "
                "EXECUTE FUNCTION feature_eligibility_changes_append_only()")
    with pytest.raises(Exception, match="a trigger other than its two"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_0064_refuses_an_app_function_in_a_registry_check(db: Db, fix_roles):
    """An UPDATE of feature_registry evaluates its CHECK constraints in the operator's session."""
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE FUNCTION app_ok(boolean) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'")
    _as_app(db, "ALTER TABLE feature_registry ADD CONSTRAINT app_check CHECK (app_ok(model_eligible))")
    with pytest.raises(Exception, match="uses a function .* controls"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_0064_pins_its_search_path():
    sql = SQL_FILE.read_text(encoding="utf-8")
    assert "SET LOCAL search_path = pg_catalog, pg_temp;" in sql
    assert sql.index("SET LOCAL search_path") < sql.index("DO $migration$")
