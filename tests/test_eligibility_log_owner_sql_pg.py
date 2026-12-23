"""``scripts/operator_sql/eligibility_change_log_owner_20261222.sql`` on real PostgreSQL (#1301, vault D-0260).

griddb's deploy ran the ``eligibility_core_20261122`` alembic revision as the application role ``grid``, so
``grid`` owns ``feature_eligibility_changes``, its sequence and its trigger function, and
``scripts/apply_eligibility_change.py`` refuses every write. This SQL is the superuser's one-time fix. These tests run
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

SQL_FILE = Path(__file__).resolve().parents[1] / "scripts" / "operator_sql" / "eligibility_change_log_owner_20261222.sql"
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


def test_owner_sql_turns_a_refused_apply_into_one_that_writes(db: Db, fix_roles):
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
    for sql in (("INSERT INTO feature_eligibility_changes (change_set, action, feature_id, name, old_eligible, "
                 "new_eligible, plan) VALUES (gen_random_uuid(), 'apply', 1, 'x', false, true, 'p')"),
                "SELECT nextval('feature_eligibility_changes_id_seq')",
                ("CREATE OR REPLACE FUNCTION feature_eligibility_changes_append_only() RETURNS trigger "
                 "LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$")):
        with pytest.raises(ProgrammingError):
            _as_app(db, sql)
    assert len(_log(db.admin)) == 4


def test_owner_sql_runs_twice_without_change(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    script = _script(db.app_role, owner, operator, db.schema)
    _run_script(db.admin, script)
    _run_script(db.admin, script)
    assert _owner_of(db.admin, "feature_eligibility_changes") == owner
    with db.admin.connect() as conn:
        assert conn.execute(text("SELECT pg_has_role(:op, :owner, 'MEMBER')"),
                            {"op": operator, "owner": owner}).scalar_one()


def test_owner_sql_refuses_a_non_superuser_and_changes_nothing(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    with pytest.raises(Exception, match="run as a superuser"):
        _run_script(db.app, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role
    with db.admin.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM pg_roles WHERE rolname IN (:a, :b)"),
                            {"a": owner, "b": operator}).scalar_one() == 0


def test_owner_sql_refuses_when_the_app_role_is_a_member_of_the_owner(db: Db, fix_roles):
    """Before the first run: the pre-created role itself refuses. After it: the app role then controls the log
    again, so the run is treated as a first run and refuses the same way."""
    owner, operator = fix_roles
    _migrate(db.app)
    with db.admin.begin() as conn:
        _ddl(conn, "CREATE ROLE %I NOLOGIN", owner)
        _ddl(conn, "GRANT %I TO %I", owner, db.app_role)
    with pytest.raises(Exception, match="already exists while"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role
    assert _log(db.admin) == []
    with db.admin.begin() as conn:
        _ddl(conn, "REVOKE %I FROM %I", owner, db.app_role)
        _ddl(conn, "DROP ROLE %I", owner)
    _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    with db.admin.begin() as conn:
        _ddl(conn, "GRANT %I TO %I", owner, db.app_role)
    try:
        with pytest.raises(Exception, match="already exists while"):
            _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    finally:
        with db.admin.begin() as conn:
            _ddl(conn, "REVOKE %I FROM %I", owner, db.app_role)


# ── the security review's cases: untrusted state, a replaced function, other triggers, function dependencies ──


def test_owner_sql_refuses_rows_written_while_the_app_role_owned_the_log(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "INSERT INTO feature_eligibility_changes (change_set, action, feature_id, name, old_eligible, "
                "new_eligible, plan) VALUES (gen_random_uuid(), 'apply', 11, 'vix_spot', true, false, 'forged')")
    with pytest.raises(Exception, match="cannot be trusted as pre-images"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_owner_sql_replaces_a_function_the_app_role_changed(db: Db, fix_roles):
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


def test_owner_sql_refuses_another_trigger_on_the_log(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE TRIGGER extra AFTER INSERT ON feature_eligibility_changes FOR EACH ROW "
                "EXECUTE FUNCTION feature_eligibility_changes_append_only()")
    with pytest.raises(Exception, match="a trigger other than its two"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_owner_sql_refuses_an_app_function_in_a_registry_check(db: Db, fix_roles):
    """An UPDATE of feature_registry evaluates its CHECK constraints in the operator's session."""
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE FUNCTION app_ok(boolean) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'")
    _as_app(db, "ALTER TABLE feature_registry ADD CONSTRAINT app_check CHECK (app_ok(model_eligible))")
    with pytest.raises(Exception, match="or type .* controls: .*app_ok"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_owner_sql_pins_its_search_path():
    sql = SQL_FILE.read_text(encoding="utf-8")
    assert "SET LOCAL search_path = pg_catalog, pg_temp;" in sql
    assert sql.index("SET LOCAL search_path") < sql.index("DO $migration$")


def test_owner_sql_refuses_a_log_inside_an_inheritance_tree(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE TABLE forged_changes () INHERITS (feature_eligibility_changes)")
    with pytest.raises(Exception, match="outside any inheritance tree"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_owner_sql_revokes_grants_the_app_role_left_to_other_roles_and_columns(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    helper = f"elig_helper_{uuid.uuid4().hex[:8]}"
    with db.admin.begin() as conn:
        _ddl(conn, "CREATE ROLE %I NOLOGIN", helper)
    try:
        with db.app.begin() as conn:
            _ddl(conn, "GRANT INSERT ON feature_eligibility_changes TO %I", helper)
            _ddl(conn, "GRANT UPDATE (plan) ON feature_eligibility_changes TO %I", helper)
            _ddl(conn, "GRANT INSERT (plan) ON feature_eligibility_changes TO %I", db.app_role)
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
        with db.admin.connect() as conn:
            for role in (helper, db.app_role):
                for priv in ("INSERT", "UPDATE"):
                    assert not conn.execute(text("SELECT has_any_column_privilege(:r, 'feature_eligibility_changes', "
                                                 ":p)"), {"r": role, "p": priv}).scalar_one()
            assert conn.execute(text("SELECT has_table_privilege(:r, 'feature_eligibility_changes', 'SELECT')"),
                                {"r": db.app_role}).scalar_one()
    finally:
        with db.admin.begin() as conn:
            _ddl(conn, "DROP OWNED BY %I", helper)
            _ddl(conn, "DROP ROLE %I", helper)


def test_owner_sql_refuses_an_app_operator_in_a_registry_index(db: Db, fix_roles):
    """Transitive: the index uses a built-in function through an operator the application role owns."""
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE FUNCTION app_concat(text, text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1 || $2'")
    _as_app(db, "CREATE OPERATOR ||| (LEFTARG = text, RIGHTARG = text, FUNCTION = app_concat)")
    _as_app(db, "CREATE INDEX app_op_idx ON feature_registry ((name ||| 'x'))")
    with pytest.raises(Exception, match="or type .* controls: .*app_concat"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))


def test_owner_sql_refuses_an_app_domain_column_type(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE DOMAIN app_text AS text")
    _as_app(db, "ALTER TABLE feature_registry ADD COLUMN app_note app_text")
    with pytest.raises(Exception, match="type .*app_text"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))


def test_owner_sql_refuses_a_log_without_its_own_id_sequence(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "ALTER TABLE feature_eligibility_changes ALTER COLUMN id DROP DEFAULT")
    _as_app(db, "DROP SEQUENCE feature_eligibility_changes_id_seq")
    with pytest.raises(Exception, match="has no owned sequence"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


@pytest.mark.parametrize("set_default", [
    "ALTER TABLE feature_eligibility_changes ALTER COLUMN id SET DEFAULT nextval('app_ids')",
    "ALTER TABLE feature_eligibility_changes ALTER COLUMN id SET DEFAULT nextval('app_ids'::text)",
    "ALTER TABLE feature_eligibility_changes ALTER COLUMN id SET DEFAULT 42",
])
def test_owner_sql_resets_a_log_id_default_the_app_role_changed(db: Db, fix_roles, set_default):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE SEQUENCE app_ids")
    _as_app(db, set_default)
    _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    with db.admin.connect() as conn:
        expr = conn.execute(text(
            "SELECT pg_get_expr(a.adbin, a.adrelid) FROM pg_attrdef a JOIN pg_attribute t "
            "ON t.attrelid = a.adrelid AND t.attnum = a.adnum "
            "WHERE a.adrelid = 'feature_eligibility_changes'::regclass AND t.attname = 'id'")).scalar_one()
    assert "feature_eligibility_changes_id_seq" in expr and "app_ids" not in expr


def test_owner_sql_refuses_a_rule_or_policy_on_the_registry(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE POLICY app_policy ON feature_registry USING (true)")
    with pytest.raises(Exception, match="has a rule, a policy or row-level security"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_owner_sql_refuses_an_app_function_in_a_superuser_domain_check(db: Db, fix_roles):
    """Transitive: the domain belongs to the superuser, its CHECK calls the application role's function."""
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "CREATE FUNCTION app_dom_ok(text) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'")
    with db.admin.begin() as conn:
        _ddl(conn, "SET search_path = %I", db.schema)
        conn.execute(text("CREATE DOMAIN admin_note AS text CHECK (app_dom_ok(VALUE))"))
    _as_app(db, "ALTER TABLE feature_registry ADD COLUMN app_note admin_note")
    with pytest.raises(Exception, match="controls: .*app_dom_ok"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))


def test_owner_sql_refuses_an_app_role_that_can_administer_roles(db: Db, fix_roles):
    """Codex on #1835: CREATEROLE, held directly or through a role the application role belongs to, could grant
    it the new owner role later."""
    owner, operator = fix_roles
    _migrate(db.app)
    admin_role = f"elig_roleadmin_{uuid.uuid4().hex[:8]}"
    with db.admin.begin() as conn:
        _ddl(conn, "CREATE ROLE %I NOLOGIN CREATEROLE", admin_role)
        _ddl(conn, "GRANT %I TO %I", admin_role, db.app_role)
    try:
        with pytest.raises(Exception, match="can administer roles"):
            _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
        assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role
    finally:
        with db.admin.begin() as conn:
            _ddl(conn, "DROP ROLE %I", admin_role)


def test_owner_sql_refuses_an_app_role_that_holds_createrole_itself(db: Db, fix_roles):
    """The direct case of the check above: CREATEROLE on the application role itself, nothing inherited."""
    owner, operator = fix_roles
    _migrate(db.app)
    with db.admin.begin() as conn:
        _ddl(conn, "ALTER ROLE %I CREATEROLE", db.app_role)
    try:
        with pytest.raises(Exception, match="can administer roles") as refused:
            _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
        assert f"(through {db.app_role})" in str(refused.value)
        assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role
        with db.admin.connect() as conn:
            assert conn.execute(text("SELECT count(*) FROM pg_roles WHERE rolname IN (:o, :p)"),
                                {"o": owner, "p": operator}).scalar_one() == 0
    finally:
        with db.admin.begin() as conn:
            _ddl(conn, "ALTER ROLE %I NOCREATEROLE", db.app_role)


def test_owner_sql_refuses_a_role_created_before_its_first_run(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    with db.admin.begin() as conn:
        _ddl(conn, "CREATE ROLE %I NOLOGIN", owner)
    with pytest.raises(Exception, match="already exists while"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    assert _owner_of(db.admin, "feature_eligibility_changes") == db.app_role


def test_a_later_run_refuses_an_owner_role_that_can_log_in(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    with db.admin.begin() as conn:
        _ddl(conn, "ALTER ROLE %I LOGIN", owner)
    with pytest.raises(Exception, match="exists with attributes other than NOLOGIN"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))


@pytest.mark.parametrize("attribute", ["NOINHERIT", "CREATEROLE", "CREATEDB", "SUPERUSER"])
def test_a_later_run_refuses_an_operator_role_with_other_attributes(db: Db, fix_roles, attribute):
    """An existing operator role is checked, never altered: a later run refuses if it lost INHERIT or gained a
    role-, database- or superuser attribute."""
    owner, operator = fix_roles
    _migrate(db.app)
    _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    with db.admin.begin() as conn:
        _ddl(conn, {"NOINHERIT": "ALTER ROLE %I NOINHERIT", "CREATEROLE": "ALTER ROLE %I CREATEROLE",
                    "CREATEDB": "ALTER ROLE %I CREATEDB", "SUPERUSER": "ALTER ROLE %I SUPERUSER"}[attribute], operator)
    with pytest.raises(Exception, match="exists with attributes other than INHERIT"):
        _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    with db.admin.connect() as conn:
        row = conn.execute(text("SELECT rolinherit, rolcreaterole, rolcreatedb, rolsuper FROM pg_roles "
                                "WHERE rolname = :r"), {"r": operator}).one()
    assert tuple(row) == {"NOINHERIT": (False, False, False, False), "CREATEROLE": (True, True, False, False),
                          "CREATEDB": (True, False, True, False), "SUPERUSER": (True, False, False, True)}[attribute]


def test_a_later_run_refuses_another_member_of_the_owner_role(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    extra = f"elig_extra_{uuid.uuid4().hex[:8]}"
    with db.admin.begin() as conn:
        _ddl(conn, "CREATE ROLE %I NOLOGIN", extra)
        _ddl(conn, "GRANT %I TO %I", owner, extra)
    try:
        with pytest.raises(Exception, match="may have no member but"):
            _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    finally:
        with db.admin.begin() as conn:
            _ddl(conn, "DROP ROLE %I", extra)


def test_owner_sql_resets_a_sequence_the_app_role_turned_around(db: Db, fix_roles):
    owner, operator = fix_roles
    _migrate(db.app)
    _as_app(db, "ALTER SEQUENCE feature_eligibility_changes_id_seq INCREMENT BY -1 MINVALUE -100 RESTART WITH -5")
    _run_script(db.admin, _script(db.app_role, owner, operator, db.schema))
    with db.admin.connect() as conn:
        row = conn.execute(text("SELECT increment_by, min_value, cycle FROM pg_sequences "
                                "WHERE sequencename = 'feature_eligibility_changes_id_seq'")).one()
        assert tuple(row) == (1, 1, False)
        assert conn.execute(text("SELECT nextval('feature_eligibility_changes_id_seq')")).scalar_one() == 1
