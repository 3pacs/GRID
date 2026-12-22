-- Migration: 0064_eligibility_change_log_owner.sql
-- Author: claude, 2026-12-22 (#1301; the owner's eligibility approval, vault D-0260)
-- Applies via, once, as the postgres superuser on grid-svr:
--     sudo -u postgres psql griddb -v ON_ERROR_STOP=1 -f migrations/0064_eligibility_change_log_owner.sql
--     sudo -u postgres psql griddb -c '\password grid_eligibility_operator'
--
-- Why. scripts/apply_eligibility_change.py is the only tool that changes feature_registry.model_eligible. It
-- records each changed flag's pre-image in feature_eligibility_changes, and a rollback trusts those rows. So the
-- application role `grid` must not be able to write them. Alembic created the log during a deploy, as `grid`, so
-- `grid` owns the table, its id sequence and the function its append-only triggers run. Its dry run on 2026-12-22
-- refused for exactly that ("grid owns feature_eligibility_changes ..."). No alembic revision can fix it: deploys
-- run alembic as `grid`, and a role cannot give away authority it is then still a member of. Hence this file,
-- run by a superuser, as the tool's report lists under ownership_fix_sql.
--
-- What it does (one transaction; any failed check rolls everything back):
--   * creates grid_eligibility_owner (NOLOGIN) to own the log, its sequence and its trigger function;
--   * creates grid_eligibility_operator (LOGIN, INHERIT, no password: set one with \password above, and keep the
--     URL out of argv, in the variable the tool reads, GRID_ELIGIBILITY_DB_URL) and makes it a member of the owner;
--   * leaves `grid` SELECT on the log and nothing else on it or its sequence;
--   * grants the owner SELECT, UPDATE on feature_registry (still owned by `grid`, as the application needs) and
--     USAGE on the log's schema;
--   * then checks every condition the tool's migration-authority check refuses on, and raises if any fails.
--
-- Idempotent: a second run finds the roles, re-asserts ownership and grants, and checks again.
-- It changes no flag and writes no row: feature_eligibility_changes was empty on 2026-12-22.
-- Undo (as postgres): ALTER TABLE/FUNCTION ... OWNER TO grid; DROP ROLE grid_eligibility_operator,
-- grid_eligibility_owner. Undoing it makes every apply refuse again.
--
-- GRANT FOOTER: this file creates no table, so it adds no `GRANT ALL ... TO grid` (that is the point: `grid`
-- keeps SELECT only).

BEGIN;

DO $migration$
DECLARE
    app_role      CONSTANT text := 'grid';
    owner_role    CONSTANT text := 'grid_eligibility_owner';
    operator_role CONSTANT text := 'grid_eligibility_operator';
    log_table     regclass := to_regclass('feature_eligibility_changes');
    registry      regclass := to_regclass('feature_registry');
    log_fn        regprocedure := to_regprocedure('feature_eligibility_changes_append_only()');
    log_seq       text;
    problems      text[] := ARRAY[]::text[];
BEGIN
    IF NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) THEN
        RAISE EXCEPTION '0064: run as a superuser (sudo -u postgres psql), not as %', current_user;
    END IF;
    IF log_table IS NULL OR registry IS NULL OR log_fn IS NULL THEN
        RAISE EXCEPTION '0064: feature_eligibility_changes, its trigger function or feature_registry is missing '
                        '(run alembic upgrade head first)';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = app_role) THEN
        RAISE EXCEPTION '0064: the application role % does not exist', app_role;
    END IF;
    IF (SELECT rolsuper FROM pg_roles WHERE rolname = app_role) THEN
        RAISE EXCEPTION '0064: % is a superuser: no ownership change can keep it from writing pre-images', app_role;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = owner_role) THEN
        EXECUTE format('CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT', owner_role);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = operator_role) THEN
        EXECUTE format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT', operator_role);
    END IF;
    IF pg_has_role(app_role, owner_role, 'MEMBER') OR pg_has_role(app_role, operator_role, 'MEMBER') THEN
        RAISE EXCEPTION '0064: % is a member of % or %; revoke that first', app_role, owner_role, operator_role;
    END IF;

    EXECUTE format('ALTER TABLE %s OWNER TO %I', log_table, owner_role);  -- its owned id sequence moves with it
    EXECUTE format('ALTER FUNCTION %s OWNER TO %I', log_fn, owner_role);
    EXECUTE format('REVOKE ALL ON %s FROM %I', log_table, app_role);
    log_seq := pg_get_serial_sequence(log_table::text, 'id');
    IF log_seq IS NOT NULL THEN
        EXECUTE format('REVOKE ALL ON SEQUENCE %s FROM %I', log_seq, app_role);
    END IF;
    EXECUTE format('GRANT SELECT ON %s TO %I', log_table, app_role);
    EXECUTE format('GRANT SELECT, UPDATE ON %s TO %I', registry, owner_role);
    -- griddb's public schema already grants USAGE to PUBLIC; say it for the owner so a revoked default cannot
    -- hide the two relations from the operator.
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I',
                   (SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE c.oid = log_table), owner_role);
    EXECUTE format('GRANT %I TO %I', owner_role, operator_role);

    -- The same conditions scripts/apply_eligibility_change.py (check_authority) refuses on.
    IF pg_has_role(app_role, owner_role, 'MEMBER') THEN
        problems := problems || format('%s is a member of the owner %s', app_role, owner_role);
    END IF;
    IF has_table_privilege(app_role, log_table, 'INSERT') OR has_table_privilege(app_role, log_table, 'UPDATE')
       OR has_table_privilege(app_role, log_table, 'DELETE') OR has_table_privilege(app_role, log_table, 'TRUNCATE')
       OR has_table_privilege(app_role, log_table, 'TRIGGER') THEN
        problems := problems || format('%s can still write or trigger on %s', app_role, log_table);
    END IF;
    IF log_seq IS NOT NULL AND (has_sequence_privilege(app_role, log_seq, 'USAGE')
                                OR has_sequence_privilege(app_role, log_seq, 'UPDATE')) THEN
        problems := problems || format('%s can still use %s', app_role, log_seq);
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid
        WHERE NOT t.tgisinternal AND t.tgrelid IN (log_table, registry)
          AND pg_has_role(app_role, p.proowner, 'MEMBER')
    ) THEN
        problems := problems || format('a trigger on %s or %s runs a function %s controls', log_table, registry,
                                       app_role);
    END IF;
    IF NOT pg_has_role(operator_role, owner_role, 'MEMBER') THEN
        problems := problems || format('%s is not a member of %s', operator_role, owner_role);
    END IF;
    IF NOT has_table_privilege(operator_role, registry, 'UPDATE') THEN
        problems := problems || format('%s cannot UPDATE %s', operator_role, registry);
    END IF;
    IF cardinality(problems) > 0 THEN
        RAISE EXCEPTION '0064: checks failed, nothing changed: %', array_to_string(problems, '; ');
    END IF;
    RAISE NOTICE '0064: % owns % and %; % holds SELECT only; % may run the apply once it has a password',
        owner_role, log_table, log_fn, app_role, operator_role;
END
$migration$;

COMMIT;
