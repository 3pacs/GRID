-- Migration: 0064_eligibility_change_log_owner.sql
-- Author: claude, 2026-12-22 (#1301; the owner's eligibility approval, vault D-0260)
-- Applies via, once, as the postgres superuser on the production database host:
--     sudo -u postgres psql griddb -v ON_ERROR_STOP=1 -f migrations/0064_eligibility_change_log_owner.sql
--     sudo -u postgres psql griddb -c '\password grid_eligibility_operator'
--
-- Why. scripts/apply_eligibility_change.py is the only tool that changes feature_registry.model_eligible. It
-- records each changed flag's pre-image in feature_eligibility_changes, and a rollback trusts those rows. So the
-- application role `grid` must not be able to write them. Alembic created the log during a deploy, as `grid`, so
-- `grid` owns the table, its id sequence and the function its append-only triggers run. Its dry run on 2026-12-22
-- refused for exactly that. No alembic revision can fix it: deploys run alembic as `grid`, and a role cannot give
-- away authority it would still hold. Hence this file, run by a superuser, as the tool's report lists under
-- ownership_fix_sql.
--
-- What it does (one transaction; any failed check rolls everything back):
--   * pins search_path to pg_catalog and names every object with its schema (target_schema), so nothing `grid`
--     can create resolves in its place while a superuser runs this;
--   * locks the log; refuses unless both tables are ordinary permanent tables outside any inheritance tree; and on
--     the first run (while `grid` still controls the log) refuses if it holds any row: rows written while `grid`
--     could write them are not trusted as pre-images;
--   * recreates the append-only trigger function with its known body and both triggers, so whatever `grid`
--     changed while it owned them is replaced; refuses any other trigger, any rule and row-level security on it;
--   * creates grid_eligibility_owner (NOLOGIN) to own the log, its sequence and the trigger function;
--   * creates grid_eligibility_operator (LOGIN, INHERIT, no password: set one with \password above, and keep the
--     URL out of argv, in the variable the tool reads, GRID_ELIGIBILITY_DB_URL) as a member of the owner;
--   * revokes every grant on the log, its columns and its sequence from everyone but the new owner, then gives
--     `grid` SELECT on the log back;
--   * grants the owner SELECT, UPDATE on feature_registry (still owned by `grid`, as the application needs) and
--     USAGE on the schema;
--   * then checks the conditions the tool's migration-authority check refuses on, and more: no CHECK constraint,
--     default, index, trigger, rule, policy or column type on either table may use a function, operator, operator
--     class or type `grid` controls (an UPDATE of feature_registry would run it in the operator's session, which
--     can write pre-images). It raises if any check fails.
--
-- Idempotent: a later run finds the roles and an owner-owned log, re-asserts ownership and grants, and checks
-- again (rows the operator recorded since are then expected). It changes no flag and writes no row.
-- Undo (as postgres): ALTER TABLE/FUNCTION ... OWNER TO grid; DROP ROLE grid_eligibility_operator,
-- grid_eligibility_owner. Undoing it makes every apply refuse again.
--
-- What it cannot do: `grid` still owns feature_registry, so it can add such a constraint or trigger later. The
-- apply tool's own check, at apply time, is what covers that.
--
-- GRANT FOOTER: this file creates no table, so it adds no `GRANT ALL ... TO grid` (that is the point: `grid`
-- keeps SELECT only).

BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;

DO $migration$
DECLARE
    target_schema CONSTANT text := 'public';
    app_role      CONSTANT text := 'grid';
    owner_role    CONSTANT text := 'grid_eligibility_owner';
    operator_role CONSTANT text := 'grid_eligibility_operator';
    log_table     regclass;
    registry      regclass;
    log_fn        regprocedure;
    log_seq       regclass;
    first_run     boolean;
    problems      text[] := ARRAY[]::text[];
    found         text;
    grantee       oid;
    col           name;
BEGIN
    IF NOT (SELECT r.rolsuper FROM pg_catalog.pg_roles r WHERE r.rolname = current_user) THEN
        RAISE EXCEPTION '0064: run as a superuser (sudo -u postgres psql), not as %', current_user;
    END IF;
    log_table := pg_catalog.to_regclass(pg_catalog.format('%I.feature_eligibility_changes', target_schema));
    registry := pg_catalog.to_regclass(pg_catalog.format('%I.feature_registry', target_schema));
    IF log_table IS NULL OR registry IS NULL THEN
        RAISE EXCEPTION '0064: %.feature_eligibility_changes or %.feature_registry is missing '
                        '(run alembic upgrade head first)', target_schema, target_schema;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname = app_role) THEN
        RAISE EXCEPTION '0064: the application role % does not exist', app_role;
    END IF;
    IF (SELECT r.rolsuper FROM pg_catalog.pg_roles r WHERE r.rolname = app_role) THEN
        RAISE EXCEPTION '0064: % is a superuser: no ownership change can keep it from writing pre-images', app_role;
    END IF;

    EXECUTE pg_catalog.format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', log_table);

    -- Both must be the ordinary, permanent tables the alembic revision created, not a view, a foreign or
    -- partitioned table, or part of an inheritance tree (whose other members a plain read would include).
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.oid IN (log_table, registry)
               AND (c.relkind <> 'r' OR c.relpersistence <> 'p'))
       OR EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i
                  WHERE i.inhparent IN (log_table, registry) OR i.inhrelid IN (log_table, registry)) THEN
        RAISE EXCEPTION '0064: % and % must be ordinary permanent tables outside any inheritance tree',
                        log_table, registry;
    END IF;

    -- First run: the log is still under the application role's control, so nothing in it can be trusted.
    first_run := NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname = owner_role)
                 OR pg_catalog.pg_has_role(app_role::name,
                                           (SELECT c.relowner FROM pg_catalog.pg_class c WHERE c.oid = log_table),
                                           'MEMBER');
    IF first_run THEN
        EXECUTE pg_catalog.format('SELECT pg_catalog.count(*)::text FROM ONLY %s', log_table) INTO found;
        IF found <> '0' THEN
            RAISE EXCEPTION '0064: % holds % row(s) written while % could write it; they cannot be trusted as '
                            'pre-images. Review them with the owner before moving ownership.', log_table, found,
                            app_role;
        END IF;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname = owner_role) THEN
        EXECUTE pg_catalog.format('CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT',
                                  owner_role);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname = operator_role) THEN
        EXECUTE pg_catalog.format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT',
                                  operator_role);
    END IF;
    IF pg_catalog.pg_has_role(app_role::name, owner_role::name, 'MEMBER')
       OR pg_catalog.pg_has_role(app_role::name, operator_role::name, 'MEMBER') THEN
        RAISE EXCEPTION '0064: % is a member of % or %; revoke that first', app_role, owner_role, operator_role;
    END IF;

    -- The append-only function and its triggers, exactly as migrations/versions/eligibility_core_20261122.py
    -- creates them, replacing whatever the application role may have changed.
    EXECUTE pg_catalog.format($fn$
        CREATE OR REPLACE FUNCTION %I.feature_eligibility_changes_append_only()
        RETURNS TRIGGER AS $body$
        BEGIN
            RAISE EXCEPTION 'feature_eligibility_changes is append-only: %% refused', TG_OP;
        END;
        $body$ LANGUAGE plpgsql$fn$, target_schema);
    log_fn := pg_catalog.to_regprocedure(
        pg_catalog.format('%I.feature_eligibility_changes_append_only()', target_schema));
    EXECUTE pg_catalog.format('DROP TRIGGER IF EXISTS feature_eligibility_changes_no_mutation ON %s', log_table);
    EXECUTE pg_catalog.format('CREATE TRIGGER feature_eligibility_changes_no_mutation BEFORE UPDATE OR DELETE ON %s '
                              'FOR EACH ROW EXECUTE FUNCTION %s()', log_table, log_fn::oid::regproc);
    EXECUTE pg_catalog.format('DROP TRIGGER IF EXISTS feature_eligibility_changes_no_truncate ON %s', log_table);
    EXECUTE pg_catalog.format('CREATE TRIGGER feature_eligibility_changes_no_truncate BEFORE TRUNCATE ON %s '
                              'FOR EACH STATEMENT EXECUTE FUNCTION %s()', log_table, log_fn::oid::regproc);

    EXECUTE pg_catalog.format('ALTER TABLE %s OWNER TO %I', log_table, owner_role);  -- its id sequence moves too
    EXECUTE pg_catalog.format('ALTER FUNCTION %s OWNER TO %I', log_fn, owner_role);
    -- Every grant on the log, its columns and its sequence, to anyone but the new owner, goes: whatever `grid`
    -- granted while it owned them (to PUBLIC, to itself, to another role it controls) does not survive.
    EXECUTE pg_catalog.format('REVOKE ALL ON %s FROM PUBLIC', log_table);
    FOR grantee IN
        SELECT DISTINCT x.grantee FROM pg_catalog.pg_class c, pg_catalog.aclexplode(c.relacl) x
        WHERE c.oid = log_table AND x.grantee <> 0
        UNION SELECT DISTINCT x.grantee FROM pg_catalog.pg_attribute a, pg_catalog.aclexplode(a.attacl) x
        WHERE a.attrelid = log_table AND x.grantee <> 0
    LOOP
        CONTINUE WHEN grantee = (SELECT r.oid FROM pg_catalog.pg_roles r WHERE r.rolname = owner_role);
        EXECUTE pg_catalog.format('REVOKE ALL ON %s FROM %I', log_table, pg_catalog.pg_get_userbyid(grantee));
        FOR col IN SELECT a.attname FROM pg_catalog.pg_attribute a
                   WHERE a.attrelid = log_table AND a.attnum > 0 AND NOT a.attisdropped LOOP
            EXECUTE pg_catalog.format('REVOKE ALL (%I) ON %s FROM %I', col, log_table,
                                      pg_catalog.pg_get_userbyid(grantee));
        END LOOP;
    END LOOP;
    FOR col IN SELECT a.attname FROM pg_catalog.pg_attribute a
               WHERE a.attrelid = log_table AND a.attnum > 0 AND NOT a.attisdropped LOOP
        EXECUTE pg_catalog.format('REVOKE ALL (%I) ON %s FROM PUBLIC', col, log_table);
    END LOOP;
    log_seq := pg_catalog.to_regclass(pg_catalog.pg_get_serial_sequence(log_table::text, 'id'));
    IF log_seq IS NOT NULL THEN
        EXECUTE pg_catalog.format('REVOKE ALL ON SEQUENCE %s FROM PUBLIC', log_seq);
        FOR grantee IN
            SELECT DISTINCT x.grantee FROM pg_catalog.pg_class c, pg_catalog.aclexplode(c.relacl) x
            WHERE c.oid = log_seq AND x.grantee <> 0
        LOOP
            CONTINUE WHEN grantee = (SELECT r.oid FROM pg_catalog.pg_roles r WHERE r.rolname = owner_role);
            EXECUTE pg_catalog.format('REVOKE ALL ON SEQUENCE %s FROM %I', log_seq,
                                      pg_catalog.pg_get_userbyid(grantee));
        END LOOP;
    END IF;
    EXECUTE pg_catalog.format('GRANT SELECT ON %s TO %I', log_table, app_role);
    EXECUTE pg_catalog.format('GRANT SELECT, UPDATE ON %s TO %I', registry, owner_role);
    EXECUTE pg_catalog.format('GRANT USAGE ON SCHEMA %I TO %I', target_schema, owner_role);
    EXECUTE pg_catalog.format('GRANT %I TO %I', owner_role, operator_role);

    -- Checks: the tool's migration-authority conditions, and the log's own integrity.
    IF pg_catalog.pg_has_role(app_role::name, owner_role::name, 'MEMBER') THEN
        problems := problems || pg_catalog.format('%s is a member of the owner %s', app_role, owner_role);
    END IF;
    IF pg_catalog.has_any_column_privilege(app_role::name, log_table, 'INSERT')
       OR pg_catalog.has_any_column_privilege(app_role::name, log_table, 'UPDATE')
       OR pg_catalog.has_table_privilege(app_role::name, log_table, 'DELETE')
       OR pg_catalog.has_table_privilege(app_role::name, log_table, 'TRUNCATE')
       OR pg_catalog.has_table_privilege(app_role::name, log_table, 'TRIGGER') THEN
        problems := problems || pg_catalog.format('%s can still write or trigger on %s', app_role, log_table);
    END IF;
    SELECT pg_catalog.string_agg(DISTINCT pg_catalog.pg_get_userbyid(x.grantee), ', ') INTO found
    FROM (SELECT x.grantee, x.privilege_type FROM pg_catalog.pg_class c, pg_catalog.aclexplode(c.relacl) x
          WHERE c.oid IN (log_table, log_seq)
          UNION ALL SELECT x.grantee, x.privilege_type FROM pg_catalog.pg_attribute a, pg_catalog.aclexplode(a.attacl) x
          WHERE a.attrelid = log_table) x
    WHERE x.grantee <> (SELECT r.oid FROM pg_catalog.pg_roles r WHERE r.rolname = owner_role)
      AND NOT (x.grantee = (SELECT r.oid FROM pg_catalog.pg_roles r WHERE r.rolname = app_role)
               AND x.privilege_type = 'SELECT');
    IF found IS NOT NULL THEN
        problems := problems || pg_catalog.format('privileges on %s remain for %s', log_table, found);
    END IF;
    IF log_seq IS NOT NULL AND (pg_catalog.has_sequence_privilege(app_role::name, log_seq, 'USAGE')
                                OR pg_catalog.has_sequence_privilege(app_role::name, log_seq, 'UPDATE')) THEN
        problems := problems || pg_catalog.format('%s can still use %s', app_role, log_seq);
    END IF;
    IF (SELECT pg_catalog.count(*) FROM pg_catalog.pg_trigger t
        WHERE t.tgrelid = log_table AND NOT t.tgisinternal) <> 2
       OR EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t
                  WHERE t.tgrelid = log_table AND NOT t.tgisinternal
                    AND (t.tgfoid <> log_fn::oid OR t.tgenabled <> 'O')) THEN
        problems := problems || pg_catalog.format('%s has a trigger other than its two enabled append-only ones',
                                                  log_table);
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite w WHERE w.ev_class = log_table)
       OR (SELECT c.relrowsecurity FROM pg_catalog.pg_class c WHERE c.oid = log_table) THEN
        problems := problems || pg_catalog.format('%s has a rule or row-level security', log_table);
    END IF;
    SELECT pg_catalog.string_agg(DISTINCT p.name, ', ') INTO found
    FROM (
        SELECT 'pg_catalog.pg_attrdef'::regclass AS classid, a.oid AS objid
        FROM pg_catalog.pg_attrdef a WHERE a.adrelid IN (log_table, registry)
        UNION ALL SELECT 'pg_catalog.pg_constraint'::regclass, k.oid
        FROM pg_catalog.pg_constraint k WHERE k.conrelid IN (log_table, registry)
        UNION ALL SELECT 'pg_catalog.pg_trigger'::regclass, t.oid
        FROM pg_catalog.pg_trigger t WHERE t.tgrelid IN (log_table, registry)
        UNION ALL SELECT 'pg_catalog.pg_rewrite'::regclass, w.oid
        FROM pg_catalog.pg_rewrite w WHERE w.ev_class IN (log_table, registry)
        UNION ALL SELECT 'pg_catalog.pg_policy'::regclass, y.oid
        FROM pg_catalog.pg_policy y WHERE y.polrelid IN (log_table, registry)
        UNION ALL SELECT 'pg_catalog.pg_class'::regclass, i.indexrelid
        FROM pg_catalog.pg_index i WHERE i.indrelid IN (log_table, registry)
        UNION ALL SELECT 'pg_catalog.pg_class'::regclass, c.oid          -- the tables themselves: column types
        FROM pg_catalog.pg_class c WHERE c.oid IN (log_table, registry)
    ) part
    JOIN pg_catalog.pg_depend d ON d.classid = part.classid AND d.objid = part.objid
    JOIN LATERAL (
        SELECT p.oid::regprocedure::text AS name, p.proowner AS owner FROM pg_catalog.pg_proc p
        WHERE d.refclassid = 'pg_catalog.pg_proc'::regclass AND p.oid = d.refobjid
        UNION ALL SELECT o.oid::regoperator::text, o.oprowner FROM pg_catalog.pg_operator o
        WHERE d.refclassid = 'pg_catalog.pg_operator'::regclass AND o.oid = d.refobjid
        UNION ALL SELECT 'operator class ' || oc.opcname, oc.opcowner FROM pg_catalog.pg_opclass oc
        WHERE d.refclassid = 'pg_catalog.pg_opclass'::regclass AND oc.oid = d.refobjid
        UNION ALL SELECT 'type ' || t.oid::regtype::text, t.typowner FROM pg_catalog.pg_type t
        WHERE d.refclassid = 'pg_catalog.pg_type'::regclass AND t.oid = d.refobjid
    ) p ON true
    WHERE pg_catalog.pg_has_role(app_role::name, p.owner, 'MEMBER');
    IF found IS NOT NULL THEN
        problems := problems || pg_catalog.format(
            'a column type, constraint, default, index, trigger, rule or policy on %s or %s uses a function, '
            'operator, operator class or type %s controls: %s', log_table, registry, app_role, found);
    END IF;
    IF NOT pg_catalog.pg_has_role(operator_role::name, owner_role::name, 'MEMBER') THEN
        problems := problems || pg_catalog.format('%s is not a member of %s', operator_role, owner_role);
    END IF;
    IF NOT pg_catalog.has_table_privilege(operator_role::name, registry, 'UPDATE') THEN
        problems := problems || pg_catalog.format('%s cannot UPDATE %s', operator_role, registry);
    END IF;
    IF pg_catalog.cardinality(problems) > 0 THEN
        RAISE EXCEPTION '0064: checks failed, nothing changed: %', pg_catalog.array_to_string(problems, '; ');
    END IF;
    RAISE NOTICE '0064: % owns % and %; % holds SELECT only; % may run the apply once it has a password',
        owner_role, log_table, log_fn, app_role, operator_role;
END
$migration$;

COMMIT;
