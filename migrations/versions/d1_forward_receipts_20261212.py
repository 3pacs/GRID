"""Forward-D1 stores and durable-visibility receipts (GRID #1129, readiness plan item 3).

Revision ID: d1_forward_receipts_20261212
Revises: opt_rec_basis_legacy_20261212

Why
---
Forward D1 reads an input only if it can prove the input was stored by the event's deadline D (contract §10.9
rule 3, revision 10). The proof is a durable-visibility receipt over insert-only stores. The design is
``docs/research/d1-forward-visibility-receipts-v0.md``, accepted on #1686, and the DDL is
``docs/research/d1-forward-receipts-ddl-v0.sql``. ``DDL`` below is that file byte for byte, and a test checks it.

THIS IS DDL ON griddb. deploy.yml runs ``alembic upgrade head`` on every push deploy, so merging this revision
applies it. It needs the operator's approval (design section 7), and step A must run first, as ``postgres``:
``GRANT CREATE ON SCHEMA public TO grid; REVOKE CREATE ON SCHEMA public FROM PUBLIC; CREATE ROLE grid_d1_writer
LOGIN``, in one transaction. Without step A, the build-time precheck refuses (``PUBLIC`` can create in ``public``)
and so does the writer-role check (no ``grid_d1_writer``). Either refusal fails the whole upgrade and leaves nothing
behind.

What upgrade() does
-------------------
It runs ``DDL`` in the migration's transaction:
- four insert-only tables, ``d1_edgar_filings``, ``d1_price_bars``, ``d1_snapshots`` and
  ``d1_visibility_receipts``, with their sequences, constraints and three indexes;
- four functions, each pinned to ``pg_catalog, pg_temp``, with no ``PUBLIC`` ``EXECUTE``;
- 13 triggers, all ``ENABLE ALWAYS``;
- ``SELECT, INSERT`` (and the sequences' ``USAGE, SELECT``) for ``grid_d1_writer``.

A temporary precheck runs first and last, in the same transaction. It writes no row, produces no receipt, touches no
existing object, creates no role and starts nothing.

What downgrade() does
---------------------
It locks the four tables and refuses unless all of them are empty. A stored row or receipt is evidence and is never
dropped by a downgrade. Otherwise it drops the four tables (and their triggers) and the four functions. Dropping
``grid_d1_writer`` and restoring ``PUBLIC``'s ``CREATE`` stay the operator's own steps.
"""

from alembic import op

revision = "d1_forward_receipts_20261212"
down_revision = "opt_rec_basis_legacy_20261212"
branch_labels = None
depends_on = None

TABLES = ("d1_visibility_receipts", "d1_edgar_filings", "d1_price_bars", "d1_snapshots")
FUNCTIONS = ("d1_receipt_fill()", "d1_receipt_first_write()", "d1_stamp_stored_at()", "d1_reject_mutation()")

# docs/research/d1-forward-receipts-ddl-v0.sql, byte for byte (tests/test_d1_visibility_receipts_pg.py checks it).
DDL = r"""-- Forward-D1 stores and durable-visibility receipts: the DDL, v0 (#1129).
--
-- The alembic revision d1_forward_receipts_20261212 applies this text byte for byte (a test checks that). Merging
-- that revision is DDL on griddb, because deploy.yml runs alembic on every push deploy, so it needs the operator's
-- approval first: item 3 of the forward-D1 readiness plan, with step A run before the merge (the exact ask is in
-- docs/research/d1-forward-visibility-receipts-v0.md section 7). Until then it has not been applied to griddb.
-- tests/test_d1_visibility_receipts_pg.py builds it, and runs the revision, in throwaway schemas of a disposable
-- PostgreSQL.
--
-- Unqualified names: the tables resolve through search_path, so the same text builds in any schema.
-- Every store is insert-only and every row is immutable, so a receipt binds row versions by id alone.

-- Build time. Everything the file names while it is applied is pg_catalog's, named explicitly: every column
-- type (pg_catalog.text, pg_catalog.timestamptz, ...), every function and operator in a CHECK or DEFAULT
-- (pg_catalog.f(), OPERATOR(pg_catalog.op)), and the catalog, operator and type in the grant block. So nothing
-- planted in a schema on the applying session's path (a domain named like a type, a look-alike function or
-- operator) binds into a table or runs as the owner, whatever the path's order. The migration also keeps
-- alembic's default path, on which pg_catalog is searched first.
-- Name resolution is pinned. Each function is created with SET search_path = pg_catalog, pg_temp: no user
-- schema is searched inside a trigger, so no function or operator planted in any schema, even one matching the
-- exact argument types, can stand in for a built-in. pg_temp is never searched for functions or operators, and
-- the only relations the functions read are named with their schema (the stores through TG_TABLE_SCHEMA,
-- the catalogs as pg_catalog.*). The pin is part of each CREATE FUNCTION, so it involves no function call that a
-- planted object could intercept while this file is applied. The caller's own search_path is never changed.

-- ---------------------------------------------------------------------------------------------------------
-- Build-time precheck (design section 8, threat model). The file is applied by a trusted role: the deploy
-- role or a superuser. Before it creates anything, and again after, it refuses to go on unless
--   * no schema of the database (other sessions' temporary schemas and pg_catalog excepted; the applying
--     session's search_path is checked whatever it names) is owned by, or grants CREATE to, PUBLIC or any role
--     other than the applying role and superusers, and neither is the database (a role that
--     can create schemas could create one named like the owner, which "$user" puts first on its path): a role that can create on the owner's path
--     can plant an object later that runs as the owner (an exact-type operator such as =(varchar, varchar),
--     which pg_catalog does not have, wins even with pg_catalog first), so it is refused outright;
--   * every schema of the database, and every function, operator, type and relation in it, is owned by the
--     applying role or a superuser, and no other role or PUBLIC holds CREATE on any schema; only other sessions'
--     temporary schemas are left out. Every cast counts too (casts are in no schema: each counts through its
--     function and its two types). An object another role owns runs that role's code as whoever uses it: a view
--     calling its owner's function runs that function as the reader, the owner of the D1 tables included;
--   * no untrusted role is a member of a trusted role (a member can act as that role), and none owns an
--     extension (its owner can drop it, and with CASCADE whatever a trusted role built on it);
--   * no untrusted role can become the owner or read its password verifier: none holds CREATEROLE or
--     REPLICATION, or is a member of a predefined role that runs programs or reads or writes files as the server,
--     or reads or writes every table (pg_execute_server_program, pg_read_server_files, pg_write_server_files,
--     pg_read_all_data, pg_write_all_data);
--   * no untrusted role or PUBLIC holds TRIGGER on any relation a trusted role owns, in any schema: a trigger
--     runs as whoever writes the table, the owner included;
--   * every SECURITY DEFINER function a trusted role owns, outside pg_catalog and information_schema, pins
--     search_path to exactly pg_catalog, pg_temp: unpinned, its caller chooses the path it runs with, and a pin
--     that does not name pg_temp searches the caller's temporary schema first for tables;
--   * the transaction is READ COMMITTED, so the second check sees what was committed while the file ran, and
--     both checks run in the same transaction, so a refusal at the end rolls back everything.
-- Planted objects are the class reviews three, six and seven each found one member of, and review eight found
-- the later-planting route; this refuses the class before it can bind, and the qualified names below keep a
-- planted name from binding even so. The check runs inside the file's transaction, so a refusal at the end rolls
-- back everything the file made. It is a temporary function, pinned like the others, given the caller's path as
-- an argument (inside it the path is its own), and dropped at the end of the file. These rules protect the owner only
-- now; design section 8 makes them a standing condition of the deployment. The end check refuses unless it runs
-- in the start check's transaction; alembic applies the file as one, so a refusal leaves nothing behind.
-- ---------------------------------------------------------------------------------------------------------

CREATE FUNCTION pg_temp.d1_build_precheck(searched pg_catalog.name[], at_end pg_catalog.bool) RETURNS void
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    untrusted pg_catalog.text;
BEGIN
    IF pg_catalog.current_setting('transaction_isolation') OPERATOR(pg_catalog.<>) 'read committed' THEN
        RAISE EXCEPTION 'd1 build precheck: the file must be applied under READ COMMITTED, not %',
            pg_catalog.current_setting('transaction_isolation') USING ERRCODE = '25001';
    END IF;
    -- one transaction: the start records its transaction id, local to the transaction; the end must see the same
    IF NOT at_end THEN
        PERFORM pg_catalog.set_config('d1.build_xid', pg_catalog.txid_current()::pg_catalog.text, true);
    ELSIF COALESCE(pg_catalog.current_setting('d1.build_xid', true), '') OPERATOR(pg_catalog.<>)
          pg_catalog.txid_current()::pg_catalog.text THEN
        RAISE EXCEPTION 'd1 build precheck: the file must be applied in one transaction' USING ERRCODE = '25000';
    END IF;
    WITH trusted_roles AS (
        SELECT r.oid FROM pg_catalog.pg_roles r
         WHERE r.rolsuper OR r.rolname OPERATOR(pg_catalog.=) CURRENT_USER
    ), trusted AS (
        SELECT oid FROM trusted_roles
        UNION ALL
        -- PostgreSQL 15's public is owned by pg_database_owner, whose one member is the database's owner
        SELECT r.oid FROM pg_catalog.pg_roles r, pg_catalog.pg_database d
         WHERE r.rolname OPERATOR(pg_catalog.=) 'pg_database_owner'::pg_catalog.name
           AND d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
           AND d.datdba IN (SELECT oid FROM trusted_roles)
    ), scanned AS (
        -- the caller's path, and every other schema of the database but other sessions' temporary ones: an
        -- object another role owns anywhere runs its owner's code as whoever uses it (a view, a default, a trigger)
        SELECT n.oid FROM pg_catalog.pg_namespace n
         WHERE (n.nspname OPERATOR(pg_catalog.=) ANY (searched) OR NOT pg_catalog.pg_is_other_temp_schema(n.oid))
           AND n.nspname OPERATOR(pg_catalog.<>) 'pg_catalog'::pg_catalog.name
    ), found AS (
        -- a role that can grant itself any role, or run programs or write files as the server, can become the owner
        SELECT 'CREATEROLE held by ' OPERATOR(pg_catalog.||) r.rolname::pg_catalog.text AS what
          FROM pg_catalog.pg_roles r
         WHERE r.rolcreaterole AND r.oid NOT IN (SELECT oid FROM trusted)
        UNION ALL
        SELECT 'membership in ' OPERATOR(pg_catalog.||) g.rolname::pg_catalog.text OPERATOR(pg_catalog.||) ' held by '
               OPERATOR(pg_catalog.||) m.rolname::pg_catalog.text
          FROM pg_catalog.pg_auth_members a
          JOIN pg_catalog.pg_roles g ON g.oid OPERATOR(pg_catalog.=) a.roleid
          JOIN pg_catalog.pg_roles m ON m.oid OPERATOR(pg_catalog.=) a.member
         WHERE g.rolname OPERATOR(pg_catalog.=) ANY (ARRAY['pg_execute_server_program', 'pg_read_server_files',
                   'pg_write_server_files', 'pg_read_all_data', 'pg_write_all_data']::pg_catalog.name[])
           AND m.oid NOT IN (SELECT oid FROM trusted)
        UNION ALL
        -- a member of a trusted role can act as that role
        SELECT 'membership in ' OPERATOR(pg_catalog.||) g.rolname::pg_catalog.text OPERATOR(pg_catalog.||) ' held by '
               OPERATOR(pg_catalog.||) m.rolname::pg_catalog.text
          FROM pg_catalog.pg_auth_members a
          JOIN pg_catalog.pg_roles g ON g.oid OPERATOR(pg_catalog.=) a.roleid
          JOIN pg_catalog.pg_roles m ON m.oid OPERATOR(pg_catalog.=) a.member
         WHERE g.oid IN (SELECT oid FROM trusted) AND m.oid NOT IN (SELECT oid FROM trusted)
        UNION ALL
        -- replication reads every data file, the owner's password verifier included
        SELECT 'REPLICATION held by ' OPERATOR(pg_catalog.||) r.rolname::pg_catalog.text
          FROM pg_catalog.pg_roles r
         WHERE r.rolreplication AND r.oid NOT IN (SELECT oid FROM trusted)
        UNION ALL
        -- a trigger runs as whoever writes the table: TRIGGER on a trusted role's table runs code as that role
        SELECT 'TRIGGER on ' OPERATOR(pg_catalog.||) c.oid::pg_catalog.regclass::pg_catalog.text OPERATOR(pg_catalog.||)
               ' held by ' OPERATOR(pg_catalog.||) CASE WHEN a.grantee OPERATOR(pg_catalog.=) 0::pg_catalog.oid
                   THEN 'PUBLIC' ELSE a.grantee::pg_catalog.regrole::pg_catalog.text END
          FROM pg_catalog.pg_class c, LATERAL pg_catalog.aclexplode(c.relacl) a
         WHERE c.relowner IN (SELECT oid FROM trusted) AND a.privilege_type OPERATOR(pg_catalog.=) 'TRIGGER'
           AND a.grantee NOT IN (SELECT oid FROM trusted)
        UNION ALL
        -- a SECURITY DEFINER function runs with its caller's search_path unless it pins its own, and a pin that
        -- does not name pg_temp searches the caller's temporary schema first for tables
        SELECT 'SECURITY DEFINER not pinned to pg_catalog, pg_temp: ' OPERATOR(pg_catalog.||)
               p.oid::pg_catalog.regprocedure::pg_catalog.text
          FROM pg_catalog.pg_proc p
         WHERE p.prosecdef AND p.proowner IN (SELECT oid FROM trusted)
           AND p.pronamespace NOT IN (SELECT oid FROM pg_catalog.pg_namespace
                                       WHERE nspname OPERATOR(pg_catalog.=) ANY (ARRAY['pg_catalog',
                                             'information_schema']::pg_catalog.name[]))
           AND NOT COALESCE('search_path=pg_catalog, pg_temp'::pg_catalog.text OPERATOR(pg_catalog.=)
                            ANY (p.proconfig), false)
        UNION ALL
        SELECT 'schema ' OPERATOR(pg_catalog.||) n.nspname::pg_catalog.text OPERATOR(pg_catalog.||) ' owned by '
               OPERATOR(pg_catalog.||) n.nspowner::pg_catalog.regrole::pg_catalog.text AS what
          FROM pg_catalog.pg_namespace n
         WHERE n.oid IN (SELECT oid FROM scanned) AND n.nspowner NOT IN (SELECT oid FROM trusted)
        UNION ALL
        SELECT 'CREATE on schema ' OPERATOR(pg_catalog.||) n.nspname::pg_catalog.text OPERATOR(pg_catalog.||)
               ' held by ' OPERATOR(pg_catalog.||) CASE WHEN a.grantee OPERATOR(pg_catalog.=) 0::pg_catalog.oid
                   THEN 'PUBLIC' ELSE a.grantee::pg_catalog.regrole::pg_catalog.text END
          FROM pg_catalog.pg_namespace n, LATERAL pg_catalog.aclexplode(n.nspacl) a
         WHERE n.oid IN (SELECT oid FROM scanned) AND a.privilege_type OPERATOR(pg_catalog.=) 'CREATE'
           AND a.grantee NOT IN (SELECT oid FROM trusted)
        UNION ALL
        -- a role that can create schemas could create one named like the owner ("$user", first on its path)
        SELECT 'database owned by ' OPERATOR(pg_catalog.||) d.datdba::pg_catalog.regrole::pg_catalog.text
          FROM pg_catalog.pg_database d
         WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
           AND d.datdba NOT IN (SELECT oid FROM trusted)
        UNION ALL
        SELECT 'CREATE on the database held by ' OPERATOR(pg_catalog.||) CASE WHEN a.grantee OPERATOR(pg_catalog.=)
                   0::pg_catalog.oid THEN 'PUBLIC' ELSE a.grantee::pg_catalog.regrole::pg_catalog.text END
          FROM pg_catalog.pg_database d, LATERAL pg_catalog.aclexplode(d.datacl) a
         WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
           AND a.privilege_type OPERATOR(pg_catalog.=) 'CREATE' AND a.grantee NOT IN (SELECT oid FROM trusted)
        UNION ALL
        SELECT 'relation ' OPERATOR(pg_catalog.||) c.oid::pg_catalog.regclass::pg_catalog.text
          FROM pg_catalog.pg_class c
         WHERE c.relnamespace IN (SELECT oid FROM scanned) AND c.relowner NOT IN (SELECT oid FROM trusted)
        UNION ALL
        SELECT 'function ' OPERATOR(pg_catalog.||) p.oid::pg_catalog.regprocedure::pg_catalog.text AS what
          FROM pg_catalog.pg_proc p
         WHERE p.pronamespace IN (SELECT oid FROM scanned) AND p.proowner NOT IN (SELECT oid FROM trusted)
        UNION ALL
        SELECT 'operator ' OPERATOR(pg_catalog.||) o.oid::pg_catalog.regoperator::pg_catalog.text
          FROM pg_catalog.pg_operator o
         WHERE o.oprnamespace IN (SELECT oid FROM scanned) AND o.oprowner NOT IN (SELECT oid FROM trusted)
        UNION ALL
        SELECT 'type ' OPERATOR(pg_catalog.||) t.oid::pg_catalog.regtype::pg_catalog.text
          FROM pg_catalog.pg_type t
         WHERE t.typnamespace IN (SELECT oid FROM scanned) AND t.typowner NOT IN (SELECT oid FROM trusted)
        UNION ALL
        -- casts are not in a schema: every cast counts, through its function and its two types
        SELECT 'cast ' OPERATOR(pg_catalog.||) c.castsource::pg_catalog.regtype::pg_catalog.text
               OPERATOR(pg_catalog.||) ' AS ' OPERATOR(pg_catalog.||) c.casttarget::pg_catalog.regtype::pg_catalog.text
          FROM pg_catalog.pg_cast c
          JOIN pg_catalog.pg_type s ON s.oid OPERATOR(pg_catalog.=) c.castsource
          JOIN pg_catalog.pg_type d ON d.oid OPERATOR(pg_catalog.=) c.casttarget
          LEFT JOIN pg_catalog.pg_proc f ON f.oid OPERATOR(pg_catalog.=) c.castfunc
         WHERE (s.typowner NOT IN (SELECT oid FROM trusted) OR d.typowner NOT IN (SELECT oid FROM trusted)
                OR (f.oid IS NOT NULL AND f.proowner NOT IN (SELECT oid FROM trusted)))
           -- a cast on another session's temporary type applies only to values no other session can name
           AND NOT pg_catalog.pg_is_other_temp_schema(s.typnamespace)
           AND NOT pg_catalog.pg_is_other_temp_schema(d.typnamespace)
        UNION ALL
        -- an extension's owner can drop it, and with CASCADE whatever a trusted role built on it
        SELECT 'extension ' OPERATOR(pg_catalog.||) e.extname::pg_catalog.text OPERATOR(pg_catalog.||) ' owned by '
               OPERATOR(pg_catalog.||) e.extowner::pg_catalog.regrole::pg_catalog.text
          FROM pg_catalog.pg_extension e
         WHERE e.extowner NOT IN (SELECT oid FROM trusted)
    )
    SELECT pg_catalog.string_agg(what, '; ' ORDER BY what) INTO untrusted FROM found;
    IF untrusted IS NOT NULL THEN
        RAISE EXCEPTION 'd1 build precheck: not owned by % or a superuser: %', CURRENT_USER, untrusted
            USING ERRCODE = '42501';
    END IF;
END
$$;

SELECT pg_temp.d1_build_precheck(pg_catalog.current_schemas(true), false);

-- ---------------------------------------------------------------------------------------------------------
-- Shared guards
-- ---------------------------------------------------------------------------------------------------------

CREATE FUNCTION d1_reject_mutation() RETURNS trigger LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    RAISE EXCEPTION '% is insert-only: % refused (a stored D1 input or receipt is never changed)',
        TG_TABLE_NAME, TG_OP USING ERRCODE = 'restrict_violation';
END
$$;

-- stored_at is the pre-commit write clock the replay rule relies on: the transaction start, never a caller's value.
CREATE FUNCTION d1_stamp_stored_at() RETURNS trigger LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.stored_at IS DISTINCT FROM transaction_timestamp() THEN
        RAISE EXCEPTION '%.stored_at is set by the database (transaction start); a caller value is refused',
            TG_TABLE_NAME USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.retrieved_at > NEW.stored_at THEN
        RAISE EXCEPTION '%.retrieved_at is after stored_at', TG_TABLE_NAME USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;

-- ---------------------------------------------------------------------------------------------------------
-- Store 1: EDGAR filings (8-K events and the venue rule's listing forms and covers). Key: accession.
-- ---------------------------------------------------------------------------------------------------------

CREATE TABLE d1_edgar_filings (
    row_id           BIGSERIAL PRIMARY KEY,
    accession        pg_catalog.text NOT NULL CHECK (accession OPERATOR(pg_catalog.~) '^[0-9]{10}-[0-9]{2}-[0-9]{6}$'),
    form             pg_catalog.text NOT NULL,
    filer_ciks       pg_catalog.text[] NOT NULL CHECK (pg_catalog.cardinality(filer_ciks) OPERATOR(pg_catalog.>) 0),
    acceptance_utc   pg_catalog.timestamptz NOT NULL,          -- EDGAR's acceptance instant (clock 2)
    items            pg_catalog.text[],                        -- 8-K Items as EDGAR lists them; NULL for other forms
    cover_12b        pg_catalog.jsonb,                         -- the 12(b) table read from an 8-K or 10-K cover, else NULL
    filer_sic        pg_catalog.jsonb NOT NULL CHECK (pg_catalog.jsonb_typeof(filer_sic) OPERATOR(pg_catalog.=) 'object'),  -- each filer CIK -> its header SIC
                                                    -- ("STANDARD INDUSTRIAL CLASSIFICATION", four digits) or null
    source_url       pg_catalog.text NOT NULL,
    body_sha256      pg_catalog.text NOT NULL CHECK (body_sha256 OPERATOR(pg_catalog.~) '^[0-9a-f]{64}$'),   -- bytes fetched
    row_sha256       pg_catalog.text NOT NULL CHECK (row_sha256 OPERATOR(pg_catalog.~) '^[0-9a-f]{64}$'),    -- canonical content, reader-checked
    retrieved_at     pg_catalog.timestamptz NOT NULL,          -- clock 3: when the response arrived
    stored_at        pg_catalog.timestamptz NOT NULL DEFAULT pg_catalog.transaction_timestamp(),
    producer_version pg_catalog.text NOT NULL,
    run_id           pg_catalog.text NOT NULL,
    UNIQUE (accession, row_sha256)                  -- an identical re-observation is refused: producers insert ON CONFLICT DO NOTHING
);
CREATE INDEX ON d1_edgar_filings (acceptance_utc);
CREATE INDEX ON d1_edgar_filings USING gin (filer_ciks);

-- ---------------------------------------------------------------------------------------------------------
-- Store 2: Tiingo daily bars by permanent id. Key: perma_ticker || '|' || session_date (YYYY-MM-DD).
-- The raw fields only (open, close, volume, dividend, split factor). Adjusted prices are derived from these at
-- read time, never stored: Tiingo restates past adjusted prices after each dividend or split.
-- ---------------------------------------------------------------------------------------------------------

CREATE TABLE d1_price_bars (
    row_id           BIGSERIAL PRIMARY KEY,
    perma_ticker     pg_catalog.text NOT NULL,
    request_ticker   pg_catalog.text NOT NULL,
    session_date     pg_catalog.date NOT NULL,
    open             pg_catalog.numeric,
    close            pg_catalog.numeric NOT NULL,
    volume           pg_catalog.numeric NOT NULL,
    div_cash         pg_catalog.numeric NOT NULL,
    split_factor     pg_catalog.numeric NOT NULL,
    response_sha256  pg_catalog.text NOT NULL CHECK (response_sha256 OPERATOR(pg_catalog.~) '^[0-9a-f]{64}$'),
    row_sha256       pg_catalog.text NOT NULL CHECK (row_sha256 OPERATOR(pg_catalog.~) '^[0-9a-f]{64}$'),
    retrieved_at     pg_catalog.timestamptz NOT NULL,
    stored_at        pg_catalog.timestamptz NOT NULL DEFAULT pg_catalog.transaction_timestamp(),
    producer_version pg_catalog.text NOT NULL,
    run_id           pg_catalog.text NOT NULL,
    UNIQUE (perma_ticker, session_date, row_sha256) -- a revised bar is a second version of the key
);

-- ---------------------------------------------------------------------------------------------------------
-- Store 3: daily snapshots. Key: kind || '|' || session_date. One per kind per session, normally.
--   security_master: the security_master and security_identifiers rows the universe run reads for the day's
--                    filers, taken before D;
--   company_list:    Tiingo's company list (permanent id, ticker, active and depositary-receipt flags), taken before D.
-- body is gzip of the canonical JSON; body_sha256 hashes the uncompressed canonical JSON.
-- ---------------------------------------------------------------------------------------------------------

CREATE TABLE d1_snapshots (
    row_id              BIGSERIAL PRIMARY KEY,
    kind                pg_catalog.text NOT NULL CHECK (kind OPERATOR(pg_catalog.=) ANY (ARRAY['security_master', 'company_list'])),
    session_date        pg_catalog.date NOT NULL,
    source_query_sha256 pg_catalog.text NOT NULL CHECK (source_query_sha256 OPERATOR(pg_catalog.~) '^[0-9a-f]{64}$'),
    body                pg_catalog.bytea NOT NULL,
    body_sha256         pg_catalog.text NOT NULL CHECK (body_sha256 OPERATOR(pg_catalog.~) '^[0-9a-f]{64}$'),
    n_records           pg_catalog.int4 NOT NULL CHECK (n_records OPERATOR(pg_catalog.>=) 0),
    retrieved_at        pg_catalog.timestamptz NOT NULL,
    stored_at           pg_catalog.timestamptz NOT NULL DEFAULT pg_catalog.transaction_timestamp(),
    producer_version    pg_catalog.text NOT NULL,
    run_id              pg_catalog.text NOT NULL,
    UNIQUE (kind, session_date, body_sha256)    -- a retaken snapshot with other content is a second version
);

-- Guards on the three stores, all ENABLE ALWAYS so session_replication_role = replica cannot skip them.
CREATE TRIGGER d1_edgar_filings_insert_only BEFORE UPDATE OR DELETE ON d1_edgar_filings
    FOR EACH ROW EXECUTE FUNCTION d1_reject_mutation();
CREATE TRIGGER d1_edgar_filings_no_truncate BEFORE TRUNCATE ON d1_edgar_filings
    FOR EACH STATEMENT EXECUTE FUNCTION d1_reject_mutation();
CREATE TRIGGER d1_edgar_filings_stamp BEFORE INSERT ON d1_edgar_filings
    FOR EACH ROW EXECUTE FUNCTION d1_stamp_stored_at();
CREATE TRIGGER d1_price_bars_insert_only BEFORE UPDATE OR DELETE ON d1_price_bars
    FOR EACH ROW EXECUTE FUNCTION d1_reject_mutation();
CREATE TRIGGER d1_price_bars_no_truncate BEFORE TRUNCATE ON d1_price_bars
    FOR EACH STATEMENT EXECUTE FUNCTION d1_reject_mutation();
CREATE TRIGGER d1_price_bars_stamp BEFORE INSERT ON d1_price_bars
    FOR EACH ROW EXECUTE FUNCTION d1_stamp_stored_at();
CREATE TRIGGER d1_snapshots_insert_only BEFORE UPDATE OR DELETE ON d1_snapshots
    FOR EACH ROW EXECUTE FUNCTION d1_reject_mutation();
CREATE TRIGGER d1_snapshots_no_truncate BEFORE TRUNCATE ON d1_snapshots
    FOR EACH STATEMENT EXECUTE FUNCTION d1_reject_mutation();
CREATE TRIGGER d1_snapshots_stamp BEFORE INSERT ON d1_snapshots
    FOR EACH ROW EXECUTE FUNCTION d1_stamp_stored_at();
ALTER TABLE d1_edgar_filings ENABLE ALWAYS TRIGGER d1_edgar_filings_insert_only;
ALTER TABLE d1_edgar_filings ENABLE ALWAYS TRIGGER d1_edgar_filings_no_truncate;
ALTER TABLE d1_edgar_filings ENABLE ALWAYS TRIGGER d1_edgar_filings_stamp;
ALTER TABLE d1_price_bars ENABLE ALWAYS TRIGGER d1_price_bars_insert_only;
ALTER TABLE d1_price_bars ENABLE ALWAYS TRIGGER d1_price_bars_no_truncate;
ALTER TABLE d1_price_bars ENABLE ALWAYS TRIGGER d1_price_bars_stamp;
ALTER TABLE d1_snapshots ENABLE ALWAYS TRIGGER d1_snapshots_insert_only;
ALTER TABLE d1_snapshots ENABLE ALWAYS TRIGGER d1_snapshots_no_truncate;
ALTER TABLE d1_snapshots ENABLE ALWAYS TRIGGER d1_snapshots_stamp;

-- ---------------------------------------------------------------------------------------------------------
-- Receipts: G13's mechanism (docs/research/d0-g13-visibility-receipts-v0.md section 3), for insert-only stores.
-- One row per (store, key). A writer names only the store, the key, its producer version and run; the
-- trigger fills everything that carries evidence.
-- ---------------------------------------------------------------------------------------------------------

CREATE TABLE d1_visibility_receipts (
    receipt_id          BIGSERIAL PRIMARY KEY,
    store               pg_catalog.text NOT NULL CHECK (store OPERATOR(pg_catalog.=) ANY (ARRAY['d1_edgar_filings', 'd1_price_bars', 'd1_snapshots'])),
    key                 pg_catalog.text NOT NULL,
    producer_version    pg_catalog.text NOT NULL,
    run_id              pg_catalog.text,
    receipt_xid         pg_catalog.xid8,
    snapshot_not_before pg_catalog.timestamptz,
    visible_by          pg_catalog.timestamptz,
    seen_row_ids        pg_catalog.int8[],
    CHECK (snapshot_not_before OPERATOR(pg_catalog.<=) visible_by)
);
CREATE INDEX ON d1_visibility_receipts (store, key, visible_by);

-- The receipt statement must be its transaction's first write, so a receipt cannot see its own transaction's rows.
CREATE FUNCTION d1_receipt_first_write() RETURNS trigger LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF pg_current_xact_id_if_assigned() IS NOT NULL THEN
        RAISE EXCEPTION 'a D1 visibility receipt must be its transaction''s first write'
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION d1_receipt_fill() RETURNS trigger LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    ids        BIGINT[];
    xmins      BIGINT[];
    max_stored TIMESTAMPTZ;
    cur        NUMERIC;
    low        NUMERIC;
    dist       NUMERIC;
    x          BIGINT;
    full_xid   NUMERIC;
    guards     TEXT[];
    n_always   INTEGER;
    k_part     TEXT;
    k_date     DATE;
BEGIN
    -- 1. Evidence fields are the database's.
    IF NEW.receipt_xid IS NOT NULL OR NEW.snapshot_not_before IS NOT NULL OR NEW.visible_by IS NOT NULL
       OR NEW.seen_row_ids IS NOT NULL THEN
        RAISE EXCEPTION 'receipt evidence fields are filled by the database; a caller value is refused'
            USING ERRCODE = 'check_violation';
    END IF;

    -- 2. Only the three stores, named before any catalog lookup; their guards must be present and ENABLE
    --    ALWAYS, because the binding by row id rests on them.
    IF NEW.store IS NULL OR NEW.store NOT IN ('d1_edgar_filings', 'd1_price_bars', 'd1_snapshots') THEN
        RAISE EXCEPTION 'unknown D1 store %', NEW.store USING ERRCODE = 'check_violation';
    END IF;
    guards := ARRAY[NEW.store || '_insert_only', NEW.store || '_no_truncate', NEW.store || '_stamp'];
    SELECT count(*) INTO n_always FROM pg_catalog.pg_trigger
     WHERE tgrelid = to_regclass(quote_ident(TG_TABLE_SCHEMA) || '.' || quote_ident(NEW.store))
       AND tgname = ANY (guards) AND tgenabled = 'A';
    IF n_always IS DISTINCT FROM 3 THEN
        RAISE EXCEPTION 'guards of % are missing or not ENABLE ALWAYS', NEW.store
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    --    A child table (INHERITS) would carry rows past the store's guards; a store with one is refused, and the
    --    reads below use ONLY.
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_inherits
                WHERE inhparent = to_regclass(quote_ident(TG_TABLE_SCHEMA) || '.' || quote_ident(NEW.store))) THEN
        RAISE EXCEPTION '% has a child table', NEW.store USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    --    Row-level security could hide a stored row from the read; a store with it enabled is refused.
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_class
                WHERE oid = to_regclass(quote_ident(TG_TABLE_SCHEMA) || '.' || quote_ident(NEW.store))
                  AND (relrowsecurity OR relforcerowsecurity)) THEN
        RAISE EXCEPTION '% has row-level security enabled', NEW.store
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;

    -- 3. The key in its one canonical form, split into the store's key columns so the unique index serves the
    --    read; then every row of the key, in one statement (one snapshot).
    IF NEW.store <> 'd1_edgar_filings' THEN
        IF NEW.key !~ '^[^|]+[|][0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN
            RAISE EXCEPTION 'key % is not <id>|YYYY-MM-DD', NEW.key USING ERRCODE = 'check_violation';
        END IF;
        k_part := split_part(NEW.key, '|', 1);
        k_date := split_part(NEW.key, '|', 2)::date;
        IF k_part || '|' || to_char(k_date, 'YYYY-MM-DD') IS DISTINCT FROM NEW.key THEN
            RAISE EXCEPTION 'key % is not canonical', NEW.key USING ERRCODE = 'check_violation';
        END IF;
    END IF;
    --    The stores are named with the receipts table's own schema (TG_TABLE_SCHEMA), never through a search path.
    IF NEW.store = 'd1_edgar_filings' THEN
        EXECUTE format('SELECT array_agg(row_id ORDER BY row_id), array_agg(xmin::text::bigint ORDER BY row_id), '
                       'max(stored_at) FROM ONLY %I.d1_edgar_filings WHERE accession = $1', TG_TABLE_SCHEMA)
           INTO ids, xmins, max_stored USING NEW.key;
    ELSIF NEW.store = 'd1_price_bars' THEN
        EXECUTE format('SELECT array_agg(row_id ORDER BY row_id), array_agg(xmin::text::bigint ORDER BY row_id), '
                       'max(stored_at) FROM ONLY %I.d1_price_bars WHERE perma_ticker = $1 AND session_date = $2',
                       TG_TABLE_SCHEMA)
           INTO ids, xmins, max_stored USING k_part, k_date;
    ELSE
        EXECUTE format('SELECT array_agg(row_id ORDER BY row_id), array_agg(xmin::text::bigint ORDER BY row_id), '
                       'max(stored_at) FROM ONLY %I.d1_snapshots WHERE kind = $1 AND session_date = $2', TG_TABLE_SCHEMA)
           INTO ids, xmins, max_stored USING k_part, k_date;
    END IF;

    -- 4. A key with no rows has nothing to receipt; a seen row still in progress can only be this
    --    transaction's own (a subtransaction included, also one written by the receipt statement itself), so
    --    it is refused.
    IF ids IS NULL THEN
        RAISE EXCEPTION 'no % row for key %', NEW.store, NEW.key USING ERRCODE = 'no_data_found';
    END IF;
    -- Each 32-bit xmin is widened to 64 bits by its signed 32-bit distance from the current xid, so an xid newer
    --    than the current one (a subtransaction's) widens correctly. Normal xids start at 3.
    cur := pg_current_xact_id()::text::numeric;
    low := cur - floor(cur / 4294967296::numeric) * 4294967296::numeric;
    FOREACH x IN ARRAY xmins LOOP
        dist := x::numeric - low;
        dist := dist - floor((dist + 2147483648::numeric) / 4294967296::numeric) * 4294967296::numeric;
        full_xid := cur + dist;
        IF full_xid >= 3::numeric AND pg_xact_status(full_xid::text::xid8) = 'in progress'::text THEN
            RAISE EXCEPTION 'a seen % row of key % is still in progress', NEW.store, NEW.key
                USING ERRCODE = 'object_not_in_prerequisite_state';
        END IF;
    END LOOP;

    -- 5. Stamp: the transaction start (lower bound), then a clock read after the snapshot (upper bound).
    NEW.snapshot_not_before := transaction_timestamp();
    NEW.visible_by := clock_timestamp();
    NEW.receipt_xid := pg_current_xact_id();
    NEW.seen_row_ids := ids;

    -- 6. A seen write that started after visible_by means the server clock stepped back.
    IF max_stored > NEW.visible_by THEN
        RAISE EXCEPTION 'a seen % row of key % was stored after visible_by (clock stepped back)', NEW.store, NEW.key
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER d1_receipt_first_write BEFORE INSERT ON d1_visibility_receipts
    FOR EACH STATEMENT EXECUTE FUNCTION d1_receipt_first_write();
CREATE TRIGGER d1_receipt_fill BEFORE INSERT ON d1_visibility_receipts
    FOR EACH ROW EXECUTE FUNCTION d1_receipt_fill();
CREATE TRIGGER d1_visibility_receipts_insert_only BEFORE UPDATE OR DELETE ON d1_visibility_receipts
    FOR EACH ROW EXECUTE FUNCTION d1_reject_mutation();
CREATE TRIGGER d1_visibility_receipts_no_truncate BEFORE TRUNCATE ON d1_visibility_receipts
    FOR EACH STATEMENT EXECUTE FUNCTION d1_reject_mutation();
ALTER TABLE d1_visibility_receipts ENABLE ALWAYS TRIGGER d1_receipt_first_write;
ALTER TABLE d1_visibility_receipts ENABLE ALWAYS TRIGGER d1_receipt_fill;
ALTER TABLE d1_visibility_receipts ENABLE ALWAYS TRIGGER d1_visibility_receipts_insert_only;
ALTER TABLE d1_visibility_receipts ENABLE ALWAYS TRIGGER d1_visibility_receipts_no_truncate;

-- ---------------------------------------------------------------------------------------------------------
-- No PUBLIC EXECUTE on the four functions (they run only as triggers).
-- ---------------------------------------------------------------------------------------------------------

REVOKE ALL ON FUNCTION d1_reject_mutation() FROM PUBLIC;
REVOKE ALL ON FUNCTION d1_stamp_stored_at() FROM PUBLIC;
REVOKE ALL ON FUNCTION d1_receipt_first_write() FROM PUBLIC;
REVOKE ALL ON FUNCTION d1_receipt_fill() FROM PUBLIC;

-- ---------------------------------------------------------------------------------------------------------
-- Grants: the D1 writer role. Every GRID service and alembic connect as the deploy role `grid`, which owns these
-- tables, so a separate least-privilege role is what makes the threat model's untrusted writer real (design sections
-- 7 and 8). The operator creates `grid_d1_writer` (as a superuser, with its password set out of band) before the
-- migration; this block refuses if it is missing or is not an untrusted role, then grants it SELECT, INSERT on the
-- four tables and USAGE, SELECT on their sequences, and nothing else. The producers write as it; insert-only against
-- it rests on both the grants and the triggers, and it cannot alter a trigger or a table (it owns nothing).
-- ---------------------------------------------------------------------------------------------------------

DO $$
BEGIN
    -- Names qualified as in the tables: this block runs as the owner while the file is applied.
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles
                    WHERE rolname OPERATOR(pg_catalog.=) 'grid_d1_writer'::pg_catalog.name) THEN
        RAISE EXCEPTION 'the D1 writer role grid_d1_writer does not exist: the operator creates it first (design section 7)';
    END IF;
    -- untrusted means: no superuser, CREATEROLE or BYPASSRLS, and a member of no role at all, so it inherits and can
    -- SET ROLE to nothing (membership in the owner, in a superuser or CREATEROLE role, or in a predefined role)
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles
                WHERE rolname OPERATOR(pg_catalog.=) 'grid_d1_writer'::pg_catalog.name
                  AND (rolsuper OR rolcreaterole OR rolbypassrls))
       OR EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members a JOIN pg_catalog.pg_roles w
                    ON w.oid OPERATOR(pg_catalog.=) a.member
                   WHERE w.rolname OPERATOR(pg_catalog.=) 'grid_d1_writer'::pg_catalog.name) THEN
        RAISE EXCEPTION 'grid_d1_writer must be untrusted: no superuser, CREATEROLE or BYPASSRLS, and a member of no role';
    END IF;
    EXECUTE 'GRANT SELECT, INSERT ON d1_edgar_filings, d1_price_bars, d1_snapshots, d1_visibility_receipts '
            'TO grid_d1_writer';
    EXECUTE 'GRANT USAGE, SELECT ON SEQUENCE d1_edgar_filings_row_id_seq, d1_price_bars_row_id_seq, '
            'd1_snapshots_row_id_seq, d1_visibility_receipts_receipt_id_seq TO grid_d1_writer';
    -- default privileges could have handed another role TRIGGER (a trigger runs as every writer, the owner
    -- included) or more; after the grants, only the owner and the writer may hold anything here
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_class c, LATERAL pg_catalog.aclexplode(c.relacl) a
         WHERE c.relnamespace OPERATOR(pg_catalog.=) (SELECT oid FROM pg_catalog.pg_namespace
                                                        WHERE nspname OPERATOR(pg_catalog.=) pg_catalog.current_schema())
           AND c.relname OPERATOR(pg_catalog.=) ANY (ARRAY['d1_edgar_filings', 'd1_price_bars', 'd1_snapshots',
               'd1_visibility_receipts', 'd1_edgar_filings_row_id_seq', 'd1_price_bars_row_id_seq',
               'd1_snapshots_row_id_seq', 'd1_visibility_receipts_receipt_id_seq']::pg_catalog.name[])
           AND a.grantee OPERATOR(pg_catalog.<>) c.relowner
           AND NOT (a.grantee OPERATOR(pg_catalog.=) ANY (SELECT oid FROM pg_catalog.pg_roles
                     WHERE rolname OPERATOR(pg_catalog.=) 'grid_d1_writer'::pg_catalog.name))) THEN
        RAISE EXCEPTION 'a role other than the owner and grid_d1_writer holds a privilege on a D1 table or sequence';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_class c, LATERAL pg_catalog.aclexplode(c.relacl) a, pg_catalog.pg_roles w
         WHERE c.relnamespace OPERATOR(pg_catalog.=) (SELECT oid FROM pg_catalog.pg_namespace
                                                        WHERE nspname OPERATOR(pg_catalog.=) pg_catalog.current_schema())
           AND c.relname OPERATOR(pg_catalog.=) ANY (ARRAY['d1_edgar_filings', 'd1_price_bars', 'd1_snapshots',
               'd1_visibility_receipts']::pg_catalog.name[])
           AND w.rolname OPERATOR(pg_catalog.=) 'grid_d1_writer'::pg_catalog.name
           AND a.grantee OPERATOR(pg_catalog.=) w.oid
           AND a.privilege_type OPERATOR(pg_catalog.<>) ALL (ARRAY['SELECT', 'INSERT']::pg_catalog.text[])) THEN
        RAISE EXCEPTION 'grid_d1_writer holds more than SELECT, INSERT on a D1 table';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_class c, LATERAL pg_catalog.aclexplode(c.relacl) a, pg_catalog.pg_roles w
         WHERE c.relnamespace OPERATOR(pg_catalog.=) (SELECT oid FROM pg_catalog.pg_namespace
                                                        WHERE nspname OPERATOR(pg_catalog.=) pg_catalog.current_schema())
           AND c.relname OPERATOR(pg_catalog.=) ANY (ARRAY['d1_edgar_filings_row_id_seq', 'd1_price_bars_row_id_seq',
               'd1_snapshots_row_id_seq', 'd1_visibility_receipts_receipt_id_seq']::pg_catalog.name[])
           AND w.rolname OPERATOR(pg_catalog.=) 'grid_d1_writer'::pg_catalog.name
           AND a.grantee OPERATOR(pg_catalog.=) w.oid
           AND a.privilege_type OPERATOR(pg_catalog.<>) ALL (ARRAY['USAGE', 'SELECT']::pg_catalog.text[])) THEN
        RAISE EXCEPTION 'grid_d1_writer holds more than USAGE, SELECT on a D1 sequence';
    END IF;
END
$$;

-- ---------------------------------------------------------------------------------------------------------
-- The precheck again, over everything the file has made and anything planted meanwhile; then it is dropped.
-- ---------------------------------------------------------------------------------------------------------

SELECT pg_temp.d1_build_precheck(pg_catalog.current_schemas(true), true);
DROP FUNCTION pg_temp.d1_build_precheck(pg_catalog.name[], pg_catalog.bool);
"""

DOWNGRADE = r"""
LOCK TABLE d1_visibility_receipts, d1_edgar_filings, d1_price_bars, d1_snapshots IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM d1_visibility_receipts) OR EXISTS (SELECT 1 FROM d1_edgar_filings)
       OR EXISTS (SELECT 1 FROM d1_price_bars) OR EXISTS (SELECT 1 FROM d1_snapshots) THEN
        RAISE EXCEPTION 'd1 downgrade refused: a D1 store or the receipts table holds rows, and they are evidence';
    END IF;
END
$$;
DROP TABLE d1_visibility_receipts, d1_edgar_filings, d1_price_bars, d1_snapshots;
DROP FUNCTION d1_receipt_fill(), d1_receipt_first_write(), d1_stamp_stored_at(), d1_reject_mutation();
"""


def _run_raw(sql: str) -> None:
    """Run ``sql`` on the migration's own connection and transaction through the driver's cursor, with no
    parameters, so the ``%`` placeholders of its RAISE messages reach PostgreSQL unchanged."""
    if op.get_context().as_sql:
        raise RuntimeError("d1_forward_receipts_20261212 runs online only: its precheck reads the live catalogs")
    cursor = op.get_bind().connection.cursor()
    try:
        cursor.execute(sql)
    finally:
        cursor.close()


def upgrade() -> None:
    _run_raw(DDL)


def downgrade() -> None:
    _run_raw(DOWNGRADE)
