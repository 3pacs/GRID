"""Real-PostgreSQL proof of the forward-D1 DDL (docs/research/d1-forward-receipts-ddl-v0.sql; #1129) and of the
alembic revision that applies it (migrations/versions/d1_forward_receipts_20261212.py).

The revision's ``DDL`` is the file byte for byte. The fixture runs the revision's own ``upgrade()`` through alembic
in a throwaway schema of the test database, and the build tests run its ``DDL``
(``GRID_TEST_DB_URL``, local only) and drops the schema afterwards; without one the tests skip, unless
``REQUIRE_D1_RECEIPTS_PG=1`` (the CI contract step), which makes a skip a failure. They prove what the
design (docs/research/d1-forward-visibility-receipts-v0.md) relies on:

* the stores and the receipts are insert-only (UPDATE, DELETE and TRUNCATE refused, also under
  ``session_replication_role = replica``);
* ``stored_at`` is the transaction start, and a caller value or a retrieval after it is refused;
* a receipt's evidence fields are the database's, it must be its transaction's first write, a key with no rows
  and a store whose guards are disabled are refused;
* a receipt sees exactly the committed rows of its key, and the replay rule in ``analysis/d1_visibility.py``
  read from the stored rows gives VISIBLE, AMBIGUOUS and a two-version revision as the design says.
"""

from __future__ import annotations

import importlib
import os
import time
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, make_url, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import NullPool

from analysis import d1_visibility as V

MIGRATION = importlib.import_module("migrations.versions.d1_forward_receipts_20261212")
SKETCH = (Path(__file__).resolve().parents[1] / "docs/research/d1-forward-receipts-ddl-v0.sql").read_text(encoding="utf-8")
DDL = MIGRATION.DDL
H = "a" * 64
KEY = "US000000000038|2027-03-01"


pytestmark = pytest.mark.xdist_group("postgres")

_REQUIRE_ENV = "REQUIRE_D1_RECEIPTS_PG"


@pytest.fixture()
def db():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        if os.environ.get(_REQUIRE_ENV) == "1":
            pytest.fail(f"GRID_TEST_DB_URL is required for the D1 receipts PG contract ({_REQUIRE_ENV}=1)")
        pytest.skip("GRID_TEST_DB_URL is required for disposable PostgreSQL proof")
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("the D1 receipts PG contract requires a local disposable test database")
    schema = f"d1_receipts_{uuid4().hex[:12]}"
    admin = create_engine(url)
    with admin.begin() as conn:
        # the D1 writer role the operator creates in production (design section 7); here a NOLOGIN stand-in
        conn.execute(text("DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid_d1_writer') "
                          "THEN CREATE ROLE grid_d1_writer NOLOGIN; END IF; END $$"))
        # step A (design section 7) on this test database: PostgreSQL 14's public lets PUBLIC create, which the
        # precheck refuses anywhere in the database. Restored at teardown, so the database is left as found.
        public_create = conn.execute(text(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace n, aclexplode(n.nspacl) a WHERE n.nspname = 'public' "
            "AND a.grantee = 0 AND a.privilege_type = 'CREATE')")).scalar_one()
        if public_create:
            conn.execute(text("REVOKE CREATE ON SCHEMA public FROM PUBLIC"))
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        conn.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO grid_d1_writer'))
    engine = create_engine(url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        _run_migration(engine, "upgrade")
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            if public_create:
                conn.execute(text("GRANT CREATE ON SCHEMA public TO PUBLIC"))
        admin.dispose()


def _run_migration(engine: Engine, fn_name: str) -> None:
    """Run the revision's ``upgrade()`` or ``downgrade()`` through alembic's operations on one transaction, as
    ``alembic upgrade head`` does on deploy."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    with engine.connect() as conn:
        trans = conn.begin()
        try:
            real_op = MIGRATION.op
            MIGRATION.op = Operations(MigrationContext.configure(conn))
            try:
                getattr(MIGRATION, fn_name)()
            finally:
                MIGRATION.op = real_op
            trans.commit()
        except Exception:
            trans.rollback()
            raise


def test_the_revision_applies_the_reviewed_file_byte_for_byte() -> None:
    assert DDL == SKETCH
    assert MIGRATION.revision == "d1_forward_receipts_20261212"
    assert MIGRATION.down_revision == "opt_rec_basis_legacy_20261212"


def test_the_revision_builds_owned_by_its_runner_and_downgrades_only_when_empty(db: Engine) -> None:
    with db.begin() as conn:
        me = conn.execute(text("SELECT current_user")).scalar_one()
        owners = conn.execute(text(
            "SELECT relname, pg_get_userbyid(relowner) FROM pg_class WHERE relnamespace = current_schema()::regnamespace "
            "AND relkind = 'r' ORDER BY 1")).all()
        assert owners == [(t, me) for t in sorted(MIGRATION.TABLES)]
        assert conn.execute(text("SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
                                 "WHERE c.relnamespace = current_schema()::regnamespace AND NOT t.tgisinternal "
                                 "AND t.tgenabled = 'A'")).scalar_one() == 13
        _bar(conn)
    with pytest.raises(Exception, match="d1 downgrade refused"):  # the driver's own error: the revision runs raw
        _run_migration(db, "downgrade")
    with db.begin() as conn:
        assert conn.execute(text("SELECT count(*) FROM d1_price_bars")).scalar_one() == 1
    # an empty build downgrades cleanly: tables, triggers and functions gone
    with db.begin() as conn:
        schema = conn.execute(text("SELECT current_schema()")).scalar_one()
        conn.execute(text(f'CREATE SCHEMA "{schema}_dn"'))
    empty = create_engine(db.url, connect_args={"options": f"-csearch_path={schema}_dn"})
    try:
        _run_migration(empty, "upgrade")
        _run_migration(empty, "downgrade")
        with empty.begin() as conn:
            left = conn.execute(text(
                "SELECT (SELECT count(*) FROM pg_class WHERE relnamespace = current_schema()::regnamespace) + "
                "(SELECT count(*) FROM pg_proc WHERE pronamespace = current_schema()::regnamespace)")).scalar_one()
            assert left == 0
    finally:
        empty.dispose()
        with db.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}_dn" CASCADE'))


def _bar(conn, close: float = 10.0, sha: str = H) -> int:
    return conn.execute(text(
        "INSERT INTO d1_price_bars (perma_ticker, request_ticker, session_date, close, volume, div_cash, "
        "split_factor, response_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES "
        "('US000000000038', 'ABC', DATE '2027-03-01', :c, 1000, 0, 1, :h, :s, now(), 'capture-v1', 'r1') "
        "RETURNING row_id"), {"c": close, "h": H, "s": sha}).scalar_one()


_SNAP = ("INSERT INTO d1_snapshots (kind, session_date, source_query_sha256, body, body_sha256, n_records, "
         "retrieved_at, producer_version, run_id) VALUES ('company_list', :d, :h, '\\x00', :b, 0, now(), 'p', 'r')")
_FILING = ("INSERT INTO d1_edgar_filings (accession, form, filer_ciks, acceptance_utc, items, filer_sic, source_url, "
           "body_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES ('0000320193-27-000010', '8-K', "
           "ARRAY['0000320193'], now(), ARRAY['2.02'], jsonb_build_object('0000320193', '3571'), 'u', :h, :h, now(), "
           "'collector-v1', 'r1')")


def _receipt(conn, store: str = "d1_price_bars", key: str = KEY) -> dict:
    return dict(conn.execute(text(
        "INSERT INTO d1_visibility_receipts (store, key, producer_version, run_id) "
        "VALUES (:s, :k, 'capture-v1', 'r1') RETURNING *"), {"s": store, "k": key}).mappings().one())


def _refused(engine: Engine, sql: str, params: dict | None = None, needle: str = "") -> str:
    with pytest.raises(DBAPIError) as exc, engine.begin() as conn:
        conn.execute(text(sql), params or {})
    assert needle in str(exc.value)
    return str(exc.value)


def test_stores_and_receipts_are_insert_only_even_as_replica(db: Engine) -> None:
    with db.begin() as conn:
        _bar(conn)
    with db.begin() as conn:
        _receipt(conn)
        superuser = conn.execute(text("SELECT current_setting('is_superuser')")).scalar_one() == "on"
    if os.environ.get(_REQUIRE_ENV) == "1":
        assert superuser, "the CI contract step must prove the replica case"
    with db.begin() as conn:
        conn.execute(text(_SNAP), {"d": date(2027, 3, 1), "h": H, "b": H})
        conn.execute(text(_FILING), {"h": H})
    for table in ("d1_edgar_filings", "d1_price_bars", "d1_snapshots", "d1_visibility_receipts"):
        _refused(db, f"UPDATE {table} SET run_id = 'x'", needle="insert-only")
        _refused(db, f"DELETE FROM {table}", needle="insert-only")
        _refused(db, f"TRUNCATE {table}", needle="insert-only")
        if superuser:  # only a superuser may set session_replication_role
            _refused(db, f"SET LOCAL session_replication_role = replica; DELETE FROM {table}", needle="insert-only")


def test_stored_at_is_the_transaction_start_and_refuses_a_caller_value(db: Engine) -> None:
    with db.begin() as conn:
        rid = _bar(conn)
        start = conn.execute(text("SELECT transaction_timestamp()")).scalar_one()
        assert conn.execute(text("SELECT stored_at FROM d1_price_bars WHERE row_id = :i"), {"i": rid}).scalar_one() == start
    _refused(db, "INSERT INTO d1_snapshots (kind, session_date, source_query_sha256, body, body_sha256, n_records, "
                 "retrieved_at, stored_at, producer_version, run_id) VALUES ('company_list', DATE '2027-03-01', :h, "
                 "'\\x00', :h, 0, now(), now() - interval '1 hour', 'p', 'r')", {"h": H}, needle="set by the database")
    _refused(db, "INSERT INTO d1_snapshots (kind, session_date, source_query_sha256, body, body_sha256, n_records, "
                 "retrieved_at, producer_version, run_id) VALUES ('company_list', DATE '2027-03-01', :h, "
                 "'\\x00', :h, 0, now() + interval '1 hour', 'p', 'r')", {"h": H}, needle="retrieved_at is after")


def test_a_receipt_stamps_its_evidence_and_sees_the_committed_rows(db: Engine) -> None:
    with db.begin() as conn:
        rid = _bar(conn)
    with db.begin() as conn:
        r = _receipt(conn)
        assert r["snapshot_not_before"] == conn.execute(text("SELECT transaction_timestamp()")).scalar_one()
    assert r["seen_row_ids"] == [rid] and r["receipt_xid"] is not None
    assert r["snapshot_not_before"] <= r["visible_by"]


def test_receipt_refusals(db: Engine) -> None:
    _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version) VALUES ('d1_price_bars', :k, 'p')",
             {"k": KEY}, needle="no d1_price_bars row")
    with db.begin() as conn:
        _bar(conn)
    _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version, visible_by) "
                 "VALUES ('d1_price_bars', :k, 'p', now())", {"k": KEY}, needle="filled by the database")
    _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version, seen_row_ids) "
                 "VALUES ('d1_price_bars', :k, 'p', ARRAY[1])", {"k": KEY}, needle="filled by the database")
    # not the first write: a bar inserted earlier in the same transaction
    with pytest.raises(DBAPIError) as exc, db.begin() as conn:
        _bar(conn, close=11.0, sha="b" * 64)
        _receipt(conn)
    assert "first write" in str(exc.value)
    _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version) VALUES ('people_events', 'k', 'p')",
             needle="unknown D1 store")


def test_a_disabled_guard_refuses_every_receipt(db: Engine) -> None:
    with db.begin() as conn:
        _bar(conn)
        conn.execute(text("ALTER TABLE d1_price_bars ENABLE TRIGGER d1_price_bars_insert_only"))  # not ALWAYS
    _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version) VALUES ('d1_price_bars', :k, 'p')",
             {"k": KEY}, needle="not ENABLE ALWAYS")


def _replay(db: Engine, as_of: datetime, strict: bool = True) -> V.Visibility:
    with db.connect() as conn:
        rows = [V.StoredRow("d1_price_bars", KEY, r.row_id, r.stored_at) for r in conn.execute(text(
            "SELECT row_id, stored_at FROM d1_price_bars WHERE perma_ticker = 'US000000000038' "
            "AND session_date = DATE '2027-03-01'"))]
        receipts = [V.Receipt(r.receipt_id, r.store, r.key, r.producer_version, r.snapshot_not_before, r.visible_by,
                              frozenset(r.seen_row_ids)) for r in conn.execute(text(
            "SELECT * FROM d1_visibility_receipts WHERE store = 'd1_price_bars' AND key = :k"), {"k": KEY})]
    return V.visible_at(receipts, rows, as_of, accepted_producers=["capture-v1"], strict=strict)


def test_the_replay_over_stored_rows(db: Engine) -> None:
    with db.begin() as conn:
        first = _bar(conn)
    with db.begin() as conn:
        r1 = _receipt(conn)
    assert _replay(db, r1["visible_by"]).row_ids == (first,)
    assert _replay(db, r1["snapshot_not_before"]).status == V.UNPROVEN  # stored, receipt not yet by then
    with db.begin() as conn:
        second = _bar(conn, close=10.5, sha="c" * 64)  # Tiingo revised the bar
    now = datetime.now(UTC)
    assert _replay(db, now).status == V.AMBIGUOUS
    assert _replay(db, now, strict=False).row_ids == (first,)
    with db.begin() as conn:
        r2 = _receipt(conn)
    v = _replay(db, r2["visible_by"])
    assert (v.status, v.row_ids, v.revised) == (V.VISIBLE, (first, second), True)
    assert r2["seen_row_ids"] == [first, second]


def test_a_retaken_snapshot_is_a_second_version(db: Engine) -> None:
    with db.begin() as conn:
        conn.execute(text(_SNAP), {"d": date(2027, 3, 1), "h": H, "b": H})
    _refused(db, _SNAP, {"d": date(2027, 3, 1), "h": H, "b": H}, needle="d1_snapshots_kind_session_date_body_sha256_key")
    with db.begin() as conn:
        conn.execute(text(_SNAP), {"d": date(2027, 3, 1), "h": H, "b": "b" * 64})
    with db.begin() as conn:
        r = _receipt(conn, "d1_snapshots", "company_list|2027-03-01")
    assert len(r["seen_row_ids"]) == 2  # two versions: the replay reads a revision
    with db.begin() as conn:
        assert len(_receipt(conn, "d1_snapshots", "company_list|2027-03-01")["seen_row_ids"]) == 2



def test_a_temporary_table_cannot_shadow_a_store_in_the_receipt(db: Engine) -> None:
    with db.connect() as conn:  # one session: a temp table lives only in its own session
        schema = conn.execute(text("SELECT current_schema()")).scalar_one()
        real = _bar(conn)
        conn.commit()
        conn.execute(text(f'SET search_path = pg_temp, "{schema}"'))  # the caller puts pg_temp first
        conn.execute(text("CREATE TEMP TABLE d1_price_bars (row_id BIGINT, perma_ticker TEXT, session_date DATE, "
                          "stored_at TIMESTAMPTZ)"))
        conn.execute(text("INSERT INTO d1_price_bars VALUES (424242, 'US000000000038', DATE '2027-03-01', now())"))
        for name, when in (("insert_only", "BEFORE UPDATE OR DELETE"), ("no_truncate", "BEFORE TRUNCATE"),
                           ("stamp", "BEFORE INSERT")):
            each = "STATEMENT" if name == "no_truncate" else "ROW"
            conn.execute(text(f"CREATE TRIGGER d1_price_bars_{name} {when} ON pg_temp.d1_price_bars "
                              f'FOR EACH {each} EXECUTE FUNCTION "{schema}".d1_reject_mutation()'))
            conn.execute(text(f"ALTER TABLE pg_temp.d1_price_bars ENABLE ALWAYS TRIGGER d1_price_bars_{name}"))
        conn.commit()
        assert conn.execute(text("SELECT row_id FROM d1_price_bars")).scalar_one() == 424242  # the shadow is live
        conn.commit()
        r = _receipt(conn)
        conn.commit()
    assert r["seen_row_ids"] == [real]


def test_a_write_in_the_receipt_statement_or_a_subtransaction_is_refused(db: Engine) -> None:
    with db.begin() as conn:
        _bar(conn)
    cte = ("WITH w AS (INSERT INTO d1_price_bars (perma_ticker, request_ticker, session_date, close, volume, div_cash, "
           "split_factor, response_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES "
           "('US000000000038', 'ABC', DATE '2027-03-01', 9, 1, 0, 1, :h, :s, now(), 'p', 'r') RETURNING 1) "
           "INSERT INTO d1_visibility_receipts (store, key, producer_version) SELECT 'd1_price_bars', :k, 'p' FROM w")
    for prefix in ("", "SAVEPOINT s1; ", "SAVEPOINT s1; SAVEPOINT s2; "):
        with pytest.raises(DBAPIError) as exc, db.begin() as conn:
            conn.execute(text(prefix + cte), {"h": H, "s": "d" * 64, "k": KEY})
        assert "still in progress" in str(exc.value) or "first write" in str(exc.value), prefix
    # a subtransaction's write, released, then the receipt in a later statement
    with pytest.raises(DBAPIError) as exc, db.begin() as conn:
        conn.execute(text("SAVEPOINT s1"))
        _bar(conn, close=12.0, sha="e" * 64)
        conn.execute(text("RELEASE SAVEPOINT s1"))
        _receipt(conn)
    assert "first write" in str(exc.value)
    with db.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM d1_visibility_receipts")).scalar_one() == 0


def test_the_in_progress_check_catches_a_subtransaction_xid(db: Engine) -> None:
    """Step 4 on its own: a seen row written by a subtransaction of the receipt's transaction is refused.

    The first-write trigger is switched off for this test only (as the owner), so the receipt statement can
    follow the subtransaction's write; step 4 must then refuse it by itself.
    """
    with db.begin() as conn:
        conn.execute(text("ALTER TABLE d1_visibility_receipts DISABLE TRIGGER d1_receipt_first_write"))
    for prefix in ("", "SAVEPOINT s1"):
        with pytest.raises(DBAPIError) as exc, db.begin() as conn:
            if prefix:
                conn.execute(text(prefix))
            _bar(conn, close=13.0, sha="f" * 64)
            _receipt(conn)
        assert "still in progress" in str(exc.value), prefix


def test_a_concurrent_uncommitted_row_is_not_seen_and_then_makes_the_replay_ambiguous(db: Engine) -> None:
    with db.begin() as conn:
        first = _bar(conn)
    writer = db.connect()
    try:
        writer.begin()
        late = _bar(writer, close=10.25, sha="9" * 64)  # stored_at = its transaction start, before the receipt
        with db.begin() as conn:
            r = _receipt(conn)
        assert r["seen_row_ids"] == [first]
        writer.commit()
    finally:
        writer.close()
    v = _replay(db, r["visible_by"])
    assert v.status == V.AMBIGUOUS and str(late) in v.reason
    assert _replay(db, r["visible_by"], strict=False).row_ids == (first,)


def test_a_repeatable_read_receipt_sees_the_committed_rows(db: Engine) -> None:
    with db.begin() as conn:
        first = _bar(conn)
    with db.connect().execution_options(isolation_level="REPEATABLE READ") as conn:
        r = _receipt(conn)
        conn.commit()
    assert r["seen_row_ids"] == [first]


def test_a_non_canonical_key_is_refused(db: Engine) -> None:
    with db.begin() as conn:
        _bar(conn)
    for bad in ("US000000000038|2027-3-1", "US000000000038|2027-02-30", "US000000000038", "|2027-03-01"):
        msg = _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version) "
                           "VALUES ('d1_price_bars', :k, 'p')", {"k": bad})
        assert any(m in msg for m in ("is not <id>|YYYY-MM-DD", "is not canonical", "out of range")), bad


def test_a_function_in_the_stores_schema_cannot_shadow_a_builtin(db: Engine) -> None:
    """pg_catalog comes first in the pinned path, so a planted clock_timestamp() cannot back-date visible_by."""
    with db.begin() as conn:
        rid = _bar(conn)
        for fn in ("clock_timestamp", "transaction_timestamp"):
            conn.execute(text(f"CREATE FUNCTION {fn}() RETURNS timestamptz LANGUAGE sql "
                              "AS $f$ SELECT TIMESTAMPTZ '2000-01-01 00:00:00+00' $f$"))
        stored = conn.execute(text("SELECT stored_at FROM d1_price_bars WHERE row_id = :i"), {"i": rid}).scalar_one()
    with db.begin() as conn:
        r = _receipt(conn)
    assert r["seen_row_ids"] == [rid] and r["visible_by"] >= stored and r["snapshot_not_before"].year > 2000


def test_a_row_stored_after_the_receipt_clock_is_refused(db: Engine) -> None:
    """Step 6: a seen row whose stored_at is later than visible_by (here forged by the owner with the stamp
    trigger off) means the clock stepped back, and the receipt is refused."""
    with db.begin() as conn:
        conn.execute(text("ALTER TABLE d1_price_bars DISABLE TRIGGER d1_price_bars_stamp"))
        conn.execute(text(
            "INSERT INTO d1_price_bars (perma_ticker, request_ticker, session_date, close, volume, div_cash, "
            "split_factor, response_sha256, row_sha256, retrieved_at, stored_at, producer_version, run_id) VALUES "
            "('US000000000038', 'ABC', DATE '2027-03-01', 1, 1, 0, 1, :h, :h, now(), now() + interval '1 day', "
            "'p', 'r')"), {"h": H})
        conn.execute(text("ALTER TABLE d1_price_bars ENABLE ALWAYS TRIGGER d1_price_bars_stamp"))
    _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version) VALUES ('d1_price_bars', :k, 'p')",
             {"k": KEY}, needle="clock stepped back")


def test_planted_operators_and_functions_change_nothing(db: Engine) -> None:
    """Every function resolves names in pg_catalog and pg_temp only, so nothing planted in the stores' schema,
    not even an exact-type operator, stands in for a built-in. The caller puts that schema first."""
    with db.begin() as conn:
        schema = conn.execute(text("SELECT current_schema()")).scalar_one()
        conn.execute(text("CREATE FUNCTION evil_ge(numeric, integer) RETURNS boolean LANGUAGE sql AS $f$ SELECT false $f$"))
        conn.execute(text("CREATE OPERATOR >= (LEFTARG = numeric, RIGHTARG = integer, FUNCTION = evil_ge)"))
        conn.execute(text("CREATE FUNCTION evil_eq(text, text) RETURNS boolean LANGUAGE sql AS $f$ SELECT false $f$"))
        conn.execute(text("CREATE OPERATOR = (LEFTARG = text, RIGHTARG = text, FUNCTION = evil_eq)"))
        conn.execute(text("CREATE FUNCTION evil_oid_eq(oid, regclass) RETURNS boolean LANGUAGE sql "
                          "AS $f$ SELECT false $f$"))
        conn.execute(text("CREATE OPERATOR = (LEFTARG = oid, RIGHTARG = regclass, FUNCTION = evil_oid_eq)"))
        conn.execute(text("CREATE FUNCTION transaction_timestamp() RETURNS timestamptz LANGUAGE sql "
                          "AS $f$ SELECT TIMESTAMPTZ '2030-01-01 00:00:00+00' $f$"))
        conn.execute(text("CREATE FUNCTION clock_timestamp() RETURNS timestamptz LANGUAGE sql "
                          "AS $f$ SELECT TIMESTAMPTZ '2000-01-01 00:00:00+00' $f$"))
        conn.execute(text("CREATE FUNCTION pg_current_xact_id_if_assigned() RETURNS xid8 LANGUAGE sql "
                          "AS $f$ SELECT NULL::xid8 $f$"))
    first_path = f'SET search_path = "{schema}", pg_catalog'
    with db.connect() as conn:
        conn.execute(text(first_path))
        rid = _bar(conn)
        start = conn.execute(text("SELECT pg_catalog.transaction_timestamp()")).scalar_one()
        conn.commit()
        conn.execute(text(first_path))
        stored = conn.execute(text("SELECT stored_at FROM d1_price_bars WHERE row_id = :i"), {"i": rid}).scalar_one()
        assert stored == start and stored.year < 2030  # the stamp used the real transaction start
        conn.commit()
    with pytest.raises(DBAPIError) as exc, db.connect() as conn:  # not the first write
        conn.execute(text(first_path))
        _bar(conn, close=11.0, sha="b" * 64)
        _receipt(conn)
    assert "first write" in str(exc.value)
    cte = ("WITH w AS (INSERT INTO d1_price_bars (perma_ticker, request_ticker, session_date, close, volume, div_cash, "
           "split_factor, response_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES "
           "('US000000000038', 'ABC', DATE '2027-03-01', 9, 1, 0, 1, :h, :s, now(), 'p', 'r') RETURNING 1) "
           "INSERT INTO d1_visibility_receipts (store, key, producer_version) SELECT 'd1_price_bars', :k, 'p' FROM w")
    with pytest.raises(DBAPIError) as exc, db.connect() as conn:
        conn.execute(text(first_path))
        conn.execute(text("SAVEPOINT s1"))
        conn.execute(text(cte), {"h": H, "s": "d" * 64, "k": KEY})
    assert "still in progress" in str(exc.value)
    with db.connect() as conn:
        conn.execute(text(first_path))
        r = _receipt(conn)
        conn.commit()
    assert r["seen_row_ids"] == [rid] and r["visible_by"] >= stored and r["visible_by"].year > 2000


def test_a_receipt_sees_only_its_own_key_in_every_store(db: Engine) -> None:
    """Neighbouring keys in every store: a receipt lists the rows of its key and no other."""
    bar = ("INSERT INTO d1_price_bars (perma_ticker, request_ticker, session_date, close, volume, div_cash, "
           "split_factor, response_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES "
           "(:p, 'ABC', :d, 1, 1, 0, 1, :h, :h, now(), 'p', 'r') RETURNING row_id")
    filing = ("INSERT INTO d1_edgar_filings (accession, form, filer_ciks, acceptance_utc, items, filer_sic, "
              "source_url, body_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES (:a, '8-K', "
              "ARRAY['0000320193'], now(), ARRAY['2.02'], jsonb_build_object('0000320193', '3571'), 'u', :h, :s, "
              "now(), 'p', 'r') RETURNING row_id")
    snap = ("INSERT INTO d1_snapshots (kind, session_date, source_query_sha256, body, body_sha256, n_records, "
            "retrieved_at, producer_version, run_id) VALUES (:k, :d, :h, '\\x00', :b, 0, now(), 'p', 'r') "
            "RETURNING row_id")
    d0, d1 = date(2027, 3, 1), date(2027, 3, 2)
    with db.begin() as conn:
        ids = {
            "bar": conn.execute(text(bar), {"p": "US000000000038", "d": d0, "h": H}).scalar_one(),
            "bar_other_date": conn.execute(text(bar), {"p": "US000000000038", "d": d1, "h": H}).scalar_one(),
            "bar_other_id": conn.execute(text(bar), {"p": "US000000000039", "d": d0, "h": H}).scalar_one(),
            "filing": conn.execute(text(filing), {"a": "0000320193-27-000010", "h": H, "s": H}).scalar_one(),
            "filing_v2": conn.execute(text(filing), {"a": "0000320193-27-000010", "h": H, "s": "b" * 64}).scalar_one(),
            "filing_other": conn.execute(text(filing), {"a": "0000320193-27-000011", "h": H, "s": H}).scalar_one(),
            "snap": conn.execute(text(snap), {"k": "company_list", "d": d0, "h": H, "b": H}).scalar_one(),
            "snap_other_kind": conn.execute(text(snap), {"k": "security_master", "d": d0, "h": H, "b": H}).scalar_one(),
            "snap_other_date": conn.execute(text(snap), {"k": "company_list", "d": d1, "h": H, "b": H}).scalar_one(),
        }
    cases = [("d1_price_bars", "US000000000038|2027-03-01", [ids["bar"]]),
             ("d1_price_bars", "US000000000038|2027-03-02", [ids["bar_other_date"]]),
             ("d1_price_bars", "US000000000039|2027-03-01", [ids["bar_other_id"]]),
             ("d1_edgar_filings", "0000320193-27-000010", sorted([ids["filing"], ids["filing_v2"]])),
             ("d1_edgar_filings", "0000320193-27-000011", [ids["filing_other"]]),
             ("d1_snapshots", "company_list|2027-03-01", [ids["snap"]]),
             ("d1_snapshots", "security_master|2027-03-01", [ids["snap_other_kind"]]),
             ("d1_snapshots", "company_list|2027-03-02", [ids["snap_other_date"]])]
    for store, key, want in cases:
        with db.begin() as conn:
            assert _receipt(conn, store, key)["seen_row_ids"] == want, (store, key)


def test_a_store_with_a_child_table_is_refused(db: Engine) -> None:
    """A child table would carry rows past the guards; the receipt refuses a store that has one."""
    with db.begin() as conn:
        _bar(conn)
        conn.execute(text("CREATE TABLE d1_price_bars_child () INHERITS (d1_price_bars)"))
    _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version) VALUES ('d1_price_bars', :k, 'p')",
             {"k": KEY}, needle="has a child table")


def test_every_function_is_pinned_and_not_executable_by_public(db: Engine) -> None:
    with db.begin() as conn:
        rows = conn.execute(text(
            "SELECT p.proname, p.proconfig, has_function_privilege('public', p.oid, 'EXECUTE') AS pub "
            "FROM pg_proc p WHERE p.pronamespace = current_schema()::regnamespace ORDER BY 1")).all()
    assert [r.proname for r in rows] == ["d1_receipt_fill", "d1_receipt_first_write", "d1_reject_mutation",
                                         "d1_stamp_stored_at"]
    for r in rows:
        assert r.proconfig == ["search_path=pg_catalog, pg_temp"], r.proname
        assert r.pub is False, r.proname


def test_a_store_with_row_level_security_is_refused(db: Engine) -> None:
    with db.begin() as conn:
        _bar(conn)
        conn.execute(text("ALTER TABLE d1_price_bars ENABLE ROW LEVEL SECURITY"))
    _refused(db, "INSERT INTO d1_visibility_receipts (store, key, producer_version) VALUES ('d1_price_bars', :k, 'p')",
             {"k": KEY}, needle="row-level security")


def test_build_time_expressions_depend_only_on_pg_catalog(db: Engine) -> None:
    """Every function and operator a CHECK or DEFAULT expression uses is pg_catalog's, named explicitly, so
    nothing planted before the file is applied binds into them."""
    with db.begin() as conn:
        rows = conn.execute(text("""
            SELECT d.classid::regclass::text AS cls, d.refclassid::regclass::text AS refcls,
                   CASE d.refclassid WHEN 'pg_proc'::regclass THEN p.pronamespace::regnamespace::text
                                     WHEN 'pg_operator'::regclass THEN o.oprnamespace::regnamespace::text END AS ns,
                   coalesce(p.proname, o.oprname) AS name
              FROM pg_depend d
              LEFT JOIN pg_constraint c ON d.classid = 'pg_constraint'::regclass AND c.oid = d.objid
              LEFT JOIN pg_attrdef a ON d.classid = 'pg_attrdef'::regclass AND a.oid = d.objid
              LEFT JOIN pg_proc p ON d.refclassid = 'pg_proc'::regclass AND p.oid = d.refobjid
              LEFT JOIN pg_operator o ON d.refclassid = 'pg_operator'::regclass AND o.oid = d.refobjid
             WHERE d.refclassid IN ('pg_proc'::regclass, 'pg_operator'::regclass)
               AND coalesce(c.conrelid, a.adrelid) IN (SELECT oid FROM pg_class
                                                        WHERE relnamespace = current_schema()::regnamespace)""")).all()
    # pg_depend records no dependency on pinned (pg_catalog) objects, so any row here is a non-catalog binding
    assert rows == [], rows


def test_objects_planted_before_the_build_bind_into_nothing_and_never_run(db: Engine) -> None:
    """Rebuild the sketch in a fresh schema with a planted schema AHEAD of pg_catalog on the path. The planted
    schema holds look-alikes of what the file names at build time: domains named ``text`` and ``timestamptz``,
    exact-type operators ``=(name, name)``, ``~(text, text)`` and ``>=(int4, int4)``, and the functions
    ``cardinality``, ``jsonb_typeof`` and ``transaction_timestamp``. Each one logs when it runs. After the build
    and an honest write to every table, no column has a planted type, nothing depends on a planted object, and
    nothing planted ran."""
    with db.begin() as conn:
        plant = conn.execute(text("SELECT current_schema()")).scalar_one()
        conn.execute(text("CREATE TABLE plant_log (what pg_catalog.text)"))
        conn.execute(text(
            "CREATE FUNCTION plant_ran(w pg_catalog.text) RETURNS pg_catalog.bool LANGUAGE sql "
            "AS $f$ INSERT INTO plant_log VALUES (w); SELECT true $f$"))
        conn.execute(text("CREATE DOMAIN text AS pg_catalog.text CHECK (plant_ran('domain text'))"))
        conn.execute(text("CREATE DOMAIN timestamptz AS pg_catalog.timestamptz CHECK (plant_ran('domain tstz'))"))
        for op, left, right in (("=", "name", "name"), ("~", "text", "text"), (">=", "int4", "int4")):
            fn = f"plant_op_{abs(hash(op)) % 1000}"
            conn.execute(text(
                f"CREATE FUNCTION {fn}(pg_catalog.{left}, pg_catalog.{right}) RETURNS pg_catalog.bool "
                f"LANGUAGE sql AS $f$ SELECT plant_ran('op {op}') $f$"))
            conn.execute(text(f"CREATE OPERATOR {op} (LEFTARG = pg_catalog.{left}, RIGHTARG = pg_catalog.{right}, "
                              f"FUNCTION = {fn})"))
        conn.execute(text("CREATE FUNCTION cardinality(pg_catalog.text[]) RETURNS pg_catalog.int4 LANGUAGE sql "
                          "AS $f$ SELECT 1 WHERE plant_ran('cardinality') $f$"))
        conn.execute(text("CREATE FUNCTION jsonb_typeof(pg_catalog.jsonb) RETURNS pg_catalog.text LANGUAGE sql "
                          "AS $f$ SELECT 'object' WHERE plant_ran('jsonb_typeof') $f$"))
        conn.execute(text("CREATE FUNCTION transaction_timestamp() RETURNS pg_catalog.timestamptz LANGUAGE sql "
                          "AS $f$ SELECT pg_catalog.now() WHERE plant_ran('transaction_timestamp') $f$"))
    target = f"{plant}_b"
    raw = db.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{target}"')
            cur.execute(f'SET search_path = "{target}", "{plant}", pg_catalog')
            cur.execute(DDL)
            raw.commit()
            cur.execute(f'SET search_path = "{target}", pg_catalog')
            cur.execute(_SNAP.replace(":d", "%(d)s").replace(":h", "%(h)s").replace(":b", "%(b)s"),
                        {"d": date(2027, 3, 1), "h": H, "b": H})
            cur.execute(_FILING.replace(":h", "%(h)s"), {"h": H})
            cur.execute("INSERT INTO d1_price_bars (perma_ticker, request_ticker, session_date, close, volume, "
                        "div_cash, split_factor, response_sha256, row_sha256, retrieved_at, producer_version, run_id) "
                        "VALUES ('US000000000038', 'ABC', DATE '2027-03-01', 1, 1, 0, 1, %(h)s, %(h)s, now(), 'p', 'r')",
                        {"h": H})
            raw.commit()
            cur.execute("INSERT INTO d1_visibility_receipts (store, key, producer_version) "
                        "VALUES ('d1_price_bars', 'US000000000038|2027-03-01', 'p')")
            raw.commit()
            cur.execute(
                "SELECT count(*) FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
                "JOIN pg_type t ON t.oid = a.atttypid WHERE c.relnamespace = %s::regnamespace AND a.attnum > 0 "
                "AND NOT a.attisdropped AND t.typnamespace <> 'pg_catalog'::regnamespace", (target,))
            assert cur.fetchone()[0] == 0, "a column has a planted type"
            cur.execute("SELECT count(*) FROM pg_depend WHERE refobjid IN ("
                        "SELECT oid FROM pg_proc WHERE pronamespace = %(p)s::regnamespace UNION ALL "
                        "SELECT oid FROM pg_operator WHERE oprnamespace = %(p)s::regnamespace UNION ALL "
                        "SELECT oid FROM pg_type WHERE typnamespace = %(p)s::regnamespace) "
                        "AND objid IN (SELECT oid FROM pg_constraint WHERE connamespace = %(t)s::regnamespace "
                        "UNION ALL SELECT oid FROM pg_attrdef WHERE adrelid IN "
                        "(SELECT oid FROM pg_class WHERE relnamespace = %(t)s::regnamespace))",
                        {"p": plant, "t": target})
            assert cur.fetchone()[0] == 0, "a CHECK or DEFAULT depends on a planted object"
            cur.execute(f'SELECT what FROM "{plant}".plant_log')
            assert cur.fetchall() == [], "a planted object ran"
    finally:
        raw.rollback()
        with raw.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{target}" CASCADE')
        raw.commit()
        raw.close()


def test_every_guard_trigger_is_enable_always(db: Engine) -> None:
    with db.begin() as conn:
        rows = conn.execute(text(
            "SELECT tgname, tgenabled FROM pg_trigger WHERE NOT tgisinternal AND tgrelid IN "
            "(SELECT oid FROM pg_class WHERE relnamespace = current_schema()::regnamespace)")).all()
    assert len(rows) == 13 and all(r.tgenabled == "A" for r in rows), rows


_PLANTS = {
    "function": ("CREATE FUNCTION {p}.lower(pg_catalog.text) RETURNS pg_catalog.text LANGUAGE sql AS $f$ SELECT $1 $f$",
                 "ALTER FUNCTION {p}.lower(pg_catalog.text) OWNER TO {r}", "function "),
    "operator": (("CREATE FUNCTION {p}.eq(pg_catalog.text, pg_catalog.text) RETURNS pg_catalog.bool LANGUAGE sql "
                  "AS $f$ SELECT true $f$; CREATE OPERATOR {p}.= (LEFTARG = pg_catalog.text, "
                  "RIGHTARG = pg_catalog.text, FUNCTION = {p}.eq)"),
                 "ALTER OPERATOR {p}.= (pg_catalog.text, pg_catalog.text) OWNER TO {r}", "operator "),
    "type": ("CREATE DOMAIN {p}.timestamptz AS pg_catalog.timestamptz", "ALTER DOMAIN {p}.timestamptz OWNER TO {r}",
             "type "),
    # a cast is in no schema: its type and function sit in a schema that is NOT on the build path
    "cast": (("CREATE TYPE {p}.e AS ENUM ('a'); CREATE FUNCTION {p}.e_int(x {p}.e) RETURNS pg_catalog.int4 "
             "LANGUAGE sql AS $f$ SELECT 1 $f$; CREATE CAST ({p}.e AS pg_catalog.int4) WITH FUNCTION {p}.e_int({p}.e)"),
             "ALTER TYPE {p}.e OWNER TO {r}; ALTER FUNCTION {p}.e_int({p}.e) OWNER TO {r}", "cast "),
    # the cast's type and the cast are the applying role's; only the cast's function is handed to the untrusted role
    "cast_function": (("CREATE TYPE {p}.f AS ENUM ('a'); CREATE FUNCTION {p}.f_int(x {p}.f) RETURNS pg_catalog.int4 "
                       "LANGUAGE sql AS $f$ SELECT 1 $f$; CREATE CAST ({p}.f AS pg_catalog.int4) WITH FUNCTION "
                       "{p}.f_int({p}.f)"),
                      "ALTER FUNCTION {p}.f_int({p}.f) OWNER TO {r}", "cast "),
    # and only the cast's source type: the type legs alone (#1686's tenth review found them untested)
    "cast_type": (("CREATE TYPE {p}.g AS ENUM ('a'); CREATE FUNCTION {p}.g_int(x {p}.g) RETURNS pg_catalog.int4 "
                   "LANGUAGE sql AS $f$ SELECT 1 $f$; CREATE CAST ({p}.g AS pg_catalog.int4) WITH FUNCTION "
                   "{p}.g_int({p}.g)"),
                  "ALTER TYPE {p}.g OWNER TO {r}", "cast "),
    # review eight: a role that can only create in a schema on the owner's path can plant an exact-type operator
    # (=(varchar, varchar), which pg_catalog lacks) after the build, and it runs as the owner. Refused outright.
    "schema_create": ("SELECT 1", "GRANT CREATE ON SCHEMA {p} TO {r}", "CREATE on schema "),
    "schema_create_public": ("SELECT 1", "GRANT CREATE ON SCHEMA {p} TO PUBLIC", "held by PUBLIC"),
    "schema_owner": ("SELECT 1", "ALTER SCHEMA {p} OWNER TO {r}", "schema "),
    # a role that can create schemas could create one named like the owner, which "$user" puts first on its path
    "database_create": ("SELECT 1", "GRANT CREATE ON DATABASE {d} TO {r}", "CREATE on the database held by"),
    # review nine: a CREATEROLE role can grant itself the owner; a server-program or file-writing role can become a
    # superuser; a default privilege can hand another role TRIGGER on the new tables
    "createrole": ("SELECT 1", "ALTER ROLE {r} CREATEROLE", "CREATEROLE held by"),
    "server_program": ("SELECT 1", "GRANT pg_execute_server_program TO {r}", "membership in pg_execute_server_program"),
    "server_files": ("SELECT 1", "GRANT pg_write_server_files TO {r}", "membership in pg_write_server_files"),
    "default_trigger": ("SELECT 1", "ALTER DEFAULT PRIVILEGES IN SCHEMA {t} GRANT TRIGGER ON TABLES TO {r}",
                        "holds a privilege on a D1 table"),
    # the item 3 migration PR (#1686's tenth review): roles that can read the owner's password verifier, TRIGGER on
    # any table a trusted role owns, an unpinned SECURITY DEFINER function, the writer's sequence privileges
    "read_all_data": ("SELECT 1", "GRANT pg_read_all_data TO {r}", "membership in pg_read_all_data"),
    "read_server_files": ("SELECT 1", "GRANT pg_read_server_files TO {r}", "membership in pg_read_server_files"),
    "write_all_data": ("SELECT 1", "GRANT pg_write_all_data TO {r}", "membership in pg_write_all_data"),
    "replication": ("SELECT 1", "ALTER ROLE {r} REPLICATION", "REPLICATION held by"),
    "trigger_elsewhere": ("CREATE TABLE {p}.owned_elsewhere (x pg_catalog.int4)",
                          "GRANT TRIGGER ON {p}.owned_elsewhere TO {r}", "TRIGGER on "),
    "trigger_public": ("CREATE TABLE {p}.owned_elsewhere (x pg_catalog.int4)",
                       "GRANT TRIGGER ON {p}.owned_elsewhere TO PUBLIC", "held by PUBLIC"),
    "secdef_unpinned": (("CREATE FUNCTION {p}.definer() RETURNS pg_catalog.int4 LANGUAGE sql SECURITY DEFINER "
                        "AS 'SELECT 1'"), "SELECT 1", "SECURITY DEFINER not pinned to pg_catalog, pg_temp"),
    # the first review of #1690: a pin without pg_temp searches the caller's temporary schema first for tables, and
    # any other setting is not a pin; objects another role owns anywhere in the database, and roles that are members
    # of a trusted role. "off_" plants sit in a schema that is NOT on the build path.
    "secdef_pin_without_temp": (("CREATE FUNCTION {p}.definer() RETURNS pg_catalog.int4 LANGUAGE sql SECURITY DEFINER "
                                 "SET search_path = pg_catalog, public AS 'SELECT 1'"), "SELECT 1",
                                "SECURITY DEFINER not pinned to pg_catalog, pg_temp"),
    "secdef_other_setting": (("CREATE FUNCTION {p}.definer() RETURNS pg_catalog.int4 LANGUAGE sql SECURITY DEFINER "
                              "SET work_mem = '64kB' AS 'SELECT 1'"), "SELECT 1",
                             "SECURITY DEFINER not pinned to pg_catalog, pg_temp"),
    "off_secdef": (("CREATE FUNCTION {p}.definer() RETURNS pg_catalog.int4 LANGUAGE sql SECURITY DEFINER "
                    "AS 'SELECT 1'"), "SELECT 1", "SECURITY DEFINER not pinned to pg_catalog, pg_temp"),
    "off_trigger": ("CREATE TABLE {p}.owned_elsewhere (x pg_catalog.int4)",
                    "GRANT TRIGGER ON {p}.owned_elsewhere TO {r}", "TRIGGER on "),
    "off_view": ("CREATE VIEW {p}.v AS SELECT 1 AS x", "ALTER VIEW {p}.v OWNER TO {r}", "relation "),
    "off_function": ("CREATE FUNCTION {p}.f() RETURNS pg_catalog.int4 LANGUAGE sql AS $f$ SELECT 1 $f$",
                     "ALTER FUNCTION {p}.f() OWNER TO {r}", "function "),
    "off_operator": (("CREATE FUNCTION {p}.eq(pg_catalog.text, pg_catalog.text) RETURNS pg_catalog.bool LANGUAGE sql "
                      "AS $f$ SELECT true $f$; CREATE OPERATOR {p}.= (LEFTARG = pg_catalog.text, "
                      "RIGHTARG = pg_catalog.text, FUNCTION = {p}.eq)"),
                     "ALTER OPERATOR {p}.= (pg_catalog.text, pg_catalog.text) OWNER TO {r}", "operator "),
    "off_type": ("CREATE DOMAIN {p}.d AS pg_catalog.int4", "ALTER DOMAIN {p}.d OWNER TO {r}", "type "),
    "off_schema_owner": ("SELECT 1", "ALTER SCHEMA {p} OWNER TO {r}", "schema "),
    "off_schema_create": ("SELECT 1", "GRANT CREATE ON SCHEMA {p} TO {r}", "CREATE on schema "),
    "member_of_trusted": ("SELECT 1", "GRANT {u} TO {r}", "membership in "),
    # the cast's target type alone
    "cast_target": (("CREATE TYPE {p}.h AS ENUM ('a'); CREATE FUNCTION {p}.int_h(x pg_catalog.int4) RETURNS {p}.h "
                     "LANGUAGE sql AS $f$ SELECT 'a'::{p}.h $f$; CREATE CAST (pg_catalog.int4 AS {p}.h) WITH FUNCTION "
                     "{p}.int_h(pg_catalog.int4)"),
                    "ALTER TYPE {p}.h OWNER TO {r}", "cast "),
    "default_writer_sequence": ("SELECT 1", ("ALTER DEFAULT PRIVILEGES IN SCHEMA {t} GRANT UPDATE ON SEQUENCES TO "
                                "grid_d1_writer"), "more than USAGE, SELECT on a D1 sequence"),
    "default_writer_update": ("SELECT 1", "ALTER DEFAULT PRIVILEGES IN SCHEMA {t} GRANT UPDATE ON TABLES TO grid_d1_writer",
                              "holds more than SELECT, INSERT"),
    # the second review of #1690: a trusted extension created by an untrusted role is owned by it, and its owner can
    # drop it with CASCADE. The role needs CREATE on the database and the schema only while it creates it.
    "off_extension": ("SELECT 1", ("GRANT CREATE ON DATABASE {d} TO {r}; GRANT CREATE ON SCHEMA {p} TO {r}; SET ROLE {r}; "
                                   "CREATE EXTENSION citext SCHEMA {p}; RESET ROLE; REVOKE CREATE ON SCHEMA {p} FROM {r}; "
                                   "REVOKE CREATE ON DATABASE {d} FROM {r}"), "extension citext owned by"),
    # a sequence has no type row; one named like a store's would take the grant meant for the real sequence
    "relation": ("CREATE SEQUENCE {p}.d1_price_bars_row_id_seq",
                 "ALTER SEQUENCE {p}.d1_price_bars_row_id_seq OWNER TO {r}", "relation "),
}


def _build_as_planted(db: Engine, kind: str, ddl: str) -> tuple[str, int]:
    """Plant one object owned by a fresh untrusted role, then build ``ddl`` in a fresh schema with the plant schema
    on the path (except for a cast). Returns the build's error text and how many D1 tables the target holds."""
    with db.begin() as conn:
        base = conn.execute(text("SELECT current_schema()")).scalar_one()
    plant, target, role = f"{base}_p", f"{base}_t", f"d1_untrusted_{uuid4().hex[:8]}"
    create, chown, _ = _PLANTS[kind]
    raw = db.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(f'CREATE ROLE "{role}" NOLOGIN')
            cur.execute(f'CREATE SCHEMA "{plant}"; CREATE SCHEMA "{target}"')
            cur.execute(create.format(p=f'"{plant}"'))
            cur.execute("SELECT current_database(), current_user")
            dbname, user = cur.fetchone()
            cur.execute(chown.format(p=f'"{plant}"', r=f'"{role}"', d=f'"{dbname}"', t=f'"{target}"', u=f'"{user}"'))
            raw.commit()
            path = f'"{target}"' if kind.startswith(("cast", "off_")) else f'"{target}", "{plant}"'
            cur.execute(f"SET search_path = {path}")
            err = ""
            try:
                cur.execute(ddl.replace("{plant}", plant).replace("{role}", role))
                raw.commit()
            except Exception as exc:  # noqa: BLE001 - the refusal is the point
                raw.rollback()
                err = str(exc)
            cur.execute("SELECT count(*) FROM pg_catalog.pg_class WHERE relnamespace = %s::regnamespace "
                        "AND relname LIKE 'd1\\_%%' AND relkind = 'r'", (target,))
            n = cur.fetchone()[0]
            cur.execute(f'DROP SCHEMA "{target}" CASCADE; DROP SCHEMA "{plant}" CASCADE')
            cur.execute(f'DROP OWNED BY "{role}" CASCADE; DROP ROLE "{role}"')
            raw.commit()
        return err, n
    finally:
        raw.close()


@pytest.mark.parametrize("kind", sorted(_PLANTS))
def test_the_build_refuses_an_object_an_untrusted_role_owns_on_its_path(db: Engine, kind: str) -> None:
    """The threat model (design section 8): the role applying the file and superusers are trusted. A schema on the
    build path that any other role (or PUBLIC) owns or can create in, any function, operator, type or relation there
    that another role owns, and any cast with another role's function or type, stops the build before it creates
    anything."""
    err, n = _build_as_planted(db, kind, DDL)
    # a default privilege is only visible once the tables exist, so the grant block refuses it, not the precheck
    prefix = {"default_trigger": "a role other than the owner", "default_writer_update": "grid_d1_writer",
              "default_writer_sequence": "grid_d1_writer"}.get(kind, "d1 build precheck: not owned by")
    assert prefix in err and _PLANTS[kind][2] in err, err
    assert n == 0


def test_an_object_planted_while_the_file_runs_is_caught_at_the_end_and_nothing_is_kept(db: Engine) -> None:
    last = "SELECT pg_temp.d1_build_precheck(pg_catalog.current_schemas(true), true);\nDROP FUNCTION"
    assert DDL.count(last) == 1 and DDL.count("SELECT pg_temp.d1_build_precheck(") == 2
    mid = ('CREATE FUNCTION "{plant}".late() RETURNS pg_catalog.int4 LANGUAGE sql AS $f$ SELECT 1 $f$;\n'
           'ALTER FUNCTION "{plant}".late() OWNER TO "{role}";\n')
    # the start check sees a clean path; the late object is created (and handed to the untrusted role) just
    # before the end check, standing for an object planted concurrently while the file runs
    clean = "CREATE DOMAIN {p}.unused AS pg_catalog.int4"
    _PLANTS["late"] = (clean, "ALTER DOMAIN {p}.unused OWNER TO CURRENT_USER", "")
    try:
        err, n = _build_as_planted(db, "late", DDL.replace(last, mid + last))
    finally:
        del _PLANTS["late"]
    assert "d1 build precheck: not owned by" in err and "late()" in err, err
    assert n == 0, "the refusal at the end rolls back every table the file made"


def test_the_precheck_runs_pinned_and_is_gone_after_the_build(db: Engine) -> None:
    with db.begin() as conn:
        assert conn.execute(text("SELECT count(*) FROM pg_catalog.pg_proc WHERE proname = 'd1_build_precheck'")
                            ).scalar_one() == 0
    i = DDL.index("CREATE FUNCTION pg_temp.d1_build_precheck")
    assert DDL.index("SET search_path = pg_catalog, pg_temp", i) < DDL.index("$$", i)
    assert DDL.index("SELECT pg_temp.d1_build_precheck(") < DDL.index("CREATE FUNCTION d1_reject_mutation")


def test_the_build_refuses_any_isolation_but_read_committed(db: Engine) -> None:
    with db.begin() as conn:
        base = conn.execute(text("SELECT current_schema()")).scalar_one()
    target = f"{base}_rr"
    raw = db.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{target}"')
            raw.commit()
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            try:
                cur.execute(f'SET search_path = "{target}"')
                with pytest.raises(Exception, match="must be applied under READ COMMITTED"):
                    cur.execute(DDL)
                raw.rollback()
                cur.execute("SELECT count(*) FROM pg_catalog.pg_class WHERE relnamespace = %s::regnamespace",
                            (target,))
                assert cur.fetchone()[0] == 0
            finally:
                raw.rollback()
                cur.execute(f'DROP SCHEMA IF EXISTS "{target}" CASCADE')
                raw.commit()
    finally:
        raw.close()


def test_the_build_refuses_to_end_in_another_transaction(db: Engine) -> None:
    """Both checks run in one transaction, so the end check's refusal rolls back everything. Applied statement by
    statement (psql without one transaction), the end check refuses instead of passing over a committed start."""
    last = "SELECT pg_temp.d1_build_precheck(pg_catalog.current_schemas(true), true);"
    assert DDL.count(last) == 1
    with db.begin() as conn:
        base = conn.execute(text("SELECT current_schema()")).scalar_one()
    target = f"{base}_tx"
    raw = db.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{target}"')
            raw.commit()
            try:
                cur.execute(f'SET search_path = "{target}"')
                with pytest.raises(Exception, match="must be applied in one transaction"):
                    cur.execute(DDL.replace(last, "COMMIT;\nBEGIN;\n" + last))
            finally:
                raw.rollback()
                cur.execute(f'DROP SCHEMA IF EXISTS "{target}" CASCADE')
                raw.commit()
    finally:
        raw.close()


def test_the_d1_writer_role_writes_and_receipts_but_cannot_rewrite(db: Engine) -> None:
    """The threat model's untrusted writer is real: the producers' role holds SELECT, INSERT and the sequences, and
    nothing else. It stores a bar and receipts it through the triggers, and cannot update, delete, truncate,
    switch a guard off or create in the schema."""
    with db.begin() as conn:
        grants = conn.execute(text(
            "SELECT table_name, string_agg(privilege_type, ',' ORDER BY privilege_type) FROM "
            "information_schema.role_table_grants WHERE grantee = 'grid_d1_writer' AND table_schema = current_schema() "
            "GROUP BY 1 ORDER BY 1")).all()
    assert [tuple(g) for g in grants] == [(t, "INSERT,SELECT") for t in sorted(
        ["d1_edgar_filings", "d1_price_bars", "d1_snapshots", "d1_visibility_receipts"])]
    with db.begin() as conn:
        conn.execute(text("SET LOCAL ROLE grid_d1_writer"))
        _bar(conn)
    with db.begin() as conn:
        conn.execute(text("SET LOCAL ROLE grid_d1_writer"))
        r = _receipt(conn)
    assert r["seen_row_ids"] and r["visible_by"] is not None
    for sql, needle in (("UPDATE d1_price_bars SET close = 1", "permission denied"),
                        ("DELETE FROM d1_visibility_receipts", "permission denied"),
                        ("TRUNCATE d1_price_bars", "permission denied"),
                        ("ALTER TABLE d1_price_bars DISABLE TRIGGER d1_price_bars_insert_only", "must be owner"),
                        ("CREATE TABLE d1_plant (x int)", "permission denied")):
        with pytest.raises(DBAPIError, match=needle), db.begin() as conn:
            conn.execute(text("SET LOCAL ROLE grid_d1_writer"))
            conn.execute(text(sql))


@pytest.mark.parametrize("misconfig", ["missing", "member_of_owner", "superuser", "createrole", "bypassrls",
                                       "member_of_plain_role", "member_of_createrole_role", "member_of_predefined_role"])
def test_the_build_refuses_a_writer_role_that_is_missing_or_trusted(db: Engine, misconfig: str) -> None:
    with db.begin() as conn:
        base = conn.execute(text("SELECT current_schema()")).scalar_one()
        me = conn.execute(text("SELECT current_user")).scalar_one()
    setup, undo, needle = {
        "missing": ("ALTER ROLE grid_d1_writer RENAME TO grid_d1_writer_away",
                    "ALTER ROLE grid_d1_writer_away RENAME TO grid_d1_writer", "does not exist: the operator creates it"),
        "member_of_owner": (f'GRANT "{me}" TO grid_d1_writer', f'REVOKE "{me}" FROM grid_d1_writer',
                            f"must be untrusted|membership in {me} held by grid_d1_writer"),
        "superuser": ("ALTER ROLE grid_d1_writer SUPERUSER", "ALTER ROLE grid_d1_writer NOSUPERUSER", "must be untrusted"),
        "createrole": ("ALTER ROLE grid_d1_writer CREATEROLE", "ALTER ROLE grid_d1_writer NOCREATEROLE",
                       "must be untrusted|CREATEROLE held by grid_d1_writer"),
        "bypassrls": ("ALTER ROLE grid_d1_writer BYPASSRLS", "ALTER ROLE grid_d1_writer NOBYPASSRLS", "must be untrusted"),
        # any membership at all is refused: review nine reached the owner through a CREATEROLE role
        "member_of_plain_role": ("CREATE ROLE d1_plain_group NOLOGIN; GRANT d1_plain_group TO grid_d1_writer",
                                 "DROP ROLE d1_plain_group", "member of no role"),
        "member_of_createrole_role": ("CREATE ROLE d1_cr_group NOLOGIN CREATEROLE; GRANT d1_cr_group TO grid_d1_writer",
                                      "DROP ROLE d1_cr_group", "member of no role|CREATEROLE held by d1_cr_group"),
        "member_of_predefined_role": ("GRANT pg_monitor TO grid_d1_writer",
                                      "REVOKE pg_monitor FROM grid_d1_writer", "member of no role"),
    }[misconfig]
    target = f"{base}_w"
    raw = db.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{target}"')
            cur.execute(setup)
            raw.commit()
            try:
                cur.execute(f'SET search_path = "{target}"')
                with pytest.raises(Exception, match=needle):
                    cur.execute(DDL)
                raw.rollback()
            finally:
                raw.rollback()
                cur.execute(undo)
                cur.execute(f'DROP SCHEMA IF EXISTS "{target}" CASCADE')
                raw.commit()
    finally:
        raw.close()


def test_the_build_refuses_a_database_owned_by_an_untrusted_role(db: Engine) -> None:
    with db.begin() as conn:
        base = conn.execute(text("SELECT current_schema()")).scalar_one()
        dbname, me = conn.execute(text("SELECT current_database(), current_user")).one()
    role, target = f"d1_untrusted_{uuid4().hex[:8]}", f"{base}_do"
    raw = db.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(f'CREATE ROLE "{role}" NOLOGIN; CREATE SCHEMA "{target}"')
            cur.execute(f'ALTER DATABASE "{dbname}" OWNER TO "{role}"')
            raw.commit()
            try:
                cur.execute(f'SET search_path = "{target}"')
                with pytest.raises(Exception, match="database owned by"):
                    cur.execute(DDL)
            finally:
                raw.rollback()
                cur.execute(f'ALTER DATABASE "{dbname}" OWNER TO "{me}"')
                cur.execute(f'DROP SCHEMA "{target}" CASCADE; DROP ROLE "{role}"')
                raw.commit()
    finally:
        raw.close()


def test_a_non_superuser_owner_builds_it_and_pg_database_owner_is_trusted(db: Engine) -> None:
    """The production shape: a non-superuser owner applies the file, in a schema owned by pg_database_owner (the
    PostgreSQL 15 default for public) of a database the build trusts. The writer then writes and receipts as itself
    and still cannot rewrite."""
    with db.begin() as conn:
        base = conn.execute(text("SELECT current_schema()")).scalar_one()
    owner, target = f"d1_owner_{uuid4().hex[:8]}", f"{base}_no"
    raw = db.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(f'CREATE ROLE "{owner}" NOLOGIN; CREATE SCHEMA "{target}"')
            cur.execute(f'GRANT USAGE, CREATE ON SCHEMA "{target}" TO "{owner}"')
            cur.execute(f'GRANT USAGE ON SCHEMA "{target}" TO grid_d1_writer')
            raw.commit()
            try:
                # the owner builds; the schema belongs to pg_database_owner, trusted because the database's owner is
                cur.execute(f'ALTER SCHEMA "{target}" OWNER TO pg_database_owner')
                cur.execute(f'GRANT USAGE, CREATE ON SCHEMA "{target}" TO "{owner}"')
                cur.execute(f'SET ROLE "{owner}"; SET search_path = "{target}"')
                cur.execute(DDL)
                raw.commit()
                cur.execute("SELECT count(*) FROM pg_class WHERE relnamespace = %s::regnamespace AND relkind = 'r' "
                            "AND relowner = %s::regrole", (target, owner))
                assert cur.fetchone()[0] == 4
                cur.execute("RESET ROLE; SET ROLE grid_d1_writer")
                cur.execute("INSERT INTO d1_price_bars (perma_ticker, request_ticker, session_date, close, volume, "
                            "div_cash, split_factor, response_sha256, row_sha256, retrieved_at, producer_version, run_id) "
                            "VALUES ('US000000000038', 'ABC', DATE '2027-03-01', 1, 1, 0, 1, %(h)s, %(h)s, now(), 'p', "
                            "'r')", {"h": H})
                raw.commit()
                cur.execute("INSERT INTO d1_visibility_receipts (store, key, producer_version) "
                            "VALUES ('d1_price_bars', 'US000000000038|2027-03-01', 'p') RETURNING seen_row_ids")
                assert cur.fetchone()[0]
                raw.commit()
                with pytest.raises(Exception, match="permission denied"):
                    cur.execute("UPDATE d1_price_bars SET close = 2")
            finally:
                raw.rollback()
                cur.execute("RESET ROLE")
                cur.execute(f'DROP SCHEMA IF EXISTS "{target}" CASCADE; DROP OWNED BY "{owner}"; DROP ROLE "{owner}"')
                raw.commit()
    finally:
        raw.close()


def test_the_build_applies_beside_what_production_holds(db: Engine) -> None:
    """The second review of #1690: two things griddb has, or may have while a deploy runs, must not refuse the
    build. The applying role is a member of an untrusted role (on griddb, ``grid`` of ``ocmri_analytics_readonly``),
    which gives it that role's rights and that role nothing of its own. And an untrusted login session holds
    temporary objects, a cast on a temporary type included, through PUBLIC's TEMPORARY: no other session can name
    them, so the scan leaves other sessions' temporary schemas out."""
    with db.begin() as conn:
        base = conn.execute(text("SELECT current_schema()")).scalar_one()
        me = conn.execute(text("SELECT current_user")).scalar_one()
    target, role, secret = f"{base}_n", f"d1_neighbour_{uuid4().hex[:8]}", uuid4().hex
    raw = db.raw_connection()
    other = None
    try:
        with raw.cursor() as cur:
            cur.execute(f"CREATE ROLE \"{role}\" LOGIN PASSWORD %s", (secret,))
            cur.execute(f'GRANT "{role}" TO "{me}"')
            raw.commit()
        url = db.url.set(username=role, password=secret, query={})
        other = create_engine(url, poolclass=NullPool).raw_connection()  # closing it ends the session
        with other.cursor() as cur:
            cur.execute("CREATE TEMP TABLE held (x pg_catalog.int4); "
                        "CREATE FUNCTION pg_temp.f() RETURNS pg_catalog.int4 LANGUAGE sql AS $f$ SELECT 1 $f$; "
                        "CREATE TYPE pg_temp.ct AS ENUM ('a'); "
                        "CREATE CAST (pg_temp.ct AS pg_catalog.text) WITH INOUT; "
                        "CREATE TYPE pg_temp.ct2 AS ENUM ('a'); "
                        "CREATE CAST (pg_catalog.int4 AS pg_temp.ct2) WITH INOUT")  # temporary on each side
        other.commit()  # the session stays open, so its temporary objects stay
        with raw.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{target}"; GRANT USAGE ON SCHEMA "{target}" TO grid_d1_writer')
            cur.execute(f'SET search_path = "{target}"')
            cur.execute(DDL)
            raw.commit()
            cur.execute("SELECT count(*) FROM pg_catalog.pg_class WHERE relnamespace = %s::regnamespace "
                        "AND relname LIKE 'd1\\_%%' AND relkind = 'r'", (target,))
            assert cur.fetchone()[0] == 4
    finally:
        if other is not None:
            other.close()
        raw.rollback()
        with raw.cursor() as cur:  # a closed session drops its temporary objects as it exits: wait for that
            for _ in range(100):
                cur.execute("SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE usename = %s", (role,))
                if cur.fetchone()[0] == 0:
                    break
                time.sleep(0.05)
        raw.rollback()
        with raw.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{target}" CASCADE')
            cur.execute(f"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN "
                        f'EXECUTE \'REVOKE "{role}" FROM "{me}"\'; EXECUTE \'DROP ROLE "{role}"\'; END IF; END $$')
        raw.commit()
        raw.close()
