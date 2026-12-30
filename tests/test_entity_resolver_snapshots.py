"""``intelligence/entity_resolver.py`` must read the real analytical_snapshots.

The DB-backed :class:`EntityResolver` queried ``analytical_snapshots`` for
``actor``, ``title`` and ``source_id`` as columns. The table has exactly
``id, snapshot_date, category, subcategory, as_of_date, payload, metrics,
created_at`` (plus ``search_vector``, added by the FTS migration) and has
never had any of those three — they came from a rival ``CREATE TABLE`` in
``scripts/parse_datasets.py`` that #477 deleted.

So both call sites raised ``psycopg2.errors.UndefinedColumn`` on *every*
call, and both handlers logged it at ``log.warning`` ("Could not scan
snapshots"). Actor resolution skipped the entire 556k-row snapshot corpus and
``build_resolution_index`` reported zero snapshot names, with nothing in
``.server-logs/errors.jsonl`` to say why.

Two things are pinned here:

* the SQL runs against the canonical columns — the actor from the real
  ``actor_name`` column (migration ``snapshot_actor_col_20260914``), title
  and source id still extracted from the jsonb ``payload`` — exercised by
  *executing* it, not by pattern-matching the string, so a reference to a
  column the table lacks fails the test the way it fails production; and
* a query naming a missing column is logged at ``log.error``. CLAUDE.md
  reserves that level for unhandled application bugs, and SQL that cannot
  succeed on any retry is one. Downgrading it to a warning is what hid this
  fault; an undefined *table* stays a warning, because an optional corpus
  that was never loaded is a legitimate runtime state.

SQLite is used as the executable harness. GRID itself is PostgreSQL-only
(``store/pit.py``'s ``DISTINCT ON`` sees to that) — SQLite appears here
solely because it shares the ``->>`` operator and rejects unknown column
names, which is exactly the property under test.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import date
from pathlib import Path
from types import ModuleType

import pytest
from loguru import logger
from sqlalchemy import create_engine, text

from intelligence.entity_resolver import (
    SNAPSHOT_NAME_SCAN_SQL,
    SNAPSHOT_SEARCH_SQL,
    EntityResolver,
    canonical_key,
    normalize_name,
)
from store.snapshots import ANALYTICAL_SNAPSHOTS_DDL
from utils.query_failure import is_schema_fault, log_query_failure

REPO_ROOT = Path(__file__).resolve().parents[1]

# Columns the phantom DDL declared and the real table has never had. If any of
# these is ever added for real, the DDL-derived check below stops flagging it.
PHANTOM_COLUMNS = (
    "actor", "ticker", "title", "summary", "data", "confidence", "source_id",
)


# ---------------------------------------------------------------------------
# Canonical schema, mirrored into SQLite
# ---------------------------------------------------------------------------

def _declared_columns(ddl: str) -> list[str]:
    """Column names declared by a ``CREATE TABLE`` statement, in order."""
    body = ddl.split("(", 1)[1].rsplit(")", 1)[0]
    columns = []
    for line in body.splitlines():
        line = line.strip().rstrip(",")
        if line:
            columns.append(line.split()[0].lower())
    return columns


def _sqlite_ddl() -> str:
    """Translate the canonical DDL to SQLite, keeping every column name.

    Only the *types* are rewritten. ``test_sqlite_mirror_matches_canonical_ddl``
    fails if this ever drops or renames a column, so the harness cannot drift
    away from the table the queries actually run against.
    """
    return (
        ANALYTICAL_SNAPSHOTS_DDL
        .replace("BIGSERIAL PRIMARY KEY", "INTEGER PRIMARY KEY AUTOINCREMENT")
        .replace("JSONB", "TEXT")
        .replace("TIMESTAMPTZ NOT NULL DEFAULT NOW()", "TEXT NOT NULL DEFAULT ''")
    )


def _load_parse_datasets() -> ModuleType:
    """Import ``scripts/parse_datasets.py``, stubbing ``db`` if psycopg2 is absent.

    The fixtures below build their rows with that script's own
    ``_snapshot_row``, so the reader under test is pinned to the writer: if
    the payload keys are renamed on one side, these tests fail.
    """
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    try:
        import db  # noqa: F401
    except Exception:  # pragma: no cover - environment-dependent
        stub = ModuleType("db")
        stub.get_engine = lambda *a, **k: None  # type: ignore[attr-defined]
        sys.modules["db"] = stub

    spec = importlib.util.spec_from_file_location(
        "parse_datasets_for_resolver_test", REPO_ROOT / "scripts" / "parse_datasets.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# The records parse_datasets builds for a Senate trade and a Fed speech, in
# the flat shape its source datasets have. _snapshot_row folds them into the
# canonical columns.
SENATE_TRADE = {
    "category": "congressional_trade",
    "snapshot_date": date(2021, 2, 10),
    "actor": "David A Perdue , Jr",
    "ticker": "GOOGL",
    "title": "David A Perdue , Jr — Purchase",
    "summary": "Purchase GOOGL ($1,001 - $15,000) by self",
    "data": json.dumps({"chamber": "senate", "type": "Purchase"}),
    "confidence": "confirmed",
    "source_id": "senate_efds",
}

HOUSE_TRADE = {
    "category": "congressional_trade",
    "snapshot_date": date(2021, 3, 2),
    "actor": "Thomas R Carper",
    "ticker": "MSFT",
    "title": "Thomas R Carper — Sale",
    "summary": "Sale MSFT ($15,001 - $50,000)",
    "data": json.dumps({"chamber": "house"}),
    "confidence": "confirmed",
    "source_id": "house_disclosures",
}

FED_SPEECH = {
    "category": "fed_speech",
    "snapshot_date": date(2022, 8, 26),
    "actor": "Jerome H Powell",
    "ticker": None,
    "title": "Monetary Policy and Price Stability",
    "summary": "Jerome H Powell at Jackson Hole",
    "data": json.dumps({"location": "Jackson Hole"}),
    "confidence": "confirmed",
    "source_id": "fed_speeches",
}

# A speech whose scraped speaker field was empty — parse_datasets writes
# speech.get("s", ""), so this reaches the table as an empty actor string.
UNNAMED_SPEECH = {
    "category": "fed_speech",
    "snapshot_date": date(2022, 9, 1),
    "actor": "",
    "ticker": None,
    "title": "Opening Remarks",
    "summary": "",
    "data": json.dumps({}),
    "confidence": "confirmed",
    "source_id": "fed_speeches",
}

# A congressional_trade row in the shape written before #477 fixed
# parse_datasets, with the actor under the retired `senator` payload key and
# the name repeated in subcategory. Confirmed 0 rows carry `senator` on
# griddb as of 2026-09-14 (`snapshot_actor_col_20260914`'s docstring) — this
# shape is fully retired, not merely rare, and `actor_name` is never
# backfilled for it. Kept as a fixture to pin that this row is *not* found
# (see test_retired_senator_shape_no_longer_resolves below), not because any
# live row still looks like this.
LEGACY_SENATE_ROW = {
    "snapshot_date": date(2021, 2, 16),
    "category": "congressional_trade",
    "subcategory": "Thomas H Tuberville",
    "as_of_date": date(2021, 2, 16),
    "payload": json.dumps({
        "senator": "Thomas H Tuberville",
        "ticker": "AAPL",
        "type": "Purchase",
        "amount": "$15,001 - $50,000",
        "transaction_date": "02/16/2021",
        "owner": "Self",
        "asset_description": "Apple Inc",
        "asset_type": "Stock",
        "comment": "--",
        "ptr_link": "https://efdsearch.senate.gov/search/view/ptr/",
    }),
}

# An OpenSanctions FollowTheMoney entity, the shape of the 12,282
# category='opensanctions' rows. Its `name` key is deliberately NOT read —
# see SNAPSHOT_SEARCH_SQL.
OPENSANCTIONS_ROW = {
    "snapshot_date": date(2024, 1, 5),
    "category": "opensanctions",
    "subcategory": "person",
    "as_of_date": date(2024, 1, 5),
    "payload": json.dumps({
        "schema": "Person",
        "id": "NK-abc123",
        "name": "Perdue, David Alfred",
        "topics": ["role.pep"],
        "countries": ["us"],
    }),
}

# An analytical snapshot with no actor at all — the overwhelming majority of
# the live table (clustering, llm_task_*, sector_flows).
CLUSTERING_SNAPSHOT = {
    "snapshot_date": date(2026, 9, 11),
    "category": "clustering",
    "subcategory": None,
    "as_of_date": date(2026, 9, 11),
    "payload": json.dumps({"best_k": 4, "n_observations": 5000}),
}


@pytest.fixture
def snapshot_engine():
    """In-memory database holding the canonical table, seeded via parse_datasets."""
    parse_datasets = _load_parse_datasets()
    row_of = parse_datasets.DatasetParser._snapshot_row

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text(_sqlite_ddl()))
        for record in (SENATE_TRADE, HOUSE_TRADE, FED_SPEECH, UNNAMED_SPEECH):
            row = dict(row_of(record))
            row["created_at"] = "2026-09-12T00:00:00Z"
            conn.execute(
                text(
                    "INSERT INTO analytical_snapshots "
                    "(snapshot_date, category, subcategory, as_of_date, "
                    " payload, actor_name, created_at) "
                    "VALUES (:snapshot_date, :category, :subcategory, "
                    "        :as_of_date, :payload, :actor_name, :created_at)"
                ),
                row,
            )
        # These three bypass _snapshot_row and never set actor_name — exactly
        # how a row that predates the backfill, or was never written by
        # parse_datasets, looks: NULL until (and unless) something backfills
        # or rewrites it.
        for raw in (CLUSTERING_SNAPSHOT, LEGACY_SENATE_ROW, OPENSANCTIONS_ROW):
            conn.execute(
                text(
                    "INSERT INTO analytical_snapshots "
                    "(snapshot_date, category, subcategory, as_of_date, "
                    " payload, created_at) "
                    "VALUES (:snapshot_date, :category, :subcategory, "
                    "        :as_of_date, :payload, :created_at)"
                ),
                {**raw, "created_at": "2026-09-12T00:00:00Z"},
            )
    return engine


@pytest.fixture
def resolver(snapshot_engine):
    """An EntityResolver bound to the seeded database.

    Built without ``__init__`` on purpose: ``_ensure_tables`` creates
    ``entity_resolution`` with PostgreSQL-only DDL (``TIMESTAMPTZ DEFAULT
    NOW()``), which is irrelevant to the queries under test and unsupported by
    the harness.
    """
    instance = EntityResolver.__new__(EntityResolver)
    instance.engine = snapshot_engine
    return instance


def _search(resolver, name: str):
    """Call ``_search_snapshots`` the way ``resolve()`` does."""
    normalized = normalize_name(name)
    return resolver._search_snapshots(normalized, canonical_key(normalized), "person")


# ---------------------------------------------------------------------------
# The harness itself
# ---------------------------------------------------------------------------

@pytest.mark.unit
def test_sqlite_mirror_matches_canonical_ddl():
    """The test table declares exactly the columns the real one does."""
    assert _declared_columns(_sqlite_ddl()) == _declared_columns(
        ANALYTICAL_SNAPSHOTS_DDL
    )


@pytest.mark.unit
def test_canonical_table_has_none_of_the_phantom_columns():
    """Guard the premise: if a phantom name ever becomes real, revisit this file."""
    declared = set(_declared_columns(ANALYTICAL_SNAPSHOTS_DDL))
    assert declared.isdisjoint(PHANTOM_COLUMNS)


# ---------------------------------------------------------------------------
# The statements run against the real columns
# ---------------------------------------------------------------------------

@pytest.mark.unit
def test_search_sql_executes_against_the_canonical_table(snapshot_engine):
    """The exact statement production runs must not name a missing column.

    This is the test that would have caught the bug: the pre-fix SELECT
    (``id, category, actor, snapshot_date, title, source_id, created_at``)
    fails here with the same "no such column: actor" it raised on griddb.
    """
    with snapshot_engine.connect() as conn:
        rows = conn.execute(
            text(SNAPSHOT_SEARCH_SQL),
            {"name": "David Perdue", "pattern": "%david%"},
        ).fetchall()
    assert rows, "the seeded Perdue trade should match"


@pytest.mark.unit
def test_name_scan_sql_executes_against_the_canonical_table(snapshot_engine):
    """The index-build scan must run, and must find every backfilled actor_name."""
    with snapshot_engine.connect() as conn:
        names = {row[0] for row in conn.execute(text(SNAPSHOT_NAME_SCAN_SQL))}
    assert names == {
        "David A Perdue , Jr",
        "Thomas R Carper",
        "Jerome H Powell",
    }
    # The OpenSanctions `name` key is deliberately not an actor source.
    assert "Perdue, David Alfred" not in names
    # The retired `senator`-only payload shape never gets an actor_name.
    assert "Thomas H Tuberville" not in names


@pytest.mark.unit
@pytest.mark.parametrize("sql", [SNAPSHOT_SEARCH_SQL, SNAPSHOT_NAME_SCAN_SQL])
def test_statements_reference_no_phantom_column(sql):
    """No phantom identifier appears outside a JSON key literal.

    Complements the execution tests: SQLite would also accept
    ``payload ->> 'actor' AS actor``, and an alias that shadows a phantom
    column name is exactly the kind of thing that makes the next reader
    believe the column exists.
    """
    import re

    without_literals = re.sub(r"'[^']*'", "''", sql)
    for column in PHANTOM_COLUMNS:
        assert not re.search(rf"\b{column}\b", without_literals), (
            f"{column!r} appears as an identifier in:\n{without_literals}"
        )


@pytest.mark.unit
@pytest.mark.parametrize("sql", [SNAPSHOT_SEARCH_SQL, SNAPSHOT_NAME_SCAN_SQL])
def test_statements_read_actor_name_the_column_not_the_payload(sql):
    """The actor comes from the real column now, not a jsonb extraction.

    Positive counterpart to ``test_statements_reference_no_phantom_column``:
    pins the actual fix (snapshot_actor_col_20260914), not just the absence
    of the old bug.
    """
    assert "actor_name" in sql
    assert "payload ->> 'actor'" not in sql
    assert "payload ->> 'senator'" not in sql


@pytest.mark.unit
def test_search_sql_still_reads_title_and_source_from_the_payload():
    """Only the actor was promoted to a column; title/source_id still aren't."""
    assert "payload ->> 'title'" in SNAPSHOT_SEARCH_SQL
    assert "payload ->> 'source_id'" in SNAPSHOT_SEARCH_SQL


def _load_index_migration() -> ModuleType:
    """Load the (now-superseded) jsonb-expression index revision by path.

    Still exercised below for the parts of its own behaviour that remain
    true regardless of what superseded it (it must never have reached for
    CONCURRENTLY) — migrations that already shipped are not edited after the
    fact, so this file's own mechanics are frozen history, not something this
    PR changes.
    """
    import importlib

    # Drop any stale bytecode first so an edit within the filesystem's mtime
    # granularity is still seen.
    importlib.invalidate_caches()
    spec = importlib.util.spec_from_file_location(
        "snapshot_actor_index",
        REPO_ROOT / "migrations" / "versions"
        / "snapshot_actor_index_20260912.py",
    )
    assert spec and spec.loader
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    return migration


def _load_actor_column_migration() -> ModuleType:
    """Load the revision that supersedes it: the plain actor_name column."""
    import importlib

    importlib.invalidate_caches()
    spec = importlib.util.spec_from_file_location(
        "snapshot_actor_col",
        REPO_ROOT / "migrations" / "versions"
        / "snapshot_actor_col_20260914.py",
    )
    assert spec and spec.loader
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    return migration


@pytest.mark.unit
def test_partial_index_predicate_matches_the_queries():
    """The migration's index and the queries must agree, or the index is dead.

    Re-pointed at ``snapshot_actor_col_20260914``, which supersedes
    ``snapshot_actor_index_20260912`` the same way that revision superseded
    its own predecessor: ``idx_analytical_snapshots_actor_name`` (and its
    trigram twin) are still *partial* — PostgreSQL only uses a partial index
    when its predicate implies the query's — but the predicate is now a
    plain-column NULL/empty check, not a jsonb expression, so there is no
    expression text to keep byte-for-byte in step. The risk this guards
    against is unchanged: if either side's predicate is edited alone, the
    planner silently reverts to a sequential scan.
    """
    migration = _load_actor_column_migration()

    for sql in (SNAPSHOT_SEARCH_SQL, SNAPSHOT_NAME_SCAN_SQL):
        assert migration.PREDICATE in " ".join(sql.split()), (
            f"index keys {migration.PREDICATE!r}, which does not appear in:"
            f"\n{sql}"
        )


@pytest.mark.unit
def test_index_build_is_not_concurrent():
    """CONCURRENTLY has been measured as unable to finish on this table.

    ops-exec run 288 (2026-09-13) ran the trigram build out-of-band with
    ``statement_timeout`` at 1400 s and ``lock_timeout`` disabled -- every
    obstacle removed -- and it still timed out after the full 1400 s. A
    *partial* index has to evaluate ``payload ->> 'actor'`` on all 558k rows,
    detoasting 245 MB of TOAST, and ``CONCURRENTLY`` does that twice.

    So the build is plain ``CREATE INDEX``, gated on table size. Reaching for
    ``CONCURRENTLY`` again would reintroduce a deploy that fails every time.
    """
    migration = _load_index_migration()
    for stmt in (migration._CREATE_BTREE, migration._CREATE_TRGM):
        assert "CONCURRENTLY" not in stmt.upper(), (
            "CREATE INDEX CONCURRENTLY cannot finish on analytical_snapshots; "
            f"use a plain CREATE INDEX under the size gate:\n{stmt}"
        )


@pytest.mark.unit
def test_oversize_table_runs_no_ddl_at_all():
    """The deferral path must not touch the database, not even to tidy up.

    Clearing an INVALID leftover is tempting here and would re-break deploys:
    on a table this size the drop is the *only* work there is, it waits on
    other transactions, and under ``db.py``'s 120 s ``statement_timeout`` it
    would time out against Hermes' 376-530 s transactions and fail the deploy
    -- which is the failure this revision exists to remove.

    Drives the real ``upgrade()`` with a recording double in place of alembic's
    ``op``, so this fails if anyone adds a statement to that branch.
    """
    migration = _load_index_migration()
    executed: list[str] = []

    class _RecordingOp:
        @staticmethod
        def get_bind():
            return _StubConn()

        @staticmethod
        def execute(statement):
            executed.append(str(statement))

    class _StubConn:
        """Answers the two catalog reads upgrade() makes before deciding."""

        def execute(self, statement, params=None):
            text = " ".join(str(statement).split())
            if "pg_total_relation_size" in text:
                return _Result(scalar=2 * 1024 * 1024 * 1024)  # 2 GB
            if "indisvalid" in text:
                return _Result(rows=[(migration.BTREE_INDEX,),
                                     (migration.TRGM_INDEX,)])
            raise AssertionError(f"unexpected read on the deferral path: {text}")

    class _Result:
        def __init__(self, scalar=None, rows=()):
            self._scalar, self._rows = scalar, rows

        def scalar(self):
            return self._scalar

        def fetchall(self):
            return self._rows

    original_op = migration.op
    migration.op = _RecordingOp
    try:
        migration.upgrade()
    finally:
        migration.op = original_op

    assert executed == [], (
        "the oversize branch must execute no DDL; it ran: " + "; ".join(executed)
    )


@pytest.mark.unit
def test_missing_table_is_not_treated_as_a_small_one():
    """A fresh database reaches this revision before the table exists.

    No migration creates ``analytical_snapshots`` -- ``store/snapshots.py``
    does, on first use -- so ``pg_total_relation_size(to_regclass(...))``
    returns NULL there. Coalescing that to ``0`` would read as "small table"
    and send the revision into ``CREATE INDEX`` on something that is not
    there.
    """
    migration = _load_index_migration()
    executed: list[str] = []

    class _RecordingOp:
        @staticmethod
        def get_bind():
            return _StubConn()

        @staticmethod
        def execute(statement):
            executed.append(str(statement))

    class _StubConn:
        def execute(self, statement, params=None):
            text = " ".join(str(statement).split())
            assert "pg_total_relation_size" in text, (
                f"nothing should be read before the table exists: {text}"
            )
            return _NullResult()

    class _NullResult:
        def scalar(self):
            return None   # to_regclass found no such table

    original_op = migration.op
    migration.op = _RecordingOp
    try:
        migration.upgrade()
    finally:
        migration.op = original_op

    assert executed == [], (
        "a missing table must produce no DDL; it ran: " + "; ".join(executed)
    )


@pytest.mark.unit
def test_leftovers_are_found_by_indisvalid_not_by_name():
    """``CREATE INDEX IF NOT EXISTS`` matches on the name, which is the trap.

    On griddb (ops-exec run 288) a failed CONCURRENTLY build left the index
    present but INVALID, and the next ``CREATE ... IF NOT EXISTS`` matched it
    by name, skipped, and reported success having built nothing. Only
    ``indisvalid`` distinguishes the two.
    """
    import inspect

    migration = _load_index_migration()
    source = inspect.getsource(migration._invalid_leftovers)
    assert "indisvalid" in source, (
        "leftovers must be identified from the catalog, not from a name match"
    )


@pytest.mark.unit
def test_inline_build_is_gated_below_production_size():
    """The gate must actually exclude griddb, or the deploy breaks again.

    analytical_snapshots is 1155 MB. The ceiling exists to separate "small
    enough that a brief exclusive lock is free" from "production", so a value
    at or above production size would put a multi-minute ACCESS EXCLUSIVE hold
    back into the automated deploy path.
    """
    migration = _load_index_migration()
    griddb_bytes = 1155 * 1024 * 1024
    assert migration.INLINE_BUILD_MAX_BYTES < griddb_bytes, (
        f"ceiling {migration.INLINE_BUILD_MAX_BYTES} does not exclude the "
        f"live table at {griddb_bytes} bytes"
    )
    assert migration.INLINE_BUILD_MAX_BYTES > 0, "a zero ceiling skips everywhere"


@pytest.mark.unit
def test_build_timeouts_are_bounded():
    """Both timers stay finite on the plain-build path.

    ``statement_timeout`` at ``0`` would let a deploy hang with no way out but
    a manual kill. ``lock_timeout`` at ``0`` would let a waiting ACCESS
    EXCLUSIVE request pile every later query up behind it -- which is exactly
    why the CONCURRENTLY version of this migration wanted it disabled and this
    one must not.
    """
    migration = _load_index_migration()
    for label, value, lo, hi in (
        ("statement", migration.BUILD_STATEMENT_TIMEOUT, 60, 3600),
        ("lock", migration.BUILD_LOCK_TIMEOUT, 1, 60),
    ):
        assert value.endswith("s"), f"{label}: expected a unit, got {value!r}"
        seconds = int(value[:-1])
        assert lo <= seconds <= hi, (
            f"{label}_timeout {value!r} is outside the range this build was "
            f"measured for ({lo}-{hi}s)"
        )


@pytest.mark.unit
def test_search_sql_binds_every_value():
    """`.claude/rules/security.md`: no f-strings or .format() in SQL."""
    assert ":name" in SNAPSHOT_SEARCH_SQL
    assert ":pattern" in SNAPSHOT_SEARCH_SQL
    assert "{" not in SNAPSHOT_SEARCH_SQL
    assert "%s" not in SNAPSHOT_SEARCH_SQL


# ---------------------------------------------------------------------------
# snapshot_actor_col_20260914 — the plain-column migration that supersedes
# snapshot_actor_index_20260912's jsonb-expression indexes.
# ---------------------------------------------------------------------------

@pytest.mark.unit
def test_new_index_build_is_not_concurrent():
    """CONCURRENTLY cannot run here at all: migrations/env.py wraps every
    revision in one transaction, and CREATE INDEX CONCURRENTLY errors
    immediately inside a transaction block, on any table size."""
    migration = _load_actor_column_migration()
    for stmt in (migration._CREATE_BTREE, migration._CREATE_TRGM):
        assert "CONCURRENTLY" not in stmt.upper()


@pytest.mark.unit
def test_new_indexes_are_partial_on_the_same_predicate_as_each_other():
    """Both new indexes must share PREDICATE, or one indexes rows the other
    doesn't and a query result could differ depending which plan Postgres
    picks."""
    migration = _load_actor_column_migration()
    for stmt in (migration._CREATE_BTREE, migration._CREATE_TRGM):
        normalized = " ".join(stmt.split())
        assert f"WHERE {migration.PREDICATE}" in normalized


@pytest.mark.unit
def test_new_build_timeouts_are_bounded():
    """Same guard as the predecessor migration's, applied to this one:
    neither timer may be unbounded, and both must be generous relative to the
    ~5s this revision's whole operation was measured at against griddb."""
    migration = _load_actor_column_migration()
    for label, value, lo, hi in (
        ("statement", migration.BUILD_STATEMENT_TIMEOUT, 30, 3600),
        ("lock", migration.BUILD_LOCK_TIMEOUT, 1, 300),
    ):
        assert value.endswith("s"), f"{label}: expected a unit, got {value!r}"
        seconds = int(value[:-1])
        assert lo <= seconds <= hi, (
            f"{label}_timeout {value!r} is outside a sane range ({lo}-{hi}s)"
        )


@pytest.mark.unit
def test_chunk_ranges_cover_the_id_span_with_no_gap_or_overlap():
    """The backfill's own chunk boundaries, tested as a pure function.

    No database needed: this is the one piece of upgrade()'s logic that is
    meaningful to test without a live Postgres connection, and a gap would
    silently skip backfilling some rows while an overlap would just do
    redundant (harmless but wasteful) work -- worth pinning either way.
    """
    migration = _load_actor_column_migration()

    chunks = list(migration._chunk_ranges(1, 123_456, 50_000))
    assert chunks[0][0] == 1
    assert chunks[-1][1] == 123_456
    for (_, prev_end), (next_start, _) in zip(chunks, chunks[1:]):
        assert next_start == prev_end + 1, "gap or overlap between chunks"
    for lo, hi in chunks:
        assert hi - lo + 1 <= 50_000


@pytest.mark.unit
def test_chunk_ranges_handles_a_span_smaller_than_one_chunk():
    migration = _load_actor_column_migration()
    assert list(migration._chunk_ranges(5, 5, 50_000)) == [(5, 5)]


@pytest.mark.unit
def test_new_migration_drops_both_legacy_indexes_unconditionally():
    """The two jsonb-expression indexes are superseded on every database, not
    only when they happen to be INVALID -- see the module docstring's "The
    two leftover indexes" section for why a fresh database's (valid) copies
    must be dropped too, unlike the predecessor migration's own
    indisvalid-gated cleanup (test_leftovers_are_found_by_indisvalid_not_by_name).

    Driven against the real upgrade() with a double that never reports
    anything as INVALID (it doesn't implement `indisvalid` lookups at all) --
    if dropping the legacy indexes required that check, this would fail with
    an AttributeError instead of the DROP statements simply running.
    """
    migration = _load_actor_column_migration()
    executed: list[str] = []

    class _RecordingOp:
        @staticmethod
        def get_bind():
            return stub_conn

        @staticmethod
        def execute(statement):
            executed.append(" ".join(str(statement).split()))

    class _StubConn:
        def execute(self, statement, params=None):
            stmt = " ".join(str(statement).split())
            if "to_regclass" in stmt:
                return _Scalar(True)
            if "min(id), max(id)" in stmt:
                return _Scalar(None)  # empty table: skip straight to indexing
            if "pg_extension" in stmt:
                return _Scalar(1)
            executed.append(stmt)
            return None

    class _Scalar:
        def __init__(self, value):
            self._value = value

        def scalar(self):
            return self._value

        def fetchone(self):
            return (self._value,) if self._value is not None else None

    stub_conn = _StubConn()
    original_op = migration.op
    migration.op = _RecordingOp
    try:
        migration.upgrade()
    finally:
        migration.op = original_op

    joined = "\n".join(executed)
    for name in (migration.LEGACY_BTREE_INDEX, migration.LEGACY_TRGM_INDEX):
        assert f'DROP INDEX IF EXISTS "{name}"' in joined, (
            f"{name} was not dropped unconditionally:\n{joined}"
        )


@pytest.mark.unit
def test_new_migration_runs_no_ddl_when_the_table_does_not_exist():
    """Same fresh-database guard as the predecessor migration: no migration
    creates analytical_snapshots, so a genuinely fresh database can reach
    this revision before store/snapshots.py has created it."""
    migration = _load_actor_column_migration()
    executed: list[str] = []

    class _RecordingOp:
        @staticmethod
        def get_bind():
            return _StubConn()

        @staticmethod
        def execute(statement):
            executed.append(str(statement))

    class _StubConn:
        def execute(self, statement, params=None):
            stmt = " ".join(str(statement).split())
            assert "to_regclass" in stmt, f"nothing should run before the table check: {stmt}"
            return _NullResult()

    class _NullResult:
        def scalar(self):
            return None

    original_op = migration.op
    migration.op = _RecordingOp
    try:
        migration.upgrade()
    finally:
        migration.op = original_op

    assert executed == [], f"a missing table must produce no DDL; it ran: {executed}"


@pytest.mark.unit
def test_new_migration_upgrade_sequence_add_backfill_index_drop():
    """Drives the real upgrade() end to end with a recording double, pinning
    the order the module docstring promises: (a) add column, (b) backfill,
    (c) build the two new indexes, (d) drop the two legacy ones."""
    migration = _load_actor_column_migration()
    executed: list[str] = []

    class _RecordingOp:
        @staticmethod
        def get_bind():
            return stub_conn

        @staticmethod
        def execute(statement):
            executed.append(" ".join(str(statement).split()))

    class _StubResult:
        rowcount = 3

    class _StubConn:
        def execute(self, statement, params=None):
            stmt = " ".join(str(statement).split())
            if "to_regclass" in stmt:
                return _Scalar(True)
            if "min(id), max(id)" in stmt:
                return _Row((1, 40_000))
            if "pg_extension" in stmt:
                return _Scalar(1)
            executed.append(stmt)
            return _StubResult()

    class _Scalar:
        def __init__(self, value):
            self._value = value

        def scalar(self):
            return self._value

    class _Row:
        def __init__(self, row):
            self._row = row

        def fetchone(self):
            return self._row

    stub_conn = _StubConn()
    original_op = migration.op
    migration.op = _RecordingOp
    try:
        migration.upgrade()
    finally:
        migration.op = original_op

    def _first_index(marker):
        for i, stmt in enumerate(executed):
            if marker in stmt:
                return i
        raise AssertionError(f"{marker!r} never executed:\n" + "\n".join(executed))

    add_col = _first_index("ADD COLUMN IF NOT EXISTS actor_name")
    backfill = _first_index("UPDATE analytical_snapshots")
    new_btree = _first_index(f"CREATE INDEX IF NOT EXISTS {migration.NEW_BTREE_INDEX}")
    new_trgm = _first_index(f"CREATE INDEX IF NOT EXISTS {migration.NEW_TRGM_INDEX}")
    drop_legacy = _first_index(f'DROP INDEX IF EXISTS "{migration.LEGACY_TRGM_INDEX}"')

    assert add_col < backfill < new_btree < new_trgm < drop_legacy


@pytest.mark.unit
def test_save_snapshot_actor_is_discoverable_by_entity_resolver(snapshot_engine):
    """A snapshot written through the canonical API, not just parse_datasets'
    bespoke insert, must be findable the same way.

    AnalyticalSnapshotStore.save_snapshot() had no actor_name parameter at
    all, so nothing written through it -- clustering, orthogonality,
    sleuth_investigation, research_sweep, and every other of its ~14 callers
    -- could ever be indexed for entity resolution, even if a future caller's
    payload were about a specific person. Built without __init__ (as the
    `resolver` fixture is) so the store's own real _ensure_table() -- which
    runs the Postgres-flavored ANALYTICAL_SNAPSHOTS_DDL -- never touches this
    SQLite engine; the table already exists via the `snapshot_engine` fixture.
    """
    from store.snapshots import AnalyticalSnapshotStore

    store = AnalyticalSnapshotStore.__new__(AnalyticalSnapshotStore)
    store.engine = snapshot_engine
    store.retention_per_category = None

    snap_id = store.save_snapshot(
        category="sleuth_investigation",
        payload={"question": "who benefits"},
        actor_name="Nancy P Example",
    )
    assert snap_id is not None

    resolver = EntityResolver.__new__(EntityResolver)
    resolver.engine = snapshot_engine
    hits = _search(resolver, "Nancy P Example")

    assert [h["raw_name"] for h in hits] == ["Nancy P Example"]
    assert hits[0]["category"] == "sleuth_investigation"


# ---------------------------------------------------------------------------
# snapshot_actor_col_20260914 / snapshot_actor_index_20260912 --
# _pg_trgm_ready's CREATE EXTENSION must not abort the migration transaction
# ---------------------------------------------------------------------------

class _Savepoint:
    """Stands in for the object conn.begin_nested() returns.

    __exit__ returns False (falsy) unconditionally, matching real SAVEPOINT
    behavior: on an exception, SQLAlchemy issues ROLLBACK TO SAVEPOINT and
    still re-raises, letting the caller's own try/except decide what to do.
    A test double that swallowed the exception here would validate nothing.
    """

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class _Scalar:
    def __init__(self, value):
        self._value = value

    def scalar(self):
        return self._value


@pytest.mark.unit
@pytest.mark.parametrize(
    "loader", [_load_actor_column_migration, _load_index_migration],
    ids=["snapshot_actor_col_20260914", "snapshot_actor_index_20260912"],
)
def test_pg_trgm_ready_confines_a_failed_create_extension_to_a_savepoint(loader):
    """A failed CREATE EXTENSION must not abort the whole migration transaction.

    migrations/env.py wraps each revision in one transaction. Postgres aborts
    that transaction on a failed statement regardless of whether the driver
    exception is caught in Python -- a bare try/except around CREATE
    EXTENSION did not undo that, so every later statement in upgrade() would
    then fail with "current transaction is aborted", including the RESET
    calls in its own finally block. begin_nested() (SAVEPOINT / ROLLBACK TO
    SAVEPOINT) confines the abort to this one attempt.
    """
    migration = loader()

    class _StubConn:
        def __init__(self):
            self.began_nested = False

        def execute(self, statement, params=None):
            stmt = " ".join(str(statement).split())
            if "pg_extension" in stmt:
                return _Scalar(0)  # not installed
            if "CREATE EXTENSION" in stmt:
                raise RuntimeError("permission denied to create extension")
            raise AssertionError(f"unexpected statement outside the probe: {stmt}")

        def begin_nested(self):
            self.began_nested = True
            return _Savepoint()

    conn = _StubConn()
    result = migration._pg_trgm_ready(conn)

    assert result is False
    assert conn.began_nested is True, (
        "CREATE EXTENSION must run inside begin_nested() (a SAVEPOINT), or a "
        "failure here aborts the whole migration transaction"
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "loader", [_load_actor_column_migration, _load_index_migration],
    ids=["snapshot_actor_col_20260914", "snapshot_actor_index_20260912"],
)
def test_pg_trgm_ready_skips_the_savepoint_when_already_installed(loader):
    """No SAVEPOINT overhead -- and no CREATE EXTENSION attempt at all --
    when pg_trgm is already there, which is the case on griddb today."""
    migration = loader()

    class _StubConn:
        def __init__(self):
            self.began_nested = False

        def execute(self, statement, params=None):
            assert "pg_extension" in " ".join(str(statement).split())
            return _Scalar(1)

        def begin_nested(self):
            self.began_nested = True
            raise AssertionError(
                "must not attempt CREATE EXTENSION when already installed"
            )

    conn = _StubConn()
    assert migration._pg_trgm_ready(conn) is True
    assert conn.began_nested is False


# ---------------------------------------------------------------------------
# Payload extraction
# ---------------------------------------------------------------------------

@pytest.mark.unit
def test_search_returns_the_actor_from_the_payload(resolver):
    hits = _search(resolver, "David Perdue")
    assert len(hits) == 1
    assert hits[0]["raw_name"] == "David A Perdue , Jr"


@pytest.mark.unit
def test_search_returns_title_and_category_from_the_row(resolver):
    hit = _search(resolver, "David Perdue")[0]
    assert hit["title"] == "David A Perdue , Jr — Purchase"
    assert hit["category"] == "congressional_trade"
    assert hit["snapshot_date"] == "2021-02-10"


@pytest.mark.unit
def test_search_maps_source_id_to_an_intelligence_domain(resolver):
    """``senate_efds`` from the payload must resolve to the congressional domain."""
    hit = _search(resolver, "David Perdue")[0]
    assert hit["source"] == "congressional"


@pytest.mark.unit
def test_search_carries_similarity_and_snapshot_id(resolver):
    hit = _search(resolver, "David Perdue")[0]
    assert hit["snapshot_id"] is not None
    assert 0.85 <= hit["similarity"] <= 1.0


@pytest.mark.unit
def test_search_finds_a_house_actor_by_surname(resolver):
    """The LIKE prefilter is built from the canonical key's first token."""
    hits = _search(resolver, "Thomas Carper")
    assert [h["raw_name"] for h in hits] == ["Thomas R Carper"]


@pytest.mark.unit
def test_search_finds_a_fed_speaker(resolver):
    hits = _search(resolver, "Jerome Powell")
    assert [h["raw_name"] for h in hits] == ["Jerome H Powell"]
    assert hits[0]["category"] == "fed_speech"


@pytest.mark.unit
def test_search_ignores_snapshots_with_no_actor(resolver):
    """A clustering payload must not surface as an entity."""
    assert _search(resolver, "clustering") == []


@pytest.mark.unit
def test_name_scan_skips_an_empty_actor(snapshot_engine):
    """A Fed speech with no scraped speaker is not a nameless entity."""
    with snapshot_engine.connect() as conn:
        names = {row[0] for row in conn.execute(text(SNAPSHOT_NAME_SCAN_SQL))}
    assert "" not in names
    assert None not in names


@pytest.mark.unit
def test_retired_senator_shape_no_longer_resolves(resolver):
    """The pre-#477 `senator`-key payload shape is a dead end now, on purpose.

    Before ``snapshot_actor_col_20260914``, ``COALESCE(payload ->> 'actor',
    payload ->> 'senator')`` kept this shape resolvable — necessary at the
    time because griddb held 5,000 live rows written before #477 fixed
    ``parse_datasets``, all under the `senator` key. Confirmed on griddb
    2026-09-14 (that migration's docstring): 0 rows carry `senator` any
    longer. ``actor_name`` is only ever backfilled from `actor`, so a row
    that never had that key gets no ``actor_name`` and this source silently
    stops contributing it — the same "silently" that made the original bug
    (#477/#479) costly, but this time deliberate and pinned by this test
    rather than accidental and undiscovered, because the shape it drops is
    confirmed to have zero live rows.
    """
    assert _search(resolver, "Thomas Tuberville") == []


@pytest.mark.unit
def test_opensanctions_name_key_is_not_read_as_an_actor(resolver):
    """`payload ->> 'name'` is deliberately excluded — see SNAPSHOT_SEARCH_SQL.

    That corpus is already loaded into ``actors`` by ``parse_opensanctions``,
    so reading it here too would let one source count as two domains in
    ``_compute_bridge_score``.
    """
    assert _search(resolver, "David Alfred Perdue") == []


@pytest.mark.unit
def test_unknown_name_returns_no_hits(resolver):
    assert _search(resolver, "Completely Unknown Person") == []


# ---------------------------------------------------------------------------
# Log level: a schema fault is an error, not a warning
# ---------------------------------------------------------------------------

class _FakeOrig(Exception):
    """Stand-in for a psycopg2 error carrying a SQLSTATE."""

    def __init__(self, pgcode: str, message: str = "") -> None:
        super().__init__(message)
        self.pgcode = pgcode


class _FakeDBAPIError(Exception):
    """Stand-in for a SQLAlchemy DBAPIError wrapping a driver error."""

    def __init__(self, message: str, orig: Exception | None = None) -> None:
        super().__init__(message)
        self.orig = orig


@pytest.mark.unit
@pytest.mark.parametrize("sqlstate", ["42703", "42883", "42P10"])
def test_sqlstate_schema_faults_are_recognised(sqlstate):
    exc = _FakeDBAPIError("boom", _FakeOrig(sqlstate))
    assert is_schema_fault(exc) is True


@pytest.mark.unit
@pytest.mark.parametrize(
    "message",
    [
        'column "actor" does not exist',
        'column "actor" of relation "analytical_snapshots" does not exist',
        "no such column: actor",
        'record "new" has no field "title"',
    ],
)
def test_missing_column_messages_are_schema_faults(message):
    """Covers drivers that expose no SQLSTATE, and the PL/pgSQL trigger form."""
    assert is_schema_fault(_FakeDBAPIError(message)) is True


@pytest.mark.unit
@pytest.mark.parametrize(
    "message",
    [
        'relation "wealth_flows" does not exist',
        "could not connect to server: Connection refused",
        "canceling statement due to statement timeout",
        "remaining connection slots are reserved",
    ],
)
def test_transient_and_missing_table_are_not_schema_faults(message):
    """An absent optional corpus is a runtime state, not a bug in the SQL."""
    assert is_schema_fault(_FakeDBAPIError(message)) is False


@pytest.fixture
def loguru_records():
    """Capture (level, message) pairs emitted during a test.

    ``caplog`` cannot be used: loguru does not route through stdlib logging.
    """
    records: list[tuple[str, str]] = []
    sink_id = logger.add(
        lambda msg: records.append(
            (msg.record["level"].name, msg.record["message"])
        ),
        level="WARNING",
    )
    try:
        yield records
    finally:
        logger.remove(sink_id)


@pytest.mark.unit
def test_schema_fault_logs_at_error(loguru_records):
    """The fault that hid for months must reach errors.jsonl."""
    log_query_failure(
        "analytical_snapshots name scan",
        _FakeDBAPIError('column "actor" does not exist'),
    )
    assert [level for level, _ in loguru_records] == ["ERROR"], loguru_records
    assert "analytical_snapshots name scan" in loguru_records[0][1]


@pytest.mark.unit
def test_transient_failure_stays_a_warning(loguru_records):
    """errors.jsonl keeps its signal (CLAUDE.md, "Log levels")."""
    log_query_failure(
        "analytical_snapshots name scan",
        _FakeDBAPIError("could not connect to server: Connection refused"),
    )
    assert [level for level, _ in loguru_records] == ["WARNING"], loguru_records


@pytest.mark.unit
def test_missing_optional_table_stays_a_warning(loguru_records):
    """A corpus that was never loaded must not read as a code bug."""
    log_query_failure(
        "wealth_flows entity search",
        _FakeDBAPIError('relation "wealth_flows" does not exist'),
    )
    assert [level for level, _ in loguru_records] == ["WARNING"], loguru_records


@pytest.mark.unit
def test_a_broken_snapshot_query_is_classified_as_a_schema_fault(
    resolver, loguru_records
):
    """End to end, against a real failing query rather than a crafted message.

    ``resolve()`` deliberately keeps going when one source fails — five other
    sources still carry signal — so the guarantee is visibility, not raising.
    This reproduces the production failure (a table without the column the
    statement names), then runs it through the handler ``resolve()`` uses.
    """
    with resolver.engine.begin() as conn:
        conn.execute(text("DROP TABLE analytical_snapshots"))
        conn.execute(text("CREATE TABLE analytical_snapshots (id INTEGER)"))

    with pytest.raises(Exception) as caught:
        _search(resolver, "David Perdue")

    assert is_schema_fault(caught.value) is True
    log_query_failure("analytical_snapshots entity search", caught.value)
    assert [level for level, _ in loguru_records] == ["ERROR"], loguru_records
