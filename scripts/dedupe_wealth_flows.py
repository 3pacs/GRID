#!/usr/bin/env python3
"""Remove stored duplicate wealth_flows rows and add the natural-key unique index.

wealth_flows never had a unique key. Until GRID #1632 (2026-12-11) the daily
enrichment and the trial bridge wrote every flow again on each run: on
2026-12-11 griddb held 1,648,893 rows for 99,515 distinct flows. #1632 made
the writers skip stored flows and the readers collapse copies; this script
removes the stored copies and adds a unique index, so "one row per flow" is a
database guarantee and two overlapping writer runs can no longer both insert
(the second insert fails instead of duplicating; switching the writers to an
explicit ON CONFLICT on this index is a follow-up that lands with an
alembic migration recording the index, after this script has been applied).

A flow is one flow when its natural key matches: from_actor, to_entity,
amount_estimate, flow_date and implication, with NULL equal to NULL and to
nothing else, exactly as GROUP BY and the readers treat it. The survey, the
delete and every count group and partition on those five columns themselves.
PostgreSQL 14 has no NULLS NOT DISTINCT, so the index stores, for each
nullable column, both ``col IS NULL`` and ``COALESCE(col, sentinel)``
(INDEX_EXPRESSIONS): a NULL and a literal equal to the sentinel differ in the
first part, so the index never merges two keys the readers keep apart.
to_entity is NOT NULL (checked in the catalog before anything changes).
Within each key the lowest id is kept. Copies of a flow must agree on
confidence and evidence; if any key's copies differ the script refuses, so
nothing but a repeat is ever deleted.

This is an operator script, run by hand. It is NOT an alembic migration on
purpose: GRID's deploy runs ``alembic upgrade head``, so a migration would
delete rows on merge. It has four modes; only the owner runs the last three.

Runbook (owner-only window: Anik runs it on grid-svr, outside Hermes's daily
enrichment, with no other agent or job writing wealth_flows):

    cd /data/grid_v4/grid_release
    PY=../grid_venv-314/bin/python

1. Dry run (default, read-only transaction). Note ``duplicates`` (N):
       $PY scripts/dedupe_wealth_flows.py
2. Apply:
       $PY scripts/dedupe_wealth_flows.py --apply --expect-duplicates N
   In ONE transaction it waits at most 10 s to take a SHARE ROW EXCLUSIVE
   lock (lock_timeout is an upper bound on acquiring the lock: writers then
   wait for this transaction, readers do not; if a writer holds the table
   longer, the script gives up and changes nothing), checks that to_entity
   is NOT NULL and that any existing object named uq_wealth_flows_natural_key
   is exactly the expected valid unique index on wealth_flows (anything else
   is refused before a change), re-checks the counts, copies every row it
   will delete into a backup table (wealth_flows_dupes_YYYYMMDD, refused if
   it exists), deletes them, checks the counts, and creates the index. Any
   failed check rolls everything back. The JSON it prints right after the
   COMMIT is the receipt: keep the backup table name, the before/after
   counts, ``"index": "valid"``, ``backup_table`` (schema-qualified),
   ``backup_rows`` and ``backup_digest`` before any other step: the digest
   (sha256 over every backup row's canonical text in id order, see
   table_digest) is what a restore checks to know it is this apply's
   backup. Apply never runs VACUUM. A second apply finds nothing to do.
   From here until the writers move to an explicit ON CONFLICT on this
   index (a follow-up), a writer run that overlaps another and writes a
   flow the other already stored fails on the index instead of storing it
   twice; sequential runs skip stored flows as before.
3. Maintenance, separately and only after step 2's receipt is kept:
       $PY scripts/dedupe_wealth_flows.py --vacuum
   VACUUM (ANALYZE) outside any transaction. If it fails, the cleanup is
   still committed: never re-run --apply because a VACUUM failed.
4. Undo, only if needed. Pause the writers first, then:
       $PY scripts/dedupe_wealth_flows.py --restore --backup-table SCHEMA.wealth_flows_dupes_YYYYMMDD \
           --expect-restore N --expect-digest sha256:...
   with the receipt's backup_table, backup_rows and backup_digest. In ONE
   transaction it waits at most 10 s for an EXCLUSIVE lock on wealth_flows
   (writers blocked; plain reads still allowed during the checks) and takes
   a SHARE lock on the backup; checks the backup's qualified name, columns
   and row count (= N), that none of its ids is already in wealth_flows,
   and that its digest is the receipt's (a backup of the same shape and
   count whose rows differ is refused here); checks that the index is
   exactly the expected valid index; only then drops it, reinserts the
   backup rows by explicit columns, and checks the row delta (= N), the
   digest of the rows now in wealth_flows under the backup's ids, and that
   the index is gone, before COMMIT.
   READS STOP TOO. After the prechecks, the non-concurrent DROP INDEX
   requests ACCESS EXCLUSIVE on wealth_flows. New reads (grid-api
   included) can start waiting as soon as this upgrade queues. Once
   granted, it blocks reads until COMMIT or ROLLBACK, including during the
   reinsertion and the verification after it. The 2026-12-13 rehearsal on
   a production-sized copy (1.55M rows put back) saw reads blocked ~45 s
   of a 52 s restore; that is an observation, not a production bound.
   lock_timeout (10 s) limits each lock acquisition wait; it does not
   limit how long a granted lock is held. If the upgrade times out, the
   transaction rolls back without changes, but queued readers may already
   have waited.
   Any error rolls back, so the rows and the index stay as they were. The
   backup table is kept; drop it by hand only after the restore is checked.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

TABLE = "wealth_flows"
INDEX_NAME = "uq_wealth_flows_natural_key"
KEY_COLUMNS = ("from_actor", "to_entity", "amount_estimate", "flow_date", "implication")
_KEY = ", ".join(KEY_COLUMNS)
# NULL-aware index key: for each nullable column the NULL flag and the value
# (the sentinel only fills the value slot of a NULL; the flag tells them apart).
INDEX_EXPRESSIONS = (
    "(from_actor IS NULL)", "COALESCE(from_actor, ''::text)",
    "to_entity",
    "(amount_estimate IS NULL)", "COALESCE(amount_estimate, (0)::numeric)",
    "(flow_date IS NULL)", "COALESCE(flow_date, '-infinity'::date)",
    "(implication IS NULL)", "COALESCE(implication, ''::text)",
)
INDEX_SQL = f"CREATE UNIQUE INDEX {INDEX_NAME} ON {TABLE} ({', '.join(INDEX_EXPRESSIONS)})"

# Every row after the first (lowest id) of its key. PARTITION BY and GROUP BY
# put NULLs together, as the readers do.
_DUPLICATE_IDS_SQL = f"""
    SELECT id FROM (
        SELECT id, row_number() OVER (PARTITION BY {_KEY} ORDER BY id) AS n
        FROM wealth_flows
    ) ranked
    WHERE n > 1
"""
_SURVEY_SQL = f"""
    SELECT (SELECT count(*) FROM wealth_flows) AS rows,
           (SELECT count(*) FROM (SELECT 1 FROM wealth_flows GROUP BY {_KEY}) k) AS distinct_flows
"""
# Keys whose copies disagree on anything but id and created_at: deleting
# those would lose information, so the script refuses. jsonb_build_array
# keeps a NULL distinct from every value.
_CONFLICTING_KEYS_SQL = f"""
    SELECT count(*) FROM (
        SELECT 1 FROM wealth_flows
        GROUP BY {_KEY}
        HAVING count(DISTINCT jsonb_build_array(confidence, evidence)) > 1
    ) c
"""
# The object named INDEX_NAME in wealth_flows' schema, if any, and what it is.
_INDEX_CATALOG_SQL = """
    SELECT c.oid, c.relkind, i.indrelid = 'wealth_flows'::regclass AS on_table,
           i.indisunique, i.indisvalid, i.indisready, i.indpred IS NULL AS whole_table,
           i.indnkeyatts, i.indnatts, pg_get_indexdef(c.oid) AS definition
    FROM pg_class c
    LEFT JOIN pg_index i ON i.indexrelid = c.oid
    WHERE c.relname = :name
      AND c.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = 'wealth_flows'::regclass)
"""
_INDEX_COLUMN_SQL = "SELECT pg_get_indexdef(:oid, :k, true)"
_TO_ENTITY_NOT_NULL_SQL = """
    SELECT attnotnull FROM pg_attribute
    WHERE attrelid = 'wealth_flows'::regclass AND attname = 'to_entity' AND NOT attisdropped
"""
_TABLE_EXISTS_SQL = "SELECT to_regclass(:name) IS NOT NULL"
# The columns restore copies, by name, in table order; the backup must match
# wealth_flows column for column (names and types).
COLUMNS = ("id", "from_actor", "to_entity", "amount_estimate", "confidence",
           "evidence", "flow_date", "implication", "created_at")
_COLUMNS = ", ".join(COLUMNS)
_TABLE_COLUMNS_SQL = """
    SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
    WHERE attrelid = CAST(:table AS regclass) AND attnum > 0 AND NOT attisdropped
    ORDER BY attnum
"""
# A table's schema-qualified name, as the catalog resolves it.
_QUALIFIED_TABLE_SQL = """
    SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname)
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = to_regclass(:name)
"""
# One canonical text per row: a JSON array of COLUMNS in that order, as
# PostgreSQL renders it with TimeZone UTC (jsonb text has no raw newline, so
# newline-separated lines are unambiguous).
_ROW_TEXT_SQL = f"jsonb_build_array({_COLUMNS})::text"

# The index, schema-qualified in wealth_flows' own schema (never another
# schema's same-named object on the search_path).
_QUALIFIED_INDEX_SQL = """
    SELECT quote_ident(n.nspname) || '.' || quote_ident(:name)
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = 'wealth_flows'::regclass
"""


class Refused(RuntimeError):
    """A check failed; nothing was changed."""


def default_backup_table(now: datetime | None = None) -> str:
    now = now or datetime.now(UTC)
    return f"wealth_flows_dupes_{now:%Y%m%d}"


def _normalise(expr: str) -> str:
    """One spelling for an index column, whatever parentheses PostgreSQL prints."""
    return re.sub(r"[()\s]", "", expr)


def index_state(conn: Any) -> str:
    """'absent', 'valid' (exactly the expected unique index) or 'incompatible: <why>'."""
    rows = conn.execute(text(_INDEX_CATALOG_SQL), {"name": INDEX_NAME}).mappings().all()
    if not rows:
        return "absent"
    r = rows[0]
    if r["relkind"] != "i" or not r["on_table"]:
        return "incompatible: not an index on wealth_flows"
    if not (r["indisunique"] and r["indisvalid"] and r["indisready"] and r["whole_table"]):
        return "incompatible: not a valid, ready, whole-table unique index"
    if r["indnkeyatts"] != len(INDEX_EXPRESSIONS) or r["indnatts"] != len(INDEX_EXPRESSIONS):
        return "incompatible: wrong number of key columns"
    got = [conn.execute(text(_INDEX_COLUMN_SQL), {"oid": r["oid"], "k": k}).scalar()
           for k in range(1, len(INDEX_EXPRESSIONS) + 1)]
    if [_normalise(g or "") for g in got] != [_normalise(e) for e in INDEX_EXPRESSIONS]:
        return "incompatible: key expressions differ: " + "; ".join(str(g) for g in got)
    if " USING btree " not in r["definition"]:
        return "incompatible: not a btree index"
    return "valid"


def survey(conn: Any) -> dict[str, Any]:
    """Counts and the index state; reads, never writes."""
    row = conn.execute(text(_SURVEY_SQL)).mappings().one()
    rows, distinct = int(row["rows"]), int(row["distinct_flows"])
    return {
        "rows": rows,
        "distinct_flows": distinct,
        "duplicates": rows - distinct,
        "conflicting_keys": int(conn.execute(text(_CONFLICTING_KEYS_SQL)).scalar()),
        "index": index_state(conn),
    }


def _check_backup_name(backup_table: str, *, qualified: bool = False) -> None:
    if qualified:
        if not re.fullmatch(r"[a-z_][a-z0-9_]*\.wealth_flows_dupes_[a-z0-9_]+", backup_table):
            raise Refused(f"backup table name {backup_table!r} must be <schema>.wealth_flows_dupes_<a-z0-9_>, "
                          "as apply's receipt printed it")
    elif not re.fullmatch(r"wealth_flows_dupes_[a-z0-9_]+", backup_table):
        raise Refused(f"backup table name {backup_table!r} must be wealth_flows_dupes_<a-z0-9_>")


def table_digest(conn: Any, from_sql: str) -> tuple[int, str]:
    """(rows, 'sha256:<hex>') over the rows of ``from_sql`` in id order.

    sha256 of each row's canonical text (_ROW_TEXT_SQL) followed by a newline,
    streamed in id order. Runs inside the caller's transaction and sets its
    TimeZone to UTC first, so created_at renders the same way every time.
    ``from_sql`` is a table name or subquery built by this module, never input.
    """
    conn.execute(text("SET LOCAL TimeZone = 'UTC'"))
    digest, rows = hashlib.sha256(), 0
    result = conn.execute(text(  # nosec B608 - built here
        f"SELECT {_ROW_TEXT_SQL} FROM {from_sql} ORDER BY id").execution_options(stream_results=True))
    for (line,) in result:
        digest.update(line.encode("utf-8") + b"\n")
        rows += 1
    return rows, "sha256:" + digest.hexdigest()


def apply(conn: Any, *, expect_duplicates: int, backup_table: str) -> dict[str, Any]:
    """Delete the duplicates and create the index, inside the caller's transaction.

    Raises Refused (the caller rolls back) on any failed check; every check
    that can refuse runs before the first change.
    """
    _check_backup_name(backup_table)
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SET LOCAL statement_timeout = '30min'"))
    conn.execute(text("LOCK TABLE wealth_flows IN SHARE ROW EXCLUSIVE MODE"))
    if not conn.execute(text(_TO_ENTITY_NOT_NULL_SQL)).scalar():
        raise Refused("wealth_flows.to_entity is not NOT NULL; the index key assumes it is")
    before = survey(conn)
    if before["index"].startswith("incompatible"):
        raise Refused(f"{INDEX_NAME} exists but is {before['index']}")
    if before["conflicting_keys"]:
        raise Refused(f"{before['conflicting_keys']} flows have copies that differ in confidence or evidence")
    if before["duplicates"] == 0 and before["index"] == "valid":
        return {"action": "nothing_to_do", "before": before, "after": before}
    if before["duplicates"] != expect_duplicates:
        raise Refused(f"expected {expect_duplicates} duplicates, found {before['duplicates']} under the lock")
    if conn.execute(text(_TABLE_EXISTS_SQL), {"name": backup_table}).scalar():
        raise Refused(f"backup table {backup_table} already exists")

    conn.execute(text(  # nosec B608 - backup_table matched above; no user SQL
        f"CREATE TABLE {backup_table} AS SELECT w.* FROM wealth_flows w "
        f"WHERE w.id IN ({_DUPLICATE_IDS_SQL})"
    ))
    backed_up = int(conn.execute(text(f"SELECT count(*) FROM {backup_table}")).scalar())  # nosec B608
    deleted = conn.execute(text(
        f"DELETE FROM wealth_flows WHERE id IN (SELECT id FROM {backup_table})"  # nosec B608
    )).rowcount
    if not (backed_up == deleted == before["duplicates"]):
        raise Refused(f"backed up {backed_up}, deleted {deleted}, expected {before['duplicates']}")
    qualified = conn.execute(text(_QUALIFIED_TABLE_SQL), {"name": backup_table}).scalar()
    digest_rows, digest = table_digest(conn, qualified)
    if digest_rows != backed_up:
        raise Refused(f"digest read {digest_rows} backup rows, expected {backed_up}")
    if before["index"] == "absent":
        conn.execute(text(INDEX_SQL))
    after = survey(conn)
    if (after["duplicates"] or after["rows"] != before["distinct_flows"]
            or after["distinct_flows"] != before["distinct_flows"] or after["index"] != "valid"):
        raise Refused(f"after the delete: {after}")
    return {"action": "applied", "backup_table": qualified, "backup_rows": backed_up,
            "backup_digest": digest, "deleted": deleted, "before": before, "after": after}


def restore(conn: Any, *, backup_table: str, expect_rows: int, expect_digest: str) -> dict[str, Any]:
    """Undo apply inside the caller's transaction: drop the index, put the backup rows back.

    ``backup_table``, ``expect_rows`` and ``expect_digest`` are apply's
    receipt: backup_table (schema-qualified), backup_rows, backup_digest.
    Raises Refused (the caller rolls back) on any failed check; every check
    on the backup, its digest included, runs before the DROP INDEX. A
    failure after it (the insert, or a count or digest check) also rolls
    back, so the rows and the index are left exactly as they were.

    Locks: EXCLUSIVE on wealth_flows blocks writers while plain reads go on
    through the prechecks. The DROP INDEX then requests ACCESS EXCLUSIVE:
    new reads can queue behind that request before it is granted, and once
    granted it blocks reads until the caller commits or rolls back.
    lock_timeout bounds each acquisition wait, not how long a granted lock
    is held; a timed-out upgrade rolls back unchanged, but queued readers
    may already have waited.
    """
    _check_backup_name(backup_table, qualified=True)
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", expect_digest):
        raise Refused(f"expected digest {expect_digest!r} must be sha256:<64 hex>, as apply's receipt printed it")
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SET LOCAL statement_timeout = '30min'"))
    conn.execute(text("LOCK TABLE wealth_flows IN EXCLUSIVE MODE"))
    if not conn.execute(text(_TABLE_EXISTS_SQL), {"name": backup_table}).scalar():
        raise Refused(f"backup table {backup_table} does not exist")
    conn.execute(text(f"LOCK TABLE {backup_table} IN SHARE MODE"))  # nosec B608 - name matched above
    live = [tuple(r) for r in conn.execute(text(_TABLE_COLUMNS_SQL), {"table": "wealth_flows"})]
    backup = [tuple(r) for r in conn.execute(text(_TABLE_COLUMNS_SQL), {"table": backup_table})]
    if [c for c, _ in live] != list(COLUMNS) or backup != live:
        raise Refused(f"columns differ: wealth_flows {live}, {backup_table} {backup}")
    counts = conn.execute(text(  # nosec B608 - name matched above
        f"SELECT count(*) AS n, count(DISTINCT id) AS ids, "
        f"count(*) FILTER (WHERE id IN (SELECT id FROM wealth_flows)) AS present "
        f"FROM {backup_table}"
    )).mappings().one()
    if counts["n"] != expect_rows:
        raise Refused(f"expected {expect_rows} rows in {backup_table}, found {counts['n']}")
    if counts["ids"] != counts["n"] or counts["present"]:
        raise Refused(f"{backup_table}: {counts['n']} rows, {counts['ids']} distinct ids, "
                      f"{counts['present']} ids already in wealth_flows")
    digest_rows, digest = table_digest(conn, backup_table)
    if digest_rows != expect_rows or digest != expect_digest:
        raise Refused(f"{backup_table} digest is {digest} over {digest_rows} rows, "
                      f"not the receipt's {expect_digest}: not this apply's backup")
    state = index_state(conn)
    if state != "valid":
        raise Refused(f"{INDEX_NAME} is {state}, not the expected valid index")
    rows_before = int(conn.execute(text("SELECT count(*) FROM wealth_flows")).scalar())

    # DROP INDEX requests ACCESS EXCLUSIVE: new reads may queue behind the request,
    # and once granted it blocks reads until COMMIT or ROLLBACK.
    conn.execute(text("DROP INDEX " + conn.execute(text(_QUALIFIED_INDEX_SQL), {"name": INDEX_NAME}).scalar()))
    inserted = conn.execute(text(  # nosec B608 - name matched above; fixed column list
        f"INSERT INTO wealth_flows ({_COLUMNS}) SELECT {_COLUMNS} FROM {backup_table} ORDER BY id"
    )).rowcount
    rows_after = int(conn.execute(text("SELECT count(*) FROM wealth_flows")).scalar())
    after = index_state(conn)
    if not (inserted == rows_after - rows_before == expect_rows) or after != "absent":
        raise Refused(f"inserted {inserted}, rows {rows_before} -> {rows_after}, index {after}; "
                      f"expected {expect_rows} and absent")
    # The rows now under the backup's ids must be the backup, byte for byte.
    put_back = table_digest(conn, f"(SELECT {_COLUMNS} FROM wealth_flows "  # nosec B608 - name matched above
                                  f"WHERE id IN (SELECT id FROM {backup_table})) restored")
    if put_back != (expect_rows, expect_digest):
        raise Refused(f"restored rows digest {put_back[1]} over {put_back[0]} rows, expected {expect_digest}")
    return {"action": "restored", "backup_table": backup_table, "restored": inserted,
            "rows_before": rows_before, "rows_after": rows_after, "index": after,
            "digest": expect_digest, "backup_kept": True}


def vacuum(engine: Any) -> None:
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text("VACUUM (ANALYZE) wealth_flows"))


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="Delete the duplicates and create the index.")
    mode.add_argument("--vacuum", action="store_true", help="Only VACUUM (ANALYZE) wealth_flows.")
    mode.add_argument("--restore", action="store_true", help="Undo --apply from its backup table.")
    parser.add_argument("--expect-duplicates", type=int,
                        help="Required with --apply: the duplicate count the dry run printed.")
    parser.add_argument("--expect-restore", type=int,
                        help="Required with --restore: apply's receipt 'backup_rows'.")
    parser.add_argument("--expect-digest", default=None,
                        help="Required with --restore: apply's receipt 'backup_digest' (sha256:...).")
    parser.add_argument("--backup-table", default=None,
                        help="--apply: default wealth_flows_dupes_<UTC date>. Required with --restore: "
                             "the receipt's schema-qualified 'backup_table'.")
    parser.add_argument("--db-url", default=None, help="Default: config.settings.DB_URL.")
    args = parser.parse_args(argv)
    if args.apply and args.expect_duplicates is None:
        parser.error("--apply needs --expect-duplicates N (the count the dry run printed)")
    if args.restore and None in (args.backup_table, args.expect_restore, args.expect_digest):
        parser.error("--restore needs --backup-table SCHEMA.NAME, --expect-restore N and --expect-digest "
                     "(all three from apply's receipt)")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.db_url:
        url = args.db_url
    else:
        from config import settings
        url = settings.DB_URL
    engine = create_engine(url)
    try:
        if args.vacuum:
            vacuum(engine)
            print(json.dumps({"action": "vacuumed"}, indent=2))
            return 0
        if not (args.apply or args.restore):
            with engine.connect() as conn:
                conn.execute(text("SET TRANSACTION READ ONLY"))
                report = {"action": "dry_run", **survey(conn)}
            print(json.dumps(report, indent=2))
            return 0
        try:
            with engine.begin() as conn:
                if args.apply:
                    report = apply(conn, expect_duplicates=args.expect_duplicates,
                                   backup_table=args.backup_table or default_backup_table())
                else:
                    report = restore(conn, backup_table=args.backup_table, expect_rows=args.expect_restore,
                                     expect_digest=args.expect_digest)
        except Refused as exc:
            print(json.dumps({"action": "refused", "reason": str(exc), "changed": False}, indent=2))
            return 2
        # Committed: print the receipt at once (nothing else runs after it).
        print(json.dumps(report, indent=2), flush=True)
        return 0
    finally:
        engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
