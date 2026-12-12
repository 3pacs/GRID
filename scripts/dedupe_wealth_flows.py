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
delete rows on merge. Run from the deployed tree with its venv:

    cd /data/grid_v4/grid_release
    ../grid_venv-314/bin/python scripts/dedupe_wealth_flows.py              # dry run (default)
    ../grid_venv-314/bin/python scripts/dedupe_wealth_flows.py --apply --expect-duplicates N

--apply needs the duplicate count the dry run printed, and refuses if the
count under the table lock differs. In ONE transaction it waits at most
10 s to take a SHARE ROW EXCLUSIVE lock (lock_timeout: writers then wait
for this transaction, readers do not; if a writer holds the table longer,
the script gives up and changes nothing), checks that to_entity is NOT NULL
and that any existing object named uq_wealth_flows_natural_key is exactly
the expected valid unique index on wealth_flows (anything else is refused
before a change), re-checks the counts, copies every row it will delete
into a backup table (wealth_flows_dupes_YYYYMMDD, refused if it exists),
deletes them, checks the counts, and creates the index. Any failed check
rolls everything back. VACUUM (ANALYZE) runs after the commit unless
--no-vacuum. A second run finds nothing to do.

To undo (before anything relies on the index):
    DROP INDEX uq_wealth_flows_natural_key;
    INSERT INTO wealth_flows SELECT * FROM wealth_flows_dupes_YYYYMMDD;
"""

from __future__ import annotations

import argparse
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


def apply(conn: Any, *, expect_duplicates: int, backup_table: str) -> dict[str, Any]:
    """Delete the duplicates and create the index, inside the caller's transaction.

    Raises Refused (the caller rolls back) on any failed check; every check
    that can refuse runs before the first change.
    """
    if not re.fullmatch(r"wealth_flows_dupes_[a-z0-9_]+", backup_table):
        raise Refused(f"backup table name {backup_table!r} must be wealth_flows_dupes_<a-z0-9_>")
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
    if before["index"] == "absent":
        conn.execute(text(INDEX_SQL))
    after = survey(conn)
    if (after["duplicates"] or after["rows"] != before["distinct_flows"]
            or after["distinct_flows"] != before["distinct_flows"] or after["index"] != "valid"):
        raise Refused(f"after the delete: {after}")
    return {"action": "applied", "backup_table": backup_table, "deleted": deleted,
            "before": before, "after": after}


def vacuum(engine: Any) -> None:
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text("VACUUM (ANALYZE) wealth_flows"))


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="Delete the duplicates and create the index.")
    parser.add_argument("--expect-duplicates", type=int,
                        help="Required with --apply: the duplicate count the dry run printed.")
    parser.add_argument("--backup-table", default=None, help="Default wealth_flows_dupes_<UTC date>.")
    parser.add_argument("--no-vacuum", action="store_true", help="Skip VACUUM (ANALYZE) after the commit.")
    parser.add_argument("--db-url", default=None, help="Default: config.settings.DB_URL.")
    args = parser.parse_args(argv)
    if args.apply and args.expect_duplicates is None:
        parser.error("--apply needs --expect-duplicates N (the count the dry run printed)")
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
        if not args.apply:
            with engine.connect() as conn:
                conn.execute(text("SET TRANSACTION READ ONLY"))
                report = {"action": "dry_run", **survey(conn)}
            print(json.dumps(report, indent=2))
            return 0
        try:
            with engine.begin() as conn:
                report = apply(conn, expect_duplicates=args.expect_duplicates,
                               backup_table=args.backup_table or default_backup_table())
        except Refused as exc:
            print(json.dumps({"action": "refused", "reason": str(exc), "changed": False}, indent=2))
            return 2
        if report["action"] == "applied" and not args.no_vacuum:
            vacuum(engine)
            report["vacuumed"] = True
        print(json.dumps(report, indent=2))
        return 0
    finally:
        engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
