#!/usr/bin/env python3
"""Remove stored duplicate wealth_flows rows and add the natural-key unique index.

wealth_flows never had a unique key. Until GRID #1632 (2026-12-11) the daily
enrichment and the trial bridge wrote every flow again on each run: on
2026-12-11 griddb held 1,648,893 rows for 99,515 distinct flows. #1632 made
the writers skip stored flows and the readers collapse copies; this script
removes the stored copies and adds the unique index that makes "one row per
flow" a database guarantee, so overlapping writer runs can no longer both
insert (the writers use ON CONFLICT DO NOTHING).

A flow is one flow when its natural key matches: from_actor, to_entity,
amount_estimate, flow_date and implication, NULLs equal to NULLs (as GROUP BY
treats them, and as the readers collapse them). PostgreSQL 14 has no NULLS
NOT DISTINCT, so the index is on COALESCE() expressions (see KEY_COLUMNS).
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
count under the table lock differs. In ONE transaction it takes a SHARE ROW
EXCLUSIVE lock (writers wait, readers do not; lock_timeout 10 s, so it never
queues behind a running writer), re-checks, copies every row it will delete
into a backup table (wealth_flows_dupes_YYYYMMDD, refused if it exists),
deletes them, checks the counts, and creates the unique index. Any failed
check rolls everything back. VACUUM (ANALYZE) runs after the commit unless
--no-vacuum. A second run finds nothing to do.

To undo (only before writers rely on the index):
    DROP INDEX uq_wealth_flows_natural_key;
    INSERT INTO wealth_flows SELECT * FROM wealth_flows_dupes_YYYYMMDD;
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

INDEX_NAME = "uq_wealth_flows_natural_key"
# The natural key with NULLs made comparable. '' is never a valid actor id
# (from_actor references actors) or implication; NaN is never a flow amount;
# -infinity is never a flow date.
KEY_COLUMNS = (
    "COALESCE(from_actor, '')",
    "to_entity",
    "COALESCE(amount_estimate, 'NaN'::numeric)",
    "COALESCE(flow_date, '-infinity'::date)",
    "COALESCE(implication, '')",
)
_KEY = ", ".join(KEY_COLUMNS)
INDEX_SQL = f"CREATE UNIQUE INDEX {INDEX_NAME} ON wealth_flows ({_KEY})"

# Every row after the first (lowest id) of its key.
_DUPLICATE_IDS_SQL = f"""
    SELECT id FROM (
        SELECT id, row_number() OVER (PARTITION BY {_KEY} ORDER BY id) AS n
        FROM wealth_flows
    ) ranked
    WHERE n > 1
"""
_SURVEY_SQL = f"""
    SELECT count(*) AS rows,
           count(DISTINCT ({_KEY})) AS distinct_flows
    FROM wealth_flows
"""
# Keys whose copies disagree on anything but id and created_at: deleting
# those would lose information, so the script refuses.
_CONFLICTING_KEYS_SQL = f"""
    SELECT count(*) FROM (
        SELECT 1 FROM wealth_flows
        GROUP BY {_KEY}
        HAVING count(DISTINCT jsonb_build_array(confidence, evidence)) > 1   -- a NULL is a value here
    ) c
"""
_INDEX_EXISTS_SQL = "SELECT to_regclass(:name) IS NOT NULL"
_TABLE_EXISTS_SQL = "SELECT to_regclass(:name) IS NOT NULL"


class Refused(RuntimeError):
    """A check failed; nothing was changed."""


def default_backup_table(now: datetime | None = None) -> str:
    now = now or datetime.now(UTC)
    return f"wealth_flows_dupes_{now:%Y%m%d}"


def survey(conn: Any) -> dict[str, Any]:
    """Counts only; reads, never writes."""
    row = conn.execute(text(_SURVEY_SQL)).mappings().one()
    rows, distinct = int(row["rows"]), int(row["distinct_flows"])
    return {
        "rows": rows,
        "distinct_flows": distinct,
        "duplicates": rows - distinct,
        "conflicting_keys": int(conn.execute(text(_CONFLICTING_KEYS_SQL)).scalar()),
        "index_exists": bool(conn.execute(text(_INDEX_EXISTS_SQL), {"name": INDEX_NAME}).scalar()),
    }


def apply(conn: Any, *, expect_duplicates: int, backup_table: str) -> dict[str, Any]:
    """Delete the duplicates and create the index, inside the caller's transaction.

    Raises Refused (the caller rolls back) on any failed check.
    """
    if not backup_table.replace("_", "").isalnum() or not backup_table.startswith("wealth_flows_dupes_"):
        raise Refused(f"backup table name {backup_table!r} must be wealth_flows_dupes_<letters/digits>")
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SET LOCAL statement_timeout = '30min'"))
    conn.execute(text("LOCK TABLE wealth_flows IN SHARE ROW EXCLUSIVE MODE"))
    before = survey(conn)
    if before["conflicting_keys"]:
        raise Refused(f"{before['conflicting_keys']} flows have copies that differ in confidence or evidence")
    if before["duplicates"] == 0 and before["index_exists"]:
        return {"action": "nothing_to_do", "before": before, "after": before}
    if before["duplicates"] != expect_duplicates:
        raise Refused(f"expected {expect_duplicates} duplicates, found {before['duplicates']} under the lock")
    if conn.execute(text(_TABLE_EXISTS_SQL), {"name": backup_table}).scalar():
        raise Refused(f"backup table {backup_table} already exists")

    conn.execute(text(  # nosec B608 - backup_table checked above; no user SQL
        f"CREATE TABLE {backup_table} AS SELECT w.* FROM wealth_flows w "
        f"WHERE w.id IN ({_DUPLICATE_IDS_SQL})"
    ))
    backed_up = int(conn.execute(text(f"SELECT count(*) FROM {backup_table}")).scalar())  # nosec B608
    deleted = conn.execute(text(
        f"DELETE FROM wealth_flows WHERE id IN (SELECT id FROM {backup_table})"  # nosec B608
    )).rowcount
    if not (backed_up == deleted == before["duplicates"]):
        raise Refused(f"backed up {backed_up}, deleted {deleted}, expected {before['duplicates']}")
    if not before["index_exists"]:
        conn.execute(text(INDEX_SQL))
    after = survey(conn)
    if after["duplicates"] or after["rows"] != before["distinct_flows"] or not after["index_exists"]:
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
