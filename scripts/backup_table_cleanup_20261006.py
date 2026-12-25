#!/usr/bin/env python3
"""Deferred backup-table cleanup (vault 2026-09-30, codex__ANIK__grid-owner-addenda-and-evals-sequence-20260930).

Exports four named backup/rebuild tables to gzip CSV with a recorded SHA-256, then drops only
those tables -- never anything matching ``*_quarantine_*`` or any other name. Four modes, run in
this order on grid-svr:

* ``backup``  -- export each table that still exists; write a manifest recording row count, file
  path and SHA-256. Touches no table's rows, reads only.
* ``dry-run`` -- print what ``execute`` would do. Touches nothing, needs no manifest.
* ``execute`` -- refuses any table whose backup is missing, unverified, or whose row count has
  changed since ``backup`` ran; otherwise drops it, one table per transaction.
* ``verify``  -- after ``execute``, confirms every named table is gone and every backup file's
  SHA-256 still matches the manifest.

Precondition (operator, not checked here): run ``backup`` no earlier than the first time the new
regime state has appeared in a successful nightly backup (grid-pg-backup). Confirm that separately
before running this script; it is not something this script can see from inside the database.

Usage (on grid-svr, GRID repo root, inside its venv):
    python scripts/backup_table_cleanup_20261006.py backup  --out-dir /var/backups/grid/table-cleanup-20261006
    python scripts/backup_table_cleanup_20261006.py dry-run --out-dir /var/backups/grid/table-cleanup-20261006
    python scripts/backup_table_cleanup_20261006.py execute --out-dir /var/backups/grid/table-cleanup-20261006
    python scripts/backup_table_cleanup_20261006.py verify  --out-dir /var/backups/grid/table-cleanup-20261006

``--db-url`` overrides ``config.settings.DB_URL``; tests use it, production should not.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import sys
from pathlib import Path

from psycopg2 import sql as pg_sql
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

# Hard allowlist, never derived from a pattern match. A table name reaches raw SQL only after
# `_assert_allowed` confirms it is one of these four literal strings -- never user input, and
# a `*_quarantine_*` table can never be added here by accident (see `_assert_allowed`).
ALLOWED_TABLES: tuple[str, ...] = (
    "regime_state_vectors_rebuild_20260929",
    "regime_state_vectors_backup_20260929",
    "ticker_metrics_daily_adr_ratio_fix_backup_20260928",
    "ticker_metrics_daily_adr_ratio_fix2_backup_20260929",
)

MANIFEST_NAME = "manifest.json"


def _engine(db_url: str | None) -> Engine:
    if db_url:
        return create_engine(db_url)
    from config import settings  # local import: only needed for a real run, not tests

    return create_engine(settings.DB_URL)


def _assert_allowed(table: str) -> None:
    if table not in ALLOWED_TABLES:
        raise ValueError(f"{table!r} is not one of the four allowed tables; refusing")
    if "quarantine" in table:
        # Belt and suspenders: unreachable given ALLOWED_TABLES above, but a future edit to
        # that tuple must never be able to make this script touch a quarantine table.
        raise ValueError(f"{table!r} looks like a quarantine table; refusing")


def _table_exists(engine: Engine, table: str) -> bool:
    _assert_allowed(table)
    with engine.connect() as conn:
        result = conn.execute(
            text("SELECT to_regclass(:qualified) IS NOT NULL AS table_exists"),
            {"qualified": f"public.{table}"},
        ).one()
        return bool(result.table_exists)


def _row_count(engine: Engine, table: str) -> int:
    # Table name is checked against the allowlist, then quoted as an identifier by
    # psycopg2's sql.Identifier -- never interpolated into the SQL text itself.
    _assert_allowed(table)
    raw = engine.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(
                pg_sql.SQL("SELECT count(*) FROM {}").format(pg_sql.Identifier(table))
            )
            return cur.fetchone()[0]
    finally:
        raw.close()


def _export_table(engine: Engine, table: str, out_dir: Path) -> dict:
    _assert_allowed(table)
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = out_dir / f"{table}.csv.gz"
    raw = engine.raw_connection()
    try:
        with raw.cursor() as cur, gzip.open(csv_path, "wb") as fh:
            copy_sql = pg_sql.SQL(
                "COPY {} TO STDOUT WITH (FORMAT csv, HEADER true)"
            ).format(pg_sql.Identifier(table))
            cur.copy_expert(copy_sql.as_string(cur), fh)
    finally:
        raw.close()
    sha256 = hashlib.sha256(csv_path.read_bytes()).hexdigest()
    return {
        "table": table,
        "csv_path": str(csv_path),
        "sha256": sha256,
        "row_count": _row_count(engine, table),
    }


def _load_manifest(out_dir: Path) -> dict:
    path = out_dir / MANIFEST_NAME
    if not path.exists():
        raise FileNotFoundError(f"no manifest at {path}; run 'backup' first")
    return json.loads(path.read_text(encoding="utf-8"))


def _file_sha256_matches(entry: dict) -> bool:
    path = Path(entry["csv_path"])
    if not path.exists():
        return False
    return hashlib.sha256(path.read_bytes()).hexdigest() == entry["sha256"]


def cmd_backup(engine: Engine, out_dir: Path) -> int:
    entries = []
    for table in ALLOWED_TABLES:
        if not _table_exists(engine, table):
            print(f"SKIP {table}: does not exist (already dropped, or never existed)")
            continue
        entry = _export_table(engine, table, out_dir)
        print(
            f"BACKED UP {table}: {entry['row_count']} rows -> {entry['csv_path']} "
            f"sha256={entry['sha256']}"
        )
        entries.append(entry)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / MANIFEST_NAME).write_text(
        json.dumps({"tables": entries}, indent=2), encoding="utf-8"
    )
    print(f"Manifest written: {out_dir / MANIFEST_NAME}")
    return 0


def cmd_dry_run(engine: Engine, out_dir: Path) -> int:
    del out_dir  # dry-run needs no manifest; it only reads live table state
    for table in ALLOWED_TABLES:
        if _table_exists(engine, table):
            print(f"WOULD DROP {table}: {_row_count(engine, table)} rows")
        else:
            print(f"WOULD SKIP {table}: does not exist")
    print("Dry run only. Nothing was changed.")
    return 0


def cmd_execute(engine: Engine, out_dir: Path) -> int:
    try:
        manifest = _load_manifest(out_dir)
    except FileNotFoundError as exc:
        print(f"REFUSING: {exc}")
        return 1
    backed_up = {entry["table"]: entry for entry in manifest["tables"]}
    for table in ALLOWED_TABLES:
        _assert_allowed(table)
        if not _table_exists(engine, table):
            print(f"SKIP {table}: already gone")
            continue
        entry = backed_up.get(table)
        if entry is None or not _file_sha256_matches(entry):
            print(
                f"REFUSING {table}: no verified backup in the manifest; run 'backup' again"
            )
            return 1
        current_rows = _row_count(engine, table)
        if current_rows != entry["row_count"]:
            print(
                f"REFUSING {table}: row count changed since backup "
                f"({entry['row_count']} -> {current_rows}); re-run 'backup'"
            )
            return 1
        raw = engine.raw_connection()
        try:
            with raw.cursor() as cur:
                cur.execute(
                    pg_sql.SQL("DROP TABLE {}").format(pg_sql.Identifier(table))
                )
            raw.commit()
        except Exception:
            raw.rollback()
            raise
        finally:
            raw.close()
        print(f"DROPPED {table} ({current_rows} rows; backup at {entry['csv_path']})")
    return 0


def cmd_verify(engine: Engine, out_dir: Path) -> int:
    manifest = _load_manifest(out_dir)
    ok = True
    for entry in manifest["tables"]:
        table = entry["table"]
        _assert_allowed(table)
        if _table_exists(engine, table):
            print(f"FAIL {table}: still exists")
            ok = False
            continue
        if not _file_sha256_matches(entry):
            print(
                f"FAIL {table}: backup file missing or sha256 mismatch ({entry['csv_path']})"
            )
            ok = False
            continue
        print(f"OK {table}: dropped, backup verified at {entry['csv_path']}")
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("mode", choices=["backup", "dry-run", "execute", "verify"])
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument(
        "--db-url", default=None, help="override config.settings.DB_URL; tests only"
    )
    args = parser.parse_args(argv)

    engine = _engine(args.db_url)
    dispatch = {
        "backup": cmd_backup,
        "dry-run": cmd_dry_run,
        "execute": cmd_execute,
        "verify": cmd_verify,
    }
    return dispatch[args.mode](engine, args.out_dir)


if __name__ == "__main__":
    sys.exit(main())
