#!/usr/bin/env python3
"""Deferred backup-table cleanup: export four named leftover tables, then drop only those four.

The four names are a literal allowlist (:data:`ALLOWED_TABLES`). Nothing else can be named, and a
``*_quarantine_*`` table can never be reached. Every statement names its table as ``public."<name>"``,
so a same-name table in another schema or a temporary table is never read, locked or dropped.

Four modes, run in this order on the database host by an operator the owner has authorized:

* ``backup``  -- into a NEW directory (an existing one is refused, so an earlier backup is never
  overwritten). In one read-only snapshot it records, for each of the four names, either
  ``exported`` or ``absent_at_backup``. An exported table gets a gzip CSV in a fixed row order, the
  SHA-256 of the file and of its uncompressed content, its row count, its catalog identity (OID and
  column signature) and the statements that recreate its shape. Each export is then loaded into a
  temporary table from that recipe and read back; the backup fails unless the content matches. The
  directory appears under its final name only when all of this has succeeded.
* ``dry-run`` -- prints which tables exist and every blocker it can see without a lock: the manifest
  and files, the database, each table's identity, columns and row count. It does not compare content
  or test whether a table is in use, so ``execute`` can still refuse. Changes nothing.
* ``execute`` -- validates the whole manifest and every file first. Then, in ONE transaction: locks
  every present table (``ACCESS EXCLUSIVE``, ``NOWAIT``: a table in use fails the run with nothing
  changed), checks each table is the same object with the same columns as at backup, exports each
  again on the same connection and compares content hash and row count with the backup, and only
  when every table passes drops them all. Any failure rolls back: all are dropped or none is. A
  table that appeared since the backup, or one that is missing without this script's receipt, is a
  refusal. No ``CASCADE``. After the commit it writes ``execute-receipt.json``.
* ``verify``  -- checks the allowlist itself, not just the manifest: all four names must be absent
  from the database, the manifest must list all four exactly once, and every exported table's file
  must still match both hashes. An empty or partial manifest fails.

Not checked here, and still required before ``execute``: the owner's precondition that the new
regime state has appeared in a successful nightly database backup that was read back. This script
cannot see that from inside the database. A passing source review of this file is not that check
and is not permission to run it.

What the export is and is not. It is the table's rows as PostgreSQL prints them under fixed session
settings (:data:`COPY_SETTINGS`), ordered by the whole row's text in the "C" collation (a table with a
column named like the export's row alias is refused, since that column would capture the ordering). The recorded
recipe recreates column names, types and NOT NULL, and lists constraints and indexes as text; it is
checked by the temporary-table round trip, which compares content, not constraints or ownership.

Usage (repo root, project virtualenv):
    python scripts/backup_table_cleanup_20261006.py backup  --out-dir <new directory>
    python scripts/backup_table_cleanup_20261006.py dry-run --out-dir <that directory>
    python scripts/backup_table_cleanup_20261006.py execute --out-dir <that directory>
    python scripts/backup_table_cleanup_20261006.py verify  --out-dir <that directory>

``--db-url`` overrides ``config.settings.DB_URL``; tests use it, production should not.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from psycopg2 import errors as pg_errors
from psycopg2 import sql as pg_sql
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

# Hard allowlist, never derived from a pattern match. A table name reaches SQL only after
# `_assert_allowed` confirms it is one of these four literal strings, and then only as a quoted
# identifier under the fixed schema.
ALLOWED_TABLES: tuple[str, ...] = (
    "regime_state_vectors_rebuild_20260929",
    "regime_state_vectors_backup_20260929",
    "ticker_metrics_daily_adr_ratio_fix_backup_20260928",
    "ticker_metrics_daily_adr_ratio_fix2_backup_20260929",
)
SCHEMA = "public"
MANIFEST_NAME = "manifest.json"
RECEIPT_NAME = "execute-receipt.json"
MANIFEST_SCHEMA = "backup-table-cleanup/2"
RECEIPT_SCHEMA = "backup-table-cleanup-receipt/1"
EXPORTED, ABSENT = "exported", "absent_at_backup"
# The export's name for the row being read. A column of the same name would capture ``ORDER BY (alias::text)``
# and sort by that column alone, so a table with such a column is refused.
ROW_ALIAS = "backup_table_cleanup_row"

# Session settings every export runs under, so two exports of the same rows give the same bytes.
# search_path is pg_catalog only: nothing unqualified can resolve to a user or temporary object, and
# a type outside pg_catalog prints schema-qualified. row_security off makes a row-filtered read an
# error instead of a partial export.
COPY_SETTINGS: tuple[tuple[str, str], ...] = (
    ("search_path", "pg_catalog"),
    ("row_security", "off"),
    ("client_encoding", "UTF8"),
    ("DateStyle", "ISO, YMD"),
    ("TimeZone", "UTC"),
    ("IntervalStyle", "postgres"),
    ("extra_float_digits", "1"),
    ("bytea_output", "hex"),
    ("lc_monetary", "C"),
)
EXECUTE_LOCK_TIMEOUT = "5s"
_SHA = re.compile(r"[0-9a-f]{64}")


class Refusal(Exception):
    """The run must stop with nothing (more) changed; the message is the operator's reason."""


def _engine(db_url: str | None) -> Engine:
    if db_url:
        return create_engine(db_url)
    from config import settings  # local import: only needed for a real run, not tests

    return create_engine(settings.DB_URL)


def _assert_allowed(table: str) -> None:
    if table not in ALLOWED_TABLES:
        raise ValueError(f"{table!r} is not one of the four allowed tables; refusing")
    if "quarantine" in table:
        # Unreachable given ALLOWED_TABLES above; a future edit to that tuple must never be able to
        # make this script touch a quarantine table.
        raise ValueError(f"{table!r} looks like a quarantine table; refusing")


def _qualified(table: str) -> pg_sql.Identifier:
    """``public."<table>"`` for one of the four allowed names; the only way a table is named in SQL."""
    _assert_allowed(table)
    return pg_sql.Identifier(SCHEMA, table)


def _csv_name(table: str) -> str:
    _assert_allowed(table)
    return f"{table}.csv.gz"


# ── catalog reads ────────────────────────────────────────────────────────────

_RELATION_SQL = """
SELECT c.oid::bigint, c.relkind::text, c.relpersistence::text, c.relrowsecurity, c.relforcerowsecurity,
       c.relispartition,
       (SELECT count(*) FROM pg_catalog.pg_inherits i WHERE i.inhrelid = c.oid OR i.inhparent = c.oid)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s AND c.relname = %s
"""
_COLUMNS_SQL = """
SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull
FROM pg_catalog.pg_attribute a
WHERE a.attrelid = %s AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum
"""
_CONSTRAINTS_SQL = """
SELECT conname::text, pg_catalog.pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
WHERE conrelid = %s ORDER BY conname
"""
_INDEXES_SQL = """
SELECT pg_catalog.pg_get_indexdef(indexrelid) FROM pg_catalog.pg_index WHERE indrelid = %s ORDER BY 1
"""
_DATABASE_SQL = """
SELECT current_database()::text, (SELECT oid::bigint FROM pg_catalog.pg_database WHERE datname = current_database())
"""


def _database_identity(cur: Any) -> dict[str, Any]:
    cur.execute(_DATABASE_SQL)
    name, oid = cur.fetchone()
    return {"name": name, "oid": int(oid)}


def _relation(cur: Any, table: str) -> dict[str, Any] | None:
    """Catalog identity of ``public.<table>``, or None when no such relation exists.

    Raises :class:`Refusal` for anything but an ordinary, permanent, standalone table without row
    security: a view, a partition or partitioned table, an inheritance parent or child, a temporary
    or unlogged table, or a table whose rows a policy could filter.
    """
    _assert_allowed(table)
    cur.execute(_RELATION_SQL, (SCHEMA, table))
    row = cur.fetchone()
    if row is None:
        return None
    oid, relkind, persistence, rls, force_rls, is_partition, inherits = row
    problems = []
    if relkind != "r":
        problems.append(f"relkind {relkind!r} is not an ordinary table")
    if persistence != "p":
        problems.append(f"persistence {persistence!r} is not permanent")
    if rls or force_rls:
        problems.append("row security is enabled")
    if is_partition or inherits:
        problems.append("it is a partition or part of an inheritance tree")
    if problems:
        raise Refusal(f"{SCHEMA}.{table} is not a table this script handles: {'; '.join(problems)}")
    cur.execute(_COLUMNS_SQL, (oid,))
    columns = [[name, type_text, bool(notnull)] for name, type_text, notnull in cur.fetchall()]
    if not columns:
        raise Refusal(f"{SCHEMA}.{table} has no columns")
    if any(name == ROW_ALIAS for name, _, _ in columns):
        raise Refusal(f"{SCHEMA}.{table} has a column named {ROW_ALIAS}, which the export's row order needs free")
    return {"oid": int(oid), "columns": columns}


def _shape(cur: Any, oid: int) -> dict[str, list]:
    cur.execute(_CONSTRAINTS_SQL, (oid,))
    constraints = [[name, definition] for name, definition in cur.fetchall()]
    cur.execute(_INDEXES_SQL, (oid,))
    return {"constraints": constraints, "indexes": [r[0] for r in cur.fetchall()]}


def _apply_settings(cur: Any) -> None:
    """The export settings, for the current transaction only (``set_config(..., is_local => true)``)."""
    for name, value in COPY_SETTINGS:
        cur.execute("SELECT pg_catalog.set_config(%s, %s, true)", (name, value))


def _begin(raw: Any, mode: str) -> None:
    """Start this connection's transaction in ``mode``.

    psycopg2 opens a transaction on the first statement, so the mode is set as that first statement;
    the rollback before it guarantees it is the first.
    """
    modes = {
        "snapshot": "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
        "write": "SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE",
    }
    raw.rollback()
    with raw.cursor() as cur:
        cur.execute(modes[mode])


# ── export ───────────────────────────────────────────────────────────────────

class _HashSink:
    """File-like sink for COPY: hashes and counts the uncompressed bytes, optionally passing them on."""

    def __init__(self, forward: Any = None) -> None:
        self.sha, self.size, self._forward = hashlib.sha256(), 0, forward

    def write(self, data: bytes) -> int:
        self.sha.update(data)
        self.size += len(data)
        if self._forward is not None:
            self._forward.write(data)
        return len(data)


def _copy_out(cur: Any, relation: pg_sql.Composable, sink: _HashSink) -> None:
    """Every row of ``relation`` as CSV with a header, in a fixed order, into ``sink``."""
    statement = pg_sql.SQL(
        'COPY (SELECT {a}.* FROM ONLY {r} AS {a} ORDER BY ({a}::text) COLLATE "C") '
        "TO STDOUT WITH (FORMAT csv, HEADER true)"
    ).format(r=relation, a=pg_sql.Identifier(ROW_ALIAS))
    cur.copy_expert(statement.as_string(cur), sink)


def _count(cur: Any, relation: pg_sql.Composable) -> int:
    cur.execute(pg_sql.SQL("SELECT count(*) FROM ONLY {}").format(relation))
    return int(cur.fetchone()[0])


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _content_of(path: Path) -> tuple[str, int]:
    """(SHA-256, size) of the uncompressed content of a gzip file, read as a stream."""
    sink = _HashSink()
    with gzip.open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            sink.write(block)
    return sink.sha.hexdigest(), sink.size


def _create_table_sql(columns: list[list], target: pg_sql.Composable, *, temporary: bool = False) -> pg_sql.Composed:
    """``CREATE TABLE`` with the recorded column names, types and NOT NULL.

    The type text is PostgreSQL's own ``format_type`` output read under ``search_path = pg_catalog``
    (so a type outside pg_catalog is schema-qualified); it is the one piece of SQL here that is not
    an identifier or a literal. ``backup`` is the only caller, and passes columns it has just read
    from the live catalog; no text from a manifest file reaches SQL.
    """
    parts = [
        pg_sql.SQL("{} {}{}").format(pg_sql.Identifier(name), pg_sql.SQL(type_text),
                                     pg_sql.SQL(" NOT NULL" if notnull else ""))
        for name, type_text, notnull in columns
    ]
    # Inlined (not assigned to a variable first): the SQL-fstring guard only recognizes a
    # psycopg2 sql.SQL(...)....format(...) chain as safe when it can see "SQL(" directly at
    # the head of the expression it is scanning.
    return pg_sql.SQL(
        "CREATE TEMPORARY TABLE {} ({}) ON COMMIT DROP" if temporary else "CREATE TABLE {} ({})"
    ).format(target, pg_sql.SQL(", ").join(parts))


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_new(path: Path, data: bytes) -> None:
    """Create ``path`` (it must not exist), write and fsync it."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())


def _export_all(raw: Any, work_dir: Path) -> dict[str, Any]:
    """One read-only snapshot: identity, count and export of every allowed table. Returns the manifest."""
    entries = []
    _begin(raw, "snapshot")
    with raw.cursor() as cur:
        _apply_settings(cur)
        database = _database_identity(cur)
        for table in ALLOWED_TABLES:
            info = _relation(cur, table)
            if info is None:
                entries.append({"table": table, "status": ABSENT})
                continue
            path = work_dir / _csv_name(table)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as fh:
                # mtime=0 and no stored name: the same rows give the same compressed bytes.
                with gzip.GzipFile(filename="", mode="wb", fileobj=fh, mtime=0) as gz:
                    sink = _HashSink(gz)
                    _copy_out(cur, _qualified(table), sink)
                fh.flush()
                os.fsync(fh.fileno())
            rows = _count(cur, _qualified(table))
            entries.append({
                "table": table, "status": EXPORTED, "oid": info["oid"], "columns": info["columns"],
                "row_count": rows, "csv_file": _csv_name(table), "gz_sha256": _file_sha256(path),
                "content_sha256": sink.sha.hexdigest(), "content_bytes": sink.size,
                "create_table_sql": _create_table_sql(info["columns"], _qualified(table)).as_string(cur),
                **_shape(cur, info["oid"]),
            })
    raw.rollback()
    return {"schema": MANIFEST_SCHEMA, "database": database,
            "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "copy_settings": [list(pair) for pair in COPY_SETTINGS],
            "row_order": 'ORDER BY (<whole row>::text) COLLATE "C"', "tables": entries}


def _restore_check(raw: Any, work_dir: Path, entry: dict[str, Any]) -> dict[str, Any]:
    """Load one export into a temporary table built from its recorded columns and read it back.

    The content read back must hash to the export's own content hash, with the same row count.
    Everything happens in one transaction that is rolled back; the temporary table never outlives it.
    """
    scratch = pg_sql.Identifier("pg_temp", "backup_table_cleanup_restore_check")
    try:
        _begin(raw, "write")
        with raw.cursor() as cur:
            _apply_settings(cur)
            cur.execute(_create_table_sql(entry["columns"], scratch, temporary=True))
            with gzip.open(work_dir / entry["csv_file"], "rb") as fh:
                cur.copy_expert(pg_sql.SQL("COPY {} FROM STDIN WITH (FORMAT csv, HEADER true)")
                                .format(scratch).as_string(cur), fh)
            sink = _HashSink()
            _copy_out(cur, scratch, sink)
            rows = _count(cur, scratch)
    finally:
        raw.rollback()
    ok = sink.sha.hexdigest() == entry["content_sha256"] and rows == entry["row_count"]
    return {"ok": ok, "content_sha256": sink.sha.hexdigest(), "row_count": rows}


# ── manifest ─────────────────────────────────────────────────────────────────

def _load_json(path: Path, what: str) -> Any:
    if not path.is_file():
        raise Refusal(f"no {what} at {path}")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise Refusal(f"{what} at {path} is unreadable: {exc}") from exc


def _validate_manifest(doc: Any) -> dict[str, dict[str, Any]]:
    """Entries by table name, after checking the manifest is complete and well formed.

    All four allowed names, each exactly once and nothing else; every entry explicitly ``exported``
    or ``absent_at_backup``; an exported entry names only its own file and passed its restore check.
    """
    if not isinstance(doc, dict) or doc.get("schema") != MANIFEST_SCHEMA:
        raise Refusal(f"manifest is not a {MANIFEST_SCHEMA} manifest; run 'backup' into a new directory")
    database = doc.get("database")
    if not isinstance(database, dict) or not isinstance(database.get("name"), str) \
            or not isinstance(database.get("oid"), int) or isinstance(database.get("oid"), bool):
        raise Refusal("manifest does not record which database it was taken from")
    tables = doc.get("tables")
    if not isinstance(tables, list) or not all(isinstance(e, dict) for e in tables):
        raise Refusal("manifest has no table list")
    names = [e.get("table") for e in tables]
    if sorted(map(str, names)) != sorted(ALLOWED_TABLES) or len(names) != len(ALLOWED_TABLES):
        raise Refusal(f"manifest must list each of the four tables exactly once; it lists {names}")
    out: dict[str, dict[str, Any]] = {}
    for entry in tables:
        table = entry["table"]
        _assert_allowed(table)
        status = entry.get("status")
        if status == ABSENT:
            if set(entry) != {"table", "status"}:
                raise Refusal(f"manifest entry for {table} is absent_at_backup but carries export fields")
        elif status == EXPORTED:
            def is_int(key: str) -> bool:
                return isinstance(entry.get(key), int) and not isinstance(entry.get(key), bool) and entry[key] >= 0

            columns = entry.get("columns")
            good_columns = isinstance(columns, list) and bool(columns) and all(
                isinstance(c, list) and len(c) == 3 and isinstance(c[0], str) and isinstance(c[1], str)
                and isinstance(c[2], bool) for c in columns)
            if (entry.get("csv_file") != _csv_name(table) or not is_int("oid") or not is_int("row_count")
                    or not is_int("content_bytes") or not good_columns
                    or not all(isinstance(entry.get(k), str) and _SHA.fullmatch(entry[k])
                               for k in ("gz_sha256", "content_sha256"))):
                raise Refusal(f"manifest entry for {table} is incomplete or malformed")
            check = entry.get("restore_check")
            if not isinstance(check, dict) or check.get("ok") is not True \
                    or check.get("content_sha256") != entry["content_sha256"]:
                raise Refusal(f"manifest entry for {table} has no passing restore check")
        else:
            raise Refusal(f"manifest entry for {table} has status {status!r}")
        out[table] = entry
    return out


def _check_file(out_dir: Path, entry: dict[str, Any]) -> str | None:
    """Why an exported entry's file does not match its manifest entry, or None when it does."""
    path = out_dir / _csv_name(entry["table"])
    if not path.is_file() or path.is_symlink():
        return f"backup file {path.name} is missing"
    if _file_sha256(path) != entry["gz_sha256"]:
        return f"backup file {path.name} does not match its recorded sha256"
    try:
        content_sha, size = _content_of(path)
    except (OSError, EOFError, gzip.BadGzipFile) as exc:
        return f"backup file {path.name} is unreadable: {exc}"
    if content_sha != entry["content_sha256"] or size != entry["content_bytes"]:
        return f"backup file {path.name} content does not match its recorded content sha256"
    return None


def _load_backup(out_dir: Path) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """The manifest and its entries, with every exported file checked against both hashes."""
    doc = _load_json(out_dir / MANIFEST_NAME, "manifest")
    entries = _validate_manifest(doc)
    for table in ALLOWED_TABLES:
        if entries[table]["status"] == EXPORTED:
            problem = _check_file(out_dir, entries[table])
            if problem:
                raise Refusal(f"{table}: {problem}")
    return doc, entries


def _same_database(cur: Any, doc: dict[str, Any]) -> None:
    live = _database_identity(cur)
    if live != doc["database"]:
        raise Refusal(f"the manifest was taken from database {doc['database']}, this connection is {live}")


def _validate_receipt(doc: Any, entries: dict[str, dict[str, Any]], manifest_sha: str) -> None:
    exported = [t for t in ALLOWED_TABLES if entries[t]["status"] == EXPORTED]
    absent = [t for t in ALLOWED_TABLES if entries[t]["status"] == ABSENT]
    if (not isinstance(doc, dict) or doc.get("schema") != RECEIPT_SCHEMA or doc.get("dropped") != exported
            or doc.get("absent_at_backup") != absent or doc.get("manifest_sha256") != manifest_sha):
        raise Refusal(f"{RECEIPT_NAME} does not match this manifest")


# ── modes ────────────────────────────────────────────────────────────────────

def cmd_backup(engine: Engine, out_dir: Path) -> int:
    out_dir = out_dir.absolute()
    if out_dir.exists() or out_dir.is_symlink():
        print(f"REFUSING: {out_dir} already exists. 'backup' writes only into a new directory, so an "
              "earlier backup is never overwritten.")
        return 1
    if not out_dir.parent.is_dir():
        print(f"REFUSING: {out_dir.parent} is not a directory")
        return 1
    work_dir = out_dir.with_name(f".{out_dir.name}.partial-{os.getpid()}")
    os.mkdir(work_dir, 0o700)
    raw = None
    try:
        raw = engine.raw_connection()
        manifest = _export_all(raw, work_dir)
        for entry in manifest["tables"]:
            if entry["status"] != EXPORTED:
                print(f"ABSENT {entry['table']}: no such table in {SCHEMA}; recorded as {ABSENT}")
                continue
            entry["restore_check"] = _restore_check(raw, work_dir, entry)
            if not entry["restore_check"]["ok"]:
                raise Refusal(f"{entry['table']}: the export did not read back identically from a table built "
                              "from its recorded columns; nothing was published")
            print(f"BACKED UP {entry['table']}: {entry['row_count']} rows, content sha256={entry['content_sha256']}")
        _write_new(work_dir / MANIFEST_NAME, json.dumps(manifest, indent=2, sort_keys=True).encode() + b"\n")
        _fsync_dir(work_dir)
        if out_dir.exists() or out_dir.is_symlink():
            raise Refusal(f"{out_dir} appeared while the backup ran; nothing was published")
        os.rename(work_dir, out_dir)
        _fsync_dir(out_dir.parent)
    except Refusal as exc:
        shutil.rmtree(work_dir, ignore_errors=True)
        print(f"REFUSING: {exc}")
        return 1
    except BaseException:
        shutil.rmtree(work_dir, ignore_errors=True)
        raise
    finally:
        if raw is not None:
            raw.close()
    print(f"Backup published: {out_dir} ({MANIFEST_NAME} lists all four tables)")
    return 0


def cmd_dry_run(engine: Engine, out_dir: Path) -> int:
    raw = engine.raw_connection()
    live: dict[str, Any] = {}
    try:
        _begin(raw, "snapshot")
        with raw.cursor() as cur:
            database = _database_identity(cur)
            for table in ALLOWED_TABLES:
                try:
                    info = _relation(cur, table)
                    live[table] = None if info is None else {**info, "rows": _count(cur, _qualified(table))}
                except Refusal as exc:
                    live[table] = exc
    finally:
        raw.rollback()
        raw.close()
    blockers = 0
    for table in ALLOWED_TABLES:
        state = live[table]
        if isinstance(state, Refusal):
            print(f"BLOCKER {table}: {state}")
            blockers += 1
        elif state is None:
            print(f"ABSENT {table}: nothing to drop")
        else:
            print(f"PRESENT {table}: {state['rows']} rows")
    try:
        doc, entries = _load_backup(out_dir)
    except Refusal as exc:
        print(f"BLOCKER backup: {exc}")
        blockers += 1
    else:
        if database != doc["database"]:
            print(f"BLOCKER backup: the manifest was taken from database {doc['database']}, this connection "
                  f"is {database}")
            blockers += 1
        for table in ALLOWED_TABLES:
            entry, state = entries[table], live[table]
            if isinstance(state, Refusal):
                continue
            problem = None
            if entry["status"] == ABSENT:
                if state is not None:
                    problem = "absent at backup, present now; take a new backup"
            elif state is None:
                if not (out_dir / RECEIPT_NAME).is_file():
                    problem = f"exported in the backup, missing now, and no {RECEIPT_NAME}"
            elif state["oid"] != entry["oid"]:
                problem = "not the table that was backed up (its OID changed)"
            elif state["columns"] != entry["columns"]:
                problem = "its columns changed since the backup"
            elif state["rows"] != entry["row_count"]:
                problem = f"{entry['row_count']} rows at backup, {state['rows']} now"
            if problem:
                print(f"BLOCKER {table}: {problem}")
                blockers += 1
        print("Backup manifest and files are complete and match their hashes.")
    print("Not checked by this script: the nightly database backup and its read-back. That is a separate "
          "precondition for 'execute'.")
    print("Not checked by this run: each table's content (row counts only), and whether a table is in use. "
          "'execute' compares full content under a lock and can still refuse.")
    print(f"Dry run only. Nothing was changed. Blockers found: {blockers}.")
    return 0


def cmd_execute(engine: Engine, out_dir: Path) -> int:
    try:
        doc, entries = _load_backup(out_dir)
    except Refusal as exc:
        print(f"REFUSING: {exc}")
        return 1
    manifest_sha = _file_sha256(out_dir / MANIFEST_NAME)
    receipt_path = out_dir / RECEIPT_NAME
    if receipt_path.exists():
        print(f"{RECEIPT_NAME} exists: this backup's drop already ran. Checking the result instead.")
        return cmd_verify(engine, out_dir)

    raw = engine.raw_connection()
    dropped: list[str] = []
    try:
        _begin(raw, "write")
        with raw.cursor() as cur:
            _apply_settings(cur)
            # No statement here may wait on another session for long: a blocked lock or drop fails the run.
            cur.execute("SELECT pg_catalog.set_config('lock_timeout', %s, true)", (EXECUTE_LOCK_TIMEOUT,))
            _same_database(cur, doc)
            # Lock first, in allowlist order, so nothing can change under the checks that follow.
            locked: dict[str, int] = {}
            for table in ALLOWED_TABLES:
                if _relation(cur, table) is None:
                    continue
                try:
                    cur.execute(pg_sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE NOWAIT")
                                .format(_qualified(table)))
                except pg_errors.LockNotAvailable as exc:
                    raise Refusal(f"{table} is in use by another session; nothing was dropped") from exc
                except pg_errors.UndefinedTable as exc:
                    raise Refusal(f"{table} disappeared while being locked; nothing was dropped") from exc
                held = _relation(cur, table)          # read again under the lock: this is the object now held
                if held is None:
                    raise Refusal(f"{table} disappeared while being locked; nothing was dropped")
                locked[table] = held["oid"]
            present: list[str] = []
            for table in ALLOWED_TABLES:
                entry, info = entries[table], _relation(cur, table)
                # Only an object this transaction holds locked may be checked and dropped. A table that was
                # created, or renamed into place, after the locks were taken is not held.
                if info is not None and locked.get(table) != info["oid"]:
                    raise Refusal(f"{table} appeared or was replaced while the tables were being locked; "
                                  "nothing was dropped")
                if entry["status"] == ABSENT:
                    if info is not None:
                        raise Refusal(f"{table} was absent at backup and exists now; take a new backup")
                    continue
                if info is None:
                    raise Refusal(f"{table} is in the backup but missing from the database, and no {RECEIPT_NAME} "
                                  "records a drop by this script; run 'verify' to see the state")
                if info["oid"] != entry["oid"]:
                    raise Refusal(f"{table} is not the table that was backed up (OID {entry['oid']} then, "
                                  f"{info['oid']} now)")
                if info["columns"] != entry["columns"]:
                    raise Refusal(f"{table}'s columns changed since the backup")
                sink = _HashSink()
                _copy_out(cur, _qualified(table), sink)
                rows = _count(cur, _qualified(table))
                if sink.sha.hexdigest() != entry["content_sha256"] or rows != entry["row_count"]:
                    raise Refusal(f"{table}'s content changed since the backup ({entry['row_count']} rows then, "
                                  f"{rows} now); take a new backup")
                present.append(table)
            # Every table passed. Drop them all in this same transaction.
            for table in present:
                try:
                    cur.execute(pg_sql.SQL("DROP TABLE {} RESTRICT").format(_qualified(table)))
                except pg_errors.DependentObjectsStillExist as exc:
                    raise Refusal(f"{table} has dependent objects; nothing was dropped: "
                                  f"{str(exc).splitlines()[0]}") from exc
                dropped.append(table)
        raw.commit()
    except Refusal as exc:
        raw.rollback()
        print(f"REFUSING: {exc}")
        return 1
    except pg_errors.LockNotAvailable as exc:
        raw.rollback()
        print(f"REFUSING: a table is in use by another session; nothing was dropped ({str(exc).splitlines()[0]})")
        return 1
    except BaseException:
        raw.rollback()
        raise
    finally:
        raw.close()

    receipt = {"schema": RECEIPT_SCHEMA, "database": doc["database"], "manifest_sha256": manifest_sha,
               "dropped": dropped, "absent_at_backup": [t for t in ALLOWED_TABLES if entries[t]["status"] == ABSENT],
               "committed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    for table in dropped:
        print(f"DROPPED {table} ({entries[table]['row_count']} rows; backup {_csv_name(table)})")
    try:
        _write_new(receipt_path, json.dumps(receipt, indent=2, sort_keys=True).encode() + b"\n")
        _fsync_dir(out_dir)
    except OSError as exc:
        print(f"WARNING: the drop is committed but {RECEIPT_NAME} could not be written: {exc}. Run 'verify'.")
        return 1
    print(f"Committed: {len(dropped)} dropped in one transaction. Receipt: {receipt_path.name}. Run 'verify'.")
    return 0


def cmd_verify(engine: Engine, out_dir: Path) -> int:
    ok = True
    try:
        doc = _load_json(out_dir / MANIFEST_NAME, "manifest")
        entries = _validate_manifest(doc)
    except Refusal as exc:
        print(f"FAIL manifest: {exc}")
        return 1
    raw = engine.raw_connection()
    try:
        _begin(raw, "snapshot")
        with raw.cursor() as cur:
            try:
                _same_database(cur, doc)
            except Refusal as exc:
                print(f"FAIL database: {exc}")
                return 1
            cur.execute(pg_sql.SQL("SELECT c.relname::text FROM pg_catalog.pg_class c "
                                   "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                                   "WHERE n.nspname = %s AND c.relname = ANY(%s)"), (SCHEMA, list(ALLOWED_TABLES)))
            still_there = {r[0] for r in cur.fetchall()}
    finally:
        raw.rollback()
        raw.close()
    # The allowlist is checked itself: every one of the four names, whatever the manifest says.
    for table in ALLOWED_TABLES:
        entry = entries[table]
        if table in still_there:
            print(f"FAIL {table}: still exists")
            ok = False
            continue
        if entry["status"] == ABSENT:
            print(f"OK {table}: absent at backup, absent now (never dropped by this script)")
            continue
        problem = _check_file(out_dir, entry)
        if problem:
            print(f"FAIL {table}: {problem}")
            ok = False
            continue
        print(f"OK {table}: dropped, backup {_csv_name(table)} matches both hashes")
    receipt_path = out_dir / RECEIPT_NAME
    if receipt_path.exists():
        try:
            _validate_receipt(_load_json(receipt_path, "receipt"), entries, _file_sha256(out_dir / MANIFEST_NAME))
            print(f"OK {RECEIPT_NAME}: matches this manifest")
        except Refusal as exc:
            print(f"FAIL receipt: {exc}")
            ok = False
    elif ok and any(entries[t]["status"] == EXPORTED for t in ALLOWED_TABLES):
        print(f"NOTE: no {RECEIPT_NAME}. The tables are gone and the backups match, but this directory does not "
              "record that this script dropped them.")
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
    try:
        return dispatch[args.mode](engine, args.out_dir)
    finally:
        engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
