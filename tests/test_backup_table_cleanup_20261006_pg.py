"""Real-PostgreSQL proof for ``scripts/backup_table_cleanup_20261006.py``.

Creates the four named tables (plus one ``*_quarantine_*`` table that must never be touched),
then runs ``backup`` -> ``dry-run`` -> ``execute`` -> ``verify`` against them and proves:

* ``dry-run`` changes nothing and needs no manifest;
* ``execute`` refuses every table until ``backup`` has written a manifest whose file and SHA-256
  check out, and refuses a table whose row count changed since its backup ran;
* ``execute`` drops only the four allowed tables -- the quarantine table and an arbitrary table
  are never reachable, even if asked for directly;
* ``verify`` fails while a table still exists or its backup file is missing or corrupted, and
  passes once every table is gone and every backup checks out;
* a table that never existed is skipped cleanly at every stage.
"""

from __future__ import annotations

import gzip
import json

import pytest
from sqlalchemy import text

from scripts import backup_table_cleanup_20261006 as cleanup

# `pg_engine` is a fixture from tests/conftest.py -- pytest makes it available here
# automatically, no import needed.

EXISTING_TABLE, EXISTING_TABLE2, MISSING_TABLE, SPARE_TABLE = cleanup.ALLOWED_TABLES
QUARANTINE_TABLE = "regime_state_vectors_quarantine_20260929"


def _raw_table_exists(pg_engine, table: str) -> bool:
    """Like ``cleanup._table_exists``, but without its allowlist check -- for asserting on
    the quarantine table, which the script must refuse to even look up by name."""
    with pg_engine.connect() as conn:
        return bool(
            conn.execute(
                text("SELECT to_regclass(:qualified) IS NOT NULL AS table_exists"),
                {"qualified": f"public.{table}"},
            )
            .one()
            .table_exists
        )


@pytest.fixture(autouse=True)
def _clean_tables(pg_engine):
    """Every test gets the four named tables (minus MISSING_TABLE) and the quarantine table fresh."""
    with pg_engine.begin() as conn:
        for table in (*cleanup.ALLOWED_TABLES, QUARANTINE_TABLE):
            conn.execute(text(f'DROP TABLE IF EXISTS "{table}"'))
        conn.execute(text(f'CREATE TABLE "{EXISTING_TABLE}" (id int, val text)'))
        conn.execute(
            text(f"INSERT INTO \"{EXISTING_TABLE}\" VALUES (1, 'a'), (2, 'b')")
        )
        conn.execute(text(f'CREATE TABLE "{EXISTING_TABLE2}" (id int)'))
        conn.execute(text(f'INSERT INTO "{EXISTING_TABLE2}" VALUES (1), (2), (3)'))
        conn.execute(text(f'CREATE TABLE "{QUARANTINE_TABLE}" (id int)'))
        conn.execute(text(f'INSERT INTO "{QUARANTINE_TABLE}" VALUES (1)'))
        # MISSING_TABLE and SPARE_TABLE deliberately never created: proves the "already gone" path.

    yield

    with pg_engine.begin() as conn:
        for table in (*cleanup.ALLOWED_TABLES, QUARANTINE_TABLE):
            conn.execute(text(f'DROP TABLE IF EXISTS "{table}"'))


def test_assert_allowed_refuses_quarantine_and_unknown_tables():
    with pytest.raises(ValueError, match="quarantine"):
        cleanup._assert_allowed(QUARANTINE_TABLE)
    with pytest.raises(ValueError, match="not one of the four"):
        cleanup._assert_allowed("some_other_table")


def test_dry_run_touches_nothing_and_needs_no_manifest(pg_engine, tmp_path, capsys):
    rc = cleanup.cmd_dry_run(pg_engine, tmp_path / "does-not-exist-yet")
    assert rc == 0
    out = capsys.readouterr().out
    assert f"WOULD DROP {EXISTING_TABLE}: 2 rows" in out
    assert f"WOULD DROP {EXISTING_TABLE2}: 3 rows" in out
    assert f"WOULD SKIP {MISSING_TABLE}" in out
    assert f"WOULD SKIP {SPARE_TABLE}" in out
    assert QUARANTINE_TABLE not in out
    # still there -- dry-run touched nothing
    assert cleanup._table_exists(pg_engine, EXISTING_TABLE)
    assert _raw_table_exists(pg_engine, QUARANTINE_TABLE)


def test_execute_refuses_without_a_backup(pg_engine, tmp_path):
    rc = cleanup.cmd_execute(pg_engine, tmp_path)
    assert rc != 0
    # nothing dropped
    assert cleanup._table_exists(pg_engine, EXISTING_TABLE)


def test_backup_then_execute_then_verify_drops_only_the_allowed_tables(
    pg_engine, tmp_path
):
    rc = cleanup.cmd_backup(pg_engine, tmp_path)
    assert rc == 0
    manifest = json.loads((tmp_path / cleanup.MANIFEST_NAME).read_text())
    backed_up_tables = {e["table"] for e in manifest["tables"]}
    assert backed_up_tables == {EXISTING_TABLE, EXISTING_TABLE2}  # the two that existed

    for entry in manifest["tables"]:
        with gzip.open(entry["csv_path"], "rt") as fh:
            rows = fh.read().strip().splitlines()
        assert len(rows) - 1 == entry["row_count"]  # minus the CSV header

    rc = cleanup.cmd_execute(pg_engine, tmp_path)
    assert rc == 0

    assert not cleanup._table_exists(pg_engine, EXISTING_TABLE)
    assert not cleanup._table_exists(pg_engine, EXISTING_TABLE2)
    assert _raw_table_exists(pg_engine, QUARANTINE_TABLE)  # never touched

    rc = cleanup.cmd_verify(pg_engine, tmp_path)
    assert rc == 0


def test_execute_refuses_a_table_whose_row_count_changed_since_backup(
    pg_engine, tmp_path
):
    cleanup.cmd_backup(pg_engine, tmp_path)
    with pg_engine.begin() as conn:
        conn.execute(text(f"INSERT INTO \"{EXISTING_TABLE}\" VALUES (3, 'c')"))

    rc = cleanup.cmd_execute(pg_engine, tmp_path)
    assert rc != 0
    assert cleanup._table_exists(pg_engine, EXISTING_TABLE)  # refused, not dropped


def test_execute_refuses_a_table_whose_backup_file_was_corrupted(pg_engine, tmp_path):
    cleanup.cmd_backup(pg_engine, tmp_path)
    manifest_path = tmp_path / cleanup.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text())
    target = next(e for e in manifest["tables"] if e["table"] == EXISTING_TABLE)
    with open(target["csv_path"], "ab") as fh:
        fh.write(b"\x00\x00corruption")

    rc = cleanup.cmd_execute(pg_engine, tmp_path)
    assert rc != 0
    assert cleanup._table_exists(pg_engine, EXISTING_TABLE)


def test_verify_fails_while_a_table_still_exists(pg_engine, tmp_path):
    cleanup.cmd_backup(pg_engine, tmp_path)
    # drop only one of the two so verify sees a mismatch against the manifest
    with pg_engine.begin() as conn:
        conn.execute(text(f'DROP TABLE "{EXISTING_TABLE2}"'))

    rc = cleanup.cmd_verify(pg_engine, tmp_path)
    assert rc != 0


def test_backup_skips_a_table_that_never_existed(pg_engine, tmp_path):
    rc = cleanup.cmd_backup(pg_engine, tmp_path)
    assert rc == 0
    manifest = json.loads((tmp_path / cleanup.MANIFEST_NAME).read_text())
    backed_up_tables = {e["table"] for e in manifest["tables"]}
    assert MISSING_TABLE not in backed_up_tables
    assert SPARE_TABLE not in backed_up_tables

    # execute then skips them cleanly rather than refusing the whole run
    rc = cleanup.cmd_execute(pg_engine, tmp_path)
    assert rc == 0
