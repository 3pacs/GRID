"""Real-PostgreSQL proof for ``scripts/backup_table_cleanup_20261006.py``.

Each test starts with three of the four named tables (the fourth never existed), one ``*_quarantine_*``
table that must never be touched, and no backup directory. The tests then prove:

* the happy path: ``backup`` -> ``dry-run`` -> ``execute`` -> ``verify`` drops exactly the three and
  leaves a receipt, and a second ``execute`` only re-checks;
* only ``public.<name>`` is touched: a same-name table in another schema ahead on the search path,
  and a same-name temporary table, are neither exported nor dropped;
* ``execute`` is all or none: a value changed with the row count unchanged, a bad or missing backup
  file for a later table, a table another session is using, a table recreated with the same rows,
  a changed column, a table that appeared after the backup, a table that vanished without a receipt
  and a manifest from another database each leave every table in place;
* ``verify`` checks the four names themselves: an empty, partial, duplicated or old-format manifest
  fails, a table that still exists fails, and "absent at backup" is reported apart from "dropped";
* ``backup`` never overwrites: a second run into the same directory is refused and changes no byte;
* an export restores: loading it into a table built from the recorded columns gives the same rows
  and column types, and a backup whose read-back differs is not published.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import time
from pathlib import Path

import pytest
from sqlalchemy import text

from scripts import backup_table_cleanup_20261006 as cleanup

# `pg_engine` is a fixture from tests/conftest.py.

VECTORS, VECTORS_BACKUP, NEVER_EXISTED, METRICS = cleanup.ALLOWED_TABLES
PRESENT = (VECTORS, VECTORS_BACKUP, METRICS)
QUARANTINE_TABLE = "regime_state_vectors_quarantine_20260929"
SHADOW_SCHEMA = "cleanup_shadow"


def _exists(pg_engine, table: str, schema: str = "public") -> bool:
    with pg_engine.connect() as conn:
        return bool(conn.execute(
            text("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                 "WHERE n.nspname = :s AND c.relname = :t"), {"s": schema, "t": table}).scalar())


def _rows(pg_engine, table: str, schema: str = "public") -> list[tuple]:
    with pg_engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(f'SELECT * FROM {schema}."{table}" ORDER BY 1'))]


@pytest.fixture(autouse=True)
def _tables(pg_engine):
    with pg_engine.begin() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {SHADOW_SCHEMA} CASCADE"))
        for table in (*cleanup.ALLOWED_TABLES, QUARANTINE_TABLE):
            conn.execute(text(f'DROP TABLE IF EXISTS public."{table}" CASCADE'))
        conn.execute(text(f'CREATE TABLE public."{VECTORS}" (obs_date date NOT NULL, vector double precision[], '
                          "payload jsonb, note text, created_at timestamptz)"))
        conn.execute(text(
            f"INSERT INTO public.\"{VECTORS}\" VALUES "
            "('2026-09-28', '{0.1,0.30000000000000004,NULL}', '{\"b\": 1, \"a\": [1, 2]}', 'plain', '2026-09-29 01:02:03+00'), "
            "('2026-09-29', '{}', NULL, 'comma, \"quote\" and\nnewline', '2026-09-29 23:59:59.123456-07'), "
            "('2026-09-29', NULL, '{}', NULL, NULL), "
            "('2026-09-29', NULL, '{}', NULL, NULL)"))                     # an exact duplicate row
        conn.execute(text(f'CREATE TABLE public."{VECTORS_BACKUP}" (id int PRIMARY KEY, val numeric(12,4))'))
        conn.execute(text(f'INSERT INTO public."{VECTORS_BACKUP}" VALUES (1, 1.5), (2, 2.25), (3, NULL)'))
        conn.execute(text(f'CREATE TABLE public."{METRICS}" (ticker text, adr real)'))
        conn.execute(text(f"INSERT INTO public.\"{METRICS}\" VALUES ('AAA', 1.1), ('BBB', 0.1)"))
        conn.execute(text(f'CREATE TABLE public."{QUARANTINE_TABLE}" (id int)'))
        conn.execute(text(f'INSERT INTO public."{QUARANTINE_TABLE}" VALUES (1)'))
    yield
    with pg_engine.begin() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {SHADOW_SCHEMA} CASCADE"))
        for table in (*cleanup.ALLOWED_TABLES, QUARANTINE_TABLE):
            conn.execute(text(f'DROP TABLE IF EXISTS public."{table}" CASCADE'))


@pytest.fixture()
def out_dir(tmp_path: Path) -> Path:
    return tmp_path / "backup"


def _backup(pg_engine, out_dir: Path) -> dict:
    assert cleanup.cmd_backup(pg_engine, out_dir) == 0
    return json.loads((out_dir / cleanup.MANIFEST_NAME).read_text())


def _all_present(pg_engine) -> bool:
    return all(_exists(pg_engine, t) for t in PRESENT) and not _exists(pg_engine, NEVER_EXISTED)


def _tree(path: Path) -> dict[str, str]:
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(path.iterdir())}


def _rewrite_manifest(out_dir: Path, change) -> None:
    path = out_dir / cleanup.MANIFEST_NAME
    doc = json.loads(path.read_text())
    change(doc)
    path.write_text(json.dumps(doc))


# ── the happy path ───────────────────────────────────────────────────────────

def test_backup_then_execute_then_verify_drops_exactly_the_named_tables(pg_engine, out_dir, capsys):
    manifest = _backup(pg_engine, out_dir)
    by_table = {e["table"]: e for e in manifest["tables"]}
    assert [e["table"] for e in manifest["tables"]] == list(cleanup.ALLOWED_TABLES)
    assert by_table[NEVER_EXISTED] == {"table": NEVER_EXISTED, "status": "absent_at_backup"}
    assert [by_table[t]["row_count"] for t in PRESENT] == [4, 3, 2]
    assert sorted(p.name for p in out_dir.iterdir()) == sorted(
        [cleanup.MANIFEST_NAME, *(f"{t}.csv.gz" for t in PRESENT)])
    for t in PRESENT:
        entry = by_table[t]
        raw = (out_dir / entry["csv_file"]).read_bytes()
        assert hashlib.sha256(raw).hexdigest() == entry["gz_sha256"]
        content = gzip.decompress(raw)
        assert hashlib.sha256(content).hexdigest() == entry["content_sha256"] and len(content) == entry["content_bytes"]
        assert entry["restore_check"]["ok"] is True and f'"public"."{t}"' in entry["create_table_sql"]
    assert by_table[VECTORS_BACKUP]["constraints"][0][1] == "PRIMARY KEY (id)"
    assert _all_present(pg_engine)                                   # backup dropped nothing

    assert cleanup.cmd_dry_run(pg_engine, out_dir) == 0
    assert "Blockers found: 0." in capsys.readouterr().out and _all_present(pg_engine)
    assert cleanup.cmd_verify(pg_engine, out_dir) == 1               # nothing dropped yet
    before = _tree(out_dir)

    assert cleanup.cmd_execute(pg_engine, out_dir) == 0
    assert not any(_exists(pg_engine, t) for t in cleanup.ALLOWED_TABLES)
    assert _exists(pg_engine, QUARANTINE_TABLE) and _rows(pg_engine, QUARANTINE_TABLE) == [(1,)]
    receipt = json.loads((out_dir / cleanup.RECEIPT_NAME).read_text())
    assert receipt["dropped"] == list(PRESENT) and receipt["absent_at_backup"] == [NEVER_EXISTED]
    assert receipt["manifest_sha256"] == before[cleanup.MANIFEST_NAME]
    after = _tree(out_dir)
    assert {k: v for k, v in after.items() if k != cleanup.RECEIPT_NAME} == before   # the backup itself is untouched

    capsys.readouterr()
    assert cleanup.cmd_verify(pg_engine, out_dir) == 0
    out = capsys.readouterr().out
    assert out.count("dropped, backup") == 3 and f"OK {NEVER_EXISTED}: absent at backup" in out
    # A second execute drops nothing and only re-checks.
    assert cleanup.cmd_execute(pg_engine, out_dir) == 0 and _tree(out_dir) == after


def test_the_export_is_the_same_bytes_whatever_the_session_settings_and_row_placement(pg_engine, out_dir, tmp_path):
    from sqlalchemy import create_engine, event

    first = _backup(pg_engine, out_dir)
    odd = create_engine(pg_engine.url.render_as_string(hide_password=False))

    @event.listens_for(odd, "connect")
    def _odd_session(dbapi_conn, _record):
        with dbapi_conn.cursor() as cur:
            cur.execute("SET TimeZone = 'Asia/Tokyo'")
            cur.execute("SET DateStyle = 'German, DMY'")
            cur.execute("SET extra_float_digits = -3")
            cur.execute("SET IntervalStyle = 'iso_8601'")
        dbapi_conn.commit()

    # Move rows physically without changing them: delete and re-insert the first row of each table.
    with pg_engine.begin() as conn:
        conn.execute(text(f"WITH gone AS (DELETE FROM public.\"{METRICS}\" WHERE ticker = 'AAA' RETURNING *) "
                          f'INSERT INTO public."{METRICS}" SELECT * FROM gone'))
        conn.execute(text(f'WITH gone AS (DELETE FROM public."{VECTORS}" WHERE note = \'plain\' RETURNING *) '
                          f'INSERT INTO public."{VECTORS}" SELECT * FROM gone'))
    try:
        second = _backup(odd, tmp_path / "again")
        for a, b in zip(first["tables"], second["tables"]):
            assert a.get("content_sha256") == b.get("content_sha256") and a.get("gz_sha256") == b.get("gz_sha256")
        # The first backup still matches the moved rows, read under the odd settings: execute accepts it.
        assert cleanup.cmd_execute(odd, out_dir) == 0
    finally:
        odd.dispose()
    assert not any(_exists(pg_engine, t) for t in PRESENT)


def test_a_backup_file_recompressed_with_the_same_content_is_not_the_recorded_file(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    target = out_dir / f"{METRICS}.csv.gz"
    target.write_bytes(gzip.compress(gzip.decompress(target.read_bytes()), compresslevel=1, mtime=7))
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert "does not match its recorded sha256" in capsys.readouterr().out and _all_present(pg_engine)


def test_dry_run_changes_nothing_and_needs_no_backup(pg_engine, out_dir, capsys):
    assert cleanup.cmd_dry_run(pg_engine, out_dir) == 0
    out = capsys.readouterr().out
    assert f"PRESENT {VECTORS}: 4 rows" in out and f"ABSENT {NEVER_EXISTED}" in out
    assert "BLOCKER backup: no manifest" in out and "Nothing was changed" in out
    assert "nightly database backup" in out
    assert _all_present(pg_engine) and not out_dir.exists()


def test_execute_without_a_backup_refuses(pg_engine, out_dir, capsys):
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert "REFUSING: no manifest" in capsys.readouterr().out and _all_present(pg_engine)


def test_only_the_four_literal_names_are_reachable():
    for name in (QUARANTINE_TABLE, "raw_series", f'{VECTORS}"; DROP TABLE raw_series; --', VECTORS.upper()):
        with pytest.raises(ValueError):
            cleanup._qualified(name)
        with pytest.raises(ValueError):
            cleanup._csv_name(name)
    assert not any("quarantine" in t for t in cleanup.ALLOWED_TABLES)


# ── only public.<name> ───────────────────────────────────────────────────────

def test_a_same_name_table_in_another_schema_or_a_temporary_one_is_never_touched(pg_engine, out_dir):
    with pg_engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA {SHADOW_SCHEMA}"))
        conn.execute(text(f'CREATE TABLE {SHADOW_SCHEMA}."{VECTORS}" (decoy text)'))
        conn.execute(text(f"INSERT INTO {SHADOW_SCHEMA}.\"{VECTORS}\" VALUES ('shadow')"))
        conn.execute(text(f'CREATE TABLE {SHADOW_SCHEMA}."{NEVER_EXISTED}" (decoy text)'))
    # Every connection the script opens gets the shadow schema first on its search path and a temporary table of
    # the same name, which an unqualified name would resolve to before public.
    from sqlalchemy import create_engine, event

    shadowed = create_engine(pg_engine.url.render_as_string(hide_password=False))

    @event.listens_for(shadowed, "connect")
    def _shadow(dbapi_conn, _record):
        with dbapi_conn.cursor() as cur:
            cur.execute(f"SET search_path = {SHADOW_SCHEMA}, public")
            cur.execute(f'CREATE TEMPORARY TABLE "{METRICS}" (decoy text)')
            cur.execute(f"INSERT INTO \"{METRICS}\" VALUES ('temporary')")
        dbapi_conn.commit()

    try:
        manifest = _backup(shadowed, out_dir)
        by_table = {e["table"]: e for e in manifest["tables"]}
        assert by_table[NEVER_EXISTED]["status"] == "absent_at_backup"      # the shadow copy is not "present"
        assert by_table[VECTORS]["row_count"] == 4 and by_table[METRICS]["row_count"] == 2
        assert b"shadow" not in gzip.decompress((out_dir / f"{VECTORS}.csv.gz").read_bytes())
        assert b"temporary" not in gzip.decompress((out_dir / f"{METRICS}.csv.gz").read_bytes())
        assert cleanup.cmd_execute(shadowed, out_dir) == 0
        assert cleanup.cmd_verify(shadowed, out_dir) == 0
    finally:
        shadowed.dispose()
    assert not any(_exists(pg_engine, t) for t in PRESENT)
    assert _rows(pg_engine, VECTORS, SHADOW_SCHEMA) == [("shadow",)]
    assert _exists(pg_engine, NEVER_EXISTED, SHADOW_SCHEMA)


# ── execute is all or none ───────────────────────────────────────────────────

def test_a_changed_value_with_the_same_row_count_refuses_and_drops_nothing(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:                                  # the last table in the order: count unchanged
        conn.execute(text(f"UPDATE public.\"{METRICS}\" SET adr = 9.9 WHERE ticker = 'BBB'"))
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    out = capsys.readouterr().out
    assert f"REFUSING: {METRICS}'s content changed since the backup (2 rows then, 2 now)" in out
    assert _all_present(pg_engine) and not (out_dir / cleanup.RECEIPT_NAME).exists()


def test_a_changed_row_count_refuses_and_drops_nothing(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:
        conn.execute(text(f'INSERT INTO public."{VECTORS_BACKUP}" VALUES (4, 4)'))
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert "3 rows then, 4 now" in capsys.readouterr().out and _all_present(pg_engine)


@pytest.mark.parametrize("damage", ["corrupt", "missing", "truncated", "swapped"])
def test_a_bad_backup_file_for_a_later_table_leaves_the_earlier_ones_in_place(pg_engine, out_dir, capsys, damage):
    _backup(pg_engine, out_dir)
    target = out_dir / f"{METRICS}.csv.gz"                           # the last of the three
    if damage == "corrupt":
        target.write_bytes(gzip.compress(b"ticker,adr\nAAA,1.1\n"))
    elif damage == "missing":
        target.unlink()
    elif damage == "truncated":
        target.write_bytes(target.read_bytes()[:-8])
    else:
        target.write_bytes((out_dir / f"{VECTORS}.csv.gz").read_bytes())
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert f"REFUSING: {METRICS}: backup file" in capsys.readouterr().out
    assert _all_present(pg_engine)
    assert cleanup.cmd_verify(pg_engine, out_dir) == 1


def test_a_table_another_session_is_reading_refuses_without_waiting(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    other = pg_engine.connect()
    try:
        other.execute(text(f'SELECT count(*) FROM public."{METRICS}"'))      # holds ACCESS SHARE until it ends
        started = time.monotonic()
        assert cleanup.cmd_execute(pg_engine, out_dir) == 1
        assert time.monotonic() - started < 3.0                      # NOWAIT: well inside the 5 s lock timeout
        assert f"REFUSING: {METRICS} is in use by another session" in capsys.readouterr().out
        assert _all_present(pg_engine)
    finally:
        other.rollback()
        other.close()
    assert cleanup.cmd_execute(pg_engine, out_dir) == 0              # free again: the same backup still works


def test_a_writer_cannot_change_a_table_between_the_check_and_the_drop(pg_engine, out_dir, monkeypatch):
    """While execute holds its locks a second session's write waits; it is refused or fails, never lost silently."""
    _backup(pg_engine, out_dir)
    seen: list[str] = []
    real_copy = cleanup._copy_out

    def copy_and_probe(cur, relation, sink):
        real_copy(cur, relation, sink)
        with pg_engine.connect() as probe:                           # a second session, mid-check
            probe.execute(text("SET lock_timeout = '200ms'"))
            try:
                probe.execute(text(f"UPDATE public.\"{VECTORS}\" SET note = 'late'"))
                probe.commit()
                seen.append("wrote")
            except Exception as exc:
                seen.append(type(getattr(exc, "orig", exc)).__name__)
                probe.rollback()

    monkeypatch.setattr(cleanup, "_copy_out", copy_and_probe)
    assert cleanup.cmd_execute(pg_engine, out_dir) == 0
    assert seen and set(seen) == {"LockNotAvailable"}


def test_a_table_recreated_with_the_same_rows_is_not_the_table_that_was_backed_up(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE TABLE public.keep_copy AS SELECT * FROM public."{METRICS}"'))
        conn.execute(text(f'DROP TABLE public."{METRICS}"'))
        conn.execute(text(f'CREATE TABLE public."{METRICS}" (ticker text, adr real)'))
        conn.execute(text(f'INSERT INTO public."{METRICS}" SELECT * FROM public.keep_copy'))
        conn.execute(text("DROP TABLE public.keep_copy"))
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert f"REFUSING: {METRICS} is not the table that was backed up" in capsys.readouterr().out
    assert _all_present(pg_engine)


def test_a_changed_column_with_the_same_text_refuses(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:                                  # same OID, same printed rows, another type
        conn.execute(text(f'ALTER TABLE public."{VECTORS_BACKUP}" ALTER COLUMN id TYPE bigint'))
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert f"REFUSING: {VECTORS_BACKUP}'s columns changed since the backup" in capsys.readouterr().out
    assert _all_present(pg_engine)


def test_a_table_that_appeared_after_the_backup_refuses(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE TABLE public."{NEVER_EXISTED}" (id int)'))
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert f"REFUSING: {NEVER_EXISTED} was absent at backup and exists now" in capsys.readouterr().out
    assert all(_exists(pg_engine, t) for t in cleanup.ALLOWED_TABLES)
    assert cleanup.cmd_dry_run(pg_engine, out_dir) == 0
    assert f"BLOCKER {NEVER_EXISTED}: absent at backup, present now" in capsys.readouterr().out


def test_a_backed_up_table_that_vanished_without_a_receipt_refuses(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:
        conn.execute(text(f'DROP TABLE public."{VECTORS}"'))
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert "records a drop by this script" in capsys.readouterr().out
    assert _exists(pg_engine, VECTORS_BACKUP) and _exists(pg_engine, METRICS)


def test_a_table_with_a_dependent_view_refuses_and_drops_nothing(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE VIEW public.cleanup_dependent AS SELECT * FROM public."{METRICS}"'))
    try:
        assert cleanup.cmd_execute(pg_engine, out_dir) == 1
        assert f"REFUSING: {METRICS} has dependent objects; nothing was dropped" in capsys.readouterr().out
        assert _all_present(pg_engine)
    finally:
        with pg_engine.begin() as conn:
            conn.execute(text("DROP VIEW IF EXISTS public.cleanup_dependent"))


def test_a_manifest_from_another_database_refuses(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    _rewrite_manifest(out_dir, lambda d: d["database"].update(oid=d["database"]["oid"] + 1))
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1
    assert "REFUSING: the manifest was taken from database" in capsys.readouterr().out
    assert _all_present(pg_engine)
    assert cleanup.cmd_dry_run(pg_engine, out_dir) == 0
    out = capsys.readouterr().out
    assert "BLOCKER backup: the manifest was taken from database" in out and "Blockers found: 1." in out
    # verify refuses on the database alone, even with every table gone and every file intact.
    with pg_engine.begin() as conn:
        for t in PRESENT:
            conn.execute(text(f'DROP TABLE public."{t}"'))
    assert cleanup.cmd_verify(pg_engine, out_dir) == 1
    assert "FAIL database" in capsys.readouterr().out


def test_a_table_renamed_away_while_locking_and_back_before_the_checks_is_not_dropped(pg_engine, out_dir, capsys,
                                                                                      monkeypatch):
    """A table that was not there when the locks were taken is not held, so it is never checked or dropped."""
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:
        conn.execute(text(f'ALTER TABLE public."{METRICS}" RENAME TO cleanup_parked'))
    real_relation, calls = cleanup._relation, {"n": 0}

    def relation(cur, table):
        calls["n"] += 1
        # The first pass makes one catalog read per absent table and two per locked one: 2 + 2 + 1 + 1 = 6.
        if calls["n"] == 7:                                           # first read of the second pass
            with pg_engine.begin() as conn:                           # same OID, back under its name, unlocked
                conn.execute(text(f'ALTER TABLE public.cleanup_parked RENAME TO "{METRICS}"'))
        return real_relation(cur, table)

    monkeypatch.setattr(cleanup, "_relation", relation)
    try:
        assert cleanup.cmd_execute(pg_engine, out_dir) == 1
        assert f"REFUSING: {METRICS} appeared or was replaced while the tables were being locked" in capsys.readouterr().out
        assert calls["n"] >= 7 and _all_present(pg_engine)
    finally:
        with pg_engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS public.cleanup_parked"))


def test_dry_run_reports_identity_and_column_blockers(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:
        conn.execute(text(f'ALTER TABLE public."{VECTORS_BACKUP}" ALTER COLUMN id TYPE bigint'))
        conn.execute(text(f'DROP TABLE public."{METRICS}"'))
        conn.execute(text(f'CREATE TABLE public."{METRICS}" (ticker text, adr real)'))
        conn.execute(text(f"INSERT INTO public.\"{METRICS}\" VALUES ('AAA', 1.1), ('BBB', 0.1)"))
    capsys.readouterr()
    assert cleanup.cmd_dry_run(pg_engine, out_dir) == 0
    out = capsys.readouterr().out
    assert f"BLOCKER {VECTORS_BACKUP}: its columns changed since the backup" in out
    assert f"BLOCKER {METRICS}: not the table that was backed up" in out and "Blockers found: 2." in out
    assert "'execute' compares full content under a lock and can still refuse" in out


def test_a_column_named_like_the_row_alias_is_refused_and_a_column_named_t_is_fine(pg_engine, out_dir, capsys):
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE TABLE public."{NEVER_EXISTED}" (t int, u text)'))
        conn.execute(text(f"INSERT INTO public.\"{NEVER_EXISTED}\" VALUES (2, 'b'), (2, 'a'), (1, 'z')"))
    manifest = _backup(pg_engine, out_dir)
    content = gzip.decompress((out_dir / f"{NEVER_EXISTED}.csv.gz").read_bytes())
    assert content == b"t,u\n1,z\n2,a\n2,b\n" and manifest["tables"][2]["row_count"] == 3   # whole-row order
    assert cleanup.cmd_execute(pg_engine, out_dir) == 0
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE TABLE public."{NEVER_EXISTED}" ("{cleanup.ROW_ALIAS}" int)'))
    capsys.readouterr()
    assert cleanup.cmd_backup(pg_engine, out_dir.parent / "second") == 1
    assert "which the export's row order needs free" in capsys.readouterr().out


def test_a_failed_connection_leaves_no_partial_directory(out_dir, capsys):
    from sqlalchemy import create_engine

    dead = create_engine("postgresql://nobody:nothing@127.0.0.1:1/none")
    with pytest.raises(Exception):  # noqa: B017, PT011
        cleanup.cmd_backup(dead, out_dir)
    assert list(out_dir.parent.iterdir()) == []


@pytest.mark.parametrize("kind", ["view", "unlogged", "row_security", "inheritance_parent"])
def test_anything_but_a_plain_standalone_table_is_refused_at_backup(pg_engine, out_dir, capsys, kind):
    with pg_engine.begin() as conn:
        if kind == "view":
            conn.execute(text(f'CREATE VIEW public."{NEVER_EXISTED}" AS SELECT 1 AS one'))
        elif kind == "unlogged":
            conn.execute(text(f'CREATE UNLOGGED TABLE public."{NEVER_EXISTED}" (id int)'))
        elif kind == "row_security":
            conn.execute(text(f'ALTER TABLE public."{METRICS}" ENABLE ROW LEVEL SECURITY'))
        else:
            conn.execute(text(f'CREATE TABLE public.cleanup_child () INHERITS (public."{METRICS}")'))
    try:
        assert cleanup.cmd_backup(pg_engine, out_dir) == 1
        assert "is not a table this script handles" in capsys.readouterr().out
        assert not out_dir.exists() and not list(out_dir.parent.glob(".backup.partial-*"))
    finally:
        with pg_engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS public.cleanup_child"))
            conn.execute(text(f'DROP VIEW IF EXISTS public."{NEVER_EXISTED}"')) if kind == "view" else None


# ── verify checks the four names, not just the manifest ──────────────────────

def _empty(doc):
    doc["tables"] = []


def _partial(doc):
    doc["tables"] = doc["tables"][:2]


def _duplicate(doc):
    doc["tables"][2] = dict(doc["tables"][0])


def _unknown(doc):
    doc["tables"][2]["table"] = QUARANTINE_TABLE


def _old_format(doc):
    doc.pop("schema")


def _absent_with_fields(doc):
    doc["tables"][2]["row_count"] = 0


def _no_restore_check(doc):
    doc["tables"][0].pop("restore_check")


def _other_file(doc):
    doc["tables"][0]["csv_file"] = f"../{VECTORS}.csv.gz"


def _bad_status(doc):
    doc["tables"][0]["status"] = "dropped"


@pytest.mark.parametrize("change", [_empty, _partial, _duplicate, _unknown, _old_format, _absent_with_fields,
                                    _no_restore_check, _other_file, _bad_status])
def test_an_incomplete_or_malformed_manifest_fails_verify_and_execute(pg_engine, out_dir, capsys, change):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:                                  # even with every table already gone
        for t in PRESENT:
            conn.execute(text(f'DROP TABLE public."{t}"'))
    _rewrite_manifest(out_dir, change)
    assert cleanup.cmd_verify(pg_engine, out_dir) == 1
    assert "FAIL manifest" in capsys.readouterr().out
    assert cleanup.cmd_execute(pg_engine, out_dir) == 1


def test_verify_fails_while_any_named_table_exists_even_one_absent_at_backup(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    assert cleanup.cmd_execute(pg_engine, out_dir) == 0
    assert cleanup.cmd_verify(pg_engine, out_dir) == 0
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE TABLE public."{NEVER_EXISTED}" (id int)'))
    capsys.readouterr()
    assert cleanup.cmd_verify(pg_engine, out_dir) == 1
    assert f"FAIL {NEVER_EXISTED}: still exists" in capsys.readouterr().out


def test_verify_fails_on_a_receipt_that_is_not_this_backups(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    assert cleanup.cmd_execute(pg_engine, out_dir) == 0
    path = out_dir / cleanup.RECEIPT_NAME
    receipt = json.loads(path.read_text())
    receipt["dropped"] = receipt["dropped"][:1]
    path.write_text(json.dumps(receipt))
    capsys.readouterr()
    assert cleanup.cmd_verify(pg_engine, out_dir) == 1
    assert "FAIL receipt" in capsys.readouterr().out


def test_verify_without_a_receipt_says_the_directory_does_not_record_the_drop(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    with pg_engine.begin() as conn:
        for t in PRESENT:
            conn.execute(text(f'DROP TABLE public."{t}"'))
    assert cleanup.cmd_verify(pg_engine, out_dir) == 0
    assert f"NOTE: no {cleanup.RECEIPT_NAME}" in capsys.readouterr().out


# ── backup never overwrites ──────────────────────────────────────────────────

def test_a_second_backup_into_the_same_directory_is_refused_and_changes_nothing(pg_engine, out_dir, capsys):
    _backup(pg_engine, out_dir)
    before = _tree(out_dir)
    with pg_engine.begin() as conn:                                  # the state a clobbering re-run would record
        for t in PRESENT:
            conn.execute(text(f'DROP TABLE public."{t}"'))
    capsys.readouterr()
    assert cleanup.cmd_backup(pg_engine, out_dir) == 1
    assert "already exists" in capsys.readouterr().out and _tree(out_dir) == before
    empty = out_dir.parent / "empty"
    empty.mkdir()
    assert cleanup.cmd_backup(pg_engine, empty) == 1 and list(empty.iterdir()) == []


def test_a_failed_backup_publishes_nothing(pg_engine, out_dir, monkeypatch, capsys):
    monkeypatch.setattr(cleanup, "_restore_check",
                        lambda raw, work, entry: {"ok": False, "content_sha256": "0" * 64, "row_count": 0})
    assert cleanup.cmd_backup(pg_engine, out_dir) == 1
    assert "did not read back identically" in capsys.readouterr().out
    assert not out_dir.exists() and list(out_dir.parent.iterdir()) == []


# ── an export restores ───────────────────────────────────────────────────────

def test_an_export_restores_to_the_same_rows_and_column_types(pg_engine, out_dir):
    manifest = _backup(pg_engine, out_dir)
    original = {t: _rows(pg_engine, t) for t in PRESENT}
    with pg_engine.connect() as conn:
        types = {t: conn.execute(text("SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull "
                                      "FROM pg_attribute a WHERE a.attrelid = CAST(:r AS regclass) AND a.attnum > 0 "
                                      "AND NOT a.attisdropped ORDER BY a.attnum"), {"r": f'public."{t}"'}).fetchall()
                 for t in PRESENT}
    assert cleanup.cmd_execute(pg_engine, out_dir) == 0
    raw = pg_engine.raw_connection()
    try:
        with raw.cursor() as cur:
            for entry in manifest["tables"]:
                if entry["status"] != "exported":
                    continue
                cur.execute(entry["create_table_sql"])               # the recorded recipe, as written
                with gzip.open(out_dir / entry["csv_file"], "rb") as fh:
                    cur.copy_expert(f'COPY public."{entry["table"]}" FROM STDIN WITH (FORMAT csv, HEADER true)', fh)
        raw.commit()
    finally:
        raw.close()
    for t in PRESENT:
        assert sorted(map(repr, _rows(pg_engine, t))) == sorted(map(repr, original[t]))
    with pg_engine.connect() as conn:
        for t in PRESENT:
            now = conn.execute(text("SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull "
                                    "FROM pg_attribute a WHERE a.attrelid = CAST(:r AS regclass) AND a.attnum > 0 "
                                    "AND NOT a.attisdropped ORDER BY a.attnum"), {"r": f'public."{t}"'}).fetchall()
            assert now == types[t]


def test_the_restore_check_fails_when_the_file_is_not_what_was_exported(pg_engine, out_dir, tmp_path):
    manifest = _backup(pg_engine, out_dir)
    entry = next(e for e in manifest["tables"] if e["table"] == METRICS)
    work = tmp_path / "tampered"
    work.mkdir()
    (work / entry["csv_file"]).write_bytes(gzip.compress(b"ticker,adr\nAAA,1.1\nBBB,0.2\n"))
    raw = pg_engine.raw_connection()
    try:
        assert cleanup._restore_check(raw, out_dir, entry)["ok"] is True
        result = cleanup._restore_check(raw, work, entry)
        assert result["ok"] is False and result["row_count"] == 2
    finally:
        raw.close()
    with pg_engine.connect() as conn:                                # the scratch table never outlives its transaction
        assert conn.execute(text("SELECT count(*) FROM pg_class WHERE relname = 'backup_table_cleanup_restore_check'")
                            ).scalar() == 0
