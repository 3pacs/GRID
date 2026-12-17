"""The shape of ``oracle_prediction_rescores``: one check for the migration and the writer.

Migration ``op_rescores_no_data_20261203`` moves the table from the shape the
CLI created at run time (``legacy``) to one that holds No data Rescores and is
append-only (``ready``). :func:`table_status` reads the catalog and says which
shape the table is in:

* ``absent``: no table.
* ``legacy``: exactly the CLI shape (every legacy column with its legacy
  nullability, none of this migration's columns, constraints, guard function
  or triggers).
* ``ready``: every postcondition of the migration holds -- the legacy columns,
  ``status`` (text, NOT NULL, default ``'verdict'``), ``reason`` (text) and
  ``evidence`` (jsonb); the price columns nullable; every constraint present
  with exactly the expected definition (``pg_get_constraintdef``, compared
  without whitespace or case; the primary key on ``(prediction_id,
  scoring_version)``), validated, and no other constraint; the guard a
  zero-argument PL/pgSQL trigger function in the current schema whose body is
  the migration's; the row trigger (BEFORE UPDATE OR DELETE, FOR EACH ROW) and
  the TRUNCATE trigger present, enabled, and bound to that function's oid.
* ``partial``: anything else (a drifted or half-applied table). Never upgraded
  and never written to; the problems say what differs.

The migration upgrades only ``absent`` and ``legacy``, refuses ``partial``
before any change, and raises unless the result is ``ready``.
``rescore_predictions(apply=True)`` writes only to a ``ready`` table.

On a database other than PostgreSQL (the unit tests' SQLite stand-ins) only
the columns can be read, so :func:`table_status` checks columns only there.
"""

from __future__ import annotations

import re
from typing import Any

from sqlalchemy import inspect, text

TABLE = "oracle_prediction_rescores"
STATUS_CHECK = "oracle_prediction_rescores_status_check"
SHAPE_CHECK = "oracle_prediction_rescores_outcome_shape"
GUARD = "oracle_prediction_rescores_append_only_guard"
ROW_TRIGGER = "oracle_prediction_rescores_no_row_mutation"
TRUNCATE_TRIGGER = "oracle_prediction_rescores_no_truncate"
MIGRATION = "op_rescores_no_data_20261203"
# Every constraint, by name -> (type, definition as pg_get_constraintdef renders it;
# identical on PostgreSQL 14, 15 and 16; compared without whitespace or case
# outside quotes, quoted literals exact). The
# first four come from the CLI's DDL (auto-named) and are required in both shapes.
KEPT_CONSTRAINTS: dict[str, tuple[str, str]] = {
    "oracle_prediction_rescores_pkey": ("p", "PRIMARY KEY (prediction_id, scoring_version)"),
    "oracle_prediction_rescores_score_class_check": (
        "c", "CHECK ((score_class = 'exploratory_hindsight'::text))"),
    "oracle_prediction_rescores_official_check": ("c", "CHECK ((official = false))"),
    "oracle_prediction_rescores_verdict_check": (
        "c", "CHECK ((verdict = ANY (ARRAY['hit'::text, 'partial'::text, 'miss'::text])))"),
}
NEW_CONSTRAINTS: dict[str, tuple[str, str]] = {
    STATUS_CHECK: ("c", "CHECK ((status = ANY (ARRAY['verdict'::text, 'no_data'::text])))"),
    SHAPE_CHECK: ("c", (
        "CHECK ((((status = 'verdict'::text) AND (verdict IS NOT NULL) AND (reason IS NULL) "
        "AND (entry_price IS NOT NULL) AND (actual_price IS NOT NULL) "
        "AND (actual_move_pct IS NOT NULL) AND (pnl_pct IS NOT NULL) "
        "AND (price_session_date IS NOT NULL)) OR ((status = 'no_data'::text) "
        "AND (verdict IS NULL) AND (reason IS NOT NULL) AND (actual_move_pct IS NULL) "
        "AND (pnl_pct IS NULL))))"
    )),
}
# The guard's PL/pgSQL body, exactly as the migration creates it (prosrc keeps the
# source text; compared without whitespace).
GUARD_BODY = """
        BEGIN
            RAISE EXCEPTION 'oracle_prediction_rescores is append-only: % on % refused',
                TG_OP, TG_TABLE_NAME USING ERRCODE = 'restrict_violation';
        END
        """

# column -> (NOT NULL in the legacy shape, NOT NULL once migrated)
LEGACY_COLUMNS: dict[str, tuple[bool, bool]] = {
    "prediction_id": (True, True),
    "scoring_version": (True, True),
    "score_class": (True, True),
    "official": (True, True),
    "prior_verdict": (True, True),
    "prior_score_notes": (False, False),
    "verdict": (True, False),
    "entry_price": (True, False),
    "actual_price": (True, False),
    "actual_move_pct": (True, False),
    "pnl_pct": (True, False),
    "price_session_date": (True, False),
    "price_source": (False, False),
    "price_pull_timestamp": (False, False),
    "expiry_rule": (True, True),
    "notes": (False, False),
    "rescored_at": (True, True),
}
# column -> (data type, NOT NULL)
NEW_COLUMNS: dict[str, tuple[str, bool]] = {
    "status": ("text", True),
    "reason": ("text", False),
    "evidence": ("jsonb", False),
}

_COLUMNS_SQL = text("""
    SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull,
           pg_get_expr(d.adbin, d.adrelid)
    FROM pg_attribute a
    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attrelid = to_regclass(:t) AND a.attnum > 0 AND NOT a.attisdropped
""")
_CONSTRAINTS_SQL = text("""
    SELECT conname, contype, convalidated, pg_get_constraintdef(oid) FROM pg_constraint
    WHERE conrelid = to_regclass(:t)
""")
# The guard: a zero-argument function of this name in the current schema.
_FUNCTION_SQL = text("""
    SELECT p.oid, l.lanname, p.prorettype::regtype::text, p.prosrc
    FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang
    WHERE p.proname = :f AND p.pronargs = 0
      AND p.pronamespace = to_regnamespace(current_schema())
""")
_TRIGGERS_SQL = text("""
    SELECT t.tgname, t.tgtype, t.tgenabled, t.tgfoid
    FROM pg_trigger t
    WHERE t.tgrelid = to_regclass(:t) AND NOT t.tgisinternal
""")

# pg_trigger.tgtype bits
_ROW, _BEFORE, _DELETE, _UPDATE, _TRUNCATE = 1, 2, 8, 16, 32


_QUOTED = re.compile(r"""('(?:[^']|'')*'|"(?:[^"]|"")*")""")


def _norm(definition: str | None) -> str:
    """A definition for comparison: quoted literals and identifiers exact, the rest folded.

    Outside quotes, whitespace is dropped and case folded (pg_get_constraintdef's
    layout and keyword case carry no meaning). Inside single or double quotes
    nothing changes: ``'no_data'``, ``'No_data'`` and ``'no data'`` stay three
    different values. ``pg_get_constraintdef`` appends `` NOT VALID`` to an
    unvalidated constraint; validation is checked on its own (convalidated), so
    a trailing NOT VALID outside quotes is not part of the definition.
    """
    parts = _QUOTED.split((definition or "").strip())
    out = []
    for i, part in enumerate(parts):
        if i % 2:                       # a quoted literal or identifier: exact
            out.append(part)
        else:
            out.append(re.sub(r"\s+", "", part).lower())
    folded = "".join(out)
    return folded[: -len("notvalid")] if folded.endswith("notvalid") else folded


def _constraint_problems(cons: dict[str, tuple[str, bool, str]],
                         expected: dict[str, tuple[str, str]]) -> list[str]:
    problems = []
    for name, (kind, definition) in expected.items():
        if name not in cons:
            problems.append(f"missing constraint {name}")
            continue
        got_kind, validated, got_def = cons[name]
        if got_kind != kind or _norm(got_def) != _norm(definition):
            problems.append(f"constraint {name} definition differs: {got_def!r}")
        if not validated:
            problems.append(f"constraint {name} is not validated")
    return problems


def _exists(conn: Any) -> bool:
    if conn.dialect.name == "postgresql":
        return conn.execute(text("SELECT to_regclass(:t)"), {"t": TABLE}).scalar() is not None
    return inspect(conn).has_table(TABLE)


def table_status(conn: Any) -> tuple[str, list[str]]:
    """``(status, problems)``: ``absent``, ``legacy``, ``ready`` or ``partial`` (see the module)."""
    if not _exists(conn):
        return "absent", []
    if conn.dialect.name != "postgresql":
        names = {c["name"] for c in inspect(conn).get_columns(TABLE)}
        missing_legacy = sorted(set(LEGACY_COLUMNS) - names)
        new = set(NEW_COLUMNS) & names
        if missing_legacy:
            return "partial", [f"missing column {c}" for c in missing_legacy]
        if not new:
            return "legacy", []
        if new == set(NEW_COLUMNS):
            return "ready", []
        return "partial", [f"missing column {c}" for c in sorted(set(NEW_COLUMNS) - new)]

    cols = {r[0]: (r[1], bool(r[2]), r[3]) for r in conn.execute(_COLUMNS_SQL, {"t": TABLE})}
    cons = {r[0]: (r[1], bool(r[2]), r[3]) for r in conn.execute(_CONSTRAINTS_SQL, {"t": TABLE})}
    guard_row = conn.execute(_FUNCTION_SQL, {"f": GUARD}).fetchone()
    trigs = {r[0]: (int(r[1]), r[2], int(r[3])) for r in conn.execute(_TRIGGERS_SQL, {"t": TABLE})}

    missing_legacy = sorted(set(LEGACY_COLUMNS) - set(cols))
    if missing_legacy:
        return "partial", [f"missing column {c}" for c in missing_legacy]
    kept = _constraint_problems(cons, KEPT_CONSTRAINTS)
    if kept:
        return "partial", kept

    migrated_pieces = (set(NEW_COLUMNS) & set(cols)) or (
        set(NEW_CONSTRAINTS) & set(cons)) or guard_row is not None or (
        {ROW_TRIGGER, TRUNCATE_TRIGGER} & set(trigs))
    if not migrated_pieces:
        legacy_problems = [
            f"{c} is {'nullable' if not cols[c][1] else 'NOT NULL'}, legacy shape has "
            f"{'NOT NULL' if before else 'nullable'}"
            for c, (before, _after) in LEGACY_COLUMNS.items() if cols[c][1] != before
        ]
        return ("legacy", []) if not legacy_problems else ("partial", legacy_problems)

    problems: list[str] = []
    for c, (_before, after) in LEGACY_COLUMNS.items():
        if cols[c][1] != after:
            problems.append(f"{c} should be {'NOT NULL' if after else 'nullable'}")
    for c, (dtype, notnull) in NEW_COLUMNS.items():
        if c not in cols:
            problems.append(f"missing column {c}")
            continue
        if cols[c][0] != dtype:
            problems.append(f"{c} is {cols[c][0]}, expected {dtype}")
        if cols[c][1] != notnull:
            problems.append(f"{c} should be {'NOT NULL' if notnull else 'nullable'}")
    if "status" in cols and (cols["status"][2] or "").split("::")[0] != "'verdict'":
        problems.append(f"status default is {cols['status'][2]!r}, expected 'verdict'")
    problems += _constraint_problems(cons, NEW_CONSTRAINTS)
    extra = sorted(set(cons) - set(KEPT_CONSTRAINTS) - set(NEW_CONSTRAINTS))
    problems += [f"unexpected constraint {n}: {cons[n][2]!r}" for n in extra]
    guard_oid = None
    if guard_row is None:
        problems.append(f"missing function {GUARD}()")
    else:
        guard_oid, lang, rettype, body = int(guard_row[0]), guard_row[1], guard_row[2], guard_row[3]
        if lang != "plpgsql" or rettype != "trigger":
            problems.append(f"function {GUARD}() is {lang} returning {rettype}, expected plpgsql trigger")
        if _norm(body) != _norm(GUARD_BODY):
            problems.append(f"function {GUARD}() body differs from the migration's guard")
    expected_triggers = {
        ROW_TRIGGER: _ROW | _BEFORE | _DELETE | _UPDATE,
        TRUNCATE_TRIGGER: _BEFORE | _TRUNCATE,
    }
    for name, bits in expected_triggers.items():
        if name not in trigs:
            problems.append(f"missing trigger {name}")
            continue
        tgtype, enabled, func_oid = trigs[name]
        if tgtype != bits:
            problems.append(f"trigger {name} has type {tgtype}, expected {bits}")
        if enabled != "O":
            problems.append(f"trigger {name} is not enabled (tgenabled={enabled!r})")
        if guard_oid is None or func_oid != guard_oid:
            problems.append(f"trigger {name} does not call this schema's {GUARD}()")
    return ("ready", []) if not problems else ("partial", problems)


def require_ready(conn: Any) -> None:
    """Raise unless the table is ``ready`` (the writer's precondition)."""
    status, problems = table_status(conn)
    if status != "ready":
        detail = f": {'; '.join(problems)}" if problems else ""
        raise RuntimeError(
            f"{TABLE} is {status}, not the shape migration {MIGRATION} leaves{detail}; "
            "nothing was written"
        )
