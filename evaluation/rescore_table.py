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
  ``evidence`` (jsonb); the price columns nullable; the status CHECK and the
  outcome-shape CHECK present, of type CHECK, on this table and validated; the
  guard function present; the row trigger (BEFORE UPDATE OR DELETE, FOR EACH
  ROW) and the TRUNCATE trigger present, enabled and calling the guard.
* ``partial``: anything else (a drifted or half-applied table). Never upgraded
  and never written to; the problems say what differs.

The migration upgrades only ``absent`` and ``legacy``, refuses ``partial``
before any change, and raises unless the result is ``ready``.
``rescore_predictions(apply=True)`` writes only to a ``ready`` table.

On a database other than PostgreSQL (the unit tests' SQLite stand-ins) only
the columns can be read, so :func:`table_status` checks columns only there.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import inspect, text

TABLE = "oracle_prediction_rescores"
STATUS_CHECK = "oracle_prediction_rescores_status_check"
SHAPE_CHECK = "oracle_prediction_rescores_outcome_shape"
GUARD = "oracle_prediction_rescores_append_only_guard"
ROW_TRIGGER = "oracle_prediction_rescores_no_row_mutation"
TRUNCATE_TRIGGER = "oracle_prediction_rescores_no_truncate"
MIGRATION = "op_rescores_no_data_20261203"
# Constraints the CLI's DDL already creates (auto-named), required in both shapes.
KEPT_CONSTRAINTS: dict[str, str] = {
    "oracle_prediction_rescores_pkey": "p",
    "oracle_prediction_rescores_score_class_check": "c",
    "oracle_prediction_rescores_official_check": "c",
    "oracle_prediction_rescores_verdict_check": "c",
}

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
    SELECT conname, contype, convalidated FROM pg_constraint
    WHERE conrelid = to_regclass(:t) AND conname = ANY(:names)
""")
_FUNCTION_SQL = text("SELECT p.oid FROM pg_proc p WHERE p.proname = :f "
                     "AND p.pronamespace = to_regnamespace(current_schema())")
_TRIGGERS_SQL = text("""
    SELECT t.tgname, t.tgtype, t.tgenabled, p.proname
    FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid
    WHERE t.tgrelid = to_regclass(:t) AND NOT t.tgisinternal
""")

# pg_trigger.tgtype bits
_ROW, _BEFORE, _DELETE, _UPDATE, _TRUNCATE = 1, 2, 8, 16, 32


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
    cons = {r[0]: (r[1], bool(r[2])) for r in conn.execute(
        _CONSTRAINTS_SQL, {"t": TABLE, "names": [STATUS_CHECK, SHAPE_CHECK, *KEPT_CONSTRAINTS]})}
    guard = conn.execute(_FUNCTION_SQL, {"f": GUARD}).scalar() is not None
    trigs = {r[0]: (int(r[1]), r[2], r[3]) for r in conn.execute(_TRIGGERS_SQL, {"t": TABLE})}

    missing_legacy = sorted(set(LEGACY_COLUMNS) - set(cols))
    if missing_legacy:
        return "partial", [f"missing column {c}" for c in missing_legacy]
    kept = [f"missing constraint {n}" for n, kind in KEPT_CONSTRAINTS.items()
            if cons.get(n) != (kind, True)]
    if kept:
        return "partial", kept

    migrated_pieces = (set(NEW_COLUMNS) & set(cols)) or (
        {STATUS_CHECK, SHAPE_CHECK} & set(cons)) or guard or (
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
    for name in (STATUS_CHECK, SHAPE_CHECK):
        if name not in cons:
            problems.append(f"missing constraint {name}")
        elif cons[name] != ("c", True):
            problems.append(f"constraint {name} is not a validated CHECK")
    if not guard:
        problems.append(f"missing function {GUARD}()")
    expected_triggers = {
        ROW_TRIGGER: _ROW | _BEFORE | _DELETE | _UPDATE,
        TRUNCATE_TRIGGER: _BEFORE | _TRUNCATE,
    }
    for name, bits in expected_triggers.items():
        if name not in trigs:
            problems.append(f"missing trigger {name}")
            continue
        tgtype, enabled, func = trigs[name]
        if tgtype != bits:
            problems.append(f"trigger {name} has type {tgtype}, expected {bits}")
        if enabled != "O":
            problems.append(f"trigger {name} is not enabled (tgenabled={enabled!r})")
        if func != GUARD:
            problems.append(f"trigger {name} calls {func}(), expected {GUARD}()")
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
