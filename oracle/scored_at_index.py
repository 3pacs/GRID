"""The ``oracle_predictions(scored_at)`` index the postmortem readers rely on.

``intelligence.postmortem.miss_on_or_after_sql`` starts from the predictions scored inside a window,
which is only cheap through this index. It is created in exactly two places, and both use
``index_status`` to decide and to confirm:

* migration ``op_scored_at_idx_20261129`` builds it CONCURRENTLY on an existing table and fails
  (so a release does not repoint) unless the result is ``"ready"``;
* ``OracleEngine._ensure_tables`` creates it in the same transaction as a brand-new table (empty, so
  instant), covering a database migrated before the Oracle's first start, where the migration had
  no table to index. On an existing table it never builds inline.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import text

INDEX_NAME = "idx_oracle_pred_scored_at"
TABLE = "oracle_predictions"
KEY_COLUMN = "scored_at"
DEFINITION = f"ON {TABLE} ({KEY_COLUMN})"

# One row describing the same-name index in the current schema, or none.
_STATUS_SQL = text("""
    SELECT (ix.indrelid = to_regclass(:table)) AS on_table,
           am.amname = 'btree' AS is_btree,
           ix.indnatts = 1 AND ix.indnkeyatts = 1 AS one_key,
           (SELECT a.attname FROM pg_attribute a
             WHERE a.attrelid = ix.indrelid AND a.attnum = ix.indkey[0]) AS key_column,
           ix.indpred IS NULL AS no_predicate,
           ix.indexprs IS NULL AS no_expression,
           ix.indisunique AS is_unique,
           ix.indisvalid AS is_valid,
           ix.indisready AS is_ready
      FROM pg_index ix
      JOIN pg_class c ON c.oid = ix.indexrelid
      JOIN pg_am am ON am.oid = c.relam
     WHERE ix.indexrelid = to_regclass(:name)
""")


def index_status(conn: Any) -> str:
    """``"absent"``, ``"ready"``, ``"invalid"`` or ``"wrong"`` for the index in the current schema.

    ``"ready"`` means: on ``oracle_predictions``, btree, the single key ``scored_at``, no predicate
    or expression, not unique, valid and ready. ``"invalid"``: that exact shape, but left unfinished
    by an interrupted concurrent build. ``"wrong"``: an index of this name with any other shape (or on
    another table), which no caller may treat as this index or drop.
    """
    row = conn.execute(_STATUS_SQL, {"table": TABLE, "name": INDEX_NAME}).fetchone()
    if row is None:
        return "absent"
    on_table, is_btree, one_key, key_column, no_predicate, no_expression, is_unique, is_valid, is_ready = row
    if not (on_table and is_btree and one_key and key_column == KEY_COLUMN
            and no_predicate and no_expression and not is_unique):
        return "wrong"
    return "ready" if (is_valid and is_ready) else "invalid"


def index_owner(conn: Any) -> str | None:
    """The relation the same-name index belongs to (``schema.table``), or None when there is none."""
    return conn.execute(
        text("SELECT indrelid::regclass::text FROM pg_index WHERE indexrelid = to_regclass(:n)"),
        {"n": INDEX_NAME},
    ).scalar()


def main() -> int:
    """The operator's completion check after a deploy: ``python -m oracle.scored_at_index``.

    Prints the status and exits 0 when it is ``ready``, 1 when it is not, and 2 when there is no
    ``oracle_predictions`` table yet (expected before the Oracle's first start, which creates both).
    """
    from db import get_engine

    with get_engine().connect() as conn:
        if not table_exists(conn):
            print(f"{INDEX_NAME}: no {TABLE} table yet (the Oracle's first start creates both)")
            return 2
        status = index_status(conn)
        owner = index_owner(conn) if status == "wrong" else None
    print(f"{INDEX_NAME}: {status}" + (f" (the existing index is on {owner})" if owner else ""))
    return 0 if status == "ready" else 1


def table_exists(conn: Any) -> bool:
    return conn.execute(text("SELECT to_regclass(:t)"), {"t": TABLE}).scalar() is not None


if __name__ == "__main__":
    raise SystemExit(main())
