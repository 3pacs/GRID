"""evaluation/rescore_table.py on a non-PostgreSQL stand-in (columns only).

The full catalog check (constraints, guard function, triggers) runs on
PostgreSQL in tests/test_rescores_no_data_migration_pg.py.
"""

from __future__ import annotations

import pytest
from sqlalchemy import create_engine, text

from evaluation.rescore_table import (
    LEGACY_COLUMNS,
    NEW_COLUMNS,
    require_ready,
    table_status,
)


def _engine(columns: list[str] | None):
    eng = create_engine("sqlite://")
    if columns is not None:
        with eng.begin() as c:
            c.execute(text("CREATE TABLE oracle_prediction_rescores (" + ", ".join(
                f"{name} TEXT" for name in columns) + ")"))
    return eng


@pytest.mark.parametrize(("columns", "expected"), [
    (None, "absent"),
    (list(LEGACY_COLUMNS), "legacy"),
    ([*LEGACY_COLUMNS, *NEW_COLUMNS], "ready"),
    ([*LEGACY_COLUMNS, "status"], "partial"),
    ([c for c in LEGACY_COLUMNS if c != "notes"], "partial"),
])
def test_table_status_by_columns(columns, expected):
    with _engine(columns).connect() as conn:
        assert table_status(conn)[0] == expected


def test_require_ready_names_the_migration_and_the_problem():
    with _engine([*LEGACY_COLUMNS, "status"]).connect() as conn:
        with pytest.raises(RuntimeError, match="partial.*op_rescores_no_data_20261203.*missing column evidence"):
            require_ready(conn)
    with _engine([*LEGACY_COLUMNS, *NEW_COLUMNS]).connect() as conn:
        require_ready(conn)


def test_norm_folds_layout_and_keywords_but_keeps_literals_exact():
    from evaluation.rescore_table import _norm

    expected = "CHECK ((status = ANY (ARRAY['verdict'::text, 'no_data'::text])))"
    assert _norm(expected) == _norm("check ( ( STATUS = any (array['verdict'::TEXT,'no_data'::text])))")
    assert _norm(expected) == _norm(expected + " NOT VALID")
    assert _norm(expected) != _norm(expected.replace("'no_data'", "'No_data'"))
    assert _norm("CHECK ((s = 'no data'::text))") != _norm("CHECK ((s = 'nodata'::text))")
    assert _norm('CHECK (("Status" = 1))') != _norm('CHECK (("status" = 1))')
    assert _norm("CHECK ((s = 'it''s'::text))") != _norm("CHECK ((s = 'its'::text))")
