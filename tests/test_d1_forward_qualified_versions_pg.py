"""The receipts design §9 table refusal of ``qualified_versions.tables_check`` on real PostgreSQL (GRID #1129).

A forward-D1 read refuses a receipts table or store with row-level security or a child table (note D1 of the
7723061145 verdict). The schema is the migration's own, built by the ``db`` fixture of
``tests/test_d1_visibility_receipts_pg.py`` in a throwaway schema of ``GRID_TEST_DB_URL``; the check reads as
``grid_d1_writer``. Without a test database the tests skip, unless ``REQUIRE_D1_RECEIPTS_PG=1`` (CI).
"""

from __future__ import annotations

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.d1_forward import qualified_versions as QV
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


def test_the_migration_built_tables_pass(writer: Engine) -> None:
    assert QV.tables_check(writer) == []


def test_row_level_security_on_a_store_is_refused(db: Engine, writer: Engine) -> None:  # noqa: F811
    with db.begin() as conn:  # only an owner can: outside the §8 writer model
        conn.execute(text("ALTER TABLE d1_price_bars ENABLE ROW LEVEL SECURITY"))
        conn.execute(text("ALTER TABLE d1_visibility_receipts FORCE ROW LEVEL SECURITY"))
    assert QV.tables_check(writer) == ["d1_visibility_receipts: row-level security", "d1_price_bars: row-level security"]


def test_a_child_table_is_refused(db: Engine, writer: Engine) -> None:  # noqa: F811
    with db.begin() as conn:
        conn.execute(text("CREATE TABLE d1_snapshots_child () INHERITS (d1_snapshots)"))
    assert QV.tables_check(writer) == ["d1_snapshots: has a child table"]


def test_a_missing_table_is_refused(writer: Engine) -> None:
    assert QV.tables_check(writer, ("d1_visibility_receipts", "d1_no_such_table")) == ["d1_no_such_table: missing"]
