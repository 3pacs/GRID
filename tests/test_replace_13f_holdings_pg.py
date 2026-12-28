"""PostgreSQL proof of the 13F replacement, on the migrations' own tables."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from tests import test_replace_13f_holdings as shared

DB_URL = os.environ.get("GRID_TEST_DB_URL", "")
pytestmark = [pytest.mark.integration, pytest.mark.skipif(not DB_URL, reason="GRID_TEST_DB_URL is not set")]

HOLDINGS_SQL = Path(__file__).resolve().parents[1] / "migrations/0020_institutional_holdings.sql"


class TestPostgres(shared.Cases):
    @pytest.fixture()
    def engine(self, monkeypatch):
        eng = create_engine(DB_URL)
        create = HOLDINGS_SQL.read_text(encoding="utf-8").split("-- ====== GRANT FOOTER")[0]
        with eng.begin() as conn:
            conn.execute(text(
                "DROP TABLE IF EXISTS institutional_holdings, institutional_holdings_rebuild, "
                "institutional_holdings_rebuild_quarters, institutional_holdings_replaced, institutional_holdings_checks"))
            conn.exec_driver_sql(create)
            for statement in shared.ddl(monkeypatch):
                conn.execute(text(statement))
        yield eng
        eng.dispose()

    def test_a_failure_part_way_leaves_the_quarter_as_it_was(self, engine):
        shared.fill(engine)
        with engine.begin() as conn:        # the archive already holds a row of this run: its insert fails
            conn.execute(text(
                "INSERT INTO institutional_holdings_replaced (run_id, row_id, change, cik, report_date, holder_name, ticker, "
                "replaced_at) SELECT 'r1', id, 'updated', cik, report_date, holder_name, ticker, now() "
                "FROM institutional_holdings WHERE ticker = 'THOU'"))
        before = shared.table(engine)
        with pytest.raises(Exception, match="institutional_holdings_replaced_pkey"):
            shared.job(engine).apply("r1")
        assert shared.table(engine) == before
        assert shared.table(engine, "institutional_holdings_checks", "cik") == []
