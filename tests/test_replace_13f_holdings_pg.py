"""PostgreSQL proof of the 13F replacement, on the migrations' own tables."""

from __future__ import annotations

import os
import threading
from datetime import date, timedelta
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from ingestion.altdata import sec_13f_live as live
from ingestion.altdata.rebuild_13f_holdings import HoldingsRebuild, QuarterOutcome
from ingestion.altdata.replace_13f_holdings import plan_id
from tests import test_replace_13f_holdings as shared
from tests import test_sec_13f_live_removals as removals

DB_URL = os.environ.get("GRID_TEST_DB_URL", "")
pytestmark = [pytest.mark.integration, pytest.mark.skipif(not DB_URL, reason="GRID_TEST_DB_URL is not set")]

HOLDINGS_SQL = Path(__file__).resolve().parents[1] / "migrations/0020_institutional_holdings.sql"


@pytest.fixture()
def engine(monkeypatch):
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


class TestLiveRemovals(removals.Cases):
    """The live writer removes what a restatement dropped, on the migrations' tables."""

    @pytest.mark.parametrize("sql", [
        # A new row; and a newer version of a row the restatement holds, while it drops two others.
        "INSERT INTO institutional_holdings (cik, holder_name, ticker, cusip, report_date, filed_date, source) "
        "VALUES (:c, :h, 'LATE', 'FXLATE001', :r, :f, 'sec_13f_live')",
        "UPDATE institutional_holdings SET shares_held = 9, filed_date = :f "
        "WHERE cik = :c AND holder_name = :h AND ticker = 'T0' AND report_date = :r",
    ])
    def test_what_changes_while_the_filing_is_read_is_seen_under_the_lock(self, engine, edgar, sql):
        """The writer waits for the lock, then decides on what is stored by then."""
        removals.ingest(engine)
        removals.restate(edgar, removals.KEPT)
        done = []
        with engine.begin() as conn:
            live.lock_quarter(conn, removals.s.CIK_ALPHA, removals.REPORT)
            thread = threading.Thread(target=lambda: done.append(removals.ingest(engine)))
            thread.start()
            thread.join(2.0)
            assert thread.is_alive()
            conn.execute(text(sql),
                         {"c": removals.s.CIK_ALPHA, "h": removals.s.ALPHA, "r": removals.REPORT,
                          "f": removals.RESTATED + timedelta(days=9)})
            changed = [dict(r) for r in conn.execute(text(
                "SELECT ticker, shares_held, filed_date FROM institutional_holdings ORDER BY id")).mappings()]
        thread.join(20)
        assert "from a later filing than A-0R" in done[0].withheld[0]
        with engine.connect() as conn:
            assert [dict(r) for r in conn.execute(text(
                "SELECT ticker, shares_held, filed_date FROM institutional_holdings ORDER BY id")).mappings()] == changed
        assert removals.archive(engine) == []


class TestPostgres(shared.Cases):
    def test_a_failure_part_way_leaves_the_quarter_as_it_was(self, engine):
        shared.fill(engine)
        plan, _ = shared.job(engine).plan()
        # The archive already holds a row of this run: its insert fails after the new row went in.
        shared.change(engine,
            "INSERT INTO institutional_holdings_replaced (run_id, row_id, change, cik, report_date, holder_name, ticker, "
            "replaced_at) SELECT :run, id, 'updated', cik, report_date, holder_name, ticker, now() "
            "FROM institutional_holdings WHERE ticker = 'THOU'", run=plan_id(plan))
        before = shared.table(engine)
        with pytest.raises(Exception, match="institutional_holdings_replaced_pkey"):
            shared.job(engine).apply(plan)
        assert shared.table(engine) == before
        assert [m["status"] for m in shared.table(engine, "institutional_holdings_checks", "cik")
                if m["report_date"] == shared.READ.isoformat()] == []

    def test_a_correction_between_the_rebuild_and_the_plan_is_seen(self, engine):
        """Same filing date, same rows, same created_at: only the row version tells."""
        shared.fill(engine)
        shared.change(engine, "UPDATE institutional_holdings SET shares_held = 200 WHERE ticker = 'THOU'")
        before = shared.table(engine)
        plan, counts = shared.job(engine).plan()
        assert counts["quarters left: a stored row was written after the rebuild read it"] == 1
        shared.job(engine).apply(plan)
        assert shared.table(engine) == before

    def test_the_live_writer_and_the_replacement_wait_for_each_other(self, engine):
        """The writer inserts a new ticker, which no row lock would have stopped."""
        shared.fill(engine)
        plan, _ = shared.job(engine).plan()
        done = []
        thread = threading.Thread(target=lambda: done.append(shared.job(engine).apply(plan)))
        with engine.begin() as conn:
            live.lock_quarter(conn, shared.CIK, shared.READ)
            conn.execute(text("INSERT INTO institutional_holdings (cik, holder_name, ticker, report_date, filed_date, source) "
                              "VALUES (:c, :h, 'LATE', :r, :f, 'sec_13f_live')"),
                         {"c": shared.CIK, "h": shared.HOLDER, "r": shared.READ, "f": shared.FILED})
            thread.start()
            thread.join(1.0)
            assert thread.is_alive()
        thread.join(20)
        assert done[0]["quarters left: its stored rows were added or removed since the rebuild"] == 1
        assert "LATE" in {row["ticker"] for row in shared.table(engine)}

    def test_the_live_writer_does_not_write_beside_rows_it_did_not_see(self, engine):
        shared.fill(engine)
        shared.apply(engine)
        before = shared.table(engine)
        writer = live.SEC13FLiveIngestor(engine=engine, cusip_map=live.CusipTickerMap(data_dirs=[]))
        filing = live.LatestFiling(accession="A-9", filing_date=date(2022, 6, 1), report_date=shared.READ, form="13F-HR/A")
        filer = live.Filer("fixture", shared.CIK, shared.HOLDER)
        amended = [({"cusip": "CUSIPSAME", "shares": 7, "value": 70}, "SAME")]     # settled before MISS was put in
        assert "does not stand on a restatement" in writer._write_quarter(filer, filing, amended).kept
        assert shared.table(engine) == before

    def test_the_rebuild_records_a_quarter_under_the_same_lock(self, engine):
        shared.store(engine, shared.READ, shared.FILED, shared.STORED_READ)
        job = HoldingsRebuild(engine, cusip_map=live.CusipTickerMap(data_dirs=[]))
        outcome = QuarterOutcome("withheld", "test")
        thread = threading.Thread(target=job._record, args=(shared.CIK, None, shared.READ, 5, outcome))
        with engine.begin() as conn:
            live.lock_quarter(conn, shared.CIK, shared.READ)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive()
        thread.join(20)
        assert len(shared.table(engine, "institutional_holdings_rebuild_quarters", "cik")) == 1
