"""PostgreSQL proof of the 13F rebuild: the migration's tables, one run, and the comparison."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from tests import test_rebuild_13f_holdings as shared
from tests import thirteenf_holdings_support as s

DB_URL = os.environ.get("GRID_TEST_DB_URL", "")
pytestmark = [pytest.mark.integration, pytest.mark.skipif(not DB_URL, reason="GRID_TEST_DB_URL is not set")]

HOLDINGS_SQL = Path(__file__).resolve().parents[1] / "migrations/0020_institutional_holdings.sql"


@pytest.fixture()
def engine(monkeypatch):
    eng = create_engine(DB_URL)
    create = HOLDINGS_SQL.read_text(encoding="utf-8").split("-- ====== GRANT FOOTER")[0]
    with eng.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS institutional_holdings, institutional_holdings_rebuild, "
                          "institutional_holdings_rebuild_quarters"))
        conn.exec_driver_sql(create)
        for statement in shared.ddl(monkeypatch):
            conn.execute(text(statement))
    yield eng
    eng.dispose()


def test_the_comparison_says_what_was_wrong_with_the_stored_rows(engine, monkeypatch):
    option = ("FXCO00000", "T0 CORP", 80_000, 2_000, "Put")
    shared.use_edgar(
        monkeypatch,
        s.Filing("A-1", shared.NEW_FILED, shared.NEW, shared._book(0.04)),                  # unit unsettled
        s.Filing("A-0", shared.OLD_FILED, shared.OLD, shared._book(0.05), options=(option,)),
        s.Filing("A-T", shared.TEXT_FILED, shared.TEXT, {}, infotable="missing", cover="missing"),
    )
    shared.store(engine, shared.NEW, shared.NEW_FILED, 0.04)
    shared.store(engine, shared.OLD, shared.OLD_FILED, 0.05)                                 # stored as dollars
    shared.store(engine, shared.TEXT, shared.TEXT_FILED, 40.0)
    with engine.begin() as conn:        # the option was added into one stored row; one row is gone from the filing
        conn.execute(text("UPDATE institutional_holdings SET shares_held = 3000 WHERE ticker = 'T0' AND report_date = :r"),
                     {"r": shared.OLD})
        conn.execute(text("UPDATE institutional_holdings SET ticker = 'GONE' WHERE ticker = 'T1' AND report_date = :r"),
                     {"r": shared.OLD})
    before = shared.stored(engine)

    job = shared.rebuilder(engine)
    assert job.run() == {"read": 2, "carried": 1}
    assert shared.stored(engine) == before
    assert job.outstanding() == {}

    found = {(status, shares, value): (lines, quarters) for status, shares, value, lines, quarters in job.compare()["lines"]}
    assert found == {
        ("read", "same shares", "one value unknown"): (12, 1),
        ("read", "same shares", "rebuilt value is 1,000 times larger"): (10, 1),
        ("read", "shares differ", "rebuilt value is 1,000 times larger"): (1, 1),
        ("read", "only stored", "-"): (1, 1),
        ("read", "only rebuilt", "-"): (1, 1),
        ("carried", "same shares", "same value"): (12, 1),
    }


def test_a_quarter_is_written_whole_or_not_at_all(engine, monkeypatch):
    shared.use_edgar(monkeypatch, s.Filing("A-1", shared.NEW_FILED, shared.NEW, shared._book(40.0)))
    shared.store(engine, shared.NEW, shared.NEW_FILED, 40.0)
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO institutional_holdings_rebuild (cik, report_date, ticker, holder_name) "
                          "VALUES (:c, :r, 'T11', 'left over')"), {"c": s.CIK_ALPHA, "r": shared.NEW})
    with pytest.raises(Exception, match="institutional_holdings_rebuild_pkey"):
        shared.rebuilder(engine).run()
    with engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM institutional_holdings_rebuild")).scalar() == 1
        assert conn.execute(text("SELECT COUNT(*) FROM institutional_holdings_rebuild_quarters")).scalar() == 0
