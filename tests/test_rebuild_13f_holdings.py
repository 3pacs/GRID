"""The 13F rebuild reads the filings again into its own tables and never writes the stored ones.

SQLite and the fake EDGAR of ``tests/thirteenf_holdings_support.py``. The tables
are built from the migration's own DDL; ``tests/test_rebuild_13f_holdings_pg.py``
runs the same flow on PostgreSQL.
"""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text

from ingestion.altdata import rebuild_13f_holdings as rebuild
from ingestion.altdata import sec_13f_live as live
from tests import thirteenf_holdings_support as s

MIGRATION = Path(__file__).resolve().parents[1] / "migrations/versions/holdings_rebuild_20261225.py"
FILER = live.Filer("fixture_alpha", s.CIK_ALPHA, s.ALPHA)
OLD, OLD_FILED = date(2021, 12, 31), date(2022, 2, 14)          # thousands by date
NEW, NEW_FILED = date(2025, 12, 31), date(2026, 2, 14)          # dollars by date
TEXT, TEXT_FILED = date(2004, 12, 31), date(2005, 2, 14)        # no XML table

TICKERS = {f"FXCO{i:05d}": f"T{i}" for i in range(12)}


def _book(price: float) -> dict[str, tuple[str, int, int]]:
    return {cusip: (f"{ticker} CORP", int(1_000 * price), 1_000) for cusip, ticker in TICKERS.items()}


def ddl(monkeypatch) -> list[str]:
    monkeypatch.setitem(sys.modules, "alembic", SimpleNamespace(op=None))
    spec = importlib.util.spec_from_file_location("holdings_rebuild_20261225", MIGRATION)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return [module.ROWS, module.QUARTERS]


def store(engine, report: date, filed: date, price: float, *, shares: int = 1_000, tickers=None) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO institutional_holdings (cik, holder_name, ticker, cusip, shares_held, value_usd, "
                 "report_date, filed_date, source) VALUES (:c, :h, :t, :u, :s, :v, :r, :f, 'sec_13f_live')"),
            [{"c": s.CIK_ALPHA, "h": s.ALPHA, "t": t, "u": u, "s": shares, "v": int(shares * price), "r": report, "f": filed}
             for u, t in (tickers or TICKERS).items()])


def stored(engine) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(
            "SELECT ticker, shares_held, value_usd, report_date FROM institutional_holdings ORDER BY id"))]


def rebuilt(engine, report: date) -> dict[str, tuple]:
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT ticker, shares_held, value_usd, reported_values, report_date FROM institutional_holdings_rebuild"))
        return {r[0]: (r[1], r[2], json.loads(r[3]) if r[3] else None) for r in rows if str(r[4])[:10] == report.isoformat()}


def outcomes(engine) -> dict[str, tuple]:
    with engine.connect() as conn:
        return {str(r[0])[:10]: (r[1], r[2]) for r in conn.execute(text(
            "SELECT report_date, status, reason FROM institutional_holdings_rebuild_quarters"))}


def use_edgar(monkeypatch, *filings: s.Filing) -> s.FakeEdgar:
    fake = s.FakeEdgar()
    fake.today = date(2026, 12, 25)
    for filing in filings:
        fake.add(s.CIK_ALPHA, filing)
    monkeypatch.setattr(live.requests, "get", fake.get)
    monkeypatch.setattr(live.time, "sleep", lambda *_a: None)
    monkeypatch.setattr(live, "filer_by_cik", lambda cik: FILER if cik == s.CIK_ALPHA else None)
    return fake


def rebuilder(engine) -> rebuild.HoldingsRebuild:
    cusips = live.CusipTickerMap(data_dirs=[])
    cusips._map = dict(TICKERS)
    return rebuild.HoldingsRebuild(engine, cusip_map=cusips)


@pytest.fixture()
def engine(monkeypatch):
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE institutional_holdings (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, "
            "holder_name TEXT, ticker TEXT, cusip TEXT, shares_held INTEGER, value_usd INTEGER, "
            "report_date DATE, filed_date DATE, source TEXT, UNIQUE (holder_name, ticker, report_date))"))
        for statement in ddl(monkeypatch):
            conn.execute(text(statement))
    return eng


def test_a_quarter_is_read_again_and_the_stored_rows_stay(engine, monkeypatch):
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(0.04)), s.Filing("A-0", OLD_FILED, OLD, _book(0.05)))
    store(engine, NEW, NEW_FILED, 0.04)         # thousands after the cut-over, or 4 cent stocks
    store(engine, OLD, OLD_FILED, 0.05)         # the raw reader before December 2026
    before = stored(engine)

    assert rebuilder(engine).run() == {"read": 2}
    assert set(rebuilt(engine, OLD).values()) == {(1_000, 50_000, None)}
    assert list(rebuilt(engine, NEW).values()) == [(1_000, None, {"A-1": 40})] * 12     # no dollars claimed
    assert stored(engine) == before

    with engine.connect() as conn:
        evidence = dict(conn.execute(text(
            "SELECT accession, unit_evidence FROM institutional_holdings_rebuild_quarters")).fetchall())
    assert json.loads(evidence["A-1"])["A-1"] == {
        "multiplier": None, "basis": "contradicted", "priced_lines": 12, "below_one": 1.0}
    assert json.loads(evidence["A-0"])["A-0"]["basis"] == "date_and_ratios"
    assert [row[:3] for row in rebuilder(engine).compare()["quarters"]] == [
        ("read", "every value", 1), ("read", "no value", 1)]


def test_an_option_line_leaves_the_share_count(engine, monkeypatch):
    cusip, ticker = next(iter(TICKERS.items()))
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(40.0), options=((cusip, "T0 CORP", 80_000, 2_000, "Put"),)))
    store(engine, NEW, NEW_FILED, 40.0, shares=3_000)
    rebuilder(engine).run()
    assert rebuilt(engine, NEW)[ticker] == (1_000, 40_000, None)


def test_an_amendment_stored_alone_gets_its_quarter_back(engine, monkeypatch):
    added = {"FXNEW0001": ("NEW CORP", 70_000, 1_000)}
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(40.0)),
              s.Filing("A-1N", date(2026, 3, 1), NEW, added, form="13F-HR/A", amendment_type="NEW HOLDINGS"))
    store(engine, NEW, date(2026, 3, 1), 70.0, tickers={"FXNEW0001": "NEWT"})
    job = rebuilder(engine)
    job._cusip_map._map["FXNEW0001"] = "NEWT"
    assert job.run() == {"read": 1}
    assert set(rebuilt(engine, NEW)) == {*TICKERS.values(), "NEWT"}


def test_an_amended_quarter_keeps_the_evidence_of_each_filing(engine, monkeypatch):
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(0.04)),
              s.Filing("A-1N", date(2026, 3, 1), NEW, {"FXNEW0001": ("NEW CORP", 70_000, 1_000)},
                       form="13F-HR/A", amendment_type="NEW HOLDINGS"))
    store(engine, NEW, NEW_FILED, 0.04)
    job = rebuilder(engine)
    job._cusip_map._map["FXNEW0001"] = "NEWT"
    assert job.run() == {"read": 1}
    rows = rebuilt(engine, NEW)
    assert rows.pop("NEWT") == (1_000, 70_000, None)
    assert list(rows.values()) == [(1_000, None, {"A-1": 40})] * 12
    assert job.compare()["quarters"] == [("read", "some values", 1, 12, 13)]
    with engine.connect() as conn:
        units = json.loads(conn.execute(text("SELECT unit_evidence FROM institutional_holdings_rebuild_quarters")).scalar())
    assert {a: u["basis"] for a, u in units.items()} == {"A-1": "contradicted", "A-1N": "date_and_ratios"}


def test_a_row_made_of_two_filings_keeps_what_each_states(engine, monkeypatch):
    """One unit is settled and the other not, so the row can be finished later without a new read."""
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(0.04)),
              s.Filing("A-1N", date(2026, 3, 1), NEW, {"FXNEW0001": ("BOOK 0 CORP", 70_000, 1_000)},
                       form="13F-HR/A", amendment_type="NEW HOLDINGS"))
    store(engine, NEW, NEW_FILED, 0.04)
    job = rebuilder(engine)
    ticker = job._cusip_map._map["FXNEW0001"] = next(iter(TICKERS.values()))
    assert job.run() == {"read": 1}
    assert rebuilt(engine, NEW)[ticker] == (2_000, None, {"A-1": 40, "A-1N": 70_000})


@pytest.mark.parametrize("price", [0.04, 40.0])
def test_a_text_filing_keeps_its_stored_rows_as_they_are(engine, monkeypatch, price):
    use_edgar(monkeypatch, s.Filing("A-T", TEXT_FILED, TEXT, _book(40.0), infotable="missing", cover="missing"))
    store(engine, TEXT, TEXT_FILED, price)
    assert rebuilder(engine).run() == {"carried": 1}
    assert set(rebuilt(engine, TEXT).values()) == {(1_000, 1_000 * price, None)}
    assert "not verified" in outcomes(engine)["2004-12-31"][1]


def test_a_text_filing_stored_twice_is_not_carried(engine, monkeypatch):
    use_edgar(monkeypatch, s.Filing("A-T", TEXT_FILED, TEXT, _book(40.0), infotable="missing", cover="missing"))
    store(engine, TEXT, TEXT_FILED, 40.0)
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO institutional_holdings (cik, holder_name, ticker, shares_held, report_date, source) "
                          "VALUES (:c, 'Old Name', 'T0', 7, :r, 'sec_13f_live')"), {"c": s.CIK_ALPHA, "r": TEXT})
    assert rebuilder(engine).run() == {"withheld": 1}
    assert "two holder names" in outcomes(engine)["2004-12-31"][1] and rebuilt(engine, TEXT) == {}


@pytest.mark.parametrize(("knobs", "reason"), [
    ({"infotable": "missing"}, "missing_infotable"),
    ({"infotable": "truncated"}, "entry_count_mismatch"),
    ({"cover": "missing"}, "missing_cover_page"),
])
def test_what_cannot_be_read_in_full_is_named_and_gets_no_rows(engine, monkeypatch, knobs, reason):
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(40.0), **knobs))
    store(engine, NEW, NEW_FILED, 40.0)
    store(engine, OLD, OLD_FILED, 40.0)         # EDGAR lists nothing for it
    assert rebuilder(engine).run() == {"withheld": 2}
    assert outcomes(engine) == {
        "2025-12-31": ("withheld", reason),
        "2021-12-31": ("withheld", "EDGAR lists no 13F-HR for this quarter"),
    }
    assert rebuilt(engine, NEW) == rebuilt(engine, OLD) == {}


@pytest.mark.parametrize(("fail", "fail_on"), [("503", "index"), ("429", "cover"), ("timeout", "infotable")])
def test_a_failed_request_is_tried_again_and_a_finished_quarter_is_not(engine, monkeypatch, fail, fail_on):
    fake = use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(40.0), fail=fail, fail_on=fail_on),
                     s.Filing("A-0", OLD_FILED, OLD, _book(0.05)))
    store(engine, NEW, NEW_FILED, 40.0)
    store(engine, OLD, OLD_FILED, 0.05)
    assert rebuilder(engine).run() == {"error": 1, "read": 1}

    fake.filings[s.CIK_ALPHA][0].fail = None
    assert rebuilder(engine).run() == {"read": 1}
    assert len(rebuilt(engine, NEW)) == len(rebuilt(engine, OLD)) == 12
    assert rebuilder(engine).run() == {}


def test_no_quarter_is_finished_without_a_cusip_map(engine, monkeypatch):
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(40.0)))
    store(engine, NEW, NEW_FILED, 40.0)
    job = rebuilder(engine)
    job._cusip_map._map = {}
    with pytest.raises(RuntimeError, match="no CUSIP map"):
        job.run()
    assert outcomes(engine) == {}


def test_a_run_stops_at_its_limits_and_carries_on(engine, monkeypatch):
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(40.0)), s.Filing("A-0", OLD_FILED, OLD, _book(0.05)))
    store(engine, NEW, NEW_FILED, 40.0)
    store(engine, OLD, OLD_FILED, 0.05)
    ticks = iter([0.0, 0.0, 100.0])
    assert rebuilder(engine).run(max_seconds=60, clock=lambda: next(ticks)) == {"read": 1}
    assert set(outcomes(engine)) == {"2025-12-31"}          # newest first
    assert rebuilder(engine).run(max_quarters=0) == {}
    assert rebuilder(engine).run(max_quarters=5) == {"read": 1}


def test_an_original_on_an_older_index_page_is_found(engine, monkeypatch):
    """The quarter is in the recent block too, but only through its supplement."""
    use_edgar(monkeypatch, s.Filing("A-1", NEW_FILED, NEW, _book(40.0), older_page=True),
              s.Filing("A-1N", date(2026, 3, 1), NEW, {"FXNEW0001": ("NEW CORP", 70_000, 1_000)},
                       form="13F-HR/A", amendment_type="NEW HOLDINGS"),
              s.Filing("A-0", OLD_FILED, OLD, _book(0.05), older_page=True))
    store(engine, NEW, NEW_FILED, 40.0)
    store(engine, OLD, OLD_FILED, 0.05)
    job = rebuilder(engine)
    job._cusip_map._map["FXNEW0001"] = "NEWT"
    assert job.run() == {"read": 2}
    assert len(rebuilt(engine, NEW)) == 13 and len(rebuilt(engine, OLD)) == 12


def _undated(kind: str = "RESTATEMENT", **knobs) -> s.Filing:
    return s.Filing("A-1R", date(2026, 3, 1), NEW, _book(40.0), form="13F-HR/A", amendment_type=kind,
                    index_report_date=False, **knobs)


@pytest.mark.parametrize("beside", [True, False])
def test_a_quarter_only_a_cover_names_is_read(engine, monkeypatch, beside):
    others = [s.Filing("A-0", OLD_FILED, OLD, _book(0.05))] if beside else []
    use_edgar(monkeypatch, _undated(), *others)
    store(engine, NEW, NEW_FILED, 40.0)
    assert rebuilder(engine).run() == {"read": 1}
    assert set(rebuilt(engine, NEW).values()) == {(1_000, 40_000, None)}


def test_every_undated_amendment_is_looked_at(engine, monkeypatch):
    """The live writer looks at the newest few only."""
    newer = [s.Filing(f"A-9{i}", date(2026, 4, 1 + i), date(2026, 3, 31), _book(40.0), form="13F-HR/A",
                      index_report_date=False) for i in range(6)]
    use_edgar(monkeypatch, _undated(), *newer)
    store(engine, NEW, NEW_FILED, 40.0)
    assert rebuilder(engine).run() == {"read": 1}


@pytest.mark.parametrize(("knobs", "status", "reason"), [
    ({"cover": "missing"}, "withheld", "A-1R amends an unknown quarter: missing_cover_page"),
    ({"fail": "503", "fail_on": "cover"}, "error", "fetch_failed"),
])
def test_an_undated_amendment_that_cannot_be_dated_is_named(engine, monkeypatch, knobs, status, reason):
    use_edgar(monkeypatch, _undated(**knobs))
    store(engine, NEW, NEW_FILED, 40.0)
    assert rebuilder(engine).run() == {status: 1}
    assert reason in outcomes(engine)["2025-12-31"][1]


def test_nothing_here_can_write_the_stored_table():
    source = Path(rebuild.__file__).read_text(encoding="utf-8")
    assert not re.search(r"(INSERT INTO|UPDATE|DELETE FROM|TRUNCATE|ALTER TABLE|DROP TABLE)\s+institutional_holdings\b", source)
    assert "_upsert_positions" not in source and "._process_filer" not in source
