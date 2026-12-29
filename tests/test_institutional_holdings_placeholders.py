"""Readers of ``institutional_holdings`` never report the made-up index-manager rows.

``scripts/populate_institutional_holdings.py`` stored one share count and one
value for every ticker of six index managers. The rows are still there; see
``store/institutional_holdings.py``.
"""

from __future__ import annotations

import sqlite3
from datetime import date

import pytest
from sqlalchemy import create_engine, text

from api.routers import actor_detail, flows
from intelligence import holder_deal_overlap as hdo
from intelligence.people_events_pipeline import readonly
from store.institutional_holdings import REPORTED_HOLDINGS

sqlite3.register_adapter(date, lambda d: d.isoformat())

Q4 = date(2024, 12, 31)
CURATED, LIVE = "sec_13f_curated", "sec_13f_live"
# The six managers' figures as the script wrote them.
INVENTED = {
    "JPMorgan Chase & Co": (1_000_000, 100_000_000), "BlackRock": (50_000_000, 5_000_000_000),
    "Vanguard Group": (60_000_000, 6_000_000_000), "State Street": (30_000_000, 3_000_000_000),
    "FMR LLC (Fidelity)": (25_000_000, 2_500_000_000), "Norges Bank": (20_000_000, 2_000_000_000),
}


@pytest.fixture()
def engine(monkeypatch):
    eng = create_engine("sqlite://")
    rows = [(h, t, sh, v, CURATED) for h, (sh, v) in INVENTED.items() for t in ("AAPL", "AMD")]
    rows += [
        ("Berkshire Hathaway", "AAPL", 300_000_000, 57_999_000_000, CURATED),   # typed in by hand, not a stand-in
        ("Real Fund LP", "AAPL", 100, 10_000, LIVE),                             # a filing may well say $100 a share
        ("Real Fund LP", "AMD", 700, 90_000, LIVE),
        ("Second Fund LP", "AAPL", 40, 9_000, None),
        ("Second Fund LP", "AMD", None, None, LIVE),
    ]
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE institutional_holdings (id INTEGER PRIMARY KEY, cik TEXT, holder_name TEXT, ticker TEXT, "
            "cusip TEXT, shares_held INTEGER, value_usd NUMERIC, report_date DATE, filed_date DATE, source TEXT, "
            "created_at TEXT)"))
        for h, t, sh, v, src in rows:
            conn.execute(text(
                "INSERT INTO institutional_holdings (holder_name, ticker, shares_held, value_usd, report_date, source) "
                "VALUES (:h, :t, :s, :v, :d, :src)"), {"h": h, "t": t, "s": sh, "v": v, "d": Q4, "src": src})
    for module in (actor_detail, flows):
        monkeypatch.setattr(module, "_table_exists", lambda _conn, name: name == "institutional_holdings")
    return eng


def test_only_the_invented_rows_are_left_out(engine):
    with engine.connect() as conn:
        left = {(r[0], r[1]) for r in conn.execute(text("SELECT holder_name, ticker FROM " + REPORTED_HOLDINGS))}
    assert left == {("Berkshire Hathaway", "AAPL"), ("Real Fund LP", "AAPL"), ("Real Fund LP", "AMD"),
                    ("Second Fund LP", "AAPL"), ("Second Fund LP", "AMD")}


def test_the_drawers_top_holders(engine):
    assert [h["filer"] for h in actor_detail._top_holders(engine, "AAPL")] == [
        "Berkshire Hathaway", "Real Fund LP", "Second Fund LP"]


def test_the_sector_graphs_shared_holders(engine):
    flows._sector_connections_cache.clear()
    subsectors = {"core": {"weight": 0.5, "actors": [
        {"ticker": "AAPL", "name": "Apple", "weight": 0.5}, {"ticker": "AMD", "name": "AMD", "weight": 0.5}]}}
    out = flows._build_sector_connections(engine, "Technology", ["AAPL", "AMD"], subsectors)
    flows._sector_connections_cache.clear()
    shared = [e["evidence"] for e in out["edges"] if e["type"] == "common_13f_holder"]
    assert shared == ["2 shared top institutional holders"]


def test_the_deal_detector_finds_no_overlap_in_them(engine):
    with engine.connect() as conn:
        legs = conn.execute(hdo._LEG_SQL, {
            "acquirer": "AMD", "target": "AAPL", "announcement_date": date(2025, 2, 1),
            "min_date": date(2024, 8, 5)}).fetchall()
    assert {r[0] for r in legs} == {"Real Fund LP", "Second Fund LP"}


def test_a_deal_leg_with_an_unknown_part_has_no_total(engine):
    with engine.begin() as conn:
        for holder, ticker, value in (("Two Line LP", "AMD", 2_000_000), ("Two Line LP", "AMD", None),
                                      ("Two Line LP", "AAPL", 1_000_000), ("Two Line LP", "AAPL", 3_000_000)):
            conn.execute(text(
                "INSERT INTO institutional_holdings (holder_name, ticker, shares_held, value_usd, report_date, source) "
                "VALUES (:h, :t, 10, :v, :d, :src)"), {"h": holder, "t": ticker, "v": value, "d": Q4, "src": LIVE})
        legs = conn.execute(hdo._LEG_SQL, {
            "acquirer": "AMD", "target": "AAPL", "announcement_date": date(2025, 2, 1),
            "min_date": date(2024, 8, 5)}).fetchall()
    assert {r[0]: (r[1], r[2]) for r in legs}["Two Line LP"] == (None, 4_000_000)


@pytest.mark.parametrize(("later", "expected"), [
    ([], (0, 0)),                                                   # no later report
    ([("Other LP", "AAPL", 5, 1)], (0, 0)),                         # someone else's report
    ([("Real Fund LP", "AMD", 5, 1)], (0, 0)),                      # the filer's report, target not in it
    ([("Real Fund LP", "AAPL", 0, 1)], (1, 1)),                     # zero shares stated
    ([("Real Fund LP", "AAPL", None, 1)], (1, 0)),
    ([("Real Fund LP", "AAPL", 5, 1)], (1, 0)),
    ([("Real Fund LP", "AMD", 5, 1), ("Real Fund LP", "AAPL", 0, 2)], (0, 0)),   # only the next report counts
    ([("Other LP", "AAPL", 5, 1), ("Real Fund LP", "AAPL", 0, 2)], (1, 1)),      # another filer does not set the date
])
def test_an_exit_needs_the_filers_own_next_report_to_state_zero_shares(engine, later, expected):
    quarter_ends = {1: date(2025, 3, 31), 2: date(2025, 6, 30)}
    with engine.begin() as conn:
        for holder, ticker, shares, quarter in later:
            conn.execute(text(
                "INSERT INTO institutional_holdings (holder_name, ticker, shares_held, value_usd, report_date, source) "
                "VALUES (:h, :t, :s, NULL, :d, :src)"),
                {"h": holder, "t": ticker, "s": shares, "d": quarter_ends[quarter], "src": LIVE})
        row = conn.execute(hdo._QUICK_EXIT_SQL, {
            "target": "AAPL", "filer": "Real Fund LP", "announcement_date": date(2025, 2, 1)}).fetchone()
    assert tuple(row) == expected


def test_overlap_rows_already_derived_from_them_are_not_served(engine):
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE holder_deal_overlap (deal_announcement_date DATE, acquirer_ticker TEXT, target_ticker TEXT, "
            "filer_name TEXT, acquirer_position_value_usd NUMERIC, target_position_value_usd NUMERIC, "
            "holding_report_date DATE, days_before_announcement INTEGER, pre_position_flag BOOLEAN, "
            "quick_exit_flag BOOLEAN, narrative TEXT, as_of TIMESTAMP)"))
        for filer, acq, tgt, held in (
            ("BlackRock", 5_000_000_000, 5_000_000_000, Q4),
            ("Vanguard Group", 1_234, 6_000_000_000, date(2025, 3, 31)),   # one leg invented, the other a later filing
            ("Real Fund LP", 90_000_000, 10_000_000, Q4),
            ("Round Number LP", 5_000_000_000, 7_000_000, Q4),   # a real holding may be worth exactly that
            ("Later Fund LP", 5_000_000_000, 7_000_000, date(2025, 3, 31)),
            ("No Report Date LP", 5_000_000_000, 7_000_000, None),
        ):
            conn.execute(text(
                "INSERT INTO holder_deal_overlap VALUES (:d, 'AMD', 'AAPL', :f, :a, :t, :h, 32, 1, 0, 'n', NULL)"),
                {"d": date(2025, 6, 1), "f": filer, "a": acq, "t": tgt, "h": held})
    served = {r["filer_name"] for r in hdo.fetch_overlaps_for_actor(engine, "AAPL")}
    assert served == {"Real Fund LP", "Round Number LP", "Later Fund LP", "No Report Date LP"}


def test_the_people_events_reader(engine):
    sql = readonly.guard_sql(readonly._HOLDINGS_SQL)
    with engine.connect() as conn:
        rows = conn.execute(text(sql or readonly._HOLDINGS_SQL), {"since": date(2024, 1, 1), "limit": 100}).fetchall()
    assert {r[2] for r in rows} == {"Berkshire Hathaway", "Real Fund LP", "Second Fund LP"}
