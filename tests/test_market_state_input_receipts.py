"""Every stored input a market-state record reads leaves a receipt with its write clock (#1191).

The raw series, Kalshi and member-close receipts have their own tests. These cover the three reads that had none:
the news index vintages (``fred_vintages.fetched_at``), dealer gamma (``dealer_gex_daily.created_at``) and the SPY
closes. Synthetic SQLite only; no provider, no production.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from intelligence.regime import market_state as M
from intelligence.regime import state_vector as SV
from store import fred_vintages as FV

DAY, PREV = date(2026, 11, 20), date(2026, 11, 19)
CLOSE = datetime(2026, 11, 20, 21, 0, tzinfo=timezone.utc)
NEWS = "USEPUINDXD"


@pytest.fixture()
def engine():
    eng = create_engine("sqlite://")
    FV.ensure_table(eng)
    with eng.begin() as c:
        c.execute(text("CREATE TABLE dealer_gex_daily (obs_date DATE, ticker TEXT, spot_price REAL, net_gex_usd_m REAL, "
                       "spot_to_flip_pct REAL, gamma_flip_strike REAL, gex_regime TEXT, created_at TIMESTAMP)"))
        c.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)"))
        c.execute(text("INSERT INTO source_catalog VALUES (1, 'yfinance')"))
        c.execute(text("CREATE TABLE raw_series (series_id TEXT, source_id INTEGER, obs_date DATE, "
                       "pull_timestamp TIMESTAMP, value REAL, raw_payload TEXT, pull_status TEXT)"))
    _gex(eng, PREV, -500.0, "2026-11-19 22:02:00")
    _news(eng, date(2026, 11, 18), PREV, 100.0, "2026-11-19 23:15:00")
    return eng


def _gex(eng, day, net, created_at):
    with eng.begin() as c:
        c.execute(text("INSERT INTO dealer_gex_daily VALUES (:d, 'SPY', 600.0, :n, -1.0, 606.0, 'SHORT_GAMMA', :c)"),
                  {"d": day.isoformat(), "n": net, "c": created_at})


def _news(eng, obs, start, value, fetched_at):
    with eng.begin() as c:
        c.execute(text("INSERT INTO fred_vintages (series_id, obs_date, realtime_start, realtime_end, value, fetched_at) "
                       "VALUES (:s, :o, :rs, '9999-12-31', :v, :f)"),
                  {"s": NEWS, "o": obs.isoformat(), "rs": start.isoformat(), "v": value, "f": fetched_at})


def _spy(eng, n=3, pulled="2026-11-19 22:30:00"):
    with eng.begin() as c:
        c.execute(text("INSERT INTO raw_series VALUES ('YF:SPY:close', 1, :d, :p, :v, '{}', 'SUCCESS')"),
                  [{"d": (PREV - timedelta(days=i)).isoformat(), "p": pulled, "v": 600.0 + i} for i in range(n)])


def _lineage(eng, known_by=None):
    st = M.compute_market_state(eng, DAY, calendar={}, known_by=known_by, desk_state_db=None).to_dict()
    lineage = st["source_lineage"]
    assert json.loads(json.dumps(lineage, allow_nan=False)) == lineage
    return lineage


def test_a_record_receipts_the_news_vintages_and_dealer_rows_it_read(engine):
    lineage = _lineage(engine)
    news, gex = lineage["fred_vintages"][NEWS], lineage["dealer_gex_daily"]
    assert (news["status"], news["rows"], news["written_after_as_of"]) == ("read", 1, 0)
    assert news["latest_row"] == {"obs_date": "2026-11-18", "realtime_start": "2026-11-19", "value": 100.0,
                                  "fetched_at": "2026-11-19T23:15:00+00:00"}
    assert (gex["status"], gex["rows"], gex["newest_clock"]) == ("read", 1, "2026-11-19T22:02:00+00:00")
    assert gex["latest_row"]["obs_date"] == "2026-11-19" and gex["latest_row"]["net_gex_usd_m"] == -500.0
    assert news["pit_qualified"] is gex["pit_qualified"] is False


def test_under_a_cutoff_every_receipted_clock_is_at_or_before_it(engine):
    before = _lineage(engine, CLOSE)
    _gex(engine, DAY, 900.0, "2026-11-20 22:02:00")              # both reach GRID after the close
    _news(engine, PREV, DAY, 300.0, "2026-11-20 23:15:00")
    after = _lineage(engine, CLOSE)
    for key in ("fred_vintages", "dealer_gex_daily"):
        assert after[key] == before[key]
    for r in (after["fred_vintages"][NEWS], after["dealer_gex_daily"]):
        assert r["known_by"] == CLOSE.isoformat()
        assert datetime.fromisoformat(r["newest_clock"]) <= CLOSE


def test_rows_written_after_the_records_day_are_counted(engine):
    """The decision record runs the next evening, so its reads can include rows GRID did not hold that day."""
    _gex(engine, DAY, 900.0, "2026-11-21 00:00:00")               # the first instant after the UTC day
    _news(engine, PREV, DAY, 300.0, "2026-11-23 23:15:00")
    lineage = _lineage(engine)
    assert lineage["dealer_gex_daily"]["written_after_as_of"] == 1
    assert lineage["fred_vintages"][NEWS]["written_after_as_of"] == 1


def test_a_missing_clock_is_counted_not_filled(engine):
    _gex(engine, DAY, 900.0, None)
    gex = _lineage(engine)["dealer_gex_daily"]
    assert (gex["rows"], gex["missing_clocks"], gex["latest_row"]["created_at"]) == (2, 1, None)
    assert _lineage(engine, CLOSE)["dealer_gex_daily"]["rows"] == 1      # not known at a cutoff


@pytest.mark.parametrize("column, value", [("net_gex_usd_m", -501.0), ("created_at", "2026-11-19 22:03:00")])
def test_the_dealer_fingerprint_tracks_values_and_clocks(engine, column, value):
    before = _lineage(engine)["dealer_gex_daily"]["selected_rows_sha256"]
    statement = {"net_gex_usd_m": "UPDATE dealer_gex_daily SET net_gex_usd_m = :v",
                 "created_at": "UPDATE dealer_gex_daily SET created_at = :v"}[column]
    with engine.begin() as c:
        c.execute(text(statement), {"v": value})
    assert _lineage(engine)["dealer_gex_daily"]["selected_rows_sha256"] != before


def test_extending_a_vintages_end_in_place_does_not_change_its_fingerprint(engine):
    before = _lineage(engine)["fred_vintages"][NEWS]["selected_rows_sha256"]
    with engine.begin() as c:
        c.execute(text("UPDATE fred_vintages SET realtime_end = '2026-12-31'"))
    assert _lineage(engine)["fred_vintages"][NEWS]["selected_rows_sha256"] == before


def test_raw_spy_closes_keep_their_pull_clock_and_policy(engine):
    _spy(engine)
    spy = _lineage(engine, CLOSE)["spy_closes"]
    assert spy["basis"] == "YF:SPY:close"
    assert spy["closes_known"] == {"spy_full": None, "YF:SPY:close": 3}
    sel = spy["selection"]
    assert (sel["rows"], sel["source_filter"], sel["as_of_ts"]) == (3, "yfinance", CLOSE.isoformat())
    assert sel["publication_policy"]["days"] == SV.SPY_CLOSE_LAG.days
    assert sel["latest_observation"]["pull_timestamp"].startswith("2026-11-19T22:30:00")


def test_resolved_spy_says_its_write_clock_is_unknown(engine, monkeypatch):
    closes = pd.Series([600.0, 601.0], index=[date(2026, 11, 18), PREV])
    monkeypatch.setattr(SV, "_fetch_resolved_spy_full", lambda *a, **kw: closes)
    spy = _lineage(engine)["spy_closes"]
    assert spy["basis"] == "spy_full" and spy["closes_known"] == {"spy_full": 2, "YF:SPY:close": 0}
    assert (spy["selection"]["rows"], spy["selection"]["missing_clocks"]) == (2, 2)
    assert spy["selection"]["newest_clock"] is None


def test_an_unreadable_table_is_not_reported_as_an_empty_read():
    lineage = _lineage(create_engine("sqlite://"))
    assert lineage["dealer_gex_daily"]["status"] == "unreadable"
    assert lineage["fred_vintages"][NEWS]["status"] == "unreadable"
    assert lineage["spy_closes"]["basis"] is None and lineage["spy_closes"]["selection"]["status"] == "unreadable"
    assert lineage["spy_closes"]["closes_known"]["YF:SPY:close"] is None


def test_a_failed_receipt_never_changes_the_values(engine, monkeypatch):
    before = M.compute_market_state(engine, DAY, calendar={}, desk_state_db=None).to_dict()

    def boom(*a, **kw):
        raise ValueError("synthetic")

    monkeypatch.setattr(M, "table_selection_receipt", boom)
    after = M.compute_market_state(engine, DAY, calendar={}, desk_state_db=None).to_dict()
    assert after["source_lineage"]["dealer_gex_daily"]["status"] == "receipt_failed"
    assert after["source_lineage"]["fred_vintages"][NEWS]["status"] == "receipt_failed"
    assert (after["variables"], after["gamma_state"], after["news_shock"]) == \
        (before["variables"], before["gamma_state"], before["news_shock"])


def test_load_returns_the_same_rows_with_and_without_the_fetch_clock(engine):
    _news(engine, date(2026, 11, 18), DAY, 120.0, "2026-11-20 23:15:00")
    window = (engine, NEWS, date(2026, 11, 1), DAY, DAY)
    for cut in ({}, {"fetched_by": CLOSE}):
        plain, clocked = FV.load(*window, **cut), FV.load(*window, with_fetched_at=True, **cut)
        assert list(plain.columns) == ["obs_date", "realtime_start", "realtime_end", "value"]
        assert clocked.drop(columns="fetched_at").equals(plain)
        assert all(t.tzinfo is not None for t in clocked["fetched_at"])
