"""intelligence.regime.market_state: the standardized daily market-state record (market-state/8).

Fixture: real ``raw_series`` + ``source_catalog`` on in-memory SQLite, every row backfilled by one pull (the way
griddb looks), plus a few rows pulled later to prove a later publication never changes an earlier record.
"""

from __future__ import annotations

import json
import math
import sqlite3
from datetime import date, datetime, timedelta

import pandas as pd
import pytest
from sqlalchemy import Column, Date, DateTime, Float, ForeignKey, Integer, MetaData, String, Table, Text, create_engine, text

from intelligence.regime import market_state as M

sqlite3.register_adapter(date, lambda d: d.isoformat())
sqlite3.register_adapter(datetime, lambda d: d.isoformat(sep=" "))

FRED, CBOE, YF = 1, 2, 3
BACKFILL = datetime(2026, 3, 24, 6, 0, 0)
START, END = date(2019, 1, 1), date(2026, 3, 20)
AS_OF = date(2025, 6, 10)


@pytest.fixture()
def engine():
    eng = create_engine("sqlite://")
    md = MetaData()
    Table("source_catalog", md, Column("id", Integer, primary_key=True), Column("name", String, nullable=False))
    Table("raw_series", md,
          Column("series_id", String, nullable=False), Column("source_id", Integer, ForeignKey("source_catalog.id")),
          Column("obs_date", Date, nullable=False), Column("pull_timestamp", DateTime, nullable=False),
          Column("value", Float, nullable=False), Column("raw_payload", Text), Column("pull_status", String, nullable=False))
    md.create_all(eng)
    with eng.begin() as c:
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, :n)"),
                  [{"i": FRED, "n": "fred"}, {"i": CBOE, "n": "CBOE"}, {"i": YF, "n": "yfinance"}])
    return eng


def _ins(engine, rows):
    with engine.begin() as c:
        c.execute(text("INSERT INTO raw_series (series_id, source_id, obs_date, pull_timestamp, value, raw_payload, pull_status) "
                       "VALUES (:s, :src, :d, :ts, :v, '{}', 'SUCCESS')"), rows)


def _bdays(a, b):
    d = a
    while d <= b:
        if d.weekday() < 5:
            yield d
        d += timedelta(days=1)


def _months(a, b):
    y, m = a.year, a.month
    while date(y, m, 1) <= b:
        yield date(y, m, 1)
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def _seed(engine):
    rows = []
    daily = {"CBOE:VIX": (CBOE, 18.0), "CBOE:VIX3M": (CBOE, 20.0), "BAMLH0A0HYM2": (FRED, 3.5), "BAMLC0A0CM": (FRED, 1.0),
             "T10Y2Y": (FRED, 0.5), "DFF": (FRED, 2.0), "T5YIE": (FRED, 2.2), "RRPONTSYD": (FRED, 500.0),
             "YF:SPY:close": (YF, 300.0)}
    for k, (sid, (src, base)) in enumerate(daily.items()):
        for i, d in enumerate(_bdays(START, END)):
            v = base * (1 + 0.1 * math.sin(i / 23.0 + k)) + (i * 0.05 if sid == "YF:SPY:close" else 0)
            rows.append({"s": sid, "src": src, "d": d, "ts": BACKFILL, "v": v})
    d, i = START + timedelta(days=(2 - START.weekday()) % 7), 0      # Wednesdays: H.4.1
    while d <= END:
        rows.append({"s": "WALCL", "src": FRED, "d": d, "ts": BACKFILL, "v": 7_000_000 + 10_000 * math.sin(i / 7)})
        rows.append({"s": "WTREGEN", "src": FRED, "d": d, "ts": BACKFILL, "v": 600_000 + 5_000 * math.cos(i / 5)})
        rows.append({"s": "ICSA", "src": FRED, "d": d + timedelta(days=3), "ts": BACKFILL, "v": 220_000 + 3_000 * math.sin(i / 4)})
        d, i = d + timedelta(days=7), i + 1
    for k, sid in enumerate(("UNRATE", "PAYEMS", "CPIAUCSL", "INDPRO", "UMCSENT")):
        for i, m in enumerate(_months(START, END)):
            rows.append({"s": sid, "src": FRED, "d": m, "ts": BACKFILL, "v": 100 + 3 * k + 0.2 * i + math.sin(i / 3 + k)})
    _ins(engine, rows)


CAL = {"cpi": [date(2025, 6, 11), date(2025, 7, 15)], "fomc": [date(2025, 6, 18)], "nfp": [date(2025, 6, 6)]}


def test_record_is_complete_and_every_reading_is_standardized(engine):
    _seed(engine)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    assert st["rule"] == "market-state/8" and st["baseline_rule"] == "trailing-robust/1"
    assert st["freshness_rule"] == "max-age/1" and st["coverage"]["stale"] == 0
    missing = {k: v.get("reason") for k, v in st["variables"].items() if v["status"] != "ok"}
    # No vintages stored in this fixture: the three news variables are unavailable, not guessed. No DGS2 or KXFED
    # rows either (tests/test_market_state_policy.py seeds those), so the policy-path variables are unavailable too, and
    # no TIINGO TLT rows (tests/test_market_state_cross_asset.py seeds them), so stock_bond_corr is unavailable, and
    # no member closes (tests/test_market_state_breadth.py seeds them), so breadth is unavailable.
    assert set(missing) == {"short_volume_ratio", "news_uncertainty", "equity_news_uncertainty", "news_first_print",
                            "dix", "dix_change_5d", "dealer_gamma", "spot_vs_gamma_flip", "ust_2y_change_5d",
                            "fed_path_next_meeting", "fed_path_change_5d", "fed_priced_move_next_meeting",
                            "stock_bond_corr", "breadth"}
    assert st["news_shock"]["status"] == "unavailable" and st["gamma_state"]["status"] == "unavailable"
    assert st["policy_response"]["status"] == "unknown" and st["policy_response"]["decision_use"] == "none"
    for k, v in st["variables"].items():
        if v["status"] == "ok":
            assert {"value", "median", "robust_z", "percentile", "label", "n", "obs_date"} <= set(v), k
            assert date.fromisoformat(v["obs_date"]) <= AS_OF, k
    assert st["spy_basis"] == "YF:SPY:close"
    assert set(st["pending"]) == {"release_surprise", "earnings_surprise"}


def test_monthly_value_waits_for_its_publication_lag(engine):
    _seed(engine)
    v = M.compute_market_state(engine, AS_OF, calendar=CAL).variables
    # CPI (50-day lag): May 2025 is not public by 2025-06-10, April 2025 is.
    assert v["cpi_yoy"]["obs_date"] == "2025-04-01"
    # Employment Situation (42-day lag): April 2025 is public by 2025-06-10.
    assert v["unemployment"]["obs_date"] == "2025-04-01"


def test_a_value_published_after_as_of_never_changes_the_record(engine):
    _seed(engine)
    before = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    # A late correction of an old VIX close and a brand-new month of CPI, both pulled after AS_OF.
    late = datetime(2026, 4, 1, 12, 0)
    _ins(engine, [{"s": "CBOE:VIX", "src": CBOE, "d": AS_OF - timedelta(days=1), "ts": late, "v": 99.0},
                  {"s": "CPIAUCSL", "src": FRED, "d": date(2025, 6, 1), "ts": late, "v": 999.0}])
    after = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    assert json.dumps(before, sort_keys=True) == json.dumps(after, sort_keys=True)


def test_net_liquidity_is_walcl_minus_tga_minus_rrp_in_millions_as_of_each_walcl_date():
    walcl = pd.Series({date(2025, 1, 1): 7_000_000.0, date(2025, 1, 8): 7_010_000.0})
    tga = pd.Series({date(2025, 1, 1): 700_000.0, date(2025, 1, 8): 650_000.0})
    rrp = pd.Series({date(2024, 12, 31): 100.0, date(2025, 1, 7): 120.0, date(2025, 1, 9): 999.0})
    nl = M.net_liquidity(walcl, tga, rrp)
    assert nl[date(2025, 1, 1)] == pytest.approx(7_000_000 - 700_000 - 100 * 1000)
    assert nl[date(2025, 1, 8)] == pytest.approx(7_010_000 - 650_000 - 120 * 1000)   # 01-09 RRP is after 01-08
    assert M.net_liquidity(walcl, pd.Series(dtype=float), rrp).empty


def test_record_carries_flow_events_beside_an_unchanged_events_block(engine):
    """market-state/5 (#1310): the flow dates sit under their own key, so ``events`` still speaks of releases only."""
    day = date(2025, 6, 20)                      # a quad witching: no release is scheduled in CAL that day
    st = M.compute_market_state(engine, day, calendar=CAL).to_dict()
    assert st["events"] == M.events_state(day, CAL) and st["events"]["scheduled_day"] is False
    flow = st["flow_events"]
    assert flow["rule"] == "flow-calendar/1" and flow["status"] == "ok"
    assert flow["today"] == ["opex_monthly", "quad_witching"]
    assert flow["release_coverage"]["covers_to"] == {k: max(v).isoformat() for k, v in CAL.items()}
    json.dumps(st, default=str)                  # the block is plain JSON, like the rest of the record


def test_a_flow_calendar_failure_reads_unavailable_and_never_sinks_the_record(engine, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("calendar")
    monkeypatch.setattr(M.FC, "flow_state", boom)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    assert st["flow_events"] == {"rule": "flow-calendar/1", "status": "unavailable", "reason": "error: RuntimeError"}
    assert st["events"]["status"] == "ok" and st["coverage"]["total"] == len(M.VARIABLES)


def test_record_carries_the_treasury_dates_only_after_the_day_they_were_entered(engine):
    """market-state/7 (#1310): the refunding days sit under their own key; ``events`` and ``flow_events`` are unchanged."""
    st = M.compute_market_state(engine, date(2026, 12, 28), calendar=CAL).to_dict()
    block = st["treasury_events"]
    assert (block["rule"], block["status"]) == ("treasury-calendar/1", "ok")
    assert {k: v["date"] for k, v in block["next"].items()} == {
        "treasury_borrowing_estimates": "2027-02-01", "treasury_quarterly_refunding": "2027-02-03"}
    assert "treasury" not in json.dumps([st["events"], st["flow_events"]]).lower()
    # A record for an earlier day never lists a date GRID did not hold then.
    early = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()["treasury_events"]
    assert early["status"] == "unknown" and "next" not in early


def test_a_treasury_calendar_failure_reads_unavailable_and_never_sinks_the_record(engine, monkeypatch):
    def boom(*a, **k):
        raise ValueError("schedule")
    monkeypatch.setattr(M.TC, "load_schedule", boom)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    assert st["treasury_events"] == {"rule": "treasury-calendar/1", "status": "unavailable",
                                     "reason": "error: ValueError"}
    assert st["flow_events"]["status"] == "ok" and st["coverage"]["total"] == len(M.VARIABLES)


def test_events_today_next_and_coverage():
    ev = M.events_state(date(2025, 6, 11), CAL)
    assert ev["today"] == ["cpi"] and ev["scheduled_day"] is True
    assert ev["next"] == {"event": "fomc", "date": "2025-06-18", "days_away": 7}
    assert [x["event"] for x in ev["within_14d"]] == ["fomc"]
    assert ev["status"] == "ok"
    assert M.events_state(date(2025, 8, 1), CAL)["status"] == "stale_calendar"
    assert M.events_state(date(2025, 6, 11), {})["status"] == "unavailable"


def test_shipped_calendar_has_every_event_and_known_shutdown_dates():
    cal = M.load_calendar()
    assert set(cal) >= {"cpi", "ppi", "nfp", "gdp", "pce", "retail_sales", "fomc"}
    assert date(2025, 10, 24) in cal["cpi"] and date(2025, 10, 15) not in cal["cpi"]
    assert date(2025, 11, 20) in cal["nfp"] and date(2025, 10, 3) not in cal["nfp"]
    per_year = pd.Series([d.year for d in cal["fomc"] if 2011 <= d.year <= 2025]).value_counts()
    assert set(per_year.drop(2020, errors="ignore")) == {8} and per_year.get(2020) == 7


def test_storage_is_insert_only_unless_replace(engine):
    _seed(engine)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL)
    assert M.store_market_state(engine, st) is True
    assert M.store_market_state(engine, st) is False
    assert M.store_market_state(engine, st, replace=M.MarketStateReplacement("test: recompute", "test-run")) is True
    with engine.connect() as c:
        rows = c.execute(text("SELECT as_of_date, rule, record FROM market_state_daily")).fetchall()
    assert len(rows) == 1 and rows[0][1] == "market-state/8"
    assert json.loads(rows[0][2])["as_of"] == AS_OF.isoformat()


# ── news (ALFRED vintages) ────────────────────────────────────────────────

from store import fred_vintages as FV  # noqa: E402


def _vintage_rows(start: date, end: date, *, spike_obs: date | None = None) -> list[dict]:
    """Synthetic daily index: first print 40 % low, settled the next day; weekends at half level."""
    rows, d, i = [], start, 0
    while d <= end:
        settled = (150.0 if d.weekday() < 5 else 75.0) + 10 * math.sin(i / 11.0)
        if spike_obs is not None and d == spike_obs:
            settled *= 4
        first = settled * 0.6
        rows.append({"obs_date": d, "realtime_start": d + timedelta(days=1), "realtime_end": d + timedelta(days=1),
                     "value": first})
        rows.append({"obs_date": d, "realtime_start": d + timedelta(days=2), "realtime_end": FV.OPEN_END,
                     "value": settled})
        d, i = d + timedelta(days=1), i + 1
    return rows


def test_settled_news_uses_only_versions_live_on_each_day():
    vint = pd.DataFrame(_vintage_rows(date(2025, 1, 1), date(2025, 3, 1)))
    s = M.settled_news(vint, [date(2025, 2, 3)])
    # obs 2025-01-25..31 (t-9..t-3) are all past their second day by 02-03: settled values, full week.
    want = [((150.0 if (date(2025, 1, 25) + timedelta(days=k)).weekday() < 5 else 75.0)
             + 10 * math.sin((date(2025, 1, 25) + timedelta(days=k) - date(2025, 1, 1)).days / 11.0)) for k in range(7)]
    assert s.iloc[0] == pytest.approx(sum(want) / 7)


def test_first_print_is_the_newest_weekday_as_first_shown():
    vint = pd.DataFrame(_vintage_rows(date(2025, 1, 1), date(2025, 3, 1)))
    s, obs_for = M.first_print_news(vint, [date(2025, 2, 4)])       # Tuesday
    assert obs_for[date(2025, 2, 4)] == date(2025, 2, 3)            # Monday's first print, published Tuesday
    i = (date(2025, 2, 3) - date(2025, 1, 1)).days
    assert s.iloc[0] == pytest.approx(0.6 * (150.0 + 10 * math.sin(i / 11.0)))
    s2, obs2 = M.first_print_news(vint, [date(2025, 2, 3)])          # Monday: newest weekday printed is Friday
    assert obs2[date(2025, 2, 3)] == date(2025, 1, 31)


def test_news_uncertainty_calendar_cooccurrence():
    ok = {"status": "ok", "robust_z": 3.1}
    cal = {"cpi": [date(2025, 2, 12)]}
    assert M.news_shock(ok, date(2025, 2, 12), cal)["kind"] == "elevated_uncertainty"
    assert M.news_shock(ok, date(2025, 2, 13), cal)["kind"] == "elevated_uncertainty"
    assert M.news_shock({"status": "ok", "robust_z": 1.0}, date(2025, 2, 13), cal)["kind"] == "not_elevated"
    assert M.news_shock({"status": "unavailable", "reason": "x"}, None, cal)["status"] == "unavailable"


def test_record_reads_news_from_vintages_and_reports_uncertainty(engine):
    _seed(engine)
    spike = date(2025, 6, 9)      # Monday; first printed 06-10 (the as_of)
    for sid in ("USEPUINDXD", "WLEMUINDXD"):
        FV.upsert(engine, sid, _vintage_rows(date(2023, 12, 1), date(2025, 6, 9), spike_obs=spike))
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    for k in ("news_uncertainty", "equity_news_uncertainty", "news_first_print"):
        assert st["variables"][k]["status"] == "ok", (k, st["variables"][k])
    shock = st["news_shock"]
    assert shock["obs_date"] == "2025-06-09" and shock["kind"] == "elevated_uncertainty" and shock["robust_z"] >= 2
    # nfp on 06-06 is not the spike's day; with CPI moved onto it, the same proxy observation co-occurs with CPI; causation stays unverified.
    st2 = M.compute_market_state(engine, AS_OF, calendar={**CAL, "cpi": [spike]}).to_dict()
    assert st2["news_shock"]["kind"] == "elevated_uncertainty" and st2["news_shock"]["events_on_obs_day"] == ["cpi"]


def test_a_news_revision_after_as_of_never_changes_the_record(engine):
    _seed(engine)
    for sid in ("USEPUINDXD", "WLEMUINDXD"):
        FV.upsert(engine, sid, _vintage_rows(date(2023, 12, 1), date(2025, 6, 9)))
    before = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    FV.upsert(engine, "USEPUINDXD", [{"obs_date": date(2025, 6, 9), "realtime_start": date(2025, 6, 11),
                                      "realtime_end": FV.OPEN_END, "value": 9999.0}])
    after = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    assert json.dumps(before, sort_keys=True) == json.dumps(after, sort_keys=True)


@pytest.mark.parametrize("z", [None, float("nan"), float("inf"), float("-inf"), True, "high"])
def test_news_uncertainty_invalid_measurement_is_unavailable(z):
    result = M.news_shock({"status": "ok", "robust_z": z}, date(2025, 2, 12), {})
    assert result["status"] == "unavailable"


def test_news_uncertainty_missing_calendar_does_not_imply_unscheduled_shock():
    result = M.news_shock({"status": "ok", "robust_z": 3.0}, date(2025, 2, 12), {})
    assert result["kind"] == "elevated_uncertainty"
    assert result["calendar_context"] == "unknown"
    assert result["news_attribution"] == "unverified"


def test_news_uncertainty_same_date_event_is_not_causal_attribution():
    result = M.news_shock({"status": "ok", "robust_z": 3.0}, date(2025, 2, 12), {"cpi": [date(2025, 2, 12)]})
    assert result["kind"] == "elevated_uncertainty"
    assert result["calendar_context"] == "listed_release"
    assert result["news_attribution"] == "unverified"
    assert result["supports_flow_only_classification"] is False


def test_low_news_uncertainty_does_not_prove_no_news():
    result = M.news_shock({"status": "ok", "robust_z": 0.0}, date(2025, 2, 12), {"cpi": [date(2025, 2, 13)]})
    assert result["kind"] == "not_elevated"
    assert result["supports_flow_only_classification"] is False


# ── DIX and dealer gamma ──────────────────────────────────────────────────

def _gex_table(engine, rows):
    with engine.begin() as c:
        c.execute(text("CREATE TABLE dealer_gex_daily (obs_date DATE, ticker TEXT, spot_price REAL, net_gex_usd_m REAL, "
                       "spot_to_flip_pct REAL, gamma_flip_strike REAL, gex_regime TEXT, created_at TIMESTAMP)"))
        c.execute(text("INSERT INTO dealer_gex_daily VALUES (:d, 'SPY', :s, :n, :p, :f, :r, :d || ' 22:02:00')"), rows)


def test_dix_reads_raw_series_with_its_lag(engine):
    _seed(engine)
    _ins(engine, [{"s": "finra:dix_sp500", "src": FRED, "d": d, "ts": BACKFILL, "v": 0.45 + 0.01 * math.sin(i / 9)}
                  for i, d in enumerate(_bdays(date(2023, 1, 2), END))])
    v = M.compute_market_state(engine, AS_OF, calendar=CAL).variables
    assert v["dix"]["status"] == "ok" and v["dix_change_5d"]["status"] == "ok"
    assert v["dix"]["obs_date"] == "2025-06-09"        # one business day lag: 06-10's file is not counted at 06-10


def test_short_gamma_history_reports_value_without_a_baseline(engine):
    _seed(engine)
    days = list(_bdays(date(2025, 4, 1), AS_OF))[-35:]
    _gex_table(engine, [{"d": d, "s": 560.0 + i, "n": 8000.0 - 100 * i, "p": 1.5 - 0.1 * i, "f": 552.0 + i,
                         "r": "positive_gamma" if i < 20 else "negative_gamma"} for i, d in enumerate(days)])
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    g = st["variables"]["dealer_gamma"]
    assert g["status"] == "no_baseline" and g["value"] == pytest.approx(8000.0 - 100 * 34) and g["n"] == 34
    assert "robust_z" not in g and st["coverage"]["no_baseline"] >= 2
    gs = st["gamma_state"]
    assert gs["status"] == "ok" and gs["regime"] == "negative_gamma" and gs["obs_date"] == str(days[-1])
    assert gs["spot_vs_flip"] == "below"


def test_gamma_row_after_as_of_is_never_read(engine):
    _seed(engine)
    _gex_table(engine, [{"d": AS_OF + timedelta(days=1), "s": 1.0, "n": 1.0, "p": 1.0, "f": 1.0, "r": "x"}])
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    assert st["gamma_state"]["status"] == "unavailable"


# ── freshness (max-age/1, #1303) ──────────────────────────────────────────

def _drop(engine, series_ids, after: date) -> None:
    """Remove observations after ``after``: the input stopped arriving."""
    with engine.begin() as c:
        for sid in series_ids:
            c.execute(text("DELETE FROM raw_series WHERE series_id = :s AND obs_date > :d"), {"s": sid, "d": after})


def test_every_variable_has_a_max_age_and_slow_limits_follow_declared_lags():
    assert set(M.MAX_AGE) == set(M.VAR_NAMES)
    # One period plus the declared publication lag, minus a day: the measured maximum of every stored record
    # outside the 2025 shutdown (cpi 80, industrial production 80, sentiment 90, labor 72, claims 12, net liquidity 9).
    want = {"cpi_yoy": 80, "industrial_production_yoy": 80, "consumer_sentiment": 90, "unemployment": 72,
            "payrolls_3m": 72, "initial_claims": 12, "net_liquidity": 9, "net_liquidity_4w": 9}
    assert {k: M.MAX_AGE[k].limit for k in want} == want
    assert all(M.MAX_AGE[k].unit == "days" for k in want)
    assert M.MAX_AGE["vix"] == M.MAX_AGE["hy_spread"] == M.MAX_AGE["dix"]
    assert (M.MAX_AGE["vix"].limit, M.MAX_AGE["spy_vs_50d"].limit, M.MAX_AGE["dealer_gamma"].limit) == (2, 1, 0)


def test_daily_age_counts_trading_sessions_not_calendar_days():
    nxt = M.MAX_AGE["vix"]
    assert M.freshness(date(2025, 6, 6), date(2025, 6, 9), nxt)["age"] == 1           # Friday -> Monday
    # Columbus Day 2020: NYSE open, bond market and FRED closed; Thursday's close is the newest known on Monday.
    assert M.freshness(date(2020, 10, 8), date(2020, 10, 12), nxt) | {"basis": ""} == {
        "status": "fresh", "age": 2, "unit": "sessions", "limit": 2, "basis": ""}
    # Thanksgiving: Wednesday -> Monday is Friday's half day plus Monday.
    assert M.freshness(date(2025, 11, 26), date(2025, 12, 1), nxt)["age"] == 2
    assert M.freshness(date(2025, 6, 4), date(2025, 6, 9), nxt)["status"] == "stale"   # Wed -> Mon: 3 sessions
    assert M.freshness(date(2025, 4, 1), date(2025, 6, 21), M.MAX_AGE["cpi_yoy"])["age"] == 81


def test_session_ages_use_the_pinned_calendar_not_the_scheduler_helpers():
    """Ages come from the pinned XNYS manifests (docs/reference/calendar-manifests). ingestion.market_calendar's
    helpers used to close Juneteenth before it existed and miss one-off closures; since 2026-11-24 they agree with
    the manifests (tests/test_market_calendar_history.py), and these cases check both."""
    from ingestion.market_calendar import trading_days_between

    nxt = M.MAX_AGE["vix"]
    # Juneteenth became an NYSE holiday in 2022: Friday 2020-06-19 was a session, so Wed -> Mon is 3 sessions.
    assert len(trading_days_between(date(2020, 6, 18), date(2020, 6, 22))) == 3          # was 2 before 2026-11-24
    assert M.freshness(date(2020, 6, 17), date(2020, 6, 22), nxt) | {"basis": ""} == {
        "status": "stale", "age": 3, "unit": "sessions", "limit": 2, "basis": ""}
    assert M.sessions_after(date(2021, 6, 17), date(2021, 6, 18)) == (1, False)          # 2021-06-18 traded
    # 2025-01-09 (national day of mourning) and 2018-12-05 were one-off closures (the helper counted them until 2026-11-24).
    assert len(trading_days_between(date(2025, 1, 8), date(2025, 1, 10))) == 2
    assert M.freshness(date(2025, 1, 7), date(2025, 1, 10), nxt)["status"] == "fresh"   # 01-08, 01-10
    assert M.sessions_after(date(2018, 12, 4), date(2018, 12, 6)) == (1, False)
    start, end, days, version = M.xnys_sessions()
    assert (start, end) == (date(2018, 4, 2), date(2027, 12, 31)) and version.startswith("pinned XNYS: ")
    assert date(2022, 11, 11) in days and date(2022, 11, 24) not in days                # prescreen/factory seam


def test_gamma_freshness_is_the_same_date_rule_not_a_zero_session_count():
    g = M.MAX_AGE["dealer_gamma"]
    assert M.freshness(date(2021, 6, 17), date(2021, 6, 18), g)["status"] == "stale"     # 06-18 was a session
    assert M.freshness(date(2025, 6, 9), date(2025, 6, 9), g)["status"] == "fresh"
    # A Friday row read on Saturday is 0 sessions old but is still not that day's capture.
    assert M.freshness(date(2025, 6, 6), date(2025, 6, 7), g) | {"basis": ""} == {
        "status": "stale", "age": 0, "unit": "sessions", "limit": 0, "basis": ""}


def test_session_ages_outside_the_pinned_calendar_never_guess():
    with pytest.raises(ValueError, match="outside the pinned XNYS calendar"):
        M.sessions_after(date(2027, 12, 30), date(2028, 1, 3))
    age, lower_bound = M.sessions_after(date(2017, 12, 29), date(2018, 4, 5))
    assert (age, lower_bound) == (4, True)                                               # 04-02..04-05, at least
    fresh = M.freshness(date(2017, 12, 29), date(2018, 4, 5), M.MAX_AGE["vix"])
    assert fresh["status"] == "stale" and fresh["age_is_lower_bound"] is True
    with pytest.raises(ValueError, match="before the pinned XNYS calendar"):
        M.freshness(date(2018, 3, 29), date(2018, 4, 2), M.MAX_AGE["vix"])               # 1 known session, maybe more
    with pytest.raises(ValueError, match="outside the pinned XNYS calendar"):
        M.compute_market_state(None, date(2028, 1, 3))                                   # refused before any read



def test_a_daily_input_that_stops_arriving_reads_stale_with_its_reading_kept(engine):
    _seed(engine)
    _drop(engine, ["CBOE:VIX", "CBOE:VIX3M"], date(2025, 6, 3))
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    vix = st["variables"]["vix"]
    assert vix["status"] == "stale" and vix["obs_date"] == "2025-06-03"
    assert vix["freshness"]["age"] == 5 and vix["freshness"]["limit"] == 2       # 06-04, 05, 06, 09, 10
    assert {"value", "robust_z", "label"} <= set(vix) and "2025-06-03 is 5 sessions old; limit 2" in vix["reason"]
    assert st["variables"]["vix_term"]["status"] == "stale"
    assert st["variables"]["hy_spread"]["status"] == "ok"
    assert st["variables"]["hy_spread"]["freshness"]["status"] == "fresh"
    # The variance risk premium reads VIX, so it goes stale with it; stock_bond_corr has no TLT rows here (unavailable).
    assert st["variables"]["variance_risk_premium"]["status"] == "stale"
    assert st["coverage"]["stale"] == 3 and st["coverage"]["ok"] == st["coverage"]["total"] - 17


def test_a_monthly_input_past_its_next_release_reads_stale(engine):
    _seed(engine)
    _drop(engine, ["CPIAUCSL"], date(2025, 2, 1))     # March and April 2025 never arrive
    cpi = M.compute_market_state(engine, AS_OF, calendar=CAL).variables["cpi_yoy"]
    assert cpi["status"] == "stale" and cpi["obs_date"] == "2025-02-01"
    assert (cpi["freshness"]["age"], cpi["freshness"]["unit"], cpi["freshness"]["limit"]) == (129, "days", 80)


def test_gamma_from_an_earlier_session_is_stale_not_current(engine):
    _seed(engine)
    days = list(_bdays(date(2025, 4, 1), AS_OF - timedelta(days=1)))[-35:]          # last row 06-09, not 06-10
    _gex_table(engine, [{"d": d, "s": 560.0 + i, "n": 8000.0 - 100 * i, "p": -0.5, "f": 565.0 + i,
                         "r": "negative_gamma"} for i, d in enumerate(days)])
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    gs = st["gamma_state"]
    assert gs["status"] == "stale" and gs["obs_date"] == "2025-06-09" and gs["regime"] == "negative_gamma"
    assert gs["freshness"]["age"] == 1 and gs["freshness"]["limit"] == 0 and "limit 0" in gs["reason"]
    assert st["freshness_calendar"] == M.xnys_sessions()[3]
    g = st["variables"]["dealer_gamma"]
    # No baseline and stale: stale wins, and the reason keeps both facts.
    assert g["status"] == "stale" and "baseline needs 120" in g["reason"] and "robust_z" not in g
