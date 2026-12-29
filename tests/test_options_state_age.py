"""An old SPY options row must not become a current flow-thesis direction or map reading.

Days captured from Schwab are hidden from these reads, so the newest row they may
use can be weeks old: on 2026-12-29 it was SPY's row from 2026-11-19.
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import Date, bindparam, text

from analysis import flow_thesis_data as ftd
from analysis import flow_thesis_scoring, money_flow
from tests.test_options_column_reads import _sqlite_engine

TODAY = date(2026, 12, 29)
OLD = date(2026, 11, 19)


@pytest.fixture
def engine(monkeypatch):
    monkeypatch.setattr(ftd, "_utc_today", lambda: TODAY)
    # The map's other inputs are not under test here.
    for name in ("_get_price", "_get_price_change", "_get_dark_pool_signal", "_get_insider_signal",
                 "_get_congressional_signal"):
        monkeypatch.setattr(money_flow, name, lambda *args, **kwargs: None)
    monkeypatch.setattr("analysis.flow_aggregator.aggregate_by_sector", lambda *args, **kwargs: {})
    return _sqlite_engine()[0]


def _row(engine, day, pcr=0.5, max_pain=600.0, spot=650.0, ticker="SPY", source=None):
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO options_daily_signals (ticker, signal_date, put_call_ratio, max_pain, spot_price, "
            "wing_iv_metadata) VALUES (:t, :day, :pcr, :mp, :spot, :meta)"
        ).bindparams(bindparam("day", type_=Date)), {
            "t": ticker, "day": day, "pcr": pcr, "mp": max_pain, "spot": spot,
            "meta": None if source is None else '{"source": "%s"}' % source})


STATES = [(ftd._get_dealer_gamma_state, ftd.PUT_CALL_MAX_AGE_DAYS, ftd.BULLISH),
          (ftd._get_vanna_charm_state, ftd.MAX_PAIN_MAX_AGE_DAYS, ftd.BEARISH)]


@pytest.mark.parametrize(("state", "limit", "direction"), STATES)
def test_state_age_limit_boundary(engine, state, limit, direction):
    _row(engine, TODAY - timedelta(days=limit + 1))
    stale = state(engine)
    assert (stale["direction"], stale["value"], stale["status"]) == (ftd.NEUTRAL, None, "stale")
    assert stale["as_of"] == (TODAY - timedelta(days=limit + 1)).isoformat()
    _row(engine, TODAY - timedelta(days=limit))
    used = state(engine)
    assert used["direction"] == direction and used["value"] is not None
    assert used["as_of"] == (TODAY - timedelta(days=limit)).isoformat()


@pytest.mark.parametrize(("state", "limit", "direction"), STATES)
def test_a_private_schwab_day_neither_shows_nor_freshens_an_old_row(engine, state, limit, direction):
    _row(engine, OLD)
    _row(engine, TODAY, pcr=9.0, max_pain=1.0, source="schwab")
    result = state(engine)
    assert result["value"] is None and result["as_of"] == "2026-11-19"
    assert "2026-11-19" in result["detail"]


@pytest.mark.parametrize(("state", "limit", "direction"), STATES)
def test_no_row_is_still_reported_as_no_data(engine, state, limit, direction):
    result = state(engine)
    assert result["value"] is None and "status" not in result


def test_stale_states_do_not_vote_in_the_unified_thesis(engine, monkeypatch):
    states = {"dealer_gamma": ftd._get_dealer_gamma_state, "vanna_charm": ftd._get_vanna_charm_state}
    monkeypatch.setattr(flow_thesis_scoring, "_STATE_UPDATERS", states)
    _row(engine, OLD)
    old = flow_thesis_scoring.generate_unified_thesis(engine)
    assert (old["active_theses"], old["bullish_score"], old["bearish_score"]) == (0, 0, 0)
    detail = next(t["detail"] for t in old["theses"] if t["key"] == "dealer_gamma")
    assert "2026-11-19" in detail
    _row(engine, TODAY)
    assert flow_thesis_scoring.generate_unified_thesis(engine)["active_theses"] == 2


def _metrics(layer, node_id):
    return next(n["metrics"] for n in layer["nodes"] if n["id"] == node_id)


def test_the_money_flow_map_labels_an_old_reading_and_shows_no_value(engine):
    etf = money_flow.SECTOR_ETFS["Technology"]
    for ticker in ("SPY", etf):
        _row(engine, OLD, pcr=0.4, ticker=ticker)
    markets = _metrics(money_flow._build_markets_layer(engine, TODAY), "equities")
    assert "put_call_ratio" not in markets
    assert (markets["put_call_ratio_status"], markets["put_call_ratio_as_of"]) == ("stale", "2026-11-19")
    sector = _metrics(money_flow._build_sectors_layer(engine, TODAY), "technology")
    assert "whale_flow" not in sector
    assert (sector["whale_flow_status"], sector["whale_flow_as_of"]) == ("stale", "2026-11-19")


@pytest.mark.parametrize(("age", "used"), [(0, True), (5, True), (6, False)])
def test_the_money_flow_map_age_limit_counts_from_its_own_date(engine, age, used):
    as_of = date(2026, 11, 25)
    _row(engine, as_of - timedelta(days=age), pcr=0.4)
    _row(engine, as_of + timedelta(days=1), pcr=9.0)  # after the map's date: never read
    assert money_flow._get_put_call_ratio(engine, "SPY", as_of) == ("0.4" if used else None)
    assert money_flow._get_whale_flow(engine, "SPY", as_of) == ("call_heavy" if used else None)
    markets = _metrics(money_flow._build_markets_layer(engine, as_of), "equities")
    assert ("put_call_ratio" in markets) is used
    assert ("put_call_ratio_status" in markets) is not used


BAD = [float("nan"), float("inf"), float("-inf"), -0.4]


class _Result:
    def __init__(self, row):
        self.row = row

    def fetchone(self):
        return self.row


class _Rows:
    """An engine whose successive reads return the given rows (SQLite can't store NaN)."""

    def __init__(self, *rows):
        self.rows = list(rows)
        self.reads = 0

    def connect(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, *args, **kwargs):
        self.reads += 1
        return _Result(self.rows.pop(0))


def _only(monkeypatch):
    monkeypatch.setattr(money_flow, "MARKET_TICKERS", {"equities": "SPY"})
    monkeypatch.setattr(money_flow, "SECTOR_ETFS", {"Technology": "XLK"})


@pytest.mark.parametrize("bad", BAD)
def test_an_impossible_fresh_ratio_is_invalid_everywhere(engine, monkeypatch, bad):
    _only(monkeypatch)
    state = ftd._get_dealer_gamma_state(_Rows((bad, TODAY)))
    assert (state["direction"], state["value"], state["status"]) == (ftd.NEUTRAL, None, "invalid")
    assert money_flow._get_put_call_ratio(_Rows((bad, TODAY)), "SPY", TODAY) is None
    assert money_flow._get_whale_flow(_Rows((bad, TODAY)), "SPY", TODAY) is None
    markets = _metrics(money_flow._build_markets_layer(_Rows((bad, TODAY)), TODAY), "equities")
    assert "put_call_ratio" not in markets and markets["put_call_ratio_status"] == "invalid"
    sector = _metrics(money_flow._build_sectors_layer(_Rows((bad, TODAY)), TODAY), "technology")
    assert "whale_flow" not in sector and sector["whale_flow_status"] == "invalid"


@pytest.mark.parametrize("bad", [*BAD, 0.0])
@pytest.mark.parametrize("column", [0, 1])
def test_max_pain_needs_a_positive_finite_strike_and_spot(engine, bad, column):
    row = [600.0, 650.0, TODAY]
    row[column] = bad
    state = ftd._get_vanna_charm_state(_Rows(tuple(row)))
    assert (state["direction"], state["value"], state["status"]) == (ftd.NEUTRAL, None, "invalid")


def test_zero_is_a_measured_ratio_and_null_is_a_missing_one(engine):
    # ingestion/options.py stores NULL when call open interest is 0, and 0 when put open interest is.
    _row(engine, TODAY - timedelta(days=1), pcr=0.0)
    state = ftd._get_dealer_gamma_state(engine)
    assert (state["direction"], state["value"]) == (ftd.BULLISH, 0.0)
    assert money_flow._get_put_call_ratio(engine, "SPY", TODAY) == "0.0"
    assert money_flow._get_whale_flow(engine, "SPY", TODAY) == "call_heavy"
    _row(engine, TODAY, pcr=None)
    state = ftd._get_dealer_gamma_state(engine)
    assert (state["direction"], state["value"], state["status"]) == (ftd.NEUTRAL, None, "missing")
    markets = _metrics(money_flow._build_markets_layer(engine, TODAY), "equities")
    assert "put_call_ratio" not in markets and markets["put_call_ratio_status"] == "missing"


@pytest.mark.parametrize(("build", "node", "metric"), [
    ("_build_markets_layer", "equities", "put_call_ratio"),
    ("_build_sectors_layer", "technology", "whale_flow"),
])
def test_a_map_node_takes_its_value_and_label_from_one_read(engine, monkeypatch, build, node, metric):
    # A refresh between two reads must not pair a withheld value with a fresh date.
    _only(monkeypatch)
    rows = _Rows((0.4, OLD), (0.4, TODAY))
    first = _metrics(getattr(money_flow, build)(rows, TODAY), node)
    assert rows.reads == 1
    assert metric not in first
    assert (first[metric + "_status"], first[metric + "_as_of"]) == ("stale", "2026-11-19")
    second = _metrics(getattr(money_flow, build)(rows, TODAY), node)
    assert rows.reads == 2
    assert metric in second and metric + "_status" not in second


def test_whale_flow_is_labelled_as_a_put_call_proxy(engine):
    _row(engine, TODAY, pcr=0.4, ticker=money_flow.SECTOR_ETFS["Technology"])
    sector = _metrics(money_flow._build_sectors_layer(engine, TODAY), "technology")
    assert (sector["whale_flow"], sector["whale_flow_basis"]) == ("call_heavy", "put_call_ratio_proxy")


def test_a_map_with_no_reading_at_all_carries_no_label(engine):
    markets = _metrics(money_flow._build_markets_layer(engine, TODAY), "equities")
    assert not [k for k in markets if k.startswith("put_call_ratio")]
