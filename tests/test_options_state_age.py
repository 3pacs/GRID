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


def test_a_map_with_no_reading_at_all_carries_no_label(engine):
    markets = _metrics(money_flow._build_markets_layer(engine, TODAY), "equities")
    assert not [k for k in markets if k.startswith("put_call_ratio")]
