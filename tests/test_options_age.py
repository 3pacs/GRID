"""One age limit for every reader that serves "the latest" options row as current.

The seeded SPY history is the production shape: a Cboe day everyone may read, then a
Schwab day hidden from all of these readers. At the limit the public day still answers.
One day later it is no answer at all, and the hidden day neither shows nor stands in.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from evaluation.prices import session_on_or_before
from store.options_age import (
    OPTIONS_MAX_AGE_DAYS,
    RECENT_DAILY_SIGNALS,
    options_day_status,
    options_floor,
    options_window,
)
from store.options_provenance import visible_sql
from tests.test_options_column_reads import PUBLIC_DAY, SCHWAB_DAY, _signal, db  # noqa: F401 (fixture: SQLite and PostgreSQL)


def test_floor_counts_calendar_days_from_the_given_day_or_utc_today(monkeypatch) -> None:
    assert options_floor(date(2026, 12, 29)) == date(2026, 12, 24)
    assert options_floor(datetime(2026, 12, 29, 23, tzinfo=timezone.utc)) == date(2026, 12, 24)
    monkeypatch.setattr("store.options_age._utc_today", lambda: date(2027, 1, 4))
    assert options_floor() == date(2026, 12, 30)
    assert options_window() == {"floor": date(2026, 12, 30), "as_of": date(2027, 1, 4)}
    assert options_window(date(2026, 12, 29)) == {"floor": date(2026, 12, 24), "as_of": date(2026, 12, 29)}


@pytest.mark.parametrize(("day", "status"), [
    ("2026-12-29", "ok"), (date(2026, 12, 24), "ok"), (datetime(2026, 12, 24, 5), "ok"),
    ("2026-12-23", "stale"), ("2026-12-30", "future"), (None, "missing"), ("", "missing"),
    ("None", "invalid"), ("2026-13-40", "invalid"), (20261229, "invalid"),
])
def test_a_stored_day_has_one_of_five_states(day, status) -> None:
    assert options_day_status(day, date(2026, 12, 29)) == status


def _crowdedness(engine, today):
    from intelligence.consensus_crowdedness import _read_options_pcr
    return _read_options_pcr(engine, "SPY")


def _credit_vol(engine, today):
    from intelligence.credit_event_probability import _read_equity_vol
    return _read_equity_vol(engine, "SPY")


def _implied_probability(engine, today):
    from intelligence.market_implied_prob import options_implied_probability
    return options_implied_probability(engine, "SPY", target_move_pct=0.05)


def _published_entry(engine, today):
    from oracle.publish import _measured_entry_price
    price, basis = _measured_entry_price(engine, "SPY", today)
    assert basis["status"] == ("unavailable" if price is None else "measured")
    return price


def _ticket_signal(engine, today):
    from trading.contagion_to_ticket import _load_options_signal
    return _load_options_signal(engine, "SPY")


def _valuation_sentiment(engine, today):
    from valuation.derivatives_support import DerivativesSupportEngine
    reader = object.__new__(DerivativesSupportEngine)
    reader.engine = engine
    return reader._get_options_sentiment("SPY", today, 600.0).put_call_ratio


def _surface_spot(engine, today):
    from analysis.vol_surface import VolSurfaceEngine
    return VolSurfaceEngine(engine)._get_spot_price("SPY", today) or None


def _scored_price(engine, today):
    from intelligence.trust_scorer import _get_price_near_date
    return _get_price_near_date(engine, "SPY", today)


def _earnings_price(engine, today):
    from intelligence.earnings_intel import _get_price_near
    with engine.connect() as conn:
        return _get_price_near(conn, "SPY", today)


def _forensics_task(engine, today):
    from orchestration.llm_task_workers import _gen_deep_forensics
    return _gen_deep_forensics(engine, None) or None


def _chat(engine, today):
    from api.routers.chat import _gather_options_context
    return _gather_options_context("SPY")[0] or None


# RECENT_DAILY_SIGNALS is PostgreSQL only (DISTINCT ON). CI runs these in "Options Schwab-provenance PostgreSQL
# contract", which fails on a skip, so they ask for that backend alone instead of skipping on SQLite.
on_postgres = pytest.mark.parametrize("db", ["pg"], indirect=True)

READERS = [_crowdedness, _credit_vol, _implied_probability, _published_entry, _ticket_signal,
           _valuation_sentiment, _surface_spot, _forensics_task, _chat]
# These price a day, so no earlier session may stand in for it (``evaluation/prices.py``, "One session's close").
SESSION_READERS = [_scored_price, _earnings_price]


@pytest.mark.parametrize("read", READERS, ids=lambda f: f.__name__.strip("_"))
def test_reader_answers_at_the_limit_and_not_one_day_later(db, monkeypatch, read) -> None:  # noqa: F811
    monkeypatch.setattr("analysis.vol_surface.feature_ids", lambda *args: [])
    monkeypatch.setattr("intelligence.trust_scorer._fetch_yfinance_price", lambda *args: None)
    monkeypatch.setattr("api.routers.chat._get_db_engine", lambda: db)
    for age, answers in ((OPTIONS_MAX_AGE_DAYS, True), (OPTIONS_MAX_AGE_DAYS + 1, False)):
        today = PUBLIC_DAY + timedelta(days=age)
        monkeypatch.setattr("store.options_age._utc_today", lambda day=today: day)
        assert (read(db, today) is not None) is answers, (read.__name__, age)


@pytest.mark.parametrize("read", SESSION_READERS, ids=lambda f: f.__name__.strip("_"))
def test_a_priced_day_answers_from_its_own_session_only(db, monkeypatch, read) -> None:  # noqa: F811
    monkeypatch.setattr("intelligence.trust_scorer._fetch_yfinance_price", lambda *args: None)
    days = [PUBLIC_DAY + timedelta(days=age) for age in range(OPTIONS_MAX_AGE_DAYS + 1)]
    assert [day for day in days if read(db, day) is not None] == [
        day for day in days if session_on_or_before(day) == PUBLIC_DAY]


@pytest.mark.parametrize("read", READERS + SESSION_READERS, ids=lambda f: f.__name__.strip("_"))
def test_a_row_dated_after_today_never_hides_a_valid_one(db, monkeypatch, read) -> None:  # noqa: F811
    monkeypatch.setattr("analysis.vol_surface.feature_ids", lambda *args: [])
    monkeypatch.setattr("intelligence.trust_scorer._fetch_yfinance_price", lambda *args: None)
    monkeypatch.setattr("api.routers.chat._get_db_engine", lambda: db)
    today = PUBLIC_DAY + timedelta(days=1)
    monkeypatch.setattr("store.options_age._utc_today", lambda: today)
    before = _comparable(read(db, today))
    with db.begin() as conn:
        _signal(conn, today + timedelta(days=1), 9.0, "cboe")
        conn.execute(text("UPDATE options_daily_signals SET spot_price = 999, iv_atm = 0.9 WHERE signal_date = :d"),
                     {"d": today + timedelta(days=1)})
    assert _comparable(read(db, today)) == before
    with db.begin() as conn:
        conn.execute(text("DELETE FROM options_daily_signals WHERE signal_date <= :d"), {"d": today})
    assert read(db, today) is None


def _comparable(value):
    """The answer without its own clock reading."""
    return replace(value, computed_at=None) if hasattr(value, "computed_at") else value


def test_a_day_that_was_priced_still_scores_from_its_own_row(db, monkeypatch) -> None:  # noqa: F811
    """The limit counts back from the day being priced, not from today."""
    monkeypatch.setattr("store.options_age._utc_today", lambda: PUBLIC_DAY + timedelta(days=300))
    assert _scored_price(db, PUBLIC_DAY + timedelta(days=1)) == 600.0
    assert _earnings_price(db, PUBLIC_DAY + timedelta(days=1)) == 600.0


@pytest.mark.parametrize(("age", "shown"), [(OPTIONS_MAX_AGE_DAYS, ["SPY"]), (OPTIONS_MAX_AGE_DAYS + 1, [])])
@on_postgres
def test_capital_flow_positioning_drops_an_old_day(db, age, shown) -> None:  # noqa: F811
    from analysis.capital_flows import CapitalFlowResearchEngine
    reader = object.__new__(CapitalFlowResearchEngine)
    reader.engine = db
    result = {"options_positioning": {}, "metadata": {"sources_pulled": [], "errors": []}}
    reader._pull_options_positioning(result, PUBLIC_DAY + timedelta(days=age), [])
    assert result["metadata"]["errors"] == []
    assert list(result["options_positioning"]) == shown


@pytest.mark.parametrize("source", ["spy_pcr", "options_daily_signals"])
def test_briefing_put_call_is_unavailable_when_old(db, source) -> None:  # noqa: F811
    from ollama.market_briefing import MarketBriefingEngine
    with db.begin() as conn:
        conn.execute(text("CREATE TABLE feature_registry (id INTEGER, name TEXT)"))
        conn.execute(text("CREATE TABLE resolved_series (feature_id INTEGER, obs_date DATE, value REAL)"))
        conn.execute(text("INSERT INTO feature_registry VALUES (1, 'spy_pcr')"))
        if source == "spy_pcr":
            conn.execute(text("INSERT INTO resolved_series VALUES (1, :d, 0.4)"), {"d": PUBLIC_DAY.isoformat()})
            conn.execute(text("DELETE FROM options_daily_signals"))
    reader = object.__new__(MarketBriefingEngine)
    with db.connect() as conn:
        used = reader._fetch_spy_put_call(conn, as_of_date=PUBLIC_DAY + timedelta(days=OPTIONS_MAX_AGE_DAYS))
        assert (used["value"], used["source"]) == (0.4, source)
        assert reader._fetch_spy_put_call(
            conn, as_of_date=PUBLIC_DAY + timedelta(days=OPTIONS_MAX_AGE_DAYS + 1)) is None


@pytest.mark.parametrize(("age", "points", "state"), [(1, 3.0, "watch"), (30, 0.0, "missing")])
def test_dad_score_gives_an_old_options_day_no_points_and_no_warning(age, points, state) -> None:
    from api.routers.dad import _grid_decision_stack
    day = (datetime.now(timezone.utc).date() - timedelta(days=age)).isoformat()
    decision = _grid_decision_stack(None, {"score": 0}, {}, {}, {"date": day, "put_call_ratio": 1.5}, {})
    card = next(c for c in decision["cards"] if c["source"] == "GRID options")
    assert (card["points"], card["state"]) == (points, state) and day in card["detail"]
    assert any("put/call" in b for b in decision["blockers"]) is (age == 1)
    assert ("stale" in card["detail"]) is (age == 30)


@pytest.mark.parametrize(("offset", "pcr", "points", "state", "says"), [
    (-1, 1.5, 0.0, "missing", "future"),      # tomorrow is not today's reading
    (0, 0.0, 5.0, "watch", ""),               # an actual zero is a reading, and not an elevated one
    (0, float("nan"), 5.0, "watch", ""),      # no usable ratio: the day is there, the warning is not
])
def test_dad_score_reads_the_day_as_a_date(offset, pcr, points, state, says) -> None:
    from api.routers.dad import _grid_decision_stack
    day = (datetime.now(timezone.utc).date() - timedelta(days=offset)).isoformat()
    decision = _grid_decision_stack(None, {"score": 0}, {}, {}, {"date": day, "put_call_ratio": pcr}, {})
    card = next(c for c in decision["cards"] if c["source"] == "GRID options")
    assert (card["points"], card["state"]) == (points, state) and says in card["detail"]
    assert not any("put/call" in b for b in decision["blockers"])


def test_dad_score_refuses_a_day_that_is_no_date() -> None:
    from api.routers.dad import _grid_decision_stack
    decision = _grid_decision_stack(None, {"score": 0}, {}, {}, {"date": "zzzz", "put_call_ratio": 1.5}, {})
    card = next(c for c in decision["cards"] if c["source"] == "GRID options")
    assert (card["points"], card["state"]) == (0.0, "missing") and "invalid" in card["detail"]


@pytest.mark.parametrize("bad", [None, 0.0, float("nan"), float("inf")])
def test_briefing_refuses_a_ratio_that_is_no_measurement(bad) -> None:
    """SPY's ratio is never truly 0 (every stored 0 was a failed write), so 0 is unavailable here too."""
    from ollama.market_briefing import MarketBriefingEngine

    class Conn:
        def execute(self, *args):
            return self

        def fetchone(self):
            return (bad, date(2026, 12, 29))

    assert object.__new__(MarketBriefingEngine)._fetch_spy_put_call(Conn(), as_of_date=date(2026, 12, 29)) is None


def test_ticket_signal_keeps_no_expiry_that_has_passed(db, monkeypatch) -> None:  # noqa: F811
    today = PUBLIC_DAY + timedelta(days=3)
    monkeypatch.setattr("store.options_age._utc_today", lambda: today)
    for expiry, kept in ((today - timedelta(days=1), None), (today, today)):
        with db.begin() as conn:
            conn.execute(text("UPDATE options_daily_signals SET near_expiry = :e"), {"e": expiry})
        assert _ticket_signal(db, today)["near_expiry"] == kept


# ── Every ticker's newest row, on PostgreSQL ───────────────────────────


def _add(conn, ticker: str, day: date, pcr: float, source: str = "cboe") -> None:
    _signal(conn, day, pcr, source)
    conn.execute(text("UPDATE options_daily_signals SET ticker = :t WHERE ticker = 'SPY' AND signal_date = :d "
                      "AND put_call_ratio = :p"), {"t": ticker, "d": day, "p": pcr})


TODAY = SCHWAB_DAY + timedelta(days=2)


@pytest.fixture
def market(db, monkeypatch):  # noqa: F811
    """One ticker per case. SPY: a public day at the limit, with a newer Schwab day over it."""
    monkeypatch.setattr("store.options_age._utc_today", lambda: TODAY)
    with db.begin() as conn:
        _add(conn, "SAME", TODAY, 0.5)
        _add(conn, "SAME", TODAY - timedelta(days=3), 1.9)
        _add(conn, "SIX", TODAY - timedelta(days=6), 1.8)
        _add(conn, "AHEAD", TODAY + timedelta(days=1), 1.7)
        _add(conn, "AHEAD", TODAY - timedelta(days=1), 0.6)
        _add(conn, "ONLYAHEAD", TODAY + timedelta(days=1), 1.6)
    assert (TODAY - PUBLIC_DAY).days == OPTIONS_MAX_AGE_DAYS
    return db


PUBLIC = {"SPY": 0.4, "SAME": 0.5, "AHEAD": 0.6}
ADMIN = {**PUBLIC, "SPY": 2.0}


def _rounded(pairs) -> dict[str, float]:
    return {t: round(float(p), 4) for t, p in pairs}


@pytest.mark.parametrize(("include_schwab", "expected"), [(False, PUBLIC), (True, ADMIN)])
@on_postgres
def test_recent_rows_for_each_viewer(market, include_schwab, expected) -> None:
    with market.connect() as conn:
        rows = conn.execute(visible_sql("SELECT ticker, put_call_ratio FROM " + RECENT_DAILY_SIGNALS + " ods",
                                        include_schwab), options_window()).fetchall()
    assert _rounded(rows) == expected


@on_postgres
def test_recent_rows_for_a_past_day(market) -> None:
    """As of six days before today, only what was dated by then and recent then."""
    with market.connect() as conn:
        rows = conn.execute(visible_sql("SELECT ticker, put_call_ratio FROM " + RECENT_DAILY_SIGNALS + " ods"),
                            options_window(TODAY - timedelta(days=5))).fetchall()
    assert _rounded(rows) == {"SPY": 0.4, "SIX": 1.8}


@on_postgres
def test_flow_map_carries_each_rows_day(market) -> None:
    from api.routers.flows import _recent_options_map
    found = _recent_options_map(market)
    assert _rounded((t, o["pcr"]) for t, o in found.items()) == PUBLIC
    assert found["SPY"]["as_of"] == PUBLIC_DAY.isoformat() and found["SAME"]["as_of"] == TODAY.isoformat()


@on_postgres
def test_dealer_flow_briefing_signals(market, monkeypatch) -> None:
    from ollama import dealer_flow_briefing as briefing
    monkeypatch.setattr(briefing, "_utc_day", lambda: TODAY)
    monkeypatch.setattr("physics.dealer_gamma.DealerGammaEngine.compute_gex_profile", lambda *a, **k: {"error": "none"})
    gather = next(getattr(briefing, n) for n in dir(briefing) if n.startswith("_gather"))
    assert _rounded((s["ticker"], s["pcr"]) for s in gather(market)["top_signals"]) == PUBLIC


@pytest.mark.parametrize(("include_schwab", "expected"), [(False, PUBLIC), (True, ADMIN)])
@on_postgres
def test_options_market_list(market, monkeypatch, include_schwab, expected) -> None:
    from api.routers import options
    monkeypatch.setattr(options, "get_db_engine", lambda: market)
    got = options.get_options_signals(ticker=None, limit=100, include_schwab=include_schwab)
    newest: dict[str, float] = {}
    for signal in got["signals"]:
        newest.setdefault(signal["ticker"], signal["put_call_ratio"])
    assert _rounded(newest.items()) == expected


@pytest.mark.parametrize(("include_schwab", "expected"), [(False, PUBLIC), (True, ADMIN)])
@on_postgres
def test_watchlist_batch(market, include_schwab, expected) -> None:
    from api.routers.watchlist_core import _recent_options_by_ticker
    with market.connect() as conn:
        found = _recent_options_by_ticker(conn, ["SPY", "SAME", "SIX", "AHEAD"], include_schwab)
    assert _rounded((t, o["pcr"]) for t, o in found.items()) == expected


@on_postgres
def test_watchlist_ticker_rows(market) -> None:
    from api.routers.watchlist_helpers import _recent_options_rows
    with market.connect() as conn:
        assert [r["date"] for r in _recent_options_rows(conn, "SPY")] == [PUBLIC_DAY.isoformat()]
        assert [r["put_call_ratio"] for r in _recent_options_rows(conn, "SAME")] == pytest.approx([0.5, 1.9])
        assert [r["put_call_ratio"] for r in _recent_options_rows(conn, "AHEAD")] == pytest.approx([0.6])
        assert _recent_options_rows(conn, "SIX") == [] == _recent_options_rows(conn, "ONLYAHEAD")


@on_postgres
def test_capital_flow_positioning_as_of_a_past_day_reads_no_later_row(market) -> None:
    from analysis.capital_flows import CapitalFlowResearchEngine
    reader = object.__new__(CapitalFlowResearchEngine)
    reader.engine = market
    with market.begin() as conn:
        _add(conn, "SPY", PUBLIC_DAY + timedelta(days=1), 3.0)
    result = {"options_positioning": {}, "metadata": {"sources_pulled": [], "errors": []}}
    reader._pull_options_positioning(result, PUBLIC_DAY, [])
    assert result["metadata"]["errors"] == []
    assert "3.0" not in str(result["options_positioning"]["SPY"])


# ── A cached copy keeps ageing ─────────────────────────────────────────


@pytest.mark.parametrize(("day", "kept"), [
    ("2026-12-24", True), ("2026-12-23", False), ("2026-12-30", False), (None, False)])
def test_a_cached_sector_payload_loses_options_that_aged_out(monkeypatch, day, kept) -> None:
    from api.routers.flows import _without_old_options
    monkeypatch.setattr("store.options_age._utc_today", lambda: date(2026, 12, 29))
    reading = {"pcr": 0.4, "as_of": day}
    actors = [{"ticker": "XOM", "options": reading, "options_signal": "call_heavy"}, {"ticker": "CVX"}]
    listed = {"sectors": {"Energy": {"etf_options": reading, "actors": actors}}}
    detail = {"etf_options": reading, "subsectors": {"Oil": {"weight": 1, "actors": actors}}}
    shown, shown_detail = _without_old_options(listed)["sectors"]["Energy"], _without_old_options(detail)
    expected = reading if kept else None
    assert shown["etf_options"] == shown_detail["etf_options"] == expected
    for group in (shown, shown_detail["subsectors"]["Oil"]):
        assert group["actors"][0]["options"] == expected
        assert group["actors"][0]["options_signal"] == ("call_heavy" if kept else None)
        assert group["actors"][1] == {"ticker": "CVX"}
    assert actors[0]["options"] is reading and listed["sectors"]["Energy"]["etf_options"] is reading


def test_the_stale_sector_answer_goes_through_that_check(monkeypatch) -> None:
    from api.routers import flows
    monkeypatch.setattr(flows, "_ensure_sector_warm_thread", lambda: None)
    monkeypatch.setattr(flows, "_with_provenance", lambda payload, *args: payload)
    old = {"sectors": {"Energy": {"etf_options": {"pcr": 0.4, "as_of": "2026-11-19"}, "actors": []}}}
    monkeypatch.setattr(flows, "_sector_cache", {})
    monkeypatch.setattr(flows, "_sector_stale_cache", {flows._SECTOR_CACHE_KEY: old})
    assert flows.get_sectors("token")["sectors"]["Energy"]["etf_options"] is None
