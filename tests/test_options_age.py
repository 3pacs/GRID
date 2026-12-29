"""One age limit for every reader that serves "the latest" options row as current.

The seeded SPY history is the production shape: a Cboe day everyone may read, then a
Schwab day hidden from all of these readers. At the limit the public day still answers.
One day later it is no answer at all, and the hidden day neither shows nor stands in.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from store.options_age import OPTIONS_MAX_AGE_DAYS, options_floor
from tests.test_options_column_reads import PUBLIC_DAY, db  # noqa: F401 (fixture: SQLite and PostgreSQL)


def test_floor_counts_calendar_days_from_the_given_day_or_utc_today(monkeypatch) -> None:
    assert options_floor(date(2026, 12, 29)) == date(2026, 12, 24)
    assert options_floor(datetime(2026, 12, 29, 23, tzinfo=timezone.utc)) == date(2026, 12, 24)
    monkeypatch.setattr("store.options_age._utc_today", lambda: date(2027, 1, 4))
    assert options_floor() == date(2026, 12, 30)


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


READERS = [_crowdedness, _credit_vol, _implied_probability, _published_entry, _ticket_signal,
           _valuation_sentiment, _surface_spot, _scored_price, _earnings_price, _forensics_task, _chat]


@pytest.mark.parametrize("read", READERS, ids=lambda f: f.__name__.strip("_"))
def test_reader_answers_at_the_limit_and_not_one_day_later(db, monkeypatch, read) -> None:  # noqa: F811
    monkeypatch.setattr("analysis.vol_surface.feature_ids", lambda *args: [])
    monkeypatch.setattr("intelligence.trust_scorer._fetch_yfinance_price", lambda *args: None)
    monkeypatch.setattr("api.routers.chat._get_db_engine", lambda: db)
    for age, answers in ((OPTIONS_MAX_AGE_DAYS, True), (OPTIONS_MAX_AGE_DAYS + 1, False)):
        today = PUBLIC_DAY + timedelta(days=age)
        monkeypatch.setattr("store.options_age._utc_today", lambda day=today: day)
        assert (read(db, today) is not None) is answers, (read.__name__, age)


def test_a_day_that_was_priced_still_scores_from_its_own_row(db, monkeypatch) -> None:  # noqa: F811
    """The limit counts back from the day being priced, not from today."""
    monkeypatch.setattr("store.options_age._utc_today", lambda: PUBLIC_DAY + timedelta(days=300))
    assert _scored_price(db, PUBLIC_DAY + timedelta(days=1)) == 600.0
    assert _earnings_price(db, PUBLIC_DAY + timedelta(days=1)) == 600.0


@pytest.mark.parametrize(("age", "shown"), [(OPTIONS_MAX_AGE_DAYS, ["SPY"]), (OPTIONS_MAX_AGE_DAYS + 1, [])])
def test_capital_flow_positioning_drops_an_old_day(db, age, shown) -> None:  # noqa: F811
    if db.dialect.name != "postgresql":
        pytest.skip("LATEST_DAILY_SIGNALS is PostgreSQL only (LATERAL)")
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
