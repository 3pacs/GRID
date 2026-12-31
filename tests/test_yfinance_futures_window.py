"""Yahoo's empty short futures windows, and the pause after a partly refused run.

Yahoo and the database are in-memory stand-ins; nothing here goes online.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pandas as pd
import pytest

from ingestion import smart_scheduler as ss
from ingestion import yfinance_pull as yfp
from tests.test_yfinance_daily_finality import MemoryDB

NOW = datetime(2026, 12, 31, 20, 2, tzinfo=timezone.utc)
START = "2026-12-28"
SESSIONS = [date(2026, 12, d) for d in (23, 24, 28, 29, 30)]


@pytest.fixture
def yahoo(monkeypatch):
    """Yahoo as measured on 2026-12-31: futures are empty from Dec 25 or later."""
    calls: list[tuple[str, str]] = []
    state = {"futures_from": date(2026, 12, 24)}

    def download(ticker, *, auto_adjust, start, interval, **_):
        assert auto_adjust is False
        calls.append((ticker, start))
        first = date.fromisoformat(start)
        if ticker.endswith("=F") and first > state["futures_from"]:
            return pd.DataFrame()
        days = [d for d in SESSIONS if d >= first]
        columns = pd.MultiIndex.from_product([["Close"], [ticker]])
        return pd.DataFrame([[70.0 + d.day] for d in days], index=pd.DatetimeIndex(days), columns=columns)

    monkeypatch.setattr(yfp.yf, "download", download)
    monkeypatch.setattr(yfp, "_utc_now", lambda: NOW)
    return calls, state


def _pull(ticker="CL=F", start=START, **kw):
    db = MemoryDB()
    db.now = NOW
    return yfp.YFinancePuller(db).pull_ticker(ticker, start_date=start, **kw), db


def test_an_empty_futures_window_is_asked_again_from_further_back(yahoo):
    calls, _ = yahoo
    result, db = _pull()
    assert calls == [("CL=F", START), ("CL=F", "2026-12-01")]
    assert result["outcome"] == "inserted" and result["status"] == "SUCCESS"
    # Only the days first asked for: Dec 23 and 24 came back too.
    assert sorted(r["od"] for r in db.rows) == [date(2026, 12, d) for d in (28, 29, 30)]


@pytest.mark.parametrize(("ticker", "start", "interval"), [
    ("SPY", "2027-01-02", "1d"),      # not a future
    ("CL=F", START, "1wk"),           # not daily
    ("CL=F", "2026-11-01", "1d"),     # already starts further back
])
def test_other_empty_answers_are_not_asked_again(yahoo, ticker, start, interval):
    calls, state = yahoo
    state["futures_from"] = date(2020, 1, 1)
    result, db = _pull(ticker, start, interval=interval)
    assert len(calls) == 1
    assert result["outcome"] == "no_data" and not db.rows


def test_a_future_that_answers_is_asked_once(yahoo):
    calls, state = yahoo
    state["futures_from"] = date(2026, 12, 31)
    result, _ = _pull()
    assert len(calls) == 1 and result["outcome"] == "inserted"


def test_still_empty_or_only_older_days_stays_no_data(yahoo):
    calls, state = yahoo
    result, db = _pull(start="2026-12-31")  # the wider answer has nothing from Dec 31
    assert len(calls) == 2 and result["outcome"] == "no_data" and not db.rows
    state["futures_from"] = date(2020, 1, 1)
    result, db = _pull()
    assert result["outcome"] == "no_data" and result["status"] == "PARTIAL" and not db.rows


@pytest.mark.parametrize(("ticker", "asked"), [("CL=F", 2), ("SPY", 1)])
def test_no_answer_at_all_is_no_data_not_an_error(monkeypatch, ticker, asked):
    calls = []
    monkeypatch.setattr(yfp.yf, "download", lambda *a, **k: calls.append(a))
    monkeypatch.setattr(yfp, "_utc_now", lambda: NOW)
    result, db = _pull(ticker)
    assert len(calls) == asked
    assert result["outcome"] == "no_data" and result["status"] == "PARTIAL" and not db.rows


def test_a_wider_answer_never_passes_the_requested_end(yahoo):
    calls, _ = yahoo
    result, db = _pull(end_date="2026-12-30")  # exclusive; Yahoo returns Dec 30 anyway
    assert len(calls) == 2 and result["outcome"] == "inserted"
    assert sorted(r["od"] for r in db.rows) == [date(2026, 12, 28), date(2026, 12, 29)]


def test_another_instrument_in_the_second_answer_is_refused(yahoo, monkeypatch):
    honest = yfp.yf.download

    def download(ticker, **kw):
        frame = honest(ticker, **kw)
        return frame if frame.empty else frame.rename(columns={ticker: "GC=F"})

    monkeypatch.setattr(yfp.yf, "download", download)
    result, db = _pull()
    assert result["outcome"] == "error" and not db.rows


def _pause(name, fails, *, partial):
    sched = ss.SmartScheduler.__new__(ss.SmartScheduler)
    sched._state = {}
    for _ in range(fails):
        sched._record_result(name, False, "x", partial=partial)
    state = sched._state[name]
    return round((state["cooldown_until"] - state["last_attempt"]) / timedelta(minutes=1))


def test_a_partial_yahoo_run_never_waits_longer_than_its_cadence():
    assert _pause("yfinance", 1, partial=True) == 30
    assert _pause("yfinance", 6, partial=True) == 240  # was 960 on 2026-12-31


def test_failures_and_other_jobs_keep_the_full_backoff():
    assert _pause("yfinance", 6, partial=False) == 960
    assert _pause("fred", 6, partial=True) == 960
    assert _pause("options", 6, partial=True) == 30


@pytest.mark.parametrize(("latest", "minutes"), [("PARTIAL", 240), ("FAILED", 960)])
def test_the_pause_is_the_same_after_a_restart(monkeypatch, latest, minutes):
    from sqlalchemy import text

    from tests.test_smart_scheduler_restart_state import _add_catalog, _engine

    entry = next(p for p in ss.PULLER_REGISTRY if p["name"] == "yfinance")
    monkeypatch.setattr(ss, "PULLER_REGISTRY", [entry])
    monkeypatch.setattr(ss.SmartScheduler, "_warn_registry_divergence", lambda _self: None)
    engine = _engine()
    now = datetime.now(timezone.utc)
    _add_catalog(engine, 2, "yfinance", now - timedelta(hours=40))
    with engine.begin() as conn:
        for i in range(6):
            conn.execute(
                text("INSERT INTO pull_log (puller_name, started_at, completed_at, status) VALUES (:n, :t, :t, :s)"),
                {"n": ss.SMART_PULL_LOG_PREFIX + "yfinance", "t": (now - timedelta(hours=i)).isoformat(),
                 "s": latest if i == 0 else "PARTIAL"},
            )
    state = ss.SmartScheduler(engine)._state["yfinance"]
    assert state["consecutive_fails"] == 6
    assert state["cooldown_until"] - state["last_attempt"] == timedelta(minutes=minutes)
