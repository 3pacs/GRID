"""Equity factor signals on completed XNYS sessions (alpha_research/data/session_panels.py).

The defect, measured on production 2026-12-01: ``dual_horizon_equity`` and
``vol_regime_equity`` ranked the last row of a panel that mixes equities with
24/7 crypto. On a Monday, after a holiday and before the day's close that row
is a crypto print or a partial value, so every equity was blank and the
registry held directional rows for the 20 crypto tickers alone (11-23 and
11-27..12-01). SPY was blank on every in-progress row (its close is written
from the receipt only). These tests reproduce each case on a synthetic mixed
panel and show stock rows now carry a direction.

Offline: synthetic prices, a recording engine, no database.
"""

from __future__ import annotations

import json
import sys
import time
import types
from datetime import date, datetime, timedelta, timezone
from typing import Any

import numpy as np
import pandas as pd
import pytest

from alpha_research.adapters import signal_adapter
from alpha_research.data import session_panels as sp
from alpha_research.signals.quanta_alpha import dual_horizon_equity, vol_regime_adaptive_equity
from ingestion.market_calendar import is_market_open

STOCKS = ["SPY", "QQQ", "IWM", "DIA", "AAPL", "MSFT", "NVDA", "AMZN", "META", "GOOGL",
          "JPM", "XOM", "KO", "PG", "TSLA"]
CRYPTO = ["BTC_USD", "ETH_USD", "SOL_USD", "DOGE_USD", "XRP_USD", "ADA_USD"]

# Decision instants (UTC). 17:00 New York = 22:00Z in November/December.
MONDAY_BEFORE_CLOSE = datetime(2026, 11, 30, 15, 0, tzinfo=timezone.utc)       # Mon 11-30
DAY_AFTER_THANKSGIVING = datetime(2026, 11, 27, 15, 0, tzinfo=timezone.utc)    # Fri 11-27, 11-26 closed
TUESDAY_BEFORE_CLOSE = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)       # Tue 12-01, partial rows
TUESDAY_AFTER_CLOSE = datetime(2026, 12, 1, 22, 30, tzinfo=timezone.utc)       # Tue 12-01, SPY late


def _panel(through: date, *, partial_today: bool = False, spy_late: bool = False) -> pd.DataFrame:
    """Stocks print on XNYS sessions only, crypto every calendar day, as ``build_price_panel`` returns them.

    ``partial_today``: the ``through`` session carries partial (intraday) values for
    every stock but SPY. ``spy_late``: the ``through`` session is complete for every
    stock but SPY, whose receipted close has not landed.
    """
    days = pd.date_range(through - timedelta(days=120), through, freq="D")
    rng = np.random.default_rng(20261201)
    data: dict[str, list[float]] = {}
    for i, ticker in enumerate(STOCKS + CRYPTO):
        level = 100.0 + i
        drift = (i % 7 - 3) * 0.002
        values: list[float] = []
        for day in days:
            level *= 1.0 + drift + rng.normal(0.0, 0.01)
            trades = ticker in CRYPTO or is_market_open(day.date())
            values.append(level if trades else np.nan)
        data[ticker] = values
    panel = pd.DataFrame(data, index=pd.DatetimeIndex(days, name="obs_date"))
    last = pd.Timestamp(through)
    if partial_today or spy_late:
        panel.loc[last, "SPY"] = np.nan
    return panel


# ── The defect, reproduced on the old path ───────────────────────────


@pytest.mark.parametrize("through", [date(2026, 11, 30), date(2026, 11, 27), date(2026, 11, 28)])
def test_the_old_last_row_rank_blanks_every_stock(through: date) -> None:
    """Monday (last row Monday, previous row Sunday), the day after Thanksgiving, a Saturday row."""
    old = dual_horizon_equity(_panel(through)).iloc[-1].dropna()
    assert set(old.index) <= set(CRYPTO)


# ── The calendar views ───────────────────────────────────────────────


def test_split_puts_off_calendar_printers_in_the_continuous_universe() -> None:
    panel = _panel(date(2026, 11, 30))
    panel.loc[pd.Timestamp("2026-11-29"), "KO"] = 60.0          # one stray Sunday print stays equity
    equities, continuous = sp.split_by_trading_calendar(panel)
    assert list(equities.columns) == STOCKS
    assert list(continuous.columns) == CRYPTO
    assert sp.split_by_trading_calendar(pd.DataFrame())[0].empty


@pytest.mark.parametrize(("now", "newest"), [
    (MONDAY_BEFORE_CLOSE, date(2026, 11, 27)),     # Friday's half-day session
    (DAY_AFTER_THANKSGIVING, date(2026, 11, 25)),  # Wednesday, before the holiday
    (TUESDAY_BEFORE_CLOSE, date(2026, 11, 30)),    # today's partial row is not a session yet
    (TUESDAY_AFTER_CLOSE, date(2026, 12, 1)),
])
def test_completed_sessions_end_at_the_newest_closed_session(now: datetime, newest: date) -> None:
    panel = _panel(now.date(), partial_today=True)
    sessions = sp.completed_equity_sessions(panel, now)
    assert sessions.index[-1].date() == newest
    assert all(is_market_open(stamp.date()) for stamp in sessions.index)


def test_completed_utc_days_drop_today() -> None:
    panel = _panel(date(2026, 12, 1))
    assert sp.completed_utc_days(panel, TUESDAY_BEFORE_CLOSE).index[-1].date() == date(2026, 11, 30)


def test_naive_clocks_are_refused() -> None:
    with pytest.raises(ValueError):
        sp.completed_equity_sessions(_panel(date(2026, 11, 30)), datetime(2026, 11, 30, 15, 0))
    with pytest.raises(ValueError):
        sp.completed_utc_days(_panel(date(2026, 11, 30)), datetime(2026, 11, 30, 15, 0))


@pytest.mark.parametrize("now", [MONDAY_BEFORE_CLOSE, DAY_AFTER_THANKSGIVING, TUESDAY_BEFORE_CLOSE])
@pytest.mark.parametrize("signal", [dual_horizon_equity, vol_regime_adaptive_equity])
def test_every_stock_is_ranked_on_its_last_completed_session(now: datetime, signal: Any) -> None:
    panel = _panel(now.date(), partial_today=True)
    equities, _ = sp.split_by_trading_calendar(panel)
    values, dates = sp.latest_cross_section(signal(sp.completed_equity_sessions(equities, now)))
    assert set(values.index) == set(STOCKS)
    assert set(dates) == {sp.completed_equity_sessions(equities, now).index[-1].date()}


def test_a_late_close_is_ranked_from_its_own_previous_session() -> None:
    """After 17:00 New York every stock has 12-01 but SPY, whose receipted close lands later."""
    panel = _panel(date(2026, 12, 1), spy_late=True)
    equities, _ = sp.split_by_trading_calendar(panel)
    values, dates = sp.latest_cross_section(
        dual_horizon_equity(sp.completed_equity_sessions(equities, TUESDAY_AFTER_CLOSE)))
    assert set(values.index) == set(STOCKS)
    assert dates["SPY"] == date(2026, 11, 30)
    assert {dates[t] for t in STOCKS if t != "SPY"} == {date(2026, 12, 1)}
    # The old behaviour (last row only) drops it.
    assert "SPY" not in sp.latest_cross_section(
        dual_horizon_equity(sp.completed_equity_sessions(equities, TUESDAY_AFTER_CLOSE)), max_lag_rows=0)[0]


# ── Sessions with no rows at all (Codex hold 6138555509) ─────────────

MONDAY_AFTER_CLOSE = datetime(2026, 11, 30, 22, 30, tzinfo=timezone.utc)        # Mon 11-30


def _without(panel: pd.DataFrame, *days: str) -> pd.DataFrame:
    """``panel`` with these dates' rows removed: absent from the input, not present as NaN."""
    return panel.drop(index=[pd.Timestamp(d) for d in days])


def test_an_absent_interior_session_is_a_gap_not_a_bridged_return() -> None:
    """SPY 680 on 11-25, no row at all for the 11-27 session, 700 on 11-30."""
    panel = pd.DataFrame(
        {"SPY": [670.0, 680.0, 700.0]},
        index=pd.DatetimeIndex(pd.to_datetime(["2026-11-24", "2026-11-25", "2026-11-30"]), name="obs_date"),
    )
    sessions = sp.completed_equity_sessions(panel, MONDAY_AFTER_CLOSE)
    assert [d.date() for d in sessions.index] == [
        date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 27), date(2026, 11, 30)]
    assert sessions.index.name == "obs_date"
    assert sessions.loc["2026-11-27"].isna().all()
    returns = sessions.pct_change(fill_method=None)["SPY"]
    assert np.isnan(returns.loc["2026-11-30"])                    # not 700 / 680 - 1 = +2.94 %
    assert returns.loc["2026-11-25"] == pytest.approx(680.0 / 670.0 - 1.0)


def test_absent_terminal_sessions_enforce_the_one_session_lag() -> None:
    """Neither 11-27 nor 11-30 has a row: 11-25 is two sessions old at 11-30's close, so nothing is ranked."""
    panel = pd.DataFrame(
        {"SPY": [670.0, 680.0]},
        index=pd.DatetimeIndex(pd.to_datetime(["2026-11-24", "2026-11-25"]), name="obs_date"),
    )
    sessions = sp.completed_equity_sessions(panel, MONDAY_AFTER_CLOSE)
    assert sessions.index[-1].date() == date(2026, 11, 30)
    assert sessions.loc[["2026-11-27", "2026-11-30"]].isna().all().all()
    values, _ = sp.latest_cross_section(sessions)
    assert values.empty


def test_absent_sessions_in_a_full_panel() -> None:
    """The mixed panel and the real factor, 11-27 absent: the 11-30 return spans the gap, so 11-30 ranks no stock; 12-01 does."""
    panel = _without(_panel(date(2026, 12, 1)), "2026-11-27")
    equities, _ = sp.split_by_trading_calendar(panel)

    at_monday = sp.completed_equity_sessions(equities.loc[:"2026-11-30"], MONDAY_AFTER_CLOSE)
    assert pd.Timestamp("2026-11-27") in at_monday.index
    assert at_monday.pct_change(fill_method=None).loc[["2026-11-27", "2026-11-30"]].isna().all().all()
    assert sp.latest_cross_section(dual_horizon_equity(at_monday))[0].empty

    values, dates = sp.latest_cross_section(
        dual_horizon_equity(sp.completed_equity_sessions(equities, TUESDAY_AFTER_CLOSE)))
    assert set(values.index) == set(STOCKS)
    assert set(dates) == {date(2026, 12, 1)}

    panel = _without(_panel(date(2026, 11, 30)), "2026-11-27", "2026-11-30")
    equities, _ = sp.split_by_trading_calendar(panel)
    sessions = sp.completed_equity_sessions(equities, MONDAY_AFTER_CLOSE)
    assert sessions.index[-1].date() == date(2026, 11, 30)
    assert sp.latest_cross_section(dual_horizon_equity(sessions))[0].empty


def test_the_spine_starts_at_start_and_is_the_calendar() -> None:
    spine = sp.completed_session_spine(date(2026, 11, 20), MONDAY_BEFORE_CLOSE)
    assert [d.date() for d in spine] == [
        date(2026, 11, 20), date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 27)]
    panel = _panel(date(2026, 11, 30)).loc["2026-11-24":]
    sessions = sp.completed_equity_sessions(panel, MONDAY_BEFORE_CLOSE, start=date(2026, 11, 20))
    assert sessions.index[0].date() == date(2026, 11, 20)
    assert sessions.loc[["2026-11-20", "2026-11-23"]].isna().all().all()
    with pytest.raises(ValueError):
        sp.completed_session_spine(date(2026, 11, 20), datetime(2026, 11, 30, 15, 0))


# ── Published rows ───────────────────────────────────────────────────


class _Conn:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> Any:
        if "INSERT INTO signal_registry" in str(getattr(stmt, "text", stmt)):
            self.rows.append(dict(params or {}))
        return types.SimpleNamespace(rowcount=1)


class _Engine:
    def __init__(self) -> None:
        self.conn = _Conn()

    def begin(self) -> Any:
        conn = self.conn

        class _Ctx:
            def __enter__(self) -> _Conn:
                return conn

            def __exit__(self, *exc: Any) -> bool:
                return False

        return _Ctx()


def _publish(monkeypatch: pytest.MonkeyPatch, panel: pd.DataFrame, now: datetime,
             as_of_date: date | None = None) -> list[dict[str, Any]]:
    """publish_all_alpha_signals with the real factor code on ``panel``, the wall clock at ``now``.

    Without ``as_of_date`` this is the live Hermes call. Regime signals are stubbed out.
    """
    for name, attrs in (
        ("alpha_research.data.panel_builder", {"build_price_panel": lambda *a, **k: panel}),
        ("alpha_research.signals.exposure_scaler",
         {"compute_vix_exposure_scalar": lambda *a, **k: {"regime_hint": "unknown"}}),
        ("alpha_research.signals.credit_cycle", {"compute_credit_cycle": lambda *a, **k: {"confidence": 0}}),
    ):
        module = types.ModuleType(name)
        for key, value in attrs.items():
            setattr(module, key, value)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(signal_adapter, "_utc_now", lambda: now)
    engine = _Engine()
    signal_adapter.publish_all_alpha_signals(engine, as_of_date=as_of_date)
    return engine.conn.rows


@pytest.mark.parametrize("now", [MONDAY_BEFORE_CLOSE, DAY_AFTER_THANKSGIVING, TUESDAY_BEFORE_CLOSE,
                                 TUESDAY_AFTER_CLOSE])
def test_stock_rows_are_published_with_a_direction_on_every_kind_of_day(monkeypatch, now) -> None:
    rows = _publish(monkeypatch, _panel(now.date(), partial_today=now.hour < 22,
                                        spy_late=now.hour >= 22), now)
    for source in ("alpha_research:dual_horizon_equity", "alpha_research:vol_regime_equity"):
        stock_rows = {r["ticker"]: r for r in rows if r["source_module"] == source and r["ticker"] in STOCKS}
        assert set(stock_rows) == set(STOCKS)                     # SPY and QQQ included
        directions = {r["direction"] for r in stock_rows.values()}
        assert {"bullish", "bearish"} <= directions               # top and bottom 20% of 15 stocks
        meta = {t: json.loads(r["metadata"]) for t, r in stock_rows.items()}
        assert {m["universe"] for m in meta.values()} == {signal_adapter.EQUITY_SESSIONS_UNIVERSE}
        assert all(is_market_open(date.fromisoformat(m["session_date"])) for m in meta.values())
        crypto_rows = [r for r in rows if r["source_module"] == source and r["ticker"] in CRYPTO]
        assert {json.loads(r["metadata"])["universe"] for r in crypto_rows} == {
            signal_adapter.CONTINUOUS_DAYS_UNIVERSE}


def test_crypto_ranks_only_against_crypto(monkeypatch) -> None:
    rows = _publish(monkeypatch, _panel(date(2026, 11, 30)), MONDAY_BEFORE_CLOSE)
    crypto = [r for r in rows if r["source_module"] == "alpha_research:dual_horizon_equity"
              and r["ticker"] in CRYPTO]
    ranks = sorted(json.loads(r["metadata"])["rank"] for r in crypto)
    assert len(ranks) == len(CRYPTO)
    # Percentile ranks over six instruments: 1/6 .. 6/6, whatever the stocks did.
    assert ranks == pytest.approx([(i + 1) / len(CRYPTO) for i in range(len(CRYPTO))])
    assert {json.loads(r["metadata"])["session_date"] for r in crypto} == {"2026-11-29"}


def test_publishing_an_absent_terminal_session_ranks_no_stock(monkeypatch) -> None:
    """End to end: no rows for 11-27 or 11-30, decided after 11-30's close; crypto is unaffected."""
    panel = _without(_panel(date(2026, 11, 30)), "2026-11-27", "2026-11-30")
    rows = _publish(monkeypatch, panel, MONDAY_AFTER_CLOSE)
    assert not [r for r in rows if r["ticker"] in STOCKS]
    assert {r["ticker"] for r in rows if r["source_module"] == "alpha_research:dual_horizon_equity"} == set(CRYPTO)


# ── The decision date pins the point-in-time read (Codex hold 6138555509) ──


class _RegistryConn:
    def __init__(self, names: dict[int, str]) -> None:
        self.names = names

    def __enter__(self) -> "_RegistryConn":
        return self

    def __exit__(self, *exc: Any) -> bool:
        return False

    def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> Any:
        assert "FROM feature_registry" in str(getattr(stmt, "text", stmt))
        rows = list(self.names.items())
        return types.SimpleNamespace(fetchall=lambda: rows)


#: A wall clock well after every decision date below.
LATER_WALL_CLOCK = datetime(2026, 12, 10, 15, 0, tzinfo=timezone.utc)


def _pit_publish(monkeypatch: pytest.MonkeyPatch, rows: pd.DataFrame, names: dict[int, str],
                 as_of_date: date, wall_clock: datetime = LATER_WALL_CLOCK) -> list[dict[str, Any]]:
    """publish_all_alpha_signals for a decision date, through the real ``build_price_panel`` over an in-memory PIT store."""
    from alpha_research.data import panel_builder
    from store.pit import PITWindowCache

    cache = PITWindowCache(rows, feature_ids=list(names), start_date=date(2026, 1, 1),
                           end_date=date(2026, 12, 31), max_as_of=date(2100, 1, 1))
    monkeypatch.setattr(panel_builder, "PITStore", lambda _engine: cache)
    monkeypatch.setattr(panel_builder, "_read_recorded_splits", lambda *a, **k: [])
    for name, attrs in (
        ("alpha_research.signals.exposure_scaler",
         {"compute_vix_exposure_scalar": lambda *a, **k: {"regime_hint": "unknown"}}),
        ("alpha_research.signals.credit_cycle", {"compute_credit_cycle": lambda *a, **k: {"confidence": 0}}),
    ):
        module = types.ModuleType(name)
        for key, value in attrs.items():
            setattr(module, key, value)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(signal_adapter, "_utc_now", lambda: wall_clock)
    engine = _Engine()
    engine.connect = lambda: _RegistryConn(names)  # type: ignore[attr-defined]
    signal_adapter.publish_all_alpha_signals(engine, as_of_date=as_of_date)
    return engine.conn.rows


def _vintaged_rows(spy_close_vintage: date) -> tuple[pd.DataFrame, dict[int, str]]:
    """Stock closes through 12-01, each resolved on its own day, but SPY's 12-01 close on ``spy_close_vintage``."""
    panel = _panel(date(2026, 12, 1))[STOCKS]
    names = {i + 1: f"{t.lower()}_full" for i, t in enumerate(STOCKS)}
    ids = {t: i + 1 for i, t in enumerate(STOCKS)}
    records = []
    for stamp, row in panel.iterrows():
        for ticker, value in row.dropna().items():
            day = stamp.date()
            vintage = spy_close_vintage if (ticker == "SPY" and day == date(2026, 12, 1)) else day
            records.append({"feature_id": ids[ticker], "obs_date": day, "value": float(value),
                            "release_date": day, "vintage_date": vintage, "retracted_at": None})
    return pd.DataFrame(records), names


def _session_dates(rows: list[dict[str, Any]]) -> dict[str, str]:
    return {r["ticker"]: json.loads(r["metadata"])["session_date"] for r in rows
            if r["source_module"] == "alpha_research:dual_horizon_equity"}


def test_a_close_whose_vintage_arrived_after_the_decision_is_refused(monkeypatch) -> None:
    """SPY's 12-01 close was resolved on 12-02. A 12-01 decision does not read it."""
    rows, names = _vintaged_rows(spy_close_vintage=date(2026, 12, 2))
    decided = _session_dates(_pit_publish(monkeypatch, rows, names, as_of_date=date(2026, 12, 1)))
    assert set(decided) == set(STOCKS)
    assert decided["SPY"] == "2026-11-30"                       # its own previous session
    assert {decided[t] for t in STOCKS if t != "SPY"} == {"2026-12-01"}

    # A day later the vintage exists and SPY is ranked on 12-01.
    later = _session_dates(_pit_publish(monkeypatch, rows, names, as_of_date=date(2026, 12, 2)))
    assert later["SPY"] == "2026-12-01"


# ── The contract is a decision date (Codex hold 6165914496) ──────────


def test_the_decision_is_a_date_and_its_vintages_are_the_whole_utc_day(monkeypatch) -> None:
    """A vintage dated 12-01 is read by a 12-01 decision, whatever hour it landed, and the wall clock does not change a past decision."""
    rows, names = _vintaged_rows(spy_close_vintage=date(2026, 12, 1))
    decided = _session_dates(_pit_publish(monkeypatch, rows, names, as_of_date=date(2026, 12, 1)))
    assert set(decided.values()) == {"2026-12-01"}
    for wall_clock in (datetime(2026, 12, 2, 0, 0, tzinfo=timezone.utc),
                       datetime(2027, 3, 1, 12, 0, tzinfo=timezone.utc)):
        assert _session_dates(_pit_publish(monkeypatch, rows, names, as_of_date=date(2026, 12, 1),
                                           wall_clock=wall_clock)) == decided


def test_there_is_no_intraday_decision_instant() -> None:
    """``now`` is not an argument: an intraday point-in-time read would need timestamped receipts."""
    with pytest.raises(TypeError):
        signal_adapter.publish_all_alpha_signals(_Engine(), as_of_date=date(2026, 12, 1),  # type: ignore[call-arg]
                                                 now=TUESDAY_AFTER_CLOSE)


def test_the_decision_date_rules(monkeypatch) -> None:
    clock = signal_adapter._decision_clock
    end_of_day = datetime(2026, 12, 1, 23, 59, 59, 999999, tzinfo=timezone.utc)

    monkeypatch.setattr(signal_adapter, "_utc_now", lambda: LATER_WALL_CLOCK)
    assert clock(date(2026, 12, 1)) == (date(2026, 12, 1), end_of_day)       # a past date: its whole UTC day
    assert clock(None) == (date(2026, 12, 10), LATER_WALL_CLOCK)             # live: today, the wall clock

    # Today's date, mid-session: sessions are complete only up to the wall clock.
    monkeypatch.setattr(signal_adapter, "_utc_now", lambda: TUESDAY_BEFORE_CLOSE)
    assert clock(date(2026, 12, 1)) == (date(2026, 12, 1), TUESDAY_BEFORE_CLOSE)
    with pytest.raises(ValueError, match="after today's UTC date"):
        clock(date(2026, 12, 2))


def test_todays_date_does_not_read_the_session_in_progress(monkeypatch) -> None:
    """Deciding 12-01 at 10:00 New York: the 12-01 row is partial, so stocks rank on 11-30, as the live call does."""
    panel = _panel(date(2026, 12, 1), partial_today=True)
    for as_of_date in (date(2026, 12, 1), None):
        rows = _publish(monkeypatch, panel, TUESDAY_BEFORE_CLOSE, as_of_date=as_of_date)
        dates = {json.loads(r["metadata"])["session_date"] for r in rows
                 if r["source_module"] == "alpha_research:dual_horizon_equity" and r["ticker"] in STOCKS}
        assert dates == {"2026-11-30"}


# ── The live date is the UTC date of the same instant (Codex hold 6166289440) ──


@pytest.fixture
def host_tz(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Set the host's local time zone (``TZ`` + ``time.tzset``) for one test, then restore it."""
    def set_tz(name: str) -> None:
        monkeypatch.setenv("TZ", name)
        time.tzset()

    yield set_tz
    monkeypatch.undo()
    time.tzset()


@pytest.mark.parametrize("host", ["America/Los_Angeles", "Asia/Tokyo", "UTC"])
@pytest.mark.parametrize("instant", [
    datetime(2026, 12, 3, 0, 30, tzinfo=timezone.utc),    # Los Angeles still on 12-02
    datetime(2026, 12, 2, 23, 30, tzinfo=timezone.utc),   # Tokyo already on 12-03
])
def test_the_live_date_is_the_utc_date_on_any_host(monkeypatch, host_tz, host: str, instant: datetime) -> None:
    """Implicit (live) and explicit decisions agree at the UTC midnight rollover, whatever the host's zone."""
    host_tz(host)
    monkeypatch.setattr(signal_adapter, "_utc_now", lambda: instant)
    utc_day = instant.date()

    assert signal_adapter._decision_clock(None) == (utc_day, instant)
    assert signal_adapter._decision_clock(utc_day) == (utc_day, instant)        # accepted, same instant
    with pytest.raises(ValueError, match="after today's UTC date"):
        signal_adapter._decision_clock(utc_day + timedelta(days=1))

    reads: list[date] = []
    module = types.ModuleType("alpha_research.data.panel_builder")
    module.build_price_panel = lambda *a, **k: reads.append(k["as_of_date"]) or pd.DataFrame()  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "alpha_research.data.panel_builder", module)
    for name, attrs in (
        ("alpha_research.signals.exposure_scaler",
         {"compute_vix_exposure_scalar": lambda *a, **k: {"regime_hint": "unknown"}}),
        ("alpha_research.signals.credit_cycle", {"compute_credit_cycle": lambda *a, **k: {"confidence": 0}}),
    ):
        stub = types.ModuleType(name)
        for key, value in attrs.items():
            setattr(stub, key, value)
        monkeypatch.setitem(sys.modules, name, stub)
    signal_adapter.publish_all_alpha_signals(_Engine())
    signal_adapter.publish_all_alpha_signals(_Engine(), as_of_date=utc_day)
    assert reads == [utc_day, utc_day]                                            # one PIT vintage day
