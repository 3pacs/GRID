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


def _publish(monkeypatch: pytest.MonkeyPatch, panel: pd.DataFrame, now: datetime) -> list[dict[str, Any]]:
    """publish_all_alpha_signals with the real factor code on ``panel``; regime signals stubbed out."""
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
    engine = _Engine()
    signal_adapter.publish_all_alpha_signals(engine, as_of_date=now.date(), now=now)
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
