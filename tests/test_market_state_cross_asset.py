"""market-state/4 cross-asset variables (#1311): the variance risk premium and the stock-bond correlation.

Pure-function checks pin the arithmetic; the record checks reuse the SQLite ``raw_series`` fixture of
``tests/test_market_state.py`` and add TIINGO TLT rows, plus yfinance TLT rows that must never be read.
"""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import text

from intelligence.regime import market_state as M
from tests.test_market_state import AS_OF, BACKFILL, CAL, END, START, YF, _bdays, _ins, _seed
from tests.test_market_state import engine  # noqa: F401  (fixture)

TIINGO = 4


def _days(n: int, start: date = date(2024, 1, 2)) -> list[date]:
    return list(_bdays(start, start + timedelta(days=2 * n)))[:n]


def test_vrp_is_vix_squared_minus_annualized_realized_variance() -> None:
    days = _days(30)
    # Alternating +1% / -1% log returns: every squared return is 1e-4, so realized variance is 252e-4 = 2.52 % ^2.
    logp = np.cumsum([0.0] + [0.01 if i % 2 == 0 else -0.01 for i in range(len(days) - 1)])
    spy = pd.Series(100 * np.exp(logp), index=days)
    vix = pd.Series(20.0, index=days)
    out = M.variance_risk_premium(vix, spy, window=21)
    assert list(out.index) == days[21:]                      # needs 21 returns, i.e. 22 closes
    assert out.to_numpy() == pytest.approx(400.0 - 252.0, abs=1e-9)


def test_vrp_reports_only_dates_both_legs_know() -> None:
    days = _days(40)
    spy = pd.Series(np.linspace(100, 110, len(days)), index=days)
    vix = pd.Series(18.0, index=days[:-3])                   # VIX known one-plus sessions later than SPY
    out = M.variance_risk_premium(vix, spy, window=21)
    assert out.index.max() == days[-4]
    assert M.variance_risk_premium(pd.Series(dtype=float), spy).empty
    assert M.variance_risk_premium(vix, spy.iloc[:21], window=21).empty


def test_stock_bond_correlation_sign_and_alignment() -> None:
    rng = np.random.default_rng(7)
    days = _days(90)
    r = rng.normal(0, 0.01, len(days))
    spy = pd.Series(100 * np.cumprod(1 + r), index=days)
    together = pd.Series(80 * np.cumprod(1 + 0.5 * r), index=days)
    hedge = pd.Series(80 * np.cumprod(1 - 0.5 * r), index=days)
    up = M.stock_bond_correlation(spy, together, window=60)
    down = M.stock_bond_correlation(spy, hedge, window=60)
    assert len(up) == len(days) - 60 and up.to_numpy() == pytest.approx(1.0)
    assert down.to_numpy() == pytest.approx(-1.0, abs=1e-6)
    # A date only one leg has is skipped, and the returns around it span the same interval on both legs.
    gap = together.drop(days[50])
    assert days[50] not in M.stock_bond_correlation(spy, gap, window=60).index
    assert M.stock_bond_correlation(spy, gap, window=60).to_numpy() == pytest.approx(1.0)


def test_stock_bond_correlation_needs_a_full_window_and_finite_values() -> None:
    days = _days(70)
    spy = pd.Series(np.linspace(100, 120, len(days)), index=days)
    assert M.stock_bond_correlation(spy, spy.iloc[:60], window=60).empty
    flat = pd.Series(50.0, index=days)                       # zero variance: no correlation, never NaN or inf
    assert M.stock_bond_correlation(spy, flat, window=60).empty


def _seed_tlt(engine, *, wrong_yfinance: bool = True) -> None:  # noqa: F811
    with engine.begin() as c:
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'TIINGO')"), {"i": TIINGO})
    rows = []
    for i, d in enumerate(_bdays(START, END)):
        # Moves against SPY's fixture path (a sine plus drift), so the correlation is negative.
        rows.append({"s": M.TREASURY_PRICE, "src": TIINGO, "d": d, "ts": BACKFILL,
                     "v": 90.0 * (1 - 0.05 * math.sin(i / 23.0 + 8)) - i * 0.002})
        if wrong_yfinance:
            rows.append({"s": "YF:TLT:adj_close", "src": YF, "d": d, "ts": BACKFILL, "v": 400.0 + (i % 7)})
    _ins(engine, rows)


def test_record_reports_both_variables_from_the_declared_sources(engine) -> None:  # noqa: F811
    _seed(engine)
    _seed_tlt(engine)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    assert st["rule"] == "market-state/6"
    vrp, sb = st["variables"]["variance_risk_premium"], st["variables"]["stock_bond_corr"]
    assert vrp["status"] == "ok" and sb["status"] == "ok"
    assert vrp["group"] == "volatility" and sb["group"] == "cross_asset"
    assert -1.0 <= sb["value"] <= 1.0 and sb["value"] < 0
    assert date.fromisoformat(sb["obs_date"]) < AS_OF and date.fromisoformat(vrp["obs_date"]) < AS_OF
    # Only TIINGO rows were selected; the yfinance rows (a different instrument's prices) were never mixed in.
    lineage = st["source_lineage"]["raw_series"][M.TREASURY_PRICE]
    assert lineage["source_filter"] == "TIINGO" and lineage["source_names"] == ["TIINGO"]
    assert lineage["latest_observation"]["value"] < 200        # a TIINGO TLT close, not a 400+ yfinance row


def test_a_tlt_close_pulled_after_as_of_never_changes_the_record(engine) -> None:  # noqa: F811
    _seed(engine)
    _seed_tlt(engine, wrong_yfinance=False)
    before = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    late = datetime(2026, 4, 1, 12, 0)
    _ins(engine, [{"s": M.TREASURY_PRICE, "src": TIINGO, "d": AS_OF - timedelta(days=1), "ts": late, "v": 1.0},
                  {"s": M.TREASURY_PRICE, "src": TIINGO, "d": AS_OF, "ts": late, "v": 999.0}])
    after = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    assert json.dumps(before, sort_keys=True) == json.dumps(after, sort_keys=True)


def test_breadth_is_listed_pending_and_max_age_covers_the_new_variables() -> None:
    assert "breadth" in M.PENDING and "breadth" not in M.VAR_NAMES
    assert M.MAX_AGE["variance_risk_premium"].unit == "sessions"
    assert M.MAX_AGE["stock_bond_corr"].limit == 2
    assert M.SOURCES[M.TREASURY_PRICE] == "TIINGO" and M.TREASURY_PRICE in M.LAGS
