"""The ETF-flow writer covers IBIT, GBTC and FBTC (slice F, PR 3; owner decision Q5).

``analysis/money_flow_engine/layer_crypto.py`` reads ``ETF_FLOW:{IBIT,GBTC,FBTC}:5d``
for its BTC ETF node, and nothing wrote them, so the node always read 0. The
three tickers are now in ``ETF_FLOW_TICKERS`` and go through the writer's
existing arithmetic unchanged: Close x Volume of ``auto_adjust=True`` bars,
5- and 20-row sums, and the 5-row change of the 5-row sum.

The real writer runs here against a fake yfinance and a New York date the test
sets (network and clock replaced only). Every ticker gets the same price frame,
so each new ticker's rows must equal SPY's, and both must equal the arithmetic
computed independently below.
"""

from __future__ import annotations

import sys
import types
from datetime import date, timedelta

import pandas as pd
import pytest
from sqlalchemy import text

from ingestion.altdata import institutional_flows as inst
from normalization.entity_map import NEW_MAPPINGS_V2, SEED_MAPPINGS
from tests import thirteenf_holdings_support as s

TODAY = date(2026, 11, 20)              # a Friday; that session is still trading
NEW = ("IBIT", "GBTC", "FBTC")
ORIGINAL = ("SPY", "QQQ", "IWM", "TLT", "HYG", "GLD", "EEM", "XLK", "XLF", "XLE", "XLV")
SUFFIXES = ("5d", "20d", "accel")


def _frame() -> pd.DataFrame:
    """80 business days ending at TODAY with closes and volumes that vary,
    so a wrong window, offset or column shows up as a wrong number."""
    days = pd.bdate_range(end=pd.Timestamp(TODAY), periods=80)
    closes = [40.0 + 0.37 * i + (i % 7) * 0.11 for i in range(len(days))]
    volumes = [1_000_000 + 7_919 * ((i * 13) % 29) for i in range(len(days))]
    return pd.DataFrame({"Close": closes, "Volume": volumes}, index=days)


def _expected(frame: pd.DataFrame, start: date) -> dict[str, dict[date, float]]:
    """The writer's arithmetic, written out independently of the writer."""
    dollar = frame["Close"] * frame["Volume"]
    flow_5d = dollar.rolling(5, min_periods=5).sum()
    series = {
        "5d": flow_5d,
        "20d": dollar.rolling(20, min_periods=20).sum(),
        "accel": flow_5d.diff(5),
    }
    return {
        suffix: {
            stamp.date(): float(value)
            for stamp, value in values.items()
            if not pd.isna(value) and start <= stamp.date() < TODAY   # TODAY is still trading
        }
        for suffix, values in series.items()
    }


@pytest.fixture()
def engine():
    return s.make_sqlite_engine()


@pytest.fixture()
def downloads(engine, monkeypatch) -> list[tuple[str, dict]]:
    """Run the real writer over every listed ETF once; return the provider calls."""
    calls: list[tuple[str, dict]] = []
    frame = _frame()

    def download(ticker, *_args, **kwargs):
        calls.append((ticker, kwargs))
        return frame.copy()

    monkeypatch.setattr(inst.time, "sleep", lambda *_a: None)
    monkeypatch.setattr(inst, "_new_york_today", lambda: TODAY)
    monkeypatch.setitem(sys.modules, "yfinance", types.SimpleNamespace(download=download))
    inst.InstitutionalFlowsPuller(engine)._pull_etf_flows(TODAY - timedelta(days=14), TODAY)
    return calls


def _rows(engine, series_id: str) -> dict[date, float]:
    with engine.connect() as conn:
        found = conn.execute(text(
            "SELECT obs_date, value FROM raw_series WHERE series_id = :sid "
            "AND pull_status = 'SUCCESS' ORDER BY obs_date, id"), {"sid": series_id}).fetchall()
    return {
        (date.fromisoformat(d[:10]) if isinstance(d, str) else d): float(v) for d, v in found
    }


def test_the_writer_lists_the_three_bitcoin_etfs_after_the_original_eleven():
    # Appended, not inserted: pull_all's incremental start reads the first
    # ticker (SPY), and the original eleven keep their order.
    assert tuple(inst.ETF_FLOW_TICKERS) == ORIGINAL + NEW


def test_each_bitcoin_etf_is_fetched_like_the_other_etfs(downloads):
    by_ticker = dict(downloads)
    assert set(by_ticker) == set(ORIGINAL + NEW)
    for ticker in NEW:
        assert by_ticker[ticker]["auto_adjust"] is True
        assert by_ticker[ticker] == by_ticker["SPY"]            # same window, same options


@pytest.mark.parametrize("ticker", NEW)
@pytest.mark.parametrize("suffix", SUFFIXES)
def test_each_bitcoin_etf_gets_spys_arithmetic(engine, downloads, ticker, suffix):
    expected = _expected(_frame(), TODAY - timedelta(days=14))[suffix]
    written = _rows(engine, f"ETF_FLOW:{ticker}:{suffix}")

    assert written, f"no ETF_FLOW:{ticker}:{suffix} rows"
    assert written == _rows(engine, f"ETF_FLOW:SPY:{suffix}")   # same frame, same rows
    assert written.keys() == expected.keys()
    for day, value in expected.items():
        assert written[day] == pytest.approx(value, rel=1e-12)
    assert TODAY not in written                                  # the session still trading


def test_the_bitcoin_etf_series_stay_unmapped():
    # Other ETFs' series map to feature names registered by
    # migrations/versions/ghost_features_20261104.py. A mapping without a
    # feature_registry row is the "Mapping exists but feature not in
    # registry" warning that revision cleared, so these series stay unmapped
    # (the resolver skips them) until a revision registers their features.
    # layer_crypto reads raw_series directly and does not need a mapping.
    mapped = {**SEED_MAPPINGS, **NEW_MAPPINGS_V2}
    for ticker in NEW:
        for suffix in SUFFIXES:
            assert f"ETF_FLOW:{ticker}:{suffix}" not in mapped
