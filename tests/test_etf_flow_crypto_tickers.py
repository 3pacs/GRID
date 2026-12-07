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


# ── GBTC: ETF dates only (owner decision 2026-12-03; Codex review on 105f9f5f) ──
#
# GBTC's provider history before 2024-01-11 is the Grayscale Bitcoin Trust's
# OTC trading. Those bars must not be stored under the ETF series, and must
# not fill the first 5d / 20d / accel windows after the conversion either:
# filtering only the output dates would still let them do that.

CONVERSION = date(2024, 1, 11)
REGIME_TODAY = date(2024, 3, 15)          # a Friday; that session is still trading


def _straddling_frame() -> pd.DataFrame:
    """60 business days before the conversion and the rest up to REGIME_TODAY,
    with the trust-era volumes far larger, so any of them leaking into a
    window shows up as a wrong number."""
    days = pd.bdate_range(start=pd.Timestamp(CONVERSION) - pd.offsets.BDay(60),
                          end=pd.Timestamp(REGIME_TODAY))
    closes = [30.0 + 0.21 * i + (i % 5) * 0.13 for i in range(len(days))]
    volumes = [
        (50_000_000 if d.date() < CONVERSION else 1_000_000) + 6_007 * ((i * 11) % 23)
        for i, d in enumerate(days)
    ]
    return pd.DataFrame({"Close": closes, "Volume": volumes}, index=days)


def _expected_from(frame: pd.DataFrame, first: date, start: date) -> dict[str, dict[date, float]]:
    """The writer's arithmetic over ``frame``'s bars from ``first`` on, kept from ``start``."""
    kept = frame[[stamp.date() >= first for stamp in frame.index]]
    dollar = kept["Close"] * kept["Volume"]
    flow_5d = dollar.rolling(5, min_periods=5).sum()
    series = {"5d": flow_5d, "20d": dollar.rolling(20, min_periods=20).sum(), "accel": flow_5d.diff(5)}
    return {
        suffix: {
            stamp.date(): float(value)
            for stamp, value in values.items()
            if not pd.isna(value) and start <= stamp.date() < REGIME_TODAY
        }
        for suffix, values in series.items()
    }


def _run_straddling(engine, monkeypatch, start: date, tickers=("SPY", "GBTC")) -> list[tuple[str, dict]]:
    calls: list[tuple[str, dict]] = []
    frame = _straddling_frame()

    def download(ticker, *_args, **kwargs):
        calls.append((ticker, kwargs))
        lo = pd.Timestamp(kwargs["start"])
        return frame[frame.index >= lo].copy()

    monkeypatch.setattr(inst, "ETF_FLOW_TICKERS", list(tickers))
    monkeypatch.setattr(inst.time, "sleep", lambda *_a: None)
    monkeypatch.setattr(inst, "_new_york_today", lambda: REGIME_TODAY)
    monkeypatch.setitem(sys.modules, "yfinance", types.SimpleNamespace(download=download))
    inst.InstitutionalFlowsPuller(engine)._pull_etf_flows(start, REGIME_TODAY)
    return calls


def test_only_gbtc_has_an_etf_regime_start_and_it_is_the_conversion_date():
    assert inst.ETF_REGIME_START == {"GBTC": CONVERSION}


@pytest.mark.parametrize("suffix", SUFFIXES)
def test_gbtc_stores_nothing_from_the_trust_and_its_first_windows_use_etf_bars_only(engine, monkeypatch, suffix):
    start = CONVERSION - timedelta(days=40)                 # a run that reaches back into the trust era
    _run_straddling(engine, monkeypatch, start)
    frame = _straddling_frame()

    gbtc = _rows(engine, f"ETF_FLOW:GBTC:{suffix}")
    expected = _expected_from(frame, CONVERSION, start)[suffix]
    assert gbtc, f"no ETF_FLOW:GBTC:{suffix} rows"
    assert min(gbtc) >= CONVERSION
    assert gbtc.keys() == expected.keys()
    for day, value in expected.items():
        assert gbtc[day] == pytest.approx(value, rel=1e-12)

    # The first stored date of each metric is the one whose window is all ETF
    # sessions: the 5th session for 5d, the 20th for 20d, the 10th for accel.
    sessions = [s.date() for s in frame.index if s.date() >= CONVERSION]
    first_needed = {"5d": 5, "20d": 20, "accel": 10}[suffix]
    assert min(gbtc) == sessions[first_needed - 1]

    # SPY, with the same bars and no regime start, keeps its pre-conversion
    # dates and its windows across the date, so the filter is GBTC's alone.
    spy = _rows(engine, f"ETF_FLOW:SPY:{suffix}")
    assert min(spy) < CONVERSION
    assert spy == _expected_from(frame, frame.index[0].date(), start)[suffix]
    # SPY's dates from the conversion until GBTC's first full ETF window are
    # the ones whose windows reach into the trust era: GBTC has none of them.
    straddling = [d for d in spy if CONVERSION <= d < min(gbtc)]
    assert straddling and not set(straddling) & gbtc.keys()
    # Past that, both windows hold the same ETF-era bars, so the values agree.
    for day in gbtc:
        assert spy[day] == pytest.approx(gbtc[day], rel=1e-12)


@pytest.mark.parametrize("suffix", SUFFIXES)
def test_a_gbtc_run_starting_just_after_the_conversion_matches_the_wide_run(engine, monkeypatch, suffix):
    # Few ETF rows before this start, so the writer widens the fetch to the
    # wide run's start; the trust bars it then receives are still dropped.
    start = CONVERSION + timedelta(days=10)
    calls = _run_straddling(engine, monkeypatch, start, tickers=("GBTC",))
    assert len(calls) == 2                                   # the warm-up widening fetched again
    wide = _expected_from(_straddling_frame(), CONVERSION, start)[suffix]
    gbtc = _rows(engine, f"ETF_FLOW:GBTC:{suffix}")
    assert gbtc.keys() == wide.keys()
    for day, value in wide.items():
        assert gbtc[day] == pytest.approx(value, rel=1e-12)


def test_the_repair_reads_gbtc_bars_from_the_conversion_on():
    import scripts.repair_etf_flow_partial_bars as repair

    frame = _straddling_frame()
    provider = pd.DataFrame({
        "Close": frame["Close"], "Adj Close": frame["Close"], "Volume": frame["Volume"],
        "Stock Splits": 0.0,
    }, index=frame.index)
    yf = types.SimpleNamespace(download=lambda *_a, **_k: provider.copy())
    start = CONVERSION - timedelta(days=60)

    gbtc = repair.fetch_settled_bars(yf, "GBTC", start, REGIME_TODAY)
    spy = repair.fetch_settled_bars(yf, "SPY", start, REGIME_TODAY)
    assert min(gbtc.index) == CONVERSION
    assert min(spy.index) < CONVERSION
    assert list(gbtc.index) == [d for d in spy.index if d >= CONVERSION]


def test_dropping_before_the_regime_takes_dates_or_timestamps():
    stamps = pd.DatetimeIndex([pd.Timestamp("2024-01-10"), pd.Timestamp("2024-01-11")])
    dates = [date(2024, 1, 10), date(2024, 1, 11)]
    for index in (stamps, dates):
        bars = pd.DataFrame({"x": [1, 2]}, index=index)
        assert list(inst.drop_before_etf_regime("GBTC", bars)["x"]) == [2]
        assert list(inst.drop_before_etf_regime("IBIT", bars)["x"]) == [1, 2]
