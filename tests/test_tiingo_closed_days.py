"""The Tiingo price pull stores no bar for a day the US market was closed.

2026-12-26: Tiingo served a Christmas Day bar (volume 0, the 12-24 close
repeated) and a fill stored it for two tickers. Local fakes only: no network,
no database.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

import pytest

import ingestion.tiingo_pull as tp
from ingestion.tiingo_pull import TiingoPuller, on_closed_day


def _bar(day: str, close: float = 10.0, volume: float = 1000.0, split: float = 1.0) -> dict:
    return {"date": f"{day}T00:00:00.000Z", "open": close, "high": close, "low": close, "close": close,
            "volume": volume, "adjClose": close, "splitFactor": split}


@pytest.fixture
def pull(monkeypatch):
    """Run pull_ticker over scripted bars: ``(result, rows handed to the insert, warnings)``."""
    def _run(bars: list[dict], ticker: str = "SN", **kwargs):
        puller = TiingoPuller.__new__(TiingoPuller)
        puller.engine, puller.source_id = MagicMock(), 524
        resp = MagicMock(status_code=200)
        resp.json.return_value = bars
        written: list[dict] = []
        warnings: list[str] = []
        monkeypatch.setattr(tp.requests, "get", lambda *a, **k: resp)
        monkeypatch.setattr(puller, "_insert_rows", lambda rows: written.extend(rows) or len(rows))
        monkeypatch.setattr(puller, "_count_new_rows", len)
        monkeypatch.setattr(tp.log, "warning", lambda msg, **k: warnings.append(msg.format(**k)))
        return puller.pull_ticker(ticker, start_date="2026-12-20", **kwargs), written, warnings
    return _run


def test_the_christmas_placeholder_is_not_stored(pull):
    out, written, warnings = pull([_bar("2026-12-23"), _bar("2026-12-24", 11.0), _bar("2026-12-25", 11.0, 0.0)])
    assert out["status"] == "SUCCESS" and out["latest_obs"] == date(2026, 12, 24)
    assert {r["od"] for r in written} == {date(2026, 12, 23), date(2026, 12, 24)}
    assert len(written) == 12 and warnings == []


def test_a_dry_run_reports_the_same_rows(pull):
    out, written, _ = pull([_bar("2026-12-24", 11.0), _bar("2026-12-25", 11.0, 0.0)], dry_run=True)
    assert out["close_obs"] == [(date(2026, 12, 24), 11.0)]
    assert out["rows_would_insert"] == 6 and written == []


def test_only_a_placeholder_reads_as_no_data(pull):
    out, written, _ = pull([_bar("2026-12-25", 11.0, 0.0)])
    assert out["status"] == "PARTIAL" and out["rows_inserted"] == 0 and written == []
    assert out["errors"] == ["No data returned for an open session"]


def test_volume_on_a_closed_day_is_dropped_with_a_warning(pull):
    _, written, warnings = pull([_bar("2026-12-24"), _bar("2026-12-25", 11.0, 500.0)])
    assert {r["od"] for r in written} == {date(2026, 12, 24)}
    assert len(warnings) == 1 and "2026-12-25" in warnings[0] and "market_calendar" in warnings[0]


def test_one_traded_bar_among_placeholders_still_warns(pull):
    _, written, warnings = pull([_bar("2026-11-26", 10.0, 0.0), _bar("2026-12-24"), _bar("2026-12-25", 11.0, 500.0)])
    assert {r["od"] for r in written} == {date(2026, 12, 24)}
    assert len(warnings) == 1


@pytest.mark.parametrize("volume", [None, "missing", "0"])
def test_a_closed_day_bar_without_a_usable_volume_is_dropped_quietly(pull, volume):
    bar = _bar("2026-12-25", 11.0)
    if volume == "missing":
        del bar["volume"]
    else:
        bar["volume"] = volume
    out, written, warnings = pull([_bar("2026-12-24"), bar])
    assert out["status"] == "SUCCESS" and warnings == []
    assert {r["od"] for r in written} == {date(2026, 12, 24)}


def test_a_response_with_no_volume_at_all_is_filtered_too(pull):
    bars = [_bar("2026-12-24"), _bar("2026-12-25", 11.0)]
    for bar in bars:
        del bar["volume"]
    out, written, warnings = pull(bars)
    assert out["status"] == "SUCCESS" and warnings == []
    assert {r["od"] for r in written} == {date(2026, 12, 24)}


def test_an_equity_ending_in_x_is_not_an_fx_pair(pull):
    out, written, _ = pull([_bar("2026-12-25", 11.0, 0.0)], ticker="NFLX")
    assert out["status"] == "PARTIAL" and written == []


def test_an_fx_pair_keeps_its_bars_on_an_exchange_holiday(pull):
    out, written, warnings = pull([_bar("2026-11-26", 1.1, 0.0)], ticker="EURUSD=X")
    assert out["latest_obs"] == date(2026, 11, 26) and len(written) == 6 and warnings == []


def test_a_split_dated_on_a_closed_day_is_kept_without_its_bar(pull):
    out, written, _ = pull([_bar("2026-12-25", 11.0, 0.0, split=2.0)])
    assert [(r["sid"], r["od"], r["val"]) for r in written] == [("YF:SN:split_factor", date(2026, 12, 25), 2.0)]
    assert out["status"] == "PARTIAL" and out["latest_obs"] is None and out["rows_inserted"] == 1


def test_a_dry_run_of_only_a_split_is_partial_too(pull):
    out, written, _ = pull([_bar("2026-12-25", 11.0, 0.0, split=2.0)], dry_run=True)
    assert out["status"] == "PARTIAL" and out["rows_would_insert"] == 1
    assert out["close_obs"] == [] and written == []


def test_a_closed_day_split_beside_a_session_bar_is_success(pull):
    out, written, _ = pull([_bar("2026-12-24"), _bar("2026-12-25", 11.0, 0.0, split=2.0)])
    assert out["status"] == "SUCCESS" and out["latest_obs"] == date(2026, 12, 24) and len(written) == 7


@pytest.mark.parametrize(("day", "closed"), [
    (date(2026, 12, 25), True),
    (date(2026, 12, 26), True),     # Saturday
    (date(2026, 12, 24), False),    # early close, still a session
    (date(2026, 11, 27), False),
    (date(2025, 1, 9), True),       # day of mourning
    (date(1992, 1, 20), False),     # MLK Day was a session before 1998
    (date(1985, 1, 1), True),       # the first day of the calendar's checked range
    (date(1984, 12, 31), False),
    (date(1984, 12, 25), False),    # before it, nothing is called closed
])
def test_on_closed_day(day, closed):
    assert on_closed_day(day) is closed
