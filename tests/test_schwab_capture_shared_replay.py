"""Authoritative live consumer functions, synthetic provider replies only."""
from datetime import date, datetime, timedelta, timezone

import pytest

from api.gamma_board_intraday import _bars
from ingestion import gex_native_volume as nv
from ingestion.schwab_capture_contract import (
    OneMinuteReceipt, OneMinuteScope, project_cash_history,
)
from scripts import watch_spy_bands as watcher

UTC = timezone.utc


def replay(day=date(2026, 11, 13), eastern_hour=10, eastern_minute=30, defect=None):
    receipt = datetime(day.year, day.month, day.day, eastern_hour, eastern_minute,
                       8, tzinfo=nv.ET).astimezone(UTC)
    start, _, cut = watcher._session(receipt)
    after = max(start, cut - timedelta(minutes=40))
    _, _, prior = nv.calendar_window(receipt.timestamp())

    def bar(minute, px=500):
        return dict(datetime=int(minute.timestamp()) * 1000, open=px, high=px+1,
                    low=px-1, close=px, volume=100_000)

    candles = [bar(s.opens + timedelta(minutes=i))
               for s in prior for i in range(int((s.closes-s.opens).total_seconds()//60))]
    todays = [bar(start + timedelta(minutes=i), 500+i%5)
              for i in range(int((cut-start).total_seconds()//60))]
    if defect == "missing_latest":
        todays.pop()
    if defect == "internal_gap":
        del todays[-3]
    if defect == "conflict":
        todays.append(bar(cut-timedelta(minutes=1), 600))
    pre = bar(start-timedelta(minutes=1))
    partial = bar(cut)
    body = {"symbol": "SPY", "candles": candles+[pre]+todays+[partial]}
    dedicated = {"symbol": "SPY", "candles": [
        x for x in todays if int(after.timestamp()*1000) <= x["datetime"] < int(cut.timestamp()*1000)
    ]}
    need = OneMinuteScope("SPY", day.isoformat(), after, cut, False)
    have = OneMinuteScope("SPY", day.isoformat(), receipt-timedelta(days=21), receipt, True)
    return body, dedicated, OneMinuteReceipt(have, receipt), need, len(todays)


@pytest.mark.parametrize("day,hour,minute", [
    (date(2026, 11, 13), 10, 30), (date(2026, 11, 27), 12, 59),
])
@pytest.mark.parametrize("defect", [None, "missing_latest", "internal_gap", "conflict"])
def test_reused_history_matches_both_consumers(day, hour, minute, defect, monkeypatch):
    wide, dedicated, captured, need, count = replay(day, hour, minute, defect)
    now = captured.captured_at
    ttl = timedelta(seconds=60)
    with pytest.raises(ValueError, match="Unexpected candle window"):
        _bars("SPY", wide, need.start, need.end)

    def simulate(reuse):
        observed = []
        calls = []
        def upstream(name, payload):
            calls.append(name)
            return payload
        native_input = upstream("native", wide)
        volume = nv.compute(native_input, round((count+1)*100_000/.87),
                            now=now.timestamp(), receipt_at=now.timestamp())
        def fetch(symbol, start, end):
            assert (symbol, start, end) == ("SPY", need.start, need.end)
            if not reuse:
                return upstream("watcher", dedicated)
            return project_cash_history(native_input, captured, need, as_of=now, max_age=ttl)
        monkeypatch.setattr(watcher.settings, "SCHWAB_PRIVATE_GEX_BOARD_ENABLED", True)
        monkeypatch.setattr(watcher, "previous_levels", lambda *_: None)
        monkeypatch.setattr(watcher.store, "advance", lambda **kw: observed.append((kw["latest"], kw["bars"])))
        last_done = watcher.cycle(clock=lambda: now, fetch=fetch)
        return volume, observed, last_done, len(calls)

    baseline = simulate(False)
    shared = simulate(True)
    assert baseline[:-1] == shared[:-1]
    assert (baseline[-1], shared[-1]) == (2, 1)
    assert len(shared[1]) == 1  # ran the actual watcher path, not its pre-eligible exit
    if defect is None:
        assert shared[0][0]["status"] == "ready"
        assert shared[2] == int(need.end.timestamp() // 60) - 1
    if defect in {"missing_latest", "conflict"}:
        assert shared[2] is None  # no false completion; next tick may retry
    if defect == "internal_gap":
        assert shared[0][0]["reason"] == "missing_current_minute"
    if defect == "conflict":
        assert shared[0][0]["reason"] == "duplicate_minute"


def test_uncovered_recovery_stale_and_wrong_symbol_refuse():
    wide, _, captured, need, _ = replay()
    now = captured.captured_at
    def project(body=wide, at=now, scope=need):
        return project_cash_history(body, captured, scope, as_of=at, max_age=timedelta(seconds=60))
    assert project({"symbol": "QQQ", "candles": wide["candles"]}) is None
    assert project(at=now+timedelta(seconds=61)) is None
    earliest = captured.scope.start
    other = OneMinuteScope("SPY", need.session, earliest-timedelta(minutes=1), earliest, False)
    assert project(scope=other) is None
