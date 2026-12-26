"""Daily bars are filed under their trade date, before and after the vendor's 2026-12-07 stamp change."""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from alpha_research.edge_stream import __main__ as CLI
from alpha_research.edge_stream import data as D
from alpha_research.edge_stream import families as F
from alpha_research.edge_stream import runner as R
from alpha_research.edge_stream import trade_dates as T

#: The adapter's bytes. A sealed look reads daily bars through it, so while a
#: registration that reads daily bars is open, changing it is a decision for the PR, not a side effect.
ADAPTER_SHA256 = "9beedbfe5079429e678ee3c10851acd4b32cfa7f5096a0be62c8faebd18cb1a7"

#: ``t`` as served for SPY on 2026-12-26 (stamps only).
SERVED = {
    1796274000000: "2026-12-03", 1796360400000: "2026-12-04",  # Thu, Fri: midnight ET
    1796608800000: "2026-12-07", 1796695200000: "2026-12-08",  # Mon, Tue: 21:00 ET the evening before
    1797213600000: "2026-12-14", 1798077600000: "2026-12-24",  # a later Monday; Christmas Eve
}


def stamp(day: str, clock: str) -> int:
    return int(datetime.fromisoformat(f"{day}T{clock}").replace(tzinfo=D.ET).timestamp() * 1000)


def served(day: date) -> int:
    """The vendor's stamp for ``day``'s bar."""
    if day < T.EVENING_STAMP_FROM:
        return stamp(day.isoformat(), "00:00:00")
    return stamp((day - timedelta(days=1)).isoformat(), "21:00:00")


def weekdays(lo: date, hi: date) -> list[date]:
    days = (lo + timedelta(days=i) for i in range((hi - lo).days + 1))
    return [d for d in days if d.weekday() < 5 and d.isoformat() not in D.NYSE_HOLIDAYS]


def source(tmp_path, now: datetime, cls=T.TradeDatedDailySource):
    """A daily source over a fake vendor: the range is trade dates, inclusive; a bar's open is its day of month."""
    minute = D.PolygonMinuteSource(tmp_path / "b.sqlite3", api_key="k", gap_s=0, now=now)
    calls = []

    def fake_get(path):
        calls.append(path)
        lo, hi = (date.fromisoformat(x) for x in path.split("?")[0].rsplit("/", 2)[-2:])
        return {"status": "OK", "results": [{"t": served(d), "o": float(d.day), "c": d.day + 0.5, "v": 1.0}
                                            for d in weekdays(lo, hi)]}

    minute._get = fake_get
    return cls(minute), minute, calls


NOW = datetime(2026, 12, 26, 11, 2, tzinfo=timezone.utc)
SPAN = (date(2026, 11, 30), date(2026, 12, 25))


@pytest.mark.parametrize(("t", "day"), SERVED.items())
def test_the_stamps_the_vendor_served(t, day):
    assert T.trade_date(t).isoformat() == day


def test_an_evening_stamp_in_summer_time():
    assert T.trade_date(stamp("2027-07-11", "21:00:00")) == date(2027, 7, 12)
    assert T.trade_date(stamp("2027-03-14", "21:00:00")) == date(2027, 3, 15)  # the day the clocks change


def test_an_otc_bar_is_stamped_on_its_own_morning():
    assert T.trade_date(stamp("2026-12-08", "08:00:00"), otc=True) == date(2026, 12, 8)
    assert T.trade_date(stamp("2026-12-04", "00:00:00"), otc=True) == date(2026, 12, 4)
    (got,) = T.restate([{"t": stamp("2026-12-08", "08:00:00"), "otc": True}])
    assert got["t"] == stamp("2026-12-08", "00:00:00")


@pytest.mark.parametrize(("day", "clock", "otc"), [
    ("2026-12-08", "20:00:00", False), ("2026-12-08", "22:00:00", False), ("2026-12-08", "09:30:00", False),
    ("2026-12-08", "21:00:01", False), ("2026-12-03", "00:01:00", False),
    ("2026-12-08", "08:00:00", False), ("2026-12-08", "21:00:00", True),   # the other market's form
    ("2026-12-03", "21:00:00", False), ("2026-12-04", "08:00:00", True),   # the new forms before the change
    ("2026-12-07", "00:00:00", False), ("2026-12-08", "00:00:00", True),   # the old form after it
    ("2026-12-11", "21:00:00", False), ("2026-12-05", "00:00:00", False),  # Saturday's bar
    ("2026-12-24", "21:00:00", False), ("2026-11-26", "00:00:00", False),  # Christmas Day, Thanksgiving
])
def test_any_other_stamp_is_refused(day, clock, otc):
    with pytest.raises(D.SourceError, match="daily bar stamped"):
        T.trade_date(stamp(day, clock), otc=otc)


def test_two_bars_for_one_day_are_refused():
    with pytest.raises(D.SourceError, match="two daily bars for 2026-12-08"):
        T.restate([{"t": stamp("2026-12-07", "21:00:00")}, {"t": stamp("2026-12-07", "21:00:00")}])


def test_restating_changes_the_stamp_only():
    bar = {"t": served(date(2026, 12, 8)), "o": 1.0, "h": 4.0, "l": 0.5, "c": 2.0, "v": 9.0, "n": 3}
    (got,) = T.restate([bar])
    assert got == {**bar, "t": stamp("2026-12-08", "00:00:00")} and bar["t"] == served(date(2026, 12, 8))


def test_every_session_carries_its_own_bar_across_the_change(tmp_path):
    src, _, calls = source(tmp_path, NOW)
    bars = src.daily("SPY", *SPAN, require_complete=True)
    want = weekdays(SPAN[0], SPAN[1] - timedelta(days=1))
    assert [b[0] for b in bars] == [d.isoformat() for d in want]
    assert all((b[1], b[2]) == (float(b[0][-2:]), int(b[0][-2:]) + 0.5) for b in bars)
    assert src.daily("SPY", *SPAN) == bars and len(calls) == 1  # from the cache


def test_the_unadapted_source_files_them_a_day_early(tmp_path):
    """The fault itself: without this the tests above could pass on a fake that never shifts."""
    src, _, _ = source(tmp_path, NOW, cls=D.PolygonDailySource)
    days = [b[0] for b in src.daily("SPY", *SPAN)]
    assert "2026-12-06" in days and "2026-12-13" in days and "2026-12-24" not in days
    with pytest.raises(D.SourceError, match="without a daily bar"):
        src.daily("QQQ", *SPAN, require_complete=True)


def test_todays_bar_is_not_returned(tmp_path):
    src, _, calls = source(tmp_path, datetime(2026, 12, 22, 19, tzinfo=timezone.utc))
    assert src.daily("SPY", date(2026, 12, 14), date(2026, 12, 31))[-1][0] == "2026-12-21"
    assert "/range/1/day/2026-12-14/2026-12-21?" in calls[0]


def test_the_old_cache_is_neither_read_nor_changed(tmp_path):
    """An older release may write misdated rows before, while and after this one runs: they never reach a look."""
    old, minute, calls = source(tmp_path, NOW, cls=D.PolygonDailySource)
    old.daily("SPY", *SPAN)

    def rows(path):
        with sqlite3.connect(path) as db:
            return db.execute("SELECT * FROM daily ORDER BY ticker").fetchall()

    before = rows(minute.cache_path)
    src = T.TradeDatedDailySource(minute)
    want = [d.isoformat() for d in weekdays(SPAN[0], SPAN[1] - timedelta(days=1))]
    assert [b[0] for b in src.daily("SPY", *SPAN)] == want and len(calls) == 2
    assert rows(minute.cache_path) == before
    old.daily("QQQ", *SPAN)                                                    # a rollback, then this again
    again = T.TradeDatedDailySource(minute)
    assert [b[0] for b in again.daily("QQQ", *SPAN)] == want
    assert [b[0] for b in again.daily("SPY", *SPAN)] == want and len(calls) == 4  # SPY from the cache
    assert [r[0] for r in rows(tmp_path / T.CACHE_NAME)] == ["QQQ", "SPY"]


def test_the_request_cap_still_ends_the_cycle(tmp_path):
    minute = D.PolygonMinuteSource(tmp_path / "b.sqlite3", api_key="k", gap_s=0, max_requests=0, now=NOW)
    with pytest.raises(D.RequestCapReached):
        T.TradeDatedDailySource(minute).daily("SPY", *SPAN)


def test_the_cli_reads_daily_bars_through_the_adapter(tmp_path, monkeypatch):
    monkeypatch.setattr(CLI, "EdgarEventSource", lambda path: None)  # these two read GRID's settings
    monkeypatch.setattr(CLI, "GridSeriesSource", lambda: None)
    _, minute, _ = source(tmp_path, NOW)
    extras = CLI._extras(minute, tmp_path)
    assert type(extras["daily"]) is T.TradeDatedDailySource


def test_forward_progress_counts_trade_dates(tmp_path):
    """EC1's confirmation counts sessions by these dates: 2026-11-26 (a holiday) to 2026-12-24 is 20."""
    src, _, _ = source(tmp_path, NOW)
    events = type("E", (), {"ready": lambda self: None})()
    reg = {"family": "EC1", "window": {"start": "2026-11-26", "n_target_sessions": 20, "max_sessions": 400}}
    got = R.forward_progress(reg, None, date(2026, 12, 26), {"daily": src, "events": events})
    assert (got["sessions"], got["window_end"], got["ready"]) == (20, "2026-12-25", True)


def test_the_adapter_is_not_hashed_and_its_bytes_are_pinned():
    assert "trade_dates" not in F.EVALUATION_MODULES
    assert hashlib.sha256(Path(T.__file__).read_bytes()).hexdigest() == ADAPTER_SHA256
