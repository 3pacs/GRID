"""Tiingo_Prices runs at 20:05 New York, after D; the SmartScheduler backstop is held 18:00-20:15 New York.

GRID #1129, owner decision on the #1709 review (2026-12-15): the 23:30 UTC slot put the whole Tiingo_Prices run
inside the forward-D1 price capture's 18:10 ET run in winter and beside its 19:20 run in summer, on one Tiingo
key. These tests pin the new slot's real fire instants with the pinned ``schedule`` library across both DST
changes, the backstop's hold, and that the move keeps the source inside its freshness grace.
No network, no database.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
import schedule

import ingestion.scheduler as sched
import ingestion.smart_scheduler as ss
from alerts.cadence import cadence_for_source, is_stale

NY = ZoneInfo("America/New_York")
BACKUP_WINDOW_UTC = (3 * 60 + 30, 10 * 60 + 30)  # the nightly pg_dump window, minutes after midnight UTC


@pytest.fixture()
def utc_host(monkeypatch):
    """A UTC host, as the production one is: schedule's next_run is naive local time."""
    monkeypatch.setenv("TZ", "UTC")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def _freeze(monkeypatch, now_utc: datetime) -> None:
    class _Frozen(datetime):
        @classmethod
        def now(cls, tz=None):  # type: ignore[override]
            return now_utc.astimezone(tz) if tz is not None else now_utc.replace(tzinfo=None)

    monkeypatch.setattr(schedule.datetime, "datetime", _Frozen)


def _fires(monkeypatch, day: str, now_utc: datetime) -> datetime:
    """The UTC instant the weekday's slot fires next, as the pinned schedule library computes it."""
    _freeze(monkeypatch, now_utc)
    job = getattr(schedule.Scheduler().every(), day).at(sched.TIINGO_PRICES_SLOT, sched.TIINGO_PRICES_SLOT_TZ)
    job.do(lambda: None)
    return job.next_run.replace(tzinfo=UTC)


# Fri 2027-03-12 is the last EST session before the March change, Mon 2027-03-15 the first EDT one;
# Fri 2026-10-30 the last EDT session before the November change, Mon 2026-11-02 the first EST one.
@pytest.mark.parametrize(("day", "now_utc", "fires_utc"), [
    ("wednesday", datetime(2026, 7, 15, 12, 0, tzinfo=UTC), datetime(2026, 7, 16, 0, 5, tzinfo=UTC)),     # EDT
    ("wednesday", datetime(2026, 12, 16, 12, 0, tzinfo=UTC), datetime(2026, 12, 17, 1, 5, tzinfo=UTC)),   # EST
    ("friday", datetime(2027, 3, 12, 12, 0, tzinfo=UTC), datetime(2027, 3, 13, 1, 5, tzinfo=UTC)),        # Fri EST
    ("monday", datetime(2027, 3, 13, 12, 0, tzinfo=UTC), datetime(2027, 3, 16, 0, 5, tzinfo=UTC)),        # Mon EDT
    ("friday", datetime(2026, 10, 30, 12, 0, tzinfo=UTC), datetime(2026, 10, 31, 0, 5, tzinfo=UTC)),      # Fri EDT
    ("monday", datetime(2026, 10, 31, 12, 0, tzinfo=UTC), datetime(2026, 11, 3, 1, 5, tzinfo=UTC)),       # Mon EST
    # A UTC Friday evening is still Friday in New York: the Friday slot fires 01:05 Saturday UTC, not a week later.
    ("friday", datetime(2026, 12, 19, 0, 30, tzinfo=UTC), datetime(2026, 12, 19, 1, 5, tzinfo=UTC)),
])
def test_the_slot_fires_at_2005_new_york_on_the_new_york_weekday(
        utc_host, monkeypatch, day: str, now_utc: datetime, fires_utc: datetime) -> None:
    got = _fires(monkeypatch, day, now_utc)
    assert got == fires_utc
    local = got.astimezone(NY)
    assert (local.hour, local.minute) == (20, 5) and local.strftime("%A").lower() == day


@pytest.mark.parametrize("on", [datetime(2026, 7, 15, tzinfo=NY), datetime(2026, 12, 16, tzinfo=NY)])
def test_the_slot_is_after_d_and_outside_the_backup_window(on: datetime) -> None:
    hh, mm = (int(x) for x in sched.TIINGO_PRICES_SLOT.split(":"))
    slot = on.replace(hour=hh, minute=mm)
    assert slot.time() > datetime(2026, 1, 1, 20, 0).time()  # after D (20:00 New York): the capture has ended
    utc = slot.astimezone(UTC)
    assert not BACKUP_WINDOW_UTC[0] <= utc.hour * 60 + utc.minute < BACKUP_WINDOW_UTC[1]
    # the backstop's hold ends 10 minutes after the slot starts, so a backstop tick then meets the worker's lock
    assert ss.TIINGO_BACKSTOP_HOLD_ET[1] == hh * 60 + mm + 10


@pytest.mark.parametrize(("now_utc", "held"), [
    (datetime(2026, 7, 15, 21, 59, tzinfo=UTC), False),  # 17:59 EDT
    (datetime(2026, 7, 15, 22, 0, tzinfo=UTC), True),    # 18:00 EDT
    (datetime(2026, 7, 16, 0, 14, tzinfo=UTC), True),    # 20:14 EDT
    (datetime(2026, 7, 16, 0, 15, tzinfo=UTC), False),   # 20:15 EDT
    (datetime(2026, 12, 16, 22, 30, tzinfo=UTC), False),  # 17:30 EST
    (datetime(2026, 12, 16, 23, 0, tzinfo=UTC), True),    # 18:00 EST
    (datetime(2026, 12, 16, 23, 30, tzinfo=UTC), True),   # 18:30 EST: the old Tiingo_Prices instant
    (datetime(2026, 12, 17, 1, 14, tzinfo=UTC), True),    # 20:14 EST
    (datetime(2026, 12, 17, 1, 15, tzinfo=UTC), False),   # 20:15 EST
    (datetime(2027, 3, 14, 22, 30, tzinfo=UTC), True),    # 18:30 EDT on the day of the March change
    (datetime(2026, 11, 1, 23, 30, tzinfo=UTC), True),    # 18:30 EST on the day of the November change
])
def test_the_backstop_hold_is_1800_to_2015_new_york(now_utc: datetime, held: bool) -> None:
    assert ss.tiingo_backstop_held(now_utc) is held


def _bare_scheduler(state: dict) -> ss.SmartScheduler:
    s = ss.SmartScheduler.__new__(ss.SmartScheduler)
    s._state = state
    return s


def _entry(name: str) -> dict:
    return next(p for p in ss.PULLER_REGISTRY if p["name"] == name)


@pytest.mark.parametrize("state", [
    {},                                                                   # never run
    {"tiingo": {"last_success": datetime(2026, 12, 10, tzinfo=UTC)}},     # days overdue
])
def test_the_tiingo_backstop_is_not_due_inside_the_hold(monkeypatch, state: dict) -> None:
    class _Clock(datetime):
        now_utc = datetime(2026, 12, 16, 23, 30, tzinfo=UTC)  # 18:30 EST

        @classmethod
        def now(cls, tz=None):  # type: ignore[override]
            return cls.now_utc.astimezone(tz) if tz is not None else cls.now_utc.replace(tzinfo=None)

    monkeypatch.setattr(ss, "datetime", _Clock)
    s = _bare_scheduler(state)
    assert s._is_due(_entry("tiingo")) is False
    _Clock.now_utc = datetime(2026, 12, 17, 1, 15, tzinfo=UTC)  # 20:15 EST: due again
    assert s._is_due(_entry("tiingo")) is True


def test_the_hold_applies_to_the_tiingo_price_backstop_only(monkeypatch) -> None:
    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):  # type: ignore[override]
            at = datetime(2026, 12, 16, 23, 30, tzinfo=UTC)
            return at.astimezone(tz) if tz is not None else at.replace(tzinfo=None)

    monkeypatch.setattr(ss, "datetime", _Clock)
    s = _bare_scheduler({})
    assert s._is_due(_entry("tiingo_news")) is True  # its ~1 req/s is a small residual, not held


@pytest.mark.parametrize(("done", "next_done"), [
    # a weekday run that ended 15 min after its slot, and the next one 15 min after the following slot
    (datetime(2026, 12, 16, 1, 20, tzinfo=UTC), datetime(2026, 12, 17, 1, 20, tzinfo=UTC)),   # Tue -> Wed EST
    (datetime(2027, 3, 13, 1, 20, tzinfo=UTC), datetime(2027, 3, 16, 0, 20, tzinfo=UTC)),     # Fri EST -> Mon EDT
    (datetime(2026, 10, 31, 0, 20, tzinfo=UTC), datetime(2026, 11, 3, 1, 20, tzinfo=UTC)),    # Fri EDT -> Mon EST
])
def test_the_later_slot_stays_inside_the_daily_freshness_grace(done: datetime, next_done: datetime) -> None:
    # alerts/cadence.py: "tiingo" is DAILY on New York dates (30 h, business-day aware). Just before the next run
    # ends, the last success is still fresh, across a weekend and either clock change.
    assert not is_stale(done, next_done - timedelta(minutes=1), cadence_for_source("tiingo"))
