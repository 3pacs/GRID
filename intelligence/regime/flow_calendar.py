"""Market-flow dates for the market-state record (rule flow-calendar/1, #1310).

The record's ``events`` block lists scheduled macro releases. This module adds the dates that move positioning and
flows, under their own ``flow_events`` key so ``events`` keeps its meaning (``scheduled_day``, ``next`` and
``within_14d`` still speak of releases only).

Every kind here is derived from a rule, never read from a published schedule, and every rule is counted on the
record's own session table (the hash-pinned XNYS manifests), so an exchange holiday moves a date the way the
exchange moves it:

==================  ===================================================================================
``opex_monthly``    Standard monthly equity options: the third Friday; the session before when it is closed.
``quad_witching``   The March, June, September and December ``opex_monthly`` days (index futures and options
                    expire too, and the S&P quarterly rebalance takes effect after that close).
``vix_expiry``      Cboe's rule for VIX futures and options: the Wednesday 30 days before the third Friday of
                    the following month; when that Wednesday or that Friday is closed, the session before the
                    Wednesday.
``month_end``       The last session of a calendar month.
``quarter_end``     The last session of March, June, September and December.
``market_holiday``  A weekday with no session.
``half_day``        A session shorter than the regular 6.5 hours (an early close).
==================  ===================================================================================

The FOMC blackout is a window, not a date. The Federal Reserve's external-communications policy (in this form since
January 2017) starts it on the second Saturday before a meeting and ends it at the end of the day after the meeting
(a Thursday for a meeting that ends on a Wednesday, a Friday for one that ends on a Thursday). GRID stores each
meeting's statement day only, so the first day is taken as the day before the statement day: every scheduled meeting
the rule covers (2017 on) has been a two-day meeting. That assumption is stated in every reading (``basis``), and
statement days before 2017 get no window. The policy also starts the window a day early when the second Friday
before the meeting is a federal holiday; no stored meeting from 2017 on meets that case, and it is not modelled.

The session table is today's knowledge of the calendar. For a forward record that is what was known; in a backfilled
record ``flow_events`` can list a closure that had not been announced on that day (2018-12-05, 2025-01-09) or an
expiry moved by a holiday that did not exist yet (Juneteenth before 2022).

Not here, because each needs a published source rather than a rule: the Treasury refunding and auction schedule and
official release times of day.

Pure: no I/O. The caller passes the session table and the FOMC statement days.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

FLOW_RULE = "flow-calendar/1"
KINDS: tuple[str, ...] = ("opex_monthly", "quad_witching", "vix_expiry", "month_end", "quarter_end",
                          "market_holiday", "half_day")
QUARTER_MONTHS = (3, 6, 9, 12)
#: The second-Saturday rule dates from the FOMC's January 2017 policy; earlier meetings used another window.
BLACKOUT_RULE_FROM = date(2017, 1, 1)
BLACKOUT_BASIS = ("rule: second Saturday before the meeting to the day after it ends (FOMC external-communications "
                  "policy); the meeting is assumed to start the day before its statement day")


@dataclass(frozen=True)
class SessionTable:
    """The record's sessions: every session day in order, the early-close days, and the days it covers."""

    start: date
    end: date
    days: tuple[date, ...]
    early_closes: frozenset[date]

    def is_session(self, day: date) -> bool:
        i = bisect_left(self.days, day)
        return i < len(self.days) and self.days[i] == day

    def covers(self, day: date) -> bool:
        return self.start <= day <= self.end

    def session_before(self, day: date) -> date | None:
        """The last session strictly before ``day``; None when the table holds none."""
        i = bisect_left(self.days, day)
        return self.days[i - 1] if i > 0 else None


def third_friday(year: int, month: int) -> date:
    first = date(year, month, 1)
    return first + timedelta(days=(4 - first.weekday()) % 7 + 14)


def _next_month(year: int, month: int) -> tuple[int, int]:
    return (year + 1, 1) if month == 12 else (year, month + 1)


def opex_day(year: int, month: int, table: SessionTable) -> date | None:
    """Monthly options expiry of ``year``-``month``; None when the table cannot say (outside its coverage)."""
    friday = third_friday(year, month)
    if not table.covers(friday):
        return None
    if table.is_session(friday):
        return friday
    before = table.session_before(friday)
    return before if before is not None and before.month == month else None


def vix_expiry_day(year: int, month: int, table: SessionTable) -> date | None:
    """Final settlement day of the VIX contract of ``year``-``month``; None outside the table's coverage."""
    friday = third_friday(*_next_month(year, month))
    wednesday = friday - timedelta(days=30)
    if not (table.covers(friday) and table.covers(wednesday)):
        return None
    if table.is_session(wednesday) and table.is_session(friday):
        return wednesday
    return table.session_before(wednesday)


def month_end_day(year: int, month: int, table: SessionTable) -> date | None:
    """The last session of the month; None unless the table covers the whole month."""
    ny, nm = _next_month(year, month)
    first, last = date(year, month, 1), date(ny, nm, 1) - timedelta(days=1)
    if not (table.covers(first) and table.covers(last)):
        return None
    day = table.session_before(last + timedelta(days=1))
    return day if day is not None and day >= first else None


def flow_dates(first: date, last: date, table: SessionTable) -> dict[str, list[date]]:
    """Every flow date of each kind in ``[first, last]``, clipped to what the table can derive."""
    out: dict[str, set[date]] = {k: set() for k in KINDS}
    lo, hi = max(first, table.start), min(last, table.end)
    if lo > hi:
        return {k: [] for k in KINDS}
    # One month either side: a VIX expiry belongs to the month before its Friday, an opex can move back a day.
    year, month = (lo.year - 1, 12) if lo.month == 1 else (lo.year, lo.month - 1)
    stop = _next_month(hi.year, hi.month)
    while (year, month) <= stop:
        opex = opex_day(year, month, table)
        if opex is not None:
            out["opex_monthly"].add(opex)
            if month in QUARTER_MONTHS:
                out["quad_witching"].add(opex)
        vix = vix_expiry_day(year, month, table)
        if vix is not None:
            out["vix_expiry"].add(vix)
        end = month_end_day(year, month, table)
        if end is not None:
            out["month_end"].add(end)
            if month in QUARTER_MONTHS:
                out["quarter_end"].add(end)
        year, month = _next_month(year, month)
    day = lo
    while day <= hi:
        if day.weekday() < 5 and not table.is_session(day):
            out["market_holiday"].add(day)
        day += timedelta(days=1)
    out["half_day"] = {d for d in table.early_closes if lo <= d <= hi}
    return {k: sorted(d for d in v if lo <= d <= hi) for k, v in out.items()}


def blackout_window(statement_day: date) -> tuple[date, date] | None:
    """(first day, last day) of the blackout around a meeting; None for a meeting before the 2017 rule."""
    if statement_day < BLACKOUT_RULE_FROM:
        return None
    first_day = statement_day - timedelta(days=1)
    # Saturday is weekday 5. The nearest Saturday strictly before the meeting, then one week earlier.
    nearest = first_day - timedelta(days=(first_day.weekday() - 5) % 7 or 7)
    start = nearest - timedelta(days=7)
    return start, statement_day + timedelta(days=1)


def blackout_state(as_of: date, fomc_days: list[date]) -> dict[str, Any]:
    """Whether ``as_of`` is inside an FOMC blackout, from the stored statement days."""
    days = sorted(fomc_days)
    if not days:
        return {"status": "unknown", "reason": "no FOMC statement days in the calendar"}
    for day in days[max(0, bisect_left(days, as_of) - 1):]:
        window = blackout_window(day)
        if window is None:
            continue
        start, end = window
        if start <= as_of <= end:
            return {"status": "in_blackout", "meeting": day.isoformat(), "start": start.isoformat(),
                    "end": end.isoformat(), "basis": BLACKOUT_BASIS}
        if start > as_of:
            return {"status": "not_in_blackout", "next_meeting": day.isoformat(), "next_start": start.isoformat(),
                    "days_to_start": (start - as_of).days, "basis": BLACKOUT_BASIS}
    if as_of < BLACKOUT_RULE_FROM:
        return {"status": "unknown", "reason": f"the rule applies to meetings from {BLACKOUT_RULE_FROM.isoformat()}"}
    return {"status": "unknown", "reason": f"the stored FOMC statement days end {days[-1].isoformat()}"}


def release_coverage(as_of: date, calendar: dict[str, list[date]]) -> dict[str, Any]:
    """How far each release list in the calendar runs, and which lists have no date after ``as_of``.

    ``events.status`` reads the latest date across all lists, so one long list (FOMC) hides the others ending. Here
    ``ok`` means every list has a later date, ``partial`` that some have none, ``stale`` that none has.
    """
    if not calendar:
        return {"status": "unavailable", "reason": "config/econ_release_dates.json missing"}
    covers = {k: (max(v).isoformat() if v else None) for k, v in sorted(calendar.items())}
    ended = sorted(k for k, v in calendar.items() if not v or max(v) <= as_of)
    status = "ok" if not ended else "stale" if len(ended) == len(calendar) else "partial"
    return {"status": status, "ended": ended, "covers_to": covers}


def flow_state(as_of: date, table: SessionTable, calendar: dict[str, list[date]],
               horizon_days: int = 14) -> dict[str, Any]:
    """The record's ``flow_events`` block at ``as_of``.

    ``today`` lists the kinds that fall on ``as_of``; ``next`` gives each kind's first later date, looked for to the
    end of the session table (a kind with none there is listed in ``no_next``); ``within_14d`` lists every date in
    the horizon.
    """
    coverage = release_coverage(as_of, calendar)
    blackout = blackout_state(as_of, calendar.get("fomc") or [])
    base = {"rule": FLOW_RULE, "derived": "rule", "fomc_blackout": blackout, "release_coverage": coverage}
    if not table.covers(as_of):
        return {**base, "status": "unavailable",
                "reason": f"as_of is outside the session table ({table.start.isoformat()}..{table.end.isoformat()})"}
    dates = flow_dates(as_of, table.end, table)
    today = [k for k in KINDS if as_of in dates[k]]
    nxt: dict[str, dict[str, Any]] = {}
    for kind in KINDS:
        later = dates[kind][bisect_right(dates[kind], as_of):]
        if later:
            nxt[kind] = {"date": later[0].isoformat(), "days_away": (later[0] - as_of).days}
    limit = as_of + timedelta(days=horizon_days)
    upcoming = sorted((d, k) for k in KINDS for d in dates[k] if as_of < d <= limit)
    return {
        **base,
        "status": "ok",
        "today": today,
        "next": nxt,
        "no_next": [k for k in KINDS if k not in nxt],
        f"within_{horizon_days}d": [{"event": k, "date": d.isoformat()} for d, k in upcoming],
        "table_covers_to": table.end.isoformat(),
    }
