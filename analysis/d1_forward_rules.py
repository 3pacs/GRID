"""Forward-D1 counting rules the producers settle (GRID #1129; contract §10.9, revision 10).

The independent review of revision 10 (#1693, note 1) left four edge cases open, to be settled in the producers or
their review before W0, without changing the contract text. ``docs/research/d1-forward-producers-v0.md`` §4 states
each ruling and why; this module is the code form of the ones that need code. It is pure: no database, network,
file or clock.

* **(a) A late 8-K and rule 9's order** (:func:`filing_gate`). An event's own 8-K is gated before rule 9's order is
  applied. If its strict replay at the event's D is not exactly one version, the event is input-excluded by that
  status (``NOT_VISIBLE`` → ``EXCLUDED_LATE_INPUT``; ``UNPROVEN``/``AMBIGUOUS``/``INCONSISTENT`` →
  ``EXCLUDED_UNKNOWN_AVAILABILITY``; two or more versions → ``EXCLUDED_REVISED_INPUT``), and it is never classed (b),
  below the floor or not eligible. Those classes need the identity-and-universe run at D to have read the filing,
  and a filing not proven visible by D was not in that run; classing it afterwards would use facts stored after D.
* **(b) Where a window-open receipt is sealed after a failed collector run** (:func:`seal_session`). The receipt is
  sealed at the first session S that meets both: S's scheduled collector run is ``OK`` (rule 3), and the final span
  that ends at S meets rule 2's 10 % limit and rule 5's conditions. The span always ends at the sealing session. A
  span that met the conditions at a session whose collector run failed is never sealed later; the failed session
  stays inside later spans as an ordinary session, its late 8-Ks counted as late.
* **(c) One "scheduled collector run", and "stored by the look"** (:func:`session_collector_status`,
  :func:`stored_by`). The collector polls every 15 minutes; the session's scheduled run is its **closing poll**,
  the poll that starts at or after 19:45 ET and before D. Session S's run is ``OK`` only if that poll ended ``OK``
  before D with gap-free coverage, and every poll that started from 5 minutes before the previous session's actual
  close up to D was gap-free (an acceptance from then on can have day 0 = S). A poll that crashed before it read the
  feed records no coverage and breaks nothing: the next poll reads back past it. An 8-K is **stored by** an instant
  L (a look, or a window-open seal) when a receipt from a qualified collector version with ``visible_by <= L`` saw
  a row of it; a row stored but not yet receipted at L counts as stored later and is reported.

Edge case (d), the sector of an event whose linking filers' SIC codes disagree or are missing, belongs to the
universe-and-identity run and is settled there.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

from analysis import d1_selection as S
from analysis import d1_visibility as V

RULES_VERSION = "d1-forward-rules-v2"

#: The closing poll: the scheduled poll that starts at or after this New York time and before D (20:00).
CLOSING_POLL_ET = time(19, 45)

OK = "OK"
FAILED = "FAILED"
NOT_RUN = "NOT_RUN"
#: A poll with a ``run_start`` and no ``run_end``: it was stopped before it ended.
STOPPED = "STOPPED"


# ---------------------------------------------------------------------------------------------- (a) the 8-K gate


def deadline_for(acceptance: datetime, cal: S.Calendar | None = None) -> tuple[date, datetime]:
    """An 8-K's day 0 and its decision deadline D (20:00 New York time on day 0's calendar date), UTC."""
    cal = cal or S.RegularCalendar()
    day0 = S.day0_for(acceptance, cal)
    return day0, datetime.combine(day0, S.DEADLINE_ET, tzinfo=S.ET).astimezone(UTC)


def filing_gate(vis: V.Visibility) -> str | None:
    """The exclusion an event takes from its own 8-K's strict replay at D, before rule 9's order; ``None`` when the
    8-K is available by D (exactly one version visible) and rule 9's order applies."""
    if vis.status == V.VISIBLE:
        return S.EXCLUDED_REVISED_INPUT if vis.revised else None
    return V.SELECTION_STATUS[vis.status]


# ---------------------------------------------------------------------------------------------- (c) the run


@dataclass(frozen=True)
class Poll:
    """One collector poll as its run record's ``run_end`` line states it (database clock instants)."""

    run_id: str
    mode: str  # "poll" (scheduled or manual feed poll) or "reconcile" (the daily-index backstop)
    started: datetime
    ended: datetime
    status: str  # OK, PARTIAL (some filings not stored), FAILED (the run stopped)
    continuous: bool | None  # None: the poll stopped before it read the feed, so it claims no coverage

    @classmethod
    def from_record(cls, rec: Mapping) -> Poll:
        return cls(rec["run_id"], rec["mode"], _ts(rec["started_db"]), _ts(rec["ended_db"]), rec["status"],
                   rec.get("continuous"))


def polls_from_records(records: Iterable[Mapping]) -> list[Poll]:
    """The collector's polls from its run record lines (``run_start``, ``coverage``, ``run_end``).

    A poll with a ``run_end`` is as that line states it. A poll that started and has no ``run_end`` was stopped (a
    kill, a crash, a lost machine): it counts as ``FAILED``, and its ``coverage`` line, when it wrote one, still
    counts. A stopped poll whose coverage line says ``continuous: false`` is a gap under ruling (c), even though it
    may already have moved the high-water mark, so the next poll is gap-free against the moved mark."""
    starts: dict[str, Mapping] = {}
    cover: dict[str, Mapping] = {}
    out: list[Poll] = []
    for r in records:
        kind = r.get("kind")
        if kind == "run_start":
            starts[r["run_id"]] = r
        elif kind == "coverage":
            cover[r["run_id"]] = r
        elif kind == "run_end":
            out.append(Poll.from_record(r))
    ended = {p.run_id for p in out}
    for run_id, s in starts.items():
        if run_id in ended:
            continue
        cov = cover.get(run_id)
        cont = None if cov is None else cov.get("continuous")
        t = _ts(s["started_db"])
        out.append(Poll(run_id, s["mode"], t, t, STOPPED, cont))
    return out


def _ts(v: str | datetime) -> datetime:
    t = v if isinstance(v, datetime) else datetime.fromisoformat(v)
    if t.tzinfo is None:
        raise ValueError("run record instants must be time-zone aware")
    return t.astimezone(UTC)


def _close(day: date, cal: S.Calendar) -> datetime:
    return datetime.combine(day, cal.close_time(day), tzinfo=S.ET).astimezone(UTC)


def _prev_session(day: date, cal: S.Calendar) -> date:
    d = day - timedelta(days=1)
    for _ in range(15):
        if cal.is_open(d):
            return d
        d -= timedelta(days=1)
    raise ValueError("no regular session within 15 days before the session")


@dataclass(frozen=True)
class SessionRun:
    session: date
    status: str  # OK, FAILED, NOT_RUN
    reason: str
    closing_run_id: str | None = None


def session_collector_status(polls: Iterable[Poll], session: date, cal: S.Calendar | None = None) -> SessionRun:
    """Whether session ``session``'s scheduled collector run ran (rule 3's counting cutoff; ruling (c))."""
    cal = cal or S.RegularCalendar()
    if not cal.is_open(session):
        raise ValueError(f"{session} is not a regular session")
    d = datetime.combine(session, S.DEADLINE_ET, tzinfo=S.ET).astimezone(UTC)
    window_from = datetime.combine(session, CLOSING_POLL_ET, tzinfo=S.ET).astimezone(UTC)
    since = _close(_prev_session(session, cal), cal) - S.ACCEPTANCE_MARGIN
    feed = sorted((p for p in polls if p.mode == "poll"), key=lambda p: (p.started, p.run_id))
    gaps = [p for p in feed if since <= p.started < d and p.continuous is False]
    closing = [p for p in feed if window_from <= p.started < d]
    if not closing:
        return SessionRun(session, NOT_RUN, "no poll started between 19:45 ET and D")
    good = [p for p in closing if p.status == OK and p.continuous is True and p.ended <= d]
    if gaps:
        return SessionRun(session, FAILED, f"poll {gaps[0].run_id} read the feed with a gap", None)
    if not good:
        last = closing[-1]
        why = ("ended after D" if last.ended > d else f"status {last.status}" if last.status != OK
               else "no gap-free coverage")
        return SessionRun(session, FAILED, f"closing poll {last.run_id}: {why}", last.run_id)
    return SessionRun(session, OK, "closing poll OK with gap-free coverage", good[-1].run_id)


def stored_by(receipts: Iterable[V.Receipt], cutoff: datetime, *, accepted_producers: Iterable[str]) -> set[str]:
    """The keys (accessions) a qualified receipt of ``d1_edgar_filings`` proves stored by ``cutoff`` (ruling (c))."""
    c = cutoff.astimezone(UTC)
    ok = frozenset(accepted_producers)
    return {r.key for r in receipts if r.store == "d1_edgar_filings" and r.producer_version in ok and r.seen_row_ids
            and r.visible_by.astimezone(UTC) <= c}


# ---------------------------------------------------------------------------------------------- (b) the seal


def seal_session(sessions: Sequence[date], span_meets: Mapping[date, bool],
                 collector: Mapping[date, str]) -> date | None:
    """The session a family's window-open receipt is sealed at (ruling (b)): the first of ``sessions`` (burn-in
    sessions, in order) whose scheduled collector run is ``OK`` and whose own final span, ending at it, meets rule
    2's limit and rule 5's conditions. ``span_meets`` is computed per session on the span ending there, never
    carried from an earlier session. ``None`` while no session qualifies."""
    for s in sessions:
        if collector.get(s) == OK and span_meets.get(s) is True:
            return s
    return None


# ---------------------------------------------------------------------------------------------- the price capture


#: A daily price capture "has run" (rule 7) when it ended with one of these statuses: ``PARTIAL`` stored only some
#: bars, which rule 7 counts as run; a bar it did not store is missing (rule 8).
CAPTURE_RAN = (OK, "PARTIAL")


@dataclass(frozen=True)
class Capture:
    """One daily price-capture run, as its ``run_end`` record states it (database clock)."""

    run_id: str
    mode: str
    started: datetime
    status: str
    scheduled: bool = False  # its timer started it (``--scheduled``); a run started by hand matures nothing

    @classmethod
    def from_record(cls, rec: Mapping) -> Capture:
        return cls(rec["run_id"], rec["mode"], datetime.fromisoformat(rec["started_db"]), rec["status"],
                   rec.get("scheduled") is True)


def maturing_capture(captures: Iterable[Capture], exit_session: date, cal: S.Calendar | None = None) -> Capture | None:
    """The capture that matures a horizon ending at ``exit_session`` (rule 7): the first scheduled ``daily``
    capture that started after 20:00 New York time on that session and ran (:data:`CAPTURE_RAN`). A capture that
    failed, a run started by hand, or a warm-up or other run matures nothing; the next scheduled daily capture that
    runs does. ``None`` until one has run."""
    cal = cal or S.RegularCalendar()
    if not cal.is_open(exit_session):
        raise ValueError(f"{exit_session} is not a regular session")
    after = datetime.combine(exit_session, S.DEADLINE_ET, tzinfo=S.ET).astimezone(UTC)
    ran = sorted((c for c in captures if c.mode == "daily" and c.scheduled and c.status in CAPTURE_RAN
                  and c.started.astimezone(UTC) > after), key=lambda c: c.started)
    return ran[0] if ran else None
