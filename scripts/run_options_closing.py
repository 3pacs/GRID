#!/usr/bin/env python3
"""One schwab-mode capture of SPY's option chain in the last minutes of the regular session.

    python3 scripts/run_options_closing.py        # what grid-options-closing.service runs

Why (2026-12-08): two things read "the last chain of the day":

* ``options_snapshots`` (the view shows the newest batch of a ticker and day);
* ``options_daily_signals.spot_price``, which each run overwrites.

What that last capture was has changed twice. To 2026-11-06 (Yahoo) it was
taken after the close and its spot was the regular close. From 2026-11-11 to
11-19 (Cboe) it was taken after the close, 17:06 to 18:56 New York, and its
spot was an after-hours price. Since 2026-11-23 (Schwab) nothing is requested
after the cash close (``ingestion/options_schwab.py``: a price cannot be dated
to the regular session then) and the writers that capture SPY run on UTC slots
and scheduler passes, so it has landed between 14:23 and 15:33 New York (12:43
on the 11-27 half day).

The GEX-levels v1 paper log (the pinned release on grid-svr; this repository's
engine has since moved SPY's spot to the verified prior close) reads both at the
next pre-open and excludes the
session (``ref_mismatch``) when that spot is more than 0.25% from the previous
close. Nine of its ten excluded sessions are ``ref_mismatch``: five read a Cboe
evening capture, four a Schwab afternoon one
(``docs/paper_log/gex-levels-v1-note-20261208-ref-mismatch.md``). Measured on
23 sessions (2026-11-02 to 12-07), in-session captures against the session's
own close: 0 of 10 taken from 15:40 were more than 0.25% away, 8 of 34 taken
15:00 to 15:20, 36 of 73 taken 12:00 to 14:00.

What it does: inside the closing window only (``WINDOW_OPENS_BEFORE_CLOSE`` to
``WINDOW_SHUTS_BEFORE_CLOSE`` before the cash close of a session day, so 15:52
to 15:58 New York, or 12:52 to 12:58 on a half day), one
``OptionsPuller.pull_all`` for ``CLOSING_TICKERS`` with
``capture_source="options_closing"``. That is one Schwab ``/chains`` call for
SPY. It is a subset writer, like GEM and the oracle forward pass: no Yahoo
name, no tail cursor, no catalog publication, no hand-off. Everything
``pull_all`` enforces in schwab mode still applies: the shared call ledger's
429 hold (which this runner waits out when it ends inside the window, below),
this writer's own 45-minute gap, the cash-close cut-off, the regular-session
dating of the spot, the provenance labels.

It is never the first Schwab batch of SPY's day (``first_schwab_batch_refusal``):
a day with a Schwab batch is hidden from ordinary readers, so on a day that has
none this capture would hide a row they can see. It is written only where a
Schwab batch is already registered, asked inside the write transaction.

Request time is not source time, so two more checks stand between a request
and a published batch (review of 2026-12-09):

* the window is checked twice more: again once the lock, the engine and the
  writer policy are in hand, immediately before the puller is called (a slow
  start must not send a request after the window shut), and once more on the
  response, by the time it was received;
* the chain's own clock is checked (``source_refusal``): the underlying's
  last trade must be dated, inside the regular session, at most
  ``MAX_SOURCE_AGE`` older than the moment the response was received, not
  ahead of it by more than ``MAX_SOURCE_AHEAD``, and Schwab must not have
  flagged the response delayed. The puller alone admits any trade of the
  same session and only records the delayed flag.

A refusal by either is made before anything is registered: the ticker is
SKIPPED with the reason and no batch, row or signal is written.

Waiting out the ledger's 429 hold (2026-12-11). After any client's 429 the
shared ledger holds every Schwab writer for ``RATE_LIMIT_HOLD_SECONDS`` (10
minutes then; 2 since 2026-12-12, below), and this runner used to ask once, at 15:54:02, and give up. Its first
real run did exactly that: gex-watch's quote leg had been refused at 20:45:15Z,
so the hold stood through 20:55:15Z, 73 seconds after the timer fired, and SPY
was SKIPPED with four minutes of window left. On the eight sessions 2026-12-02
to 12-11 a 429 fell in the ten minutes before 15:54 on six, five of them
between 20:45:02Z and 20:46:30Z. So the runner now waits (``await_rate_limit_hold``):
with the lock in hand and before the engine, it reads when the hold ends and,
if that is at least ``LAST_START_BEFORE_SHUT`` before the window shuts, sleeps
until ``HOLD_RELEASE_MARGIN`` after it and reads again (a 429 logged meanwhile
moves the end). Under the 10-minute hold that reached five of those six
sessions; the sixth (a 429 at 20:50:00Z) outlasted the window.

The wait does not touch the hold: nothing is requested while it stands, and
the puller still asks ``schwab_capture_hold`` immediately before the request,
so the wait can only delay this runner's one call. Every check
that used to run after the lock (writer policy, the request boundary, the
response's own clock) runs after the wait, unchanged. The wait reads the ledger
and the clock only: no request, no database, no write.

The 30 seconds are a limit on the start, not only on the plan. A run that
waited is asked again at the request boundary, of the same reading of the clock
as the boundary's own check (``late_start_after_wait``): if the sleep overran,
or the engine or the policy read took the run past ``LAST_START_BEFORE_SHUT``
before the window shuts, nothing is requested and the run is REFUSED with one
fixed reason, its ``hold_wait`` kept. A run that never waited is not asked: it
may still start up to the window's end, as before.

The 2-minute hold (2026-12-12, the owner's ruling; the measurements are in
``ingestion/options_schwab.py`` beside ``RATE_LIMIT_HOLD_SECONDS``). Under it
none of those six sessions holds the 15:54 run at all: only a refusal after
15:52 does, its hold ends by 15:56:02, and the wait above covers it. A 429
logged during the wait moves the end and is waited out too while the start
still fits; one that carries the end past 15:57:28 is ``outlasts_window`` and a
SKIPPED run, as before. Nothing else in this runner changed.

When the request is sent (2026-12-12). The Schwab client holds a ``/chains``
request back while the clock is in its busy part (the first 15 seconds of a
minute, the first 40 of a minute divisible by five; the measurements are in
``ingestion/options_schwab.py`` beside ``CHAINS_BUSY_SECONDS``). So the 15:54:02
run sends at 15:54:15, and a run released by a hold at 15:55:17 sends at
15:55:40. This runner hands the client the limit its boundary applied
(``latest_send``: before the window's end, or by ``LAST_START_BEFORE_SHUT``
before it for a run that waited), and the client asks it again of the clock,
read last, after a fresh read of the ledger. A busy part that ends after the
limit is not waited for; a sleep that overran, a ledger read that took the
clock past the limit or into a busy part, or a 429 logged meanwhile, sends
nothing. Each is a SKIPPED run with the reason in ``request_withheld``, no
request made. The boundary at exactly 15:58:00 is one of them: its request
used to be sent, and its response, arriving after the window, was refused by
``source_refusal``.

One longer expiry (2026-12-29). The response reaches 41 days out and the capture keeps its nearest 12
expiries. The nearest expiry at least 35 days out is kept as well, from the same response and with no
further request, as a separate batch that never ranks as the day's latest
(``ingestion/options_long_expiry.py``). The JSON line reports it under ``long_expiry``. It takes no
time from the capture: with less than ``LONG_EXPIRY_MIN_SLACK`` to the last send the run leaves it out,
and its write ends ``LONG_EXPIRY_MAX_SECONDS`` after it began or ``LONG_EXPIRY_LAST_SECOND`` into the
run, whichever is first, well before the unit's ``TimeoutStartSec``.

It does not capture after the close and does not change what any reader does.
A run the ledger holds past the window, one a check above refuses, or one that
fails, leaves the day's earlier capture as the last one, which is the state
before this runner existed.

Refusals before any request, all exit 0 with one ``OPTIONS_CLOSING`` JSON line
and no provider touched. The first three also touch no database or lock: not
in schwab mode (GRID_OPTIONS_PRIMARY_PROVIDER is not schwab,
GRID_OPTIONS_SCHWAB_READERS is not admin-only, or the selector did not choose
schwab); not a session day; outside the closing window. A second run while one
holds the lock file also exits 0. So does a run that
GRID_OPTIONS_AUTOMATIC_WRITER_POLICY refuses (``automatic_options_capture_guard``
with no writer: under ``daily_scheduler`` every secondary writer is refused,
this one included), and a run whose window shut while it was starting ("at the
request boundary"). A source refusal is also exit 0: the JSON line carries
``source_refused`` and the item is SKIPPED.

Exit status: 0 for every outcome except FAILED (no ticker succeeded), which is
1 so the unit shows red; an unexpected error propagates (non-zero).
"""

from __future__ import annotations

import argparse
import fcntl
import json
import math
import os
import sys
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

CLOSING_CAPTURE_SOURCE = "options_closing"
# Schwab core names only (ingestion.options.EQUITY_TICKERS): one /chains call each, on the
# allowance shared with the live quote recorder. SPY is the chain the GEX-levels paper log reads.
CLOSING_TICKERS: tuple[str, ...] = ("SPY",)
# The window, measured back from the session's cash close. The timer fires 6 minutes before it.
# Opens: a capture this late was within 0.25% of the close on every measured session (docstring).
# Shuts: the 110 Schwab SPY batches registered 2026-11-23 to 12-08 took 2.9 to 20.6 s from start
# to completion (median 3.7 s; 3,290 to 4,622 rows), so 2 minutes keeps a slow one inside the
# regular session, where the puller can still date its spot.
WINDOW_OPENS_BEFORE_CLOSE = timedelta(minutes=8)
WINDOW_SHUTS_BEFORE_CLOSE = timedelta(minutes=2)
# The chain's own clock. On the 110 Schwab SPY batches registered 2026-11-23 to 12-08 the underlying's
# last trade was between 3.3 s after and 2.5 s before the capture's start, and none was flagged delayed.
# 30 s admits every one of them several times over and refuses a 15-minute delayed feed outright.
MAX_SOURCE_AGE = timedelta(seconds=30)
MAX_SOURCE_AHEAD = timedelta(seconds=5)     # clock skew between this host and the provider
SOURCE_PROVIDER = "schwab"
LOCK_FILE_DEFAULT = "~/.local/state/grid/options_closing.lock"
# Waiting out the shared ledger's 429 hold (docstring). The puller's own check holds while
# t_429 >= now - RATE_LIMIT_HOLD_SECONDS, so it is free strictly after the end this runner reads;
# the margin covers that boundary and the time from this read to the puller's.
HOLD_RELEASE_MARGIN = timedelta(seconds=2)
# No wait that would start the request later than this before the window shuts. A Schwab SPY batch
# took up to 20.6 s from start to completion (above), and the response must be received inside the
# window (source_refusal), so a later start would spend the call on a response that is refused.
# The unit's TimeoutStartSec (5 minutes from 15:54:00) ends the run at 15:59:00; the latest start a
# wait can produce is 15:57:30. It bounds the plan (await_rate_limit_hold) and, for a run that
# waited, the moment of the request itself (late_start_after_wait).
LAST_START_BEFORE_SHUT = timedelta(seconds=30)
# Each read either returns or sleeps to a hold's end, so more reads than this means 429s kept
# arriving. The run then goes on unwaited and the puller's own check skips it.
MAX_HOLD_READS = 6
# The longer expiry (docstring). Its ordinal is one statement held to 1 s, taken before the request,
# so it is taken only with this much left before the last send. Its write comes after the closing
# batch: 20 s is about ten times what some 660 single-row inserts should need, and 4 minutes into
# the run leaves the last minute of the unit's TimeoutStartSec for the report.
LONG_EXPIRY_MIN_SLACK = timedelta(seconds=10)
LONG_EXPIRY_MAX_SECONDS = 20.0
LONG_EXPIRY_LAST_SECOND = 240.0


def lock_file() -> Path:
    """GRID_OPTIONS_CLOSING_LOCK_FILE, else beside the other schwab-mode state files."""
    return Path(os.getenv("GRID_OPTIONS_CLOSING_LOCK_FILE", "").strip() or LOCK_FILE_DEFAULT).expanduser()


def window(moment: datetime) -> tuple[datetime, datetime] | None:
    """(opens, shuts) of the closing window on ``moment``'s New York day, or None when it is not a session day."""
    from ingestion import options, options_schwab
    from ingestion.market_calendar import is_market_open

    day = moment.astimezone(options._EQUITY_TZ).date()
    if not is_market_open(day):
        return None
    close = options_schwab.regular_session(day)[1]
    return close - WINDOW_OPENS_BEFORE_CLOSE, close - WINDOW_SHUTS_BEFORE_CLOSE


def refusal(moment: datetime) -> str | None:
    """Why this runner must not run at ``moment``, or None. Reads the environment and the calendar only."""
    from ingestion import options

    if os.getenv("GRID_OPTIONS_PRIMARY_PROVIDER", "").strip().lower() != "schwab":
        return "not in schwab mode: GRID_OPTIONS_PRIMARY_PROVIDER is not schwab"
    if os.getenv("GRID_OPTIONS_SCHWAB_READERS", "").strip().lower() != "admin-only":
        return "not in schwab mode: GRID_OPTIONS_SCHWAB_READERS is not admin-only"
    if options.options_primary_provider() != "schwab":
        return "not in schwab mode: the provider selector did not choose schwab"
    if any(ticker not in options.EQUITY_TICKERS for ticker in CLOSING_TICKERS):
        return "a closing ticker is not a Schwab core name"
    span = window(moment)
    if span is None:
        return "not a session day"
    opens, shuts = span
    if not opens <= moment <= shuts:
        # Each time is converted before it is labelled, whatever zone the value came in.
        new_york, utc = options._EQUITY_TZ, timezone.utc
        return (f"outside the closing window ({opens.astimezone(new_york):%H:%M:%S} to"
                f" {shuts.astimezone(new_york):%H:%M:%S} New York,"
                f" {opens.astimezone(utc):%H:%M:%S}Z to {shuts.astimezone(utc):%H:%M:%S}Z;"
                f" now {moment.astimezone(utc):%H:%M:%S}Z)")
    return None


def source_refusal(quote: Any, received: datetime) -> str | None:
    """Why a chain whose first response carries ``quote``, received at ``received``, must not be published, or None.

    This is the closing writer's ``source_gate`` (``OptionsPuller.pull_all``). It reads the response's own
    clock, not the request's: a code is returned for a response received outside the closing window, for a
    provider other than Schwab, for a response flagged delayed, for an underlying trade that is undated or
    outside the regular session, ahead of ``received`` by more than ``MAX_SOURCE_AHEAD``, or older than
    ``MAX_SOURCE_AGE``. Unknown is refused: a missing or malformed field never passes.
    """
    span = window(received)
    if span is None or not span[0] <= received <= span[1]:
        return "closing_response_outside_window"
    meta = quote.get("clockMetadata") if isinstance(quote, Mapping) else None
    if not isinstance(meta, Mapping) or meta.get("provider") != SOURCE_PROVIDER:
        return "closing_source_not_schwab"
    if meta.get("provider_delayed") is not False:
        return "closing_source_delayed"
    traded = quote.get("regularMarketTime")
    if (meta.get("underlying_trade_in_regular_session") is not True or isinstance(traded, bool)
            or not isinstance(traded, (int, float)) or not math.isfinite(traded)):
        return "closing_source_undated"
    try:
        source = datetime.fromtimestamp(traded, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return "closing_source_undated"
    if source - received > MAX_SOURCE_AHEAD:
        return "closing_source_ahead_of_clock"
    if received - source > MAX_SOURCE_AGE:
        return "closing_source_stale"
    return None


def _acquire(path: Path) -> int | None:
    """An exclusive non-blocking flock on ``path`` (created 0600), or None when another run holds it."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def _release(fd: int) -> None:
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _report(payload: dict[str, Any]) -> None:
    print("OPTIONS_CLOSING " + json.dumps(payload, sort_keys=True, default=str), flush=True)


def await_rate_limit_hold(now: Callable[[], datetime], sleep: Callable[[float], None],
                          hold_until: Callable[[float], float | None] | None = None) -> dict[str, Any]:
    """Wait, inside the closing window only, for the shared ledger's 429 hold to end. Says what happened.

    ``outcome`` is one of:

    * ``none``: no hold stood at the first read; nothing was waited for;
    * ``ended``: a hold stood, the runner slept past its end, and the next read found none;
    * ``outlasts_window``: the hold ends later than ``LAST_START_BEFORE_SHUT`` before the window shuts,
      so there was no wait (or no further wait) and the puller will skip the capture;
    * ``window_shut``: the clock was outside the window at a read (the request boundary refuses next);
    * ``still_held``: ``MAX_HOLD_READS`` reads each found a hold.

    Whatever the outcome the caller goes on to the same checks as before, and the puller asks the
    ledger again before any request: this function decides nothing and requests nothing. ``waits`` is
    how many times it slept (a run with any is held to ``late_start_after_wait`` at the request
    boundary); ``waited_seconds`` is the clock's own difference; ``hold_through`` is the last end read
    (UTC), or None.
    """
    from ingestion import options_schwab

    read_end = hold_until if hold_until is not None else options_schwab.schwab_rate_limit_hold_until
    started = now()
    through: datetime | None = None
    reads = waits = 0

    def result(outcome: str, moment: datetime) -> dict[str, Any]:
        return {"outcome": outcome, "reads": reads, "waits": waits,
                "waited_seconds": round(max(0.0, (moment - started).total_seconds()), 1),
                "hold_through": through.strftime("%Y-%m-%dT%H:%M:%SZ") if through is not None else None}

    while reads < MAX_HOLD_READS:
        moment = now()
        span = window(moment)
        if span is None or not span[0] <= moment <= span[1]:
            return result("window_shut", moment)
        reads += 1
        end = read_end(moment.timestamp())
        if end is None:
            return result("none" if through is None else "ended", moment)
        if isinstance(end, bool) or not isinstance(end, (int, float)) or not math.isfinite(end):
            return result("outlasts_window", moment)       # an end that cannot be read is not waited for
        try:
            through = datetime.fromtimestamp(end, timezone.utc)
        except (OverflowError, OSError, ValueError):
            return result("outlasts_window", moment)
        resume = through + HOLD_RELEASE_MARGIN
        if resume > span[1] - LAST_START_BEFORE_SHUT:
            return result("outlasts_window", moment)
        # A hold that stands ends at or after this moment, so the pause is at least the margin.
        waits += 1
        sleep(max((resume - moment).total_seconds(), HOLD_RELEASE_MARGIN.total_seconds()))
    return result("still_held", now())


LATE_START_AFTER_WAIT = "after a waited hold, later than the last start a wait may produce"


def late_start_after_wait(moment: datetime) -> str | None:
    """Why a run that waited must not send its request at ``moment``, or None.

    ``await_rate_limit_hold`` plans a start no later than ``LAST_START_BEFORE_SHUT`` before the window
    shuts. A plan is not a start: the sleep can overrun and the engine and the policy read take time.
    So the limit is asked again at the request boundary, of the moment the boundary itself read. The
    reason is one fixed text. A run that never waited is not asked: it may start up to the window's end,
    as it always could.
    """
    span = window(moment)
    if span is None or moment > span[1] - LAST_START_BEFORE_SHUT:
        return LATE_START_AFTER_WAIT
    return None


FIRST_SCHWAB_BATCH = "closing_would_be_the_days_first_schwab_batch"


def first_schwab_batch_refusal(conn: Any, ticker: str, snap_date: str) -> str | None:
    """Refuse to be the first Schwab batch of ``ticker``'s day. None when the capture may be written.

    A day with a Schwab batch is hidden from ordinary readers
    (``store/options_provenance.py``). On a day that already has one, this
    capture changes nothing for them. On a day that has none (the afternoon
    captures missed, or came from another provider) it would be the batch that
    hides the day: a row they could read would vanish and their queries would
    answer from an older date. So it is written only where a Schwab batch is
    already registered, asked with the readers' own predicate, inside the write
    transaction.
    """
    from store.options_provenance import schwab_batch_on_day

    return None if schwab_batch_on_day(conn, ticker, snap_date) else FIRST_SCHWAB_BATCH


def reserve_long_expiry(puller: Any) -> dict[str, int]:
    """An ordinal per closing ticker for its longer expiry, taken before the capture's own so it never ranks above it.

    Empty when the database does not answer: the capture goes on, and stores no longer expiry.
    """
    from config import log
    from ingestion.options_long_expiry import reserve_ordinal

    try:
        return {ticker: reserve_ordinal(puller.engine) for ticker in CLOSING_TICKERS}
    except Exception as exc:
        log.warning("options-closing: no ordinal for the longer expiry ({kind})", kind=type(exc).__name__)
        return {}


def keep_long_expiries(puller: Any, results: Any, reserved: Mapping[str, int], *, began: float) -> dict[str, Any]:
    """Keep one longer expiry from each stored capture's own response (``ingestion/options_long_expiry.py``).

    Runs after the closing batch has committed and requests nothing. Whatever goes wrong is reported and leaves the
    capture, its result and the exit status as they are. ``began`` is the run's start on ``time.monotonic()``.
    """
    from config import log
    from ingestion.options_long_expiry import keep_long_expiry

    deadline = min(time.monotonic() + LONG_EXPIRY_MAX_SECONDS, began + LONG_EXPIRY_LAST_SECOND)
    kept: dict[str, Any] = {}
    for item in results:
        ticker = item.get("ticker")
        if item.get("status") != "SUCCESS":
            continue
        if ticker not in reserved:
            kept[ticker] = {"status": "NOT_STORED", "reason": "no_ordinal_reserved"}
            continue
        try:
            kept[ticker] = keep_long_expiry(puller.engine, puller._yahoo.schwab, item, reserved[ticker], deadline)
        except Exception as exc:
            log.warning("options-closing: longer expiry not stored ({kind}); the closing capture stands",
                        kind=type(exc).__name__)
            kept[ticker] = {"status": "FAILED", "reason": type(exc).__name__}
    return kept


def main(argv: list[str] | None = None, *, engine: Any = None,
         now: Callable[[], datetime] | None = None,
         sleep: Callable[[float], None] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__.split("\n\n")[0]).parse_args(argv)

    from config import log
    from ingestion import options

    began = time.monotonic()
    moment = (now or options._utc_now)()
    why = refusal(moment)
    if why is not None:
        log.info("options-closing: {why}; nothing to do", why=why)
        _report({"status": "REFUSED", "reason": why})
        return 0

    fd = _acquire(lock_file())
    if fd is None:
        log.warning("options-closing: another run holds {p}; nothing to do", p=lock_file())
        _report({"status": "REFUSED", "reason": "another closing run holds the lock"})
        return 0
    try:
        # Before the engine: the wait reads the ledger and the clock only, and every check below
        # (policy, request boundary, the puller's own ledger read) then runs after it, as before.
        waited = await_rate_limit_hold(now or options._utc_now, sleep or time.sleep)
        held = {} if waited["outcome"] == "none" else {"hold_wait": waited}
        if held:
            log.info("options-closing: the shared ledger's 429 hold: {o} after {s} s (through {t})",
                     o=waited["outcome"], s=waited["waited_seconds"], t=waited["hold_through"])
        if engine is None:
            from db import get_engine

            engine = get_engine()
        # The owner's automatic-writer policy applies to this writer as to any secondary one.
        guarded = options.automatic_options_capture_guard(engine)
        if guarded is not None:
            log.info("options-closing: writer policy refused the run ({why})", why=guarded.get("reason"))
            _report({"status": "REFUSED", "reason": f"writer policy: {guarded.get('reason')}",
                     "policy_result": guarded, **held})
            return 0
        # The request boundary: the lock, the engine and the policy read took time. The clock is read again
        # and every refusal re-applied, so a slow start cannot send a request after the window shut.
        boundary = (now or options._utc_now)()
        why = refusal(boundary)
        if why is None and waited["waits"]:
            # A run that waited is held to the wait's own limit at the moment it would send, on the
            # same reading of the clock: the plan was a start by then, and a late wake or a slow
            # engine or policy read must not turn it into a later one (review of 2026-12-11).
            why = late_start_after_wait(boundary)
        if why is not None:
            log.info("options-closing: {why} at the request boundary; nothing requested", why=why)
            _report({"status": "REFUSED", "reason": f"at the request boundary: {why}", **held})
            return 0
        log.info("options-closing: {t} in the closing window, writer {w}",
                 t=",".join(CLOSING_TICKERS), w=CLOSING_CAPTURE_SOURCE)
        # The limit the boundary just applied, handed to the client that sends: it may hold the
        # request back for the busy part of the clock, and asks this again of the clock it reads
        # immediately before sending. A run that waited for a hold keeps the wait's own limit.
        shuts = window(boundary)[1]
        puller = options.OptionsPuller(db_engine=engine)
        last_send = shuts - LAST_START_BEFORE_SHUT if waited["waits"] else shuts
        slack = last_send - (now or options._utc_now)()
        reserved = reserve_long_expiry(puller) if slack >= LONG_EXPIRY_MIN_SLACK else {}
        results = puller.pull_all(
            tickers=list(CLOSING_TICKERS),
            capture_source=CLOSING_CAPTURE_SOURCE,
            source_gate=source_refusal,
            publish_gate=first_schwab_batch_refusal,
            latest_send=last_send,
            # The window's end is itself too late to send; the last start after a wait is not.
            latest_send_exclusive=not waited["waits"],
        )
        long_expiry = keep_long_expiries(puller, results, reserved, began=began)
        summary = results.summary
        withheld = sorted({str(item.get("reason")) for item in results if item.get("request_withheld")})
        if withheld:
            log.info("options-closing: request withheld at the moment of sending ({why}); nothing requested",
                     why=", ".join(withheld))
        refused = sorted({str(item.get("reason")) for item in results if item.get("source_refused")})
        if refused:
            log.warning("options-closing: source refused ({why}); nothing published, the earlier capture stays",
                        why=", ".join(refused))
        unpublished = sorted({str(item.get("reason")) for item in results if item.get("publish_refused")})
        if unpublished:
            log.warning("options-closing: not published ({why}); the day is left as it was", why=", ".join(unpublished))
        _report({"tickers": list(CLOSING_TICKERS), "writer": CLOSING_CAPTURE_SOURCE,
                 "items": [{k: item.get(k) for k in ("ticker", "status", "reason", "provider", "rows_inserted")}
                           for item in results],
                 "source_refused": refused,
                 "publish_refused": unpublished,
                 "request_withheld": withheld,
                 "long_expiry": long_expiry,
                 **held,
                 **summary})
        return 1 if summary["status"] == "FAILED" else 0
    finally:
        _release(fd)


if __name__ == "__main__":
    sys.exit(main())
