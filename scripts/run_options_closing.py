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

The GEX-levels v1 paper log reads both at the next pre-open and excludes the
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
429 hold, this writer's own 45-minute gap, the cash-close cut-off, the
regular-session dating of the spot, the provenance labels.

It does not capture after the close and does not change what any reader does.
A run the ledger holds, or one that fails, leaves the day's earlier capture as
the last one, which is the state before this runner existed.

Refusals, all exit 0 with one ``OPTIONS_CLOSING`` JSON line and no provider,
database or lock touched: not in schwab mode (GRID_OPTIONS_PRIMARY_PROVIDER is
not schwab, GRID_OPTIONS_SCHWAB_READERS is not admin-only, or the selector did
not choose schwab); not a session day; outside the closing window. A second
run while one holds the lock file also exits 0, and so does a run that
GRID_OPTIONS_AUTOMATIC_WRITER_POLICY refuses (``automatic_options_capture_guard``
with no writer: under ``daily_scheduler`` every secondary writer is refused,
this one included).

Exit status: 0 for every outcome except FAILED (no ticker succeeded), which is
1 so the unit shows red; an unexpected error propagates (non-zero).
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import sys
from collections.abc import Callable
from datetime import datetime, timedelta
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
LOCK_FILE_DEFAULT = "~/.local/state/grid/options_closing.lock"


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
        return (f"outside the closing window ({opens:%H:%M:%S}Z to {shuts:%H:%M:%S}Z; "
                f"now {moment:%H:%M:%S}Z)")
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


def main(argv: list[str] | None = None, *, engine: Any = None,
         now: Callable[[], datetime] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__.split("\n\n")[0]).parse_args(argv)

    from config import log
    from ingestion import options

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
        if engine is None:
            from db import get_engine

            engine = get_engine()
        # The owner's automatic-writer policy applies to this writer as to any secondary one.
        guarded = options.automatic_options_capture_guard(engine)
        if guarded is not None:
            log.info("options-closing: writer policy refused the run ({why})", why=guarded.get("reason"))
            _report({"status": "REFUSED", "reason": f"writer policy: {guarded.get('reason')}",
                     "policy_result": guarded})
            return 0
        log.info("options-closing: {t} in the closing window, writer {w}",
                 t=",".join(CLOSING_TICKERS), w=CLOSING_CAPTURE_SOURCE)
        results = options.OptionsPuller(db_engine=engine).pull_all(
            tickers=list(CLOSING_TICKERS),
            capture_source=CLOSING_CAPTURE_SOURCE,
        )
        summary = results.summary
        _report({"tickers": list(CLOSING_TICKERS), "writer": CLOSING_CAPTURE_SOURCE,
                 "items": [{k: item.get(k) for k in ("ticker", "status", "reason", "provider", "rows_inserted")}
                           for item in results],
                 **summary})
        return 1 if summary["status"] == "FAILED" else 0
    finally:
        _release(fd)


if __name__ == "__main__":
    sys.exit(main())
