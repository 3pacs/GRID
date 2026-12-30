"""Forward D1: the days whose reconcile is still owed (GRID #1129).

``grid-d1-edgar-reconcile`` compares yesterday's collected filings with the SEC's daily form index. The SEC can publish
an index late: the one for 2026-12-29 was not there at 06:15 New York time the next morning, nor at noon. The unit only
ever asked for yesterday, so no later run came back to that day, and a filing the polls missed stayed missing.

A day is **owed** when all of this holds:

- it is a weekday, not a US federal holiday, and not a day the SEC announced EDGAR closed (``EDGAR_CLOSED``): the SEC
  publishes no index for the others. A day the market is closed and EDGAR is open (Good Friday) counts;
- it is not before the first day a reconcile was recorded for;
- no reconcile of it ended ``OK``. ``PARTIAL`` keeps what it stored, but a filing or a receipt of it failed, so the day
  is tried again.

The unit runs the collector for yesterday first, then for each owed day of the last ``LOOKBACK_DAYS`` days, oldest
first (``Owed.automatic``). The cap bounds the retries, not the debt: an older day stays owed until a hand run of it ends
``OK`` (``Owed.by_hand``). The morning check is red while any day is owed, and names both kinds. This module only reads
the collector's run records; the qualified collector does the work, unchanged. A filing a late reconcile stores keeps
its own receipt time, so it reads as late (rule 3), as after a hand run.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from pandas.tseries.holiday import USFederalHolidayCalendar

from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import store as ST

LOOKBACK_DAYS = 14

#: Trading days the SEC announced EDGAR would be closed, each with the announcement read before it was entered here.
#: A day that is not listed stays red: the records alone cannot tell a closed EDGAR from a feed that stopped.
EDGAR_CLOSED: dict[date, str] = {
    date(2026, 12, 24): ("https://www.sec.gov/submit-filings/edgar-news-announcements/"
                         "edgar-will-be-closed-dec-24-2026-dec-25-2026"),
}


@dataclass(frozen=True)
class Owed:
    """The owed days, each list oldest first."""

    automatic: tuple[date, ...] = ()
    by_hand: tuple[date, ...] = ()

    def __bool__(self) -> bool:
        return bool(self.automatic or self.by_hand)


def owed(root: Path, before: date) -> Owed:
    """The owed days before ``before`` (module docstring)."""
    runs = [(date.fromisoformat(r["day"]), r.get("status"))
            for r in ST.read_records(root, EC.PRODUCER, ["run_start", "run_end"])
            if r.get("mode") == "reconcile" and r.get("day")]
    if not runs:
        return Owed()
    start = min(d for d, _ in runs)
    done = {d for d, status in runs if status == "OK"}
    holidays = {t.date() for t in USFederalHolidayCalendar().holidays(pd.Timestamp(start), pd.Timestamp(before))}
    days = [d for d in (start + timedelta(days=i) for i in range((before - start).days))
            if d.weekday() < 5 and d not in done and d not in holidays and d not in EDGAR_CLOSED]
    cap = before - timedelta(days=LOOKBACK_DAYS)
    return Owed(tuple(d for d in days if d >= cap), tuple(d for d in days if d < cap))


def main(argv: Iterable[str] | None = None, *, root: Path | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.reconcile_owed",
                                 description="Print the days the unit catches up, oldest first. Older owed days, "
                                             "which need a hand run, go to stderr.")
    ap.add_argument("--before", required=True, type=date.fromisoformat, help="only days before this one")
    args = ap.parse_args(list(argv) if argv is not None else None)
    got = owed(root or ST.run_dir(), args.before)
    if got.by_hand:
        print("needs a hand run: " + ", ".join(d.isoformat() for d in got.by_hand), file=sys.stderr)
    for d in got.automatic:
        print(d.isoformat())
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
