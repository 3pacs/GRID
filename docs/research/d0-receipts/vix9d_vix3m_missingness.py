"""Missing NYSE sessions in the stored VIX9D and VIX3M rows (GRID #1129 item 2). Counts and dates only.

Run the .sql beside this file in a read-only transaction, save it as CSV with a header, then:

    python vix9d_vix3m_missingness.py rows.csv > vix9d_vix3m_missingness.result.json

Needs ``exchange_calendars`` (its version is recorded). Every number in the result comes from comparing
sets of dates, never from equal counts. It describes what is stored now, not what GRID held on those days.
"""

from __future__ import annotations

import csv
import hashlib
import json
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

ACCEPTED_SOURCE = 5
ACCEPTED_STATUS = "SUCCESS"
SERIES = ("CBOE:VIX9D", "CBOE:VIX3M")
BACKFILL_DAY = "2026-03-26"


def summarise(rows: Iterable[Mapping[str, str]], sessions: Callable[[str, str], set[str]]) -> dict[str, Any]:
    """One summary per series. ``sessions(first, last)`` gives the expected session dates, both ends included."""
    by_series: dict[str, list[Mapping[str, str]]] = {s: [] for s in SERIES}
    for r in rows:
        by_series[r["series_id"]].append(r)
    out = {}
    for sid, all_rows in by_series.items():
        kept = [r for r in all_rows if int(r["source_id"]) == ACCEPTED_SOURCE and r["pull_status"] == ACCEPTED_STATUS]
        if not kept:
            raise ValueError(f"{sid}: no accepted rows")
        status: Counter[str] = Counter()
        source: Counter[str] = Counter()
        for r in all_rows:
            status[r["pull_status"]] += int(r["n_rows"])
            source[f"{r['source_id']} ({r['source_name']})"] += int(r["n_rows"])
        observed = {r["obs_date"] for r in kept}
        first, last = min(observed), max(observed)
        expected = sessions(first, last)
        out[sid] = {
            "all_rows_by_status": dict(sorted(status.items())),
            "all_rows_by_source": dict(sorted(source.items())),
            "first_date": first, "last_date": last,
            "observed_dates": len(observed), "expected_sessions": len(expected),
            "missing_sessions": sorted(expected - observed),
            "non_session_dates": sorted(observed - expected),
            "dates_with_more_than_one_row": sum(int(r["n_rows"]) > 1 for r in kept),
            "dates_with_differing_values": sum(int(r["n_values"]) > 1 for r in kept),
            "rows_dated_after_their_pull": sum(int(r["n_dated_after_pull"]) for r in kept),
            "dates_first_pulled_in_the_backfill": sum(r["first_pull_utc_date"] == BACKFILL_DAY for r in kept),
        }
    return out


def main(path: str) -> None:
    import exchange_calendars as xc

    cal = xc.get_calendar("XNYS", start="2009-01-02", end="2026-12-31")
    raw = Path(path).read_bytes()
    here = Path(__file__)
    json.dump({
        "query_sha256": hashlib.sha256(here.with_suffix(".sql").read_bytes()).hexdigest(),
        "code_sha256": hashlib.sha256(here.read_bytes()).hexdigest(),
        "rows_csv_sha256": hashlib.sha256(raw).hexdigest(),
        "calendar": f"exchange_calendars {xc.__version__} XNYS",
        "accepted": {"source_id": ACCEPTED_SOURCE, "pull_status": ACCEPTED_STATUS},
        "backfill_day_utc": BACKFILL_DAY,
        "limit": "What is stored now, not what GRID held on those days.",
        "series": summarise(csv.DictReader(raw.decode().splitlines()),
                            lambda a, b: {d.date().isoformat() for d in cal.sessions_in_range(a, b)}),
    }, sys.stdout, indent=1)
    print()


if __name__ == "__main__":
    main(sys.argv[1])
