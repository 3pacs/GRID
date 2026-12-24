"""Treasury quarterly refunding dates for the market-state record (rule treasury-calendar/1, #1310).

Two releases each quarter move Treasury supply expectations: the borrowing estimates and, two days later, the
quarterly refunding statement. Neither follows a rule, so ``flow_calendar`` cannot derive them. They come from
``config/treasury_refunding_schedule.json``, entered by hand from Treasury's published schedule.

* **Dates only.** Treasury states the day and no time of day for a coming release. Every reading carries
  ``release_time: null``; the usual time of an earlier quarter is never filled in, so a reader cannot take a release
  as published by some hour of its day.
* **Known from the day after entry.** ``entered_on`` is a day, not an instant, so a date counts only for a record
  dated after it. A backfilled record for an earlier day reads ``unknown``, never a date GRID did not hold yet.
* **The list ends each quarter.** Treasury names the next days when it publishes the current ones. A kind with no date
  after ``as_of`` is listed in ``ended`` and the status is ``partial`` or ``stale``, so the missing dates are visible.

The auction schedule is not here: an auction day is not a refunding release.

Pure apart from :func:`load_schedule`, which reads the config file.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

TREASURY_RULE = "treasury-calendar/1"
SCHEDULE_VERSION = "treasury-refunding-schedule/1"
SCHEDULE_FILE = Path(__file__).resolve().parents[2] / "config" / "treasury_refunding_schedule.json"
KINDS: tuple[str, ...] = ("treasury_borrowing_estimates", "treasury_quarterly_refunding")
BASIS = "Treasury's published schedule, entered by hand; day only, no release time stated"


@dataclass(frozen=True)
class ScheduledRelease:
    kind: str
    day: date
    entered_on: date
    url: str


def parse_schedule(doc: dict[str, Any]) -> tuple[ScheduledRelease, ...]:
    """The file's rows in date order; ValueError on anything that is not a clean dated row."""
    if doc.get("version") != SCHEDULE_VERSION:
        raise ValueError(f"not a {SCHEDULE_VERSION} file: {doc.get('version')!r}")
    out = []
    for row in doc.get("releases") or []:
        if row.get("kind") not in KINDS:
            raise ValueError(f"unknown release kind {row.get('kind')!r}")
        if not str(row.get("url") or "").startswith("https://home.treasury.gov/"):
            raise ValueError(f"{row['kind']}: the source is not a Treasury page")
        rel = ScheduledRelease(row["kind"], date.fromisoformat(row["date"]), date.fromisoformat(row["entered_on"]),
                               row["url"])
        if rel.day.weekday() >= 5:
            raise ValueError(f"{rel.kind} {rel.day} is on a weekend")
        out.append(rel)
    if not out:
        raise ValueError("the Treasury schedule holds no release")
    if len({(r.kind, r.day) for r in out}) != len(out):
        raise ValueError("a release is listed twice")
    return tuple(sorted(out, key=lambda r: (r.day, r.kind)))


def load_schedule(path: Path = SCHEDULE_FILE) -> tuple[ScheduledRelease, ...]:
    return parse_schedule(json.loads(path.read_text()))


def treasury_state(as_of: date, schedule: tuple[ScheduledRelease, ...]) -> dict[str, Any]:
    """The record's ``treasury_events`` block at ``as_of``, from the rows entered before it.

    ``today`` lists the kinds due on ``as_of``; ``next`` gives each kind's first later date; ``ended`` lists the kinds
    with none.
    """
    base = {"rule": TREASURY_RULE, "derived": "published_schedule", "basis": BASIS}
    known = [r for r in schedule if r.entered_on < as_of]
    if not known:
        return {**base, "status": "unknown", "reason": f"no Treasury date had been entered before {as_of.isoformat()}"}
    nxt: dict[str, dict[str, Any]] = {}
    for r in known:
        if r.day > as_of and r.kind not in nxt:      # the rows are in date order
            nxt[r.kind] = {"date": r.day.isoformat(), "days_away": (r.day - as_of).days, "release_time": None,
                           "entered_on": r.entered_on.isoformat(), "url": r.url}
    ended = [k for k in KINDS if k not in nxt]
    return {
        **base,
        "status": "ok" if not ended else "stale" if len(ended) == len(KINDS) else "partial",
        "today": [k for k in KINDS if any(r.kind == k and r.day == as_of for r in known)],
        "next": nxt,
        "ended": ended,
    }
