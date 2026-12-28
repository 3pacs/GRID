#!/usr/bin/env python3
"""Keep config/sp500_membership.json: S&P 500 members by date, as a start set plus dated changes.

Source: fja05680/sp500, "S&P 500 Historical Components.csv" (one row per change date with the full member list after
it; MIT licence). Members on day d = the start set with every change dated on or before d applied. The DIX series
(``ingestion/altdata/finra_dix.py``) weights dark-pool short volume across these members.

    python scripts/build_sp500_membership.py [--csv local.csv] [--out config/sp500_membership.json]
    python scripts/build_sp500_membership.py --rebuild [--since 2017-01-01] ...

The default appends: only changes dated after the file's ``covers_to`` are added, and what is stored stays as it is.
It refuses a source whose members on ``covers_to`` are not the stored ones, or that fails :func:`checked`. ``--rebuild`` writes the whole file from
the source again. That is not a refresh: in December 2026 the source revised its history. On 59 of the 176 dates stored
up to 2026-08-18 the members would differ from those already used: 50 before 2019, mostly the ticker of the day in
place of a later one, and 9 from 2019 to 2024-04-02, where some memberships differ too.

Tickers are kept as the file writes them (class shares with a dot: BRK.B). The file lags S&P's announcements; its
last change date is recorded as ``covers_to``.

``checked_through`` is the last New York day on which this script downloaded the source and found no change after
``covers_to`` (:func:`confirmed`). It says what the source showed that day, not what S&P had announced: a change the
source had not yet listed is missed until a later run appends it. The DIX reader uses the last known set on any later
day; ``features/true_breadth.py`` uses it up to ``checked_through`` and reads later days as unknown. A local ``--csv``
never moves ``checked_through``, because the file does not say when it was downloaded; when it appends a change dated
after ``checked_through``, breadth knows the members up to that change date only, until a download run checks again.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
URL = ("https://raw.githubusercontent.com/fja05680/sp500/master/"
       "S%26P%20500%20Historical%20Components.csv")


#: Member counts the source has had since 1996 run from 498 to 507. A row far outside is a broken download, not news.
COUNT_RANGE = (490, 520)


def checked(rows: list[tuple[str, set[str]]], today: str) -> list[tuple[str, set[str]]]:
    """The source's rows by date. What is appended is kept for good, so a source with a malformed or future date, a
    member count outside ``COUNT_RANGE`` or two different lists for one day is refused whole."""
    by_date: dict[str, set[str]] = {}
    for d, members in rows:
        if date.fromisoformat(d).isoformat() != d or d > today:
            raise ValueError(f"not a past date: {d!r}")
        if not COUNT_RANGE[0] <= len(members) <= COUNT_RANGE[1]:
            raise ValueError(f"{d}: {len(members)} members")
        if by_date.setdefault(d, members) != members:
            raise ValueError(f"{d}: two different member lists")
    if not by_date:
        raise ValueError("the source has no rows")
    return sorted(by_date.items())


def changes_from_rows(rows: list[tuple[str, set[str]]], since: str) -> dict:
    rows = sorted(rows)
    base_i = max([i for i, (d, _) in enumerate(rows) if d <= since] or [0])
    base_date, base = rows[base_i]
    changes, prev = [], base
    for d, members in rows[base_i + 1:]:
        add, remove = sorted(members - prev), sorted(prev - members)
        if add or remove:
            changes.append({"date": d, "add": add, "remove": remove})
        prev = members
    return {"base_date": base_date, "base_members": sorted(base), "changes": changes,
            "covers_to": rows[-1][0], "last_count": len(rows[-1][1])}


def members_after(doc: dict) -> set[str]:
    """The members after every change in ``doc``."""
    cur = set(doc["base_members"])
    for ch in doc["changes"]:
        cur = (cur - set(ch["remove"])) | set(ch["add"])
    return cur


def appended(doc: dict, rows: list[tuple[str, set[str]]], at: str, source: str = URL) -> dict:
    """``doc`` with the source's changes after its ``covers_to`` added; everything stored is kept as it is, its
    ``source`` and ``generated_at`` included. Each append is listed under ``appended`` with its own source and time.
    With nothing new, ``doc`` comes back unchanged.

    Raises ``ValueError`` when the source does not reach ``covers_to``, or has other members on that day: the new
    changes would then be applied to a list they do not follow from."""
    rows, covers_to, prev = sorted(rows), doc["covers_to"], members_after(doc)
    known = [m for d, m in rows if d <= covers_to]
    if not known or rows[-1][0] < covers_to:
        raise ValueError(f"the source does not reach {covers_to}")
    if known[-1] != prev:
        raise ValueError(f"members on {covers_to} differ: stored only {sorted(prev - known[-1])}, "
                         f"source only {sorted(known[-1] - prev)}")
    changes = list(doc["changes"])
    for d, members in rows:
        if d > covers_to:
            add, remove = sorted(members - prev), sorted(prev - members)
            if add or remove:
                changes.append({"date": d, "add": add, "remove": remove})
            prev = members
    if len(changes) == len(doc["changes"]):
        return doc
    note = {"after": covers_to, "to": rows[-1][0], "source": source, "at": at}
    return {**doc, "changes": changes, "covers_to": rows[-1][0], "last_count": len(rows[-1][1]),
            "appended": [*doc.get("appended", []), note]}


def confirmed(doc: dict, rows: list[tuple[str, set[str]]], today: str, at: str, source: str = URL) -> dict:
    """``doc`` with ``checked_through`` moved to ``today``: the source, downloaded today, ends on ``covers_to`` with
    the stored members, so it lists no later change. ``checked_through`` never moves back, and ``checked`` keeps the
    time and source of the newest check.

    Raises ``ValueError`` when the source does not reach ``covers_to`` or ends with other members than the stored ones
    (append first), when ``today`` is before ``covers_to``, or when the stored ``checked_through`` is not a day up to
    ``today``. A later source row that repeats the stored members is no change and is accepted."""
    rows = sorted(rows)
    if not rows or rows[-1][0] < doc["covers_to"] or rows[-1][1] != members_after(doc):
        raise ValueError(f"the source does not end with the stored members on or after {doc['covers_to']}")
    if date.fromisoformat(today).isoformat() != today or today < doc["covers_to"]:
        raise ValueError(f"check day {today!r} is not a day on or after {doc['covers_to']}")
    held = doc.get("checked_through")
    if held is not None and (not isinstance(held, str) or len(held) != 10
                             or date.fromisoformat(held).isoformat() != held or held > today):
        raise ValueError(f"stored checked_through {held!r} is not a day up to {today}")
    if held is not None and held >= today:
        return doc
    return {**doc, "checked_through": today, "checked": {"at": at, "source": source}}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rebuild", action="store_true", help="write the whole history from the source again")
    ap.add_argument("--since", default="2017-01-01", help="with --rebuild: first day covered")
    ap.add_argument("--csv", default=None)
    ap.add_argument("--out", default=str(ROOT / "config" / "sp500_membership.json"))
    a = ap.parse_args()
    if a.csv:
        raw = Path(a.csv).read_text()
    else:
        with urllib.request.urlopen(urllib.request.Request(URL, headers={"User-Agent": "grid-sp500-membership/1"}),
                                    timeout=120) as r:
            raw = r.read().decode()
    rows = [(r["date"], {t.strip() for t in r["tickers"].split(",") if t.strip()}) for r in csv.DictReader(io.StringIO(raw))]
    today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    rows = checked(rows, today)
    source = f"local file {Path(a.csv).name}" if a.csv else URL
    out = Path(a.out)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    if a.rebuild:
        doc = {"_comment": "S&P 500 members by date (start set + dated changes) from fja05680/sp500 (MIT). "
                           "Kept by scripts/build_sp500_membership.py. Read by ingestion/altdata/finra_dix.py.",
               "version": "sp500-membership/1", "source": source, "generated_at": now, **changes_from_rows(rows, a.since)}
    else:
        doc = appended(json.loads(out.read_text()), rows, now, source)
    if not a.csv:
        doc = confirmed(doc, rows, today, now, source)
    tmp = out.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, indent=1) + "\n")
    os.replace(tmp, out)
    print(json.dumps({"base_date": doc["base_date"], "base": len(doc["base_members"]), "changes": len(doc["changes"]),
                      "covers_to": doc["covers_to"], "last_count": doc["last_count"],
                      "checked_through": doc.get("checked_through")}))


if __name__ == "__main__":
    main()
