#!/usr/bin/env python3
"""Keep config/sp500_membership.json: S&P 500 members by date, as a start set plus dated changes.

Source: fja05680/sp500, "S&P 500 Historical Components.csv" (one row per change date with the full member list after
it; MIT licence). Members on day d = the start set with every change dated on or before d applied. The DIX series
(``ingestion/altdata/finra_dix.py``) weights dark-pool short volume across these members.

    python scripts/build_sp500_membership.py [--csv local.csv] [--out config/sp500_membership.json]
    python scripts/build_sp500_membership.py --rebuild [--since 2017-01-01] ...

The default appends: only changes dated after the file's ``covers_to`` are added, and what is stored stays as it is.
It refuses a source whose members on ``covers_to`` are not the stored ones, or that fails :func:`checked`. ``--rebuild`` writes the whole file from
the source again. That is not a refresh: in December 2026 the source revised its history. On 58 of the 175 dates stored
up to 2026-08-18 (59 of 176 before the 2027-01-02 correction that took ``KORS`` out) the members would differ from
those already used: 49 before 2019, mostly the ticker of the day in
place of a later one, and 9 from 2019 to 2024-04-02, where some memberships differ too.

Tickers are kept as the file writes them (class shares with a dot: BRK.B). The file lags S&P's announcements; its
last change date is recorded as ``covers_to``.

``checked_through`` is the last New York day on which this script downloaded the source and found no change after
``covers_to`` (:func:`confirmed`). It says what the source showed that day, not what S&P had announced: a change the
source had not yet listed is missed until a later run appends it. The DIX reader uses the last known set on any later
day; ``features/true_breadth.py`` uses it up to ``checked_through`` and reads later days as unknown. A local ``--csv``
never moves ``checked_through``, because the file does not say when it was downloaded; when it appends a change dated
after ``checked_through``, breadth knows the members up to that change date only, until a download run checks again.

``--runtime`` is the daily refresh (``deploy/systemd/grid-sp500-membership.*``). It keeps the runtime file named by
``GRID_SP500_MEMBERSHIP_PATH``, outside the release tree, and never touches the committed file:

    python scripts/build_sp500_membership.py --runtime

It starts from the file a reader would use now (``ingestion.sp500_membership.select``: the runtime file when it is
there, passes its checks, extends the committed file and is not older; the committed file otherwise, which is how the
runtime file is first made and how a newer committed file takes over), downloads the source and appends as above.

It then confirms differently from a hand run. The source is a hand-kept list of changes: an unchanged copy says only
that its keeper has listed nothing new, not that nothing happened. So the refresh also fetches the members as they
are listed today (:data:`CURRENT_LIST_PAGE`, one page revision through the MediaWiki API) and moves
``checked_through`` only when that list is exactly the history's last member set. When the two differ, or the
current list cannot be had, nothing is written: the file keeps its members and its older checked day, and breadth
reads the later sessions as unknown. A change is never dated from the current list. A confirmed file records both
reads under ``checked``: the history's sha256 and last row, and the list's revision, its time and its sha256. Two
sources agreeing is still not S&P's word: both are kept by hand and can be late together.

The runtime file is replaced in one step. ``--runtime`` always downloads: ``--csv``, ``--rebuild``, ``--since`` and
``--out`` are refused with it, so ``checked_through`` is never set from a local file. One JSON line says what happened.

Exit status with ``--runtime``: 0 the runtime file is current (written, or already confirmed today); 2 not configured,
a refused flag, an unreadable committed file, or the file could not be written; 3 the history or the current list
could not be reached; 4 one of them, or the result, was refused (a result that would move ``checked_through`` back
included); 5 unconfirmed: the current list is not the history's last member set. On 2, 3, 4 and 5 the runtime file
is left exactly as it was.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import http.client
import io
import json
import os
import re
import sys
import tempfile
import urllib.request
from collections.abc import Callable
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion import sp500_membership as MF  # after ROOT is on sys.path: the script is run by path

URL = ("https://raw.githubusercontent.com/fja05680/sp500/master/"
       "S%26P%20500%20Historical%20Components.csv")


#: Member counts the source has had since 1996 run from 498 to 507. A row far outside is a broken download, not news.
COUNT_RANGE = MF.COUNT_RANGE
#: The source is about 1.6 MB. A body far larger is not the file.
MAX_SOURCE_BYTES = 64_000_000

#: The members as listed today: the page the history's keeper checks against. Read as one revision, so the reply
#: carries the revision's id and time with its text.
CURRENT_LIST_PAGE = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
CURRENT_LIST_API = ("https://en.wikipedia.org/w/api.php?action=query&prop=revisions"
                    "&titles=List_of_S%26P_500_companies&rvprop=ids%7Ctimestamp%7Ccontent&rvslots=main"
                    "&format=json&formatversion=2")
#: The page is under 100 kB.
MAX_CURRENT_LIST_BYTES = 8_000_000
USER_AGENT = "grid-sp500-membership/1"

EXIT_OK, EXIT_CONFIG, EXIT_UNREACHABLE, EXIT_REFUSED, EXIT_UNCONFIRMED = 0, 2, 3, 4, 5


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


def confirmed(doc: dict, rows: list[tuple[str, set[str]]], today: str, at: str, source: str = URL,
              evidence: dict | None = None) -> dict:
    """``doc`` with ``checked_through`` moved to ``today``: the source, downloaded today, ends on ``covers_to`` with
    the stored members, so it lists no later change. ``checked_through`` never moves back, and ``checked`` keeps the
    time and source of the newest check, with ``evidence`` (what else the caller read to confirm the day) beside them.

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
    return {**doc, "checked_through": today, "checked": {"at": at, "source": source, **(evidence or {})}}


def _get(url: str, limit: int) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=120) as r:
        body = r.read(limit + 1)
    if len(body) > limit:
        raise ValueError(f"the reply is larger than {limit} bytes")
    return body


def download() -> str:
    """The source file's text. Raises ``OSError`` (``URLError`` included) or ``http.client.HTTPException`` when it
    cannot be fetched, ``ValueError`` when the body is too large or is not text."""
    return _get(URL, MAX_SOURCE_BYTES).decode()


def download_current_list() -> tuple[str, dict[str, Any]]:
    """(the current list's page text, its revision id and time). Raises as :func:`download` does; ``ValueError``
    also when the reply is not one page revision."""
    body = _get(CURRENT_LIST_API, MAX_CURRENT_LIST_BYTES)
    try:
        revision = json.loads(body)["query"]["pages"][0]["revisions"][0]
        text = revision["slots"]["main"]["content"]
        info = {"revision": revision["revid"], "revision_at": revision["timestamp"]}
    except (ValueError, KeyError, IndexError, TypeError) as exc:
        raise ValueError(f"the current list's reply is not a page revision: {type(exc).__name__}") from exc
    if not isinstance(text, str):
        raise ValueError("the current list's reply is not a page revision: no text")
    return text, info


_COMMENT = re.compile(r"<!--.*?-->", re.S)
_ROW_BREAK = re.compile(r"^\|-.*$", re.M)
_SYMBOL_CELL = re.compile(r"\|\|?\s*\{\{\s*[^|{}]+?\s*\|\s*([^|{}\s]+)\s*\}\}")


def current_members(page: str) -> set[str]:
    """The tickers of the page's constituents table, spelled as the page spells them (``BRK.B``).

    ``ValueError`` when the table is missing, a row's first cell is not one symbol, a symbol repeats or is not a
    ticker, or the count is outside :data:`COUNT_RANGE`: a list that cannot be read whole is not compared.
    """
    text = _COMMENT.sub("", page)
    start = text.find('id="constituents"')
    end = text.find("\n|}", start)
    if start < 0 or end < 0:
        raise ValueError("the current list has no constituents table")
    symbols: list[str] = []
    for row in _ROW_BREAK.split(text[start:end])[1:]:
        cells = [c.strip() for c in row.splitlines() if c.strip()]
        if not cells or cells[0].startswith("!"):        # the header row
            continue
        cell = _SYMBOL_CELL.fullmatch(cells[0])
        if cell is None:
            raise ValueError(f"a row of the current list does not start with one symbol: {cells[0][:60]!r}")
        symbols.append(cell.group(1))
    members = set(symbols)
    if len(members) != len(symbols):
        raise ValueError("the current list repeats a symbol")
    if not all(MF._TICKER.fullmatch(t) for t in members):
        raise ValueError("the current list has a symbol that is not a ticker")
    if not COUNT_RANGE[0] <= len(members) <= COUNT_RANGE[1]:
        raise ValueError(f"the current list has {len(members)} members")
    return members


def tree_holding(path: Path) -> str | None:
    """Why ``path`` must not hold the runtime file, or None when it may.

    Refused: a path in the running release tree, anywhere in the directory that holds that tree (the other releases
    are there, and old ones are removed), or under any directory that is a git checkout or holds this script and the
    committed member file (an earlier release, a source checkout). A deploy replaces or removes such a place.
    """
    target, root = path.resolve(), ROOT.resolve()
    if target.is_relative_to(root):
        return "inside the release tree, where a deploy would replace it"
    if target.is_relative_to(root.parent):
        return "in the directory that holds the release trees"
    for parent in target.parents:
        if (parent / ".git").exists() or ((parent / "scripts" / "build_sp500_membership.py").is_file()
                                          and (parent / "config" / "sp500_membership.json").is_file()):
            return "inside a checkout or another release tree"
    return None


def parsed(raw: str) -> list[tuple[str, set[str]]]:
    """The source's rows as (date, members). ``ValueError`` when it is not a table with date and tickers columns."""
    try:
        return [(r["date"], {t.strip() for t in r["tickers"].split(",") if t.strip()})
                for r in csv.DictReader(io.StringIO(raw))]
    except (KeyError, AttributeError, csv.Error) as exc:
        raise ValueError(f"the source is not a table of date and tickers: {type(exc).__name__}") from exc


def write_atomic(path: Path, text: str) -> None:
    """Replace ``path`` with ``text`` in one step: a reader sees the old file or the new one, never a part."""
    fd, tmp = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def stored_check_day(path: Path) -> str | None:
    """``checked_through`` of the file at ``path`` when it holds one as a day, whatever else is wrong with the file;
    None when there is no file, it is not JSON, or it has no such day."""
    try:
        held = json.loads(path.read_bytes()).get("checked_through")
        return held if isinstance(held, str) and date.fromisoformat(held).isoformat() == held else None
    except (OSError, ValueError, AttributeError, RecursionError):
        return None


def refresh_runtime(fetch: Callable[[], str] | None = None,
                    fetch_current: Callable[[], tuple[str, dict[str, Any]]] | None = None, *,
                    runtime_path: Path | str | None = MF._FROM_SETTINGS, committed_path: Path | None = None,
                    now: datetime | None = None) -> tuple[int, dict[str, Any]]:
    """One daily refresh of the runtime member file: (exit status, what happened).

    The file is replaced only after the history's download and checks, the append, the current list's download and
    checks, their exact agreement, the confirmation and the result's own checks have all passed. Any failure
    leaves it exactly as it was. ``fetch`` returns the history's text (default :func:`download`);
    ``fetch_current`` the current list's page text with its revision (default :func:`download_current_list`).
    ``now`` (aware) sets the check day and the times written; the default is the clock.
    """
    fetch = fetch or download
    fetch_current = fetch_current or download_current_list
    now = now or utc_now()
    today = now.astimezone(ZoneInfo("America/New_York")).date()
    at = now.astimezone(timezone.utc).isoformat(timespec="seconds")
    out: dict[str, Any] = {"job": "sp500_membership_refresh", "setting": MF.SETTING, "check_day": today.isoformat(),
                           "generated_at": at}

    def done(code: int, outcome: str, **more: Any) -> tuple[int, dict[str, Any]]:
        return code, {**out, "outcome": outcome, "exit": code, **more}

    if runtime_path is MF._FROM_SETTINGS:
        runtime_path = MF.configured_runtime_path()
    if runtime_path is None or not str(runtime_path).strip():
        return done(EXIT_CONFIG, "not_configured", reason=f"{MF.SETTING} is blank, or settings could not be read")
    path = Path(str(runtime_path).strip())
    if not path.is_absolute() or not path.parent.is_dir():
        return done(EXIT_CONFIG, "not_configured",
                    reason=f"{MF.SETTING} must be an absolute path in a directory that exists")
    try:
        held_by = tree_holding(path)
        if held_by is not None:
            return done(EXIT_CONFIG, "not_configured", reason=f"{MF.SETTING} is {held_by}")
        start = MF.select(path, committed_path=committed_path, today=today)
    except (OSError, ValueError) as exc:
        return done(EXIT_CONFIG, "committed_unreadable",
                    reason=f"the committed file could not be read: {type(exc).__name__}")
    out["file"] = path.name
    out["started_from"] = {"origin": start.origin, "runtime_status": start.runtime_status,
                           "runtime_reason": start.runtime_reason}
    out["previous_sha256"] = start.runtime_sha256
    try:
        raw = fetch()
    except (OSError, http.client.HTTPException) as exc:
        return done(EXIT_UNREACHABLE, "source_unreachable", which="history", reason=f"{type(exc).__name__}: {exc}"[:300])
    except ValueError as exc:
        return done(EXIT_REFUSED, "source_refused", which="history", reason=str(exc)[:300])
    try:
        rows = checked(parsed(raw), today.isoformat())
        grown = appended(start.doc, rows, at, URL)
        ends_with = members_after(grown)
    except (ValueError, KeyError, TypeError) as exc:
        return done(EXIT_REFUSED, "source_refused", which="history", reason=f"{type(exc).__name__}: {exc}"[:300])
    out["history"] = {"source": URL, "sha256": hashlib.sha256(raw.encode()).hexdigest(), "last_row": rows[-1][0],
                      "members": len(ends_with)}
    # The history alone cannot confirm a day: an unchanged copy says only that its keeper listed nothing new.
    try:
        page, revision = fetch_current()
    except (OSError, http.client.HTTPException) as exc:
        return done(EXIT_UNREACHABLE, "source_unreachable", which="current_list",
                    reason=f"{type(exc).__name__}: {exc}"[:300])
    except ValueError as exc:
        return done(EXIT_REFUSED, "source_refused", which="current_list", reason=str(exc)[:300])
    try:
        listed = current_members(page)
    except (ValueError, TypeError) as exc:
        return done(EXIT_REFUSED, "source_refused", which="current_list", reason=str(exc)[:300])
    current = {"source": CURRENT_LIST_PAGE, "revision": revision.get("revision"),
               "revision_at": revision.get("revision_at"), "sha256": hashlib.sha256(page.encode()).hexdigest(),
               "members": len(listed)}
    out["current_list"] = current
    if listed != ends_with:
        return done(EXIT_UNCONFIRMED, "unconfirmed",
                    reason="the current list is not the history's last member set; nothing is confirmed or appended",
                    only_in_history=sorted(ends_with - listed)[:25], only_in_current_list=sorted(listed - ends_with)[:25])
    try:
        evidence = {"source_sha256": out["history"]["sha256"], "source_last_row": rows[-1][0], "current_list": current}
        doc = confirmed(grown, rows, today.isoformat(), at, URL, evidence)
        if grown != start.doc or "current_list" not in (doc.get("checked") or {}):
            # The day was already today's, so ``confirmed`` kept the stored note. It is this run's reads that
            # stand behind the file when this run appended a change (a later run the same day), or when the stored
            # note is from a check of the history alone (a hand run, merged the same day): the note says so.
            doc = {**doc, "checked": {"at": at, "source": URL, **evidence}}
        MF.check_doc(doc, today)
        if not MF.extends(doc, start.doc):
            raise ValueError("the result does not extend the file it started from")
        held = stored_check_day(path)
        if held is not None and (doc.get("checked_through") or "") < held:
            # Only a stored day after today gets here (a wrong clock, or a file something else wrote). Readers
            # already refuse that file; it is kept as it is until someone has looked.
            raise ValueError(f"checked_through would move back from {held} to {doc.get('checked_through')}")
    except (ValueError, KeyError, TypeError) as exc:
        return done(EXIT_REFUSED, "source_refused", which="result", reason=f"{type(exc).__name__}: {exc}"[:300])
    summary = {"covers_to": doc["covers_to"], "checked_through": doc.get("checked_through"),
               "changes": len(doc["changes"]), "changes_appended": len(doc["changes"]) - len(start.doc["changes"]),
               "last_count": doc["last_count"]}
    if start.origin == MF.ORIGIN_RUNTIME and doc == start.doc:
        return done(EXIT_OK, "already_current", sha256=start.sha256, **summary)
    text = json.dumps(doc, indent=1) + "\n"
    try:
        write_atomic(path, text)
    except OSError as exc:
        return done(EXIT_CONFIG, "write_failed", reason=f"{type(exc).__name__}", **summary)
    return done(EXIT_OK, "written", sha256=hashlib.sha256(text.encode()).hexdigest(), **summary)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rebuild", action="store_true", help="write the whole history from the source again")
    ap.add_argument("--since", default=None, help="with --rebuild: first day covered (default 2017-01-01)")
    ap.add_argument("--csv", default=None)
    ap.add_argument("--out", default=None, help="the file to keep (default config/sp500_membership.json)")
    ap.add_argument("--runtime", action="store_true",
                    help=f"the daily refresh: keep the runtime file named by {MF.SETTING}; always downloads")
    a = ap.parse_args(argv)
    if a.runtime:
        if a.rebuild or a.csv or a.out or a.since:
            print("sp500-membership: --runtime takes no --rebuild, --since, --csv or --out", file=sys.stderr)
            return EXIT_CONFIG
        code, result = refresh_runtime()
        print(json.dumps(result))
        if code != EXIT_OK:
            print(f"sp500-membership: {result['outcome']}: {result.get('reason')}; the runtime file is unchanged",
                  file=sys.stderr)
        return code
    since = a.since or "2017-01-01"
    raw = Path(a.csv).read_text() if a.csv else download()
    today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    rows = checked(parsed(raw), today)
    source = f"local file {Path(a.csv).name}" if a.csv else URL
    out = Path(a.out or ROOT / "config" / "sp500_membership.json")
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    if a.rebuild:
        doc = {"_comment": "S&P 500 members by date (start set + dated changes) from fja05680/sp500 (MIT). "
                           "Kept by scripts/build_sp500_membership.py. Read by ingestion/altdata/finra_dix.py.",
               "version": "sp500-membership/1", "source": source, "generated_at": now, **changes_from_rows(rows, since)}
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
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
