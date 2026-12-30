"""S&P 500 members on any date, each on its permanent id, with sector and earnings nights (GRID#1210).

Usage:
    python -m analysis.company_list build --history HISTORY.csv --changes CHANGES.csv --identifiers SECURITY_MASTER.jsonl \\
        --files FILES.jsonl --out NEW_DIR [--sectors SECTORS.jsonl] [--acceptance ACCEPTANCE.jsonl 2012-01-01 2025-12-31 all ...]
    python -m analysis.company_list files   --meta TIINGO_META.json --data-dir SMALLCAP_STORE --out FILES.jsonl
    python -m analysis.company_list members --list DIR --day 2014-06-02
    python -m analysis.company_list explain --history ... --changes ... --identifiers ... --files ... LSI:2010-01-04

A ticker is a label that moves between companies; a price file here is named by Tiingo's permanent id
(``analysis/smallcap_universe.py``). This module joins the two by date, from sources and rules, with no table of
renames kept by hand. ``members`` answers "members on date D, with sector and price file": one row per member, and a
member that cannot be tied to exactly one file says why instead of guessing. A rename is followed only inside a stay in the index. Reference: ``docs/reference/COMPANY_LIST.md``.

Inputs, all files (no database, no network, no price or volume):

* ``--history`` and ``--changes``: fja05680/sp500 (MIT), "S&P 500 Historical Components.csv" and
  ``inputs/sp500_changes.csv`` as revised in December 2026: members under the ticker that traded that day, and the
  dated reason of every change, renames included.
* ``--identifiers``: ``security_master`` and its dated ticker rows (``analysis.d1_universe.Identity``).
* ``--files``: one line per price file: permanent id, Tiingo's ticker and name, first and last traded day.
* ``--sectors``: ``ingestion/sp500_sector_history.py``'s dated GICS labels.
* ``--acceptance``: 8-K acceptance rows (``ingestion/edgar_acceptance_backfill.py``).

Two independent routes tie symbol S on day D to a file. Tiingo names a file by the ticker of its last traded day.

* **SEC**: the one entity holding S on D in ``security_master`` (primary rows first) owns a file trading on D
  (``Identity.owner_of``: the file's one holder on its last day).
* **INDEX**: S is followed through the change log's renames after D to the last ticker the member had. A file under a
  ticker that was later given up counts only if it stopped trading by then. The file must also trade on the last day
  the log ties to that ticker, and the entity holding the ticker that day must be the file's owner. When SEC
  data has no holder that day, the company names must match instead.

Both routes naming one file, or only one route naming one, resolves the member (``basis`` says which). When SEC data
names another company with its own file, the log wins only if the file's owner held the ticker before and after that day
(``INDEX_OVER_SEC``: a mistyped filing); ``sec_cik`` records the other filer. Every other
member says why it has no price file that day:

* ``OUTSIDE_FILE_INTERVAL``: the id is known, and its file starts later or has ended. ``RESOLVED`` means the day is inside
  the file's first and last day (``file_first``, ``file_last``). It does not prove a bar for that day.
* ``NO_PRICE_FILE``: the id is known, and the store has no file for it.
* ``NO_ID``: no company in Tiingo's list could be tied to the member. ``cik`` still names the filer, where SEC data does.
* ``UNSURE_HISTORY``: a file is there, but its bars that day may be the other side of a merger (``Resolver._filer``).
* ``SHARED_FILE``: the only file found belongs to another member that day (a second share class). Two members never share one.
* ``CONFLICT``: the routes name different files. ``SEVERAL_FILES``: a route names more than one and none is proven.

This is a reference table built in 2026 with later data (renames, the file's last day). It says which company a symbol
was; it does not prove what was known on D. It is not an admitted D1 input.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from functools import cached_property
from itertools import pairwise
from pathlib import Path

from analysis import d1_universe as D1
from ingestion.market_calendar import SessionManifest
from intelligence.people_events_pipeline.rules import normalize_ticker

SCHEMA = "company-list/1"
FIRST_DAY = "2010-01-01"
COUNT_RANGE = (490, 520)          # member counts outside this are a broken download (scripts/build_sp500_membership.py)
STALE_SECTOR_DAYS = 100           # a sector label older than this on D says so
STOP_GRACE_DAYS = 10              # a file "stopped by" a ticker change when its last bar is within this of the change
OUTPUT = ("members.jsonl", "sectors.jsonl", "earnings.jsonl", "summary.json")
CALENDAR_TAIL = (("factory-xnys-2025-01-01-2026-11-10.json", "8ba2e6ee00506cb60a4128c550d977090518b25f9d571e828122826bb5b7e141"),
                 ("factory-xnys-2026-11-11-2027-12-31.json", "f82a4f593d3625ee1ff6a2732795cf7d3400fe112fcead67e47546c683bba9b4"))
FILE_KEYS = ("perma", "ticker", "name", "first", "last")


class CompanyListError(ValueError):
    """An input this module cannot read whole, or an output it may not write."""


def _shift(day: str, days: int) -> str:
    return (date.fromisoformat(day) + timedelta(days=days)).isoformat()


def _day(value: object, what: str) -> str:
    try:
        if isinstance(value, str) and date.fromisoformat(value).isoformat() == value:
            return value
    except ValueError:
        pass
    raise CompanyListError(f"{what}: not a day: {value!r}")


def _fold(ticker: object, what: str) -> str:
    folded = normalize_ticker(ticker)
    if folded is None:
        raise CompanyListError(f"{what}: not a ticker: {ticker!r}")
    return folded


_LEGAL = frozenset(["THE", "INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY", "LTD", "LIMITED", "PLC", "LLC", "LP", "NV", "SA", "AG", "CLASS", "A", "B", "C", "COM", "NEW"])


def company_key(name: str) -> str:
    """A company name without case, punctuation and legal form: "LSI Corp." and "LSI Corporation" are one."""
    folded = re.sub(r"[^A-Z0-9 ]", " ", re.sub(r"\([^)]*\)", " ", name).upper().replace("&", " AND ").replace("'", ""))
    return "".join(t for t in folded.split() if t not in _LEGAL)


def _jsonl(path: Path) -> list[dict]:
    with Path(path).open(encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def _dump(rows: list[dict]) -> bytes:
    return b"".join((json.dumps(r, sort_keys=True) + "\n").encode() for r in rows)


# ------------------------------------------------------------------------------------------------ inputs


@dataclass(frozen=True)
class File:
    perma: str
    ticker: str   # folded
    name: str
    first: str | None   # None, with ``last``: a listed company the store holds no price file for
    last: str | None

    def trades(self, day: str) -> bool:
        return self.first is not None and self.first <= day <= self.last


def load_files(path: Path) -> list[File]:
    out, seen = [], set()
    for n, r in enumerate(_jsonl(path), start=1):
        if set(r) != set(FILE_KEYS):
            raise CompanyListError(f"{path} line {n}: keys {sorted(r)}")
        life = (None, None) if r["first"] is r["last"] is None else (
            _day(r["first"], f"{path} line {n}"), _day(r["last"], f"{path} line {n}"))
        f = File(r["perma"], normalize_ticker(r["ticker"]) or "", r["name"] or "", *life)
        if f.perma in seen or (f.first and f.first > f.last):
            raise CompanyListError(f"{path} line {n}: {f.perma} repeated, or its life ends before it starts")
        seen.add(f.perma)
        out.append(f)
    if not any(f.first for f in out):
        raise CompanyListError(f"{path}: no price file")
    return out


def export_files(meta: Path, data_dir: Path) -> list[dict]:
    """Every company Tiingo lists, as ``FILE_KEYS`` rows, with the first and last day of its price file in the current
    panel generation, or null for both. Ids, labels and dates: never a price."""
    files, _, _ = D1.load_price_files(meta, data_dir)
    return file_rows(meta, {f.perma: (f.first, f.last) for f in files})


def file_rows(meta: Path, lives: dict[str, tuple[str, str]]) -> list[dict]:
    companies = D1.U.load_companies(meta)
    if missing := set(lives) - {c.perma for c in companies}:
        raise CompanyListError(f"price files of companies not in the list: {sorted(missing)[:3]}")
    return [dict(zip(FILE_KEYS, (c.perma, c.ticker, c.name, *lives.get(c.perma, (None, None))))) for c in companies]


@dataclass(frozen=True)
class Span:
    """One unbroken stay of a symbol in the index: first day in, first day out (None: still a member)."""
    symbol: str
    start: str
    end: str | None


@dataclass(frozen=True)
class Change:
    day: str
    old: str
    new: str


class Index:
    """The member history and the change log, checked against each other where this module relies on both."""

    def __init__(self, history: Path, changes: Path) -> None:
        with Path(history).open(encoding="utf-8", newline="") as fh:
            rows = [(_day(r["date"], str(history)), frozenset(t.strip() for t in r["tickers"].split(",") if t.strip()))
                    for r in csv.DictReader(fh)]
        if not rows or [d for d, _ in rows] != sorted({d for d, _ in rows}):
            raise CompanyListError(f"{history}: no rows, or dates not in order")
        bad = [d for d, m in rows if not COUNT_RANGE[0] <= len(m) <= COUNT_RANGE[1]]
        if bad:
            raise CompanyListError(f"{history}: member count out of range on {bad[:3]}")
        self.days, self.sets = [d for d, _ in rows], [m for _, m in rows]
        self.spans: list[Span] = []
        opened: dict[str, str] = {}
        for day, members in rows:
            for s in sorted(set(opened) - members):
                self.spans.append(Span(s, opened.pop(s), day))
            for s in members - set(opened):
                opened[s] = day
        self.spans += [Span(s, d, None) for s, d in opened.items()]
        self.spans.sort(key=lambda s: (s.symbol, s.start))
        self.span_of: dict[str, list[Span]] = defaultdict(list)
        for s in self.spans:
            self.span_of[_fold(s.symbol, str(history))].append(s)

        renames: dict[tuple[str, str], str] = {}                     # (day, old) -> new
        self.company: dict[str, list[tuple[str, str]]] = defaultdict(list)   # ticker -> (day, company name)
        with Path(changes).open(encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                day, t = _day(r["date"], str(changes)), _fold(r["ticker"], str(changes))
                self.company[t].append((day, r["company"]))
                if r["reason"] != "rename":
                    continue
                other = _fold(r["related"], str(changes))
                old, new = (t, other) if r["action"] == "remove" else (other, t)
                if renames.setdefault((day, old), new) != new:
                    raise CompanyListError(f"{changes}: {old} renamed twice on {day}")

        #: A rename counts only when it joins two stays: the old ticker a member the day before, the new one that day.
        self.renamed: dict[str, dict[str, str]] = defaultdict(dict)   # old -> day -> new
        self.came: dict[str, dict[str, str]] = defaultdict(dict)      # new -> day -> old
        #: Every day a ticker changed hands or left, folded: the day a file under the old meaning must have ended by.
        self.breaks: dict[str, set[str]] = defaultdict(set)
        self.unjoined: list[tuple[str, str, str]] = []
        for (day, old), new in sorted(renames.items()):
            if self.stay(old, _shift(day, -1)) is None or self.stay(new, day) is None:
                self.unjoined.append((day, old, new))
                continue
            if self.came[new].setdefault(day, old) != old:
                raise CompanyListError(f"{changes}: two tickers renamed to {new} on {day}")
            self.renamed[old][day] = new
            self.breaks[old].add(day)
            self.breaks[new].add(day)

    def stay(self, ticker: str, day: str) -> Span | None:
        """The unbroken stay of a (folded) ticker in the index that holds ``day``."""
        return next((s for s in self.span_of.get(ticker, []) if s.start <= day and (s.end is None or day < s.end)), None)

    def members(self, day: str) -> frozenset[str]:
        i = bisect_right(self.days, day) - 1
        if i < 0:
            raise CompanyListError(f"{day} is before the history starts")
        return self.sets[i]

    def walk(self, symbol: str, day: str) -> list[tuple[str, str, str | None, bool]]:
        """The tickers the member had from ``day`` on: (ticker, from, until, handed on). ``until`` is the first day the
        ticker no longer meant this member; None on the last one when the log never ends it. ``handed on`` says another
        name took the ticker over that day, so a file still trading under it after that is not this member's."""
        out, t, at = [], symbol, day
        while True:
            stay = self.stay(t, at)
            end = stay.end if stay else at
            turn = min((d for d in self.breaks[t] if d > at and (end is None or d <= end)), default=None)
            if turn is None:
                return [*out, (t, at, end, False)]   # a later rename belongs to a later stay, maybe another company's
            out.append((t, at, turn, True))
            if turn not in self.renamed[t]:
                return out
            t, at = self.renamed[t][turn], turn

    def came_from(self, symbol: str, day: str) -> list[tuple[str, str, str]]:
        """The member's tickers up to ``day``, latest first: (ticker, from, last day). It stops where the ticker entered the
        index or was taken over from another member."""
        out, t, at = [], symbol, day
        while (stay := self.stay(t, at)) is not None:
            start = max((d for d in self.breaks[t] if stay.start <= d <= at), default=stay.start)
            out.append((t, start, at))
            if start not in self.came[t]:
                break
            t, at = self.came[t][start], _shift(start, -1)
        return out

    def name_of(self, ticker: str, day: str) -> str:
        """The company name the log gives the ticker nearest to ``day``; the latest row on or before it wins."""
        rows = sorted(self.company.get(ticker, []))
        before = [n for d, n in rows if d <= day]
        return before[-1] if before else (rows[0][1] if rows else "")


# ------------------------------------------------------------------------------------------------ identity


@dataclass(frozen=True)
class Answer:
    status: str               # RESOLVED, or why not
    perma: str | None = None
    basis: str | None = None  # SEC+INDEX | SEC | INDEX | INDEX_NAME | INDEX_OVER_SEC
    cik: int | None = None    # the member's filer that day
    direct: bool = False      # the file carries the symbol itself
    sec_cik: int | None = None      # another filer SEC data has under the symbol that day, when ``cik`` is not it
    file_first: str | None = None   # the price file's first and last day. A day between them can still lack a bar.
    file_last: str | None = None
    refused: str | None = None      # the id the log led to, when it was not sure enough to give


class Resolver:
    def __init__(self, index: Index, identity: D1.Identity, files: list[File]) -> None:
        self.index, self.identity, self.files = index, identity, files
        self.by_ticker: dict[str, list[File]] = defaultdict(list)
        self.unpriced: dict[str, list[File]] = defaultdict(list)   # the same, for companies with no price file
        for f in files:
            if f.ticker:
                (self.by_ticker if f.first else self.unpriced)[f.ticker].append(f)
        self.cik_of = {e: c for c, e in identity.entity_of_cik.items()}
        self.store_last = max(f.last for f in files if f.last)

    def _owner(self, f: File) -> str | None:
        """The one entity holding the file's ticker on its last traded day; when nobody holds it that day, the one that
        held it last, up to ``STOP_GRACE_DAYS`` before (a filing under the next ticker can come before the last trade)."""
        rows = [r for _, r in self.identity.holders.get(f.ticker, [])]
        ended = max((r.valid_to for r in rows if r.valid_to and r.valid_to < f.last), default=None)
        if any(r.holds(f.last) for r in rows) or ended is None or ended < _shift(f.last, -STOP_GRACE_DAYS):
            return self.identity.owner_of(f.ticker, f.last)
        return self.identity.owner_of(f.ticker, ended)

    def _one(self, files: list[File]) -> File | None:
        """The one file. Tiingo gives some companies two ids under one ticker and name (a new place of incorporation,
        say): when the same entity owns both, the one that trades longest. Without that proof, None."""
        if len(files) == 1:
            return files[0]
        if len({(f.ticker, company_key(f.name), self._owner(f)) for f in files}) != 1:
            return None
        if not company_key(files[0].name) or self._owner(files[0]) is None:
            return None
        latest = sorted(files, key=lambda f: f.last)
        return latest[-1] if latest[-1].last > latest[-2].last else None

    def _sec(self, entity: str | None, day: str) -> list[File]:
        if entity is None:
            return []
        ever = {r.ticker for r in self.identity.tickers.get(entity, [])}
        return sorted({f for t in ever for f in self.by_ticker.get(t, []) if f.trades(day) and self._owner(f) == entity},
                      key=lambda f: f.perma)

    def _index(self, symbol: str, day: str) -> dict[File, str]:
        """The files the rename log leads to, each with its basis. More than one: the caller must refuse or prove one."""
        for ticker, start, until, handed_on in self.index.walk(symbol, day):
            found = [f for f in self.by_ticker.get(ticker, []) if f.trades(day) and f.last >= start]
            if handed_on:
                found = [f for f in found if f.last < _shift(until, STOP_GRACE_DAYS)]
                if not found:
                    continue
            tied = {f: how for f in found if (how := self._tied(f, ticker, day, until, handed_on))}
            return tied
        return {}

    def _tied(self, f: File, ticker: str, day: str, until: str | None, handed_on: bool) -> str | None:
        """How this file is the member's on the last day the log ties the ticker to it, or None."""
        if until is not None and not handed_on and f.last < _shift(until, -STOP_GRACE_DAYS):
            return None   # the member traded on after this file ended
        anchor = max(day, min(f.last, self.store_last if until is None else _shift(until, -1)))
        holder, owner = self.identity.owner_of(ticker, anchor), self._owner(f)
        if holder is not None and holder == owner:
            return "INDEX"
        if holder is None:
            name = company_key(self.index.name_of(ticker, anchor))
            if name and name == company_key(f.name):
                return "INDEX_NAME"
        return None

    def answer(self, symbol: str, day: str) -> Answer:
        """One member's answer on one day, before the shared-file check."""
        s = _fold(symbol, "member")
        entity = self.identity.owner_of(s, day)
        sec, led = self._sec(entity, day), self._index(s, day)
        cik = self.cik_of.get(entity)
        if len(led) > 1 and self._one(list(led)) is None or not led and len(sec) > 1 and self._one(sec) is None:
            return Answer("SEVERAL_FILES", cik=cik)
        if led:
            pick = self._one(list(led))
            sure, filer = self._filer(s, entity, pick, day)
            basis = "SEC+INDEX" if pick in sec else led[pick]
            if sec and pick not in sec:
                # SEC data names another company with its own file. Only one thing outweighs it: the file's owner held the
                # member's ticker before that day, and holds it (or its successor) again at the end of the log's walk.
                if filer == entity or basis != "INDEX":
                    return Answer("CONFLICT", cik=cik, refused=pick.perma)
                basis = "INDEX_OVER_SEC"
            if not sure:
                return Answer("UNSURE_HISTORY", cik=cik, refused=pick.perma)
            cik, other = self.cik_of.get(filer), cik
        elif sec:
            pick, basis, other = self._one(sec), "SEC", None
        elif (known := self._not_that_day(s, entity, day)) is not None:
            return Answer("OUTSIDE_FILE_INTERVAL", known.perma, "SEC", cik, file_first=known.first, file_last=known.last)
        elif (known := self._listed(s, day)) is not None:
            return Answer("NO_PRICE_FILE", known.perma, "NAME", cik)
        else:
            return Answer("NO_ID", cik=cik)
        return Answer("RESOLVED", pick.perma, basis, cik, pick.ticker == s, other if other != cik else None, pick.first, pick.last)

    def _filer(self, s: str, entity: str | None, f: File, day: str) -> tuple[bool, str | None]:
        """Whether the file's bars on ``day`` are surely this member's, and which entity filed for it then.

        The file's owner is the filer when it held one of the member's tickers by ``day``, while that ticker was the
        member's: another entity holding the symbol that day is a mistyped filing or a namesake. Else the owner came
        later (a new parent company), the filer is whoever held the symbol, and Tiingo may have joined the file to either
        side of a merger. Two signs of that:

        * the owner was another listed company before it first took a ticker of the member's (AMB took over ProLogis);
        * a third company held the file's ticker between the member's entry and the owner's taking it, and no ticker passed
          straight from the filer to the owner (DOW became DWDP under a new parent, which then took DuPont's DD: that file
          starts with DuPont's prices). A ticker that did pass is the member's own line (WPI, ACT, then AGN)."""
        owner, past = self._owner(f), self.index.came_from(s, day)
        entity = entity or self._between(s, day, past)
        if owner is None or entity is None or owner == entity:
            return True, entity or owner
        rows = self.identity.tickers.get(owner, [])
        if any(r.ticker == t and r.valid_from <= b and (r.valid_to or b) >= a for r in rows for t, a, b in past):
            return True, owner
        own = {t for t, *_ in self.index.walk(s, day)} | {t for t, *_ in past}
        took = min((r.valid_from for r in rows if r.ticker in own and (r.valid_to or day) >= day), default=day)
        if any(r.valid_from < took for r in rows):
            return False, entity
        since = min((r.valid_from for r in rows if r.ticker == f.ticker), default=day)
        others = [r for e, r in self.identity.holders.get(f.ticker, []) if e not in (owner, entity)]
        if f.ticker == s or not any(r.valid_from < since and (r.valid_to or since) >= past[-1][1] for r in others):
            return True, entity
        held = {r.ticker for r in rows} & {r.ticker for r in self.identity.tickers.get(entity, [])}
        return bool(held & own), entity

    def _between(self, s: str, day: str, past: list[tuple[str, str, str]]) -> str | None:
        """The filer when nobody holds the new ticker yet, because its first filing under it came later: the next holder,
        if that filing is days away or the old ticker was its own; else the old ticker's holder while it still holds any."""
        later = min((r.valid_from for _, r in self.identity.holders.get(s, []) if r.valid_from > day), default=None)
        then = self.identity.owner_of(s, later) if later else None
        old = self.identity.owner_of(past[1][0], past[1][2]) if len(past) > 1 else None
        if then is not None and (then == old or later <= _shift(day, STOP_GRACE_DAYS)):
            return then
        return old if any(r.holds(day) for r in self.identity.tickers.get(old, [])) else None

    def _not_that_day(self, symbol: str, entity: str | None, day: str) -> File | None:
        """The member's own file, when its interval starts after ``day`` or has already ended: its owner held the symbol on ``day``."""
        if entity is None:
            return None
        found = sorted({f for t, *_ in self.index.walk(symbol, day) for f in self.by_ticker.get(t, [])
                        if not f.trades(day) and self._owner(f) == entity}, key=lambda f: f.perma)
        return self._one(found) if found else None

    def _listed(self, symbol: str, day: str) -> File | None:
        """The one company Tiingo lists without a price file under a ticker the member had, and under its name."""
        found = {f for t, at, _, _ in self.index.walk(symbol, day) for f in self.unpriced.get(t, [])
                 if (name := company_key(self.index.name_of(t, at))) and name == company_key(f.name)}
        return next(iter(found)) if len(found) == 1 else None

    def explain(self, symbol: str, day: str) -> dict:
        """What each route saw. For a person asking why a member is refused."""
        s = _fold(symbol, "member")
        entity = self.identity.owner_of(s, day)
        walk = self.index.walk(s, day)

        def show(f: File) -> dict:
            return {**asdict(f), "owner": self._owner(f) if f.last else None}
        names = self._names(s, day, entity)
        return {"answer": asdict(self.answer(symbol, day)), "sec_holder": entity, "log": [
                    {"ticker": t, "from": a, "until": b, "handed_on": h, "name": self.index.name_of(t, a)} for t, a, b, h in walk],
                "sec_files": [f.perma for f in self._sec(entity, day)], "holders": {
                    t: [[e, r.valid_from, r.valid_to, r.primary] for e, r in self.identity.holders.get(t, [])] for t in sorted(names)},
                "files": [show(f) for t in sorted(names) for f in self.by_ticker.get(t, []) + self.unpriced.get(t, [])]}

    def _names(self, s: str, day: str, entity: str | None) -> set[str]:
        return {s} | {t for t, *_ in self.index.walk(s, day)} | {r.ticker for r in self.identity.tickers.get(entity, [])}

    def _reach(self, s: str) -> set[str]:
        """Every ticker the log joins to ``s``, forward or back, on any day."""
        reach, todo = set(), [s]
        while todo:
            t = todo.pop()
            if t not in reach:
                reach.add(t)
                todo += [*self.index.renamed[t].values(), *self.index.came[t].values()]
        return reach

    def cuts(self, span: Span, first: str, until: str) -> list[str]:
        """Every day inside the stay on which an input that decides the answer can change."""
        s = _fold(span.symbol, "member")
        lo, hi = max(span.start, first), min(span.end or until, until)
        if lo >= hi:
            return []
        rows = [r for _, r in self.identity.holders.get(s, [])]
        entities = {e for t in self._reach(s) for e, _ in self.identity.holders.get(t, [])}
        rows += [r for e in entities for r in self.identity.tickers.get(e, [])]
        tickers = {s} | {r.ticker for e in entities for r in self.identity.tickers.get(e, [])}
        reach, days = self._reach(s), {lo}
        for t in reach:
            days |= self.index.breaks[t] | {d for d, _ in self.index.company.get(t, [])}
            days |= {d for x in self.index.span_of.get(t, []) for d in (x.start, x.end) if d}
        for t in reach | tickers:
            for f in self.by_ticker.get(t, []):
                days |= {f.first, _shift(f.last, 1), _shift(f.last, STOP_GRACE_DAYS + 1)}
                rows += self.identity.tickers.get(self._owner(f), [])            # what _filer reads
                rows += [r for _, r in self.identity.holders.get(f.ticker, [])]
        days |= {r.valid_from for r in rows} | {_shift(r.valid_to, 1) for r in rows if r.valid_to}
        days |= {_shift(r.valid_from, -STOP_GRACE_DAYS) for r in rows if r.ticker == s}   # what _between reads
        return sorted(d for d in days if lo <= d < hi)


def member_rows(res: Resolver, first: str, until: str) -> list[dict]:
    """Every stay from ``first`` to before ``until``, split where the answer changes. No two rows share a file on a day."""
    rows: list[dict] = []
    for span in res.index.spans:
        cuts = res.cuts(span, first, until)
        ends = cuts[1:] + [min(span.end or until, until)]
        for a, b in zip(cuts, ends):
            got = asdict(res.answer(span.symbol, a))
            last = rows[-1] if rows else None
            if last and (last["symbol"], last["stay"], last["until"]) == (span.symbol, span.start, a) and all(last[k] == v for k, v in got.items()):
                last["until"] = b
            else:
                rows.append({"symbol": span.symbol, "from": a, "until": b, "stay": span.start, **got})
    return _unshare(rows)


def _unshare(rows: list[dict]) -> list[dict]:
    """Two members on one file the same day: the one the file is named for keeps it, else the one the log leads to it.
    The others are refused: they are share classes the store has no file for. So is a member with only SEC data behind it,
    when the log led another member to that file that day, even though that member was refused it."""
    claims: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        if r["refused"]:
            claims[r["refused"]].append(r)
    by_file: dict[str, list[dict]] = defaultdict(list)
    out = []
    for r in rows:
        (by_file[r["perma"]] if r["status"] == "RESOLVED" else out).append(r)
    for perma, group in by_file.items():
        days = sorted({d for r in [*group, *claims[perma]] for d in (r["from"], r["until"])})
        for r in group:
            pieces: list[dict] = []
            for a, b in pairwise(days):
                if not (r["from"] <= a and b <= r["until"]):
                    continue
                here = [x for x in group if x["from"] <= a and b <= x["until"]]
                named = [x for x in here if x["direct"]] or [x for x in here if "INDEX" in x["basis"]]
                taken = r["basis"] == "SEC" and any(x["from"] <= a and b <= x["until"] for x in claims[perma])
                keep = not taken and (len(here) == 1 or named == [r])
                piece = {**r, "from": a, "until": b}
                if not keep:
                    piece |= {"status": "SHARED_FILE", "perma": None, "basis": None, "direct": False,
                              "file_first": None, "file_last": None}
                if pieces and pieces[-1]["until"] == a and pieces[-1]["status"] == piece["status"]:
                    pieces[-1]["until"] = b
                else:
                    pieces.append(piece)
            out += pieces
    return sorted(out, key=lambda r: (r["symbol"], r["from"]))


# ------------------------------------------------------------------------------------------------ sectors and earnings


def member_key(row: dict) -> str:
    """What a sector label is kept under: the permanent id. Without one, the symbol, the stay in the index and the filer
    together: a symbol alone would hand one company's label to the next one to use it."""
    return row["perma"] or f"symbol:{row['symbol']}:{row['stay']}:{row['cik']}"


def sector_rows(members: list[dict], observed: list[dict]) -> tuple[list[dict], int]:
    """Dated labels per member. ``observed``: ``{"day", "symbol", "sector", "revision"}``, one page revision a day.

    A label belongs to the member holding that symbol on the page's day. A page label for a symbol that is not a
    member that day is not used, and is counted: the page can be a few days early or late on a change."""
    by_symbol: dict[str, list[dict]] = defaultdict(list)
    for m in members:
        by_symbol[_fold(m["symbol"], "member")].append(m)
    out: dict[tuple[str, str], dict] = {}
    unused = 0
    for o in observed:
        day = _day(o["day"], "sector label")
        hit = [m for m in by_symbol.get(normalize_ticker(o["symbol"]) or "", []) if m["from"] <= day < m["until"]]
        if not hit:
            unused += 1
            continue
        row = {"key": member_key(hit[0]), "day": day, "sector": o["sector"], "revision": o["revision"]}
        if out.setdefault((row["key"], day), row)["sector"] != row["sector"]:
            raise CompanyListError(f"{row['key']} has two sectors on {day}")
    return [out[k] for k in sorted(out)], unused


@dataclass(frozen=True)
class Acceptance:
    """One file of 8-K acceptance rows and what it was asked for: filing days first to last, and which filers (None: all)."""
    path: Path
    first: str
    last: str
    filers: frozenset[int] | None = None


def earnings_rows(members: list[dict], paths: list[Path], cal: D1.Calendar) -> list[dict]:
    """Every 8-K (not 8-K/A) with Item 2.02 by a member's filer, with the session gap its acceptance falls in.

    ``when`` is ``overnight`` (after the last close, before the next open; weekends count), or ``intraday``.
    ``session_before`` closed strictly before acceptance and ``session_after`` is the next one: the earnings night is
    the gap between them. An intraday release has no night."""
    ciks = {m["cik"] for m in members if m["cik"] is not None}
    out: dict[str, dict] = {}
    for path in paths:
        with Path(path).open(encoding="utf-8") as fh:
            for line in fh:
                r = json.loads(line)
                if r.get("form") != "8-K" or "2.02" not in (r.get("items") or []):
                    continue
                mine = sorted(ciks & {int(c) for c in r["ciks"]})
                if not mine:
                    continue
                at = D1._utc(r["acceptance_utc"])
                i = cal.session_before(at)
                row = {"accession": r["accession"], "ciks": mine, "acceptance_utc": r["acceptance_utc"],
                       "session_before": cal.days[i], "session_after": cal.days[i + 1],
                       "when": "overnight" if at < cal.opens[i + 1] else "intraday"}
                if out.setdefault(r["accession"], row) != row:
                    raise CompanyListError(f"accession {r['accession']} has two acceptance times")
    return [out[a] for a in sorted(out)]


# ------------------------------------------------------------------------------------------------ the built list


class CompanyList:
    """A built list, checked against its own hashes when opened."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        self.summary = json.loads((self.root / "summary.json").read_text())
        if self.summary.get("schema") != SCHEMA:
            raise CompanyListError(f"{root}: not a {SCHEMA} list")
        for name, sha in self.summary["files"].items():
            if hashlib.sha256((self.root / name).read_bytes()).hexdigest() != sha:
                raise CompanyListError(f"{root}/{name} does not match its hash")
        self.rows = _jsonl(self.root / "members.jsonl")

    @cached_property
    def _sectors(self) -> dict[str, list[dict]]:
        out: dict[str, list[dict]] = defaultdict(list)
        for r in _jsonl(self.root / "sectors.jsonl"):
            out[r["key"]].append(r)
        return out

    @cached_property
    def _earnings(self) -> dict[int, list[dict]]:
        out: dict[int, list[dict]] = defaultdict(list)
        for r in _jsonl(self.root / "earnings.jsonl"):
            for c in r["ciks"]:
                out[c].append(r)
        return out

    def sector_on(self, key: str, day: str) -> dict:
        """The latest label seen on or before ``day``. Never a later one: a member with none yet reads None."""
        seen = [r for r in self._sectors.get(key, []) if r["day"] <= day]
        if not seen:
            return {"sector": None, "sector_seen": None, "sector_status": "NONE_YET"}
        r = seen[-1]
        fresh = r["day"] >= _shift(day, -STALE_SECTOR_DAYS)
        return {"sector": r["sector"], "sector_seen": r["day"], "sector_status": "OK" if fresh else "STALE"}

    def members(self, day: str) -> list[dict]:
        """Every member on ``day``: symbol, permanent id, price file and its interval, filer and sector, or the reason
        there is none. A day after the last one the member history and the price files both cover is refused."""
        _day(day, "day")
        if not self.summary["first_day"] <= day < self.summary["until"]:
            raise CompanyListError(f"{day} is outside {self.summary['first_day']} to before {self.summary['until']}")
        return [{**{k: r[k] for k in ("symbol", "status", "perma", "basis", "cik", "sec_cik", "file_first", "file_last", "refused")},
                 "price_file": f"prices/{r['perma']}.csv" if r["status"] == "RESOLVED" else None,
                 **self.sector_on(member_key(r), day)}
                for r in self.rows if r["from"] <= day < r["until"]]

    def last_known(self) -> dict:
        """The last members the list can prove and their day. For any later day they are stale, not current."""
        day = _shift(self.summary["until"], -1)
        return {"as_of": day, "membership": "LAST_KNOWN", "members": self.members(day)}

    def _company(self, symbol: str, day: str) -> list[dict]:
        """The rows of the company that held ``symbol`` on ``day``: its permanent id's, else its own stay under one filer."""
        row = next((r for r in self.rows if r["symbol"] == symbol and r["from"] <= day < r["until"]), None)
        if row is None:
            raise CompanyListError(f"{symbol} is not a member on {day}")
        return [r for r in self.rows if member_key(r) == member_key(row)]

    def _uncovered(self, cik: int | None, first: str, until: str) -> list[list[str]]:
        """The parts of ``first`` to before ``until`` for which no acceptance file was asked about this filer."""
        at, out = first, []
        for a in sorted(self.summary["acceptance"], key=lambda a: a["first"]) if cik is not None else []:
            if (a["filers"] is None or cik in a["filers"]) and a["last"] >= at and a["first"] < until:
                if a["first"] > at:
                    out.append([at, a["first"]])
                at = _shift(a["last"], 1)
        return [*out, [at, until]] if at < until else out

    def earnings(self, symbol: str, day: str) -> dict:
        """Item 2.02 filings made while the company that held ``symbol`` on ``day`` was a member, by its filer that day.

        A filing counts for the row holding ``session_after``, the first session that can react. ``not_covered`` lists the
        member days no source was asked about: no filing there means unknown, not no earnings."""
        rows = self._company(symbol, day)
        found = [{**f, "symbol": r["symbol"], "cik": r["cik"]} for r in rows if r["cik"] is not None
                 for f in self._earnings.get(r["cik"], []) if r["from"] <= f["session_after"] < r["until"]]
        gaps: list[dict] = []
        for r in rows:
            for a, b in self._uncovered(r["cik"], r["from"], r["until"]):
                gap = {"symbol": r["symbol"], "cik": r["cik"], "from": a, "until": b}
                if gaps and gaps[-1] == {**gap, "from": gaps[-1]["from"], "until": a}:
                    gaps[-1]["until"] = b
                else:
                    gaps.append(gap)
        return {"filings": sorted(found, key=lambda f: f["acceptance_utc"]), "not_covered": gaps}

    def company_filings(self, symbol: str, day: str) -> list[dict]:
        """Every Item 2.02 filing held for the filers that company ever had in the list, in or out of the index.

        ``member`` is the symbol it was a member under with that filer at ``session_after``, or None: outside those days
        the list does not say that the filer was this company."""
        rows = self._company(symbol, day)
        found = {r["accession"]: r for c in {r["cik"] for r in rows} - {None} for r in self._earnings.get(c, [])}
        return sorted(({**f, "member": next((r["symbol"] for r in rows if r["cik"] in f["ciks"]
                                             and r["from"] <= f["session_after"] < r["until"]), None)}
                       for f in found.values()), key=lambda f: f["acceptance_utc"])


class _Calendar(D1.Calendar):
    """D1's pinned session calendar (to 2026-06-30) with its opens, continued by the factory's pinned parts."""

    def __init__(self) -> None:
        super().__init__()
        doc = json.loads((D1.MANIFEST_ROOT / D1.CALENDAR[0][0]).read_text())
        self.opens = [D1.datetime.fromisoformat(r["opens"]).astimezone(D1.timezone.utc) for r in doc["sessions"]]
        tail = SessionManifest(CALENDAR_TAIL)
        ours = dict(zip(self.days, zip(self.opens, self.closes)))
        for day, s in zip(tail.days, tail.sessions):
            if day.isoformat() <= self.days[-1] and ours.get(day.isoformat()) == (s.opens, s.closes):
                continue
            if day.isoformat() <= self.days[-1]:
                raise CompanyListError(f"the calendar parts disagree on {day}")
            self.days.append(day.isoformat())
            self.opens.append(s.opens)
            self.closes.append(s.closes)
        self.version = f"{self.version} + {tail.version}"


def build(history: Path, changes: Path, identifiers: Path, files: Path, out: Path, *, sectors: Path | None = None,
          acceptance: list[Acceptance] | None = None, first: str = FIRST_DAY) -> dict:
    """Write the list into ``out``, which must not exist. The last day answered is the earlier of the member history's
    last row and the price store's last traded day."""
    out = Path(out).resolve()
    tmp = out.with_name("." + out.name + ".part")
    repo = Path(__file__).resolve().parents[1]
    if out.exists() or tmp.exists() or repo == out or repo in out.parents:
        raise CompanyListError(f"{out}: exists (or its .part does), or is inside the repository")
    res = Resolver(Index(history, changes), D1.Identity(identifiers), load_files(files))
    until, acceptance = _shift(min(res.store_last, res.index.days[-1]), 1), acceptance or []
    members = member_rows(res, _day(first, "first day"), until)
    labels, unused = sector_rows(members, _jsonl(sectors)) if sectors else ([], 0)
    cal = _Calendar()
    nights = earnings_rows(members, [a.path for a in acceptance], cal)
    body = {"members.jsonl": _dump(members), "sectors.jsonl": _dump(labels), "earnings.jsonl": _dump(nights)}
    inputs = {"history": history, "changes": changes, "identifiers": identifiers, "files": files,
              **({"sectors": sectors} if sectors else {}), **{f"acceptance_{i}": a.path for i, a in enumerate(acceptance)}}
    summary = {"schema": SCHEMA, "first_day": first, "until": until, "history_last": res.index.days[-1],
               "prices_last": res.store_last, "renames_not_joining_stays": res.index.unjoined,
               "acceptance": [{"first": a.first, "last": a.last, "filers": None if a.filers is None else sorted(a.filers)}
                              for a in acceptance],
               "files": {n: hashlib.sha256(b).hexdigest() for n, b in body.items()},
               "inputs_sha256": {k: D1._sha(p) for k, p in inputs.items()},
               "code": {"module_sha256": D1._sha(Path(__file__)), "revision": D1._code_revision()},
               "calendar": cal.version, "sector_labels_unused": unused, "earnings_filings": len(nights), "years": coverage(members, first, until)}
    tmp.mkdir(parents=True)
    for name, raw in body.items():
        (tmp / name).write_bytes(raw)
    (tmp / "summary.json").write_text(json.dumps(summary, indent=1, sort_keys=True) + "\n")
    os.replace(tmp, out)
    return summary


def _acceptance(path: str, first: str, last: str, filers: str) -> Acceptance:
    only = None if filers == "all" else frozenset(
        r["cik"] for r in _jsonl(Path(filers) / "members.jsonl") if r["cik"] is not None)
    if _day(first, path) > _day(last, path):
        raise CompanyListError(f"{path}: {first} is after {last}")
    return Acceptance(Path(path), first, last, only)


def coverage(members: list[dict], first: str, until: str) -> dict[str, dict[str, int]]:
    """Members by status on the first day of each year answered."""
    days = sorted({first} | {f"{y}-01-01" for y in range(int(first[:4]) + 1, int(until[:4]) + 1)})
    return {d: dict(sorted(Counter(m["status"] for m in members if m["from"] <= d < m["until"]).items()))
            for d in days if d < until}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("files")
    for flag in ("--meta", "--data-dir", "--out"):
        f.add_argument(flag, required=True, type=Path)
    b = sub.add_parser("build")
    for flag in ("--history", "--changes", "--identifiers", "--files", "--out"):
        b.add_argument(flag, required=True, type=Path)
    b.add_argument("--sectors", type=Path)
    b.add_argument("--acceptance", nargs=4, action="append", default=[], metavar=("FILE", "FIRST_DAY", "LAST_DAY", "FILERS"),
                   help="the filing days the file was asked for; FILERS is 'all' or the built list whose filers it was cut to")
    b.add_argument("--first", default=FIRST_DAY)
    e = sub.add_parser("explain")
    for flag in ("--history", "--changes", "--identifiers", "--files"):
        e.add_argument(flag, required=True, type=Path)
    e.add_argument("ask", nargs="+", metavar="SYMBOL:DAY")
    m = sub.add_parser("members")
    m.add_argument("--list", required=True, type=Path)
    m.add_argument("--day", required=True)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "files":
            if a.out.exists():
                raise CompanyListError(f"{a.out} exists")
            rows = export_files(a.meta, a.data_dir)
            a.out.write_bytes(_dump(rows))
            print(json.dumps({"files": len(rows)}))
        elif a.cmd == "build":
            s = build(a.history, a.changes, a.identifiers, a.files, a.out, sectors=a.sectors, acceptance=[_acceptance(*x) for x in a.acceptance],
                      first=a.first)
            print(json.dumps({k: s[k] for k in ("until", "earnings_filings", "sector_labels_unused", "years")}, indent=1))
        elif a.cmd == "explain":
            res = Resolver(Index(a.history, a.changes), D1.Identity(a.identifiers), load_files(a.files))
            for ask in a.ask:
                symbol, _, day = ask.partition(":")
                print(json.dumps({"ask": ask, **res.explain(symbol, _day(day, ask))}, sort_keys=True))
        else:
            sys.stdout.buffer.write(_dump(CompanyList(a.list).members(a.day)))
    except (CompanyListError, D1.UniverseBuildError, D1.U.UniverseError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
