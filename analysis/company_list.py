"""S&P 500 members on any date, each on its permanent id, with sector and earnings nights (GRID#1210).

Usage:
    python -m analysis.company_list build --history HISTORY.csv --changes CHANGES.csv --identifiers SECURITY_MASTER.jsonl \\
        --files FILES.jsonl --out NEW_DIR [--sectors SECTORS.jsonl] [--acceptance ACCEPTANCE.jsonl ...]
    python -m analysis.company_list files   --meta TIINGO_META.json --data-dir SMALLCAP_STORE --out FILES.jsonl
    python -m analysis.company_list members --list DIR --day 2014-06-02
    python -m analysis.company_list explain --history ... --changes ... --identifiers ... --files ... LSI:2010-01-04

A ticker is a label that moves between companies; a price file here is named by Tiingo's permanent id
(``analysis/smallcap_universe.py``). This module joins the two by date, from sources and rules, with no table of
renames kept by hand. ``members`` answers "members on date D, with sector and price file": one row per member, and a
member that cannot be tied to exactly one file says why instead of guessing. Reference: ``docs/reference/COMPANY_LIST.md``.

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

Both routes naming one file, or only one route naming one, resolves the member (``basis`` says which). Every other
member says why it has no price file that day:

* ``NO_PRICE_THAT_DAY``: the id is known, and its file starts later or has ended.
* ``NO_PRICE_FILE``: the id is known, and the store has no file for it.
* ``NO_ID``: no company in Tiingo's list could be tied to the member. ``cik`` still names the filer, where SEC data does.
* ``UNSURE_HISTORY``: a file is there, but its bars that day may be the other side of a merger (``Resolver._filer``).
* ``SHARED_FILE``: the only file found belongs to another member that day (a second share class). Two members never share one.
* ``CONFLICT``: the routes name different files. ``SEVERAL_FILES``: the SEC route names more than one and the log none.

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

        #: Every day a ticker changed hands or left, folded: the day a file under the old meaning must have ended by.
        self.breaks: dict[str, set[str]] = defaultdict(set)
        self.renamed: dict[str, dict[str, str]] = defaultdict(dict)   # old -> day -> new
        self.company: dict[str, list[tuple[str, str]]] = defaultdict(list)   # ticker -> (day, company name)
        with Path(changes).open(encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                day, t = _day(r["date"], str(changes)), _fold(r["ticker"], str(changes))
                self.company[t].append((day, r["company"]))
                if r["reason"] != "rename":
                    continue
                other = _fold(r["related"], str(changes))
                old, new = (t, other) if r["action"] == "remove" else (other, t)
                if self.renamed[old].setdefault(day, new) != new:
                    raise CompanyListError(f"{changes}: {old} renamed twice on {day}")
                self.breaks[old].add(day)
                self.breaks[new].add(day)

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
            later = sorted(d for d in self.breaks[t] if d > at)
            if later and later[0] in self.renamed[t]:
                out.append((t, at, later[0], True))
                t, at = self.renamed[t][later[0]], later[0]
                continue
            # The stay in the index that holds ``at`` bounds what the log says about the ticker.
            end = next((s.end for s in self.span_of[t] if s.start <= at and (s.end is None or at < s.end)), at)
            if later and (end is None or later[0] <= end):
                out.append((t, at, later[0], True))
            else:
                out.append((t, at, end, False))
            return out

    def before(self, ticker: str, day: str) -> tuple[str, str] | None:
        """The log's last rename into ``ticker`` by ``day``: (its day, the old ticker), or None."""
        return max(((d, old) for old, new in self.renamed.items() for d, to in new.items() if to == ticker and d <= day),
                   default=None)

    def names(self, symbol: str, day: str) -> set[str]:
        """Every ticker the member has had: back through the log's renames up to ``day``, and on from there."""
        out, t, at = {w[0] for w in self.walk(symbol, day)}, symbol, day
        while True:
            back = self.before(t, at)
            if back is None or back[1] in out:
                return out
            at, t = back
            out.add(t)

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
    basis: str | None = None  # SEC+INDEX | SEC | INDEX | INDEX_NAME
    cik: int | None = None    # the filer holding the symbol that day
    direct: bool = False      # the file carries the symbol itself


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

    @staticmethod
    def _one(files: list[File]) -> File | None:
        """The one file, or, where Tiingo gives one company two ids under one ticker and name (a new place of
        incorporation, say) with bars on the same days, the one that trades longest."""
        if len({(f.ticker, company_key(f.name)) for f in files}) != 1 or not (len(files) == 1 or company_key(files[0].name)):
            return None
        latest = sorted(files, key=lambda f: f.last)
        return latest[-1] if len(files) == 1 or latest[-1].last > latest[-2].last else None

    def _sec(self, entity: str | None, day: str) -> list[File]:
        if entity is None:
            return []
        ever = {r.ticker for r in self.identity.tickers.get(entity, [])}
        return sorted({f for t in ever for f in self.by_ticker.get(t, []) if f.trades(day) and self._owner(f) == entity},
                      key=lambda f: f.perma)

    def _index(self, symbol: str, day: str) -> tuple[File, str] | None:
        """The file the rename log leads to and the basis, or None."""
        for ticker, start, until, handed_on in self.index.walk(symbol, day):
            found = [f for f in self.by_ticker.get(ticker, []) if f.trades(day) and f.last >= _shift(start, -STOP_GRACE_DAYS)]
            if handed_on:
                found = [f for f in found if f.last < _shift(until, STOP_GRACE_DAYS)]
                if not found:
                    continue
            tied = {f: how for f in found if (how := self._tied(f, ticker, day, until, handed_on))}
            f = self._one(list(tied))
            return (f, tied[f]) if f else None
        return None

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
        pick = led[0] if led else None
        cik = self.cik_of.get(entity)
        if pick is None and (only := self._one(sec)):
            pick, basis = only, "SEC"
        elif pick is None and len(sec) > 1:
            return Answer("SEVERAL_FILES", cik=cik)
        elif pick is None:
            if (known := self._not_that_day(s, entity, day)) is not None:
                return Answer("NO_PRICE_THAT_DAY", known.perma, "SEC", cik)
            if (known := self._listed(s, day)) is not None:
                return Answer("NO_PRICE_FILE", known.perma, "NAME", cik)
            return Answer("NO_ID", cik=cik)
        else:
            sure, filer = self._filer(s, entity, pick, day)
            if sec and pick not in sec and filer == entity:
                return Answer("CONFLICT", cik=cik)
            if not sure:
                return Answer("UNSURE_HISTORY", cik=cik)
            cik, basis = self.cik_of.get(filer), "SEC+INDEX" if pick in sec else led[1]
        return Answer("RESOLVED", pick.perma, basis, cik, pick.ticker == s)

    def _filer(self, s: str, entity: str | None, f: File, day: str) -> tuple[bool, str | None]:
        """Whether the file's bars on ``day`` are surely this member's, and which entity filed for it then.

        The file's owner is the filer when it held one of the member's tickers by ``day``: another entity holding the
        symbol that day is a mistyped filing or a namesake. Else the owner came later (a new parent company), the filer
        is whoever held the symbol, and Tiingo may have joined the file to either side of a merger. Two signs of that:

        * the owner was itself another listed company on ``day`` (AMB took over ProLogis and its ticker);
        * another company held the file's ticker on ``day``, and no ticker passed straight from the filer to the owner
          (DOW became DWDP under a new parent, which then took DuPont's DD: that file starts with DuPont's prices)."""
        owner = self._owner(f)
        if entity is None and (back := self.index.before(s, day)):   # its first filing under the new ticker came later
            entity = self.identity.owner_of(back[1], _shift(back[0], -1))
        if owner is None or entity is None or owner == entity:
            return True, entity or owner
        rows, names = self.identity.tickers.get(owner, []), self.index.names(s, day)
        if any(r.ticker in names and r.valid_from <= day for r in rows):
            return True, owner
        if any(r.holds(day) for r in rows):
            return False, entity
        if f.ticker == s or self.identity.owner_of(f.ticker, day) in (None, entity):
            return True, entity
        held = {r.ticker for r in rows}
        passed = any(t in held and any(r.ticker == t for r in self.identity.tickers.get(entity, []))
                     for t, *_ in self.index.walk(s, day))
        return passed, entity

    def _not_that_day(self, symbol: str, entity: str | None, day: str) -> File | None:
        """The member's own file, when it starts after ``day`` or has already ended: its owner held the symbol on ``day``."""
        if entity is None:
            return None
        return self._one(sorted({f for t, *_ in self.index.walk(symbol, day) for f in self.by_ticker.get(t, [])
                                 if not f.trades(day) and self._owner(f) == entity}, key=lambda f: f.perma))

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
        """Every ticker the log can lead to from ``s``, on any day."""
        reach, todo = set(), [s]
        while todo:
            t = todo.pop()
            if t not in reach:
                reach.add(t)
                todo += self.index.renamed[t].values()
        return reach

    def cuts(self, span: Span, first: str, until: str) -> list[str]:
        """Every day inside the stay on which an input that decides the answer can change."""
        s = _fold(span.symbol, "member")
        lo, hi = max(span.start, first), min(span.end or until, until)
        if lo >= hi:
            return []
        rows = [r for _, r in self.identity.holders.get(s, [])]
        entities = {e for e, _ in self.identity.holders.get(s, [])}
        tickers = {s} | {r.ticker for e in entities for r in self.identity.tickers.get(e, [])}
        reach, days = self._reach(s), {lo}
        for t in reach:
            days |= self.index.breaks[t]
        for t in reach | tickers:
            for f in self.by_ticker.get(t, []):
                days |= {f.first, _shift(f.last, 1), _shift(f.last, STOP_GRACE_DAYS + 1)}
                rows += self.identity.tickers.get(self._owner(f), [])            # what _filer reads
                rows += [r for _, r in self.identity.holders.get(f.ticker, [])]
        days |= {r.valid_from for r in rows} | {_shift(r.valid_to, 1) for r in rows if r.valid_to}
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
            if last and last["symbol"] == span.symbol and last["until"] == a and all(last[k] == v for k, v in got.items()):
                last["until"] = b
            else:
                rows.append({"symbol": span.symbol, "from": a, "until": b, **got})
    return _unshare(rows)


def _unshare(rows: list[dict]) -> list[dict]:
    """Two members on one file the same day: the one the file is named for keeps it, else the one the log leads to it.
    The others are refused: they are share classes the store has no file for."""
    by_file: dict[str, list[dict]] = defaultdict(list)
    out = []
    for r in rows:
        (by_file[r["perma"]] if r["status"] == "RESOLVED" else out).append(r)
    for group in by_file.values():
        days = sorted({d for r in group for d in (r["from"], r["until"])})
        for r in group:
            pieces: list[dict] = []
            for a, b in pairwise(days):
                if not (r["from"] <= a and b <= r["until"]):
                    continue
                here = [x for x in group if x["from"] <= a and b <= x["until"]]
                named = [x for x in here if x["direct"]] or [x for x in here if "INDEX" in x["basis"]]
                keep = len(here) == 1 or (named == [r])
                piece = {**r, "from": a, "until": b}
                if not keep:
                    piece |= {"status": "SHARED_FILE", "perma": None, "basis": None, "direct": False}
                if pieces and pieces[-1]["until"] == a and pieces[-1]["status"] == piece["status"]:
                    pieces[-1]["until"] = b
                else:
                    pieces.append(piece)
            out += pieces
    return sorted(out, key=lambda r: (r["symbol"], r["from"]))


# ------------------------------------------------------------------------------------------------ sectors and earnings


def member_key(row: dict) -> str:
    """What a sector label is kept under: the permanent id, else the symbol of an unresolved stay."""
    return row["perma"] or f"symbol:{row['symbol']}"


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
        """Every member on ``day``: symbol, permanent id, price file, filer and sector, or the reason there is none."""
        _day(day, "day")
        if not self.summary["first_day"] <= day < self.summary["until"]:
            raise CompanyListError(f"{day} is outside {self.summary['first_day']} to before {self.summary['until']}")
        return [{**{k: r[k] for k in ("symbol", "status", "perma", "basis", "cik")},
                 "price_file": f"prices/{r['perma']}.csv" if r["status"] == "RESOLVED" else None,
                 **self.sector_on(member_key(r), day)}
                for r in self.rows if r["from"] <= day < r["until"]]

    def earnings(self, symbol: str, day: str) -> list[dict]:
        """The Item 2.02 filings of the company that held ``symbol`` on ``day``, over all its stays in the list."""
        row = next((r for r in self.rows if r["symbol"] == symbol and r["from"] <= day < r["until"]), None)
        if row is None:
            raise CompanyListError(f"{symbol} is not a member on {day}")
        ciks = {r["cik"] for r in self.rows if r["cik"] is not None and (
            r is row or (row["perma"] is not None and r["perma"] == row["perma"]))}
        found = {r["accession"]: r for c in ciks for r in self._earnings.get(c, [])}
        return sorted(found.values(), key=lambda r: r["acceptance_utc"])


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
          acceptance: list[Path] | None = None, first: str = FIRST_DAY) -> dict:
    """Write the list into ``out``, which must not exist. The last day answered is the store's last traded day."""
    out = Path(out).resolve()
    tmp = out.with_name("." + out.name + ".part")
    repo = Path(__file__).resolve().parents[1]
    if out.exists() or tmp.exists() or repo == out or repo in out.parents:
        raise CompanyListError(f"{out}: exists (or its .part does), or is inside the repository")
    res = Resolver(Index(history, changes), D1.Identity(identifiers), load_files(files))
    until = _shift(res.store_last, 1)
    members = member_rows(res, _day(first, "first day"), until)
    labels, unused = sector_rows(members, _jsonl(sectors)) if sectors else ([], 0)
    cal = _Calendar()
    nights = earnings_rows(members, acceptance or [], cal)
    body = {"members.jsonl": _dump(members), "sectors.jsonl": _dump(labels), "earnings.jsonl": _dump(nights)}
    inputs = {"history": history, "changes": changes, "identifiers": identifiers, "files": files,
              **({"sectors": sectors} if sectors else {}), **{f"acceptance_{i}": p for i, p in enumerate(acceptance or [])}}
    summary = {"schema": SCHEMA, "first_day": first, "until": until,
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
    b.add_argument("--acceptance", type=Path, action="append")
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
            s = build(a.history, a.changes, a.identifiers, a.files, a.out, sectors=a.sectors, acceptance=a.acceptance,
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
