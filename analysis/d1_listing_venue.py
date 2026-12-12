"""D1 listing-venue rule under the G15 price-only exception (draft; #1129, contract §5.1, §9 G15).

Owner ruling of 2026-12-11 on #1129 ("go with both recommendations"): the G15 exception is **not** widened to
over-the-counter closes. A D1 event is read under the exception only when its company's common stock was
registered on a US national securities exchange throughout the event's price request, as shown by SEC EDGAR
listing filings that were accepted **before** the event's acceptance A:

* **Form 8-A12B** (and 8-A12B/A): a class registered under Exchange Act §12(b) on a named exchange;
* **Form 25 / 25-NSE** (and amendments): a class removed from listing on a named exchange;
* from 2019-05-02, the **8-K cover page** table "Securities registered pursuant to Section 12(b)": each class, its
  symbol and its exchange, or "None".

A company with no such evidence at a date is ``UNKNOWN`` and refused; it is never assumed listed. ``OTC`` (more
exactly: no common class registered on an exchange) is refused too. Only ``LISTED`` passes.

Point in time. Every piece of evidence counts from its EDGAR acceptance instant and only for events accepted
after it. A filing accepted after the event never changes the event's status, so a later delisting or a later
cover cannot select an earlier event in or out (contract §5.1: no future-informed universe selection).

This module is pure: it reads no database, network, clock or price. It gives

* :func:`classify_title`: whether a class title is the company's common stock;
* :func:`exchanges_in`: the exchanges a text names, normalized;
* :func:`parse_8a12b`, :func:`parse_form25`, :func:`parse_8k_cover`: one document's evidence;
* :func:`venue_status`: the rule, over one company's evidence, for one event's window.

The status names are :data:`LISTED`, :data:`NOT_LISTED` and :data:`UNKNOWN`. Nothing here closes G15 or admits
anything.
"""

from __future__ import annotations

import html
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Iterable

RULE_VERSION = "d1-g15-venue-rule-v0"
COVER_FROM = date(2019, 5, 2)  # the 8-K cover's 12(b) table (FAST Act modernization, effective 2019-05-02)

LISTED = "LISTED"
NOT_LISTED = "NOT_LISTED"
UNKNOWN = "UNKNOWN"

REG_FORMS = ("8-A12B", "8-A12B/A")
REM_FORMS = ("25", "25/A", "25-NSE", "25-NSE/A")
BREAK_FORMS = ("10-12B", "10-12B/A", "8-K12B", "8-K12B/A", "15-12B", "15-12B/A")
COVER_FORMS = ("8-K",)

# Exchange names, most specific first. Each pattern's match is masked before the next runs, so "NYSE American"
# never also counts as "NYSE". Nasdaq's tiers (Global Select, Global, Capital) are one exchange, The Nasdaq Stock
# Market LLC.
_EXCHANGES: tuple[tuple[str, str], ...] = (
    ("NYSE American", r"nyse\s*american|nyse\s*mkt|nyse\s*amex|american\s+stock\s+exchange|\bamex\b"),
    ("NYSE Arca", r"nyse\s*arca|\barca\b|archipelago"),
    ("NYSE Texas", r"nyse\s*texas"),
    ("NYSE Chicago", r"nyse\s*chicago|chicago\s+stock\s+exchange"),
    ("NYSE", r"new\s+york\s+stock\s+exchange|\bnyse\b"),
    ("Nasdaq PHLX", r"nasdaq\s*phlx|philadelphia\s+stock\s+exchange"),
    ("Nasdaq BX", r"nasdaq\s*bx|boston\s+stock\s+exchange"),
    ("Nasdaq", r"nasdaq"),
    ("Cboe BZX", r"cboe\s*bzx|bats\s*(?:bzx|exchange|global)|\bcboe\b|\bbats\b"),
    ("IEX", r"investors\s+exchange|\biex\b"),
    ("LTSE", r"long[-\s]term\s+stock\s+exchange|\bltse\b"),
    ("NSX", r"national\s+stock\s+exchange"),
)
_EXCHANGE_RE = [(name, re.compile(pat, re.I)) for name, pat in _EXCHANGES]

_COMMON = re.compile(r"\bcommon\b|\bordinary\s+shares?\b", re.I)
_NOT_COMMON = re.compile(r"\bwarrants?\b|\brights?\b|\bnotes?\b|\bdebentures?\b|\bpreferred\b|\bpreference\b|"
                         r"\bdepositary\b|\bunits?\b|\bbonds?\b|%|\bdue\s+(?:19|20)\d\d\b", re.I)
_NONE = re.compile(r"^(?:none|n/?a|not\s+applicable|[-–—\s.:;,*]|\(?\s*\)?)*$", re.I)


def classify_title(title: str) -> bool | None:
    """True if a class title is common (or ordinary) stock; False if it is another class; None if unreadable.

    Warrants, rights, notes, debentures, preferred, depositary shares, units and anything with a coupon (``%`` or
    "due 20xx") are not common, even when they mention it ("Common Stock Purchase Rights", "Units, each consisting
    of one share of Class A common stock and one warrant")."""
    t = " ".join(title.split())
    if not t:
        return None
    if _NOT_COMMON.search(t):
        return False
    return bool(_COMMON.search(t))


def exchanges_in(text: str) -> list[tuple[int, int, str]]:
    """Every exchange name in ``text`` as (start, end, normalized name), in text order."""
    masked = text
    out: list[tuple[int, int, str]] = []
    for name, rx in _EXCHANGE_RE:
        for m in rx.finditer(masked):
            out.append((m.start(), m.end(), name))
        masked = rx.sub(lambda m: " " * len(m.group(0)), masked)
    return sorted(out)


def to_text(raw: bytes | str) -> str:
    """A filing document as one line of plain text (tags dropped, entities decoded, whitespace collapsed)."""
    t = raw.decode("latin-1") if isinstance(raw, bytes) else raw
    t = re.sub(r"(?is)<(script|style)\b.*?</\1\s*>", " ", t)
    t = re.sub(r"(?s)<[^>]+>", " ", t)
    t = html.unescape(t).replace("\xa0", " ")
    return " ".join(t.split())


@dataclass(frozen=True)
class ClassRow:
    """One class of a 12(b) table: its title, read as common or not, and the exchange named after it."""

    title: str
    common: bool | None
    exchange: str


def table_rows(segment: str) -> list[ClassRow]:
    """Split a 12(b) table's text into rows. Each row ends at an exchange name; its title is the text before it,
    after the previous row's exchange (a trading symbol, if present, stays in the title and does not matter)."""
    rows: list[ClassRow] = []
    pos = 0
    for start, end, name in exchanges_in(segment):
        title = segment[pos:start].strip(" ,;:")
        if title or rows == []:
            rows.append(ClassRow(title, classify_title(title), name))
        elif rows:  # two exchanges after one title ("NYSE and NYSE Chicago"): the same class on both
            rows.append(ClassRow(rows[-1].title, rows[-1].common, name))
        pos = end
    return rows


@dataclass(frozen=True)
class Evidence:
    """One filing's evidence about one company's listing.

    ``kind``: ``REG`` (common registered on ``exchanges``), ``REM`` (common removed from ``exchanges``), ``COVER``
    (common is registered on exactly ``exchanges``, empty for none), ``BREAK`` (a registration change the rule
    does not read, or a listing filing it cannot read: the state becomes unknown), or ``NONE`` (the filing says
    nothing about common stock: a debt or rights registration, or an 8-K with no readable 12(b) table)."""

    accepted: datetime  # EDGAR acceptance instant, UTC
    kind: str
    exchanges: frozenset[str] = frozenset()
    reason: str = ""


def _span(text: str, start_pats: Iterable[str], end_pats: Iterable[str]) -> str | None:
    lo = None
    for p in start_pats:
        m = re.search(p, text, re.I)
        if m and (lo is None or m.end() < lo):
            lo = m.end()
    if lo is None:
        return None
    hi = len(text)
    for p in end_pats:
        m = re.compile(p, re.I).search(text, lo)
        if m and m.start() < hi:
            hi = m.start()
    return text[lo:hi]


_8A_START = (r"name\s+of\s+each\s+exchange\s+on\s+which\s+(?:each\s+)?class\s+is\s+to\s+be\s+registered",)
_8A_END = (r"if\s+this\s+form\s+relates", r"securities\s+act\s+registration\s+(?:statement\s+)?file\s+number",
           r"securities\s+to\s+be\s+registered\s+pursuant\s+to\s+section\s+12\s*\(\s*g")


def parse_8a12b(accepted: datetime, raw: bytes | str) -> Evidence:
    """An 8-A12B: REG of the exchanges named on its common-stock rows; NONE if it registers no common class;
    BREAK if its 12(b) table cannot be read."""
    seg = _span(to_text(raw), _8A_START, _8A_END)
    if seg is None:
        return Evidence(accepted, "BREAK", reason="8-A12B: no 12(b) table")
    rows = table_rows(seg)
    if not rows:
        return Evidence(accepted, "BREAK", reason="8-A12B: no exchange named")
    if any(r.common is None for r in rows):
        return Evidence(accepted, "BREAK", reason="8-A12B: a class title is unreadable")
    common = frozenset(r.exchange for r in rows if r.common)
    if not common:
        return Evidence(accepted, "NONE", reason="8-A12B: no common class")
    return Evidence(accepted, "REG", common)


def parse_form25(accepted: datetime, raw: bytes | str) -> Evidence:
    """A Form 25 / 25-NSE (XML ``notificationOfRemoval``): REM of the named exchange for a common class; NONE for
    another class; BREAK if the class or the exchange cannot be read."""
    t = raw.decode("latin-1") if isinstance(raw, bytes) else raw
    cls = re.search(r"<descriptionClassSecurity>(.*?)</descriptionClassSecurity>", t, re.S)
    exch = re.search(r"<exchange>.*?<entityName>(.*?)</entityName>", t, re.S)
    if not cls or not exch:
        return Evidence(accepted, "BREAK", reason="Form 25: no class or exchange element")
    common = classify_title(html.unescape(cls.group(1)))
    names = {n for _, _, n in exchanges_in(html.unescape(exch.group(1)))}
    if common is None or len(names) != 1:
        return Evidence(accepted, "BREAK", reason="Form 25: class or exchange unreadable")
    if not common:
        return Evidence(accepted, "NONE", reason="Form 25: not a common class")
    return Evidence(accepted, "REM", frozenset(names))


_COVER_START = (r"name\s+of\s+each\s+exchange\s+on\s+which\s+registered",)
_COVER_END = (r"indicate\s+by\s+check\s+mark", r"check\s+the\s+appropriate\s+box", r"emerging\s+growth\s+company",
              r"\bitem\s+\d+\.\d+", r"former\s+name\s+or\s+former\s+address")


def parse_8k_cover(accepted: datetime, raw: bytes | str) -> Evidence:
    """An 8-K's cover table (filed 2019-05-02 or later): COVER with the exchanges of its common rows (empty when the
    table says "None" or lists no common class); NONE when no table is found or a title is unreadable."""
    text = to_text(raw)
    head = re.search(r"securities\s+registered\s+pursuant\s+to\s+section\s+12\s*\(\s*b\s*\)", text, re.I)
    if not head:
        return Evidence(accepted, "NONE", reason="8-K: no 12(b) cover table")
    seg = _span(text[head.end():], _COVER_START, _COVER_END)
    if seg is None:
        return Evidence(accepted, "NONE", reason="8-K: 12(b) cover table has no exchange column")
    seg = re.sub(r"\(\s*(?:title\s+of\s+each\s+class|trading\s+symbol\(?s?\)?)\s*\)", " ", seg, flags=re.I).strip()
    if _NONE.match(seg):
        return Evidence(accepted, "COVER", frozenset(), reason="8-K: cover says none")
    rows = table_rows(seg)
    if not rows:
        return Evidence(accepted, "NONE", reason="8-K: cover table unreadable")
    if any(r.common is None for r in rows):
        return Evidence(accepted, "NONE", reason="8-K: a cover title is unreadable")
    return Evidence(accepted, "COVER", frozenset(r.exchange for r in rows if r.common))


# ---------------------------------------------------------------------------------------------- the rule

_STATE_UNKNOWN = None  # the exchange set is not known


def _step(state: frozenset[str] | None, ev: Evidence) -> frozenset[str] | None:
    if ev.kind == "NONE":
        return state
    if ev.kind == "BREAK":
        return _STATE_UNKNOWN
    if ev.kind == "COVER":
        return ev.exchanges
    if ev.kind == "REG":
        return (state or frozenset()) | ev.exchanges
    if ev.kind == "REM":
        # Removal from an exchange the known set holds: drop it. Removal while the set is unknown, or from an
        # exchange the set does not hold, means the set was incomplete: unknown.
        if state is _STATE_UNKNOWN or not ev.exchanges <= state:
            return _STATE_UNKNOWN
        return state - ev.exchanges
    raise ValueError(f"unknown evidence kind {ev.kind!r}")


def _status(state: frozenset[str] | None) -> str:
    if state is _STATE_UNKNOWN:
        return UNKNOWN
    return LISTED if state else NOT_LISTED


@dataclass(frozen=True)
class VenueDecision:
    status: str  # LISTED, NOT_LISTED or UNKNOWN
    reason: str
    evidence_used: int  # filings accepted before A that moved the state


def _utc(t: datetime) -> datetime:
    if t.tzinfo is None or t.utcoffset() is None:
        raise ValueError("evidence and acceptance times must be time-zone aware")
    return t.astimezone(timezone.utc)


def venue_status(evidence: Iterable[Evidence], window_start: datetime, acceptance: datetime) -> VenueDecision:
    """The listing status of one company for one event.

    ``evidence`` is the company's evidence in any order; only filings accepted strictly before ``acceptance`` (the
    event's A) are read. ``window_start`` is the start of the event's price request (the first of its 61 window
    sessions, as an instant at or before that session's close). The event is ``LISTED`` only if the state was
    listed at ``window_start`` and stayed listed after every filing accepted from ``window_start`` up to A.
    Otherwise the first non-listed state met is returned (``NOT_LISTED`` or ``UNKNOWN``)."""
    a, w = _utc(acceptance), _utc(window_start)
    if w > a:
        raise ValueError("window_start is after the acceptance")
    known = sorted((e for e in evidence if _utc(e.accepted) < a), key=lambda e: _utc(e.accepted))
    state: frozenset[str] | None = _STATE_UNKNOWN
    used = 0
    i = 0
    while i < len(known) and _utc(known[i].accepted) <= w:
        state = _step(state, known[i])
        used += known[i].kind != "NONE"
        i += 1
    if _status(state) != LISTED:
        why = "no listing evidence before the window" if used == 0 else "not listed at the window start"
        return VenueDecision(_status(state), why, used)
    for ev in known[i:]:
        state = _step(state, ev)
        used += ev.kind != "NONE"
        if _status(state) != LISTED:
            return VenueDecision(_status(state), f"{ev.kind} inside the window ({ev.reason or 'listing change'})",
                                 used)
    return VenueDecision(LISTED, "listed through the window", used)


# ---------------------------------------------------------------------------------------------- which filings to read


def cover_candidates(filings: Iterable[dict]) -> list[dict]:
    """The 8-Ks whose covers are read for one company: in every stretch between two listing or registration
    filings (any :data:`REG_FORMS`, :data:`REM_FORMS` or :data:`BREAK_FORMS`, whatever class), the first 8-K
    filed on or after :data:`COVER_FROM`. The state a cover sets carries forward only until the next such filing,
    so one cover per stretch is all the rule can use; later 8-Ks in the stretch are not read.

    ``filings`` are one company's rows (``form``, ``accepted``, ``filing_date``), in any order."""
    rows = sorted(filings, key=lambda r: (r["accepted"], r.get("accession", "")))
    out: list[dict] = []
    open_stretch = True
    for r in rows:
        if r["form"] in REG_FORMS + REM_FORMS + BREAK_FORMS:
            open_stretch = True
        elif r["form"] in COVER_FORMS and r["filing_date"] >= COVER_FROM.isoformat() and open_stretch:
            out.append(r)
            open_stretch = False
    return out


def document_url(cik: str, accession: str, primary_document: str) -> str | None:
    """Where a filing's document is read: the primary document, the raw XML behind an ``xsl...`` rendering, or the
    full submission text when EDGAR lists no primary document. ``None`` for a paper filing (nothing to read)."""
    base = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace('-', '')}"
    if primary_document.endswith(".paper"):
        return None
    if not primary_document:
        return f"{base}/{accession}.txt"
    if primary_document.startswith("xsl"):
        primary_document = primary_document.split("/", 1)[1]
    return f"{base}/{primary_document}"
