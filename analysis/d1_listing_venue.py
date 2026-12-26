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

import dataclasses
import html
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Iterable

RULE_VERSION = "d1-g15-venue-rule-v1"  # v1: the 10-K cover is a fourth source (operator, 2026-12-11)
COVER_FROM = date(2019, 5, 2)  # the 8-K cover's 12(b) table (FAST Act modernization, effective 2019-05-02)
#: Annual-report covers are read from 2010: the first D1 events (2012) request closes from late 2011, so a cover
#: filed from 2010 can set the state at their window start.
ANNUAL_FROM = date(2010, 1, 1)

OTC = "OTC"  # an over-the-counter venue named where a table names exchanges: not an exchange

LISTED = "LISTED"
NOT_LISTED = "NOT_LISTED"
UNKNOWN = "UNKNOWN"

REG_FORMS = ("8-A12B", "8-A12B/A")
REM_FORMS = ("25", "25/A", "25-NSE", "25-NSE/A")
BREAK_FORMS = ("10-12B", "10-12B/A", "8-K12B", "8-K12B/A", "15-12B", "15-12B/A")
COVER_FORMS = ("8-K",)
#: The annual report (and its transition-period form, the same cover). Amendments are never read: a 10-K/A need not
#: restate the 12(b) classes as of its own acceptance (operator's condition, 2026-12-11), so all are ignored.
ANNUAL_FORMS = ("10-K", "10-KT")
ANNUAL_AMENDMENTS = ("10-K/A", "10-KT/A")

# Venue names, most specific first; OTC venues come first and are not exchanges. Each pattern's match is masked before the next runs, so "NYSE American"
# never also counts as "NYSE". Nasdaq's tiers (Global Select, Global, Capital) are one exchange, The Nasdaq Stock
# Market LLC.
_EXCHANGES: tuple[tuple[str, str], ...] = (
    (OTC, r"over[-\s]the[-\s]counter|\botc(?:qx|qb|\s*bb)?\b|pink\s*(?:sheets|open\s+market|market|current)|"
          r"\bpink\b|bulletin\s+board|grey\s+market"),
    ("NYSE American", r"nyse[\s-]*american|nyse[\s-]*mkt|nyse[\s-]*amex|american\s+stock\s+exchange|\bamex\b"),
    ("NYSE Arca", r"nyse[\s-]*arca|\barca\b|archipelago"),
    ("NYSE Texas", r"nyse[\s-]*texas"),
    ("NYSE Chicago", r"nyse[\s-]*chicago|chicago\s+stock\s+exchange"),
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
# Older tables often name an exchange by its city alone ("New York", "Pacific"). These bare names are read only inside
# a 12(b) table, and only when the full names find nothing there.
_BARE_RE = [(name, re.compile(pat, re.I)) for name, pat in (
    ("NYSE", r"\bnew\s+york\b"), ("NYSE American", r"\bamerican\b"), ("NYSE Arca", r"\bpacific\b"),
    ("NYSE Chicago", r"\bchicago\b|\bmidwest\b"), ("Nasdaq BX", r"\bboston\b"), ("Nasdaq PHLX", r"\bphiladelphia\b"))]

# Common equity under other names: Swiss "registered shares", Canadian restricted, subordinate or multiple voting shares.
_COMMON = re.compile(r"\bcommon\b|\bordinary\s+shares?\b|\bregistered\s+shares?\b|"
                     r"\b(?:restricted|subordinated?|multiple|limited)\s+voting\s+shares?\b", re.I)
_NOT_COMMON = re.compile(r"\bwarrants?\b|\brights?\b|\bnotes?\b|\bdebentures?\b|\bpreferred\b|\bpreference\b|"
                         r"\bdepositary\b|\bunits?\b|\bbonds?\b|%|\bdue\s+(?:19|20)\d\d\b", re.I)
_NONE = re.compile(r"^(?:none|n/?a|not\s+applicable|[-–—\s.:;,*]|\(?\s*\)?)*$", re.I)
# Another class whatever else the title says: a claim on or a right to the equity, a debt, a preference or a coupon.
_OTHER_CLASS = re.compile(r"\bwarrants?\b|\brights?\b|\bnotes?\b|\bdebentures?\b|\bpreferred\b|\bpreference\b|"
                          r"\bbonds?\b|%|\bdue\s+(?:19|20)\d\d\b|\bexchangeable\b|\bsubordinated\s+units?\b", re.I)
# The common equity of a partnership, a limited liability company or a trust, which the issuer calls units, shares or
# interests (#1129, review of #1674: MLP "Common Units representing limited partner interests" read as another
# class). Units of any other kind (a SPAC's "Units, each consisting of ...", a fund's bare "Units") stay another class.
_EQUITY_UNITS = re.compile(
    r"\bcommon\s+(?:limited\s+partner(?:ship)?\s+)?units?\b|\blimited\s+partner(?:ship)?\s+units?\b|"
    r"\bunits?\s*\(?\s*represent\w*\s+(?:[a-z’'\s,]{0,60}?)(?:limited\s+partner|limited\s+liability\s+company|beneficial)|"
    r"\b(?:units?|shares?|certificates?)\s+of\s+beneficial\s+interest\b|^\W*limited\s+liability\s+company\s+interests\b",
    re.I)
# Common equity under the plainest names: "Capital Stock", "Class A Stock", or shares not otherwise qualified (a Swiss
# or Cayman company's "Shares", "Class A Shares", "Shares representing limited liability company interests").
# "per share" is a par value, not a class: "$.01 par value per share, of First Trust ..." is a title's broken-off tail.
_EQUITY_SHARES = re.compile(r"\bcapital\s+stock\b|\bclass\s+[a-z]\s+stock\b|(?<!per )\bshares?\b", re.I)


def classify_title(title: str) -> bool | None:
    """True if a class title is the company's common equity; False if it is another class; None if unreadable.

    Common equity: common (or ordinary) stock, and the other names a company gives it (:data:`_COMMON`): a
    partnership's, an LLC's or a trust's units, shares or certificates (:data:`_EQUITY_UNITS`), "Capital Stock",
    "Class A Stock" and shares not otherwise qualified (:data:`_EQUITY_SHARES`).

    Warrants, rights, notes, debentures, preferred, exchangeable shares, an MLP's subordinated units and anything with a coupon (``%`` or "due
    20xx") are not common, even when they mention it ("Common Stock Purchase Rights", "Units, each consisting of one
    share of Class A common stock and one warrant"). Nor are depositary shares or units, unless the units are the
    issuer's own equity ("Depositary Units representing limited partner interests")."""
    t = " ".join(title.split())
    if not t:
        return None
    if _OTHER_CLASS.search(t):
        return False
    if _EQUITY_UNITS.search(t):
        return True
    if _NOT_COMMON.search(t):
        return False
    return bool(_COMMON.search(t) or _EQUITY_SHARES.search(t))


def exchanges_in(text: str, bare: bool = False) -> list[tuple[int, int, str]]:
    """Every venue name in ``text`` as (start, end, normalized name), in text order. With ``bare``, city-only names
    are read too (for a 12(b) table in which the full names find nothing)."""
    masked = text
    out: list[tuple[int, int, str]] = []
    for name, rx in _EXCHANGE_RE + (_BARE_RE if bare else []):
        for m in rx.finditer(masked):
            out.append((m.start(), m.end(), name))
        masked = rx.sub(lambda m: " " * len(m.group(0)), masked)
    merged: list[tuple[int, int, str]] = []
    for s, e, n in sorted(out):  # one venue split by its own pattern ("OTC" + "Bulletin Board"): one match
        if merged and merged[-1][2] == n == OTC and not text[merged[-1][1]:s].strip(" ,"):
            merged[-1] = (merged[-1][0], e, n)
        else:
            merged.append((s, e, n))
    return merged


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


#: The rest of an exchange's name after the part ``exchanges_in`` matches ("The Nasdaq| Stock Market LLC", "New York
#: Stock Exchange|, Inc.", "NYSE Arca|, Inc. ( )"). Left in place it reads as the next row's title: a lone "Inc." is a
#: row of its own, not common, and a table laid out by column is then not seen as one (review of #1674: FHN).
_EXCHANGE_TAIL = re.compile(r"^\W*(?:(?:global\s+select|global|capital|national)\s+market\b|(?:stock\s+)?market\b)?"
                            r"(?:[\s,]*(?:llc\b|l\.l\.c\.|inc\b\.?|incorporated\b))?(?:\s*\(\s*\))*", re.I)


def _after_exchange(text: str) -> str:
    """``text`` with the rest of the previous exchange's name taken off its start."""
    return _EXCHANGE_TAIL.sub("", text, count=1)


def table_rows(segment: str) -> list[ClassRow]:
    """Split a 12(b) table's text into rows. Each row ends at an exchange name; its title is the text before it,
    after the previous row's exchange (a trading symbol, if present, stays in the title and does not matter)."""
    rows: list[ClassRow] = []
    pos = 0
    for start, end, name in exchanges_in(segment) or exchanges_in(segment, bare=True):
        title = _after_exchange(segment[pos:start]) if rows else segment[pos:start]
        title = title.strip(" ,;:")
        if title or rows == []:
            rows.append(ClassRow(title, classify_title(title), name))
        elif rows:  # two exchanges after one title ("NYSE and NYSE Chicago"): the same class on both
            prev = rows[-1]
            if prev.common is False and names_common_class(prev.title):
                # a table laid out by column (every title, then every symbol, then every exchange): which class is
                # on which exchange cannot be read
                rows[-1] = prev = ClassRow(prev.title, None, prev.exchange)
            rows.append(ClassRow(prev.title, prev.common, name))
        pos = end
    tail = segment[pos:].strip(" ,;:.")  # as it was: a short tail is read as a wrapped title only when nothing else is left
    if rows and tail and rows[-1].common and _NOT_COMMON.search(tail) and len(tail.split()) <= 3:
        # a title wrapped around the exchange column ("Common Stock Purchase | NYSE | Rights"): not common. A longer
        # tail is a row of its own with no exchange (warrants listed nowhere), not a wrapped title.
        rows[-1] = ClassRow(f"{rows[-1].title} {tail}", False, rows[-1].exchange)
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
    form: str = ""  # the EDGAR form type, as filed ("8-A12B/A", "25-NSE", "8-K", ...); set by the receipt
    accession: str = ""  # the filing's accession number, so a reading can be traced to its document


_LABELS = re.compile(
    r"title\s+of\s+(?:each\s+)?class(?:\s+of\s+securities)?|\(\s*title\s+of\s+class\s*\)|"
    r"(?:trading|ticker)\s+symbols?\s*(?:\(\s*s\s*\))?|of\s+the\s+securities\s+exchange\s+act\s+of\s+1934\s*:?|"
    r"name\s+of\s+(?:each\s+)?exchange\s+on\s+which\s+(?:it\s+is\s+|each\s+class\s+is\s+(?:to\s+be\s+)?)?registered|"
    r"name\s+of\s+(?:each\s+)?exchange(?:\s+on)?|(?:on\s+)?which\s+each\s+class\s+is\s+to\s+be\s+registered|"
    r"each\s+class\s+is\s+to\s+be\s+registered|to\s+be\s+so\s+registered|^\s*of\s+the\s+(?:exchange\s+)?act\s*:?",
    re.I)


def _table(text: str, head: str, ends: Iterable[str]) -> str | None:
    """The text of a 12(b) table: after its heading, before the first end marker, with the column labels removed."""
    m = re.search(head, text, re.I)
    if not m:
        return None
    rest = text[m.end():]
    hi = len(rest)
    for p in ends:
        e = re.search(p, rest, re.I)
        if e and e.start() < hi:
            hi = e.start()
    seg = _LABELS.sub(" ", rest[:hi])
    return " ".join(seg.split()).strip(" :;,.")


_8A_HEAD = r"securities\s+(?:to\s+be\s+)?registered\s+(?:pursuant\s+to|under)\s+section\s+12\s*\(\s*b\s*\)"
#: Some filings put the table straight after the address, with no 12(b) heading: its column label starts it.
_8A_HEAD_BARE = r"title\s+of\s+each\s+class"
_12G = r"securities\s+(?:to\s+be\s+)?registered\s+(?:pursuant\s+to|under)\s+section\s+12\s*\(\s*g"
_8A_END = (_12G, r"if\s+this\s+form\s+relates",
           r"securities\s+act\s+registration\s+(?:statement\s+)?file\s+number", r"\bitem\s+1\b")


def parse_8a12b(accepted: datetime, raw: bytes | str) -> Evidence:
    """An 8-A12B: REG of the exchanges named on its common-stock rows; NONE if it registers no common class on an
    exchange; BREAK if its 12(b) table cannot be read."""
    text = to_text(raw)
    seg = _table(text, _8A_HEAD, _8A_END)
    if seg is None:
        g = re.search(_12G, text, re.I)
        bare = re.search(_8A_HEAD_BARE, text, re.I)
        if bare and not (g and g.start() < bare.start()):
            seg = _table(text, _8A_HEAD_BARE, _8A_END)
        elif g:
            return Evidence(accepted, "NONE", reason="8-A12B: a 12(g) registration only")
    if seg is None:
        return Evidence(accepted, "BREAK", reason="8-A12B: no 12(b) table")
    if _NONE.match(seg):
        return Evidence(accepted, "NONE", reason="8-A12B: its 12(b) table says none")
    rows = table_rows(seg)
    if not rows:
        if classify_title(seg) is False:
            return Evidence(accepted, "NONE", reason="8-A12B: no common class on an exchange")
        return Evidence(accepted, "BREAK", reason="8-A12B: no exchange named")
    if any(r.common is None for r in rows):
        return Evidence(accepted, "BREAK", reason="8-A12B: a class title is unreadable")
    common = frozenset(r.exchange for r in rows if r.common and r.exchange != OTC)
    if not common:
        return Evidence(accepted, "NONE", reason="8-A12B: no common class on an exchange")
    return Evidence(accepted, "REG", common)


_COMMON_NOUN = re.compile(r"\b(?:class\s+[a-z]\s+)?(?:common\s+(?:capital\s+)?(?:stock|shares?|units?)|ordinary\s+shares?|registered\s+shares?|"
                          r"(?:restricted|subordinated?|multiple|limited)\s+voting\s+shares?)\b(?!\s+purchase\b)", re.I)
_COMPONENT = frozenset({"of", "for", "into", "purchase", "representing", "underlying", "consisting", "to", "per",
                        "exchangeable", "convertible"})


def names_common_class(title: str) -> bool:
    """Whether a description listing several classes names common (or ordinary) stock as a class of its own.

    A removal notice can list every class it removes in one description: "Common Stock, $0.0001 par value Warrants to
    purchase common stock". ``classify_title`` reads such a description as warrants. Here a mention of common stock
    is a class of its own unless one of the two words before it makes it a part of another class ("one share of
    common stock", "warrants to purchase common stock", "convertible into ..."), or "purchase" follows it ("Common
    Stock Purchase Rights"). "Shares of common stock" at the very start is the class itself."""
    for m in _COMMON_NOUN.finditer(title):
        before = title[: m.start()]
        if re.fullmatch(r"\W*shares?\s+of\s*", before, re.I):
            return True
        words = re.findall(r"[a-z]+", before.lower())[-2:]
        if not _COMPONENT.intersection(words):
            return True
    return False


def parse_form25(accepted: datetime, raw: bytes | str) -> Evidence:
    """A Form 25 / 25-NSE: REM of the named exchange for a common class; NONE for another class; BREAK if the class
    or the exchange cannot be read. Exchange-filed notices are XML (``notificationOfRemoval``); issuer-filed ones
    are a page whose class stands before "(Description of class of securities)" and whose exchange stands before
    "(Exact name of Issuer ..., and name of Exchange ...)"."""
    t = raw.decode("latin-1") if isinstance(raw, bytes) else raw
    cls = re.search(r"<descriptionClassSecurity>(.*?)</descriptionClassSecurity>", t, re.S)
    exch = re.search(r"<exchange>.*?<entityName>(.*?)</entityName>", t, re.S)
    if cls and exch:
        title, where = html.unescape(cls.group(1)), html.unescape(exch.group(1))
    else:
        text = to_text(t)
        lab_x = re.search(r"\(\s*exact\s+name\s+of\s+(?:issuer|registrant)", text, re.I)
        lab_c = re.search(r"\(\s*description\s+of\s+class\s+of\s+securities\s*\)", text, re.I)
        if not lab_x:
            return Evidence(accepted, "BREAK", reason="Form 25: no exchange label")
        top = re.search(r"commission\s+file\s+number|notification\s+of\s+removal", text[: lab_x.start()], re.I)
        where = text[top.end() if top else 0: lab_x.start()]
        rest = text[lab_x.end():]
        lab_n = re.search(r"\(\s*name\s+of\s+(?:the\s+)?exchange", rest[:400], re.I)
        if lab_n and not exchanges_in(where):  # the exchange on a line of its own, above "(Name of Exchange ...)"
            where = rest[rest.find(")") + 1: lab_n.start()]
        if lab_c and lab_c.start() > lab_x.start():
            before = text[: lab_c.start()]
            title = before[before.rfind(")") + 1:]
        else:  # no class label: the class stands between the address label and the rule boxes
            m = re.search(r"principal\s+executive\s+offices\s*\)(.*?)please\s+place\s+an\s+x", text[lab_x.end():],
                          re.I | re.S)
            if not m:
                return Evidence(accepted, "BREAK", reason="Form 25: no class label")
            title = m.group(1)
        # a class written after its label ("Description of class of securities: Common Stock"): drop the label
        title = re.sub(r"^\W*(?:description\s+of\s+)?class(?:es)?\s+of\s+securit(?:y|ies)\s*:?", "", title.strip(),
                       flags=re.I)
    common = classify_title(title)
    if common is not True and title and names_common_class(title):
        common = True  # a description listing several classes, common stock among them
    if common is False:  # another class: says nothing about common stock, whatever the exchange line holds
        return Evidence(accepted, "NONE", reason="Form 25: not a common class")
    names = {n for _, _, n in exchanges_in(where)}
    if common is None or len(names) != 1 or OTC in names:
        return Evidence(accepted, "BREAK", reason="Form 25: class or exchange unreadable")
    return Evidence(accepted, "REM", frozenset(names))


COVER_NONE = "8-K: cover says none"
COVER_OTC_ONLY = "8-K: common class on an OTC venue only"
COVER_EMPTY = "8-K: cover table empty"
COVER_DELISTING = "8-K: cover table speaks of a delisting"
COVER_BOTH = "8-K: common class on an exchange and an OTC venue"
_DELISTING = re.compile(
    r"delist|suspen(?:d|sion)|form\s+25\b|removed?\s+from\s+listing|remove\s+the\s+\w+(?:\s+\w+)?\s+from\s+listing"
    r"|pink\s+open\s+market|not\s+(?:currently\s+)?(?:be\s+)?(?:listed|trad(?:ed|ing))\s+on"
    r"|ceased?\s+(?:to\s+)?trad|no\s+longer\s+(?:be\s+)?(?:listed|trad)|began\s+trading\s+(?:exclusively\s+)?(?:on|in)\s+the\s+"
    r"(?:otc|over)|quoted\s+on\s+the\s+otc|traded\s+(?:on|in)\s+the\s+(?:otc|over)", re.I)
#: The cover readings that prove a company had no exchange-listed common equity (``proof_not_listed``).
PROOF_REASONS = (COVER_NONE, COVER_OTC_ONLY)

_COVER_HEAD = r"securities\s+registered\s+(?:or\s+to\s+be\s+registered\s+)?pursuant\s+to\s+section\s+12\s*\(\s*b\s*\)"
_COVER_END = (r"indicate\s+by\s+check\s+mark", r"check\s+the\s+appropriate\s+box", r"emerging\s+growth\s+company",
              r"\bitem\s+\d+\.\d+", r"former\s+name\s+or\s+former\s+address", r"securities\s+registered\s+pursuant\s+to\s+"
              r"section\s+12\s*\(\s*g")


def parse_8k_cover(accepted: datetime, raw: bytes | str) -> Evidence:
    """An 8-K's cover table (filed 2019-05-02 or later): COVER with the exchanges of its common rows (empty when the
    table says "None", lists no common class, or names only an OTC venue); NONE when no table is found or a title is
    unreadable."""
    return _parse_cover(accepted, raw, "8-K")


#: 10-K readings that agree with a proving 8-K cover: passed over by ``proof_not_listed``, never proof themselves.
ANNUAL_AGREES = ("10-K: " + COVER_NONE.split(": ", 1)[1], "10-K: " + COVER_OTC_ONLY.split(": ", 1)[1])


def parse_10k_cover(accepted: datetime, raw: bytes | str) -> Evidence:
    """A 10-K's (or 10-KT's) cover table, read as an 8-K cover is (operator, 2026-12-11: "Yes, add 10-K covers").
    Its readings carry the prefix ``10-K:``, so none is in :data:`PROOF_REASONS`: a 10-K cover moves the venue state
    but never proves a company unlisted (kind (b) stays with the 8-K cover, as the G3 ruling was drafted).

    The operator's ruling: "an unreadable cover or one with no 12(b) table leaves the state UNKNOWN, never listed".
    So every reading that is not a cover (an 8-K's ``NONE``) is a ``BREAK`` here: the state becomes unknown, and a
    listing known from earlier filings does not carry past a 10-K whose table cannot be read. A hand check found
    unreadable tables that say "None" in a form the reader does not know ("Nil", a label split across lines)."""
    ev = _parse_cover(accepted, raw, "10-K")
    return dataclasses.replace(ev, kind="BREAK") if ev.kind == "NONE" else ev


#: A 10-K 12(b) table longer than this (characters) has no end marker the reader knows and is not read.
ANNUAL_TABLE_MAX = 15000
#: 10-K headings also say "registered under Section 12(b)" (older small-company covers).
_ANNUAL_HEAD = (r"securities\s+registered\s+(?:or\s+to\s+be\s+registered\s+)?(?:pursuant\s+to|under)\s+section\s+"
                r"12\s*\(\s*b\s*\)")
#: A 10-K cover whose 12(b) heading did not survive rendering still has the table's own labels.
_ANNUAL_LABEL_HEAD = (r"title\s+of\s+(?:each\s+)?class\W+(?:trading\s+symbol\(?s?\)?\W+)?name\s+of\s+(?:each\s+)?"
                      r"exchange\s+on\s+which\s+registered")


#: 10-K tables also end at "registered under Section 12(g)" or "registered pursuant to 12(g)".
_ANNUAL_END = _COVER_END + (r"aggregate\s+market\s+value", r"documents\s+incorporated\s+by\s+reference",
                            r"\bpart\s+i\b", r"securities\s+(?:to\s+be\s+)?registered\s+(?:pursuant\s+to|under)\s+(?:section\s+)?12\s*\(\s*g",)


def _annual_segment(text: str) -> str | None:
    seg = _table(text, _ANNUAL_HEAD, _ANNUAL_END)
    if seg is not None:
        return _annual_clean(seg)
    first_check = re.search(r"indicate\s+by\s+check\s+mark", text, re.I)
    label = re.search(_ANNUAL_LABEL_HEAD, text, re.I)
    if label is None or first_check is None or label.start() > first_check.start():
        return None  # only the cover's own table, before its first check box
    seg = _table(text, _ANNUAL_LABEL_HEAD, _ANNUAL_END)
    return None if seg is None else _annual_clean(seg)


def _annual_clean(seg: str) -> str:
    """Zero-width characters and the label variants older 10-K covers use ("(Title of each class)", "Title of each
    share"), which the shared label list does not remove."""
    seg = re.sub(r"[\u200b\u200c\u200d\u2060\ufeff]", " ", seg)
    seg = re.sub(r"\(?\s*title\s+of\s+(?:each\s+)?(?:class|share)(?:es|s)?\s*\)?", " ", seg, flags=re.I)
    seg = re.sub(r"(?:^|\s)[\u2013\u2014-]+(?=\s)", " ", seg)  # "Title of each class \u2013 None"
    seg = re.sub(_ANNUAL_HEAD + r"(?:\s+of\s+the\s+(?:exchange\s+)?act)?\s*:?", " ", seg, flags=re.I)  # heading twice
    seg = re.sub(r"\b(?:on\s+)?which\s+registered\b", " ", seg, flags=re.I)  # a label split across lines
    return " ".join(seg.split()).strip(" :;,.")


_IN_UNITS = re.compile(_COMMON_NOUN.pattern + r"(?:[^.;]|\.(?=\d)){0,60}?\bincluded\s+(?:as\s+(?:a\s+)?part\s+of|in)\s+the\s+units?\b",
                       re.I)


def _one_exchange_listing(seg: str) -> frozenset[str] | None:
    """A 10-K table laid out by column (every title, then every exchange) or with the exchange in a sentence ("These
    securities are registered on the New York Stock Exchange"): the rows cannot be paired, but when the table names
    a common class and exactly one venue, an exchange, the common class is on it. A SPAC's "Class A shares included
    as part of the units" is not counted as a common class here, as the row reader does not count it."""
    names = {n for _, _, n in exchanges_in(seg)}
    own = _IN_UNITS.sub(" ", seg)
    if len(names) == 1 and OTC not in names and names_common_class(own) and not _DELISTING.search(seg):
        return frozenset(names)
    return None


def _parse_cover(accepted: datetime, raw: bytes | str, label: str) -> Evidence:
    def why(reason: str) -> str:
        return f"{label}: {reason.split(': ', 1)[1]}"

    text = to_text(raw)
    seg = _annual_segment(text) if label == "10-K" else _table(text, _COVER_HEAD, _COVER_END)
    if seg is None:
        return Evidence(accepted, "NONE", reason=f"{label}: no 12(b) cover table")
    if label == "10-K" and len(seg) > ANNUAL_TABLE_MAX:  # no end marker: the "table" runs into the report
        return Evidence(accepted, "NONE", reason=f"{label}: cover table has no end")
    if _NONE.match(seg):
        # Only an explicit "None" / "N/A" / "Not applicable" is a statement. An empty table (labels only, or the
        # heading straight before the next section) still reads as not listed, but it proves nothing: absence of
        # text may be a rendering the reader did not catch.
        if re.search(r"\bnone\b|\bn/?a\b|not\s+applicable", seg, re.I):
            return Evidence(accepted, "COVER", frozenset(), reason=why(COVER_NONE))
        return Evidence(accepted, "COVER", frozenset(), reason=why(COVER_EMPTY))
    rows = table_rows(seg)
    one = _one_exchange_listing(seg) if label == "10-K" else None
    if not rows or any(r.common is None for r in rows) or not any(r.common for r in rows):
        if one:
            return Evidence(accepted, "COVER", one, reason=f"{label}: one exchange, common class named")
    if not rows:
        return Evidence(accepted, "NONE", reason=f"{label}: cover table unreadable")
    if any(r.common is None for r in rows):
        return Evidence(accepted, "NONE", reason=f"{label}: a cover title is unreadable")
    common = [r for r in rows if r.common]
    listed = frozenset(r.exchange for r in common if r.exchange != OTC)
    if listed and _DELISTING.search(seg):
        # A footnote in the table ("the NYSE suspended trading in the common stock and filed a Form 25") reads as a
        # common row on that exchange. A cover that speaks of delisting is not a listing (fifth review of #1671).
        return Evidence(accepted, "BREAK", reason=why(COVER_DELISTING))
    if listed and any(r.exchange == OTC for r in common):
        # The common class on an exchange and on an OTC venue at once: a footnote or a stale row (sixth review).
        return Evidence(accepted, "BREAK", reason=why(COVER_BOTH))
    if listed:
        return Evidence(accepted, "COVER", listed)
    if common:
        return Evidence(accepted, "COVER", frozenset(), reason=why(COVER_OTC_ONLY))
    # Rows, none read as common. Not proof of anything: a title of listed common equity can be read as another class
    # ("Common Stock and associated Preferred Stock Purchase Rights", "Shares of Beneficial Interest").
    return Evidence(accepted, "COVER", frozenset(), reason=f"{label}: no class read as common")


# ---------------------------------------------------------------------------------------------- the rule

_STATE_UNKNOWN = None  # the exchange set is not known


class _Fold:
    """The venue state while filings are read in order: the exchange set (``None``: unknown) and the exchanges a
    removal dropped that no registration has added back since. A cover may not re-list a dropped exchange: a cover
    that names one (a footnote about the delisting read as a row, say) makes the state unknown (fifth review of
    #1671). Only a new 8-A12B on that exchange re-lists it."""

    __slots__ = ("state", "dropped")

    def __init__(self) -> None:
        self.state: frozenset[str] | None = _STATE_UNKNOWN
        self.dropped: frozenset[str] = frozenset()

    def step(self, ev: Evidence) -> None:
        self.state = self._next(ev)

    def _next(self, ev: Evidence) -> frozenset[str] | None:
        state = self.state
        if ev.kind == "NONE":
            return state
        if ev.kind == "BREAK":
            return _STATE_UNKNOWN
        if ev.kind == "COVER":
            if ev.exchanges & self.dropped:
                return _STATE_UNKNOWN
            return ev.exchanges
        if ev.kind == "REG":
            self.dropped -= ev.exchanges
            return (state or frozenset()) | ev.exchanges
        if ev.kind == "REM":
            self.dropped |= ev.exchanges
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
    basis: str = ""  # the kind (REG or COVER) of the last filing that made the state listed, for LISTED


def _utc(t: datetime) -> datetime:
    if t.tzinfo is None or t.utcoffset() is None:
        raise ValueError("evidence and acceptance times must be time-zone aware")
    return t.astimezone(timezone.utc)


def venue_status(evidence: Iterable[Evidence], window_start: datetime, acceptance: datetime) -> VenueDecision:
    """The listing status of one company for one event.

    ``evidence`` is the company's evidence in any order; only filings accepted strictly before ``acceptance`` (the
    event's A) are read. ``window_start`` is the start of the event's price request: midnight New York time at the
    start of the first of its 61 window sessions, so a filing accepted during that session already counts as a change
    inside the window. The event is ``LISTED`` only if the state was listed at ``window_start`` and stayed listed
    after every filing accepted from ``window_start`` up to A.
    Otherwise the first non-listed state met is returned (``NOT_LISTED`` or ``UNKNOWN``)."""
    a, w = _utc(acceptance), _utc(window_start)
    if w > a:
        raise ValueError("window_start is after the acceptance")
    known = sorted((e for e in evidence if _utc(e.accepted) < a), key=lambda e: _utc(e.accepted))
    fold = _Fold()
    used, basis, i = 0, "", 0
    while i < len(known) and _utc(known[i].accepted) < w:
        ev = known[i]
        before = fold.state
        fold.step(ev)
        state = fold.state
        used += ev.kind != "NONE"
        if _status(state) == LISTED and (_status(before) != LISTED or ev.kind in ("REG", "COVER")):
            basis = ev.kind
        i += 1
    state = fold.state
    if _status(state) != LISTED:
        why = ("no listing evidence before the window" if used == 0 else
               "not listed at the window start" if _status(state) == NOT_LISTED else
               "listing state unknown at the window start")
        return VenueDecision(_status(state), why, used)
    for ev in known[i:]:
        fold.step(ev)
        state = fold.state
        used += ev.kind != "NONE"
        if _status(state) != LISTED:
            return VenueDecision(_status(state), f"{ev.kind} inside the window ({ev.reason or 'listing change'})",
                                 used)
    return VenueDecision(LISTED, "listed through the window", used, basis)


def status_at(evidence: Iterable[Evidence], at: datetime) -> tuple[str, str]:
    """``(status, last)``: one company's listing status from the filings accepted strictly before ``at``, and the kind
    of the last filing that moved the state (``""`` when none did). No evidence is ``UNKNOWN``, never ``NOT_LISTED``.
    ``NOT_LISTED`` here leans toward "not listed" (safe when it refuses a close); it is not proof that a company was
    unlisted. For that, see ``proof_not_listed``."""
    a = _utc(at)
    fold = _Fold()
    last = ""
    for ev in sorted((e for e in evidence if _utc(e.accepted) < a), key=lambda e: _utc(e.accepted)):
        if ev.kind != "NONE":
            fold.step(ev)
            last = ev.kind
    return _status(fold.state), last


def proof_not_listed(evidence: Iterable[Evidence], at: datetime) -> str | None:
    """The reason a company provably had no exchange-listed common equity at ``at``, or ``None``.

    Stricter than ``status_at(...) == NOT_LISTED``. That status leans toward "not listed" because, for reading a
    close, not listed means refused. Here "not listed" takes an event out of the universe, so only a positive
    statement counts: the last filing accepted before ``at`` that moved the state is an 8-K cover whose 12(b) table
    says "None" or shows the common class only on an OTC venue (:data:`PROOF_REASONS`). An emptied state after a
    removal is not proof: the set may never have held the company's main listing (a listing made before EDGAR has no
    8-A12B), and in an exchange transfer the old exchange's Form 25 is often accepted before the new exchange's
    8-A12B. A cover with no row read as common, or an empty table, is not proof either.

    After the proving cover, **any** listing or registration-change filing voids the proof, whatever it was read as.
    An 8-A12B read as NONE ("Common Stock and associated Preferred Stock Purchase Rights" read as rights) may be the
    company's uplisting, and the rule reads only one cover per stretch, so nothing else would catch it. Only an 8-K
    that says nothing (no readable 12(b) table) is passed over, and so is a later 10-K cover that says the same thing
    (``ANNUAL_AGREES``: "None", or the common on an OTC venue only). A 10-K cover read any other way, or unreadable
    (a break), voids the proof. Evidence with no ``form`` is never passed over.

    **Before** the proving cover, the company must have no open 12(b) registration (third review of #1671). A cover
    filed between a company's 8-A12B and its first day of trading often still says "None", and the rule reads only
    one cover per stretch, so such a cover would otherwise prove years of "not listed". No proof when, from the
    filings accepted before the cover:
    * the venue state is LISTED; or
    * a 12(b) registration (8-A12B, Form 10, 8-K12B) is still open at the cover (``open_registrations``)."""
    a = _utc(at)
    before = sorted((e for e in evidence if _utc(e.accepted) < a), key=lambda e: _utc(e.accepted))
    last: int | None = None
    for i, ev in enumerate(before):
        if not (ev.kind == "NONE" and ev.form.split("/")[0] in COVER_FORMS) and ev.reason not in ANNUAL_AGREES:
            last = i
    if last is None:
        return None
    cover = before[last]
    if not (cover.kind == "COVER" and not cover.exchanges and cover.reason in PROOF_REASONS):
        return None
    prior = before[:last]
    # A removal takes effect 10 days after filing: before then the company may still be listed (fifth review of #1671).
    effective = [e for e in prior if not (e.kind == "REM" and _utc(e.accepted) + REMOVAL_EFFECT > _utc(cover.accepted))]
    if status_at(effective, cover.accepted)[0] == LISTED or open_registrations(prior, cover.accepted):
        return None
    return cover.reason


#: Forms that register a class under section 12(b). A Form 10 or an 8-K12B registers a spin-off's or a successor's
#: common on an exchange as an 8-A12B does (fourth review of #1671); their exchange is not read, so it is unknown.
REGISTRATION_FORMS = ("8-A12B", "10-12B", "8-K12B")
#: A Form 25 removes the class 10 days after it is filed (Rule 12d2-2(d)(1)); a cover filed in between can say "None"
#: while the stock still trades. A Form 15 deregistration takes up to 90 days (Rule 12g-4(a)). For the proof, each
#: closes a registration only once that time has passed: the longer reading, so the proof leans toward (a).
REMOVAL_EFFECT = timedelta(days=10)
DEREGISTRATION_EFFECT = timedelta(days=90)


def open_registrations(evidence: Iterable[Evidence], at: datetime) -> list[str]:
    """The 12(b) registrations still open at ``at`` (accession, or ``?`` with no accession; the rule is in
    ``proof_not_listed``). An 8-A12B, Form 10 (10-12B) or 8-K12B opens one; so does any evidence read as REG. A
    registration read as REG closes on a removal read as REM from its exchanges; one whose exchange is unknown closes
    on any removal read as REM. A 15-12B closes every open registration, whatever class it names: a company that
    deregisters a class under 12(b) is taken to have ended its exchange registration (the 15-12B's class is not
    read). A removal counts only from 10 days after its acceptance, a 15-12B from 90 days."""
    t = _utc(at)
    open_: list[tuple[str, frozenset[str] | None]] = []  # (accession, exchanges; None: unknown which)
    for ev in sorted(evidence, key=lambda e: _utc(e.accepted)):
        form = ev.form.split("/")[0]
        if form in REGISTRATION_FORMS or ev.kind == "REG":
            open_.append((ev.accession or "?", ev.exchanges if ev.kind == "REG" else None))
        elif form == "15-12B":
            if _utc(ev.accepted) + DEREGISTRATION_EFFECT <= t:
                open_ = []
        elif ev.kind == "REM":
            if _utc(ev.accepted) + REMOVAL_EFFECT > t:
                continue
            kept = []
            for acc, ex in open_:
                if ex is None:
                    continue  # unknown which exchange: any common removal closes it
                ex = ex - ev.exchanges
                if ex:
                    kept.append((acc, ex))
            open_ = kept
    return [acc for acc, _ in open_]


def evidence_to_json(ev: Evidence) -> dict:
    """One evidence item as a JSON object (the shape of ``venue_evidence.jsonl.gz``)."""
    return {"accepted": _utc(ev.accepted).strftime("%Y-%m-%dT%H:%M:%SZ"), "kind": ev.kind,
            "exchanges": sorted(ev.exchanges), "reason": ev.reason, "form": ev.form, "accession": ev.accession}


def evidence_from_json(obj: dict) -> Evidence:
    """The inverse of ``evidence_to_json``. Refuses an unknown kind or a malformed instant."""
    if obj.get("kind") not in ("REG", "REM", "COVER", "BREAK", "NONE"):
        raise ValueError(f"unknown evidence kind {obj.get('kind')!r}")
    at = datetime.strptime(obj["accepted"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return Evidence(at, obj["kind"], frozenset(obj.get("exchanges") or ()), obj.get("reason") or "",
                    obj.get("form") or "", obj.get("accession") or "")


# ---------------------------------------------------------------------------------------------- which filings to read


def cover_candidates(filings: Iterable[dict]) -> list[dict]:
    """The covers read for one company: in every stretch between two listing or registration filings (any
    :data:`REG_FORMS`, :data:`REM_FORMS` or :data:`BREAK_FORMS`, whatever class), the first 8-K filed on or after
    :data:`COVER_FROM` and the first 10-K or 10-KT (:data:`ANNUAL_FORMS`, never an amendment) filed on or after
    :data:`ANNUAL_FROM`. Every removal files a Form 25 under the company's CIK, so the state a cover sets carries
    forward until the next such filing; later covers in the stretch are not read.

    ``filings`` are one company's rows (``form``, ``accepted``, ``filing_date``), in any order."""
    rows = sorted(filings, key=lambda r: (r["accepted"], r.get("accession", "")))
    out: list[dict] = []
    open_8k = open_annual = True
    for r in rows:
        if r["form"] in REG_FORMS + REM_FORMS + BREAK_FORMS:
            open_8k = open_annual = True
        elif r["form"] in COVER_FORMS and r["filing_date"] >= COVER_FROM.isoformat() and open_8k:
            out.append(r)
            open_8k = False
        elif r["form"] in ANNUAL_FORMS and r["filing_date"] >= ANNUAL_FROM.isoformat() and open_annual:
            out.append(r)
            open_annual = False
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
