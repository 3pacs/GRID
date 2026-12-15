"""Forward EDGAR 8-K collector for D1 (GRID #1129; readiness plan §5 step 3; contract §10.9 rules 3, 4 and 9).

Usage, from the repository root with the service environment loaded (no timer is installed by this change; the
timer is the operator's item 4 of the readiness plan, a separate approval):

    python -m ingestion.d1_forward.edgar_collector poll
    python -m ingestion.d1_forward.edgar_collector reconcile --date YYYY-MM-DD
    python -m ingestion.d1_forward.edgar_collector status --session YYYY-MM-DD
    python -m ingestion.d1_forward.edgar_collector verify-records

**What it stores.** Every filing of :data:`FORMS`, from every filer, into ``d1_edgar_filings`` as
``grid_d1_writer``, with durable-visibility receipts (``ingestion.d1_forward.store``):

* the 8-K and 8-K/A of D1-F1 and D1-F2 (any Items; the family is decided at D, not here);
* the forms the listing-venue rule reads (``analysis/d1_listing_venue.py``, revision 9 rule 2 applied forward by
  revision 10 rule 9): 8-A12B, Form 25 and 25-NSE, 10-12B, 8-K12B, 15-12B, 10-K and 10-KT, and their amendments.

For each it stores the EDGAR acceptance instant (clock 2), the form, the filer CIKs (the ``FILER`` and
``SUBJECT COMPANY`` blocks of the header; ``FILED BY``, an exchange filing a 25-NSE, is not a filer of the issuer's
security), the 8-K Items, each filer's SIC code (``filer_sic``) and the venue rule's reading of the filing
(``cover_12b``).

**Where each field comes from.** One request per filing reads EDGAR's ``<accession>-index-headers.html``. It holds
the filing's SGML header (acceptance, accession, form, ``<ITEMS>``, each filer's ``<CIK>``), the same header as
EDGAR renders it as text, with each filer's line ``STANDARD INDUSTRIAL CLASSIFICATION: ... [NNNN]``, and the list
of the filing's documents. ``filer_sic`` maps every filer CIK to the bracketed code of its own block in that text,
zero-padded to four digits, or to null when the block has no such line or the code is not one to four digits
(design §9). A second request reads the primary document when the venue rule reads the form, and the reading is
stored as ``cover_12b``: ``{"rule": <venue rule version>, "kind", "exchanges", "reason"}``, exactly what
``analysis.d1_listing_venue`` makes of that document. Amendments the rule never reads (8-K/A, 10-K/A, 10-KT/A)
store null. ``body_sha256`` hashes the index-headers bytes followed by the document's bytes when one was read.

**How filings are found.** ``poll`` reads EDGAR's latest-filings feed (all forms, ownership forms excluded), newest
first, page by page, back past the previous poll's high-water mark less :data:`OVERLAP`. It is **gap-free**
(``continuous``) only if it reached an entry at or before that mark; the feed holds about one business day, so a
longer outage is a gap. ``reconcile`` reads the SEC's daily form index for a date, published each night, and stores
any filing the polls missed; such a filing is stored after its D and is late (rule 3), and the run record counts
it as ``missed_by_polls``. ``status`` applies ruling (c) of ``analysis/d1_forward_rules.py`` to the run records.

**Run records** (``RunLog``): each run's start and end on the database clock, its coverage, every stored row with
its ``stored_at``, every receipt with its ``visible_by``, and every failure (a fetch, a parse, a write), with the
reason. A filing that fails is not stored; the high-water mark is held back before it, so the next poll tries it
again.

Free, under the SEC's fair-access policy: the repository's SEC identity and fetcher
(``ingestion.edgar_acceptance_backfill.make_http_fetch``: half the SEC's request rate, bounded retries, a stop on
HTTP 403). It reads no price, no outcome and no 2019-2025 D1 data.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import html
import json
import re
import sys
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import text

from analysis import d1_forward_rules as R
from analysis import d1_listing_venue as LV
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import store as ST

PRODUCER = "edgar_collector"
PRODUCER_VERSION = "d1-edgar-collector-v1"
STORE = "d1_edgar_filings"
ET = ZoneInfo("America/New_York")

EVENT_FORMS = ("8-K", "8-K/A")
VENUE_FORMS = (*LV.REG_FORMS, *LV.REM_FORMS, *LV.BREAK_FORMS, *LV.ANNUAL_FORMS, *LV.ANNUAL_AMENDMENTS)
FORMS = frozenset((*EVENT_FORMS, *VENUE_FORMS))
#: Forms stored with no venue reading: amendments the venue rule never reads.
UNREAD_FORMS = frozenset(("8-K/A", *LV.ANNUAL_AMENDMENTS))

FEED_URL = ("https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=&company=&dateb=&owner=exclude"
            "&start={start}&count={count}&output=atom")
FEED_COUNT = 100
MAX_PAGES = 40
#: How far a poll reads back past the previous poll's high-water mark, for a filing disseminated late.
OVERLAP = timedelta(hours=2)
INDEX_HEADERS_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{nodash}/{accession}-index-headers.html"
DOCUMENT_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{nodash}/{filename}"
DAILY_INDEX_URL = "https://www.sec.gov/Archives/edgar/daily-index/{y}/QTR{q}/form.{ymd}.idx"
#: Filings per store transaction (each followed by its receipt transaction).
CHUNK = 25
#: Source files whose sha256 each run records (the code a qualified producer version names).
CODE = ("ingestion/d1_forward/edgar_collector.py", "ingestion/d1_forward/store.py", "analysis/d1_listing_venue.py",
        "analysis/d1_visibility.py", "analysis/d1_forward_rules.py", "ingestion/edgar_acceptance_backfill.py")

_ACCESSION = re.compile(r"^[0-9]{10}-[0-9]{2}-[0-9]{6}$")
_ITEM = re.compile(r"^[0-9]{1,2}\.[0-9]{2}$")
_FILENAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

Fetch = Callable[[str], bytes]


class HeaderError(ValueError):
    """An index-headers page that cannot be read whole: the filing is not stored, and is tried again."""


# ---------------------------------------------------------------------------------------------- the feed


@dataclass(frozen=True)
class FeedEntry:
    accession: str
    form: str
    cik: str  # ten digits
    updated: datetime  # EDGAR's acceptance instant as the feed shows it, UTC


_ENTRY = re.compile(r"<entry>(.*?)</entry>", re.DOTALL)
_TAG = {k: re.compile(p, re.DOTALL) for k, p in {
    "title": r"<title>(.*?)</title>", "updated": r"<updated>(.*?)</updated>",
    "id": r"<id>\s*urn:tag:sec\.gov,2008:accession-number=([0-9-]+)\s*</id>",
    "term": r'<category[^>]*\bterm="([^"]*)"'}.items()}
_TITLE_CIK = re.compile(r"\((\d{10})\)\s*\([^()]*\)\s*$")


def parse_feed(raw: bytes) -> list[FeedEntry]:
    """The entries of one feed page. Read with fixed patterns, never an XML parser (no entity expansion). An entry
    that does not read whole is refused: the page is not used."""
    out = []
    for m in _ENTRY.finditer(raw.decode("latin-1")):
        body = m.group(1)
        got = {k: rx.search(body) for k, rx in _TAG.items()}
        if not all(got.values()):
            raise HeaderError("a feed entry lacks its title, updated time, accession or form")
        title = html.unescape(got["title"].group(1)).strip()
        cik = _TITLE_CIK.search(title)
        acc = got["id"].group(1)
        if not cik or not _ACCESSION.match(acc):
            raise HeaderError(f"a feed entry's CIK or accession does not read: {title[:80]!r}")
        updated = datetime.fromisoformat(got["updated"].group(1).strip())
        if updated.tzinfo is None:
            raise HeaderError("a feed entry's updated time has no offset")
        out.append(FeedEntry(acc, html.unescape(got["term"].group(1)).strip(), cik.group(1), updated.astimezone(UTC)))
    return out


@dataclass
class Coverage:
    high_water_before: datetime | None
    pages: int = 0
    entries: int = 0
    newest: datetime | None = None
    oldest: datetime | None = None
    continuous: bool = False
    reason: str = ""

    def record(self) -> dict:
        return {"high_water_before": _iso(self.high_water_before), "pages": self.pages, "entries": self.entries,
                "newest": _iso(self.newest), "oldest": _iso(self.oldest), "continuous": self.continuous,
                "reason": self.reason}


def read_feed(fetch: Fetch, high_water: datetime | None, *, max_pages: int = MAX_PAGES,
              count: int = FEED_COUNT) -> tuple[list[FeedEntry], Coverage]:
    """Feed pages, newest first, until one reaches back to ``high_water - OVERLAP``, the feed ends, or
    ``max_pages``. Gap-free only if an entry at or before ``high_water`` was read."""
    cov = Coverage(high_water)
    entries: list[FeedEntry] = []
    floor = None if high_water is None else high_water - OVERLAP
    for page_no in range(max_pages):
        page = parse_feed(fetch(FEED_URL.format(start=page_no * count, count=count)))
        cov.pages += 1
        entries += page
        if not page:
            break
        oldest = min(e.updated for e in page)
        if floor is not None and oldest <= floor:
            break
        if len(page) < count:
            break
    if entries:
        cov.newest, cov.oldest = max(e.updated for e in entries), min(e.updated for e in entries)
    cov.entries = len(entries)
    if high_water is None:
        cov.reason = "no earlier poll: coverage cannot be shown"
    elif cov.oldest is not None and cov.oldest <= high_water:
        cov.continuous, cov.reason = True, "reached the previous high-water mark"
    else:
        cov.reason = ("the feed ended before the previous high-water mark" if cov.pages < max_pages
                      else f"stopped at {max_pages} pages before the previous high-water mark")
    return entries, cov


# ---------------------------------------------------------------------------------------------- one filing


@dataclass(frozen=True)
class Document:
    type: str
    sequence: int
    filename: str


@dataclass(frozen=True)
class Header:
    accession: str
    form: str
    acceptance_utc: datetime
    items: tuple[str, ...] | None  # 8-K and 8-K/A only; None for other forms
    filer_ciks: tuple[str, ...]  # ten digits, sorted, deduplicated (FILER and SUBJECT COMPANY)
    filer_sic: dict[str, str | None]
    documents: tuple[Document, ...]
    notes: tuple[str, ...] = field(default=())

    def primary(self) -> Document | None:
        same = [d for d in self.documents if d.type == self.form]
        if same:
            return min(same, key=lambda d: d.sequence)
        first = [d for d in self.documents if d.sequence == 1]
        return first[0] if first else None


_SGML = re.compile(r"<SEC-HEADER>(.*?)</SEC-HEADER>", re.DOTALL)
_PRE = re.compile(r"<PRE>(.*?)</PRE>", re.DOTALL | re.IGNORECASE)
_BLOCKS = ("FILER", "SUBJECT-COMPANY")
_TEXT_BLOCK = re.compile(r"^(FILER|SUBJECT COMPANY|FILED BY|REPORTING-OWNER|REPORTING OWNER):\s*$", re.MULTILINE)
_TEXT_CIK = re.compile(r"CENTRAL INDEX KEY:\s*(\d{1,10})\s*$", re.MULTILINE)
_TEXT_SIC = re.compile(r"STANDARD INDUSTRIAL CLASSIFICATION:[ \t]*(.*?)[ \t]*$", re.MULTILINE)
_SIC_CODE = re.compile(r"\[(\d{1,4})\]$")
_DOC = re.compile(r"<DOCUMENT>\s*<TYPE>([^\n<]*)\s*<SEQUENCE>(\d+)\s*<FILENAME>([^\n<]*)", re.DOTALL)


def _sgml_values(block: str, tag: str) -> list[str]:
    return [m.group(1).strip() for m in re.finditer(rf"^<{tag}>(.*)$", block, re.MULTILINE)]


def sic_code(line: str | None) -> str | None:
    """Design §9: the bracketed digits of a ``STANDARD INDUSTRIAL CLASSIFICATION`` line, zero-padded to four; null
    when there is no such line or the code is not one to four digits."""
    if line is None:
        return None
    m = _SIC_CODE.search(line.strip())
    return m.group(1).zfill(4) if m else None


def parse_index_headers(raw: bytes, accession: str) -> Header:
    """Read one ``-index-headers.html`` page. Refuses (``HeaderError``) a page that is not this accession's, has no
    acceptance instant or filer, an Item that is not an EDGAR item number, or a filer whose text block is missing."""
    page = raw.decode("latin-1")
    sg = _SGML.search(page)
    pre = _PRE.search(page)
    if not sg or not pre:
        raise HeaderError("no SGML header or no rendered header")
    sgml = sg.group(1)
    if _sgml_values(sgml, "ACCESSION-NUMBER") != [accession]:
        raise HeaderError(f"the page is not accession {accession}")
    forms = _sgml_values(sgml, "TYPE")
    if len(forms) != 1:
        raise HeaderError("the header does not name one form")
    form = forms[0]
    try:
        naive = EAB.parse_header_acceptance(sgml)
    except ValueError as exc:
        raise HeaderError(str(exc)) from exc
    acceptance = naive.replace(tzinfo=ET).astimezone(UTC)  # EDGAR is closed in the repeated November hour
    items: tuple[str, ...] | None = None
    if form in EVENT_FORMS:
        items = tuple(_sgml_values(sgml, "ITEMS"))
        bad = [i for i in items if not _ITEM.match(i)]
        if bad:
            raise HeaderError(f"Items that are not EDGAR item numbers: {bad}")
    ciks: list[str] = []
    for blk in _BLOCKS:
        for m in re.finditer(rf"^<{blk}>\s*$(.*?)^</{blk}>\s*$", sgml, re.MULTILINE | re.DOTALL):
            ciks += [c.zfill(10) for c in _sgml_values(m.group(1), "CIK")]
    ciks = sorted(set(ciks))
    if not ciks or not all(re.fullmatch(r"\d{10}", c) for c in ciks):
        raise HeaderError("no filer CIK")
    text = html.unescape(pre.group(1))
    heads = list(_TEXT_BLOCK.finditer(text))
    sic: dict[str, str | None] = {}
    seen_text: set[str] = set()
    for i, h in enumerate(heads):
        if h.group(1) not in ("FILER", "SUBJECT COMPANY"):
            continue
        end = heads[i + 1].start() if i + 1 < len(heads) else len(text)
        block = text[h.end():end]
        cm = _TEXT_CIK.search(block)
        if not cm:
            raise HeaderError("a filer block has no CIK line")
        cik = cm.group(1).zfill(10)
        sm = _TEXT_SIC.search(block)
        code = sic_code(sm.group(1) if sm else None)
        if cik in sic and sic[cik] != code:
            raise HeaderError(f"CIK {cik} has two SIC codes")
        sic[cik] = code
        seen_text.add(cik)
    if seen_text != set(ciks):
        raise HeaderError("the rendered header's filers are not the SGML header's")
    docs = tuple(Document(t.strip(), int(s), f.strip()) for t, s, f in _DOC.findall(text))
    return Header(accession, form, acceptance, items, tuple(ciks), sic, docs)


def venue_reading(form: str, accepted: datetime, document: bytes | None, status: str) -> dict | None:
    """What ``analysis.d1_listing_venue`` reads from one filing (``cover_12b``), exactly as the historical
    evidence stage did (``docs/research/d0-receipts/g15_venue_receipt.py``). ``status`` is the primary document's:
    ``OK``, ``NOT_FOUND``, ``PAPER`` or ``NONE`` (the filing lists no primary document)."""
    if form in UNREAD_FORMS:
        return None
    if form in LV.BREAK_FORMS:
        ev = LV.Evidence(accepted, "BREAK", reason=f"{form}: a registration change the rule does not read")
    elif status != "OK" or document is None:
        ev = LV.Evidence(accepted, "NONE" if form in LV.COVER_FORMS else "BREAK",
                         reason=f"{form}: document {status.lower()}")
    else:
        parse = (LV.parse_8a12b if form in LV.REG_FORMS else LV.parse_form25 if form in LV.REM_FORMS else
                 LV.parse_10k_cover if form in LV.ANNUAL_FORMS else LV.parse_8k_cover)
        ev = parse(accepted, document)
    return {"rule": LV.RULE_VERSION, "kind": ev.kind, "exchanges": sorted(ev.exchanges), "reason": ev.reason}


@dataclass(frozen=True)
class Fetched:
    row: dict  # a d1_edgar_filings row, without producer_version and run_id
    index_sha256: str
    document_sha256: str | None
    document_status: str
    raw: dict[str, bytes]


def fetch_filing(fetch: Fetch, accession: str, cik: str, now: Callable[[], datetime]) -> Fetched:
    """Read one filing (index-headers, then the primary document when the venue rule reads the form). ``now`` is
    the database clock, read after the last response arrived: the row's ``retrieved_at``."""
    nodash = accession.replace("-", "")
    url = INDEX_HEADERS_URL.format(cik=int(cik), nodash=nodash, accession=accession)
    ih = fetch(url)
    hdr = parse_index_headers(ih, accession)
    if hdr.form not in FORMS:
        raise HeaderError(f"form {hdr.form} is not collected")
    doc_bytes, status = None, "NONE"
    if hdr.form not in UNREAD_FORMS and hdr.form not in LV.BREAK_FORMS:
        prim = hdr.primary()
        if prim is None:
            status = "NONE"
        elif prim.filename.endswith(".paper"):
            status = "PAPER"
        elif not _FILENAME.match(prim.filename):
            raise HeaderError(f"primary document name {prim.filename[:60]!r} is not a plain file name")
        else:
            try:
                doc_bytes, status = fetch(DOCUMENT_URL.format(cik=int(cik), nodash=nodash,
                                                              filename=prim.filename)), "OK"
            except FileNotFoundError:
                status = "NOT_FOUND"
    retrieved = now()
    reading = venue_reading(hdr.form, hdr.acceptance_utc, doc_bytes, status)
    body_sha = hashlib.sha256(ih + (doc_bytes or b"")).hexdigest()
    row = {"accession": accession, "form": hdr.form, "filer_ciks": list(hdr.filer_ciks),
           "acceptance_utc": hdr.acceptance_utc, "items": None if hdr.items is None else list(hdr.items),
           "cover_12b": reading, "filer_sic": dict(hdr.filer_sic), "source_url": url, "body_sha256": body_sha,
           "retrieved_at": retrieved}
    raw = {"index-headers.html": ih} | ({"document": doc_bytes} if doc_bytes is not None else {})
    return Fetched(row, hashlib.sha256(ih).hexdigest(),
                   None if doc_bytes is None else hashlib.sha256(doc_bytes).hexdigest(), status, raw)


# ---------------------------------------------------------------------------------------------- daily index

_IDX_ROW = re.compile(r"^(\S+)\s+(.*\S)\s+(\d+)\s+(\d{8}|\d{4}-\d{2}-\d{2})\s+(edgar/data/\S+)\s*$")


def parse_daily_index(raw: bytes) -> list[tuple[str, str, str]]:
    """(accession, form, cik) for every row of a daily form index whose form is collected."""
    text = EAB._index_text(raw, "daily index")
    out = []
    for line in text.splitlines():
        m = _IDX_ROW.match(line)
        if not m or m.group(1) not in FORMS:
            continue
        acc = m.group(5).rsplit("/", 1)[-1].removesuffix(".txt")
        if _ACCESSION.match(acc):
            out.append((acc, m.group(1), m.group(3).zfill(10)))
    return out


# ---------------------------------------------------------------------------------------------- a run

_KNOWN = text("SELECT DISTINCT accession FROM ONLY d1_edgar_filings WHERE accession = ANY (CAST(:a AS text[]))")


def known_accessions(engine: Any, accessions: Sequence[str]) -> set[str]:
    """The accessions of ``accessions`` already stored (any version): the collector stores each filing once."""
    if not accessions:
        return set()
    with engine.connect() as conn:
        return {r[0] for r in conn.execute(_KNOWN, {"a": list(accessions)})}


@dataclass
class State:
    """The collector's high-water mark: the newest feed instant below which every collected filing is stored."""

    high_water: datetime | None = None
    run_id: str | None = None

    @classmethod
    def load(cls, path: Path) -> State:
        if not path.exists():
            return cls()
        d = json.loads(path.read_text())
        return cls(None if d.get("high_water") is None else datetime.fromisoformat(d["high_water"]), d.get("run_id"))

    def save(self, path: Path) -> None:
        tmp = path.with_name(path.name + ".part")
        tmp.write_text(json.dumps({"high_water": _iso(self.high_water), "run_id": self.run_id}, sort_keys=True))
        tmp.replace(path)


def _iso(t: datetime | None) -> str | None:
    return None if t is None else t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _keep_raw(root: Path, accession: str, f: Fetched) -> None:
    day = f.row["acceptance_utc"].astimezone(ET).date().isoformat()
    d = root / "raw" / day
    d.mkdir(parents=True, exist_ok=True)
    for name, data in f.raw.items():
        (d / f"{accession}.{name}.gz").write_bytes(gzip.compress(data, mtime=0))


def collect(engine: Any, fetch: Fetch, log: ST.RunLog, todo: Sequence[tuple[str, str, datetime | None]], *,
            raw_dir: Path | None) -> tuple[list[ST.Stored], list[tuple[str, datetime | None]]]:
    """Fetch, store and receipt ``todo`` ((accession, cik, feed instant)), :data:`CHUNK` at a time. Returns what
    was stored and the (accession, feed instant) of every filing that failed (each logged)."""
    stored: list[ST.Stored] = []
    failed: list[tuple[str, datetime | None]] = []

    def now() -> datetime:
        return ST.db_now(engine)

    for i in range(0, len(todo), CHUNK):
        rows = []
        for acc, cik, seen in todo[i:i + CHUNK]:
            try:
                f = fetch_filing(fetch, acc, cik, now)
            except EAB.Blocked:
                raise
            except (HeaderError, EAB.BackfillError, FileNotFoundError, ValueError) as exc:
                log.write("failure", stage="fetch", accession=acc, cik=cik, error=type(exc).__name__,
                          reason=ST._short(exc))
                failed.append((acc, seen))
                continue
            log.write("fetched", accession=acc, form=f.row["form"], index_sha256=f.index_sha256,
                      document_sha256=f.document_sha256, document_status=f.document_status,
                      retrieved_at=_iso(f.row["retrieved_at"]), acceptance_utc=_iso(f.row["acceptance_utc"]))
            if raw_dir is not None:
                _keep_raw(raw_dir, acc, f)
            rows.append(f.row)
        if not rows:
            continue
        try:
            stored += ST.store_and_receipt(engine, STORE, rows, log)
        except Exception as exc:  # noqa: BLE001 - recorded; these filings are tried again next poll
            log.write("failure", stage="store", accessions=[r["accession"] for r in rows], error=type(exc).__name__,
                      reason=ST._short(exc))
            failed += [(r["accession"], next((s for a, _, s in todo if a == r["accession"]), None)) for r in rows]
    return stored, failed


def _start(engine: Any, log: ST.RunLog, mode: str, **fields: Any) -> datetime:
    started = ST.db_now(engine)
    log.write("run_start", mode=mode, started_db=_iso(started), code=ST.code_identity(CODE), **fields)
    return started


def _end(engine: Any, log: ST.RunLog, mode: str, started: datetime, status: str, continuous: bool | None,
         **fields: Any) -> dict:
    return log.write("run_end", mode=mode, started_db=_iso(started), ended_db=_iso(ST.db_now(engine)),
                     status=status, continuous=continuous, **fields)


def poll(engine: Any, fetch: Fetch, root: Path, *, keep_raw: bool = True, max_pages: int = MAX_PAGES,
         run_id: str | None = None) -> dict:
    """One feed poll (module docstring). Returns its ``run_end`` record."""
    run_id = run_id or _run_id("poll")
    pdir = Path(root) / PRODUCER
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        state = State.load(pdir / "state.json")
        started = _start(engine, log, "poll", high_water_before=_iso(state.high_water))
        continuous: bool | None = None
        try:
            swept = ST.sweep(engine, STORE, producer_version=PRODUCER_VERSION, run_id=run_id)
            for r in swept:
                log.write("receipt", sweep=True, **r.record())
            entries, cov = read_feed(fetch, state.high_water, max_pages=max_pages)
            continuous = cov.continuous
            log.write("coverage", **cov.record())
            first: dict[str, FeedEntry] = {}
            for e in sorted(entries, key=lambda e: (e.accession, e.cik)):
                if e.form in FORMS:
                    first.setdefault(e.accession, e)
            known = known_accessions(engine, sorted(first))
            todo = [(a, first[a].cik, first[a].updated) for a in sorted(first) if a not in known]
            stored, failed = collect(engine, fetch, log, todo, raw_dir=pdir if keep_raw else None)
        except Exception as exc:  # noqa: BLE001 - every failure is recorded; a 403 stops the run
            log.write("failure", stage="run", error=type(exc).__name__, reason=ST._short(exc))
            return _end(engine, log, "poll", started, "FAILED", continuous)
        # The mark moves to the newest entry read, or, when a filing failed, to just before the oldest failure, so
        # the next poll reads back to it and tries it again. It moves past a gap too: the gap stays on record in
        # this run's coverage line, and the next poll is measured from here.
        # ``run_end`` is written before the mark is saved. A poll stopped between the two has its ``run_end``, and
        # the next poll reads back to the older mark. A poll stopped before ``run_end`` never moved the mark, and
        # its coverage line still counts (``analysis.d1_forward_rules.polls_from_records``; review note 1 of #1698).
        hold = [s for _, s in failed if s is not None]
        newest = min(hold) - timedelta(seconds=1) if hold else (cov.newest or state.high_water)
        # PARTIAL: a filing not stored, or a receipt transaction that failed (its keys are UNPROVEN until the
        # next sweep receipts them).
        status = "OK" if not failed and not log.failure_stages.get("receipt") else "PARTIAL"
        end = _end(engine, log, "poll", started, status, continuous, feed_entries=len(entries),
                   collected_forms=len(first), already_stored=len(known), new_filings=len(todo),
                   stored_new=sum(s.new for s in stored), failed=len(failed), high_water_after=_iso(newest))
        if newest is not None:
            State(newest, run_id).save(pdir / "state.json")
        return end


def reconcile(engine: Any, fetch: Fetch, root: Path, day: date, *, keep_raw: bool = True,
              run_id: str | None = None) -> dict:
    """Store every collected filing of ``day``'s daily form index that no poll stored (module docstring)."""
    run_id = run_id or _run_id("reconcile")
    pdir = Path(root) / PRODUCER
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        started = _start(engine, log, "reconcile", day=day.isoformat())
        try:
            q = (day.month - 1) // 3 + 1
            rows = parse_daily_index(fetch(DAILY_INDEX_URL.format(y=day.year, q=q, ymd=day.strftime("%Y%m%d"))))
            first: dict[str, tuple[str, str]] = {}
            for acc, form, cik in sorted(rows):
                first.setdefault(acc, (form, cik))
            known = known_accessions(engine, sorted(first))
            todo = [(a, first[a][1], None) for a in sorted(first) if a not in known]
            for a, _, _ in todo:
                log.write("missed_by_polls", accession=a, form=first[a][0])
            stored, failed = collect(engine, fetch, log, todo, raw_dir=pdir if keep_raw else None)
        except Exception as exc:  # noqa: BLE001
            log.write("failure", stage="run", error=type(exc).__name__, reason=ST._short(exc))
            return _end(engine, log, "reconcile", started, "FAILED", None, day=day.isoformat())
        ok = not failed and not log.failure_stages.get("receipt")
        return _end(engine, log, "reconcile", started, "OK" if ok else "PARTIAL", None, day=day.isoformat(),
                    index_filings=len(first), already_stored=len(known), missed_by_polls=len(todo),
                    stored_new=sum(s.new for s in stored), failed=len(failed))


def session_status(root: Path, session: date) -> R.SessionRun:
    polls = R.polls_from_records(ST.read_records(root, PRODUCER, ["run_start", "coverage", "run_end"]))
    return R.session_collector_status(polls, session)


def _run_id(mode: str) -> str:
    return f"{PRODUCER}-{mode}-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"


def main(argv: Iterable[str] | None = None, *, fetch: Fetch | None = None, engine: Any = None,
         root: Path | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.edgar_collector", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("poll")
    p.add_argument("--no-raw", action="store_true", help="do not keep the fetched bytes")
    r = sub.add_parser("reconcile")
    r.add_argument("--date", required=True, type=date.fromisoformat)
    r.add_argument("--no-raw", action="store_true")
    s = sub.add_parser("status")
    s.add_argument("--session", required=True, type=date.fromisoformat)
    sub.add_parser("verify-records")
    args = ap.parse_args(list(argv) if argv is not None else None)
    root = root or ST.run_dir()
    if args.cmd == "status":
        print(json.dumps(session_status(root, args.session).__dict__, default=str, sort_keys=True))
        return 0
    if args.cmd == "verify-records":
        bad = {str(p): ST.verify_chain(p) for p in sorted((root / PRODUCER).glob("runs-*.jsonl"))}
        bad = {k: v for k, v in bad.items() if v}
        print(json.dumps({"broken": bad}, sort_keys=True))
        return 1 if bad else 0
    engine = engine or ST.writer_engine()
    fetch = fetch or EAB.make_http_fetch()
    if args.cmd == "poll":
        end = poll(engine, fetch, root, keep_raw=not args.no_raw)
    else:
        end = reconcile(engine, fetch, root, args.date, keep_raw=not args.no_raw)
    print(json.dumps({k: end[k] for k in ("run_id", "status", "continuous") if k in end}, sort_keys=True))
    return 0 if end["status"] == "OK" else 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())


