"""Forward EDGAR 8-K collector, version 2 (GRID #1129, #1130): v1 plus one path, for an ``-index-headers.html`` page
whose ``<ACCEPTANCE-DATETIME>`` is empty.

Usage, as v1's (``ingestion/d1_forward/edgar_collector.py``), from the repository root with the service environment
loaded (no timer runs this version until the owner switches the units after its record entry):

    python -m ingestion.d1_forward.edgar_collector_v2 poll
    python -m ingestion.d1_forward.edgar_collector_v2 reconcile --date YYYY-MM-DD
    python -m ingestion.d1_forward.edgar_collector_v2 status --session YYYY-MM-DD
    python -m ingestion.d1_forward.edgar_collector_v2 verify-records

**Why.** v1 reads a filing's acceptance instant (clock 2) from its ``-index-headers.html`` page. EDGAR serves some
pages with the tag present and empty: every filing accepted on the morning of 2018-10-01 until about 09:30 New
York time, whatever its filer (0001193125-18-288458, -288461, -288466, -288550 and 0001354457-18-000390 are
four forms of :data:`EC.FORMS` among them; neighbours such as 0001193125-18-288459 are empty too). EDGAR never fills
them in. v1 refuses such a page (``HeaderError``, "time data ''"), and the refusal is permanent: ``poll`` holds the
high-water mark before the filing, so every later poll tries it again and ends ``PARTIAL``; ruling (c) then marks
the session's collector run not ``OK``; when the entry has aged out of the feed, the poll that reads back to the
held mark finds a gap (``continuous: false``), which fails the next session too; ``reconcile`` fails it again
(GRID #1129 comment 7853853615). It has not happened live, but nothing in v1 stops it.

**What v2 adds** (:func:`fetch_filing`). Every filing is first read by v1's ``fetch_filing``, unchanged: a filing v1
reads, v2 stores byte for byte as v1 does. Only when v1 refuses the index-headers page, and the page is unreadable
only because its one ``<ACCEPTANCE-DATETIME>`` value is empty (:func:`empty_acceptance`: v1's own parser reads the
page whole with a stand-in value in that one line; any other defect refuses as v1 does), v2 reads the filing's
``<accession>.hdr.sgml`` (the same SGML header as EDGAR keeps it beside the filing; for all five filings above its
instant equals the acceptance instant of EDGAR's submissions API) and takes the instant from it, in v1's convention
(New York wall time, ``YYYYMMDDHHMMSS``). The ``.hdr.sgml`` is read only if it describes the same filing as the
index-headers page (:func:`hdr_acceptance`):

* the same accession and exactly one form, the page's;
* **exactly the same filers**: the CIKs of its ``FILER`` and ``SUBJECT-COMPANY`` blocks (v1's rule; ``FILED-BY``
  is not a filer) are the page's, not a subset, not a superset;
* **document agreement**: its one ``PUBLIC-DOCUMENT-COUNT`` is the page's. The document v2 reads is the one v1
  would read, the page's ``primary()``: the ``.hdr.sgml`` names no document, so the count is what the two can be
  checked on;
* the same ``<ITEMS>`` values, in order;
* exactly one ``ACCEPTANCE-DATETIME`` of fourteen digits. An empty or absent one there is refused too: v2 never
  stores a date-only acceptance, which could be hours earlier than the real one.

The ``.hdr.sgml`` is read before the document, so a refused header fetches no document. Everything else in the row
is v1's reading of the index-headers page (form, filers, Items, each filer's SIC from the rendered header, the
venue reading of the primary document), with the instant from the ``.hdr.sgml``. ``source_url`` is the
index-headers page, as in v1. ``body_sha256`` hashes the pages in the order they were requested: the index-headers
bytes, then the ``.hdr.sgml`` bytes, then the document's when one was read. The run record's ``fetched`` line names
the basis (``basis``: ``index-headers`` for v1's path, ``hdr.sgml/empty-index-acceptance`` for this one, with
``hdr_sha256``), and ``raw/`` keeps the ``.hdr.sgml`` beside the page (``<accession>.hdr.sgml.gz``).

**One producer with v1.** ``PRODUCER`` is v1's, so v2 writes the same run records (``edgar_collector/runs-*.jsonl``,
one hash chain), takes the same run lock, and continues the same high-water mark (``edgar_collector/state.json``).
``analysis.d1_forward_rules.polls_from_records`` and ``session_collector_status`` (ruling (c)), ``stored_by``, the
morning check and ``status`` read v1's and v2's polls as one stream. Its rows and receipts carry its own version,
so the reader (R1) and ``stored_by`` accept them only once ``docs/research/d1-qualified-versions.json`` records
it; both take the accepted versions from that record and need no change.

**Copies, pinned.** v1's ``poll``, ``reconcile`` and ``collect`` reach v1's ``PRODUCER_VERSION``, ``_start`` and
``fetch_filing`` as module globals, so v2 carries copies of them, of ``_start`` and of ``main``, which differ from
v1's only in those names (and ``collect`` in the ``fetched`` line's two new fields, ``main`` in its program name). The
tests pin each copy against v1's source. No file of the qualified-versions record changes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from analysis import d1_listing_venue as LV
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import store as ST

PRODUCER = EC.PRODUCER  # one run record, one run lock and one high-water mark with v1
PRODUCER_VERSION = "d1-edgar-collector-v2"
STORE = EC.STORE
ET = EC.ET

#: Every file whose code decides what this producer stores: this file and every file v1's ``CODE`` names.
CODE = ("ingestion/d1_forward/edgar_collector_v2.py", *EC.CODE)

INDEX_HEADERS = "index-headers"
EMPTY_ACCEPTANCE = "hdr.sgml/empty-index-acceptance"
HEADER = "hdr.sgml"  # the name the .hdr.sgml bytes are kept under in raw/
HDR_URL = EAB.HEADER_URL
_TAG = "ACCEPTANCE-DATETIME"
_STAND_IN = "19700101000000"  # a well-formed value, only to show the rest of the page reads; never stored
_INSTANT = re.compile(r"\d{14}")
#: What the ``.hdr.sgml`` must state as the index-headers page does, besides its filers.
_SAME = ("ITEMS", "PUBLIC-DOCUMENT-COUNT")


def index_headers_url(accession: str, cik: str) -> str:
    return EC.INDEX_HEADERS_URL.format(cik=int(cik), nodash=accession.replace("-", ""), accession=accession)


def header_url(accession: str, cik: str) -> str:
    return HDR_URL.format(cik=int(cik), nodash=accession.replace("-", ""), acc=accession)


def empty_acceptance(raw: bytes, accession: str) -> EC.Header | None:
    """The page's header when an ``-index-headers.html`` page is unreadable only because its one
    ``<ACCEPTANCE-DATETIME>`` value is empty: ``parse_index_headers`` of the page with a stand-in value (its form,
    filers and documents; the stand-in acceptance is never used). None for any other page."""
    page = raw.decode("latin-1")
    sg = EC._SGML.search(page)
    if not sg or EC._sgml_values(sg.group(1), _TAG) != [""]:
        return None
    lines = sg.group(1).split("\n")  # the one tag line, as _sgml_values found it
    at = next(i for i, ln in enumerate(lines) if ln.startswith(f"<{_TAG}>"))
    lines[at] = f"<{_TAG}>{_STAND_IN}"
    stood_in = page[:sg.start(1)] + "\n".join(lines) + page[sg.end(1):]
    try:
        return EC.parse_index_headers(stood_in.encode("latin-1"), accession)
    except EC.HeaderError:
        return None


def _filers(sgml: str) -> tuple[str, ...]:
    """The filer CIKs of an SGML header, as ``EC.parse_index_headers`` reads them."""
    ciks: list[str] = []
    for blk in EC._BLOCKS:
        for m in re.finditer(rf"^<{blk}>\s*$(.*?)^</{blk}>\s*$", sgml, re.MULTILINE | re.DOTALL):
            ciks += [c.zfill(10) for c in EC._sgml_values(m.group(1), "CIK")]
    return tuple(sorted(set(ciks)))


def hdr_acceptance(raw: bytes, accession: str, index_header: EC.Header, index_page: bytes) -> datetime:
    """The acceptance instant (UTC) of a filing's ``.hdr.sgml``, read only if it describes the same filing as its
    index-headers page (module docstring); ``HeaderError`` otherwise."""
    sg = EC._SGML.search(raw.decode("latin-1"))
    ih = EC._SGML.search(index_page.decode("latin-1"))
    if not sg or not ih:
        raise EC.HeaderError("the .hdr.sgml or the index-headers page has no SGML header")
    sgml, index_sgml = sg.group(1), ih.group(1)
    if EC._sgml_values(sgml, "ACCESSION-NUMBER") != [accession]:
        raise EC.HeaderError(f"the .hdr.sgml is not accession {accession}")
    if EC._sgml_values(sgml, "TYPE") != [index_header.form]:
        raise EC.HeaderError(f"the .hdr.sgml does not name form {index_header.form} alone")
    if _filers(sgml) != index_header.filer_ciks:
        raise EC.HeaderError(f"the .hdr.sgml names filers {list(_filers(sgml))}, the index-headers page "
                             f"{list(index_header.filer_ciks)}")
    for tag in _SAME:
        if EC._sgml_values(sgml, tag) != EC._sgml_values(index_sgml, tag):
            raise EC.HeaderError(f"the .hdr.sgml's {tag} is not the index-headers page's")
    if len(EC._sgml_values(sgml, "PUBLIC-DOCUMENT-COUNT")) != 1:
        raise EC.HeaderError("the .hdr.sgml does not name one PUBLIC-DOCUMENT-COUNT")
    values = EC._sgml_values(sgml, _TAG)
    if len(values) != 1 or not _INSTANT.fullmatch(values[0]):
        raise EC.HeaderError(f"the .hdr.sgml has no single full {_TAG}")
    try:
        naive = EAB.parse_header_acceptance(sgml)
    except ValueError as exc:
        raise EC.HeaderError(str(exc)) from exc
    return naive.replace(tzinfo=ET).astimezone(UTC)  # v1's convention: EDGAR is closed in the repeated November hour


def fetch_from_empty_acceptance(fetch: EC.Fetch, page: bytes, index_header: EC.Header, accession: str, cik: str,
                                now: Callable[[], datetime]) -> EC.Fetched:
    """The empty-acceptance path (module docstring): the ``.hdr.sgml``, then the primary document exactly as v1
    reads it. ``page`` is the index-headers page v1 refused, as served."""
    hdr = index_header
    if hdr.form not in EC.FORMS:
        raise EC.HeaderError(f"form {hdr.form} is not collected")
    nodash = accession.replace("-", "")
    hb = fetch(header_url(accession, cik))
    acceptance = hdr_acceptance(hb, accession, hdr, page)
    doc_bytes, status = None, "NONE"
    if hdr.form not in EC.UNREAD_FORMS and hdr.form not in LV.BREAK_FORMS:
        prim = hdr.primary()
        if prim is None:
            status = "NONE"
        elif prim.filename.endswith(".paper"):
            status = "PAPER"
        elif not EC._FILENAME.match(prim.filename):
            raise EC.HeaderError(f"primary document name {prim.filename[:60]!r} is not a plain file name")
        else:
            try:
                doc_bytes, status = fetch(EC.DOCUMENT_URL.format(cik=int(cik), nodash=nodash,
                                                                 filename=prim.filename)), "OK"
            except FileNotFoundError:
                status = "NOT_FOUND"
    retrieved = now()
    reading = EC.venue_reading(hdr.form, acceptance, doc_bytes, status)
    body_sha = hashlib.sha256(page + hb + (doc_bytes or b"")).hexdigest()
    row = {"accession": accession, "form": hdr.form, "filer_ciks": list(hdr.filer_ciks),
           "acceptance_utc": acceptance, "items": None if hdr.items is None else list(hdr.items),
           "cover_12b": reading, "filer_sic": dict(hdr.filer_sic), "source_url": index_headers_url(accession, cik),
           "body_sha256": body_sha, "retrieved_at": retrieved}
    raw = {"index-headers.html": page, HEADER: hb} | ({"document": doc_bytes} if doc_bytes is not None else {})
    return EC.Fetched(row, hashlib.sha256(page).hexdigest(),
                      None if doc_bytes is None else hashlib.sha256(doc_bytes).hexdigest(), status, raw)


def fetch_filing(fetch: EC.Fetch, accession: str, cik: str, now: Callable[[], datetime]) -> EC.Fetched:
    """v1's ``fetch_filing``; the empty-acceptance path only when v1 refuses an ``-index-headers.html`` page that
    :func:`empty_acceptance` reads (module docstring). The page v1 fetched is reused, not asked for again."""
    pages: dict[str, bytes] = {}

    def keep(url: str) -> bytes:
        pages[url] = got = fetch(url)
        return got

    try:
        return EC.fetch_filing(keep, accession, cik, now)
    except EC.HeaderError:
        page = pages.get(index_headers_url(accession, cik))
        ih = None if page is None else empty_acceptance(page, accession)
        if ih is None:
            raise
    return fetch_from_empty_acceptance(fetch, page, ih, accession, cik, now)


def basis(f: EC.Fetched) -> str:
    """Where a fetched filing's acceptance instant was read (the ``fetched`` line's ``basis``)."""
    return EMPTY_ACCEPTANCE if HEADER in f.raw else INDEX_HEADERS


# ---------------------------------------------------------------------------------------------- v1's run, copied


def collect(engine: Any, fetch: EC.Fetch, log: ST.RunLog, todo: Sequence[tuple[str, str, datetime | None]], *,
            raw_dir: Path | None) -> tuple[list[ST.Stored], list[tuple[str, datetime | None]]]:
    """v1's ``collect`` with v2's :func:`fetch_filing` (a copy, pinned), its ``fetched`` line naming the basis:
    fetch, store and receipt ``todo`` ((accession, cik, feed instant)), ``EC.CHUNK`` at a time. Returns what was
    stored and the (accession, feed instant) of every filing that failed (each logged)."""
    stored: list[ST.Stored] = []
    failed: list[tuple[str, datetime | None]] = []

    def now() -> datetime:
        return ST.db_now(engine)

    for i in range(0, len(todo), EC.CHUNK):
        rows = []
        for acc, cik, seen in todo[i:i + EC.CHUNK]:
            try:
                f = fetch_filing(fetch, acc, cik, now)
            except EAB.Blocked:
                raise
            except (EC.HeaderError, EAB.BackfillError, FileNotFoundError, ValueError) as exc:
                log.write("failure", stage="fetch", accession=acc, cik=cik, error=type(exc).__name__,
                          reason=ST._short(exc))
                failed.append((acc, seen))
                continue
            log.write("fetched", accession=acc, form=f.row["form"], index_sha256=f.index_sha256,
                      document_sha256=f.document_sha256, document_status=f.document_status,
                      retrieved_at=EC._iso(f.row["retrieved_at"]), acceptance_utc=EC._iso(f.row["acceptance_utc"]),
                      basis=basis(f), hdr_sha256=hashlib.sha256(f.raw[HEADER]).hexdigest() if HEADER in f.raw
                      else None)
            if raw_dir is not None:
                EC._keep_raw(raw_dir, acc, f)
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
    """v1's ``_start`` with v2's :data:`CODE` (a copy, pinned)."""
    started = ST.db_now(engine)
    log.write("run_start", mode=mode, started_db=EC._iso(started), code=ST.code_identity(CODE), **fields)
    return started


def poll(engine: Any, fetch: EC.Fetch, root: Path, *, keep_raw: bool = True, max_pages: int = EC.MAX_PAGES,
         run_id: str | None = None) -> dict:
    """v1's ``poll`` as v2 (a copy, pinned): one feed poll, from v1's high-water mark. Returns its ``run_end``."""
    run_id = run_id or EC._run_id("poll")
    pdir = Path(root) / PRODUCER
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        state = EC.State.load(pdir / "state.json")
        started = _start(engine, log, "poll", high_water_before=EC._iso(state.high_water))
        continuous: bool | None = None
        try:
            swept = ST.sweep(engine, STORE, producer_version=PRODUCER_VERSION, run_id=run_id)
            for r in swept:
                log.write("receipt", sweep=True, **r.record())
            entries, cov = EC.read_feed(fetch, state.high_water, max_pages=max_pages)
            continuous = cov.continuous
            log.write("coverage", **cov.record())
            first: dict[str, EC.FeedEntry] = {}
            for e in sorted(entries, key=lambda e: (e.accession, e.cik)):
                if e.form in EC.FORMS:
                    first.setdefault(e.accession, e)
            known = EC.known_accessions(engine, sorted(first))
            todo = [(a, first[a].cik, first[a].updated) for a in sorted(first) if a not in known]
            stored, failed = collect(engine, fetch, log, todo, raw_dir=pdir if keep_raw else None)
        except Exception as exc:  # noqa: BLE001 - every failure is recorded; a 403 stops the run
            log.write("failure", stage="run", error=type(exc).__name__, reason=ST._short(exc))
            return EC._end(engine, log, "poll", started, "FAILED", continuous)
        hold = [s for _, s in failed if s is not None]
        newest = min(hold) - timedelta(seconds=1) if hold else (cov.newest or state.high_water)
        status = "OK" if not failed and not log.failure_stages.get("receipt") else "PARTIAL"
        end = EC._end(engine, log, "poll", started, status, continuous, feed_entries=len(entries),
                      collected_forms=len(first), already_stored=len(known), new_filings=len(todo),
                      stored_new=sum(s.new for s in stored), failed=len(failed), high_water_after=EC._iso(newest))
        if newest is not None:
            EC.State(newest, run_id).save(pdir / "state.json")
        return end


def reconcile(engine: Any, fetch: EC.Fetch, root: Path, day: date, *, keep_raw: bool = True,
              run_id: str | None = None) -> dict:
    """v1's ``reconcile`` as v2 (a copy, pinned): store every collected filing of ``day``'s daily form index that
    no poll stored."""
    run_id = run_id or EC._run_id("reconcile")
    pdir = Path(root) / PRODUCER
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        started = _start(engine, log, "reconcile", day=day.isoformat())
        try:
            q = (day.month - 1) // 3 + 1
            rows = EC.parse_daily_index(fetch(EC.DAILY_INDEX_URL.format(y=day.year, q=q,
                                                                        ymd=day.strftime("%Y%m%d"))))
            first: dict[str, tuple[str, str]] = {}
            for acc, form, cik in sorted(rows):
                first.setdefault(acc, (form, cik))
            known = EC.known_accessions(engine, sorted(first))
            todo = [(a, first[a][1], None) for a in sorted(first) if a not in known]
            for a, _, _ in todo:
                log.write("missed_by_polls", accession=a, form=first[a][0])
            stored, failed = collect(engine, fetch, log, todo, raw_dir=pdir if keep_raw else None)
        except Exception as exc:  # noqa: BLE001
            log.write("failure", stage="run", error=type(exc).__name__, reason=ST._short(exc))
            return EC._end(engine, log, "reconcile", started, "FAILED", None, day=day.isoformat())
        ok = not failed and not log.failure_stages.get("receipt")
        return EC._end(engine, log, "reconcile", started, "OK" if ok else "PARTIAL", None, day=day.isoformat(),
                       index_filings=len(first), already_stored=len(known), missed_by_polls=len(todo),
                       stored_new=sum(s.new for s in stored), failed=len(failed))


def main(argv: Iterable[str] | None = None, *, fetch: EC.Fetch | None = None, engine: Any = None,
         root: Path | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.edgar_collector_v2", description=__doc__,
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
        print(json.dumps(EC.session_status(root, args.session).__dict__, default=str, sort_keys=True))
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
