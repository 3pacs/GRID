"""Forward D1, producer 4, version 4: the venue-history load with empty index-headers acceptance (GRID #1129, #1131).

``d1-venue-history-v3`` (``venue_history_v3.py``, qualified, frozen) reads a filing from its
``-index-headers.html`` page through the collector's ``parse_index_headers``. EDGAR serves some of those pages with
an ``<ACCEPTANCE-DATETIME>`` tag whose value is empty. The parse then raises ("time data '' does not match format
'%Y%m%d%H%M%S'"), because v2's date-only rule covers only a header with no such tag. After the v2 full load
(``venue_history-load-20261217T053729Z-9c2adcff``) and its v3 retry (``venue_history-load-20261218T114446Z-640eb223``),
59,356 of the 59,361 filings to store were stored. The last 5 are 2018-10-01 filings (two 8-A12B, a 15-12B, an
8-K12B and a 25-NSE) with this empty tag. Every 2018-10-01 filing read before about 09:30 New York time shows it,
whoever filed it; one read from 16:54 does not.

**What fills the gap: EDGAR's own ``.hdr.sgml``.** For each of the 5, ``<accession>.hdr.sgml`` (the page v2's header
path reads when ``-index-headers.html`` is missing) carries the acceptance instant the index-headers page leaves
empty, as New York wall time. Each equals EDGAR's submissions ``acceptanceDateTime`` (UTC) for that accession, read
2026-12-18. That is the reading ``edgar_acceptance_backfill._header_matches`` uses, and these tests check it on the
real pages. v4 reads the instant from that page, v2's qualified ``fetch_from_header`` unchanged, and records the page
it read: ``source_url`` is the ``.hdr.sgml`` URL, ``body_sha256`` hashes its bytes and the document's, and its bytes
are kept raw. It does not read the submissions value into the row, so nothing reaches the row that is not a page
fetched, hashed and kept for that filing.

**A new file, so no qualified hash changes.** ``venue_history_v3.py``, ``venue_history.py`` and every file the
qualified-versions record pins stay byte for byte. ``CODE`` is this file plus v3's ``CODE``. No producer's entry
names this file, so merging it stops nothing, and v4 rows read ``UNPROVEN`` (the reader's R1 guard) until a reviewer
qualifies ``d1-venue-history-v4`` under §10.7 and it is added to the record.

**What v4 does, per filing** (:func:`fetch_venue_filing`):
1. v3's own ``fetch_venue_filing``, unchanged. Whenever it returns a row, v4's row, raw bytes, basis and
   ``date_only`` are v3's exactly, with the same requests (tested on every real page of the v2 and v3 fixtures).
2. Only when v3 refuses with ``HeaderError``, and the ``-index-headers.html`` page it read is unreadable for that one
   reason (:func:`empty_acceptance`: one ``<ACCEPTANCE-DATETIME>`` tag, its value empty, and the page reads under
   ``parse_index_headers`` once that value is given), v4 takes the **empty-acceptance path**:
   v2's ``fetch_from_header`` (``.hdr.sgml``, then the primary document).
   - The document it reads (from the submissions ``primaryDocument``) must be the one the index-headers page
     names, as the collector would read it: the same URL, both paper, or neither. This is checked before any
     request; otherwise it is refused.
   - Its form and filer CIKs must be the index-headers page's, exactly (not a subset, not a superset); otherwise
     it is refused.
   - Its basis is :data:`EMPTY_ACCEPTANCE` (``hdr.sgml/empty-index-acceptance``).
   - A ``.hdr.sgml`` whose tag is empty too is refused (v2's parse). One with no tag is date-only under v2's rule
     and guard.
3. Anything else is v3's failure, recorded unchanged.

**Everything else is v3's.** :func:`load`, :func:`collect` and :func:`code_identity` are copies of v3's, because
v3's call its own module's names. ``tests/test_d1_forward_venue_history_v4.py`` pins each copy's difference from v3's
code (none, apart from docstrings) and every name in it that resolves to a v4 object. The run record and the run lock
are v2's (``<run dir>/venue_history/``). ``--retry-of`` is v3's ``retry_ciks``: it reads any ``venue_history`` load
that ended ``OK`` or ``PARTIAL`` with the same ``--company-list`` and ``--until``, whatever its producer version, so
the v3 retry run is a valid target.

Writes only as ``grid_d1_writer``. Reads no price and no outcome. Installs nothing; running it is an owner approval.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import subprocess
import sys
from collections.abc import Callable, Iterable, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import text

from analysis import d1_listing_venue as LV
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import venue_history as VH
from ingestion.d1_forward import venue_history_v3 as V3

PRODUCER = VH.PRODUCER  # one run record and one run lock with v2 and v3
PRODUCER_VERSION = "d1-venue-history-v4"
STORE = VH.STORE
ET = VH.ET

#: Every file whose code decides what this producer stores: this file and every file v3's ``CODE`` names.
CODE = ("ingestion/d1_forward/venue_history_v4.py", *V3.CODE)

EMPTY_ACCEPTANCE = "hdr.sgml/empty-index-acceptance"
_TAG = "ACCEPTANCE-DATETIME"
_STAND_IN = "19700101000000"  # a well-formed value, only to show the rest of the page reads; never stored


def index_headers_url(accession: str, cik: str) -> str:
    return EC.INDEX_HEADERS_URL.format(cik=int(cik), nodash=accession.replace("-", ""), accession=accession)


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


def _document(url: str | None, filename: str | None) -> str | None:
    """A document choice as one value: ``PAPER`` for a paper filing, None for no document, else its URL."""
    return "PAPER" if (filename or "").endswith(".paper") else url


def fetch_from_empty_acceptance(fetch: EC.Fetch, index_header: EC.Header, accession: str, cik: str,
                                primary_document: str, now: Callable[[], datetime]) -> VH.Got:
    """The empty-acceptance path (module docstring, step 2): v2's header path, refused unless the document it
    reads is the one the index-headers page names (checked before any request), and its form and filers are the
    index-headers page's."""
    if index_header.form not in EC.UNREAD_FORMS and index_header.form not in LV.BREAK_FORMS:
        prim = index_header.primary()
        named = _document(None if prim is None else EC.DOCUMENT_URL.format(
            cik=int(cik), nodash=accession.replace("-", ""), filename=prim.filename), prim and prim.filename)
        chosen = _document(LV.document_url(cik, accession, primary_document), primary_document)
        if chosen != named:
            raise EC.HeaderError(f"the submissions primary document {primary_document[:60]!r} is not the one the "
                                 f"index-headers page names ({'none' if prim is None else prim.filename[:60]!r})")
    g = VH.fetch_from_header(fetch, accession, cik, primary_document, now)
    row = g.fetched.row
    if (row["form"], tuple(row["filer_ciks"])) != (index_header.form, index_header.filer_ciks):
        raise EC.HeaderError(f"the .hdr.sgml names form {row['form']} and filers {row['filer_ciks']}, the "
                             f"index-headers page {index_header.form} and {list(index_header.filer_ciks)}")
    return dataclasses.replace(g, basis=EMPTY_ACCEPTANCE)


def fetch_venue_filing(fetch: EC.Fetch, accession: str, cik: str, primary_document: str,
                       now: Callable[[], datetime]) -> VH.Got:
    """v3's ``fetch_venue_filing``; the empty-acceptance path only when v3 refuses an ``-index-headers.html`` page
    that :func:`empty_acceptance` reads (module docstring)."""
    once = V3._Once(fetch)
    try:
        return V3.fetch_venue_filing(once, accession, cik, primary_document, now)
    except EC.HeaderError:
        page = once.pages.get(index_headers_url(accession, cik))
        ih = None if page is None else empty_acceptance(page, accession)
        if ih is None:
            raise
    return fetch_from_empty_acceptance(once, ih, accession, cik, primary_document, now)


def code_identity() -> dict:
    """``store.code_identity`` of :data:`CODE`, with ``dirty`` as v2 records it: whether git reports any of those
    files changed from the recorded revision (None when git cannot say)."""
    out = ST.code_identity(CODE)
    root = Path(ST.__file__).resolve().parents[2]
    try:
        res = subprocess.run(["git", "-C", str(root), "status", "--porcelain", "--untracked-files=all", "--",
                              *CODE], capture_output=True, text=True, timeout=10, check=False)
        out["dirty"] = bool(res.stdout.strip()) if res.returncode == 0 and out.get("revision") else None
    except (OSError, subprocess.SubprocessError):
        out["dirty"] = None
    return out


def collect(engine: Any, fetch: EC.Fetch, log: ST.RunLog, todo: Sequence[tuple[str, str, str]], *, until: date,
            raw_dir: Path | None) -> tuple[list[ST.Stored], list[str]]:
    """v3's ``collect`` with v4's :func:`fetch_venue_filing` (a copy, pinned): fetch, store and receipt ``todo``
    ((accession, cik, primary document)), ``EC.CHUNK`` at a time. A stored date-only filing gets its ``date_only``
    line, after its row's transaction."""
    stored: list[ST.Stored] = []
    failed: list[str] = []
    floor = VH.until_instant(until) - VH.DATE_ONLY_MARGIN

    def now() -> datetime:
        return ST.db_now(engine)

    for i in range(0, len(todo), EC.CHUNK):
        rows, date_only = [], set()
        for acc, cik, doc in todo[i:i + EC.CHUNK]:
            try:
                g = fetch_venue_filing(fetch, acc, cik, doc, now)
                if g.date_only and g.fetched.row["acceptance_utc"] >= floor:
                    raise EC.HeaderError("a date-only filing within a year of --until")
            except EAB.Blocked:
                raise
            except (EC.HeaderError, EAB.BackfillError, FileNotFoundError, ValueError) as exc:
                log.write("failure", stage="fetch", accession=acc, cik=cik, error=type(exc).__name__,
                          reason=ST._short(exc))
                failed.append(acc)
                continue
            f = g.fetched
            log.write("fetched", accession=acc, form=f.row["form"], basis=g.basis, source_url=f.row["source_url"],
                      index_sha256=f.index_sha256, document_sha256=f.document_sha256,
                      document_status=f.document_status, retrieved_at=VH._iso(f.row["retrieved_at"]),
                      acceptance_utc=VH._iso(f.row["acceptance_utc"]))
            if raw_dir is not None:
                EC._keep_raw(raw_dir, acc, f)
            rows.append(f.row)
            if g.date_only:
                date_only.add(acc)
        if not rows:
            continue
        try:
            got = ST.store_and_receipt(engine, STORE, rows, log)
        except Exception as exc:  # noqa: BLE001 - recorded; these filings are tried again next run
            log.write("failure", stage="store", accessions=[r["accession"] for r in rows], error=type(exc).__name__,
                      reason=ST._short(exc))
            failed += [r["accession"] for r in rows]
            continue
        stored += got
        for r in rows:
            if r["accession"] in date_only:
                log.write("date_only", accession=r["accession"], source_url=r["source_url"],
                          acceptance_utc=VH._iso(r["acceptance_utc"]))
    return stored, failed


def load(engine: Any, read: Any, fetch: EC.Fetch, root: Path, *, company_list_session: date, until: date,
         dry_run: bool = False, keep_raw: bool = True, limit: int | None = None, run_id: str | None = None,
         retry_of: str | None = None) -> dict:
    """v3's ``load`` under ``d1-venue-history-v4`` (a copy, pinned; module docstring). Returns the ``run_end``:
    ``OK``, ``PARTIAL`` (a filing or a submissions history failed), ``BLOCKED`` (HTTP 403) or ``FAILED``."""
    mode = "dry-run" if dry_run else "load"
    run_id = run_id or VH._run_id(mode)
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        started = ST.db_now(engine)
        code = code_identity()
        log.write("run_start", mode=mode, started_db=VH._iso(started), company_list=company_list_session.isoformat(),
                  until=until.isoformat(), until_utc=VH._iso(VH.until_instant(until)), limit=limit, code=code,
                  collector_at_until=VH._collector_at(root, until), retry_of=retry_of)
        counts: dict[str, Any] = {}
        incomplete: set[str] = set()

        def end(status: str) -> dict:
            return log.write("run_end", mode=mode, started_db=VH._iso(started), ended_db=VH._iso(ST.db_now(engine)),
                             status=status, incomplete_ciks=sorted(incomplete), **counts)

        try:
            if not dry_run and code.get("dirty") is not False:
                raise VH.RunError(f"a load runs only from a clean checkout: dirty is {code.get('dirty')!r}")
            if until > started.astimezone(ET).date():
                raise VH.RunError(f"--until {until} is after the database's date: later filings are the collector's")
            only = (None if retry_of is None else
                    set(V3.retry_ciks(root, retry_of, company_list_session=company_list_session, until=until)))
            rd, companies = VH.company_list(engine, company_list_session, started)
            if not dry_run:  # after the input checks: a refused run writes nothing
                for r in ST.sweep(engine, STORE, producer_version=PRODUCER_VERSION, run_id=run_id):
                    log.write("receipt", sweep=True, **r.record())
            one = rd.one
            log.write("company_list", session=company_list_session.isoformat(), row_id=one["row_id"],
                      body_sha256=one["body_sha256"], producer_version=one["producer_version"],
                      snapshot_run_id=one["run_id"], companies=len(companies))
            chosen = sorted((c for c in companies if c.included), key=lambda c: c.perma)[:limit]
            with read.connect() as conn:
                conn.execute(text("SET TRANSACTION READ ONLY"))
                links = VH.company_ciks(conn, chosen)
                conn.rollback()
            for c in chosen:
                log.write("company", perma=c.perma, ticker=c.ticker, ciks=links[c.perma])
            ciks = sorted({k for v in links.values() for k in v})
            counts.update(included=len(chosen), linked=sum(bool(v) for v in links.values()),
                          unlinked=sorted(p for p, v in links.items() if not v), ciks=len(ciks),
                          link_query_sha256=hashlib.sha256(VH.LINK_QUERY.encode()).hexdigest())
            if only is not None:
                counts.update(retry_of=retry_of, retry_ciks=len(only), retry_ciks_unlinked=sorted(only - set(ciks)))
                ciks = [k for k in ciks if k in only]
            todo: dict[str, tuple[str, str]] = {}
            selected = 0
            for cik in ciks:
                try:
                    picked = VH.select(VH.submissions(fetch, cik), until)
                except EAB.Blocked:
                    raise
                except (EAB.BackfillError, FileNotFoundError, ValueError, KeyError, TypeError) as exc:
                    log.write("failure", stage="submissions", cik=cik, error=type(exc).__name__,
                              reason=ST._short(exc))
                    incomplete.add(cik)
                    continue
                selected += len(picked)
                log.write("selected", cik=cik, filings=[{"accession": f["accession"], "form": f["form"],
                                                         "accepted": VH._iso(f["accepted"])} for f in picked])
                for f in picked:
                    todo.setdefault(f["accession"], (cik, f.get("primary_document") or ""))
            known = set()
            accs = sorted(todo)
            for i in range(0, len(accs), 500):
                known |= EC.known_accessions(engine, accs[i:i + 500])
            for a in sorted(known):
                log.write("already_stored", accession=a, cik=todo[a][0])
            new = [(a, *todo[a]) for a in accs if a not in known]
            counts.update(submissions_failed=len(incomplete), selected=selected, distinct=len(accs),
                          already_stored=len(known), to_store=len(new))
            if dry_run:
                for a, cik, _ in new:
                    log.write("would_store", accession=a, cik=cik)
                return end("OK" if not incomplete else "PARTIAL")
            stored, failed = collect(engine, fetch, log, new, until=until,
                                     raw_dir=Path(root) / PRODUCER if keep_raw else None)
            incomplete |= {todo[a][0] for a in failed}
            counts.update(stored_new=sum(s.new for s in stored), failed=len(failed),
                          date_only=log.counts.get("date_only", 0))
            ok = not incomplete and not log.failure_stages.get("receipt")
            return end("OK" if ok else "PARTIAL")
        except EAB.Blocked as exc:
            log.write("failure", stage="blocked", error=type(exc).__name__, reason=ST._short(exc))
            return end("BLOCKED")
        except Exception as exc:  # noqa: BLE001 - recorded
            log.write("failure", stage="run", error=type(exc).__name__, reason=ST._short(exc))
            return end("FAILED")


def main(argv: Iterable[str] | None = None, *, fetch: EC.Fetch | None = None, engine: Any = None, read: Any = None,
         root: Path | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.venue_history_v4", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("load", help="the load (an owner approval); --dry-run writes nothing")
    p.add_argument("--company-list", required=True, type=date.fromisoformat,
                   help="the session of the stored company list whose included companies are loaded")
    p.add_argument("--until", required=True, type=date.fromisoformat,
                   help="load filings accepted before 00:00 New York time of this day (the collector's first "
                        "gap-free session)")
    p.add_argument("--retry-of", default=None, metavar="RUN_ID",
                   help="only the CIKs that earlier venue_history load reported incomplete")
    p.add_argument("--dry-run", action="store_true", help="record what would be stored; write nothing, fetch no filing")
    p.add_argument("--no-raw", action="store_true", help="do not keep the fetched bytes")
    p.add_argument("--limit", type=int, default=None, help="only the first N included companies, by perma id")
    sub.add_parser("verify-records")
    args = ap.parse_args(list(argv) if argv is not None else None)
    root = root or ST.run_dir()
    if args.cmd == "verify-records":
        bad = {str(p): ST.verify_chain(p) for p in sorted((root / PRODUCER).glob("runs-*.jsonl"))}
        bad = {k: v for k, v in bad.items() if v}
        print(json.dumps({"broken": bad}, sort_keys=True))
        return 1 if bad else 0
    if args.limit is not None and args.limit < 1:
        ap.error("--limit must be at least 1")
    from ingestion.d1_forward import universe_run as UR

    engine = engine or ST.writer_engine()
    read = read or UR.read_engine()
    fetch = fetch or EAB.make_http_fetch()
    end = load(engine, read, fetch, root, company_list_session=args.company_list, until=args.until,
               dry_run=args.dry_run, keep_raw=not args.no_raw, limit=args.limit, retry_of=args.retry_of)
    print(json.dumps({k: end.get(k) for k in ("run_id", "status", "mode", "to_store", "stored_new",
                                              "already_stored", "date_only", "incomplete_ciks")}, sort_keys=True))
    return 0 if end["status"] == "OK" else 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
