"""Forward D1, producer 4, version 3: the venue-history load with 1994–1995 headers (GRID #1129, #1131).

``d1-venue-history-v2`` (``venue_history.py``, qualified, frozen) reads a filing with no ``-index-headers.html``
page from its ``<accession>.hdr.sgml``. EDGAR's filings from 1994 and 1995 serve that page with the header wrapped
in ``<IMS-HEADER>`` instead of ``<SEC-HEADER>``. v2 refuses them as "no SGML header": the first full load
(``venue_history-load-20261217T053729Z-9c2adcff``) recorded 204 such failures, every one a 1994 or 1995 8-A12B,
8-A12B/A, 10-12B or 10-12B/A. Of the 204 pages, 203 were read on 2026-12-17: each holds exactly one
``<IMS-HEADER>`` block with the same SGML tags as a ``<SEC-HEADER>`` and no ``ACCEPTANCE-DATETIME``; the last
returned SEC 5xx twice.

**A new file, so no qualified hash changes.** ``venue_history.py`` and every file the qualified-versions record
pins stay byte for byte. This module imports v2 and adds one path; its ``CODE`` is this file plus v2's ``CODE``.
Merging it stops nothing: no producer's entry names this file, and v3 rows read ``UNPROVEN`` (the reader's R1
guard) until a reviewer qualifies ``d1-venue-history-v3`` under §10.7 and it is added to the record.

**What v3 does, per filing** (:func:`fetch_venue_filing`):
1. v2's own ``fetch_venue_filing``, unchanged: index-headers, else ``.hdr.sgml`` with a ``<SEC-HEADER>``. Whenever
   it returns a row, v3's row, raw bytes, basis and ``date_only`` are v2's exactly (tested on every real page of
   both versions' fixtures). Each URL is fetched at most once per filing (:class:`_Once`), so the requests are v2's.
2. Only when v2 refuses, and the ``.hdr.sgml`` page it read has no ``<SEC-HEADER>`` and exactly one
   ``<IMS-HEADER>…</IMS-HEADER>`` block: :func:`fetch_from_ims_header`. The block's text is read by v2's own
   ``parse_hdr_sgml`` (the same refusals: accession, one form, Items, one CIK per filer block, ``ASSIGNED-SIC`` by
   the collector's ``sic_code``; date-only when there is no ``ACCEPTANCE-DATETIME``). The primary document is v2's
   (``LV.document_url`` of the submissions ``primaryDocument``: for these filings the full submission ``.txt``),
   read by ``EC.venue_reading`` under the same ``RULE_VERSION``. The row records what was fetched, as v2's header
   path does: ``source_url`` is the ``.hdr.sgml`` URL and ``body_sha256`` hashes the page's own bytes followed by
   the document's. The ``fetched`` line's basis is ``hdr.sgml/ims``.
3. Anything else is v2's failure, recorded unchanged.

**Everything else is v2's**: the companies, the links, the selection, the date-only instant (00:00:00 New York
time of ``FILING-DATE``) and its guard (refused within a year of ``--until``), the order of a run (``run_start``; a
``load`` refuses unless ``dirty`` is ``false``; the input checks; only then the sweep), idempotence (an accession
already stored by any version is never fetched again) and the run record. Most of it is called from v2. Four
functions are copies of v2's, because v2's call its own module's names: :func:`load`, :func:`collect`,
:func:`code_identity` and :func:`fetch_from_ims_header` (of v2's ``fetch_from_header``). Each copy's difference from
v2's code, and every name in it that resolves to something other than v2's object, is pinned by
``tests/test_d1_forward_venue_history_v3.py``. The run record and the run lock are v2's
(``<run dir>/venue_history/``), so a v3 run can never overlap a v2 run, and the SEC-header step's ``venue_open``
check sees it.

**Retrying one run's failures** (``--retry-of RUN_ID``). The load reads only the CIKs that run reported in
``run_end.incomplete_ciks``. It refuses unless that run is a ``venue_history`` load that ended ``OK`` or ``PARTIAL``
(a ``BLOCKED`` or ``FAILED`` run did not read every CIK), with the same
``--company-list`` and the same ``--until``. Every other step is the same, so the narrowing only saves requests:
filings the earlier run stored are ``already_stored``, as in any rerun.

Writes only as ``grid_d1_writer``. Reads no price and no outcome. Installs nothing; running it is an owner approval.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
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

PRODUCER = VH.PRODUCER  # one run record and one run lock with v2
PRODUCER_VERSION = "d1-venue-history-v3"
STORE = VH.STORE
ET = VH.ET

#: Every file whose code decides what this producer stores: this file and every file v2's ``CODE`` names.
CODE = ("ingestion/d1_forward/venue_history_v3.py", *VH.CODE)

IMS_HEADER = "hdr.sgml/ims"
_IMS = re.compile(r"<IMS-HEADER>(.*?)</IMS-HEADER>", re.DOTALL)
_SEC = "<SEC-HEADER>"


class _Once:
    """A fetch that asks for each URL at most once (one filing's pages): the same bytes, or the same 404, again."""

    def __init__(self, fetch: EC.Fetch) -> None:
        self._fetch = fetch
        self.pages: dict[str, bytes | None] = {}

    def __call__(self, url: str) -> bytes:
        if url not in self.pages:
            try:
                self.pages[url] = self._fetch(url)
            except FileNotFoundError:
                self.pages[url] = None
                raise
        got = self.pages[url]
        if got is None:
            raise FileNotFoundError(url)
        return got


def hdr_url(accession: str, cik: str) -> str:
    return VH.HDR_URL.format(cik=int(cik), nodash=accession.replace("-", ""), acc=accession)


def ims_block(raw: bytes) -> str | None:
    """The text of the one ``<IMS-HEADER>`` block of a ``.hdr.sgml`` page that has no ``<SEC-HEADER>``, or None."""
    page = raw.decode("latin-1")
    if _SEC in page:
        return None
    blocks = _IMS.findall(page)
    return blocks[0] if len(blocks) == 1 else None


def parse_ims_header(raw: bytes, accession: str) -> VH.HdrHeader:
    """One 1994–1995 ``.hdr.sgml`` page, read by v2's ``parse_hdr_sgml`` from its ``<IMS-HEADER>`` block's text."""
    block = ims_block(raw)
    if block is None:
        raise EC.HeaderError("no SGML header and no single IMS header")
    return VH.parse_hdr_sgml(f"{_SEC}{block}</SEC-HEADER>".encode("latin-1"), accession)


def fetch_from_ims_header(fetch: EC.Fetch, accession: str, cik: str, primary_document: str,
                          now: Callable[[], datetime]) -> VH.Got:
    """The IMS path (module docstring, step 2): v2's header path with the header read from the ``<IMS-HEADER>``
    block. The row's ``source_url``, ``body_sha256`` and raw bytes are the pages as served."""
    url = hdr_url(accession, cik)
    hb = fetch(url)
    h = parse_ims_header(hb, accession)
    hdr = h.header
    if hdr.form not in EC.FORMS:
        raise EC.HeaderError(f"form {hdr.form} is not collected")
    doc_bytes, status = None, "NONE"
    if hdr.form not in EC.UNREAD_FORMS and hdr.form not in LV.BREAK_FORMS:
        doc_url = LV.document_url(cik, accession, primary_document)
        if doc_url is None:
            status = "PAPER"
        elif not (len(parts := doc_url.split("/Archives/edgar/data/", 1)[-1].split("/")) == 3
                  and EC._FILENAME.match(parts[2])):
            raise EC.HeaderError(f"primary document name {primary_document[:60]!r} is not a plain file name")
        else:
            try:
                doc_bytes, status = fetch(doc_url), "OK"
            except FileNotFoundError:
                status = "NOT_FOUND"
    retrieved = now()
    reading = EC.venue_reading(hdr.form, hdr.acceptance_utc, doc_bytes, status)
    row = {"accession": accession, "form": hdr.form, "filer_ciks": list(hdr.filer_ciks),
           "acceptance_utc": hdr.acceptance_utc, "items": None if hdr.items is None else list(hdr.items),
           "cover_12b": reading, "filer_sic": dict(hdr.filer_sic), "source_url": url,
           "body_sha256": hashlib.sha256(hb + (doc_bytes or b"")).hexdigest(), "retrieved_at": retrieved}
    raw = {VH.HEADER: hb} | ({"document": doc_bytes} if doc_bytes is not None else {})
    return VH.Got(EC.Fetched(row, hashlib.sha256(hb).hexdigest(),
                             None if doc_bytes is None else hashlib.sha256(doc_bytes).hexdigest(), status, raw),
                  IMS_HEADER, h.date_only)


def fetch_venue_filing(fetch: EC.Fetch, accession: str, cik: str, primary_document: str,
                       now: Callable[[], datetime]) -> VH.Got:
    """v2's ``fetch_venue_filing``; the IMS path only when v2 refuses a ``.hdr.sgml`` page that holds one
    ``<IMS-HEADER>`` block and no ``<SEC-HEADER>`` (module docstring)."""
    once = _Once(fetch)
    try:
        return VH.fetch_venue_filing(once, accession, cik, primary_document, now)
    except EC.HeaderError:
        page = once.pages.get(hdr_url(accession, cik))
        if page is None or ims_block(page) is None:
            raise
    return fetch_from_ims_header(once, accession, cik, primary_document, now)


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
    """v2's ``collect`` with v3's :func:`fetch_venue_filing`: fetch, store and receipt ``todo`` ((accession, cik,
    primary document)), ``EC.CHUNK`` at a time. A stored date-only filing gets its ``date_only`` line, after its
    row's transaction."""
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


def retry_ciks(root: Path, run_id: str, *, company_list_session: date, until: date) -> list[str]:
    """``run_end.incomplete_ciks`` of an earlier ``venue_history`` load ``run_id`` (module docstring). Refuses
    (``VH.RunError``) unless that run is a load with a ``run_end``, the same company list and the same ``--until``."""
    recs = [r for r in ST.read_records(Path(root), PRODUCER, ["run_start", "run_end"]) if r.get("run_id") == run_id]
    start = [r for r in recs if r["kind"] == "run_start"]
    end = [r for r in recs if r["kind"] == "run_end"]
    if len(start) != 1 or len(end) != 1:
        raise VH.RunError(f"--retry-of {run_id}: not one finished venue_history run in the record")
    s, e = start[0], end[0]
    if s.get("mode") != "load" or e.get("mode") != "load":
        raise VH.RunError(f"--retry-of {run_id}: not a load")
    if e.get("status") not in ("OK", "PARTIAL"):  # BLOCKED or FAILED stopped early: its list misses unread CIKs
        raise VH.RunError(f"--retry-of {run_id}: it ended {e.get('status')}, so it did not read every CIK")
    if s.get("company_list") != company_list_session.isoformat() or s.get("until") != until.isoformat():
        raise VH.RunError(f"--retry-of {run_id}: its --company-list {s.get('company_list')} and --until "
                          f"{s.get('until')} are not this run's")
    ciks = e.get("incomplete_ciks")
    if not isinstance(ciks, list) or not all(isinstance(c, str) and VH.cik10(c) == c for c in ciks):
        raise VH.RunError(f"--retry-of {run_id}: its incomplete_ciks are not a list of ten-digit CIKs")
    return sorted(set(ciks))


def load(engine: Any, read: Any, fetch: EC.Fetch, root: Path, *, company_list_session: date, until: date,
         dry_run: bool = False, keep_raw: bool = True, limit: int | None = None, run_id: str | None = None,
         retry_of: str | None = None) -> dict:
    """v2's ``load`` under ``d1-venue-history-v3`` (module docstring). Returns the ``run_end``: ``OK``,
    ``PARTIAL`` (a filing or a submissions history failed), ``BLOCKED`` (HTTP 403) or ``FAILED``."""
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
                    set(retry_ciks(root, retry_of, company_list_session=company_list_session, until=until)))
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
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.venue_history_v3", description=__doc__,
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
