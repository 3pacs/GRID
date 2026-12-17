"""Clock 1 and the 8-K/A link, read from the stored EDGAR headers (GRID #1130; research only).

The forward collector (``ingestion/d1_forward/edgar_collector.py``, a qualified file this module imports and never
edits) stores each 8-K's acceptance, form, filers and Items, but not the header's period of report (clock 1, the
date of the earliest event the filing reports) and not which 8-K an 8-K/A amends. Both rest on bytes it already
read: it keeps each filing's ``-index-headers.html`` (and the primary document, when it read one) under
``<run dir>/edgar_collector/raw/<acceptance New York date>/``, and the row's ``body_sha256`` hashes exactly those
bytes. This module reads them back.

**Only bytes the row commits to.** For each visible 8-K or 8-K/A row (``reader.read_filings`` at the run's
database clock), it reads the kept bytes and checks ``sha256(index-headers + document)`` against the row's
``body_sha256``. Only when the kept bytes are missing or do not match, and only with ``--sec``, does it fetch the
same page from the row's ``source_url`` (and the primary document, when the page alone does not match), through
the collector's own fetcher (``edgar_acceptance_backfill.make_http_fetch``: the SEC identity, bounded retries, a
stop on HTTP 403), at one request a second by default (``--sec-interval``; never faster than the collector's five). Bytes that do not hash to ``body_sha256`` are never read: the
line says so (``bytes``) and holds no period. So clock 1 is exactly what the stored row's own bytes said.

**Clock 1** is the SGML header's ``<PERIOD>`` (``CONFORMED PERIOD OF REPORT``), a date, basis
``SGML_PERIOD_OF_REPORT``. A header with no period, or more than one, gives none (``NO_PERIOD_IN_HEADER``).

**The 8-K/A link is inferred, and says so.** The header of an 8-K/A does not name the 8-K it amends. An 8-K/A
amends an earlier report of the same event, so it carries that report's period from the same filer. The link
(:func:`header_links`) names every 8-K with a header line in this record whose filer CIKs meet the 8-K/A's, whose
period is the same and whose acceptance is earlier. One gives basis ``SAME_FILER_SAME_PERIOD``; none gives no ids
(``NO_EARLIER_8K_SAME_FILER_SAME_PERIOD``: the original may predate the forward store); more than one names them
all (``AMBIGUOUS_SAME_FILER_SAME_PERIOD``). An earlier 8-K of the same filer whose period is unknown (its bytes not
verified, or no period in its header) could be the original, so it is never left out: the link then names it with
the candidates and says ``UNVERIFIED_EARLIER_8K_SAME_FILER`` (note 1 on #1751), and never claims one or none. Only
8-Ks are originals: a second 8-K/A amends the 8-K, not the first amendment. The link is a candidate for a reader to
weigh, never an observed link.

**A run record, write once.** Each run writes, with ``store.RunLog`` (append-only, fsynced, hash-chained, one
writer), a ``header`` line for each visible row with no line yet. A row whose bytes were not verified gets a new
line only when that outcome changes, so a missing file is not logged every night; a row with verified bytes never
gets a second line. The morning check verifies the chain with the producers'. It writes no database row.

**Point in time.** :func:`header_links` reads the record only up to the first line written after the cutoff C
(``d1_event_envelopes._chain_prefix``, as the decision log is read) and only lines of runs whose ``run_end`` ended
by C. Each link's ``known_at`` is that run end (for an amendment, the latest run end among its lines). A period read
after C is never shown at C, although the date itself may be earlier than C.

It reads no price, no outcome and no D1 holdout (2019-2025) data: only 8-K headers already in the forward store.

**Command**::

    python -m analysis.d1_edgar_headers --from YYYY-MM-DD --to YYYY-MM-DD [--sec] [--run-dir DIR]

**SEC's rate is shared (note 4 on #1751).** The fetcher's limit is per process: run beside a collector poll, the two
together can reach the SEC's whole rate. So ``--sec`` runs only under the collector's own lock,
``flock -w 1800 /tmp/grid-d1-edgar-collector.lock``, which every collector unit takes, and only when no poll is due:
after the 19:45 New York closing poll and before the 06:00 first poll. The 15-minute poll takes that lock with
``-n`` and would skip its slot rather than wait. A first backfill over many days follows the same rule. Without
``--sec`` the command reads only kept files and needs no lock. With ``--sec`` it also fetches nothing while a venue
history load may be running (:func:`venue_open`: the ``venue_history`` record's last run has no ``run_end`` and
started less than 72 hours ago, or the record cannot be read): the venue load fetches at the collector's rate too, so
together they would take SEC's whole limit (#1757 review). It then reads only kept files, and its line says
``SKIPPED_VENUE_LOAD_ACTIVE`` and why. Its own fetches go at one a second (``--sec-interval``).
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
import sys
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from analysis import d1_event_envelopes as DE
from analysis import evidence_envelope as E
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST

PRODUCER = "edgar_headers"
RECORD_VERSION = "d1-edgar-headers-v1"
COLLECTOR = "edgar_collector"  # the collector's run-record directory, where it keeps raw/

#: How the bytes behind a line were found.
DISK = "DISK_MATCHES_BODY_SHA256"
SEC = "SEC_REFETCH_MATCHES_BODY_SHA256"
MISMATCH = "BYTES_DO_NOT_MATCH_BODY_SHA256"
NO_BYTES = "NO_KEPT_BYTES"
FETCH_FAILED = "SEC_FETCH_FAILED"
VERIFIED = (DISK, SEC)

PERIOD = "SGML_PERIOD_OF_REPORT"
NO_PERIOD = "NO_PERIOD_IN_HEADER"
NOT_READ = "BYTES_NOT_VERIFIED"
REFUSED = "HEADER_REFUSED"
AMENDS_ONE = "SAME_FILER_SAME_PERIOD"
AMENDS_NONE = "NO_EARLIER_8K_SAME_FILER_SAME_PERIOD"
AMENDS_MANY = "AMBIGUOUS_SAME_FILER_SAME_PERIOD"
AMENDS_UNSURE = "UNVERIFIED_EARLIER_8K_SAME_FILER"
KNOWN_AT = "HEADER_RECORD_RUN_END_DB_CLOCK"
SEC_INTERVAL_S = 1.0  # one SEC request a second: a fifth of the collector's rate (#1757 review)
MIN_SEC_INTERVAL_S = EAB.DEFAULT_INTERVAL_S  # never faster than the collector
VENUE = "venue_history"  # the venue load's run record: it fetches from SEC at the collector's rate
VENUE_STALE = timedelta(hours=72)  # an open venue run older than this counts as crashed
SKIPPED_VENUE = "SKIPPED_VENUE_LOAD_ACTIVE"

_PERIOD = re.compile(r"\d{8}")

Fetch = Callable[[str], bytes]


class HeaderRecordError(RuntimeError):
    """The header record cannot be written honestly (a record that does not verify)."""


def _iso(t: datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# ------------------------------------------------------------------------------------------------ one row


def raw_paths(root: Path, row: Mapping[str, Any]) -> tuple[Path, Path]:
    """Where the collector kept a row's index-headers page and primary document (``edgar_collector._keep_raw``)."""
    day = row["acceptance_utc"].astimezone(EC.ET).date().isoformat()
    d = Path(root) / COLLECTOR / "raw" / day
    return d / f"{row['accession']}.index-headers.html.gz", d / f"{row['accession']}.document.gz"


def _sha(*parts: bytes) -> str:
    return hashlib.sha256(b"".join(parts)).hexdigest()


def _kept(root: Path, row: Mapping[str, Any]) -> tuple[bytes | None, bool]:
    ih_path, doc_path = raw_paths(root, row)
    if not ih_path.exists():
        return None, False
    try:
        ih = gzip.decompress(ih_path.read_bytes())
        doc = gzip.decompress(doc_path.read_bytes()) if doc_path.exists() else b""
    except (OSError, EOFError):  # gzip.BadGzipFile is an OSError
        return None, True
    return (ih if _sha(ih, doc) == row["body_sha256"] else None), True


def _refetch(row: Mapping[str, Any], fetch: Fetch) -> bytes | None:
    ih = fetch(row["source_url"])
    if _sha(ih) == row["body_sha256"]:
        return ih
    prim = EC.parse_index_headers(ih, row["accession"]).primary()
    if prim is None or not EC._FILENAME.match(prim.filename):
        return None
    cik = int(row["source_url"].split("/edgar/data/", 1)[1].split("/", 1)[0])
    doc = fetch(EC.DOCUMENT_URL.format(cik=cik, nodash=row["accession"].replace("-", ""), filename=prim.filename))
    return ih if _sha(ih, doc) == row["body_sha256"] else None


def verified_bytes(root: Path, row: Mapping[str, Any], fetch: Fetch | None) -> tuple[bytes | None, str]:
    """The row's index-headers bytes, only if they (with the document, when one was read) hash to its
    ``body_sha256``; and how they were found (module docstring). ``EAB.Blocked`` (HTTP 403) is raised: the run
    stops, as the collector does."""
    ih, kept = _kept(root, row)
    if ih is not None:
        return ih, DISK
    if fetch is None:
        return None, MISMATCH if kept else NO_BYTES
    try:
        got = _refetch(row, fetch)
    except EAB.Blocked:
        raise
    except (EC.HeaderError, FileNotFoundError, ValueError, IndexError):
        return None, MISMATCH
    except EAB.BackfillError:
        return None, FETCH_FAILED
    return (got, SEC) if got is not None else (None, MISMATCH)


def read_period(ih: bytes, accession: str) -> tuple[date | None, str]:
    """The header's period of report, and its basis. The page must be this accession's (the collector's own
    parser checks it, and raises ``HeaderError`` otherwise)."""
    EC.parse_index_headers(ih, accession)
    sg = EC._SGML.search(ih.decode("latin-1"))
    values = EC._sgml_values(sg.group(1), "PERIOD") if sg else []
    if len(values) != 1 or not _PERIOD.fullmatch(values[0]):
        return None, NO_PERIOD
    try:
        return date(int(values[0][:4]), int(values[0][4:6]), int(values[0][6:])), PERIOD
    except ValueError:
        return None, NO_PERIOD


def header_of(root: Path, row: Mapping[str, Any], fetch: Fetch | None) -> dict:
    """The ``header`` line's body for one stored row."""
    ih, how = verified_bytes(root, row, fetch)
    period, basis, why = None, NOT_READ, ""
    if ih is not None:
        try:
            period, basis = read_period(ih, row["accession"])
        except EC.HeaderError as exc:  # bytes the row commits to that its own parser refuses: say so
            basis, why = REFUSED, str(exc)[:160]
    return {"accession": row["accession"], "form": row["form"], "filer_ciks": sorted(row["filer_ciks"]),
            "acceptance_utc": _iso(row["acceptance_utc"]), "row_sha256": row["row_sha256"],
            "body_sha256": row["body_sha256"], "bytes": how,
            "period": None if period is None else period.isoformat(), "period_basis": basis, "why": why}


# ------------------------------------------------------------------------------------------------ the record


def _lines(root: Path, at: datetime | None = None) -> tuple[list[dict], list[str]]:
    """The record's lines (up to the first written after ``at``, when given), each file's chain checked."""
    lines: list[dict] = []
    problems: list[str] = []
    for path in sorted((Path(root) / PRODUCER).glob("runs-*.jsonl")):
        if at is not None:
            got, fault = DE._chain_prefix(path, at)
        else:
            try:
                errs = ST.verify_chain(path)
            except (ValueError, KeyError, TypeError) as exc:
                errs = [f"not a run-record file: {type(exc).__name__}"]
            fault = errs[0] if errs else None
            got = [] if fault else [json.loads(x) for x in path.read_text(encoding="ascii").splitlines()
                                    if x.strip()]
        if fault:
            problems.append(f"{path.name}: {fault}")
            continue
        lines += got
    return lines, problems


def recorded(root: Path, at: datetime | None = None) -> tuple[dict[tuple[str, str], dict], list[str]]:
    """The last ``header`` line of each (accession, row_sha256), from runs that ended ``OK`` (by ``at``, when
    given), with ``known_at`` (its run end) and ``run_end_sha256``; and why the record does not verify (then none)."""
    lines, problems = _lines(root, at)
    if problems:
        return {}, problems
    ends = {r["run_id"]: r for r in lines if r.get("kind") == "run_end" and r.get("status") == "OK"
            and (at is None or DE._t(r["ended_db"]) <= at)}
    out: dict[tuple[str, str], dict] = {}
    for r in lines:
        if r.get("kind") == "header" and r.get("run_id") in ends:
            end = ends[r["run_id"]]
            out[(r["accession"], r["row_sha256"])] = {**r, "known_at": DE._t(end["ended_db"]),
                                                      "run_end_sha256": end["sha256"]}
    return out, []


def _changed(new: Mapping[str, Any], old: Mapping[str, Any] | None) -> bool:
    if old is None:
        return True
    if old["bytes"] in VERIFIED:
        return False  # verified bytes never change: write once
    return any(new[k] != old.get(k) for k in ("bytes", "period", "period_basis"))


def run(engine: Any, root: Path, lo: datetime, hi: datetime, *, run_id: str, accepted: Sequence[str],
        fetch: Fetch | None = None, clock: Callable[[], datetime] | None = None) -> dict:
    """Read the header of every visible 8-K or 8-K/A row accepted in [``lo``, ``hi``) and record what is new
    (module docstring). Raises :class:`HeaderRecordError` before writing if the record does not verify;
    ``store.Busy`` if another run holds the lock."""
    with ST.RunLog(root, PRODUCER, RECORD_VERSION, run_id, clock=clock) as log:
        prior, problems = recorded(root)  # read under the run lock
        if problems:
            raise HeaderRecordError("the header record does not verify: " + "; ".join(problems))
        at = ST.db_now(engine)
        keys = DE.accessions(engine, lo, hi, at)
        reads = RD.read_filings(engine, keys, at, accepted) if keys else {}
        log.write("run_start", cutoff=_iso(at), acceptance_from=_iso(lo), acceptance_to=_iso(hi),
                  accepted_producers=list(accepted), sec=fetch is not None, keys=len(keys))
        counts: Counter = Counter()
        for k in keys:
            for row in reads[k].rows:  # every visible version: a revised event has more than one
                line = header_of(root, row, fetch)
                counts[line["bytes"]] += 1
                if not _changed(line, prior.get((line["accession"], line["row_sha256"]))):
                    counts["unchanged"] += 1
                    continue
                log.write("header", **line)
                counts["written"] += 1
        ended = ST.db_now(engine)
        log.write("run_end", started_db=_iso(at), ended_db=_iso(ended), status="OK",
                  **{k: counts[k] for k in sorted(counts)})
    return {"run_id": run_id, "counts": dict(sorted(counts.items()))}


# ------------------------------------------------------------------------------------------------ links


def _source(r: Mapping[str, Any]) -> dict:
    return {"record": f"{PRODUCER} header record", "record_version": RECORD_VERSION, "run_id": r["run_id"],
            "line_sha256": r["sha256"], "run_end_sha256": r["run_end_sha256"], "bytes": r["bytes"],
            "body_sha256": r["body_sha256"], "row_sha256": r["row_sha256"]}


def header_links(root: Path, at: datetime) -> tuple[dict[str, tuple[E.Link, ...]], list[str]]:
    """By accession: an ``EVENT_TIME`` link for each recorded header (the period, or none with its basis) and an
    ``AMENDS`` link for each 8-K/A with a period (module docstring), with an ``AMENDED_BY`` link on each original it
    names (the same basis, known_at and source; the amendment's id), all known by ``at``; and the problems that
    withheld them (then none: a record that does not verify up to ``at`` gives no link)."""
    heads, problems = recorded(root, at)
    if problems:
        return {}, problems
    out: dict[str, list[E.Link]] = {}
    for r in heads.values():
        period = None if r["period"] is None else date.fromisoformat(r["period"])
        body = {"ids": [], "basis": r["period_basis"], "known_at": r["known_at"], "known_at_basis": KNOWN_AT,
                "effective": {"value": period, "basis": r["period_basis"]}, "source": _source(r)}
        out.setdefault(r["accession"], []).append(E.link(E.EVENT_TIME, DE.event_id(r["accession"]), body))
    originals = [r for r in heads.values() if r["form"] == "8-K"]  # an 8-K/A is never an original (note 2)
    for r in heads.values():
        if r["form"] != "8-K/A" or not r["period"]:
            continue
        ciks = set(r["filer_ciks"])
        earlier = [o for o in originals if set(o["filer_ciks"]) & ciks
                   and DE._t(o["acceptance_utc"]) < DE._t(r["acceptance_utc"])]
        known = {o["accession"] for o in earlier if o["period"]}  # some version's period was read
        cand = sorted((o for o in earlier if o["period"] == r["period"]
                       or (not o["period"] and o["accession"] not in known)),
                      key=lambda o: (o["accession"], o["row_sha256"]))
        names = sorted({o["accession"] for o in cand})
        unsure = any(not o["period"] for o in cand)
        basis = (AMENDS_UNSURE if unsure else AMENDS_ONE if len(names) == 1 else AMENDS_NONE if not names
                 else AMENDS_MANY)
        body = {"ids": [DE.event_id(a) for a in names], "basis": basis,
                "known_at": max([r["known_at"], *(o["known_at"] for o in cand)]), "known_at_basis": KNOWN_AT,
                "effective": {"value": date.fromisoformat(r["period"]), "basis": PERIOD},
                "source": {**_source(r), "originals": [_source(o) for o in cand]}}
        out.setdefault(r["accession"], []).append(E.link(E.AMENDS, DE.event_id(r["accession"]), body))
        for acc in names:  # the same inference, on each original it names (#1130 item 3: a counterexample there)
            back = {**body, "ids": [DE.event_id(r["accession"])]}
            out.setdefault(acc, []).append(E.link(E.AMENDED_BY, DE.event_id(acc), back))
    return {k: tuple(sorted(v, key=lambda x: (x.known_at, x.kind, x.link_id))) for k, v in out.items()}, []


def merge_links(*maps: Mapping[str, Iterable[E.Link]]) -> dict[str, tuple[E.Link, ...]]:
    """Several link maps (by accession) as one, each event's links in known order."""
    out: dict[str, list[E.Link]] = {}
    for m in maps:
        for k, v in m.items():
            out.setdefault(k, []).extend(v)
    return {k: tuple(sorted(v, key=lambda x: (x.known_at, x.kind, x.link_id))) for k, v in out.items()}


# ------------------------------------------------------------------------------------------------ command


def summary(root: Path) -> dict:
    """Counts only: headers recorded, by how the bytes were found and by the period's basis."""
    heads, problems = recorded(root)
    return {"problems": problems, "headers": len(heads),
            "by_bytes": dict(sorted(Counter(h["bytes"] for h in heads.values()).items())),
            "by_period_basis": dict(sorted(Counter(h["period_basis"] for h in heads.values()).items()))}


def venue_open(root: Path, now: datetime) -> str | None:
    """Why a venue history load may be fetching from SEC now, or None (#1757 review, R1 (a)). A run is open when the
    record's last ``run_start`` has no ``run_end`` of its run id and started within :data:`VENUE_STALE` of ``now``
    (an older one counts as crashed). A record that cannot be read counts as open."""
    try:
        lines = ST.read_records(root, VENUE)
    except (OSError, ValueError) as exc:  # UnicodeDecodeError and JSON errors are ValueErrors
        return f"the {VENUE} record cannot be read ({type(exc).__name__})"
    starts = [r for r in lines if r.get("kind") == "run_start"]
    if not starts:
        return None
    last = starts[-1]
    if any(r.get("kind") == "run_end" and r.get("run_id") == last.get("run_id") for r in lines):
        return None
    try:
        began = DE._t(last["at"])
    except (KeyError, TypeError, ValueError):
        return f"the {VENUE} run {last.get('run_id')} has no readable start"
    if now - began > VENUE_STALE:
        return None
    return f"the {VENUE} run {last.get('run_id')} started {_iso(began)} and has no run_end"


def main(argv: Iterable[str] | None = None, *, engine: Any = None, accepted: Sequence[str] | None = None,
         fetch: Fetch | None = None, out: Any = None, now: Callable[[], datetime] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.d1_edgar_headers", description=__doc__.split("\n")[0])
    p.add_argument("--from", dest="lo", type=date.fromisoformat, required=True)
    p.add_argument("--to", dest="hi", type=date.fromisoformat, required=True)
    p.add_argument("--sec", action="store_true", help="fetch from SEC a page whose kept bytes are missing or wrong")
    p.add_argument("--sec-interval", type=float, default=SEC_INTERVAL_S,
                   help=f"seconds between SEC requests (default {SEC_INTERVAL_S}, at least {MIN_SEC_INTERVAL_S})")
    p.add_argument("--run-dir", type=Path, default=None, help="the forward-D1 run-record root (GRID_D1_RUN_DIR)")
    a = p.parse_args(list(argv) if argv is not None else None)
    if not a.sec_interval >= MIN_SEC_INTERVAL_S:  # NaN too
        p.error(f"--sec-interval must be at least {MIN_SEC_INTERVAL_S} seconds")
    out = out or sys.stdout
    if a.hi <= a.lo:
        p.error("--to must be after --from")
    from ingestion.d1_forward import qualified_versions as QV

    accepted = list(accepted) if accepted is not None else list(QV.producer_versions(QV.load()))
    root = a.run_dir or ST.run_dir()
    engine = engine or DE.read_engine()
    line: dict[str, Any] = {"kind": "edgar_headers", "record_version": RECORD_VERSION}
    sec = a.sec
    if sec:
        why = venue_open(root, (now or (lambda: datetime.now(UTC)))())
        if why is not None:  # no SEC page beside a venue load: SEC's limit is shared by every caller
            line["sec"] = {"status": SKIPPED_VENUE, "why": why}
            sec = False
    if sec and fetch is None:
        fetch = EAB.make_http_fetch(interval_s=a.sec_interval)
    run_id = f"headers-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    rc = 0
    try:
        line["run"] = run(engine, root, DE._midnight(a.lo), DE._midnight(a.hi), run_id=run_id, accepted=accepted,
                          fetch=fetch if sec else None)
    except (HeaderRecordError, ST.D1StoreError, EAB.Blocked) as exc:
        line["error"] = f"{type(exc).__name__}: {exc}"
        rc = 1
    except (KeyError, ValueError) as exc:  # a last line the run log cannot even resume from
        line["error"] = f"the header record does not verify: unreadable ({type(exc).__name__}: {exc})"
        rc = 1
    line["summary"] = summary(root)
    out.write(json.dumps(line, sort_keys=True, default=str) + "\n")
    return rc


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
