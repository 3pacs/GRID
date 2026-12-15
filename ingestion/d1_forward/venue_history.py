"""Forward D1, producer 4: the venue-history load (GRID #1129; ``docs/research/d1-forward-producers-v0.md`` §7).

A one-time load of each universe company's older listing filings into ``d1_edgar_filings``. Without it the forward
venue rule (``analysis/d1_listing_venue.py``, read by the universe run) sees only filings the collector stored since
it started, so the burn-in's events read ``VENUE_UNKNOWN`` (note 3 of the #1700 review).

**A producer of its own: ``d1-venue-history-v1``.** The code that chooses *which* filings to store is new and decides
venue readings: a missed Form 25 reads as still listed. So its rows carry its own version, never the collector's,
and they read ``UNPROVEN`` (the reader's R1 guard) until a reviewer qualifies this version under §10.7 and it is
added to the qualified-versions record. The collector v1 and its qualification are untouched.

**Each row is the collector's row.** Every filing is fetched, parsed and read by the qualified collector's own code,
unchanged: ``edgar_collector.collect`` → ``fetch_filing`` → ``venue_reading``, under the same venue
``RULE_VERSION``, so its readings are never read as BREAK. Only the choice of filings and the version label differ.

**Which companies.** Every included company (``Company.included``) of one stored company list, named on the command
line (``--company-list``), read through the reader as the price capture's ``d1-price-capture-v1`` row and required
to be ``VISIBLE``. The run record names that row (session, row id, body hash, version, run). Each company's ticker
is linked to every CIK of every entity that ever held it (``security_master`` and ``security_identifiers`` through
the service's read-only connection, folded as ``normalize_ticker`` folds). Linking too many CIKs costs requests
only; linking too few leaves a venue unknown.

**Which filings,** from each CIK's EDGAR submissions history (every page), accepted before 00:00 New York time of
``--until`` (set it to the collector's first session: later filings are the collector's):
- every listing or registration filing: ``LV.REG_FORMS``, ``LV.REM_FORMS`` and ``LV.BREAK_FORMS``, amendments
  included;
- the covers the rule reads: ``LV.cover_candidates`` over the same history, with the filing date taken from the
  acceptance instant as ``d1_forward_universe.venue_evidence`` takes it. That is each stretch's first 8-K (from
  ``LV.COVER_FROM``) and first 10-K or 10-KT (from ``LV.ANNUAL_FROM``). The selection is prefix-stable, so the rows
  stored before ``--until`` plus the collector's later rows give the same covers as the whole history.

**Idempotent.** An accession already stored, by any version, is never fetched or stored again (``already_stored``
lines), so no key gets a second version and reads as revised. A second run stores nothing new. A filing that
fails is recorded, its CIK is reported incomplete, and the run ends ``PARTIAL``; a later run tries it again.

**Polite, free EDGAR access**: the repository's SEC identity and fetcher (``edgar_acceptance_backfill``), at half
the SEC's rate, stopping on HTTP 403 (the run ends ``BLOCKED``). About one submissions request per CIK (plus older
pages), then one or two per filing stored.

``--dry-run`` reads the company list, the links and the submissions, and records what it would store. It writes
nothing to the database (no sweep, no row, no receipt) and fetches no filing.

Writes only as ``grid_d1_writer``. Reads no price and no outcome. Installs nothing; running it is an owner approval.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import uuid
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any

from sqlalchemy import text

from analysis import d1_listing_venue as LV
from ingestion import edgar_acceptance_backfill as EAB
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from intelligence.people_events_pipeline.rules import normalize_ticker

PRODUCER = "venue_history"
PRODUCER_VERSION = "d1-venue-history-v1"
STORE = EC.STORE
ET = EC.ET

#: Every file whose code decides what this producer stores (R3 of the §10.7 qualification on #1129).
CODE = ("ingestion/d1_forward/venue_history.py", "ingestion/d1_forward/edgar_collector.py",
        "ingestion/d1_forward/store.py", "ingestion/d1_forward/reader.py", "ingestion/d1_forward/price_capture.py",
        "ingestion/edgar_acceptance_backfill.py", "analysis/d1_listing_venue.py", "analysis/d1_visibility.py",
        "analysis/d1_forward_rules.py", "analysis/smallcap_universe.py",
        "intelligence/people_events_pipeline/rules.py")

#: The listing and registration forms: every one is stored.
LISTING_FORMS = frozenset((*LV.REG_FORMS, *LV.REM_FORMS, *LV.BREAK_FORMS))
#: The company list is trusted only as the qualified price capture wrote it.
COMPANY_LIST_WRITER = PC.PRODUCER_VERSION
SUBMISSIONS_URL = EAB.SUBMISSIONS_URL

# --- the links (service read-only role) ------------------------------------------------------------------------
_TICKER_HOLDERS = text("SELECT DISTINCT entity_id, id_value FROM security_identifiers WHERE id_scheme = 'ticker' AND "
                       "upper(regexp_replace(id_value, '[.\\-/[:space:]]', '', 'g')) = ANY (CAST(:t AS text[]))")
_SM_CIKS = text("SELECT entity_id, cik FROM security_master WHERE entity_id = ANY (CAST(:ids AS text[])) "
                "AND cik IS NOT NULL")
_SI_CIKS = text("SELECT entity_id, id_value FROM security_identifiers WHERE id_scheme = 'cik' "
                "AND entity_id = ANY (CAST(:ids AS text[]))")
LINK_QUERY = "\n".join(str(q) for q in (_TICKER_HOLDERS, _SM_CIKS, _SI_CIKS))


class RunError(RuntimeError):
    """A run refused before it began (its inputs are not what the load needs)."""


def code_identity() -> dict:
    """``store.code_identity`` of :data:`CODE`, with ``dirty`` as the universe run records it: whether git reports
    any of those files changed from the recorded revision (None when git cannot say)."""
    out = ST.code_identity(CODE)
    root = Path(ST.__file__).resolve().parents[2]
    try:
        res = subprocess.run(["git", "-C", str(root), "status", "--porcelain", "--untracked-files=all", "--",
                              *CODE], capture_output=True, text=True, timeout=10, check=False)
        out["dirty"] = bool(res.stdout.strip()) if res.returncode == 0 and out.get("revision") else None
    except (OSError, subprocess.SubprocessError):
        out["dirty"] = None
    return out


def cik10(v: Any) -> str | None:
    s = str(v).strip()
    return s.zfill(10) if s.isdigit() and 0 < len(s) <= 10 and int(s) > 0 else None


# ------------------------------------------------------------------------------------------------ companies


def company_list(engine: Any, session: date, at: datetime) -> tuple[RD.Read, list[Any]]:
    """The stored company list of ``session`` as the reader replays it at ``at`` (only the price capture's
    qualified version is trusted), and its companies. Refuses unless it reads as exactly one version."""
    rd = RD.read_snapshot(engine, PC.COMPANY_LIST, session, at, [COMPANY_LIST_WRITER])
    if rd.one is None:
        raise RunError(f"the company list of {session} reads {rd.status}{' ' + rd.reason if rd.reason else ''}, "
                       "not one visible version")
    return rd, PC.companies(RD.snapshot_records(rd.one))


def company_ciks(conn: Any, companies: Sequence[Any]) -> dict[str, list[str]]:
    """perma → every CIK of every entity that ever held the company's folded ticker. ``conn`` must be in a
    read-only transaction."""
    want = {c.perma: normalize_ticker(c.ticker) for c in companies}
    folded = sorted({t for t in want.values() if t})
    holders: dict[str, set[str]] = {}
    if folded:
        for eid, value in conn.execute(_TICKER_HOLDERS, {"t": folded}):
            t = normalize_ticker(value)
            if t:
                holders.setdefault(t, set()).add(eid)
    entities = sorted({e for s in holders.values() for e in s})
    ciks: dict[str, set[str]] = {}
    if entities:
        for eid, cik in conn.execute(_SM_CIKS, {"ids": entities}):
            if cik10(cik):
                ciks.setdefault(eid, set()).add(cik10(cik))
        for eid, value in conn.execute(_SI_CIKS, {"ids": entities}):
            if cik10(value):
                ciks.setdefault(eid, set()).add(cik10(value))
    return {p: sorted({k for e in holders.get(t or "", ()) for k in ciks.get(e, ())}) for p, t in want.items()}


# ------------------------------------------------------------------------------------------------ filings


def _accepted(s: Any) -> datetime:
    """acceptanceDateTime as the SEC serves it ('2024-01-30T16:05:23.000Z', UTC). Refuses anything else."""
    if not (isinstance(s, str) and s.endswith("Z") and len(s) >= 19):
        raise ValueError(f"not a UTC instant: {s!r}")
    return datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)


def _block(block: Mapping) -> list[dict]:
    keys = ("accessionNumber", "form", "acceptanceDateTime")
    cols = [block.get(k) for k in keys]
    if cols[0] is None:
        return []
    n = len(cols[0])
    if any(c is None or len(c) != n for c in cols):
        raise ValueError("a submissions block column is missing or ragged")
    return [{"accession": a, "form": f, "accepted": _accepted(t)} for a, f, t in zip(*cols)]


def submissions(fetch: EC.Fetch, cik: str) -> list[dict]:
    """Every filing of ``cik``'s EDGAR submissions history (the recent block and every older page): accession,
    form and acceptance instant."""
    top = json.loads(fetch(SUBMISSIONS_URL.format(name=f"CIK{cik}.json")))
    filings = top.get("filings") or {}
    out = _block(filings.get("recent") or {})
    for page in filings.get("files") or []:
        out += _block(json.loads(fetch(SUBMISSIONS_URL.format(name=page["name"]))))
    return out


def until_instant(until: date) -> datetime:
    return datetime.combine(until, time(0), ET).astimezone(UTC)


def select(filings: Iterable[Mapping], until: date) -> list[dict]:
    """The filings the venue rule reads (module docstring), accepted before ``until``: every listing or
    registration filing, and ``LV.cover_candidates`` over the same history. Each once, in acceptance order."""
    cut = until_instant(until)
    rows = {}
    for f in filings:
        if f["accepted"] < cut and f.get("accession"):
            rows.setdefault(f["accession"], f)
    plan = [{"form": f["form"], "accepted": f["accepted"], "accession": a,
             "filing_date": f["accepted"].astimezone(ET).date().isoformat()} for a, f in rows.items()]
    covers = {c["accession"] for c in LV.cover_candidates(plan)}
    keep = [f for a, f in rows.items() if f["form"] in LISTING_FORMS or a in covers]
    return sorted(keep, key=lambda f: (f["accepted"], f["accession"]))


# ------------------------------------------------------------------------------------------------ a run


def _iso(t: datetime | None) -> str | None:
    return None if t is None else ST._iso(t)


def _run_id(mode: str) -> str:
    return f"{PRODUCER}-{mode}-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"


def load(engine: Any, read: Any, fetch: EC.Fetch, root: Path, *, company_list_session: date, until: date,
         dry_run: bool = False, keep_raw: bool = True, limit: int | None = None, run_id: str | None = None) -> dict:
    """The one-time load (module docstring). Returns the ``run_end``: ``OK``, ``PARTIAL`` (a filing or a
    submissions history failed), ``BLOCKED`` (HTTP 403) or ``FAILED``."""
    mode = "dry-run" if dry_run else "load"
    run_id = run_id or _run_id(mode)
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        started = ST.db_now(engine)
        log.write("run_start", mode=mode, started_db=_iso(started), company_list=company_list_session.isoformat(),
                  until=until.isoformat(), until_utc=_iso(until_instant(until)), limit=limit, code=code_identity())
        counts: dict[str, Any] = {}
        incomplete: set[str] = set()

        def end(status: str) -> dict:
            return log.write("run_end", mode=mode, started_db=_iso(started), ended_db=_iso(ST.db_now(engine)),
                             status=status, incomplete_ciks=sorted(incomplete), **counts)

        try:
            if until > started.astimezone(ET).date():
                raise RunError(f"--until {until} is after the database's date: later filings are the collector's")
            if not dry_run:
                for r in ST.sweep(engine, STORE, producer_version=PRODUCER_VERSION, run_id=run_id):
                    log.write("receipt", sweep=True, **r.record())
            rd, companies = company_list(engine, company_list_session, started)
            one = rd.one
            log.write("company_list", session=company_list_session.isoformat(), row_id=one["row_id"],
                      body_sha256=one["body_sha256"], producer_version=one["producer_version"],
                      snapshot_run_id=one["run_id"], companies=len(companies))
            chosen = sorted((c for c in companies if c.included), key=lambda c: c.perma)[:limit]
            with read.connect() as conn:
                conn.execute(text("SET TRANSACTION READ ONLY"))
                links = company_ciks(conn, chosen)
                conn.rollback()
            for c in chosen:
                log.write("company", perma=c.perma, ticker=c.ticker, ciks=links[c.perma])
            ciks = sorted({k for v in links.values() for k in v})
            counts.update(included=len(chosen), linked=sum(bool(v) for v in links.values()), ciks=len(ciks),
                          link_query_sha256=hashlib.sha256(LINK_QUERY.encode()).hexdigest())
            todo: dict[str, str] = {}
            selected = 0
            for cik in ciks:
                try:
                    picked = select(submissions(fetch, cik), until)
                except EAB.Blocked:
                    raise
                except (EAB.BackfillError, FileNotFoundError, ValueError, KeyError, TypeError) as exc:
                    log.write("failure", stage="submissions", cik=cik, error=type(exc).__name__,
                              reason=ST._short(exc))
                    incomplete.add(cik)
                    continue
                selected += len(picked)
                log.write("selected", cik=cik, filings=[{"accession": f["accession"], "form": f["form"],
                                                         "accepted": _iso(f["accepted"])} for f in picked])
                for f in picked:
                    todo.setdefault(f["accession"], cik)
            known = set()
            accs = sorted(todo)
            for i in range(0, len(accs), 500):
                known |= EC.known_accessions(engine, accs[i:i + 500])
            for a in sorted(known):
                log.write("already_stored", accession=a, cik=todo[a])
            new = [(a, todo[a], None) for a in accs if a not in known]
            counts.update(submissions_failed=len(incomplete), selected=selected, distinct=len(accs),
                          already_stored=len(known), to_store=len(new))
            if dry_run:
                for a, cik, _ in new:
                    log.write("would_store", accession=a, cik=cik)
                return end("OK" if not incomplete else "PARTIAL")
            stored, failed = EC.collect(engine, fetch, log, new, raw_dir=Path(root) / PRODUCER if keep_raw else None)
            incomplete |= {todo[a] for a, _ in failed}
            counts.update(stored_new=sum(s.new for s in stored), failed=len(failed))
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
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.venue_history", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("load", help="the one-time load (an owner approval); --dry-run writes nothing")
    p.add_argument("--company-list", required=True, type=date.fromisoformat,
                   help="the session of the stored company list whose included companies are loaded")
    p.add_argument("--until", required=True, type=date.fromisoformat,
                   help="load filings accepted before 00:00 New York time of this day (the collector's first session)")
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
               dry_run=args.dry_run, keep_raw=not args.no_raw, limit=args.limit)
    print(json.dumps({k: end.get(k) for k in ("run_id", "status", "mode", "to_store", "stored_new",
                                              "already_stored", "incomplete_ciks")}, sort_keys=True))
    return 0 if end["status"] == "OK" else 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
