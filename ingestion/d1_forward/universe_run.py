"""Forward D1 universe-and-identity run (GRID #1129; readiness plan §5 step 5; contract §10.9 rules 3, 4, 5, 9).

Review notes: ``docs/research/d1-forward-producers-v0.md`` §4. Two steps per session S. Nothing is installed here;
the timer is the operator's plan §6 item 6.

**``snapshot`` (before D, proposed 19:52 New York time, after the closing EDGAR poll).**
- Reads the ``security_master`` and ``security_identifiers`` rows the identity run will read. The CIKs are those
  of every 8-K or 8-K/A stored since the previous session's close less a day. The rows are those CIKs' entities,
  and every entity that ever held a ticker any of them held: the claimants G3's ``Identity.owner_of`` weighs.
- The records are the G3 export's shape (``docs/research/d0-receipts/g3_security_master_export.py``):
  ``{"t": "sm", entity_id, cik, name, is_active, delisted_at, source}`` and ``{"t": "si", entity_id, id_scheme,
  id_value, valid_from, valid_to, is_primary, conflict_flag, source}`` (cik and ticker rows).
- Stores them as the ``security_master|S`` snapshot in ``d1_snapshots`` with a receipt. A session's snapshot is
  taken once, so it has one version. ``security_master`` is read with the service's read-only connection
  (``grid_d1_writer`` cannot read it), in a ``READ ONLY`` transaction. Only the snapshot is written, as
  ``grid_d1_writer``.

**``decide`` (at or after D, proposed 20:01).**
- Refuses before D, because a receipt still to come could carry a ``visible_by`` at or before D.
- Replays at C = D every input of the session's events, with the reviewer-qualified producer versions
  (``--qualified``): the events' own 8-Ks, the ``security_master`` snapshot, the company list, the window and day-0
  bars, and the filers' venue filings.
- Applies ``analysis.d1_forward_universe.decide`` to every 8-K whose day 0 is S, in a D1 family, stored when it
  runs. An 8-K stored later is counted late by the look (rule 3, ruling (a)), from the stores.
- Writes one ``decision`` line per event to the run record, with counts by family, class and kind.

It reads no outcome and no 2019–2025 data. Its bars are the forward capture's, dated 2026 and later.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import subprocess
import sys
import tempfile
import uuid
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from analysis import d1_forward_rules as R
from analysis import d1_forward_universe as FU
from analysis import d1_listing_venue as LV
from analysis import d1_selection as S
from analysis import d1_universe as G3
from analysis import d1_visibility as V
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from intelligence.people_events_pipeline.rules import normalize_ticker

PRODUCER = "universe_run"
PRODUCER_VERSION = "d1-universe-run-v2"
SNAPSHOT_KIND = "security_master"
ET = S.ET
#: Every file whose code decides this producer's output (R3 of the §10.7 qualification on #1129): a qualified
#: version names these files' hashes.
CODE = ("ingestion/d1_forward/universe_run.py", "ingestion/d1_forward/reader.py", "ingestion/d1_forward/store.py",
        "analysis/d1_forward_universe.py", "analysis/d1_forward_rules.py", "analysis/d1_universe.py",
        "analysis/d1_listing_venue.py", "analysis/d1_visibility.py", "ingestion/d1_forward/price_capture.py",
        "analysis/d1_selection.py", "analysis/smallcap_universe.py", "intelligence/people_events_pipeline/rules.py")
#: The failure stage of a stored version whose body or record does not parse (it gates as unknown availability).
UNREADABLE = "unreadable"
#: The forms the venue rule reads: listing and registration filings, 8-K covers and annual-report covers.
VENUE_FORMS = (*LV.COVER_FORMS, *LV.REG_FORMS, *LV.REM_FORMS, *LV.BREAK_FORMS, *LV.ANNUAL_FORMS)

# --- the snapshot's reads (service read-only role) ------------------------------------------------------------
_SM_BY_CIK = text("SELECT entity_id, cik, name, is_active, delisted_at, source FROM security_master "
                  "WHERE cik = ANY (CAST(:ciks AS integer[]))")
_SI_BY_ENTITY = text("SELECT entity_id, id_scheme, id_value, valid_from, valid_to, is_primary, conflict_flag, source "
                     "FROM security_identifiers WHERE entity_id = ANY (CAST(:ids AS text[])) "
                     "AND id_scheme IN ('cik', 'ticker')")
# The same fold as normalize_ticker (upper case, class separators and spaces removed), so every holder of a folded
# ticker is found; normalize_ticker then decides in Python.
_SI_BY_TICKER = text("SELECT DISTINCT entity_id FROM security_identifiers WHERE id_scheme = 'ticker' AND "
                     "upper(regexp_replace(id_value, '[.\\-/[:space:]]', '', 'g')) = ANY (CAST(:t AS text[]))")
_SM_BY_ENTITY = text("SELECT entity_id, cik, name, is_active, delisted_at, source FROM security_master "
                     "WHERE entity_id = ANY (CAST(:ids AS text[]))")
SOURCE_QUERY = "\n".join(str(q) for q in (_SM_BY_CIK, _SI_BY_ENTITY, _SI_BY_TICKER, _SM_BY_ENTITY))

# --- the writer's reads of the stores --------------------------------------------------------------------------
_FILER_CIKS = text("SELECT DISTINCT u.c FROM ONLY d1_edgar_filings f CROSS JOIN LATERAL unnest(f.filer_ciks) AS u(c) "
                   "WHERE f.form IN ('8-K', '8-K/A') AND f.acceptance_utc >= :lo AND f.acceptance_utc < :hi")
_EVENT_ACCESSIONS = text("SELECT DISTINCT accession FROM ONLY d1_edgar_filings WHERE form = '8-K' "
                         "AND acceptance_utc >= :lo AND acceptance_utc < :hi")
_VENUE_ACCESSIONS = text("SELECT DISTINCT accession FROM ONLY d1_edgar_filings "
                         "WHERE filer_ciks && CAST(:ciks AS text[]) AND form = ANY (CAST(:forms AS text[])) "
                         "AND acceptance_utc < :hi")
_LIST_SESSIONS = text("SELECT DISTINCT session_date FROM ONLY d1_snapshots WHERE kind = 'company_list' "
                      "AND session_date <= :s ORDER BY session_date DESC LIMIT :n")
#: How many earlier company lists ``decide`` looks back through for one stored by D.
LIST_LOOKBACK = 10
#: The reasons under which an event matched no price file or a short one: the decision line then carries the
#: matching permanent ids' bar states (review note 1 of #1700).
_PRICE_REASONS = ("NO_PRICE_FILE_AT_A", "INSUFFICIENT_HISTORY")


class RunError(RuntimeError):
    """The run may not proceed: a decision before D, an unknown session."""


def deadline(session: date) -> datetime:
    return datetime.combine(session, S.DEADLINE_ET, tzinfo=ET).astimezone(UTC)


def _close(day: date, cal: S.Calendar) -> datetime:
    return datetime.combine(day, cal.close_time(day), tzinfo=ET).astimezone(UTC)


def _prev_session(day: date, cal: S.Calendar) -> date:
    return S._sessions_ending(day, 2, cal)[0]


def acceptance_bounds(session: date, cal: S.Calendar) -> tuple[datetime, datetime]:
    """A range of acceptance instants that holds every 8-K whose day 0 is ``session`` (day 0 is then decided per
    filing by ``d1_selection.day0_for``)."""
    return _close(_prev_session(session, cal), cal) - timedelta(days=1), _close(session, cal)


def _iso(t: datetime | None) -> str | None:
    return None if t is None else ST._iso(t)


def code_identity() -> dict:
    """``store.code_identity`` of :data:`CODE`, with ``dirty``: whether git reports any of those files changed
    from the recorded revision (R3). None when git cannot say. A run with ``dirty: true`` ran code its revision
    does not name, so its record cannot rest on that revision's qualification; the file hashes still name it."""
    out = ST.code_identity(CODE)
    root = Path(ST.__file__).resolve().parents[2]
    try:
        res = subprocess.run(["git", "-C", str(root), "status", "--porcelain", "--untracked-files=all", "--",
                              *CODE], capture_output=True, text=True, timeout=10, check=False)
        out["dirty"] = bool(res.stdout.strip()) if res.returncode == 0 and out.get("revision") else None
    except (OSError, subprocess.SubprocessError):
        out["dirty"] = None
    return out


def _run_id(mode: str) -> str:
    return f"{PRODUCER}-{mode}-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"


def read_engine(settings: Any = None) -> Any:
    """The service's own connection (``DB_*``), used read-only for ``security_master``."""
    if settings is None:
        from config import settings as _settings

        settings = _settings
    return create_engine(URL.create("postgresql", username=settings.DB_USER, password=settings.DB_PASSWORD,
                                    host=settings.DB_HOST, port=int(settings.DB_PORT), database=settings.DB_NAME),
                         pool_pre_ping=True, pool_size=1, max_overflow=0)


# ------------------------------------------------------------------------------------------------ snapshot


def _day_text(v: Any) -> Any:
    return v.isoformat() if isinstance(v, date) else v


def identity_records(conn: Any, ciks: Iterable[int]) -> list[dict]:
    """The ``security_master`` rows the identity run reads for ``ciks`` (module docstring), in the G3 export's
    record shape. ``conn`` must be in a read-only transaction."""
    ciks = sorted({int(c) for c in ciks})
    if not ciks:
        return []
    first = [dict(r) for r in conn.execute(_SM_BY_CIK, {"ciks": ciks}).mappings()]
    e1 = sorted({r["entity_id"] for r in first})
    own = [dict(r) for r in conn.execute(_SI_BY_ENTITY, {"ids": e1}).mappings()] if e1 else []
    folded = sorted({t for r in own if r["id_scheme"] == "ticker" for t in [normalize_ticker(r["id_value"])] if t})
    e2 = sorted({r[0] for r in conn.execute(_SI_BY_TICKER, {"t": folded})}) if folded else []
    entities = sorted(set(e1) | set(e2))
    sm = [dict(r) for r in conn.execute(_SM_BY_ENTITY, {"ids": entities}).mappings()] if entities else []
    si = [dict(r) for r in conn.execute(_SI_BY_ENTITY, {"ids": entities}).mappings()] if entities else []
    out = [{"t": "sm", **{k: _day_text(v) for k, v in r.items()}} for r in sm]
    out += [{"t": "si", **{k: _day_text(v) for k, v in r.items()}} for r in si]
    return out


def snapshot(engine: Any, read: Any, root: Path, session: date, *, run_id: str | None = None,
             cal: S.Calendar | None = None) -> dict:
    """Take session ``session``'s ``security_master`` snapshot (module docstring). Returns its ``run_end``."""
    cal = cal or S.RegularCalendar()
    if not cal.is_open(session):
        raise RunError(f"{session} is not a regular session")
    run_id = run_id or _run_id("snapshot")
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        started = ST.db_now(engine)
        log.write("run_start", mode="snapshot", started_db=_iso(started), session=session.isoformat(),
                  code=code_identity())
        fields: dict[str, Any] = {}
        try:
            for r in ST.sweep(engine, "d1_snapshots", producer_version=PRODUCER_VERSION, run_id=run_id):
                log.write("receipt", sweep=True, **r.record())
            have = RD.read_snapshot(engine, SNAPSHOT_KIND, session, started, ())
            if have.status != RD.MISSING:
                log.write("snapshot", session=session.isoformat(), source="stored")
                fields = {"stored_new": 0}
            else:
                lo, hi = acceptance_bounds(session, cal)
                with engine.connect() as conn:
                    ciks = [int(r[0]) for r in conn.execute(_FILER_CIKS, {"lo": lo, "hi": hi})]
                with read.connect() as conn:
                    conn.execute(text("SET TRANSACTION READ ONLY"))
                    records = identity_records(conn, ciks)
                    conn.rollback()
                body = V.snapshot_body(records)
                retrieved = ST.db_now(engine)
                row = {"kind": SNAPSHOT_KIND, "session_date": session,
                       "source_query_sha256": hashlib.sha256(SOURCE_QUERY.encode()).hexdigest(),
                       "body": gzip.compress(body, mtime=0), "body_sha256": hashlib.sha256(body).hexdigest(),
                       "n_records": len(json.loads(body)), "retrieved_at": retrieved}
                stored = ST.store_and_receipt(engine, "d1_snapshots", [row], log)
                fields = {"ciks": len(ciks), "n_records": row["n_records"], "stored_new": sum(s.new for s in stored)}
        except Exception as exc:  # noqa: BLE001 - recorded
            log.write("failure", stage="snapshot", error=type(exc).__name__, reason=ST._short(exc))
            return _end(engine, log, "snapshot", started, session, "FAILED")
        return _end(engine, log, "snapshot", started, session, "OK", **fields)


def _end(engine: Any, log: ST.RunLog, mode: str, started: datetime, session: date, status: str, **fields: Any) -> dict:
    ended = ST.db_now(engine)
    return log.write("run_end", mode=mode, started_db=_iso(started), ended_db=_iso(ended), status=status,
                     session=session.isoformat(), before_deadline=ended <= deadline(session), **fields)


# ------------------------------------------------------------------------------------------------ decide


def _identity(records: Sequence[Mapping]) -> G3.Identity | None:
    """G3's ``Identity`` over the snapshot's records (it reads a JSON-lines file, which is written here)."""
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "identifiers.jsonl"
        path.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in records), encoding="utf-8")
        try:
            return G3.Identity(path)
        except G3.UniverseBuildError:
            return None


def _event(acc: str, read: RD.Read, cal: S.Calendar) -> tuple[FU.Event, date] | None:
    """The event an accession makes, and its day 0, or None when it is in no D1 family. An 8-K not proven by D is
    still an event of its family (rule 3): its first stored version gives the family and day 0, and ruling (a)
    gives its class."""
    row = read.one or (read.stored[0] if read.stored else None)
    if row is None:
        return None
    vis = V.Visibility(read.status, tuple(r["row_id"] for r in read.rows))
    fam = G3.family_of(row["items"])
    if fam is None or row["form"] != "8-K":
        return None
    gate = R.filing_gate(vis)
    ciks = tuple(sorted({int(c) for c in row["filer_ciks"]}))
    e = FU.Event(acc, ciks, row["acceptance_utc"].astimezone(UTC), fam, dict(row["filer_sic"]), gate)
    return e, S.day0_for(e.acceptance, cal)


def decision_log(root: Path, session: date) -> str | None:
    """The run whose decisions are session ``session``'s decision log: its first ``decide`` run that ended
    ``OK`` (review note 4 of #1700). A later run (``--rerun``) replays the same inputs at the same C = D and is
    recorded, but it is not the log the selection reads."""
    for r in ST.read_records(root, PRODUCER, ["run_end"]):
        if r.get("mode") == "decide" and r.get("session") == session.isoformat() and r.get("status") == "OK":
            return r["run_id"]
    return None


def decide(engine: Any, root: Path, session: date, *, qualified: Sequence[str], run_id: str | None = None,
           rerun: bool = False, cal: S.Calendar | None = None) -> dict:
    """Class every event whose day 0 is ``session`` at its D (module docstring). Returns the ``run_end``. A
    session's decision log is its first ``decide`` run that ends ``OK``; another needs ``rerun``."""
    cal = cal or S.RegularCalendar()
    if not cal.is_open(session):
        raise RunError(f"{session} is not a regular session")
    d = deadline(session)
    now = ST.db_now(engine)
    if now < d:
        raise RunError(f"decide reads at D ({_iso(d)}); the database clock is {_iso(now)}")
    if not qualified:
        raise RunError("decide needs the reviewer-qualified producer versions (--qualified)")
    first = decision_log(root, session)
    if first is not None and not rerun:
        raise RunError(f"session {session} already has its decision log, run {first}; --rerun records another")
    run_id = run_id or _run_id("decide")
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        log.write("run_start", mode="decide", started_db=_iso(now), session=session.isoformat(), cutoff=_iso(d),
                  qualified=sorted(qualified), rerun_of=first, code=code_identity())
        try:
            decisions = _decide(engine, log, session, d, qualified, cal)
        except Exception as exc:  # noqa: BLE001 - recorded
            log.write("failure", stage="decide", error=type(exc).__name__, reason=ST._short(exc))
            return _end(engine, log, "decide", now, session, "FAILED")
        counts = Counter((x.family, x.cls, x.kind or "") for x in decisions)
        return _end(engine, log, "decide", now, session, "OK", events=len(decisions), decision_log=first is None,
                    counts={f"{f}/{c}" + (f"/{k}" if k else ""): n for (f, c, k), n in sorted(counts.items())})


def _decide(engine: Any, log: ST.RunLog, session: date, d: datetime, qualified: Sequence[str],
            cal: S.Calendar) -> list[FU.Decision]:
    lo, hi = acceptance_bounds(session, cal)
    with engine.connect() as conn:
        accs = sorted(r[0] for r in conn.execute(_EVENT_ACCESSIONS, {"lo": lo, "hi": hi}))
    reads = RD.read_filings(engine, accs, d, qualified)
    events: list[FU.Event] = []
    for a in accs:
        try:
            got = _event(a, reads[a], cal)
        except Exception as exc:  # noqa: BLE001 - a stored row that does not parse: recorded, never a session failure
            log.write("failure", stage=UNREADABLE, accession=a, error=type(exc).__name__, reason=ST._short(exc))
            continue
        if got is not None and got[1] == session:
            events.append(got[0])
    log.write("events", session=session.isoformat(), accessions=len(accs), events=len(events))
    if not events:
        return []
    # the identity inputs
    sm = RD.read_snapshot(engine, SNAPSHOT_KIND, session, d, qualified)
    list_day, cl = company_list_at(engine, session, d, qualified)
    gate = next((x.exclusion for x in (sm, cl) if x.exclusion is not None), None)
    log.write("inputs", security_master=sm.status, company_list=cl.status,
              company_list_session=None if list_day is None else list_day.isoformat())
    ident, listed = None, None
    try:  # a version whose body parses as no records of its kind gates the session as unknown (never raises)
        ident = _identity(RD.snapshot_records(sm.one)) if sm.one is not None else None
        listed = PC.companies(RD.snapshot_records(cl.one)) if cl.one is not None else None
    except Exception as exc:  # noqa: BLE001 - recorded
        log.write("failure", stage=UNREADABLE, input="snapshot", error=type(exc).__name__, reason=ST._short(exc))
        ident, listed = None, None
        gate = gate or S.EXCLUDED_UNKNOWN_AVAILABILITY
    files: list[G3.PriceFile] = []
    bars: dict[str, dict[date, FU.Bar | str]] = {}
    companies: list[Any] = []
    if ident is not None and listed is not None:
        held = {r.ticker for c in {c for e in events for c in e.ciks} for r in
                ident.tickers.get(ident.entity_of_cik.get(c, ""), [])}
        companies = [c for c in listed if c.included
                     and normalize_ticker(c.ticker) in held]
        earliest = min(S._sessions_ending(S.prev_close_date(e.acceptance, cal), S.VOL_CLOSES + 5, cal)[0]
                       for e in events)
        days = PC.sessions_between(earliest, session, cal)
        got = RD.read_bars(engine, [c.perma for c in companies], earliest, session, days, d, qualified)
        for c in companies:
            per: dict[date, FU.Bar | str] = {}
            for day, rd in got.get(c.perma, {}).items():
                one = rd.one
                per[day] = (FU.Bar(one["close"], one["volume"], one["div_cash"], one["split_factor"]) if one
                            else (rd.exclusion or RD.MISSING))
            bars[c.perma] = per
            have = sorted(day for day, b in per.items() if isinstance(b, FU.Bar))
            if have:
                files.append(G3.PriceFile(c.perma, normalize_ticker(c.ticker) or "", have[0].isoformat(),
                                          have[-1].isoformat(), Path(c.perma)))
    # the venue filings of every filer, available by D
    ciks10 = sorted({f"{c:010d}" for e in events for c in e.ciks})
    with engine.connect() as conn:
        vaccs = sorted(r[0] for r in conn.execute(_VENUE_ACCESSIONS, {"ciks": ciks10, "forms": list(VENUE_FORMS),
                                                                       "hi": hi}))
    venue_rows: dict[int, list[Mapping]] = defaultdict(list)
    for rd in RD.read_filings(engine, vaccs, d, qualified).values():
        if rd.one is not None:
            for c in rd.one["filer_ciks"]:
                if c in ciks10:
                    venue_rows[int(c)].append(rd.one)
    venue = {c: FU.venue_evidence(rows) for c, rows in venue_rows.items()}
    inp = FU.Inputs(ident, files, bars, venue, gate)
    out = []
    for e in sorted(events, key=lambda e: e.accession):
        x = FU.decide(e, inp, cal)
        extra = {}
        if x.reason in _PRICE_REASONS and ident is not None:
            extra["price_states"] = price_states(e, ident, companies, bars)
        log.write("decision", **x.record(), **extra)
        out.append(x)
    return out


def company_list_at(engine: Any, session: date, d: datetime, qualified: Sequence[str]) -> tuple[date | None, RD.Read]:
    """The company list the run reads: the latest one on or before ``session`` that existed at D (review note 2 of
    #1700). A list stored only after D (``NOT_VISIBLE`` at D) did not exist at D, so the one before it stands. Any
    other state (unproven, revised, inconsistent) is the list's state, and gates the session's events."""
    with engine.connect() as conn:
        days = [r[0] for r in conn.execute(_LIST_SESSIONS, {"s": session, "n": LIST_LOOKBACK})]
    for day in days:
        rd = RD.read_snapshot(engine, PC.COMPANY_LIST, day, d, qualified)
        if rd.status != V.NOT_VISIBLE:
            return day, rd
    return None, RD.Read("company_list", RD.MISSING)


def price_states(e: FU.Event, ident: G3.Identity, companies: Sequence[Any],
                 bars: Mapping[str, Mapping[date, Any]]) -> dict[str, dict[str, int]]:
    """For an event with no price file or a short one: each matching permanent id's bars in the window that were
    not available at D, counted by state. A capture outage then shows as late, unknown or revised in the burn-in
    counts, not only as (a) or missing (review note 1 of #1700)."""
    held = {r.ticker for c in e.ciks for r in ident.tickers.get(ident.entity_of_cik.get(c, ""), [])}
    out: dict[str, dict[str, int]] = {}
    for c in companies:
        if normalize_ticker(c.ticker) in held:
            states = Counter(v for v in bars.get(c.perma, {}).values() if isinstance(v, str))
            out[c.perma] = dict(sorted(states.items()))
    return out


def main(argv: Iterable[str] | None = None, *, engine: Any = None, read: Any = None, root: Path | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.universe_run", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("snapshot")
    p.add_argument("--session", required=True, type=date.fromisoformat)
    q = sub.add_parser("decide")
    q.add_argument("--session", required=True, type=date.fromisoformat)
    q.add_argument("--qualified", required=True, help="comma-separated reviewer-qualified producer versions")
    q.add_argument("--rerun", action="store_true", help="record another run for a session that has its log")
    sub.add_parser("verify-records")
    args = ap.parse_args(list(argv) if argv is not None else None)
    root = root or ST.run_dir()
    if args.cmd == "verify-records":
        bad = {str(p): ST.verify_chain(p) for p in sorted((root / PRODUCER).glob("runs-*.jsonl"))}
        bad = {k: v for k, v in bad.items() if v}
        print(json.dumps({"broken": bad}, sort_keys=True))
        return 1 if bad else 0
    engine = engine or ST.writer_engine()
    if args.cmd == "snapshot":
        end = snapshot(engine, read or read_engine(), root, args.session)
    else:
        end = decide(engine, root, args.session, qualified=[v for v in args.qualified.split(",") if v],
                     rerun=args.rerun)
    print(json.dumps({k: end.get(k) for k in ("run_id", "status", "session", "events")}, sort_keys=True))
    return 0 if end["status"] == "OK" else 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
