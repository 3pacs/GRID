"""Evidence envelopes for SEC 8-K events from the forward EDGAR store (GRID #1130, slices 1-2; research only).

This adapter turns the 8-K and 8-K/A rows of ``d1_edgar_filings`` into versions of the common envelope
(``analysis/evidence_envelope.py``). It reads them **only** through the qualified forward reader
(``ingestion.d1_forward.reader.read_filings``), so a version enters an envelope only if the store's strict replay
proves it visible by the read's cutoff C, and only if a qualified producer wrote it. Rows that are visible but do
not make a valid version (a clock out of order, say) fail closed: that event's history is ``ENVELOPE_INVALID``,
with no version and ``EXCLUDED_UNKNOWN_AVAILABILITY``; so does a read the reader returns with rows and an exclusion
other than "revised", which the reader never gives (review note 4 on #1742). That reader is the forward
stores' point-in-time path; these stores are not ``raw_series``, so ``store/pit.py`` and ``store/observations.py``
do not cover them.

It adds no store, no table and no producer, and it changes none of the files the D1 qualified-versions record
names (``docs/research/d1-qualified-versions.json``): it imports them and edits nothing.

**One event per accession**, ``sec-8k:<accession>``. Each stored row of the accession that is visible by C is one
envelope version, oldest stored first; a later row supersedes the earlier one and neither is dropped. Two or more
visible rows are the replay's "revised input" (contract §10.9 rule 3): the history shows every version, and its
``exclusion`` is ``EXCLUDED_REVISED_INPUT``, as the D1 decision reads it. A key the replay does not prove visible
(late, unproven, ambiguous, inconsistent) has a history with no version and the exclusion it gives; its content is
never shown.

**What each version binds**, and from where:

| Envelope field | Source |
|---|---|
| event type | the form, the 8-K Items, and the D1 family by ``analysis.d1_ranking.family_for_items`` |
| issuer ids | ``cik:<ten digits>`` for each filer CIK of the header (CIKs, not tickers: a reused ticker never joins two issuers) |
| security ids | none in the version, basis ``NOT_IN_SOURCE_ROW``: the filing names no security. The security comes as a dated link (below) |
| counterparty ids | none, basis ``NOT_EXTRACTED``: the header names no counterparty |
| source | ``source_url``, ``body_sha256`` (the bytes read), ``row_sha256`` (the claimed content) and the claim span: the header fields the row was read from |
| clock 1, event time | unknown in the version, basis ``NOT_CAPTURED``: collector v1 does not store the 8-K's period of report. It comes later as an ``EVENT_TIME`` link (below) |
| clock 2, first public | ``acceptance_utc``, basis ``EDGAR_ACCEPTANCE``: the SEC-public proxy of contract §2.1, not the first announcement |
| clock 3, retrieved | ``retrieved_at``, on the database clock after the response arrived |
| stored | ``stored_at``, the database-stamped start of the row's transaction |
| relation | an 8-K is ``ORIGINAL``; an 8-K/A is an ``AMENDMENT`` of an event the row does not name (basis ``UNLINKED``). The inferred original comes later as an ``AMENDS`` link (below) |

Clock 4 (durable visibility) is the history's ``status`` at C, beside the versions.

**How the read knew the event existed** (``listing``, review note 1 on #1742). An accession is listed when a row
of it has ``stored_at <= C``. ``stored_at`` is its transaction's start, so a row whose transaction started by C may
have committed after it. Its content is never shown: the replay reads it as not visible. But its accession number
could be. So each history says which: ``RECEIPT_VISIBLE_BY_CUTOFF`` when a receipt of the key has
``visible_by <= C`` (the key was durably in the store by C), else ``STORED_AT_ONLY`` (it may not have been).

**Security links at D** (slice 2). The universe run's ``decide`` writes one ``decision`` line per D1 event to its
run record (``ingestion/d1_forward/universe_run.py``), after replaying at D every input the identity run needs.
:func:`decision_links` reads those lines as of C and makes one :class:`analysis.evidence_envelope.Link` of kind
``SECURITY`` per event:

* the ids are ``tiingo-perma:<id>`` when the identity run linked the filers to one security (basis
  ``IDENTITY_RUN_AT_D``), and none otherwise (basis ``NOT_LINKED_AT_D``, with the decision's reason: no
  security, ambiguous co-registrants, an input not available by D);
* ``known_at`` is the decision run's ``run_end`` on the database clock (``ended_db``), the instant its decision log
  was complete; ``effective`` is the event's day 0;
* the source names the run, its producer version, the decision line's sha256 and the run end's sha256;
* only a session's **decision log** counts: its first ``decide`` run that ended ``OK`` (as
  ``universe_run.decision_log`` says), among runs that ended by C, by a producer version the read accepts. A
  rerun is not the log. Each run-record file is read, and its hash chain checked, only up to its first line
  written after C. A file whose chain does not verify up to there gives no link at all (fails closed), and the run
  line reports it. A break written after C does not change a read at C (review note 4 on #1744).

**What a link's decision carries** (review note 3 on #1744). ``decision`` copies the decision line's family,
class, status, exclusion kind, reason, sector and day 0. Some of these are states the identity run derived at D
from price inputs proven by D: ``OUTSIDE_BELOW_FLOOR`` / ``BELOW_FLOOR`` (the 60-session median dollar volume),
``NOT_ELIGIBLE`` / ``ZERO_DAY0_MOVE`` (the day-0 move), and the input-exclusion kinds. They are inputs at D under
contract §2.1, never outcomes (§2.2): no price after day 0's close enters them. The numbers behind them (the
median dollar volume, per-bar price states) are not carried.

Only F1 and F2 8-Ks get a decision, at their own D. Any other event, or one not yet decided at C, has no link.

**Clock 1 and the amended 8-K** (``analysis/d1_edgar_headers.py``). A header record, read the same way up to C,
gives each 8-K and 8-K/A an ``EVENT_TIME`` link (the header's period of report, read only from the bytes the row's
``body_sha256`` commits to) and each 8-K/A an ``AMENDS`` link (the earlier 8-K of the same filer and period: an
inference, with its basis). :func:`all_links` merges both records; each one that does not verify withholds only its
own links, and the run line names it.

**Command** (read-only; prints JSON lines: one ``run`` line, then one line per event)::

    python -m analysis.d1_event_envelopes --from YYYY-MM-DD --to YYYY-MM-DD [--at ISO-INSTANT] [--run-dir DIR]

``--from``/``--to`` bound the acceptance date in New York, ``--to`` exclusive. ``--at`` is the cutoff C (default:
the database clock). ``--run-dir`` is the forward-D1 run-record root (default: the service's ``GRID_D1_RUN_DIR``;
without one, no link is read and the run line says so). The accepted producer versions are the qualified-versions
record's, which refuses unless every recorded file stands. All SQL is constant text with bound parameters.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine

from analysis import d1_ranking as R
from analysis import d1_selection as S
from analysis import evidence_envelope as E
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST

RULES_VERSION = "d1-8k-envelope-v2"
SOURCE = "sec-8k"
STORE = "d1_edgar_filings"
#: The event forms of the forward collector (``edgar_collector.EVENT_FORMS``; a test keeps them equal).
EVENT_FORMS = ("8-K", "8-K/A")
OTHER = "OTHER"
ET = ZoneInfo("America/New_York")

#: The header fields a row's claimed content is read from (``edgar_collector.parse_header``).
CLAIM_SPAN = {"document": "index-headers", "fields": ["ACCEPTANCE-DATETIME", "FORM-TYPE", "ITEMS", "CIK",
                                                      "STANDARD INDUSTRIAL CLASSIFICATION"]}
BASIS = {
    "issuer": "EDGAR_HEADER_FILER_AND_SUBJECT_COMPANY_CIKS",
    "security": "NOT_IN_SOURCE_ROW",
    "counterparty": "NOT_EXTRACTED",
    "event_time": "NOT_CAPTURED",
    "first_public": "EDGAR_ACCEPTANCE",
    "retrieved": "DB_CLOCK_AFTER_RESPONSE",
    "stored": "DB_TRANSACTION_START",
    "original": "FORM_8K",
    "amendment": "UNLINKED",
}

#: Every 8-K or 8-K/A accession accepted in [lo, hi) with a row stored by the cutoff. A row stored later is not
#: listed, so a read at C never learns that a later filing exists.
_ACCESSIONS = text("SELECT DISTINCT accession FROM ONLY d1_edgar_filings WHERE form = ANY (CAST(:forms AS text[])) "
                   "AND acceptance_utc >= :lo AND acceptance_utc < :hi AND stored_at <= :at ORDER BY accession")
#: The listed keys with a receipt visible by the cutoff: durably in the store by C (review note 1 on #1742).
_RECEIPTED_BY = text("SELECT DISTINCT key FROM ONLY d1_visibility_receipts WHERE store = 'd1_edgar_filings' "
                     "AND key = ANY (CAST(:keys AS text[])) AND visible_by <= :at")
_DB_NOW = text("SELECT pg_catalog.clock_timestamp()")
LISTED_RECEIPT = "RECEIPT_VISIBLE_BY_CUTOFF"
LISTED_STORED_ONLY = "STORED_AT_ONLY"

#: The universe run's producer name (its run-record directory; ``universe_run.PRODUCER``, a test keeps them equal).
UNIVERSE_RUN = "universe_run"
PERMA = "tiingo-perma"
LINK_BASIS = {"linked": "IDENTITY_RUN_AT_D", "unlinked": "NOT_LINKED_AT_D",
              "known_at": "DECISION_LOG_RUN_END_DB_CLOCK", "effective": "EVENT_DAY0_SESSION"}


def event_id(accession: str) -> str:
    return f"{SOURCE}:{accession}"


def content_of(row: Mapping[str, Any]) -> dict:
    """One envelope version's content from one ``d1_edgar_filings`` row (module docstring's table)."""
    form = row["form"]
    if form not in EVENT_FORMS:
        raise E.EnvelopeError(f"{row.get('accession')}: form {form!r} is not an 8-K event form")
    items = None if row["items"] is None else sorted(str(i) for i in row["items"])
    family = R.family_for_items(items) if items is not None else None
    amendment = form == "8-K/A"
    return {
        "event_type": {"kind": "SEC_8K", "form": form, "items": items, "d1_family": family or OTHER},
        "issuer_ids": {"ids": [f"cik:{c}" for c in sorted(row["filer_ciks"])], "basis": BASIS["issuer"]},
        "security_ids": {"ids": [], "basis": BASIS["security"]},
        "counterparty_ids": {"ids": [], "basis": BASIS["counterparty"]},
        "source": {"url": row["source_url"], "body_sha256": row["body_sha256"],
                   "content_sha256": row["row_sha256"], "claim_span": CLAIM_SPAN},
        "clocks": {
            "event_time": {"value": None, "basis": BASIS["event_time"]},
            "first_public": {"value": row["acceptance_utc"], "basis": BASIS["first_public"]},
            "retrieved": {"value": row["retrieved_at"], "basis": BASIS["retrieved"]},
            "stored": {"value": row["stored_at"], "basis": BASIS["stored"]},
        },
        "relation": ({"kind": E.AMENDMENT, "of": None, "basis": BASIS["amendment"]} if amendment else
                     {"kind": E.ORIGINAL, "of": None, "basis": BASIS["original"]}),
        "attributes": {"filer_sic": dict(row["filer_sic"] or {}), "listing_venue_reading": row["cover_12b"]},
        "provenance": {"store": STORE, "row_id": int(row["row_id"]), "producer_version": row["producer_version"],
                       "run_id": row["run_id"], "rules": RULES_VERSION},
    }


def _stored_order(row: Mapping[str, Any]) -> tuple:
    return (row["stored_at"], row["row_id"])


def _invalid(eid: str, reason: str, links: Sequence[E.Link], listing: str) -> E.EventHistory:
    return E.EventHistory(eid, E.ENVELOPE_INVALID, (), S.EXCLUDED_UNKNOWN_AVAILABILITY, reason[:500], tuple(links),
                          listing)


def history_from_read(read: RD.Read, cutoff: datetime, *, links: Sequence[E.Link] = (),
                      listing: str = "") -> E.EventHistory:
    """One accession's history at ``cutoff`` from its replay (``reader.Read``). Only the rows the replay proves
    visible become versions; a key not proven visible gives a history with none. ``links`` are checked against
    ``cutoff`` and kept beside the versions."""
    eid = event_id(read.key)
    try:
        for x in links:
            if x.subject != eid:
                raise E.EnvelopeError(f"a link of {x.subject} is not {eid}'s")
            E.check_link_known_by(x, cutoff)
    except E.EnvelopeError as exc:
        return _invalid(eid, str(exc), (), listing)
    if not read.rows:
        return E.EventHistory(eid, read.status, (), read.exclusion, "", tuple(links), listing)
    if read.exclusion not in (None, S.EXCLUDED_REVISED_INPUT):
        return _invalid(eid, f"the replay gave visible rows with exclusion {read.exclusion}", links, listing)
    try:
        h = E.history(eid, [content_of(r) for r in sorted(read.rows, key=_stored_order)], status=read.status,
                      exclusion=read.exclusion, cutoff=cutoff)
    except E.EnvelopeError as exc:  # fails closed for this event only; the read of the others goes on
        return _invalid(eid, str(exc), links, listing)
    return E.EventHistory(h.event_id, h.status, h.versions, h.exclusion, "", tuple(links), listing)


def accessions(engine: Engine, lo: datetime, hi: datetime, at: datetime,
               forms: Sequence[str] = EVENT_FORMS) -> list[str]:
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(_ACCESSIONS, {"forms": list(forms), "lo": lo, "hi": hi, "at": at})]


def receipted_by(engine: Engine, keys: Sequence[str], at: datetime) -> set[str]:
    if not keys:
        return set()
    with engine.connect() as conn:
        return {r[0] for r in conn.execute(_RECEIPTED_BY, {"keys": list(keys), "at": at})}


def read_histories(engine: Engine, lo: datetime, hi: datetime, at: datetime, accepted: Iterable[str], *,
                   links: Mapping[str, Sequence[E.Link]] | None = None) -> list[E.EventHistory]:
    """Every 8-K event accepted in [``lo``, ``hi``) and stored by ``at``, as its history at ``at``, with its
    ``links`` (by accession) and how it was listed."""
    for name, t in (("lo", lo), ("hi", hi), ("at", at)):
        if not isinstance(t, datetime) or t.tzinfo is None:
            raise E.EnvelopeError(f"{name} must be an aware datetime")
    accepted = tuple(accepted)
    links = links or {}
    keys = accessions(engine, lo, hi, at)
    reads = RD.read_filings(engine, keys, at, accepted) if keys else {}
    durable = receipted_by(engine, keys, at)
    return [history_from_read(reads[k], at, links=links.get(k, ()),
                              listing=LISTED_RECEIPT if k in durable else LISTED_STORED_ONLY) for k in keys]


# ------------------------------------------------------------------------------------------------ security links


def _t(v: str) -> datetime:
    t = datetime.fromisoformat(v)  # Python 3.11+ reads a trailing Z
    if t.tzinfo is None:
        raise E.EnvelopeError(f"a run-record time without a zone: {v!r}")
    return t.astimezone(UTC)


def _chain_prefix(path: Path, at: datetime) -> tuple[list[dict], str | None]:
    """The lines of one run-record file up to the first line whose ``at`` is after ``at``, each checked as
    ``store.verify_chain`` checks it (its ``sha256``, ``prev_sha256`` and ``seq``), and the first fault among them.
    Lines after that point are neither read nor checked, so a break written after ``at`` never changes a read at
    ``at`` (review note 4 on #1744).

    The cut assumes that line clocks rise within a file, as a producer's run log writes them. If a clock stepped
    back, the lines after the first line past ``at`` are dropped even when their own ``at`` is earlier: the read
    then knows less, never more (review note 3 on #1745)."""
    out: list[dict] = []
    prev, seq = ST.GENESIS, 0
    for n, line in enumerate(path.read_text(encoding="ascii").splitlines(), start=1):
        if not line.strip():
            return out, f"line {n}: blank"
        try:
            body = json.loads(line)
            if _t(body["at"]) > at:
                break
        except (ValueError, KeyError, TypeError, AttributeError):
            return out, f"line {n}: not a run-record line"
        check = {k: v for k, v in body.items() if k != "sha256"}
        if ST._line_sha(check) != body.get("sha256"):  # the store's own canonical line hash
            return out, f"line {n}: sha256 does not hash the line"
        if body.get("prev_sha256") != prev:
            return out, f"line {n}: prev_sha256 does not name the previous line"
        if body.get("seq") != seq + 1:
            return out, f"line {n}: seq {body.get('seq')} after {seq}"
        prev, seq = body["sha256"], int(body["seq"])
        out.append(body)
    return out, None


def _record_lines(root: Path, at: datetime) -> tuple[list[dict], list[str]]:
    """The universe run's record lines known at ``at`` (:func:`_chain_prefix`, file by file in date order), and
    why any file's chain up to ``at`` does not verify."""
    lines: list[dict] = []
    problems: list[str] = []
    for path in sorted((Path(root) / UNIVERSE_RUN).glob("runs-*.jsonl")):
        got, fault = _chain_prefix(path, at)
        if fault:
            problems.append(f"{path.name}: {fault}")
            continue
        lines += got
    return lines, problems


def decision_logs_as_of(lines: Sequence[Mapping[str, Any]], at: datetime,
                        accepted: Iterable[str]) -> dict[str, Mapping[str, Any]]:
    """Each session's decision log known at ``at``: its first ``decide`` run that ended ``OK``, by both of the
    run end's clocks at or before ``at``, under an accepted producer version. By run id, its ``run_end`` line."""
    accepted = set(accepted)
    first: dict[str, Mapping[str, Any]] = {}
    for r in lines:
        if r.get("kind") != "run_end" or r.get("mode") != "decide" or r.get("status") != "OK":
            continue
        if r["session"] in first or _t(r["at"]) > at or _t(r["ended_db"]) > at:
            continue
        first[r["session"]] = r
    return {r["run_id"]: r for r in first.values() if r.get("producer_version") in accepted}


def decision_links(root: Path, at: datetime, accepted: Iterable[str]) -> tuple[dict[str, tuple[E.Link, ...]],
                                                                                list[str]]:
    """One ``SECURITY`` link per decided event (module docstring), by accession, as of ``at``; and the problems
    that withheld links. A file whose chain does not verify up to ``at`` withholds every link."""
    lines, problems = _record_lines(root, at)
    if problems:
        return {}, problems
    logs = decision_logs_as_of(lines, at, accepted)
    out: dict[str, list[E.Link]] = {}
    for r in lines:
        if r.get("kind") != "decision" or r.get("run_id") not in logs or _t(r["at"]) > at:
            continue
        end = logs[r["run_id"]]
        perma = r.get("perma")
        decision = {k: r.get(k) for k in ("family", "class", "status", "exclusion_kind", "reason", "sector",
                                          "day0")}
        body = {
            "ids": [f"{PERMA}:{perma}"] if perma else [],
            "basis": LINK_BASIS["linked"] if perma else LINK_BASIS["unlinked"],
            "issuer_ids": [f"cik:{c}" for c in r.get("linked_ciks") or []],
            "decision": decision,
            "known_at": _t(end["ended_db"]),
            "known_at_basis": LINK_BASIS["known_at"],
            "effective": {"value": date.fromisoformat(r["day0"]) if r.get("day0") else None,
                          "basis": LINK_BASIS["effective"]},
            "source": {"record": f"{UNIVERSE_RUN} decision log", "session": end["session"], "run_id": r["run_id"],
                       "producer_version": r["producer_version"], "line_sha256": r["sha256"],
                       "run_end_sha256": end["sha256"]},
        }
        out.setdefault(r["accession"], []).append(E.link(E.SECURITY, event_id(r["accession"]), body))
    return {k: tuple(sorted(v, key=lambda x: (x.known_at, x.link_id))) for k, v in out.items()}, []


def all_links(root: Path, at: datetime, accepted: Iterable[str]) -> tuple[dict[str, tuple[E.Link, ...]],
                                                                           list[str]]:
    """Every link known at ``at``, by accession: the security links of the decision log and the clock-1 and
    amendment links of the header record (``analysis/d1_edgar_headers.py``). Each record fails closed on its own:
    one that does not verify withholds only its own links, and its problems are named."""
    from analysis import d1_edgar_headers as HD

    sec, p1 = decision_links(root, at, accepted)
    heads, p2 = HD.header_links(root, at)
    return HD.merge_links(sec, heads), [f"{UNIVERSE_RUN}: {p}" for p in p1] + [f"{HD.PRODUCER}: {p}" for p in p2]


def summary(histories: Sequence[E.EventHistory]) -> dict:
    """Counts only: events by replay status, by exclusion, by family and by listing; versions; revised events;
    security links by basis."""
    fam = Counter((h.current.content["event_type"]["d1_family"] if h.current else "UNREAD") for h in histories)
    sec = Counter((h.links_of(E.SECURITY)[-1].body["basis"] if h.links_of(E.SECURITY) else "none")
                  for h in histories)
    return {"events": len(histories), "versions": sum(len(h.versions) for h in histories),
            "revised": sum(h.revised for h in histories),
            "by_status": dict(sorted(Counter(h.status for h in histories).items())),
            "by_exclusion": dict(sorted(Counter(h.exclusion or "none" for h in histories).items())),
            "by_family": dict(sorted(fam.items())),
            "by_listing": dict(sorted(Counter(h.listing or "none" for h in histories).items())),
            "security_links": dict(sorted(sec.items()))}


# ------------------------------------------------------------------------------------------------ command


def read_engine(settings: Any = None) -> Engine:
    """The service's own connection (``DB_*``), every transaction read-only."""
    if settings is None:
        from config import settings as _settings

        settings = _settings
    return create_engine(URL.create("postgresql", username=settings.DB_USER, password=settings.DB_PASSWORD,
                                    host=settings.DB_HOST, port=int(settings.DB_PORT), database=settings.DB_NAME),
                         connect_args={"options": "-c default_transaction_read_only=on"},
                         pool_pre_ping=True, pool_size=1, max_overflow=0)


def _midnight(d: date) -> datetime:
    return datetime.combine(d, time(0), tzinfo=ET).astimezone(UTC)


CODE = ("analysis/d1_event_envelopes.py", "analysis/evidence_envelope.py", "ingestion/d1_forward/reader.py",
        "ingestion/d1_forward/store.py", "analysis/d1_ranking.py", "analysis/d1_edgar_headers.py",
        "ingestion/d1_forward/edgar_collector.py")


def main(argv: Iterable[str] | None = None, *, engine: Engine | None = None, accepted: Sequence[str] | None = None,
         out: Any = None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.d1_event_envelopes", description=__doc__.split("\n")[0])
    p.add_argument("--from", dest="lo", type=date.fromisoformat, required=True)
    p.add_argument("--to", dest="hi", type=date.fromisoformat, required=True)
    p.add_argument("--at", type=datetime.fromisoformat, default=None, help="the cutoff C (aware ISO instant)")
    p.add_argument("--run-dir", type=Path, default=None, help="the forward-D1 run-record root (GRID_D1_RUN_DIR)")
    a = p.parse_args(list(argv) if argv is not None else None)
    out = out or sys.stdout
    if a.hi <= a.lo:
        p.error("--to must be after --from")
    if a.at is not None and a.at.tzinfo is None:
        p.error("--at needs a UTC offset")
    from ingestion.d1_forward import qualified_versions as QV

    if accepted is None:
        accepted = QV.producer_versions(QV.load())
    engine = engine or read_engine()
    if a.at is None:
        with engine.connect() as conn:
            at = conn.execute(_DB_NOW).scalar_one().astimezone(UTC)
    else:
        at = a.at.astimezone(UTC)
    lo, hi = _midnight(a.lo), _midnight(a.hi)
    root = a.run_dir
    if root is None:
        try:
            root = ST.run_dir()
        except (ST.D1StoreError, ValueError):  # unset, or the service settings do not load here
            root = None
    links, link_problems = all_links(root, at, accepted) if root is not None else ({}, ["NO_RUN_DIR"])
    hs = read_histories(engine, lo, hi, at, accepted, links=links)
    run = {"kind": "run", "schema": E.ENVELOPE_SCHEMA, "rules": RULES_VERSION, "cutoff": at.isoformat(),
           "acceptance_from": lo.isoformat(), "acceptance_to": hi.isoformat(), "accepted_producers": list(accepted),
           "links_read": root is not None and not link_problems, "link_problems": link_problems,
           "code": ST.code_identity(CODE), "summary": summary(hs)}
    out.write(json.dumps(run, sort_keys=True) + "\n")
    for h in hs:
        out.write(json.dumps({"kind": "event", **h.record()}, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
