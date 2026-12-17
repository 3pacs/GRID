"""Evidence envelopes for SEC 8-K events from the forward EDGAR store (GRID #1130, first slice; research only).

This adapter turns the 8-K and 8-K/A rows of ``d1_edgar_filings`` into versions of the common envelope
(``analysis/evidence_envelope.py``). It reads them **only** through the qualified forward reader
(``ingestion.d1_forward.reader.read_filings``), so a version enters an envelope only if the store's strict replay
proves it visible by the read's cutoff C, and only if a qualified producer wrote it. Rows that are visible but do
not make a valid version (a clock out of order, say) fail closed: that event's history is ``ENVELOPE_INVALID``,
with no version and ``EXCLUDED_UNKNOWN_AVAILABILITY``. That reader is the forward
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
| security ids | none yet, basis ``NOT_LINKED``: the universe run links filers to securities at D (next slice) |
| counterparty ids | none, basis ``NOT_EXTRACTED``: the header names no counterparty |
| source | ``source_url``, ``body_sha256`` (the bytes read), ``row_sha256`` (the claimed content) and the claim span: the header fields the row was read from |
| clock 1, event time | unknown, basis ``NOT_CAPTURED``: collector v1 does not store the 8-K's period of report |
| clock 2, first public | ``acceptance_utc``, basis ``EDGAR_ACCEPTANCE``: the SEC-public proxy of contract §2.1, not the first announcement |
| clock 3, retrieved | ``retrieved_at``, on the database clock after the response arrived |
| stored | ``stored_at``, the database-stamped start of the row's transaction |
| relation | an 8-K is ``ORIGINAL``; an 8-K/A is an ``AMENDMENT`` of an event the row does not name (basis ``UNLINKED``) |

Clock 4 (durable visibility) is the history's ``status`` at C, beside the versions.

**Command** (read-only; prints JSON lines: one ``run`` line, then one line per event)::

    python -m analysis.d1_event_envelopes --from YYYY-MM-DD --to YYYY-MM-DD [--at ISO-INSTANT]

``--from``/``--to`` bound the acceptance date in New York, ``--to`` exclusive. ``--at`` is the cutoff C (default:
the database clock). The accepted producer versions are the qualified-versions record's, which refuses unless
every recorded file stands. All SQL is constant text with bound parameters.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, time
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine

from analysis import d1_ranking as R
from analysis import d1_selection as S
from analysis import evidence_envelope as E
from ingestion.d1_forward import reader as RD

RULES_VERSION = "d1-8k-envelope-v1"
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
    "security": "NOT_LINKED",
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
_DB_NOW = text("SELECT pg_catalog.clock_timestamp()")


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


def history_from_read(read: RD.Read, cutoff: datetime) -> E.EventHistory:
    """One accession's history at ``cutoff`` from its replay (``reader.Read``). Only the rows the replay proves
    visible become versions; a key not proven visible gives a history with none."""
    eid = event_id(read.key)
    if read.exclusion is None or read.exclusion == S.EXCLUDED_REVISED_INPUT:
        rows = sorted(read.rows, key=_stored_order)
        try:
            return E.history(eid, [content_of(r) for r in rows], status=read.status, exclusion=read.exclusion,
                             cutoff=cutoff)
        except E.EnvelopeError as exc:  # fails closed for this event only; the read of the others goes on
            return E.EventHistory(eid, E.ENVELOPE_INVALID, (), S.EXCLUDED_UNKNOWN_AVAILABILITY, str(exc)[:500])
    return E.history(eid, [], status=read.status, exclusion=read.exclusion)


def accessions(engine: Engine, lo: datetime, hi: datetime, at: datetime,
               forms: Sequence[str] = EVENT_FORMS) -> list[str]:
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(_ACCESSIONS, {"forms": list(forms), "lo": lo, "hi": hi, "at": at})]


def read_histories(engine: Engine, lo: datetime, hi: datetime, at: datetime,
                   accepted: Iterable[str]) -> list[E.EventHistory]:
    """Every 8-K event accepted in [``lo``, ``hi``) and stored by ``at``, as its history at ``at``."""
    for name, t in (("lo", lo), ("hi", hi), ("at", at)):
        if not isinstance(t, datetime) or t.tzinfo is None:
            raise E.EnvelopeError(f"{name} must be an aware datetime")
    accepted = tuple(accepted)
    keys = accessions(engine, lo, hi, at)
    reads = RD.read_filings(engine, keys, at, accepted) if keys else {}
    return [history_from_read(reads[k], at) for k in keys]


def summary(histories: Sequence[E.EventHistory]) -> dict:
    """Counts only: events by replay status, by exclusion, by family; versions; revised events."""
    fam = Counter((h.current.content["event_type"]["d1_family"] if h.current else "UNREAD") for h in histories)
    return {"events": len(histories), "versions": sum(len(h.versions) for h in histories),
            "revised": sum(h.revised for h in histories),
            "by_status": dict(sorted(Counter(h.status for h in histories).items())),
            "by_exclusion": dict(sorted(Counter(h.exclusion or "none" for h in histories).items())),
            "by_family": dict(sorted(fam.items()))}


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
        "analysis/d1_ranking.py")


def main(argv: Iterable[str] | None = None, *, engine: Engine | None = None, accepted: Sequence[str] | None = None,
         out: Any = None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.d1_event_envelopes", description=__doc__.split("\n")[0])
    p.add_argument("--from", dest="lo", type=date.fromisoformat, required=True)
    p.add_argument("--to", dest="hi", type=date.fromisoformat, required=True)
    p.add_argument("--at", type=datetime.fromisoformat, default=None, help="the cutoff C (aware ISO instant)")
    a = p.parse_args(list(argv) if argv is not None else None)
    out = out or sys.stdout
    if a.hi <= a.lo:
        p.error("--to must be after --from")
    if a.at is not None and a.at.tzinfo is None:
        p.error("--at needs a UTC offset")
    from ingestion.d1_forward import qualified_versions as QV
    from ingestion.d1_forward import store as ST

    if accepted is None:
        accepted = QV.producer_versions(QV.load())
    engine = engine or read_engine()
    if a.at is None:
        with engine.connect() as conn:
            at = conn.execute(_DB_NOW).scalar_one().astimezone(UTC)
    else:
        at = a.at.astimezone(UTC)
    lo, hi = _midnight(a.lo), _midnight(a.hi)
    hs = read_histories(engine, lo, hi, at, accepted)
    run = {"kind": "run", "schema": E.ENVELOPE_SCHEMA, "rules": RULES_VERSION, "cutoff": at.isoformat(),
           "acceptance_from": lo.isoformat(), "acceptance_to": hi.isoformat(), "accepted_producers": list(accepted),
           "code": ST.code_identity(CODE), "summary": summary(hs)}
    out.write(json.dumps(run, sort_keys=True) + "\n")
    for h in hs:
        out.write(json.dumps({"kind": "event", **h.record()}, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
