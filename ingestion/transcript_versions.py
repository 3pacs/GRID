"""Store each received version of an earnings-call transcript, once, with its own receipt.

``earnings_events`` holds the newest copy of a transcript. ``earnings_transcript_versions``
(append-only, migration ``transcript_versions_20261229``) holds every version GRID received:

* The same answer read again adds nothing and moves no receipt.
* A changed answer is a new version. The one before it keeps its text and its receipt time.
* A verified row stored before this table existed is saved as a version ("stored_row") just
  before it would be replaced. Until then the row is its own only version.
* A stored row without verified filing provenance is never replaced: its receipt is unknown.

An as-of read takes the newest version received by its cutoff
(``EarningsTranscriptAnalyzer.run_av_analysis``).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Connection

VERIFIED_BASIS = "matched_sec_filing_not_call_date"


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def response_sha256(response: Mapping[str, Any]) -> str:
    """Hash of the answer's content: key order and spacing do not count."""
    return sha256_text(json.dumps(response, sort_keys=True, separators=(",", ":"), ensure_ascii=False))


def _aware(value: Any) -> datetime | None:
    try:
        at = datetime.fromisoformat(value) if isinstance(value, str) else value
    except ValueError:
        return None
    return at if isinstance(at, datetime) and at.utcoffset() is not None else None


_STORED = text("""
    SELECT id, period_end, full_text, raw_payload, created_at, source
    FROM earnings_events
    WHERE ticker = :ticker AND event_type = 'EARNINGS_CALL'
      AND filing_date = :filing_date AND fiscal_quarter = :fiscal_quarter
    FOR UPDATE
""")

_LATEST = text("""
    SELECT version_no, period_end, fiscal_period_accession, text_sha256, response_sha256
    FROM earnings_transcript_versions WHERE event_id = :event_id
    ORDER BY version_no DESC LIMIT 1
""")

# A new version's receipt is the time of this statement, sent once the key's lock is held, so a later
# version never carries an earlier receipt. A row stored before this table brings its own receipt.
_ADD = text("""
    INSERT INTO earnings_transcript_versions
        (event_id, version_no, source, ticker, fiscal_quarter, period_end, filing_date,
         fiscal_period_accession, received_at, receipt_basis, response, response_sha256,
         full_text, text_sha256, raw_payload)
    VALUES
        (:event_id, :version_no, :source, :ticker, :fiscal_quarter, :period_end, :filing_date,
         :accession, COALESCE(CAST(:received_at AS TIMESTAMPTZ), statement_timestamp()), :basis, CAST(:response AS JSONB), :response_sha256,
         :full_text, :text_sha256, CAST(:raw_payload AS JSONB))
""")


def _add(conn: Connection, event: Mapping[str, Any], event_id: int, version_no: int, *,
         period_end: Any, full_text: str, payload: Mapping[str, Any],
         received_at: datetime | None = None, response: Mapping[str, Any] | None = None) -> None:
    conn.execute(_ADD, {
        "event_id": event_id, "version_no": version_no, "source": event["source"],
        "ticker": event["ticker"], "fiscal_quarter": event["fiscal_quarter"],
        "period_end": period_end, "filing_date": event["filing_date"],
        "accession": payload["fiscal_period_accession"], "received_at": received_at,
        "basis": "stored_row" if response is None else "provider_response",
        "response": None if response is None else json.dumps(response),
        "response_sha256": None if response is None else response_sha256(response),
        "full_text": full_text, "text_sha256": sha256_text(full_text),
        "raw_payload": json.dumps(payload),
    })


def _stored_version(stored: Any, event: Mapping[str, Any]) -> tuple[dict[str, Any], datetime] | None:
    """The stored row's payload and receipt, or None when its receipt is not established."""
    payload = json.loads(stored.raw_payload) if isinstance(stored.raw_payload, str) else stored.raw_payload
    if not isinstance(payload, dict) or stored.source != event["source"]:
        return None
    observed, created = _aware(payload.get("observed_at")), _aware(stored.created_at)
    accession = payload.get("fiscal_period_accession")
    if (observed is None or created is None or stored.period_end is None
            or payload.get("filing_date_basis") != VERIFIED_BASIS
            or not isinstance(accession, str) or not accession.strip()
            or not isinstance(stored.full_text, str) or not stored.full_text.strip()):
        return None
    return payload, max(observed, created)


def store_transcript(conn: Connection, event: Mapping[str, Any], response: Mapping[str, Any],
                     write_current: Callable[[], Any]) -> str:
    """Record one received transcript in the caller's transaction.

    ``write_current`` writes the ``earnings_events`` row; it runs only when the answer is new.
    Returns 'inserted', 'revised', 'unchanged' or 'unverified_row_kept'.
    """
    key = {k: event[k] for k in ("ticker", "filing_date", "fiscal_quarter")}
    conn.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                 {"key": f"transcript:{key['ticker']}|{key['fiscal_quarter']}|{key['filing_date']}"})
    stored = conn.execute(_STORED, key).fetchone()
    payload, body = event["raw_payload"], event["full_text"]
    version_no = 1
    if stored is not None:
        latest = conn.execute(_LATEST, {"event_id": stored.id}).fetchone()
        if latest is None:
            held = _stored_version(stored, event)
            if held is None:
                log.warning("Transcript {t} {q}: stored row has no verified receipt; not replaced",
                            t=key["ticker"], q=key["fiscal_quarter"])
                return "unverified_row_kept"
            old_payload, received_at = held
            seen = (stored.period_end, old_payload["fiscal_period_accession"], sha256_text(stored.full_text), None)
        else:
            seen = (latest.period_end, latest.fiscal_period_accession, latest.text_sha256, latest.response_sha256)
        answer = (event["period_end"], payload["fiscal_period_accession"], sha256_text(body))
        # A version saved from a stored row has no provider answer to compare, only its text.
        if seen[:3] == answer and seen[3] in (None, response_sha256(response)):
            return "unchanged"
        if latest is None:
            _add(conn, event, stored.id, 1, period_end=stored.period_end, full_text=stored.full_text,
                 payload=old_payload, received_at=received_at)
        version_no = (latest.version_no if latest else 1) + 1
    write_current()
    row = conn.execute(_STORED, key).fetchone()
    _add(conn, event, row.id, version_no, period_end=event["period_end"], full_text=body,
         payload=payload, response=response)
    return "inserted" if stored is None else "revised"
