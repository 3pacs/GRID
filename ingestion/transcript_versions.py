"""Store each received version of an earnings-call transcript, once, with its own receipt.

``earnings_events`` holds the newest copy of a transcript. ``earnings_transcript_versions``
(append-only, migration ``transcript_versions_20261229``) holds every version GRID received:

* The same answer read again adds nothing and moves no receipt.
* A changed answer is a new version. The one before it keeps its text and its receipt time.
* A verified row that has no version (stored before this table existed, or by older code) is
  saved as one ("stored_row") just before it would be replaced. Until then the row speaks for itself.
* A stored row without verified filing provenance is never replaced: its receipt is unknown.
  An answer for the same key is kept beside it as a version.

An as-of read takes the newest version received by its cutoff
(``EarningsTranscriptAnalyzer.run_av_analysis``).
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Connection

VERIFIED_BASIS = "matched_sec_filing_not_call_date"


_ORDINALS = {"first": 1, "1st": 1, "second": 2, "2nd": 2, "third": 3, "3rd": 3, "fourth": 4, "4th": 4}
_NAMED_QUARTER = re.compile(
    r"\b(?:(?:fiscal\s+(?:year\s+)?|fy\s?)(?P<before>20\d\d|\d\d)[\s,]+)?"
    r"(?:(?P<word>first|second|third|fourth|1st|2nd|3rd|4th)[\s-]+(?:fiscal\s+)?quarter|q(?P<q>[1-4])|(?P<n>[1-4])q)"
    r"(?:(?:\s+(?:and(?!\s+\d)|full|fiscal|year|of|for|the|our|results|earnings))*[\s,]*(?:fy\s?)?(?P<after>20\d\d)\b"
    r"|\s*(?:(?:of\s+)?fy\s?|')(?P<short>\d\d)\b|(?<=q)(?P<tight>\d\d)\b)?", re.I | re.A)
_TITLE = re.compile(
    r"\bwelcome(?:,?\s+(?:you|everyone|everybody|each|one|of|all|back|again|and))*,?\s+to\b[^.?!]*", re.I | re.A)
_YEAR = re.compile(r"\b20(\d\d)|\bfy\s?(\d\d)\b|'(\d\d)\b|(?<=[/-])(\d\d)\b|\b(?:[1-4]q|q[1-4])(\d\d)\b", re.I | re.A)
# Words by which a title's quarter or year may not be the call's own fiscal one.
_COMPARES = re.compile(
    r"\b(?:compar\w*|versus|vs|against|than|last|prior|previous|lap\w*|since|after|follow\w*|calendar"
    r"|outlook|guidance|forecast\w*|targets?|preview)\b", re.I | re.A)


def _label(named: re.Match[str]) -> str | None:
    year = named["after"] or named["short"] or named["tight"] or named["before"]
    number = _ORDINALS[named["word"].lower()] if named["word"] else named["q"] or named["n"]
    return f"20{year[-2:]}Q{number}" if year else None


def names_another_quarter(quarter: str, full_text: str) -> bool:
    """Whether the call introduces itself as a quarter other than ``quarter`` ("2026Q3").

    The provider can answer with last year's call under the label asked for: on 2026-11-24 it gave
    Home Depot's "Third Quarter 2025" call for 2026Q3. A right call refused here is refused each time
    it is asked for, so only a plain title counts: the first "welcome to ... call" sentence that names
    a quarter, in the first 1,500 characters. It must name one quarter and one fiscal year, without a
    comparison or an outlook, and the opening must not name ``quarter`` as well. The same quarter one
    year later proves nothing: it is usually an outlook ("fourth quarter and full year 2026 strategy"),
    though with very old SEC facts it can be a real later call. Anything less than a plain title proves
    nothing either: False.
    """
    opening = " ".join(full_text[:1500].split()).replace("\u2019", "'").replace("\u2013", "-")
    for title in _TITLE.finditer(opening):
        named = list(_NAMED_QUARTER.finditer(title[0]))
        if not named:
            continue
        years = {next(filter(None, y.groups())) for y in _YEAR.finditer(title[0])}
        label = _label(named[0])
        return (len(named) == 1 and len(years) == 1 and label is not None
                and quarter not in (label, f"{int(label[:4]) - 1}{label[4:]}")
                and re.search(r"\b(?:call|webcast)\b", title[0][named[0].end():], re.I) is not None
                and not _COMPARES.search(title[0])
                and all(_label(n) != quarter for n in _NAMED_QUARTER.finditer(opening)))
    return False


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def canonical_json(response: Mapping[str, Any]) -> str:
    """The answer as stored and hashed: key order and spacing do not count.

    Text, not JSONB, which refuses NUL, lone surrogates and NaN and rewrites some numbers.
    """
    return json.dumps(response, sort_keys=True, separators=(",", ":"))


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
         :accession, COALESCE(CAST(:received_at AS TIMESTAMPTZ), statement_timestamp()), :basis,
         :response, :response_sha256,
         :full_text, :text_sha256, CAST(:raw_payload AS JSONB))
""")


def _add(conn: Connection, event: Mapping[str, Any], event_id: int, version_no: int, *,
         period_end: Any, full_text: str, payload: Mapping[str, Any],
         received_at: datetime | None = None, response: str | None = None) -> None:
    conn.execute(_ADD, {
        "event_id": event_id, "version_no": version_no, "source": event["source"],
        "ticker": event["ticker"], "fiscal_quarter": event["fiscal_quarter"],
        "period_end": period_end, "filing_date": event["filing_date"],
        "accession": payload["fiscal_period_accession"], "received_at": received_at,
        "basis": "stored_row" if response is None else "provider_response",
        "response": response, "response_sha256": None if response is None else sha256_text(response),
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
    Returns 'inserted', 'revised' or 'unchanged'.
    """
    key = {k: event[k] for k in ("ticker", "filing_date", "fiscal_quarter")}
    conn.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                 {"key": f"transcript:{key['ticker']}|{key['fiscal_quarter']}|{key['filing_date']}"})
    stored = conn.execute(_STORED, key).fetchone()
    payload, body, content = event["raw_payload"], event["full_text"], canonical_json(response)
    latest = held = None
    if stored is not None:
        latest = conn.execute(_LATEST, {"event_id": stored.id}).fetchone()
        held = _stored_version(stored, event)
        current = None if latest is None else (
            latest.period_end, latest.fiscal_period_accession, latest.text_sha256)
        current_sha = None if latest is None else latest.response_sha256
        if held is not None:
            row = (stored.period_end, held[0]["fiscal_period_accession"], sha256_text(stored.full_text))
            if row == current:
                held = None                       # the row already has its version
            else:                                 # written before this table, or by older code since
                current, current_sha = row, None
        # A version saved from a stored row has no provider answer, so the first real one is kept even
        # when its text is the same.
        if (current == (event["period_end"], payload["fiscal_period_accession"], sha256_text(body))
                and current_sha == sha256_text(content)):
            return "unchanged"
    version_no = latest.version_no if latest is not None else 0
    if held is not None:
        version_no += 1
        _add(conn, event, stored.id, version_no, period_end=stored.period_end, full_text=stored.full_text,
             payload=held[0], received_at=held[1])
    if stored is None or _stored_version(stored, event) is not None:
        write_current()
    else:
        log.warning("Transcript {t} {q}: the stored row has no verified receipt; it stays, and the answer "
                    "is kept beside it as a version", t=key["ticker"], q=key["fiscal_quarter"])
    event_id = stored.id if stored is not None else conn.execute(_STORED, key).fetchone().id
    _add(conn, event, event_id, version_no + 1, period_end=event["period_end"], full_text=body,
         payload=payload, response=content)
    return "revised" if version_no else "inserted"
