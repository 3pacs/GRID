"""The forward D1 decision log in the ``e2-stream-v1`` format (D0 contract §10.9 rule 8, "E2").

The decisions made at D are written to an append-only ``e2-stream-v1`` log: canonical JSON lines chained by
``prev_sha256``, first a header carrying the stream's ``prereg_sha256`` (here the signed revision 10 body), then
one ``prediction`` record per event and horizon. This module is the format and its reader. It reads records that
were already verified and bounded to a run instant (e2-v1's ``verify_source_chain`` and ``build_view`` do that for
every stream); it opens no file, writes nothing and reads no price.

A record, for event accession ``A`` and horizon ``h`` (5 or 20 sessions)::

    {"kind": "prediction", "run_at": <when logged, aware ISO>, "prediction_id": "d1_forward_v1:A:+h",
     "family": "D1-F1" | "D1-F2", "sector": <sector ETF or null>, "rule_id": "d1.top_minus_declare_all.v1",
     "target": {"instrument": <Tiingo permanent id or null>, "instrument_class": "d1_forward_event"},
     "horizon": {"label": "+h", "sessions": h, "day0": "YYYY-MM-DD", "decided_at": <D, aware ISO>,
                 "entry_date": <day +1>, "exit_date": <day +h>},
     "call": {"kind": "d1_event", "accession": A, "class": <one of CLASSES>, ...}}

The call of a ``READ`` event also carries ``side`` (+1 or -1, the sign of the day-0 move), ``strength`` (a positive
decimal string), ``quintile`` (1-5, from the window-open receipt's breakpoints), ``breakpoints_sha256``,
``issuer_cik`` (ten digits, one of ``linked_ciks``), ``linked_ciks``, ``sector_etf`` and ``median_dollar_volume``.
An ``EXCLUDED`` event carries its ``exclusion_kind``. The other classes carry nothing more: they are counted.

Every event of a session is logged, whatever its class, so the reader counts a cell's input exclusions from the
same log as its read events (rule 9's denominator: read plus input-excluded).

Clocks. D is 20:00 New York time on day 0's date. A record logged before D, or at or after 09:30 New York time on
its entry date (the entry is that session's opening auction), is refused and counted: a decision is made at D
and logged before its entry, never after. A prediction id is read once: the first record carrying it is the
prediction, even if it is malformed and quarantined; a later record re-using the id is ignored.

The class and kind names are those of ``analysis/d1_forward_universe.py`` (copied, so this frozen package does
not follow a later change there; a test keeps them equal).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from evals.e2v3 import RULE_ID, STREAM

FORMAT = "e2-stream-v1"
CALL_KIND = "d1_event"
INSTRUMENT_CLASS = "d1_forward_event"
NEW_YORK = ZoneInfo("America/New_York")
DEADLINE = time(20, 0)
OPENING_AUCTION = time(9, 30)
FAMILIES = ("D1-F1", "D1-F2")
HORIZONS = (5, 20)

READ = "READ"
OUTSIDE_NOT_LISTED = "OUTSIDE_NOT_LISTED"
OUTSIDE_BELOW_FLOOR = "OUTSIDE_BELOW_FLOOR"
NOT_ELIGIBLE = "NOT_ELIGIBLE"
EXCLUDED = "EXCLUDED"
CLASSES = (READ, OUTSIDE_NOT_LISTED, OUTSIDE_BELOW_FLOOR, NOT_ELIGIBLE, EXCLUDED)
KINDS = ("a", "late", "unknown", "revised", "missing", "sic")

_CIK10 = re.compile(r"[0-9]{10}\Z")
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_ACCESSION = re.compile(r"[0-9]{10}-[0-9]{2}-[0-9]{6}\Z")


class RecordError(ValueError):
    """A decision record that breaks this format."""


@dataclass(frozen=True)
class Decision:
    """One event x horizon decision, as logged at D."""

    prediction_id: str
    accession: str
    family: str
    horizon: int
    day0: date
    entry_date: date
    exit_date: date
    decided_at: datetime
    run_at: datetime
    cls: str
    exclusion_kind: str | None = None
    side: int | None = None
    strength: Decimal | None = None
    quintile: int | None = None
    breakpoints_sha256: str | None = None
    issuer_cik: str | None = None
    linked_ciks: tuple[str, ...] = ()
    sector_etf: str | None = None
    perma: str | None = None
    median_dollar_volume: Decimal | None = None

    @property
    def cell(self) -> tuple[str, int]:
        return (self.family, self.horizon)


@dataclass
class Read:
    """What the reader kept from one bounded view of the log."""

    decisions: list[Decision] = field(default_factory=list)
    quarantined: list[dict] = field(default_factory=list)
    duplicate_ignored: int = 0
    before_deadline_refused: int = 0
    late_entry_refused: int = 0
    records: int = 0

    def activity(self) -> dict:
        return {"records": self.records, "decisions": len(self.decisions),
                "quarantined_records": len(self.quarantined), "duplicate_ids_ignored": self.duplicate_ignored,
                "logged_before_deadline_refused": self.before_deadline_refused,
                "logged_at_or_after_entry_refused": self.late_entry_refused}


def prediction_id(accession: str, horizon: int) -> str:
    return f"{STREAM}:{accession}:+{horizon}"


def deadline(day0: date) -> datetime:
    """D: 20:00 New York time on day 0's date, in UTC."""
    return datetime.combine(day0, DEADLINE, NEW_YORK).astimezone(UTC)


def entry_open(entry_date: date) -> datetime:
    """The entry session's opening auction, 09:30 New York time, in UTC."""
    return datetime.combine(entry_date, OPENING_AUCTION, NEW_YORK).astimezone(UTC)


def _ts(value: Any, name: str) -> datetime:
    if not isinstance(value, str):
        raise RecordError(f"{name} is not a timestamp string")
    try:
        ts = datetime.fromisoformat(value)
    except ValueError:
        raise RecordError(f"{name} is not ISO 8601: {value!r}") from None
    if ts.tzinfo is None:
        raise RecordError(f"{name} has no timezone: {value!r}")
    return ts.astimezone(UTC)


def _day(value: Any, name: str) -> date:
    if not isinstance(value, str):
        raise RecordError(f"{name} is not a date string")
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise RecordError(f"{name} is not YYYY-MM-DD: {value!r}") from None


def _dec(value: Any, name: str, *, positive: bool) -> Decimal:
    if not isinstance(value, str):
        raise RecordError(f"{name} is not a decimal string")
    try:
        out = Decimal(value)
    except InvalidOperation:
        raise RecordError(f"{name} is not a decimal: {value!r}") from None
    if not out.is_finite() or (out <= 0 if positive else out < 0):
        raise RecordError(f"{name} out of range: {value!r}")
    return out


def _int(value: Any, name: str, allowed: Iterable[int]) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value not in tuple(allowed):
        raise RecordError(f"{name} must be one of {tuple(allowed)}: {value!r}")
    return value


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RecordError(f"{name} is missing")
    return value


def parse(record: Mapping[str, Any]) -> Decision:
    """One ``prediction`` record as a :class:`Decision`; :class:`RecordError` if it breaks the format."""
    if record.get("rule_id") != RULE_ID:
        raise RecordError(f"rule_id is not {RULE_ID}")
    call, horizon, target = record.get("call"), record.get("horizon"), record.get("target")
    if not isinstance(call, Mapping) or not isinstance(horizon, Mapping) or not isinstance(target, Mapping):
        raise RecordError("call, horizon and target must be objects")
    if call.get("kind") != CALL_KIND:
        raise RecordError(f"call.kind is not {CALL_KIND}")
    if target.get("instrument_class") != INSTRUMENT_CLASS:
        raise RecordError(f"target.instrument_class is not {INSTRUMENT_CLASS}")
    accession = _text(call.get("accession"), "call.accession")
    if not _ACCESSION.match(accession):
        raise RecordError(f"call.accession is not an EDGAR accession number: {accession!r}")
    family = record.get("family")
    if family not in FAMILIES:
        raise RecordError(f"family must be one of {FAMILIES}: {family!r}")
    h = _int(horizon.get("sessions"), "horizon.sessions", HORIZONS)
    if horizon.get("label") != f"+{h}":
        raise RecordError("horizon.label does not match horizon.sessions")
    if record.get("prediction_id") != prediction_id(accession, h):
        raise RecordError("prediction_id is not d1_forward_v1:<accession>:+<sessions>")
    day0 = _day(horizon.get("day0"), "horizon.day0")
    entry, exit_ = _day(horizon.get("entry_date"), "horizon.entry_date"), _day(horizon.get("exit_date"), "horizon.exit_date")
    if not day0 < entry <= exit_:
        raise RecordError("dates must satisfy day0 < entry_date <= exit_date")
    decided_at = _ts(horizon.get("decided_at"), "horizon.decided_at")
    if decided_at != deadline(day0):
        raise RecordError("horizon.decided_at is not D (20:00 New York time on day 0)")
    run_at = _ts(record.get("run_at"), "run_at")
    cls = call.get("class")
    if cls not in CLASSES:
        raise RecordError(f"call.class must be one of {CLASSES}: {cls!r}")
    base = {"prediction_id": record["prediction_id"], "accession": accession, "family": family, "horizon": h,
            "day0": day0, "entry_date": entry, "exit_date": exit_, "decided_at": decided_at, "run_at": run_at,
            "cls": cls, "perma": target.get("instrument")}
    if cls == EXCLUDED:
        kind = call.get("exclusion_kind")
        if kind not in KINDS:
            raise RecordError(f"call.exclusion_kind must be one of {KINDS}: {kind!r}")
        return Decision(**base, exclusion_kind=kind)
    if cls != READ:
        return Decision(**base)
    linked = call.get("linked_ciks")
    if not isinstance(linked, list) or not linked or not all(isinstance(c, str) and _CIK10.match(c) for c in linked):
        raise RecordError("call.linked_ciks must be a non-empty list of ten-digit CIKs")
    issuer = call.get("issuer_cik")
    if not isinstance(issuer, str) or issuer not in linked:
        raise RecordError("call.issuer_cik must be one of call.linked_ciks")
    bp = call.get("breakpoints_sha256")
    if not isinstance(bp, str) or not _HEX64.match(bp):
        raise RecordError("call.breakpoints_sha256 must be 64 lowercase hex")
    sector_etf = _text(call.get("sector_etf"), "call.sector_etf")
    if record.get("sector") != sector_etf:
        raise RecordError("sector does not match call.sector_etf")
    perma = _text(target.get("instrument"), "target.instrument")
    return Decision(**{**base, "perma": perma}, side=_int(call.get("side"), "call.side", (1, -1)),
                    strength=_dec(call.get("strength"), "call.strength", positive=True),
                    quintile=_int(call.get("quintile"), "call.quintile", range(1, 6)), breakpoints_sha256=bp,
                    issuer_cik=issuer, linked_ciks=tuple(linked), sector_etf=sector_etf,
                    median_dollar_volume=_dec(call.get("median_dollar_volume"), "call.median_dollar_volume",
                                              positive=True))


def read(records: Sequence[Mapping[str, Any]]) -> Read:
    """The decisions in a verified, run-bounded view of the log (header and other kinds skipped)."""
    out, seen = Read(records=len(records)), set()
    for i, record in enumerate(records):
        if not isinstance(record, Mapping) or record.get("kind") != "prediction":
            continue
        pid = record.get("prediction_id")
        if isinstance(pid, str):
            if pid in seen:
                out.duplicate_ignored += 1
                continue
            seen.add(pid)
        try:
            decision = parse(record)
        except RecordError as exc:
            out.quarantined.append({"line_index": i, "error": f"{exc}"[:500]})
            continue
        if decision.run_at < decision.decided_at:
            out.before_deadline_refused += 1
            continue
        if decision.run_at >= entry_open(decision.entry_date):
            out.late_entry_refused += 1
            continue
        out.decisions.append(decision)
    return out


def header(prereg_sha256: str, run_at: str) -> dict:
    """The log's first record (the writer adds ``prev_sha256``)."""
    return {"kind": "header", "format": FORMAT, "stream": STREAM, "prereg_sha256": prereg_sha256, "run_at": run_at}


def record(*, accession: str, family: str, horizon: int, day0: date, entry_date: date, exit_date: date,
           run_at: str, cls: str, code_sha: str | None = None, **call: Any) -> dict:
    """One decision record in this format (the writer adds ``prev_sha256``). ``call`` holds the class's fields."""
    sector = call.get("sector_etf") if cls == READ else None
    return {"kind": "prediction", "run_at": run_at, "prediction_id": prediction_id(accession, horizon),
            "family": family, "sector": sector, "rule_id": RULE_ID, "code_sha": code_sha,
            "target": {"instrument": call.pop("perma", None), "instrument_class": INSTRUMENT_CLASS},
            "horizon": {"label": f"+{horizon}", "sessions": horizon, "day0": day0.isoformat(),
                        "decided_at": deadline(day0).isoformat(), "entry_date": entry_date.isoformat(),
                        "exit_date": exit_date.isoformat()},
            "call": {"kind": CALL_KIND, "accession": accession, "class": cls, **call}}
