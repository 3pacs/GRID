"""``setup-candidate/1``: the one shape a setup-hunting agent writes a setup in.

Both lanes use it:

* ``live`` -- an instance of a known playbook card right now. It needs the
  ``card_id`` and an ``invalidation``.
* ``research`` -- a new setup idea. It needs a ``lever`` (who is forced to
  trade and why, who takes the other side and why, how market state changes
  the flow) and a ``search_count`` (how many ideas in its family were tried),
  so the amount of searching stays visible.

Every candidate records its ``decision_ts`` and the ``inputs`` it used, each
with the instant the input was known (``as_of_ts``) and an exact version
reference (``ref``: a row id, a file sha, a pull timestamp). An input known
after the decision is refused: "what did we know when we decided" must be
answerable for every candidate (AGENTS.md, "act on now, grade on then").

Those times are the agent's own claims. ``parse(record, received_ts=...)``
adds the system's receipt stamp, outside the identity, and refuses a
candidate whose decision is later than its receipt. Callers stamp the
receipt when the candidate first reaches the system, never on a reread.

``candidate_id`` is the sha256 of the canonical body (timestamps normalised
to UTC, missing ``cited_flags`` as ``[]``) without ``gate``, ``received_ts``
and ``candidate_id``, so neither the gate's verdict nor the receipt changes a
candidate's identity.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

SCHEMA = "setup-candidate/1"
LANES = frozenset({"live", "research"})
DIRECTIONS = frozenset({"long", "short", "neutral", "no_trade"})
GATE_VERDICTS = frozenset({"pending", "pass", "reject"})
LEVER_FIELDS = (
    "forced_party",
    "forced_incentive",
    "other_side",
    "other_incentive",
    "state_effect",
)
MAX_TEXT = 4000
INPUT_FIELDS = frozenset({"source", "as_of_ts", "ref"})
SEARCH_FIELDS = frozenset({"family", "tried"})
_NON_IDENTITY = frozenset({"candidate_id", "gate", "received_ts"})

_BODY_KEYS = (
    "schema",
    "lane",
    "source_agent",
    "decision_ts",
    "instrument",
    "direction",
    "horizon",
    "thesis",
    "card_id",
    "lever",
    "entry",
    "invalidation",
    "cited_flags",
    "inputs",
    "search_count",
)


@dataclass(frozen=True)
class Candidate:
    """A validated ``setup-candidate/1`` record."""

    candidate_id: str
    body: dict[str, Any]
    gate: dict[str, Any]
    received_ts: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out = {"candidate_id": self.candidate_id, **self.body, "gate": self.gate}
        if self.received_ts is not None:
            out["received_ts"] = self.received_ts
        return out


def _ts(value: Any) -> datetime | None:
    """Parse an ISO-8601 instant that carries a UTC offset; else None."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _text(value: Any) -> bool:
    return isinstance(value, str) and 0 < len(value.strip()) <= MAX_TEXT


def _finite_json(value: Any) -> bool:
    """True when no float inside ``value`` is NaN or infinite."""
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, dict):
        return all(_finite_json(v) for v in value.values())
    if isinstance(value, (list, tuple)):
        return all(_finite_json(v) for v in value)
    return True


def _utc(value: Any) -> Any:
    parsed = _ts(value)
    return parsed.astimezone(UTC).isoformat() if parsed is not None else value


def canonical_body(record: dict[str, Any]) -> dict[str, Any]:
    """The identity-bearing part of a record, normalised.

    Timestamps become UTC ISO strings (``Z`` and ``+00:00`` hash alike) and a
    missing ``cited_flags`` is ``[]``. Unknown keys are not carried (they are
    refused by ``validate``).
    """
    body = {k: record.get(k) for k in _BODY_KEYS}
    body["decision_ts"] = _utc(body["decision_ts"])
    if body["cited_flags"] is None:
        body["cited_flags"] = []
    if isinstance(body["inputs"], list):
        body["inputs"] = [
            {**item, "as_of_ts": _utc(item.get("as_of_ts"))} if isinstance(item, dict) else item
            for item in body["inputs"]
        ]
    return body


def candidate_id_for(body: dict[str, Any]) -> str:
    blob = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def validate(record: Any) -> list[str]:
    """Every problem with ``record`` as a ``setup-candidate/1``; empty when valid."""
    if not isinstance(record, dict):
        return ["record is not an object"]
    errors: list[str] = []
    unknown = set(record) - set(_BODY_KEYS) - _NON_IDENTITY
    if unknown:
        errors.append(f"unknown keys: {sorted(unknown)}")
    if record.get("schema") != SCHEMA:
        errors.append(f"schema must be {SCHEMA!r}")
    lane = record.get("lane")
    if lane not in LANES:
        errors.append(f"lane must be one of {sorted(LANES)}")
    for key in ("source_agent", "instrument", "horizon", "thesis"):
        if not _text(record.get(key)):
            errors.append(f"{key} must be non-empty text")
    if record.get("direction") not in DIRECTIONS:
        errors.append(f"direction must be one of {sorted(DIRECTIONS)}")

    decided = _ts(record.get("decision_ts"))
    if decided is None:
        errors.append("decision_ts must be an ISO-8601 instant with a UTC offset")

    inputs = record.get("inputs")
    if not isinstance(inputs, list) or not inputs:
        errors.append("inputs must be a non-empty list")
    else:
        for i, item in enumerate(inputs):
            if not isinstance(item, dict) or not _text(item.get("source")):
                errors.append(f"inputs[{i}].source must be non-empty text")
                continue
            if set(item) - INPUT_FIELDS:
                errors.append(f"inputs[{i}] has unknown keys: {sorted(set(item) - INPUT_FIELDS)}")
            if not _text(item.get("ref")):
                errors.append(f"inputs[{i}].ref (exact version reference) must be non-empty text")
            known = _ts(item.get("as_of_ts"))
            if known is None:
                errors.append(f"inputs[{i}].as_of_ts must be an ISO-8601 instant with a UTC offset")
            elif decided is not None and known > decided:
                errors.append(f"inputs[{i}] was known at {item['as_of_ts']}, after the decision")

    flags = record.get("cited_flags")
    flags = [] if flags is None else flags
    if not isinstance(flags, list) or not all(_text(f) for f in flags):
        errors.append("cited_flags must be a list of text")

    card_id = record.get("card_id")
    if card_id is not None and not _text(card_id):
        errors.append("card_id must be text or null")
    lever = record.get("lever")
    if lever is not None:
        if not isinstance(lever, dict):
            errors.append("lever must be an object or null")
        else:
            for field in LEVER_FIELDS:
                if not _text(lever.get(field)):
                    errors.append(f"lever.{field} must be non-empty text")
            if set(lever) - set(LEVER_FIELDS):
                errors.append(f"lever has unknown keys: {sorted(set(lever) - set(LEVER_FIELDS))}")
    invalidation = record.get("invalidation")
    if invalidation is not None and not _text(invalidation):
        errors.append("invalidation must be text or null")
    entry = record.get("entry")
    if entry is not None and not isinstance(entry, dict):
        errors.append("entry must be an object or null")

    search = record.get("search_count")
    if search is not None:
        if not (
            isinstance(search, dict)
            and set(search) == SEARCH_FIELDS
            and _text(search.get("family"))
            and isinstance(search.get("tried"), int)
            and not isinstance(search.get("tried"), bool)
            and search["tried"] >= 1
        ):
            errors.append("search_count must be {family: text, tried: int >= 1}")

    if lane == "live" and card_id is None:
        errors.append("a live candidate needs card_id")
    if invalidation is None and record.get("direction") in {"long", "short"}:
        errors.append("a long/short candidate needs invalidation (it becomes a paper trade)")
    if lane == "research":
        if lever is None:
            errors.append("a research candidate needs a lever (levers, not conditions)")
        if search is None:
            errors.append("a research candidate needs search_count")

    gate = record.get("gate", {"verdict": "pending"})
    if not isinstance(gate, dict) or gate.get("verdict") not in GATE_VERDICTS:
        errors.append(f"gate.verdict must be one of {sorted(GATE_VERDICTS)}")

    if not _finite_json(record):
        errors.append("record holds a NaN or infinite number")
    else:
        try:
            json.dumps(record, allow_nan=False)
        except (TypeError, ValueError):
            errors.append("record holds a value that is not JSON")

    received = record.get("received_ts")
    if received is not None:
        got = _ts(received)
        if got is None:
            errors.append("received_ts must be an ISO-8601 instant with a UTC offset")
        elif decided is not None and decided > got:
            errors.append("decision_ts is after the system received the candidate")

    claimed = record.get("candidate_id")
    if claimed is not None and not errors and claimed != candidate_id_for(canonical_body(record)):
        errors.append("candidate_id does not match the record's body")
    return errors


def parse(record: Any, received_ts: str | None = None) -> Candidate:
    """Validate and freeze a record. Raises ``ValueError`` listing every problem.

    ``received_ts`` is the system's receipt stamp (an ISO instant with an
    offset), stamped by the caller when the candidate first arrives. A record
    that already carries one keeps it; a different stamp is refused.
    """
    if received_ts is not None and isinstance(record, dict):
        prior = record.get("received_ts")
        if prior is not None and _utc(prior) != _utc(received_ts):
            raise ValueError("invalid setup-candidate/1: received_ts is already stamped")
        record = {**record, "received_ts": received_ts}
    errors = validate(record)
    if errors:
        raise ValueError("invalid setup-candidate/1: " + "; ".join(errors))
    body = canonical_body(record)
    gate = dict(record.get("gate") or {"verdict": "pending"})
    received = record.get("received_ts")
    return Candidate(
        candidate_id=candidate_id_for(body),
        body=body,
        gate=gate,
        received_ts=_utc(received) if received is not None else None,
    )
