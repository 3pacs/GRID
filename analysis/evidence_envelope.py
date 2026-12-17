"""The common evidence envelope for business events (GRID #1130, first slice; research only).

#1130 asks for one envelope that business events, relationships and forced-flow records can share. This module
is that envelope's shape and its version rules. It is pure: no database, no network, no wall clock. Adapters turn
one source's rows into envelope versions; the first is ``analysis/d1_event_envelopes.py`` (the forward SEC 8-K
store).

**What one version binds** (#1130's first acceptance item):

* ``event_id``: stable and immutable, named by the source (an 8-K is ``sec-8k:<accession>``). It never changes
  when the event's content does.
* ``version_id``: the sha256 of the version's canonical content (:func:`version_sha256`). The same content always
  gives the same id, so an identical re-observation is the same version, and any change makes a new one.
* issuer, security and counterparty ids, each with a ``basis``. An id list may be empty only when its basis says
  why (``NOT_LINKED``, ``NOT_EXTRACTED``): an empty list never means "none exist".
* the event type, the source (URL, the hash of the bytes read, the hash of the claimed content, and the claim
  span: which fields or text the claim rests on), and the relation to an earlier event (an amendment or a
  cancellation), with its basis.
* the input clocks of contract §2.1, each with its value and a named ``basis``: clock 1 (event time), clock 2
  (first public availability), clock 3 (retrieval) and the store's own write time. A clock the source does not
  carry is ``None`` with a basis that says so; it is never filled with a nearby time. Clock 4 (durable visibility)
  is not in the content: it is the replay status at the read's cutoff, which the adapter records beside the
  versions.

**Corrections are new versions, never overwrites.** An event's history (:class:`EventHistory`) is the list of its
versions in the order they were stored. A later version ``supersedes`` the one before it; no version is edited or
dropped. A cancellation or amendment is itself a version (or, for a source that files it separately, its own
event whose ``relation`` names the event it amends).

**Point in time.** :func:`check_known_by` refuses a version with any clock after the read's cutoff. The adapter
reads only versions that the store proves visible by the cutoff, so the check is a second guard, as
``store.pit.PITStore.assert_no_lookahead`` is for ``raw_series``.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

ENVELOPE_SCHEMA = "evidence-envelope/1"

#: The status of a history whose source rows are visible but do not make a valid version (fails closed).
ENVELOPE_INVALID = "ENVELOPE_INVALID"

#: The relation of a version's event to an earlier one.
ORIGINAL = "ORIGINAL"
AMENDMENT = "AMENDMENT"
CANCELLATION = "CANCELLATION"
RELATION_KINDS = (ORIGINAL, AMENDMENT, CANCELLATION)

#: Content keys every version carries.
REQUIRED = ("event_type", "issuer_ids", "security_ids", "counterparty_ids", "source", "clocks", "relation",
            "provenance")
ID_LISTS = ("issuer_ids", "security_ids", "counterparty_ids")
#: Clocks every version carries (value and basis). ``first_public`` and ``retrieved`` must have a value.
CLOCKS = ("event_time", "first_public", "retrieved", "stored")
REQUIRED_CLOCK_VALUES = ("first_public", "retrieved", "stored")
SOURCE_KEYS = ("url", "body_sha256", "content_sha256", "claim_span")


class EnvelopeError(ValueError):
    """A version that does not meet the envelope's rules."""


# ------------------------------------------------------------------------------------------------ canonical form


def _canon(value: Any, what: str) -> Any:
    if value is None or isinstance(value, str | bool | int):
        return value
    if isinstance(value, float):
        raise EnvelopeError(f"{what}: floats are not canonical; store a decimal string")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise EnvelopeError(f"{what}: a naive datetime")
        return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        if not all(isinstance(k, str) for k in value):
            raise EnvelopeError(f"{what}: keys must be strings")
        return {k: _canon(v, f"{what}.{k}") for k, v in sorted(value.items())}
    if isinstance(value, list | tuple):
        return [_canon(v, f"{what}[]") for v in value]
    raise EnvelopeError(f"{what}: unsupported type {type(value).__name__}")


def canonical(content: Mapping[str, Any]) -> dict:
    """The content in canonical form: instants in UTC with microseconds and ``Z``, dates ``YYYY-MM-DD``, keys
    sorted. Floats are refused (a number is a decimal string)."""
    return _canon(content, "content")


def version_sha256(event_id: str, content: Mapping[str, Any]) -> str:
    """The version id: sha256 of the compact, key-sorted ASCII JSON of the schema, the event id and the canonical
    content."""
    body = {"schema": ENVELOPE_SCHEMA, "event_id": event_id, "content": canonical(content)}
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
                          .encode("ascii")).hexdigest()


# ------------------------------------------------------------------------------------------------ checks


def _aware(t: Any) -> bool:
    return isinstance(t, datetime) and t.tzinfo is not None


def problems(event_id: str, content: Mapping[str, Any]) -> list[str]:
    """Why ``content`` is not a valid version of ``event_id`` (empty when it is)."""
    out: list[str] = []
    if not isinstance(event_id, str) or ":" not in event_id:
        out.append("event_id must be '<source>:<key>'")
    missing = [k for k in REQUIRED if k not in content]
    if missing:
        return out + [f"content lacks {missing}"]
    for k in ID_LISTS:
        ids = content[k]
        if not isinstance(ids, Mapping) or not isinstance(ids.get("ids"), list | tuple) or not ids.get("basis"):
            out.append(f"{k} must be {{'ids': [...], 'basis': <named>}}")
        elif any(not isinstance(i, str) or ":" not in i for i in ids["ids"]):
            out.append(f"{k}: every id is '<scheme>:<value>'")
    issuers = content["issuer_ids"]
    if not (isinstance(issuers, Mapping) and issuers.get("ids")):
        out.append("an event has at least one issuer id")
    src = content["source"]
    if not isinstance(src, Mapping) or [k for k in SOURCE_KEYS if k not in src]:
        out.append(f"source must carry {list(SOURCE_KEYS)}")
    else:
        for k in ("body_sha256", "content_sha256"):
            v = src[k]
            if not (isinstance(v, str) and len(v) == 64 and all(c in "0123456789abcdef" for c in v)):
                out.append(f"source.{k} must be a sha256 hex digest")
        if not src["url"]:
            out.append("source.url is empty")
        if not src["claim_span"]:
            out.append("source.claim_span is empty")
    clocks = content["clocks"]
    if not isinstance(clocks, Mapping) or [k for k in CLOCKS if k not in clocks]:
        out.append(f"clocks must carry {list(CLOCKS)}")
    else:
        for k in CLOCKS:
            c = clocks[k]
            if not isinstance(c, Mapping) or not c.get("basis") or "value" not in c:
                out.append(f"clocks.{k} must be {{'value': ..., 'basis': <named>}}")
                continue
            v = c["value"]
            if k in REQUIRED_CLOCK_VALUES and not _aware(v):
                out.append(f"clocks.{k} needs an aware datetime")
            elif v is not None and not (_aware(v) or (isinstance(v, date) and not isinstance(v, datetime))):
                out.append(f"clocks.{k} is not a date or an aware datetime")
        if not out:
            fp, rt, st = (clocks[k]["value"] for k in REQUIRED_CLOCK_VALUES)
            if rt < fp:
                out.append("clocks: retrieved before first public availability")
            if st < rt:
                out.append("clocks: stored before retrieved")
    rel = content["relation"]
    if not isinstance(rel, Mapping) or rel.get("kind") not in RELATION_KINDS or not rel.get("basis") \
            or "of" not in rel:
        out.append(f"relation must be {{'kind': one of {list(RELATION_KINDS)}, 'of': <event id or None>, "
                   "'basis': <named>}")
    elif rel["kind"] == ORIGINAL and rel["of"] is not None:
        out.append("an ORIGINAL relates to no earlier event")
    if not isinstance(content["provenance"], Mapping) or not content["provenance"].get("producer_version"):
        out.append("provenance names the producer version that stored the source row")
    try:
        canonical(content)
    except EnvelopeError as exc:
        out.append(str(exc))
    return out


def check_known_by(version: EnvelopeVersion, cutoff: datetime) -> None:
    """Refuse a version that carries any clock after ``cutoff`` (a reader at ``cutoff`` could not know it)."""
    if not _aware(cutoff):
        raise EnvelopeError("the cutoff must be an aware datetime")
    for k in CLOCKS:
        v = version.content["clocks"][k]["value"]
        if _aware(v) and v > cutoff:
            raise EnvelopeError(f"{version.event_id} version {version.version_id[:12]}: clocks.{k} {v.isoformat()} "
                                f"is after the cutoff {cutoff.isoformat()}")


# ------------------------------------------------------------------------------------------------ versions


@dataclass(frozen=True)
class EnvelopeVersion:
    """One immutable version of one event."""

    event_id: str
    version_id: str
    seq: int  # 1 for the first stored version
    supersedes: str | None  # the previous version's id
    content: Mapping[str, Any]

    def record(self) -> dict:
        return {"schema": ENVELOPE_SCHEMA, "event_id": self.event_id, "version_id": self.version_id,
                "seq": self.seq, "supersedes": self.supersedes, "content": canonical(self.content)}


@dataclass(frozen=True)
class EventHistory:
    """Every version of one event a reader may see, oldest first. ``status`` is the source's availability status
    at the read's cutoff (for the forward stores, the replay status); a history with no version has a status
    that says why."""

    event_id: str
    status: str
    versions: tuple[EnvelopeVersion, ...] = ()
    exclusion: str | None = None  # the selection exclusion the status gives, or None
    reason: str = ""  # why a history the source shows has no version (an invalid version), else empty

    @property
    def current(self) -> EnvelopeVersion | None:
        return self.versions[-1] if self.versions else None

    @property
    def revised(self) -> bool:
        return len(self.versions) > 1

    def record(self) -> dict:
        return {"event_id": self.event_id, "status": self.status, "exclusion": self.exclusion,
                "revised": self.revised, "reason": self.reason,
                "versions": [v.record() for v in self.versions]}


def history(event_id: str, contents: Sequence[Mapping[str, Any]], *, status: str,
            exclusion: str | None = None, cutoff: datetime | None = None) -> EventHistory:
    """The event's history from its contents in stored order (the caller orders them). Each content becomes one
    version; identical contents are one version (the first). Every version is checked (:func:`problems`), and
    against ``cutoff`` when given (:func:`check_known_by`)."""
    out: list[EnvelopeVersion] = []
    seen: set[str] = set()
    for c in contents:
        bad = problems(event_id, c)
        if bad:
            raise EnvelopeError(f"{event_id}: " + "; ".join(bad))
        vid = version_sha256(event_id, c)
        if vid in seen:
            continue
        seen.add(vid)
        v = EnvelopeVersion(event_id, vid, len(out) + 1, out[-1].version_id if out else None, c)
        if cutoff is not None:
            check_known_by(v, cutoff)
        out.append(v)
    return EventHistory(event_id, status, tuple(out), exclusion)


def is_prefix(earlier: EventHistory, later: EventHistory) -> bool:
    """Whether ``earlier``'s versions are the first versions of ``later``: history only grows."""
    n = len(earlier.versions)
    return [v.version_id for v in later.versions[:n]] == [v.version_id for v in earlier.versions]
