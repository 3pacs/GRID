"""The common evidence envelope for business events (GRID #1130; research only).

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
dropped. Only an identical re-observation of the version just before it is the same version: a version that
returns after a different one (A, B, A) is a third version (review note 2 on #1742). A cancellation or amendment
is itself a version (or, for a source that files it separately, its own event whose ``relation`` names the event
it amends).

**Links are dated records beside the versions** (slice 2). What GRID learns about an event later than its source
row, such as the security the identity run links its filers to at the deadline D, is a :class:`Link`: its kind,
the ids it names (possibly none, with the basis saying why), its basis, the instant GRID knew it (``known_at``,
with a basis), what it is effective for, and the exact record it came from. A link never changes a version, so a
version id read before the link exists is the same after it, and history stays a prefix of later history. A link
is content-addressed (``link_id``) like a version.

**What a link is** (#1130 item 2). Each kind has one class (:data:`LINK_CLASS`): observed in the source, joined
from reference data, ownership, financing, or merely inferred. A link has a source record, the instant it was known,
what it is effective for, and a basis that says how strong it is. A read at C uses only links known by C, so history
never sees a relationship discovered later. A link is never causal evidence by itself.

**Point in time.** :func:`check_known_by` refuses a version with a clock after the read's cutoff, and
:func:`check_link_known_by` a link known after it. Clock 1 (event time) is exempt: a filing may announce an event
dated after the cutoff, and that date is known at the cutoff (review note 3 on #1742). The adapter reads only
versions that the store proves visible by the cutoff, so the check is a second guard, as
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
#: Clocks every version carries (value and basis). ``first_public``, ``retrieved`` and ``stored`` must have a
#: value. All but ``event_time`` must be at or before a read's cutoff.
CLOCKS = ("event_time", "first_public", "retrieved", "stored")
KNOWN_CLOCKS = ("first_public", "retrieved", "stored")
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
    """Refuse a version whose availability, retrieval or store clock is after ``cutoff`` (a reader at ``cutoff``
    could not know it). Clock 1 may be later: it dates the event, not GRID's knowledge of it."""
    if not _aware(cutoff):
        raise EnvelopeError("the cutoff must be an aware datetime")
    for k in KNOWN_CLOCKS:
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
    links: tuple[Link, ...] = ()  # dated records beside the versions (security links, ...), oldest known first
    listing: str = ""  # how the read knew the event existed by its cutoff (the adapter's listing basis)

    @property
    def current(self) -> EnvelopeVersion | None:
        return self.versions[-1] if self.versions else None

    @property
    def revised(self) -> bool:
        return len(self.versions) > 1

    def links_of(self, kind: str) -> tuple[Link, ...]:
        return tuple(x for x in self.links if x.kind == kind)

    def record(self) -> dict:
        return {"event_id": self.event_id, "status": self.status, "exclusion": self.exclusion,
                "revised": self.revised, "reason": self.reason,
                "listing": self.listing, "versions": [v.record() for v in self.versions],
                "links": [x.record() for x in self.links]}


def history(event_id: str, contents: Sequence[Mapping[str, Any]], *, status: str,
            exclusion: str | None = None, cutoff: datetime | None = None) -> EventHistory:
    """The event's history from its contents in stored order (the caller orders them). Each content becomes one
    version, except a content identical to the one just before it, which is the same version re-observed. A
    content that returns after a different one is a new version (A, B, A is three). Every version is checked
    (:func:`problems`), and against ``cutoff`` when given (:func:`check_known_by`)."""
    out: list[EnvelopeVersion] = []
    for c in contents:
        bad = problems(event_id, c)
        if bad:
            raise EnvelopeError(f"{event_id}: " + "; ".join(bad))
        vid = version_sha256(event_id, c)
        if out and out[-1].version_id == vid:
            continue
        v = EnvelopeVersion(event_id, vid, len(out) + 1, out[-1].version_id if out else None, c)
        if cutoff is not None:
            check_known_by(v, cutoff)
        out.append(v)
    return EventHistory(event_id, status, tuple(out), exclusion)


def is_prefix(earlier: EventHistory, later: EventHistory) -> bool:
    """Whether ``earlier``'s versions are the first versions of ``later``: history only grows."""
    n = len(earlier.versions)
    return [v.version_id for v in later.versions[:n]] == [v.version_id for v in earlier.versions]


# ------------------------------------------------------------------------------------------------ links

#: Link kinds. ``SECURITY``: the security an event's filers are linked to. ``EVENT_TIME``: clock 1 read later from
#: the source's own bytes (``effective.value`` is the event date, or None with the basis saying why). ``AMENDS``: the
#: earlier event an amendment is taken to amend (``ids``), with the basis of that inference. ``AMENDED_BY``: the same
#: inference seen from the original, so the original's own history knows an amendment may name it.
SECURITY = "SECURITY"
EVENT_TIME = "EVENT_TIME"
AMENDS = "AMENDS"
AMENDED_BY = "AMENDED_BY"
LINK_KINDS = (SECURITY, EVENT_TIME, AMENDS, AMENDED_BY)
LINK_REQUIRED = ("ids", "basis", "known_at", "known_at_basis", "effective", "source")

#: What kind of relationship a link records (#1130 item 2). ``OBSERVED``: read from the source document itself.
#: ``REFERENCE``: joined from reference data as of a date (the security master an issuer's filers map to). ``OWNERSHIP``
#: and ``FINANCING``: a holding or a lending relationship, observed in a filing; no v1 link is either (D0 §5.1 leaves
#: business, ownership and financing relationships out of D1 v1), and the names are reserved so no link claims them
#: loosely. ``INFERRED``: a rule's candidate, never observed. The class follows from the kind, so it is not part of a
#: link's body and does not change its id.
OBSERVED = "OBSERVED"
REFERENCE = "REFERENCE"
OWNERSHIP = "OWNERSHIP"
FINANCING = "FINANCING"
INFERRED = "INFERRED"
LINK_CLASSES = (OBSERVED, REFERENCE, OWNERSHIP, FINANCING, INFERRED)
LINK_CLASS = {SECURITY: REFERENCE, EVENT_TIME: OBSERVED, AMENDS: INFERRED, AMENDED_BY: INFERRED}


@dataclass(frozen=True)
class Link:
    """One dated record of what GRID learned about an event after its source row (module docstring)."""

    link_id: str
    kind: str
    subject: str  # the event id
    body: Mapping[str, Any]

    @property
    def ids(self) -> tuple[str, ...]:
        return tuple(self.body["ids"])

    @property
    def known_at(self) -> datetime:
        return self.body["known_at"]

    @property
    def link_class(self) -> str:
        return LINK_CLASS[self.kind]

    def record(self) -> dict:
        return {"schema": ENVELOPE_SCHEMA, "link_id": self.link_id, "kind": self.kind, "class": self.link_class,
                "subject": self.subject, "body": canonical(self.body)}


def link_problems(kind: str, subject: str, body: Mapping[str, Any]) -> list[str]:
    """Why ``body`` is not a valid ``kind`` link of the event ``subject`` (empty when it is)."""
    out: list[str] = []
    if kind not in LINK_KINDS:
        out.append(f"link kind must be one of {list(LINK_KINDS)}")
    if not isinstance(subject, str) or ":" not in subject:
        out.append("a link's subject is an event id '<source>:<key>'")
    missing = [k for k in LINK_REQUIRED if k not in body]
    if missing:
        return out + [f"link lacks {missing}"]
    if not isinstance(body["ids"], list | tuple) or any(not isinstance(i, str) or ":" not in i for i in body["ids"]):
        out.append("link ids are a list of '<scheme>:<value>'")
    for k in ("basis", "known_at_basis"):
        if not body[k]:
            out.append(f"link {k} is empty")
    if not _aware(body["known_at"]):
        out.append("link known_at needs an aware datetime")
    eff = body["effective"]
    if not isinstance(eff, Mapping) or "value" not in eff or not eff.get("basis"):
        out.append("link effective must be {'value': ..., 'basis': <named>}")
    if not isinstance(body["source"], Mapping) or not body["source"]:
        out.append("link source names the record it came from")
    try:
        canonical(body)
    except EnvelopeError as exc:
        out.append(str(exc))
    return out


def link(kind: str, subject: str, body: Mapping[str, Any]) -> Link:
    """A checked, content-addressed link."""
    bad = link_problems(kind, subject, body)
    if bad:
        raise EnvelopeError(f"{subject} {kind} link: " + "; ".join(bad))
    payload = {"schema": ENVELOPE_SCHEMA, "kind": kind, "subject": subject, "body": canonical(body)}
    lid = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
                         .encode("ascii")).hexdigest()
    return Link(lid, kind, subject, body)


def check_link_known_by(x: Link, cutoff: datetime) -> None:
    """Refuse a link GRID knew only after ``cutoff``."""
    if not _aware(cutoff):
        raise EnvelopeError("the cutoff must be an aware datetime")
    if x.known_at > cutoff:
        raise EnvelopeError(f"{x.subject} {x.kind} link {x.link_id[:12]}: known_at {x.known_at.isoformat()} is "
                            f"after the cutoff {cutoff.isoformat()}")
