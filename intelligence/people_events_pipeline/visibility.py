"""Clock-4 visibility receipts for ``people_events``: the state hash and the replay rule (gap G13).

DESIGN SCAFFOLDING ONLY. Nothing imports this module. Nothing produces receipts, and the receipt table it
describes does not exist. Design: ``docs/research/d0-g13-visibility-receipts-v0.md``. Contract
``d0-contract-v0`` section 2.1, clock 4: a receipt prototype is not a qualified producer, so this module
qualifies nothing and admits nothing.

What a receipt is (design section 3)
------------------------------------
A durable, exact-version, post-commit visibility receipt is one row written by the database, in a
transaction separate from the write it covers, for one act key ``(channel, dedup_key)``. It holds:

* ``states``: every ``people_events`` row of the key as that receipt's snapshot saw it, reduced to
  ``STATE_COLUMNS`` (what a reader can see change), canonicalised and hashed (``state_sha256``);
* ``seen_row_ids`` / ``seen_revision_ids``: exactly which writes (row inserts and logged
  ``people_event_revisions`` updates) that snapshot saw;
* ``visible_by``: a clock read after the snapshot was taken. Every seen write had committed before it, so it
  is an upper bound on the commit, never a pre-commit clock.

The replay rule (``visible_at``)
--------------------------------
Receipts from a ``producer_version`` outside ``accepted_producers`` (the reviewer-qualified list) are ignored
first: a defective producer is retired by leaving it off the list, never by editing receipts.

At decision cutoff ``as_of``, pick the receipt with the largest seen set among those with
``visible_by <= as_of``. Its states are the key's version, then the existing PIT rule applies
(``known_at <= as_of``, not superseded or retracted).

Strict mode (the admission default) also returns ``AMBIGUOUS`` when any write the chosen receipt did not see
had started by ``as_of`` (``written_not_before <= as_of``): that write may have committed by then. A write
cannot commit before it started (``ingested_at`` is the transaction start; a revision's ``recorded_at`` is a
pre-commit statement clock), so when no such write exists the chosen receipt's states are exactly what a
reader at ``as_of`` saw. Lenient mode answers from the chosen receipt anyway: stale, never look-ahead.

Receipts qualify only rows visible before a forward decision. For inputs retrieved after the fact, clock 4 is
a status line on the input in the D0 manifest, not a receipt and not a gap (owner ruling 2026-12-11 on #1129;
``analysis.d0_manifest.clock4_status_line_errors``).

This module is pure: no I/O, no database, no clock reads.
"""

from __future__ import annotations

import hashlib
import itertools
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

#: The columns a reader can see change on a stored row: every column ``people_events_guard`` (migration
#: ``people_events_v2_20261001``) leaves mutable, ``confidence`` included. The guard keeps the descriptive
#: columns immutable; ``id`` and ``content_hash`` bind them.
STATE_COLUMNS = (
    "id", "channel", "dedup_key", "known_at", "known_at_basis", "actor_id", "actor_id_basis", "entity_cik",
    "security_id", "echo_of", "source_refs", "n_sources", "n_source_rows", "confidence", "content_hash",
    "superseded_at", "superseded_by", "retracted_at", "retraction_reason",
)
TIME_COLUMNS = frozenset({"known_at", "superseded_at", "retracted_at"})
INT_COLUMNS = frozenset({"id", "echo_of", "n_sources", "n_source_rows", "superseded_by"})

VISIBLE = "VISIBLE"
NOT_VISIBLE = "NOT_VISIBLE"
UNPROVEN = "UNPROVEN"
AMBIGUOUS = "AMBIGUOUS"
INCONSISTENT = "INCONSISTENT"
STATUSES = (VISIBLE, NOT_VISIBLE, UNPROVEN, AMBIGUOUS, INCONSISTENT)

WRITE_KINDS = ("row", "revision")


def _utc(value: Any, what: str) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime):
        raise ValueError(f"{what}: expected a datetime, got {type(value).__name__}")
    if value.tzinfo is None:
        raise ValueError(f"{what}: naive datetime refused (clocks are timezone-aware UTC)")
    return value.astimezone(timezone.utc)


def _iso(value: Any, what: str) -> str | None:
    return None if value is None else _utc(value, what).isoformat(timespec="microseconds")


def _refs(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        value = json.loads(value)
    out = set()
    for ref in value:
        if isinstance(ref, Mapping):
            out.add(f"{ref.get('source', ref.get('source_type'))}|{ref.get('source_record_id')}")
        else:
            out.add(str(ref))
    return sorted(out)


def canonical_state(row: Mapping[str, Any]) -> dict[str, Any]:
    """One stored row reduced to ``STATE_COLUMNS`` in canonical form. Idempotent on its own output."""
    missing = [c for c in STATE_COLUMNS if c not in row]
    if missing:
        raise ValueError(f"state is missing columns {missing}")
    out: dict[str, Any] = {}
    for col in STATE_COLUMNS:
        value = row[col]
        if col in TIME_COLUMNS:
            out[col] = _iso(value, col)
        elif col == "source_refs":
            out[col] = _refs(value)
        elif col in INT_COLUMNS:
            out[col] = None if value is None else int(value)
        else:
            out[col] = None if value is None else str(value)
    if out["known_at"] is None:
        raise ValueError("state has no known_at")
    return out


def state_sha256(row: Mapping[str, Any]) -> str:
    """sha256 of the canonical state: sorted keys, compact separators, UTF-8."""
    blob = json.dumps(canonical_state(row), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def key_state_sha256(states: Iterable[Mapping[str, Any]]) -> str:
    """sha256 over one key's row states, in id order: the receipt's exact-version binding."""
    rows = sorted((canonical_state(s) for s in states), key=lambda s: s["id"])
    blob = "\n".join(f"{s['id']}:{state_sha256(s)}" for s in rows)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Write:
    """One write to a key: a row insert (``ingested_at``) or a logged update (revision ``recorded_at``).

    ``written_not_before`` is a clock read before the write committed, so the commit is never earlier.
    """

    kind: str
    id: int
    written_not_before: datetime


@dataclass(frozen=True)
class ReceiptBatch:
    """One visibility receipt for one key, as the database would store it.

    The database stores ``states``, not a hash. ``key_state_sha256`` is the hash cited for this receipt (in a
    manifest or coverage receipt); ``visible_at`` checks it against ``states``, so the check means something
    only when the hash comes from such a citation rather than being recomputed from the same states.
    """

    receipt_id: int
    producer_version: str
    channel: str
    dedup_key: str
    snapshot_not_before: datetime
    visible_by: datetime
    states: tuple[Mapping[str, Any], ...]
    seen_row_ids: frozenset[int]
    seen_revision_ids: frozenset[int]
    key_state_sha256: str

    def seen(self) -> frozenset[tuple[str, int]]:
        return frozenset({("row", i) for i in self.seen_row_ids} | {("revision", i) for i in self.seen_revision_ids})


@dataclass(frozen=True)
class Visibility:
    status: str
    state: dict[str, Any] | None = None
    receipt_id: int | None = None
    reason: str = ""


def _receipt_errors(batches: list[ReceiptBatch], writes: dict[tuple[str, int], Write]) -> list[str]:
    errs: list[str] = []
    keys = {(b.channel, b.dedup_key) for b in batches}
    if len(keys) > 1:
        errs.append(f"receipts for more than one key: {sorted(keys)}")
    for b in batches:
        tag = f"receipt {b.receipt_id}"
        try:
            nb = _utc(b.snapshot_not_before, f"{tag} snapshot_not_before")
            vb = _utc(b.visible_by, f"{tag} visible_by")
            states = [canonical_state(s) for s in b.states]
            digest = key_state_sha256(states)
        except ValueError as exc:
            errs.append(f"{tag}: {exc}")
            continue
        if nb > vb:
            errs.append(f"{tag}: snapshot_not_before after visible_by")
        if digest != b.key_state_sha256:
            errs.append(f"{tag}: key_state_sha256 does not match its states")
        if {s["id"] for s in states} != set(b.seen_row_ids) or len(states) != len(b.seen_row_ids):
            errs.append(f"{tag}: states are not exactly the seen rows")
        for s in states:
            if (s["channel"], s["dedup_key"]) != (b.channel, b.dedup_key):
                errs.append(f"{tag}: state {s['id']} belongs to another key")
            for end in ("superseded_at", "retracted_at"):
                if s[end] is not None and _utc(s[end], end) > vb:
                    errs.append(f"{tag}: state {s['id']} {end} after visible_by")
        for w in b.seen():
            if w not in writes:
                errs.append(f"{tag}: seen write {w} is not in the key's write list")
            elif _utc(writes[w].written_not_before, f"write {w}") > vb:
                errs.append(f"{tag}: seen write {w} started after visible_by (clock stepped back)")
    seen_sets = sorted((b.seen() for b in batches), key=len)
    for small, large in itertools.pairwise(seen_sets):
        if not small <= large:
            errs.append("receipt snapshots are not nested (two snapshots saw incomparable write sets)")
            break
    return errs


def visible_at(batches: Iterable[ReceiptBatch], writes: Iterable[Write], as_of: datetime, *,
               accepted_producers: Iterable[str], strict: bool = True) -> Visibility:
    """The version of one key a reader at ``as_of`` is proven to have seen (module docstring).

    ``writes`` must list every row and every logged revision of the key, from the live tables: rows and
    revisions are never deleted, so the list is complete. ``accepted_producers`` has no default: a caller
    must name the qualified producer versions; receipts from any other producer are ignored.
    """
    as_of = _utc(as_of, "as_of")
    accepted = frozenset(accepted_producers)
    batches = [b for b in batches if b.producer_version in accepted]
    write_list = list(writes)
    for w in write_list:
        if w.kind not in WRITE_KINDS:
            raise ValueError(f"unknown write kind {w.kind!r}")
    by_id = {(w.kind, w.id): w for w in write_list}
    errs = _receipt_errors(batches, by_id)
    if errs:
        return Visibility(INCONSISTENT, reason="; ".join(errs))

    proven = [b for b in batches if _utc(b.visible_by, "visible_by") <= as_of]
    started = [w for w in write_list if _utc(w.written_not_before, "written_not_before") <= as_of]
    if not proven:
        if not started:
            return Visibility(NOT_VISIBLE, reason="no write to this key had started by as_of")
        return Visibility(UNPROVEN, reason="no visibility receipt at or before as_of")
    chosen = max(proven, key=lambda b: (len(b.seen()), b.receipt_id))
    unseen = sorted((w.kind, w.id) for w in started if (w.kind, w.id) not in chosen.seen())
    if strict and unseen:
        return Visibility(AMBIGUOUS, receipt_id=chosen.receipt_id,
                          reason=f"writes {unseen} started by as_of and are not in receipt {chosen.receipt_id}")

    states = [canonical_state(s) for s in chosen.states]
    current = [s for s in states if s["superseded_at"] is None and s["retracted_at"] is None]
    if len(current) > 1:
        return Visibility(INCONSISTENT, receipt_id=chosen.receipt_id,
                          reason=f"receipt {chosen.receipt_id} shows {len(current)} current versions")
    if not current:
        return Visibility(NOT_VISIBLE, receipt_id=chosen.receipt_id, reason="no current version (superseded or retracted)")
    state = current[0]
    if _utc(state["known_at"], "known_at") > as_of:
        return Visibility(NOT_VISIBLE, receipt_id=chosen.receipt_id, reason="known_at after as_of")
    return Visibility(VISIBLE, state=state, receipt_id=chosen.receipt_id)
