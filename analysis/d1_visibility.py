"""Clock 4 for forward D1 inputs: the replay rule over insert-only stores (#1129; design only).

``docs/research/d1-forward-visibility-receipts-v0.md`` designs durable-visibility receipts for the forward-D1
stores (``docs/research/d1-forward-receipts-ddl-v0.sql``): EDGAR filings, Tiingo daily bars and the daily
``security_master`` and company-list snapshots. It reuses G13's mechanism
(``intelligence/people_events_pipeline/visibility.py``), simplified because every D1 store is insert-only and
its rows never change. A receipt therefore binds row versions by id: it lists the rows of one key that a single
snapshot saw, and the database stamps ``visible_by`` after that snapshot.

This module is pure and imported by nothing (a test checks). It decides, for one key at a cutoff C (for D1, the
deadline D), which stored versions a reader is proven to have seen by C:

1. no row of the key was stored by C → ``NOT_VISIBLE``;
2. of the receipts with ``visible_by <= C`` from accepted producers, the one that saw the most rows is chosen;
   none → ``UNPROVEN``;
3. strict mode (the default): a row stored by C that the chosen receipt did not see → ``AMBIGUOUS``, since it may
   have committed by C;
4. otherwise ``VISIBLE``, with exactly the seen rows. One row is one version; more than one means the input was
   revised before C, and the caller (``analysis.d1_selection``) excludes the event as ``EXCLUDED_REVISED_INPUT``.

Malformed evidence fails closed as ``INCONSISTENT``: receipts for two keys, a seen row not in the key, a seen row
stored after its receipt's ``visible_by``, ``snapshot_not_before`` after ``visible_by``, a row whose content no
longer hashes to its ``row_sha256``, or two receipts whose seen sets are not nested.

Why it is sound (G13 design §4.1): every seen row had committed before its receipt's snapshot, which was taken
before ``visible_by``; so with ``visible_by <= C`` every row the answer reflects was visible by C, whatever the
write clocks say. Strict mode is also exact, because a row cannot commit before its transaction starts and
``stored_at`` is that start, stamped by the database.
"""

from __future__ import annotations

import itertools
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

VISIBLE = "VISIBLE"
NOT_VISIBLE = "NOT_VISIBLE"
UNPROVEN = "UNPROVEN"
AMBIGUOUS = "AMBIGUOUS"
INCONSISTENT = "INCONSISTENT"
STATUSES = (VISIBLE, NOT_VISIBLE, UNPROVEN, AMBIGUOUS, INCONSISTENT)
STORES = ("d1_edgar_filings", "d1_price_bars", "d1_snapshots")

#: How each replay status maps to the D1 selection statuses (proposed; revision 10 adopts it). Every one of them
#: counts as an exclusion under §5.3 and §5.4 rule 1.
SELECTION_STATUS = {
    NOT_VISIBLE: "EXCLUDED_LATE_INPUT",
    UNPROVEN: "EXCLUDED_UNKNOWN_AVAILABILITY",
    AMBIGUOUS: "EXCLUDED_UNKNOWN_AVAILABILITY",
    INCONSISTENT: "EXCLUDED_UNKNOWN_AVAILABILITY",
}


def _utc(value: datetime, what: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError(f"{what} must be a timezone-aware datetime")
    return value.astimezone(UTC)


@dataclass(frozen=True)
class StoredRow:
    """One row of a key as the live store holds it. ``content_ok`` is the reader's check that the row's
    canonical content still hashes to its stored ``row_sha256``."""

    store: str
    key: str
    row_id: int
    stored_at: datetime
    content_ok: bool = True


@dataclass(frozen=True)
class Receipt:
    receipt_id: int
    store: str
    key: str
    producer_version: str
    snapshot_not_before: datetime
    visible_by: datetime
    seen_row_ids: frozenset[int]


@dataclass(frozen=True)
class Visibility:
    status: str
    row_ids: tuple[int, ...] = ()
    receipt_id: int | None = None
    reason: str = ""

    @property
    def revised(self) -> bool:
        """More than one version visible by the cutoff: the input was revised before it."""
        return self.status == VISIBLE and len(self.row_ids) > 1


def _errors(receipts: list[Receipt], rows: dict[int, StoredRow]) -> list[str]:
    errs: list[str] = []
    keys = {(r.store, r.key) for r in receipts} | {(r.store, r.key) for r in rows.values()}
    if len(keys) > 1:
        errs.append(f"rows or receipts for more than one key: {sorted(keys)}")
    for r in rows.values():
        if r.store not in STORES:
            errs.append(f"unknown store {r.store!r}")
        if not r.content_ok:
            errs.append(f"row {r.row_id}: content does not hash to its row_sha256")
    for rc in receipts:
        tag = f"receipt {rc.receipt_id}"
        nb, vb = _utc(rc.snapshot_not_before, f"{tag} snapshot_not_before"), _utc(rc.visible_by, f"{tag} visible_by")
        if nb > vb:
            errs.append(f"{tag}: snapshot_not_before after visible_by")
        if not rc.seen_row_ids:
            errs.append(f"{tag}: saw no row")
        for i in sorted(rc.seen_row_ids):
            if i not in rows:
                errs.append(f"{tag}: seen row {i} is not a row of the key")
            elif _utc(rows[i].stored_at, f"row {i} stored_at") > vb:
                errs.append(f"{tag}: seen row {i} was stored after visible_by (clock stepped back)")
    for small, large in itertools.pairwise(sorted((rc.seen_row_ids for rc in receipts), key=len)):
        if not small <= large:
            errs.append("receipt snapshots are not nested (two snapshots saw incomparable row sets)")
            break
    return errs


def visible_at(receipts: Iterable[Receipt], rows: Iterable[StoredRow], as_of: datetime, *,
               accepted_producers: Iterable[str], strict: bool = True) -> Visibility:
    """The versions of one key a reader at ``as_of`` is proven to have seen (module docstring).

    ``rows`` must be every row of the key in the live store: the stores are insert-only, so the list is complete.
    ``accepted_producers`` has no default: the caller names the reviewer-qualified producer versions, and receipts
    from any other producer are ignored.
    """
    as_of = _utc(as_of, "as_of")
    accepted = frozenset(accepted_producers)
    receipts = [r for r in receipts if r.producer_version in accepted]
    by_id = {r.row_id: r for r in rows}
    errs = _errors(receipts, by_id)
    if errs:
        return Visibility(INCONSISTENT, reason="; ".join(errs))
    stored = sorted(i for i, r in by_id.items() if _utc(r.stored_at, f"row {i} stored_at") <= as_of)
    proven = [r for r in receipts if _utc(r.visible_by, "visible_by") <= as_of]
    if not proven:
        if not stored:
            return Visibility(NOT_VISIBLE, reason="no row of this key was stored by as_of")
        return Visibility(UNPROVEN, reason="no visibility receipt at or before as_of")
    chosen = max(proven, key=lambda r: (len(r.seen_row_ids), r.receipt_id))
    unseen = [i for i in stored if i not in chosen.seen_row_ids]
    if strict and unseen:
        return Visibility(AMBIGUOUS, receipt_id=chosen.receipt_id,
                          reason=f"rows {unseen} were stored by as_of and are not in receipt {chosen.receipt_id}")
    return Visibility(VISIBLE, row_ids=tuple(sorted(chosen.seen_row_ids)), receipt_id=chosen.receipt_id)
