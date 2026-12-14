"""Clock 4 for forward D1 inputs: the replay rule over insert-only stores (#1129; design only).

``docs/research/d1-forward-visibility-receipts-v0.md`` designs durable-visibility receipts for the forward-D1
stores (``docs/research/d1-forward-receipts-ddl-v0.sql``): EDGAR filings, Tiingo daily bars and the daily
``security_master`` and company-list snapshots. It reuses G13's mechanism
(``intelligence/people_events_pipeline/visibility.py``), simplified because every D1 store is insert-only and
its rows never change. A receipt therefore binds row versions by id: it lists the rows of one key that a single
snapshot saw, and the database stamps ``visible_by`` after that snapshot.

This module is pure. Only the forward-D1 producers' write path and counting rules import it (a test names them).
It decides, for one key at a cutoff C (for D1, the deadline D), which stored versions a reader is proven to have
seen by C:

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

import hashlib
import itertools
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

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


#: The columns that make a row's version, per store. A row's ``row_sha256`` (for a snapshot, its ``body_sha256``)
#: hashes these and nothing else: observation metadata (retrieval and store clocks, producer, run, source URL,
#: response bytes, request ticker) never makes a second version. Prices are the raw fields; adjusted prices are
#: derived at read time, because Tiingo restates past adjusted prices after each dividend or split.
CONTENT_COLUMNS: dict[str, tuple[str, ...]] = {
    "d1_edgar_filings": ("accession", "form", "filer_ciks", "acceptance_utc", "items", "cover_12b", "filer_sic"),
    "d1_price_bars": ("perma_ticker", "session_date", "open", "close", "volume", "div_cash", "split_factor"),
}


_NUMERIC = frozenset({"open", "close", "volume", "div_cash", "split_factor"})
_CIK = re.compile(r"[0-9]{10}")
_ITEM = re.compile(r"[0-9]{1,2}\.[0-9]{2}")
_SIC = re.compile(r"[0-9]{4}")


class _Num(str):
    """A number in canonical decimal text; written unquoted, so it never equals a string of the same text."""


def _canon(value: Any, what: str) -> Any:
    if value is None or isinstance(value, str | bool):
        return value
    if isinstance(value, int | float | Decimal):
        d = Decimal(str(value))
        if not d.is_finite():
            raise ValueError(f"{what}: not a finite number")
        text = format(d, "f")  # exact: Decimal.normalize() would round past 28 significant digits
        if "." in text:
            text = text.rstrip("0").rstrip(".")
        return _Num("0" if text in ("-0", "0", "") else text)
    if isinstance(value, datetime):
        return _utc(value, what).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        if not all(isinstance(k, str) for k in value):
            raise TypeError(f"{what}: keys must be strings")
        return {k: _canon(v, f"{what}.{k}") for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_canon(v, f"{what}[]") for v in value]
    raise TypeError(f"{what}: unsupported type {type(value).__name__}")


def row_sha256(store: str, row: Mapping[str, Any]) -> str:
    """The canonical version hash of one stored row (``CONTENT_COLUMNS``).

    Canonical form: numbers as their shortest exact decimal text, dates ``YYYY-MM-DD``, instants in UTC with
    microseconds and ``Z``, filer CIKs (ten digits, zero-padded) and 8-K Items (``2.02``) checked, deduplicated
    and sorted, booleans and nulls kept, keys sorted, compact JSON, ASCII. A producer writes
    this hash and a reader recomputes it; a mismatch is ``INCONSISTENT``.
    """
    if store not in CONTENT_COLUMNS:
        raise ValueError(f"no row hash for store {store!r} (a snapshot's version is its body_sha256)")
    missing = [c for c in CONTENT_COLUMNS[store] if c not in row]
    if missing:
        raise ValueError(f"{store} row lacks {missing}")
    for c in CONTENT_COLUMNS[store]:
        if c in _NUMERIC and isinstance(row[c], bool):
            raise TypeError(f"{c}: a boolean is not a number")
    if store == "d1_edgar_filings":  # raw types, before canonical numbers (a str subclass) could pass for text
        for c in ("filer_ciks", "items"):
            if row[c] is not None and not all(type(v) is str for v in row[c]):
                raise ValueError(f"{c} must hold strings")
        if not isinstance(row["filer_sic"], Mapping) or not all(
                v is None or type(v) is str for v in row["filer_sic"].values()):
            raise ValueError("filer_sic values must be strings or null")
    if store == "d1_edgar_filings" and not isinstance(row["acceptance_utc"], datetime):
        raise TypeError("acceptance_utc must be a timezone-aware datetime")
    if store == "d1_price_bars" and (not isinstance(row["session_date"], date)
                                     or isinstance(row["session_date"], datetime)):
        raise TypeError("session_date must be a date")
    content = {c: _canon(Decimal(row[c]) if c in _NUMERIC and isinstance(row[c], str) else row[c], c)
               for c in CONTENT_COLUMNS[store]}
    if store == "d1_edgar_filings":
        ciks, items = content["filer_ciks"], content["items"]
        if not ciks or not all(isinstance(c, str) and _CIK.fullmatch(c) for c in ciks):
            raise ValueError("filer_ciks must be ten-digit zero-padded CIK strings")
        if items is not None and not all(isinstance(i, str) and _ITEM.fullmatch(i) for i in items):
            raise ValueError("items must be EDGAR item numbers such as '2.02'")
        sic = content["filer_sic"]
        if not isinstance(sic, dict) or set(sic) != set(ciks) or not all(
                v is None or (type(v) is str and _SIC.fullmatch(v)) for v in sic.values()):
            raise ValueError("filer_sic must map every filer CIK to a four-digit SIC string or null")
        content["filer_ciks"] = sorted(set(ciks))
        content["items"] = None if items is None else sorted(set(items))
    return _sha(content)


def snapshot_body(records: Iterable[Mapping[str, Any]]) -> bytes:
    """The canonical uncompressed body of a ``d1_snapshots`` row; its sha256 is the snapshot's ``body_sha256``.

    Each record is put in the canonical form ``row_sha256`` uses (numbers, dates, instants; booleans and nulls
    kept); a record is compact JSON with sorted keys; identical records count once; the records are sorted by
    that text and written as one JSON array. So the order a producer read them in, and a retry that read the same
    rows, never change the hash: only a changed record makes a second version. ``n_records`` is the count after
    that deduplication.

    Which columns a record carries, and its record-type tag (``security_master`` rows are ``{"t": "sm", ...}`` and
    ``{"t": "si", ...}`` as ``analysis/d1_universe.py`` reads them), are fixed by the snapshot producer's PR
    (readiness plan item 6) and checked by the independent reviewer who qualifies it. A date or instant is written
    as text, so within a record it equals a string of the same text: a producer writes each column with one type.
    """
    texts = sorted({_dump(_canon(dict(r), "record")) for r in records})
    return ("[" + ",".join(texts) + "]").encode("ascii")


def snapshot_body_sha256(records: Iterable[Mapping[str, Any]]) -> str:
    return hashlib.sha256(snapshot_body(records)).hexdigest()


def _dump(value: Any) -> str:
    """Compact JSON, keys sorted, ASCII; canonical numbers unquoted."""
    if isinstance(value, _Num):
        return str.__str__(value)
    if isinstance(value, dict):
        return "{" + ",".join(json.dumps(k, ensure_ascii=True) + ":" + _dump(value[k]) for k in sorted(value)) + "}"
    if isinstance(value, list):
        return "[" + ",".join(_dump(v) for v in value) + "]"
    return json.dumps(value, ensure_ascii=True)


def _sha(value: Any) -> str:
    return hashlib.sha256(_dump(value).encode("ascii")).hexdigest()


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
    content_ok: bool = True  # row_sha256 (a snapshot: body_sha256) recomputed from the stored content matches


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
    row_list = list(rows)
    by_id = {r.row_id: r for r in row_list}
    errs = _errors(receipts, by_id)
    if len(by_id) != len(row_list):
        errs.insert(0, "a row id appears more than once in the key's rows")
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
