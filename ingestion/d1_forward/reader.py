"""The strict replay of D1 store keys at a cutoff C (GRID #1129; receipts design §4, contract §10.9 rule 3).

A reader reads every row of each key, recomputes each row's version hash (a snapshot: its body's sha256), reads
every receipt of the key, and applies ``analysis.d1_visibility.visible_at`` with the reviewer-qualified producer
versions. A key with no row at all is ``missing``, which is not the same as ``NOT_VISIBLE`` (rows stored after C).

Two guards of the receipts design §9 sit here, not in ``d1_visibility`` (whose code the qualified collector and
capture name):

* **A row's own producer version** (R1 of the §10.7 qualification on #1129). ``visible_at`` checks the receipt's
  version. Every producer's start-of-run sweep receipts any unreceipted key of its stores under its own version,
  whatever version wrote the row. So a key is never ``VISIBLE`` on a seen row whose ``producer_version`` is not
  qualified: it reads ``UNPROVEN``, "until a qualified producer receipts them again".
* **A row whose hash cannot be computed** (R2). A ``row_sha256`` or a decompression that raises (a ``filer_sic``
  that does not cover the filer CIKs, say, which the CHECK does not catch) marks that row's content not
  consistent, so the key reads ``INCONSISTENT`` rather than the reader raising.

Reads only, as any role with ``SELECT`` on the four tables. All SQL is constant text with bound parameters.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from sqlalchemy import text

from analysis import d1_selection as S
from analysis import d1_visibility as V

MISSING = "missing"
#: Keys per query.
BATCH = 2000

_RECEIPTS = text("SELECT receipt_id, store, key, producer_version, snapshot_not_before, visible_by, seen_row_ids "
                 "FROM ONLY d1_visibility_receipts WHERE store = :store AND key = ANY (CAST(:keys AS text[]))")
_ROWS = {
    "d1_edgar_filings": text("SELECT * FROM ONLY d1_edgar_filings WHERE accession = ANY (CAST(:ids AS text[]))"),
    "d1_price_bars": text("SELECT * FROM ONLY d1_price_bars WHERE perma_ticker = ANY (CAST(:ids AS text[])) "
                          "AND session_date >= :a AND session_date <= :b"),
    "d1_snapshots": text("SELECT * FROM ONLY d1_snapshots WHERE kind = :kind AND session_date = :day"),
}


@dataclass(frozen=True)
class Read:
    """One key at the cutoff: its replay, and the content of the rows the replay proves visible."""

    key: str
    status: str  # a Visibility status, or MISSING
    rows: tuple[Mapping[str, Any], ...] = ()  # the visible versions, by row_id
    stored: tuple[Mapping[str, Any], ...] = ()  # every row of the key, by row_id (receipted or not, any time)
    reason: str = ""  # why the reader overrode ``visible_at`` (``UNQUALIFIED_ROW``), else empty

    @property
    def one(self) -> Mapping[str, Any] | None:
        """The one version available by the cutoff, or None."""
        return self.rows[0] if self.status == V.VISIBLE and len(self.rows) == 1 else None

    @property
    def exclusion(self) -> str | None:
        """The selection exclusion this key gives (rule 3), or None when exactly one version is available. A key
        with no row is ``missing``."""
        if self.status == MISSING:
            return MISSING
        if self.status == V.VISIBLE:
            return S.EXCLUDED_REVISED_INPUT if len(self.rows) > 1 else None
        return V.SELECTION_STATUS[self.status]


def _key(store: str, row: Mapping[str, Any]) -> str:
    if store == "d1_edgar_filings":
        return row["accession"]
    if store == "d1_price_bars":
        return f"{row['perma_ticker']}|{row['session_date'].isoformat()}"
    return f"{row['kind']}|{row['session_date'].isoformat()}"


UNQUALIFIED_ROW = "UNQUALIFIED_ROW"


def _content_ok(store: str, row: Mapping[str, Any]) -> bool:
    """Whether a row's stored version hash matches its content. A hash or decompression that raises is a row
    whose content is not consistent (R2), never an error of the read."""
    try:
        if store == "d1_snapshots":
            return hashlib.sha256(gzip.decompress(bytes(row["body"]))).hexdigest() == row["body_sha256"]
        return V.row_sha256(store, row) == row["row_sha256"]
    except Exception:  # noqa: BLE001 - any failure to recompute the hash is an inconsistent row
        return False


def _receipts(conn: Any, store: str, keys: Sequence[str]) -> dict[str, list[V.Receipt]]:
    out: dict[str, list[V.Receipt]] = defaultdict(list)
    for i in range(0, len(keys), BATCH):
        for r in conn.execute(_RECEIPTS, {"store": store, "keys": list(keys[i:i + BATCH])}).mappings():
            out[r["key"]].append(V.Receipt(r["receipt_id"], r["store"], r["key"], r["producer_version"],
                                           r["snapshot_not_before"], r["visible_by"], frozenset(r["seen_row_ids"])))
    return out


def _replay(store: str, keys: Iterable[str], rows: Mapping[str, list[Mapping]], receipts: Mapping[str, list],
            at: datetime, accepted: Iterable[str]) -> dict[str, Read]:
    accepted = tuple(accepted)
    out = {}
    for k in sorted(set(keys)):
        got = rows.get(k, [])
        if not got:
            out[k] = Read(k, MISSING)
            continue
        stored = [V.StoredRow(store, k, r["row_id"], r["stored_at"], _content_ok(store, r)) for r in got]
        vis = V.visible_at(receipts.get(k, []), stored, at, accepted_producers=accepted)
        by_id = {r["row_id"]: r for r in got}
        every = tuple(by_id[i] for i in sorted(by_id))
        if vis.status == V.VISIBLE and any(by_id[i]["producer_version"] not in accepted for i in vis.row_ids):
            out[k] = Read(k, V.UNPROVEN, (), every, UNQUALIFIED_ROW)  # R1: never VISIBLE on an unqualified row
            continue
        out[k] = Read(k, vis.status, tuple(by_id[i] for i in vis.row_ids), every)
    return out


def read_filings(engine: Any, accessions: Iterable[str], at: datetime, accepted: Iterable[str]) -> dict[str, Read]:
    keys = sorted(set(accessions))
    rows: dict[str, list[Mapping]] = defaultdict(list)
    with engine.connect() as conn:
        for i in range(0, len(keys), BATCH):
            for r in conn.execute(_ROWS["d1_edgar_filings"], {"ids": keys[i:i + BATCH]}).mappings():
                rows[r["accession"]].append(dict(r))
        receipts = _receipts(conn, "d1_edgar_filings", keys)
    return _replay("d1_edgar_filings", keys, rows, receipts, at, accepted)


def read_bars(engine: Any, ids: Iterable[str], first: date, last: date, sessions: Iterable[date], at: datetime,
              accepted: Iterable[str]) -> dict[str, dict[date, Read]]:
    """Every key ``<id>|<session>`` for ``sessions`` within ``first`` .. ``last``, by id and session."""
    ids = sorted(set(ids))
    days = [d for d in sorted(set(sessions)) if first <= d <= last]
    keys = [f"{i}|{d.isoformat()}" for i in ids for d in days]
    rows: dict[str, list[Mapping]] = defaultdict(list)
    with engine.connect() as conn:
        for i in range(0, len(ids), BATCH):
            for r in conn.execute(_ROWS["d1_price_bars"], {"ids": ids[i:i + BATCH], "a": first, "b": last}).mappings():
                rows[_key("d1_price_bars", r)].append(dict(r))
        # every key with a row is replayed too, a non-session day included
        keys = sorted(set(keys) | set(rows))
        receipts = _receipts(conn, "d1_price_bars", keys)
    out: dict[str, dict[date, Read]] = defaultdict(dict)
    for k, read in _replay("d1_price_bars", keys, rows, receipts, at, accepted).items():
        ident, day = k.rsplit("|", 1)
        out[ident][date.fromisoformat(day)] = read
    return out


def read_snapshot(engine: Any, kind: str, session: date, at: datetime, accepted: Iterable[str]) -> Read:
    key = f"{kind}|{session.isoformat()}"
    with engine.connect() as conn:
        rows = [dict(r) for r in conn.execute(_ROWS["d1_snapshots"], {"kind": kind, "day": session}).mappings()]
        receipts = _receipts(conn, "d1_snapshots", [key])
    return _replay("d1_snapshots", [key], {key: rows} if rows else {}, receipts, at, accepted)[key]


def snapshot_records(row: Mapping[str, Any]) -> list[dict]:
    return json.loads(gzip.decompress(bytes(row["body"])))
