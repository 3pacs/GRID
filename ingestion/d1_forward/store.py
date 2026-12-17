"""The write path shared by the forward-D1 producers (GRID #1129).

Design: ``docs/research/d1-forward-visibility-receipts-v0.md`` (the stores, the receipt, the replay rule) and
``docs/research/d1-forward-producers-v0.md`` (the producers). The tables exist in griddb (migration
``d1_forward_receipts_20261212``): three insert-only stores and ``d1_visibility_receipts``.

What this module does, and nothing else:

* **Connects as ``grid_d1_writer``**, the restricted role that holds only ``SELECT, INSERT`` on the four tables.
  The host, port and database are the service's ``DB_*``; the password is ``GRID_D1_WRITER_PASSWORD``, set by the
  operator and never printed. Every write transaction first checks that it really runs as that role, and that the
  role is not a superuser and cannot create roles or bypass row-level security (:func:`check_writer`). A producer
  never alters a table or a trigger: it has no statement that could.
* **Stores rows** with ``INSERT ... ON CONFLICT DO NOTHING`` (an identical re-observation is the same version) and
  returns, for every row, its ``row_id`` and the database-stamped ``stored_at``, whether it was new or already
  stored (:func:`store_rows`). The row hash is computed here, by ``analysis.d1_visibility.row_sha256``, never taken
  from the caller, so every producer writes the canonical version hash.
* **Receipts** keys in a new transaction whose first and only write is one ``INSERT ... SELECT``
  (:func:`receipt_keys`), after the rows' own transaction has committed, and **sweeps** every key with a row that
  no receipt has seen (:func:`sweep`).
* **Keeps a run record** (:class:`RunLog`): an append-only, hash-chained JSON-lines file per producer per New York
  date, holding every run's start and end, every stored row with its ``stored_at``, every receipt with its
  ``visible_by``, and every failure. So a late input, a failed capture or a postponed look can be audited from the
  file and the stores together.

``retrieved_at`` (clock 3) is read from the database clock just after a response arrives (:func:`db_now`), not
from the producer's host clock: it is then never after ``stored_at`` because of clock skew, and it is a later,
honest bound on the arrival.

All SQL is constant text with bound parameters.
"""

from __future__ import annotations

import fcntl
import gzip
import hashlib
import json
import os
import subprocess
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Self
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Connection, Engine

from analysis import d1_visibility as V

WRITER_ROLE = "grid_d1_writer"
ET = ZoneInfo("America/New_York")
GENESIS = "0" * 64
#: Keys per receipt transaction: one ``INSERT ... SELECT`` per chunk.
RECEIPT_CHUNK = 500


class D1StoreError(RuntimeError):
    """The producer may not write: wrong role, missing configuration, a malformed row."""


class Busy(D1StoreError):
    """Another run of the same producer holds its run lock."""


# ------------------------------------------------------------------------------------------------ connection


def writer_url(settings: Any = None) -> URL:
    """The ``grid_d1_writer`` URL from the service configuration. Refuses an empty password."""
    if settings is None:
        from config import settings as _settings

        settings = _settings
    password = getattr(settings, "GRID_D1_WRITER_PASSWORD", "") or ""
    if not password:
        raise D1StoreError("GRID_D1_WRITER_PASSWORD is not set: the D1 producers write only as grid_d1_writer")
    return URL.create("postgresql", username=WRITER_ROLE, password=password, host=settings.DB_HOST,
                      port=int(settings.DB_PORT), database=settings.DB_NAME)


def writer_engine(settings: Any = None) -> Engine:
    return create_engine(writer_url(settings), pool_pre_ping=True, pool_size=2, max_overflow=0)


def run_dir(settings: Any = None) -> Path:
    if settings is None:
        from config import settings as _settings

        settings = _settings
    root = getattr(settings, "GRID_D1_RUN_DIR", "") or ""
    if not root:
        raise D1StoreError("GRID_D1_RUN_DIR is not set: every D1 run keeps a run record")
    return Path(root)


_WHO = text("SELECT current_user AS who, r.rolsuper, r.rolcreaterole, r.rolbypassrls "
            "FROM pg_catalog.pg_roles r WHERE r.rolname = current_user")


def check_writer(conn: Connection) -> None:
    """Refuse unless this session runs as ``grid_d1_writer`` with none of the attributes that would make it the
    owner's equal (design §8). A read: it assigns no transaction id, so a receipt may follow it."""
    row = conn.execute(_WHO).mappings().one_or_none()
    if row is None or row["who"] != WRITER_ROLE:
        raise D1StoreError(f"D1 producers write only as {WRITER_ROLE}; this session runs as "
                           f"{None if row is None else row['who']!r}")
    if row["rolsuper"] or row["rolcreaterole"] or row["rolbypassrls"]:
        raise D1StoreError(f"{WRITER_ROLE} must not be a superuser, create roles or bypass row-level security")


def db_now(engine: Engine) -> datetime:
    """The database clock (``clock_timestamp()``), as an aware UTC instant."""
    with engine.connect() as conn:
        return conn.execute(text("SELECT pg_catalog.clock_timestamp()")).scalar_one().astimezone(UTC)


# ------------------------------------------------------------------------------------------------ keys


def key_of(store: str, row: Mapping[str, Any]) -> str:
    """A store's receipt key: the accession; ``<perma_ticker>|YYYY-MM-DD``; ``<kind>|YYYY-MM-DD``."""
    if store == "d1_edgar_filings":
        return str(row["accession"])
    if store == "d1_price_bars":
        return f"{row['perma_ticker']}|{_day(row['session_date'])}"
    if store == "d1_snapshots":
        return f"{row['kind']}|{_day(row['session_date'])}"
    raise D1StoreError(f"unknown D1 store {store!r}")


def _day(d: Any) -> str:
    if not isinstance(d, date) or isinstance(d, datetime):
        raise D1StoreError("session_date must be a date")
    return d.isoformat()


# ------------------------------------------------------------------------------------------------ inserts

_INSERT = {
    "d1_edgar_filings": text(
        "INSERT INTO d1_edgar_filings (accession, form, filer_ciks, acceptance_utc, items, cover_12b, filer_sic, "
        "source_url, body_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES (:accession, :form, "
        "CAST(:filer_ciks AS text[]), :acceptance_utc, CAST(:items AS text[]), CAST(:cover_12b AS jsonb), "
        "CAST(:filer_sic AS jsonb), :source_url, :body_sha256, :row_sha256, :retrieved_at, :producer_version, "
        ":run_id) ON CONFLICT (accession, row_sha256) DO NOTHING RETURNING row_id, stored_at"),
    "d1_price_bars": text(
        "INSERT INTO d1_price_bars (perma_ticker, request_ticker, session_date, open, close, volume, div_cash, "
        "split_factor, response_sha256, row_sha256, retrieved_at, producer_version, run_id) VALUES (:perma_ticker, "
        ":request_ticker, :session_date, :open, :close, :volume, :div_cash, :split_factor, :response_sha256, "
        ":row_sha256, :retrieved_at, :producer_version, :run_id) "
        "ON CONFLICT (perma_ticker, session_date, row_sha256) DO NOTHING RETURNING row_id, stored_at"),
    "d1_snapshots": text(
        "INSERT INTO d1_snapshots (kind, session_date, source_query_sha256, body, body_sha256, n_records, "
        "retrieved_at, producer_version, run_id) VALUES (:kind, :session_date, :source_query_sha256, :body, "
        ":body_sha256, :n_records, :retrieved_at, :producer_version, :run_id) "
        "ON CONFLICT (kind, session_date, body_sha256) DO NOTHING RETURNING row_id, stored_at"),
}
_EXISTING = {
    "d1_edgar_filings": text("SELECT row_id, stored_at FROM ONLY d1_edgar_filings "
                             "WHERE accession = :accession AND row_sha256 = :row_sha256"),
    "d1_price_bars": text("SELECT row_id, stored_at FROM ONLY d1_price_bars WHERE perma_ticker = :perma_ticker "
                          "AND session_date = :session_date AND row_sha256 = :row_sha256"),
    "d1_snapshots": text("SELECT row_id, stored_at FROM ONLY d1_snapshots WHERE kind = :kind "
                         "AND session_date = :session_date AND body_sha256 = :body_sha256"),
}
_COLUMNS = {
    "d1_edgar_filings": ("accession", "form", "filer_ciks", "acceptance_utc", "items", "cover_12b", "filer_sic",
                         "source_url", "body_sha256", "retrieved_at"),
    "d1_price_bars": ("perma_ticker", "request_ticker", "session_date", "open", "close", "volume", "div_cash",
                      "split_factor", "response_sha256", "retrieved_at"),
    "d1_snapshots": ("kind", "session_date", "source_query_sha256", "body", "body_sha256", "n_records",
                     "retrieved_at"),
}


@dataclass(frozen=True)
class Stored:
    """One row as the store holds it after a write: new, or an identical version already stored."""

    store: str
    key: str
    row_id: int
    stored_at: datetime
    version_sha256: str  # row_sha256, or a snapshot's body_sha256
    new: bool

    def record(self) -> dict:
        return {"store": self.store, "key": self.key, "row_id": self.row_id, "stored_at": _iso(self.stored_at),
                "version_sha256": self.version_sha256, "new": self.new}


def _params(store: str, row: Mapping[str, Any], producer_version: str, run_id: str) -> dict:
    missing = [c for c in _COLUMNS[store] if c not in row]
    if missing:
        raise D1StoreError(f"{store} row lacks {missing}")
    p = {c: row[c] for c in _COLUMNS[store]}
    if not isinstance(p["retrieved_at"], datetime) or p["retrieved_at"].tzinfo is None:
        raise D1StoreError("retrieved_at must be an aware datetime")
    p["producer_version"], p["run_id"] = producer_version, run_id
    if store == "d1_snapshots":
        body = p["body"]
        if not isinstance(body, bytes | bytearray):
            raise D1StoreError("a snapshot body is bytes (gzip of the canonical body)")
        if hashlib.sha256(gzip.decompress(bytes(body))).hexdigest() != p["body_sha256"]:
            raise D1StoreError("a snapshot's body_sha256 must hash its uncompressed body")
        p["body"] = bytes(body)
        return p
    p["row_sha256"] = V.row_sha256(store, row)  # canonical, never the caller's
    if store == "d1_edgar_filings":
        p["filer_ciks"] = list(p["filer_ciks"])
        p["items"] = None if p["items"] is None else list(p["items"])
        p["cover_12b"] = None if p["cover_12b"] is None else json.dumps(p["cover_12b"], sort_keys=True)
        p["filer_sic"] = json.dumps(dict(p["filer_sic"]), sort_keys=True)
    return p


def store_rows(engine: Engine, store: str, rows: Sequence[Mapping[str, Any]], *, producer_version: str,
               run_id: str) -> list[Stored]:
    """Insert ``rows`` into ``store`` in one transaction, as ``grid_d1_writer``. Returns one :class:`Stored` per
    row, in order: a new row, or the identical version already stored (``new`` false)."""
    if store not in _INSERT:
        raise D1StoreError(f"unknown D1 store {store!r}")
    params = [_params(store, r, producer_version, run_id) for r in rows]
    out: list[Stored] = []
    if not params:
        return out
    with engine.begin() as conn:
        check_writer(conn)
        for p, r in zip(params, rows, strict=True):
            got = conn.execute(_INSERT[store], p).one_or_none()
            new = got is not None
            if got is None:
                got = conn.execute(_EXISTING[store], p).one()
            version = p["body_sha256"] if store == "d1_snapshots" else p["row_sha256"]
            out.append(Stored(store, key_of(store, r), int(got[0]), got[1].astimezone(UTC), version, new))
    return out


# ------------------------------------------------------------------------------------------------ receipts

_RECEIPT = text(
    "INSERT INTO d1_visibility_receipts (store, key, producer_version, run_id) "
    "SELECT CAST(:store AS text), u.k, CAST(:producer_version AS text), CAST(:run_id AS text) "
    "FROM unnest(CAST(:keys AS text[])) AS u(k) ORDER BY u.k "
    "RETURNING receipt_id, store, key, snapshot_not_before, visible_by, seen_row_ids")

_UNRECEIPTED = {
    "d1_edgar_filings": text(
        "SELECT DISTINCT f.accession FROM ONLY d1_edgar_filings f WHERE NOT EXISTS (SELECT 1 FROM ONLY "
        "d1_visibility_receipts r WHERE r.store = 'd1_edgar_filings' AND r.key = f.accession "
        "AND f.row_id = ANY (r.seen_row_ids)) ORDER BY 1"),
    "d1_price_bars": text(
        "SELECT DISTINCT k.key FROM ONLY d1_price_bars f CROSS JOIN LATERAL (SELECT f.perma_ticker || '|' || "
        "pg_catalog.to_char(f.session_date, 'YYYY-MM-DD') AS key) k WHERE NOT EXISTS (SELECT 1 FROM ONLY "
        "d1_visibility_receipts r WHERE r.store = 'd1_price_bars' AND r.key = k.key "
        "AND f.row_id = ANY (r.seen_row_ids)) ORDER BY 1"),
    "d1_snapshots": text(
        "SELECT DISTINCT k.key FROM ONLY d1_snapshots f CROSS JOIN LATERAL (SELECT f.kind || '|' || "
        "pg_catalog.to_char(f.session_date, 'YYYY-MM-DD') AS key) k WHERE NOT EXISTS (SELECT 1 FROM ONLY "
        "d1_visibility_receipts r WHERE r.store = 'd1_snapshots' AND r.key = k.key "
        "AND f.row_id = ANY (r.seen_row_ids)) ORDER BY 1"),
}


@dataclass(frozen=True)
class ReceiptRow:
    receipt_id: int
    store: str
    key: str
    snapshot_not_before: datetime
    visible_by: datetime
    seen_row_ids: tuple[int, ...]

    def record(self) -> dict:
        return {"store": self.store, "key": self.key, "receipt_id": self.receipt_id,
                "snapshot_not_before": _iso(self.snapshot_not_before), "visible_by": _iso(self.visible_by),
                "seen_row_ids": list(self.seen_row_ids)}


def receipt_keys(engine: Engine, store: str, keys: Iterable[str], *, producer_version: str,
                 run_id: str) -> list[ReceiptRow]:
    """One receipt per key, ``RECEIPT_CHUNK`` keys per transaction. Each transaction's first and only write is the
    one ``INSERT ... SELECT``, as the receipt's first-write trigger requires; the database fills every evidence
    field. Call it only after the rows' own transaction has committed."""
    if store not in _UNRECEIPTED:
        raise D1StoreError(f"unknown D1 store {store!r}")
    todo = sorted(set(keys))
    out: list[ReceiptRow] = []
    for i in range(0, len(todo), RECEIPT_CHUNK):
        chunk = todo[i:i + RECEIPT_CHUNK]
        with engine.begin() as conn:
            check_writer(conn)
            rows = conn.execute(_RECEIPT, {"store": store, "keys": chunk, "producer_version": producer_version,
                                           "run_id": run_id}).mappings().all()
        out += [ReceiptRow(int(r["receipt_id"]), r["store"], r["key"], r["snapshot_not_before"].astimezone(UTC),
                           r["visible_by"].astimezone(UTC), tuple(int(x) for x in r["seen_row_ids"])) for r in rows]
    return out


def unreceipted_keys(engine: Engine, store: str) -> list[str]:
    """Every key of ``store`` with a row that no receipt of that key has seen."""
    if store not in _UNRECEIPTED:
        raise D1StoreError(f"unknown D1 store {store!r}")
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(_UNRECEIPTED[store])]


def sweep(engine: Engine, store: str, *, producer_version: str, run_id: str) -> list[ReceiptRow]:
    """At run start (design §5): receipt every key with a row no receipt has seen. A late receipt is honest: it
    only moves ``visible_by`` later."""
    return receipt_keys(engine, store, unreceipted_keys(engine, store), producer_version=producer_version,
                        run_id=run_id)


def store_and_receipt(engine: Engine, store: str, rows: Sequence[Mapping[str, Any]], log: RunLog) -> list[Stored]:
    """One chunk: store the rows (one transaction), log each, then receipt every key the chunk wrote (a new
    transaction) and log each receipt. A receipt failure is logged; the next run's sweep receipts the keys."""
    stored = store_rows(engine, store, rows, producer_version=log.producer_version, run_id=log.run_id)
    for s in stored:
        log.write("stored", **s.record())
    try:
        receipts = receipt_keys(engine, store, (s.key for s in stored), producer_version=log.producer_version,
                                run_id=log.run_id)
    except Exception as exc:  # noqa: BLE001 - recorded, and the next sweep receipts these keys
        log.write("failure", stage="receipt", store=store, keys=sorted({s.key for s in stored}),
                  error=type(exc).__name__, reason=_short(exc))
        return stored
    for r in receipts:
        log.write("receipt", **r.record())
    return stored


# ------------------------------------------------------------------------------------------------ run record


def _iso(t: datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _short(exc: BaseException) -> str:
    return " ".join(str(exc).split())[:500]


def _line_sha(body: Mapping[str, Any]) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                                     default=str).encode("ascii")).hexdigest()


class RunLog:
    """An append-only, hash-chained run record: ``<root>/<producer>/runs-<New York date>.jsonl``.

    Every line holds ``seq``, ``prev_sha256`` (the previous line's ``sha256``; the first line of a file has
    :data:`GENESIS`), ``kind``, the run's id and producer version, ``at`` (the producer's clock) and the fields
    given, and ``sha256`` over all of that. :func:`verify_chain` re-checks a file. Opening the log takes the
    producer's run lock (``<root>/<producer>/.lock``) for the life of the run, so one producer never runs twice at
    once and its lines never interleave; a second run raises :class:`Busy`.
    """

    def __init__(self, root: Path, producer: str, producer_version: str, run_id: str, *,
                 clock: Any = None) -> None:
        self.producer, self.producer_version, self.run_id = producer, producer_version, run_id
        self._clock = clock or (lambda: datetime.now(UTC))
        self.dir = Path(root) / producer
        self.dir.mkdir(parents=True, exist_ok=True)
        self._lock = open(self.dir / ".lock", "a")  # noqa: SIM115 - held for the run
        try:
            fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            self._lock.close()
            raise Busy(f"another {producer} run holds its run lock") from exc
        self.path = self.dir / f"runs-{self._clock().astimezone(ET).date().isoformat()}.jsonl"
        self._seq, self._prev = 0, GENESIS
        if self.path.exists():
            last = None
            for line in self.path.read_text(encoding="ascii").splitlines():
                if line.strip():
                    last = json.loads(line)
            if last is not None:
                self._seq, self._prev = int(last["seq"]), last["sha256"]
        self._fh = open(self.path, "a", encoding="ascii")  # noqa: SIM115 - closed by close()
        self.counts: dict[str, int] = {}
        #: ``failure`` lines written by this run, by stage (a run's status reads them: a receipt failure is PARTIAL)
        self.failure_stages: dict[str, int] = {}

    def write(self, kind: str, **fields: Any) -> dict:
        self._seq += 1
        body = {"seq": self._seq, "prev_sha256": self._prev, "kind": kind, "producer": self.producer,
                "producer_version": self.producer_version, "run_id": self.run_id, "at": _iso(self._clock()),
                **fields}
        body["sha256"] = _line_sha(body)
        self._fh.write(json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True, default=str)
                       + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._prev = body["sha256"]
        self.counts[kind] = self.counts.get(kind, 0) + 1
        if kind == "failure":
            stage = str(fields.get("stage"))
            self.failure_stages[stage] = self.failure_stages.get(stage, 0) + 1
        return body

    def close(self) -> None:
        self._fh.close()
        fcntl.flock(self._lock, fcntl.LOCK_UN)
        self._lock.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def verify_chain(path: Path) -> list[str]:
    """Why a run-record file is not an unbroken chain (empty when it is)."""
    errs: list[str] = []
    prev, seq = GENESIS, 0
    for n, line in enumerate(Path(path).read_text(encoding="ascii").splitlines(), start=1):
        if not line.strip():
            errs.append(f"line {n}: blank")
            continue
        body = json.loads(line)
        sha = body.pop("sha256", None)
        if _line_sha(body) != sha:
            errs.append(f"line {n}: sha256 does not hash the line")
        if body.get("prev_sha256") != prev:
            errs.append(f"line {n}: prev_sha256 does not name the previous line")
        if body.get("seq") != seq + 1:
            errs.append(f"line {n}: seq {body.get('seq')} after {seq}")
        prev, seq = sha, int(body.get("seq") or 0)
    return errs


def read_records(root: Path, producer: str, kinds: Iterable[str] | None = None) -> list[dict]:
    """Every line of a producer's run records, file by file in date order (for audits and status checks)."""
    want = None if kinds is None else set(kinds)
    out: list[dict] = []
    for path in sorted((Path(root) / producer).glob("runs-*.jsonl")):
        for line in path.read_text(encoding="ascii").splitlines():
            if line.strip():
                rec = json.loads(line)
                if want is None or rec.get("kind") in want:
                    out.append(rec)
    return out


def code_identity(paths: Iterable[str]) -> dict:
    """The sha256 of each named source file (repository-relative) and the checkout's revision, for a run's start
    line: a qualified producer version names reviewed code, and the run record shows which code ran."""
    root = Path(__file__).resolve().parents[2]
    files = {p: hashlib.sha256((root / p).read_bytes()).hexdigest() for p in sorted(set(paths))}
    try:
        rev = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True,
                             timeout=10, check=False).stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        rev = None
    return {"files_sha256": files, "revision": rev}
