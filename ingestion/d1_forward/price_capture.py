"""Forward D1 price capture: Tiingo daily bars by permanent id for every universe candidate (GRID #1129).

Readiness plan §5 step 4 (``docs/research/d1-forward-readiness-plan-v0.md``); contract §10.9 rules 3, 5, 7, 8 and
9; review notes ``docs/research/d1-forward-producers-v0.md`` §3. It writes only through
``ingestion/d1_forward/store.py``, as ``grid_d1_writer``, into ``d1_price_bars`` and ``d1_snapshots``, with
durable-visibility receipts, and keeps a hash-chained run record.

**What one run captures.**

* **The company list** (``/tiingo/fundamentals/meta``), once per session: the ``company_list`` snapshot of the
  capture's session, in ``d1_snapshots``. Each record is ``{"t": "tc", "permaTicker", "ticker", "name",
  "isActive", "isADR"}`` as Tiingo serves them, the fields ``analysis/smallcap_universe.py`` reads. A session's
  list is stored by the first run that reads it. A later run that session reuses the stored list and never retakes
  it, so the list has one version per session. If the list cannot be read, the run uses the latest list already
  stored and records the fallback.
* **The candidates**:
  - every company the list includes (``smallcap_universe.Company.included``: common shares of a US company, not a
    depositary receipt or a blank-check shell) and marks active, by permanent id;
  - the 11 Select Sector SPDR funds of rule 4's table and SPY, which rule 8's outcomes need. They are not in the
    company list, so they are requested and keyed by ticker. Tiingo has never reused these tickers;
  - any outcome id passed with ``--also``, for a stock that left the list before its horizon ended (rule 8). The
    E2 rule names these.
* **The bars**: open, close, volume, cash dividend and split factor, raw, as served. Adjusted prices are never
  stored. A run asks each candidate for the sessions from the earliest one it has no stored bar for, through the
  capture's session, at most ``LOOKBACK_SESSIONS`` back (``warmup`` asks from ``--start``). It stores only bars
  whose key has no row yet. Rule 8 says a bar once stored "is never re-read to replace it", so a later version is
  never written. A candidate with every bar of the range stored is not asked again.

**Which session a run captures.** The capture's session is the last regular session whose 18:00 New York time
has passed on the database clock. GRID's Tiingo pull treats a session's bar as published from then. A run never
asks for a bar Tiingo may not have finished: one started at 17:00 on a session captures the session before.

**Timing.** The proposed schedule (plan §6 item 5; nothing is installed here) is a ``daily`` run at 18:10 New York
time on every session and a second at 19:20, both before D. The second stores what the first could not. ``run_end``
records whether the run ended before D (``before_deadline``), and lists every candidate with no bar for the session
(``session_bar_missing``), so a late close is on record. Rule 7's matured horizons rest on the first ``daily``
capture that ran after 20:00 on the exit session (``analysis.d1_forward_rules.maturing_capture``).

**It reads** nothing dated before ``FORWARD_FLOOR`` (2026-01-01). No 2019–2025 price is asked for, and a ``warmup``
or ``--also`` start before it is refused. It reads no outcome: it stores bars and computes nothing from them.

All SQL is constant text with bound parameters. Requests go through ``smallcap_universe.tiingo_get``, with the key
in a header, at ``PAUSE`` seconds apart. A refused key (HTTP 401 or 403) stops the run.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
import sys
import time as _time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from sqlalchemy import text

from analysis import d1_forward_rules as R
from analysis import d1_selection as S
from analysis import d1_visibility as V
from analysis import smallcap_universe as U
from ingestion.d1_forward import store as ST

PRODUCER = "price_capture"
PRODUCER_VERSION = "d1-price-capture-v1"
STORE = "d1_price_bars"
SNAPSHOTS = "d1_snapshots"
COMPANY_LIST = "company_list"
ET = S.ET

META_URL = "https://api.tiingo.com/tiingo/fundamentals/meta"
PRICES_URL = U.PRICES_URL
#: The 11 sector funds of rule 4's table, and SPY (rule 8).
FUNDS = ("SPY", "XLB", "XLC", "XLE", "XLF", "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY")
#: The company-list fields a ``company_list`` record keeps, as served.
COMPANY_FIELDS = ("permaTicker", "ticker", "name", "isActive", "isADR")
SOURCE_QUERY = ("GET /tiingo/fundamentals/meta; one record per row: {t: tc} and the fields "
                + ", ".join(COMPANY_FIELDS) + " as served")
PUBLISHED_ET = time(18, 0)
LOOKBACK_SESSIONS = 7
FORWARD_FLOOR = date(2026, 1, 1)
PAUSE = 0.2
#: Candidates per store-and-receipt chunk.
CHUNK = 50
#: Ids per query of the bars already stored.
ID_BATCH = 1000
CODE = ("ingestion/d1_forward/price_capture.py", "ingestion/d1_forward/store.py", "analysis/smallcap_universe.py",
        "analysis/d1_forward_rules.py", "analysis/d1_visibility.py")

Get = Callable[[str], tuple[int, bytes]]
_FUND = re.compile(r"^[A-Z]{2,5}$")
# Tiingo's daily file, by position after the date: close, high, low, open, volume, adjClose, adjHigh, adjLow,
# adjOpen, adjVolume, divCash, splitFactor.
_CLOSE, _OPEN, _VOLUME, _DIV, _SPLIT = 0, 3, 4, 10, 11


class CaptureError(ValueError):
    """An input this producer refuses: a start before the floor, a malformed id."""


# ------------------------------------------------------------------------------------------------ sessions


def capture_session(now: datetime, cal: S.Calendar | None = None) -> date:
    """The last regular session whose 18:00 New York time is at or before ``now``."""
    cal = cal or S.RegularCalendar()
    local = now.astimezone(ET)
    day = local.date()
    for _ in range(20):
        if cal.is_open(day) and local >= datetime.combine(day, PUBLISHED_ET, tzinfo=ET):
            return day
        day -= timedelta(days=1)
    raise CaptureError("no regular session in the last 20 days")


def sessions_between(first: date, last: date, cal: S.Calendar | None = None) -> list[date]:
    cal = cal or S.RegularCalendar()
    out, d = [], first
    while d <= last:
        if cal.is_open(d):
            out.append(d)
        d += timedelta(days=1)
    return out


def deadline(session: date) -> datetime:
    return datetime.combine(session, S.DEADLINE_ET, tzinfo=ET).astimezone(UTC)


# ------------------------------------------------------------------------------------------------ company list


def company_records(raw: bytes) -> list[dict]:
    """The company list as ``company_list`` records. The whole list is checked by
    :func:`companies_from_rows` too: an empty list, a malformed or repeated id refuses it."""
    rows = json.loads(raw)
    out = []
    for r in rows if isinstance(rows, list) else []:
        if not isinstance(r, dict):
            raise U.UniverseError("a company list row is not an object")
        rec = {"t": "tc"}
        for f in COMPANY_FIELDS:
            v = r.get(f)
            if v is not None and not isinstance(v, str | bool):
                raise U.UniverseError(f"company list field {f} is not text, a flag or null")
            rec[f] = v
        out.append(rec)
    companies_from_rows(rows)
    return out


def companies_from_rows(rows: object) -> list[U.Company]:
    """Company-list rows as ``smallcap_universe.Company``, read exactly as ``smallcap_universe.load_companies``
    reads the served file (that module is hash-pinned by the G3 receipts, so its reading is repeated here, on its
    own ``Company``, ``classify`` and id pattern). Refuses an empty list, or a repeated or malformed id."""
    if not isinstance(rows, list) or not rows:
        raise U.UniverseError("company list is empty or not a list")
    out, seen = [], set()
    for r in rows:
        if not isinstance(r, dict):
            raise U.UniverseError("a company list row is not an object")
        perma = (r.get("permaTicker") or "").strip()
        if not U._PERMA.match(perma):
            raise U.UniverseError(f"malformed permanent id: {perma!r}")
        if perma in seen:
            raise U.UniverseError(f"permanent id listed twice: {perma}")
        seen.add(perma)
        ticker, name = (r.get("ticker") or "").strip(), (r.get("name") or "").strip()
        out.append(U.Company(perma, ticker.upper(), name, bool(r.get("isActive")), bool(r.get("isADR")),
                             U.classify(name, ticker)))
    return sorted(out, key=lambda c: c.perma)


def companies(records: Iterable[Mapping]) -> list[U.Company]:
    """A ``company_list`` snapshot's records as ``smallcap_universe.Company``."""
    return companies_from_rows([{f: r.get(f) for f in COMPANY_FIELDS} for r in records if r.get("t") == "tc"])


def snapshot_row(records: Sequence[Mapping], session: date, retrieved_at: datetime) -> dict:
    body = V.snapshot_body(records)
    return {"kind": COMPANY_LIST, "session_date": session,
            "source_query_sha256": hashlib.sha256(SOURCE_QUERY.encode()).hexdigest(),
            "body": gzip.compress(body, mtime=0), "body_sha256": hashlib.sha256(body).hexdigest(),
            "n_records": len(json.loads(body)), "retrieved_at": retrieved_at}


_LIST_AT = text("SELECT session_date, body, body_sha256 FROM ONLY d1_snapshots WHERE kind = 'company_list' "
                "AND session_date <= :s ORDER BY session_date DESC, row_id ASC LIMIT 1")


@dataclass(frozen=True)
class StoredList:
    session: date
    body_sha256: str
    records: list[dict]


def stored_company_list(engine: Any, session: date) -> StoredList | None:
    """The first stored version of the latest ``company_list`` snapshot on or before ``session``. Its body is
    checked against its ``body_sha256``."""
    with engine.connect() as conn:
        row = conn.execute(_LIST_AT, {"s": session}).one_or_none()
    if row is None:
        return None
    body = gzip.decompress(bytes(row[1]))
    if hashlib.sha256(body).hexdigest() != row[2]:
        raise ST.D1StoreError(f"company_list|{row[0]}: the body does not hash to its body_sha256")
    return StoredList(row[0], row[2], json.loads(body))


# ------------------------------------------------------------------------------------------------ bars


@dataclass(frozen=True)
class Target:
    id: str      # the key's id: a permanent id, or a fund's ticker
    first: date  # the earliest session asked for
    kind: str    # company, fund or also


def _check_id(value: str) -> str:
    if U._PERMA.match(value) or _FUND.match(value):
        return value
    raise CaptureError(f"not a permanent id or a fund ticker: {value!r}")


def _num(field: bytes) -> Decimal | None:
    t = field.strip().decode("ascii")
    if not t:
        return None
    try:
        d = Decimal(t)
    except InvalidOperation as exc:
        raise U.UniverseError(f"not a number: {t!r}") from exc
    if not d.is_finite():
        raise U.UniverseError(f"not a finite number: {t!r}")
    return d


@dataclass(frozen=True)
class Bar:
    session: date
    open: Decimal | None
    close: Decimal | None
    volume: Decimal
    div_cash: Decimal
    split_factor: Decimal


def parse_bars(raw: bytes, first: date, last: date) -> list[Bar]:
    """One Tiingo daily file, checked whole by ``smallcap_universe.price_rows`` (header, thirteen fields, days in
    order inside ``first`` .. ``last``), as raw bars. The numbers are read from the served text, exactly."""
    out = []
    for day, _volume, line, _blank in U.price_rows(raw, first.isoformat(), last.isoformat()):
        f = line.strip(b"\r\n").split(b",")[1:]
        volume, div, split = _num(f[_VOLUME]), _num(f[_DIV]), _num(f[_SPLIT])
        if volume is None or div is None or split is None:
            raise U.UniverseError(f"{day}: a blank volume, dividend or split factor")
        out.append(Bar(date.fromisoformat(day), _num(f[_OPEN]), _num(f[_CLOSE]), volume, div, split))
    return out


def bar_row(target_id: str, bar: Bar, response_sha256: str, retrieved_at: datetime) -> dict:
    return {"perma_ticker": target_id, "request_ticker": target_id, "session_date": bar.session, "open": bar.open,
            "close": bar.close, "volume": bar.volume, "div_cash": bar.div_cash, "split_factor": bar.split_factor,
            "response_sha256": response_sha256, "retrieved_at": retrieved_at}


_STORED_DAYS = text("SELECT DISTINCT perma_ticker, session_date FROM ONLY d1_price_bars "
                    "WHERE perma_ticker = ANY (CAST(:ids AS text[])) AND session_date >= :a AND session_date <= :b")


def stored_days(engine: Any, ids: Sequence[str], first: date, last: date) -> set[tuple[str, date]]:
    """Every (id, session) of ``ids`` in ``first`` .. ``last`` with a row, receipted or not."""
    out: set[tuple[str, date]] = set()
    ids = sorted(set(ids))
    with engine.connect() as conn:
        for i in range(0, len(ids), ID_BATCH):
            rows = conn.execute(_STORED_DAYS, {"ids": ids[i:i + ID_BATCH], "a": first, "b": last})
            out |= {(r[0], r[1]) for r in rows}
    return out


# ------------------------------------------------------------------------------------------------ the run


def _iso(t: datetime | None) -> str | None:
    return None if t is None else ST._iso(t)


def _run_id(mode: str) -> str:
    return f"{PRODUCER}-{mode}-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"


def parse_also(rows: Iterable[Mapping]) -> list[Target]:
    """``--also`` entries, ``{"id": ..., "from": "YYYY-MM-DD"}``. Refuses a malformed id or a start before the
    floor."""
    out = []
    for r in rows:
        start = date.fromisoformat(str(r["from"]))
        if start < FORWARD_FLOOR:
            raise CaptureError(f"{r['id']}: start {start} is before the forward floor {FORWARD_FLOOR}")
        out.append(Target(_check_id(str(r["id"])), start, "also"))
    return out


class _Raw:
    """The run's responses, gzipped JSON lines under ``<run dir>/raw/<date>/<run_id>.jsonl.gz``."""

    def __init__(self, pdir: Path | None, run_id: str, session: date) -> None:
        self.fh = None
        if pdir is not None:
            d = pdir / "raw" / session.isoformat()
            d.mkdir(parents=True, exist_ok=True)
            self.fh = gzip.open(d / f"{run_id}.jsonl.gz", "at", encoding="latin-1")  # noqa: SIM115 - closed by close()

    def write(self, url: str, status: int, body: bytes) -> None:
        if self.fh is not None:
            self.fh.write(json.dumps({"url": url, "status": status, "sha256": hashlib.sha256(body).hexdigest(),
                                      "body": body.decode("latin-1")}) + "\n")

    def close(self) -> None:
        if self.fh is not None:
            self.fh.close()


def _company_list(engine: Any, get: Get, log: ST.RunLog, session: date, raw: _Raw) -> StoredList | None:
    """The session's company list: the stored one, or a new read stored now; else the latest stored list."""
    have = stored_company_list(engine, session)
    if have is not None and have.session == session:
        log.write("company_list", session=session.isoformat(), source="stored", body_sha256=have.body_sha256,
                  n_records=len(have.records))
        return have
    try:
        status, body = get(META_URL)
        raw.write(META_URL, status, body)
        if status != 200:
            raise U.UniverseError(f"HTTP {status}")
        records = company_records(body)
        row = snapshot_row(records, session, ST.db_now(engine))
        ST.store_and_receipt(engine, SNAPSHOTS, [row], log)
    except Exception as exc:  # noqa: BLE001 - recorded; the latest stored list stands in
        log.write("failure", stage="company_list", error=type(exc).__name__, reason=ST._short(exc))
        if have is not None:
            log.write("company_list", session=session.isoformat(), source="fallback", list_session=
                      have.session.isoformat(), body_sha256=have.body_sha256, n_records=len(have.records))
        return have
    new = stored_company_list(engine, session)
    log.write("company_list", session=session.isoformat(), source="read", body_sha256=new.body_sha256,
              n_records=len(new.records))
    return new


def capture(engine: Any, get: Get, root: Path, *, mode: str = "daily", start: date | None = None,
            also: Sequence[Target] = (), keep_raw: bool = True, pause: float = PAUSE,
            sleep: Callable[[float], None] = _time.sleep, run_id: str | None = None,
            cal: S.Calendar | None = None) -> dict:
    """One capture run (module docstring). ``mode`` is ``daily`` or ``warmup`` (with ``start``). Returns its
    ``run_end`` record."""
    if mode not in ("daily", "warmup"):
        raise CaptureError(f"unknown mode {mode!r}")
    if mode == "warmup" and (start is None or start < FORWARD_FLOOR):
        raise CaptureError(f"warmup needs a start on or after the forward floor {FORWARD_FLOOR}")
    cal = cal or S.RegularCalendar()
    run_id = run_id or _run_id(mode)
    pdir = Path(root) / PRODUCER
    with ST.RunLog(root, PRODUCER, PRODUCER_VERSION, run_id) as log:
        started = ST.db_now(engine)
        session = capture_session(started, cal)
        log.write("run_start", mode=mode, started_db=_iso(started), session=session.isoformat(),
                  start=None if start is None else start.isoformat(), also=[t.id for t in also],
                  code=ST.code_identity(CODE))
        raw = _Raw(pdir if keep_raw else None, run_id, session)
        counts = {"candidates": 0, "complete": 0, "requested": 0, "answered": 0, "no_bars": 0, "stored_new": 0,
                  "failed": 0}
        missing: list[str] = []
        listed: StoredList | None = None
        try:
            for store in (SNAPSHOTS, STORE):
                for r in ST.sweep(engine, store, producer_version=PRODUCER_VERSION, run_id=run_id):
                    log.write("receipt", sweep=True, **r.record())
            listed = _company_list(engine, get, log, session, raw)
            first = start if mode == "warmup" else max(FORWARD_FLOOR, S._sessions_ending(session, LOOKBACK_SESSIONS,
                                                                                         cal)[0])
            targets = [Target(c.perma, first, "company") for c in (companies(listed.records) if listed else [])
                       if c.included and c.active]
            targets += [Target(f, first, "fund") for f in FUNDS]
            targets += list(also)
            counts["candidates"] = len(targets)
            done = stored_days(engine, [t.id for t in targets], min(t.first for t in targets), session)
            refused = False
            pending: list[dict] = []
            for n, t in enumerate(targets, start=1):
                want = [s for s in sessions_between(t.first, session, cal) if (t.id, s) not in done]
                if not want:
                    counts["complete"] += 1
                else:
                    url = PRICES_URL.format(perma=t.id, start=want[0].isoformat(), vintage=session.isoformat())
                    counts["requested"] += 1
                    status, body = get(url)
                    retrieved = ST.db_now(engine)
                    raw.write(url, status, body)
                    if status in (401, 403):
                        log.write("failure", stage="fetch", id=t.id, status=status, reason="key refused: run stopped")
                        counts["failed"] += 1
                        refused = True
                        break
                    if status != 200:
                        log.write("failure", stage="fetch", id=t.id, status=status)
                        counts["failed"] += 1
                    elif body.strip() in U.NO_PRICES_BODIES:
                        counts["answered"] += 1
                        counts["no_bars"] += 1
                        log.write("no_bars", id=t.id, first=want[0].isoformat(), last=session.isoformat())
                    else:
                        try:
                            bars = parse_bars(body, want[0], session)
                        except (U.UniverseError, ValueError) as exc:
                            log.write("failure", stage="parse", id=t.id, error=type(exc).__name__,
                                      reason=ST._short(exc))
                            counts["failed"] += 1
                        else:
                            counts["answered"] += 1
                            sha = hashlib.sha256(body).hexdigest()
                            for b in bars:
                                if (t.id, b.session) in done:
                                    continue
                                if b.close is None:
                                    log.write("failure", stage="bar", id=t.id, session=b.session.isoformat(),
                                              reason="blank close: not stored")
                                    continue
                                pending.append(bar_row(t.id, b, sha, retrieved))
                    sleep(pause)
                if pending and (n % CHUNK == 0 or n == len(targets)):
                    stored = ST.store_and_receipt(engine, STORE, pending, log)
                    counts["stored_new"] += sum(s.new for s in stored)
                    done |= {(r["perma_ticker"], r["session_date"]) for r in pending}
                    pending = []
            if pending:  # the run stopped early: what it read is still stored
                stored = ST.store_and_receipt(engine, STORE, pending, log)
                counts["stored_new"] += sum(s.new for s in stored)
                done |= {(r["perma_ticker"], r["session_date"]) for r in pending}
            missing = sorted(t.id for t in targets if (t.id, session) not in done)
        except Exception as exc:  # noqa: BLE001 - every failure is recorded
            log.write("failure", stage="run", error=type(exc).__name__, reason=ST._short(exc))
            raw.close()
            return _end(engine, log, mode, started, session, "FAILED", counts, missing, listed)
        raw.close()
        # FAILED: it asked and no answer came (rule 7: it has not run). PARTIAL: it stored only some bars, or ran on
        # an older list, which rule 7 counts as run.
        if counts["requested"] and not counts["answered"]:
            status = "FAILED"
        elif refused or counts["failed"] or listed is None or listed.session != session:
            status = "PARTIAL"
        else:
            status = "OK"
        return _end(engine, log, mode, started, session, status, counts, missing, listed)


def _end(engine: Any, log: ST.RunLog, mode: str, started: datetime, session: date, status: str, counts: dict,
         missing: list[str], listed: StoredList | None) -> dict:
    ended = ST.db_now(engine)
    return log.write("run_end", mode=mode, started_db=_iso(started), ended_db=_iso(ended), status=status,
                     session=session.isoformat(), before_deadline=ended <= deadline(session),
                     company_list_session=None if listed is None else listed.session.isoformat(),
                     session_bar_missing=missing, **counts)


def captures(root: Path) -> list[R.Capture]:
    return [R.Capture.from_record(r) for r in ST.read_records(root, PRODUCER, ["run_end"])]


def main(argv: Iterable[str] | None = None, *, get: Get | None = None, engine: Any = None,
         root: Path | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.price_capture", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("daily", "warmup"):
        p = sub.add_parser(name)
        p.add_argument("--also", type=Path, help="JSON list of {id, from}: outcome ids outside the company list")
        p.add_argument("--no-raw", action="store_true", help="do not keep the responses")
        if name == "warmup":
            p.add_argument("--start", required=True, type=date.fromisoformat)
    m = sub.add_parser("matured")
    m.add_argument("--exit-session", required=True, type=date.fromisoformat)
    sub.add_parser("verify-records")
    args = ap.parse_args(list(argv) if argv is not None else None)
    root = root or ST.run_dir()
    if args.cmd == "matured":
        c = R.maturing_capture(captures(root), args.exit_session)
        print(json.dumps({"exit_session": args.exit_session.isoformat(), "run_id": c and c.run_id}, sort_keys=True))
        return 0 if c else 2
    if args.cmd == "verify-records":
        bad = {str(p): ST.verify_chain(p) for p in sorted((root / PRODUCER).glob("runs-*.jsonl"))}
        bad = {k: v for k, v in bad.items() if v}
        print(json.dumps({"broken": bad}, sort_keys=True))
        return 1 if bad else 0
    also = parse_also(json.loads(args.also.read_text())) if args.also else []
    engine = engine or ST.writer_engine()
    end = capture(engine, get or U.tiingo_get, root, mode=args.cmd, start=getattr(args, "start", None), also=also,
                  keep_raw=not args.no_raw)
    print(json.dumps({k: end[k] for k in ("run_id", "status", "session", "stored_new", "failed")}, sort_keys=True))
    return 0 if end["status"] == "OK" else 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
