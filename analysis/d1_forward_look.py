"""Forward D1: the comparison runner for one cell (GRID #1131; contract §10.9 rules 7 and 8; ``evals/e2v4``).

A cell is one family at one horizon. ``status`` counts how far it is from its look. ``look`` takes the look, once.

**Switched off**, three times over:

* Both commands refuse a family with no committed window-open receipt (``docs/research/d1-window-open/``). None is
  committed. They refuse before a database connection is made or a file is created.
* ``look`` also refuses until rule 7's trigger is met, by counts alone.
* ``look`` reads prices only inside ``analysis.d1_look_gate.run_look``. That door is shut until the forward hypothesis
  is in the frozen admission spec, admitted by signature, and its look is registered for that day by the owner. It
  opens once per cell.

**What ``status`` reads.** The decision log, the capture run records, the 8-Ks' accession, Items and acceptance, and
which bars are stored. Its queries name no price column.

**Which bar is used** (rule 8, "Which version"). The first version stored for its key, and only once a receipt from a
qualified producer proves it. A later version never replaces it, even while the first has no receipt yet.

**A company that stopped trading.** When a stock's bar is missing, the filings its issuer made since the event decide
the cause that is reported: a removal from listing (Form 25) with an Item 5.01 change of control is ``acquired``; a
removal alone is ``delisted``; a removal that cannot be read, or a Form 15 alone, is ``unknown``. With none of these
the outcome stays ``missing_bar``. Every cause counts toward the same 10 % limit, so the label changes no check.

**The result** is appended to the runner's own hash-chained run record (``<run dir>/d1_looks/``, the format every
forward D1 producer uses) before the door closes, so a look that was spent is never lost with a terminal. It is
separate from the live scoreboard's ledger. The look gate, not this record, is what makes a cell's look the only one.
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import text

from analysis import d1_forward_rules as FR
from analysis import d1_listing_venue as LV
from analysis import d1_look_gate as G
from analysis import d1_selection as S
from analysis import d1_universe as G3
from analysis import d1_visibility as V
from evals.e2v3 import STREAM
from evals.e2v3 import d1_outcome as O
from evals.e2v3 import d1_rule as R
from evals.e2v3 import d1_stream as T
from evals.e2v4 import VERSION
from evals.e2v4 import d1_controls as C
from evals.e2v4 import d1_reader as DR
from evals.e2v4 import manifest as MF
from ingestion.d1_forward import decision_log as DL
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST

PRODUCER = "d1_looks"
PRODUCER_VERSION = "d1-forward-look-v1"
#: Filings that say a class left its exchange, or that its registration ended.
STOP_FORMS = (*LV.REM_FORMS, "15-12B", "15-12B/A")
CHANGE_OF_CONTROL = "5.01"
#: An event's own 8-K can precede its day 0 by a long weekend.
STOP_LOOKBACK = timedelta(days=5)

_EVENTS = text("SELECT DISTINCT ON (accession) accession, items, acceptance_utc FROM ONLY d1_edgar_filings "
               "WHERE form = '8-K' AND acceptance_utc >= :lo AND acceptance_utc < :hi ORDER BY accession, row_id")
_BAR_KEYS = text(
    "SELECT DISTINCT ON (b.perma_ticker, b.session_date) b.perma_ticker, b.session_date, b.row_id, b.producer_version "
    "FROM unnest(CAST(:ids AS text[]), CAST(:days AS date[])) AS k(i, d) JOIN ONLY d1_price_bars b "
    "ON b.perma_ticker = k.i AND b.session_date = k.d ORDER BY b.perma_ticker, b.session_date, b.row_id")
_BARS = text(
    "SELECT DISTINCT ON (b.perma_ticker, b.session_date) b.* "
    "FROM unnest(CAST(:ids AS text[]), CAST(:days AS date[])) AS k(i, d) JOIN ONLY d1_price_bars b "
    "ON b.perma_ticker = k.i AND b.session_date = k.d ORDER BY b.perma_ticker, b.session_date, b.row_id")
_STOP = text("SELECT form, items, cover_12b FROM ONLY d1_edgar_filings WHERE filer_ciks && CAST(:ciks AS text[]) "
             "AND acceptance_utc >= :lo AND acceptance_utc <= :hi "
             "AND (form = ANY (CAST(:forms AS text[])) OR form = '8-K')")


class LookRefused(RuntimeError):
    """The look may not be taken: its trigger is not met, or it has been taken."""


@dataclass(frozen=True)
class State:
    """One cell at one instant, before any price is read."""

    window: DR.Window
    horizon: int
    at: datetime
    log: DR.Log
    held: tuple[date, ...]
    matured: date | None
    events: tuple[T.Decision, ...]
    added: Mapping[str, int]
    qualified: tuple[str, ...]


# ------------------------------------------------------------------------------------------ the stores


def _proven(receipts: Iterable[V.Receipt], row: Mapping[str, Any], at: datetime, qualified: Sequence[str]) -> bool:
    """Whether a qualified producer wrote ``row`` and a qualified receipt proves it visible by ``at``."""
    return row["producer_version"] in qualified and any(
        r.producer_version in qualified and row["row_id"] in r.seen_row_ids and r.visible_by <= at for r in receipts)


def _first_versions(engine: Any, query: Any, need: Mapping[str, set[date]], at: datetime,
                    qualified: Sequence[str]) -> Iterable[Mapping[str, Any]]:
    """The first stored version of each needed bar key, when it is proven by ``at``."""
    keys = sorted((i, d) for i, days in need.items() for d in days)
    with engine.connect() as conn:
        for n in range(0, len(keys), RD.BATCH):
            part = keys[n:n + RD.BATCH]
            rows = conn.execute(query, {"ids": [i for i, _ in part], "days": [d for _, d in part]}).mappings().all()
            receipts = RD._receipts(conn, PC.STORE, [f"{i}|{d.isoformat()}" for i, d in part])
            for row in rows:
                if _proven(receipts[f"{row['perma_ticker']}|{row['session_date'].isoformat()}"], row, at, qualified):
                    yield row


def stored_keys(engine: Any, need: Mapping[str, set[date]], at: datetime, qualified: Sequence[str]
                ) -> dict[str, set[date]]:
    out: dict[str, set[date]] = defaultdict(set)
    for row in _first_versions(engine, _BAR_KEYS, need, at, qualified):
        out[row["perma_ticker"]].add(row["session_date"])
    return out


def read_bars(engine: Any, need: Mapping[str, set[date]], at: datetime, qualified: Sequence[str]
              ) -> dict[str, dict[date, O.Bar]]:
    """The bars a look uses. A stored bar whose content no longer hashes to its version is not used."""
    out: dict[str, dict[date, O.Bar]] = defaultdict(dict)
    for row in _first_versions(engine, _BARS, need, at, qualified):
        if RD._content_ok(PC.STORE, row):
            out[row["perma_ticker"]][row["session_date"]] = O.Bar(row["open"], row["close"], row["div_cash"],
                                                                  row["split_factor"])
    return out


def stored_events(engine: Any, window: DR.Window, at: datetime, qualified: Sequence[str],
                  cal: S.Calendar) -> list[DR.StoredEvent]:
    """The family's 8-Ks proven stored by ``at`` whose day 0 is in the window (rule 3's counting cutoff)."""
    lo = datetime.combine(window.w0, datetime.min.time(), tzinfo=S.ET) - timedelta(days=15)
    with engine.connect() as conn:
        rows = [r for r in conn.execute(_EVENTS, {"lo": lo, "hi": at}).mappings()
                if G3.family_of(r["items"]) == window.family]
        receipts = RD._receipts(conn, "d1_edgar_filings", [r["accession"] for r in rows])
    known = FR.stored_by((x for rs in receipts.values() for x in rs), at, accepted_producers=qualified)
    out = [DR.StoredEvent(r["accession"], window.family, S.day0_for(r["acceptance_utc"], cal)) for r in rows
           if r["accession"] in known]
    return [e for e in out if e.day0 >= window.w0]


def stop_cause(filings: Iterable[Mapping[str, Any]]) -> str | None:
    """The cause an issuer's filings state for a stock that stopped trading (module docstring), or ``None``."""
    removed = unreadable = control = False
    for f in filings:
        kind = (f["cover_12b"] or {}).get("kind")
        if f["form"] in LV.REM_FORMS:
            removed, unreadable = removed or kind == "REM", unreadable or kind not in ("REM", "NONE")
        elif f["form"] in STOP_FORMS:
            unreadable = True
        elif CHANGE_OF_CONTROL in (f["items"] or ()):
            control = True
    if removed:
        return "acquired" if control else "delisted"
    return "unknown" if unreadable else None


def _stopped(engine: Any, d: T.Decision, at: datetime) -> str | None:
    lo = datetime.combine(d.day0, datetime.min.time(), tzinfo=S.ET) - STOP_LOOKBACK
    with engine.connect() as conn:
        return stop_cause(conn.execute(_STOP, {"ciks": list(d.linked_ciks), "lo": lo, "hi": at,
                                               "forms": list(STOP_FORMS)}).mappings().all())


# ------------------------------------------------------------------------------------------ the cell


def held_sessions(w0: date, today: date, cal: S.Calendar) -> tuple[date, ...]:
    """The exchange calendar's sessions from the earliest placebo day 0 through ``today``. Never the dates of stored
    bars: a missing bar would then move an exit."""
    back = S._sessions_ending(w0, 1 + max(abs(s) for s in C.SHIFTS), cal)
    return tuple([*back, *PC.sessions_between(w0 + timedelta(days=1), today, cal)] if today > w0 else back)


def open_window(family: str, root: Path = DL.ROOT) -> DR.Window:
    """The family's window, or :class:`ingestion.d1_forward.decision_log.NotOpen`."""
    window = DL.windows(root).get(family)
    if window is None:
        raise DL.NotOpen(f"{family}: no window-open receipt is committed, so there is no forward window to read")
    return window


def state(engine: Any, run_dir: Path, family: str, horizon: int, *, root: Path = DL.ROOT,
          cal: S.Calendar | None = None, qualified: Sequence[str] | None = None) -> State:
    """The cell now, without a price."""
    cal = cal or S.RegularCalendar()
    window = open_window(family, root)
    qualified = tuple(QV.producer_versions(QV.load()) if qualified is None else qualified)
    at = ST.db_now(engine)
    log = DR.load(DL.log_path(run_dir), at)
    held = held_sessions(window.w0, at.astimezone(S.ET).date(), cal)
    if held[0] < C.EARLIEST:
        raise ValueError(f"{family}: the placebo would reach back to {held[0]}, a parked session")
    matured = DR.matured_through(ST.read_records(run_dir, PC.PRODUCER, ["run_end"]), held, at)
    events, added = ([], {}) if matured is None else DR.cell_events(
        log.decisions, window, horizon, stored=stored_events(engine, window, at, qualified, cal), matured=matured,
        held=held)
    return State(window, horizon, at, log, held, matured, tuple(events), added, qualified)


def status(engine: Any, st: State) -> dict:
    """Counts only: the trigger, the events by class and kind, and any matured session with no SPY bar. Such a session
    is either a capture gap or a closure the calendar does not know yet; both must be settled before a look."""
    out = {"family": st.window.family, "horizon": st.horizon, "at": st.at.isoformat(), "w0": st.window.w0.isoformat(),
           "log": st.log.activity, "issuers_rekeyed": st.log.issuers_rekeyed, **st.added}
    if st.matured is None:
        return {**out, "state": "WAITING", "reason": "no scheduled price capture has matured a session yet"}
    since = {d for d in st.held if st.window.w0 <= d <= st.matured}
    need = DR.bars_needed(st.events, matured=st.matured, held=st.held, placebo=False)
    need[DR.SPY] = need.get(DR.SPY, set()) | since
    have = stored_keys(engine, need, st.at, st.qualified)
    kinds = Counter(d.cls + (f"/{d.exclusion_kind}" if d.exclusion_kind else "") for d in st.events)
    return {**out, "events": dict(sorted(kinds.items())),
            "sessions_without_spy_bar": [d.isoformat() for d in sorted(since - have.get(DR.SPY, set()))],
            **DR.trigger(st.events, st.window, st.horizon, matured=st.matured, held=st.held, stored_bars=have)}


def read(engine: Any, st: State, need: Mapping[str, set[date]]) -> dict:
    """The look itself: the only code here that reads a price. Called by the door."""
    bars = read_bars(engine, need, st.at, st.qualified)
    return DR.look(st.events, st.log.decisions, matured=st.matured, held=st.held, bars=bars,
                   stopped=lambda d: _stopped(engine, d, st.at))


def _looked(run_dir: Path) -> set[tuple[str, int]]:
    """The cells whose look is on record. A record with a broken chain is refused, never read around."""
    for path in sorted((Path(run_dir) / PRODUCER).glob("runs-*.jsonl")):
        if errs := ST.verify_chain(path):
            raise LookRefused(f"the look record {path.name} is not an unbroken chain: {errs[0]}")
    return {(r["family"], r["horizon"]) for r in ST.read_records(run_dir, PRODUCER, ["d1_look"])}


def look(engine: Any, run_dir: Path, family: str, horizon: int, *, root: Path = DL.ROOT,
         cal: S.Calendar | None = None, qualified: Sequence[str] | None = None) -> G.LookResult:
    """Take the cell's one look (module docstring). Refuses before the door unless the trigger is met. ``engine`` may
    be a callable that makes the engine, so that a closed window opens no connection."""
    open_window(family, root)
    MF.verify_builds_on()
    manifest = MF.verify()["manifest_sha256"]
    engine = engine() if callable(engine) else engine
    st = state(engine, run_dir, family, horizon, root=root, cal=cal, qualified=qualified)
    counts = status(engine, st)
    if counts["state"] != "MET":
        raise LookRefused(f"{family} +{horizon}: the look trigger is {counts['state']}, not MET")
    if counts["sessions_without_spy_bar"]:
        raise LookRefused(f"{family} +{horizon}: no SPY bar is stored for {counts['sessions_without_spy_bar']}")
    if (family, horizon) in _looked(run_dir):
        raise LookRefused(f"{family} +{horizon}: this cell's look is already on record")
    need = DR.bars_needed(st.events, matured=st.matured, held=st.held, placebo=True)
    cell = {"family": family, "horizon": horizon, "e2_version": VERSION, "manifest_sha256": manifest}
    run_id = f"{PRODUCER}-{st.at.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    with ST.RunLog(run_dir, PRODUCER, PRODUCER_VERSION, run_id) as log:
        log.write("run_start", **cell)  # proves the record can be written before the look is spent

        def reader(request: dict[str, Any]) -> dict:
            result = read(engine, st, need)
            log.write("d1_look", **cell, run_at=st.at.isoformat(), result=result, trigger=counts,
                      log_head_sha256=st.log.head_sha256, request=request)
            return result

        got = G.run_look(R.rules()["streams"][STREAM]["hypotheses"][family], f"+{horizon}", reader)
        log.write("run_end", **cell, status=got.status)
        return got


def main(argv: Iterable[str] | None = None, *, engine: Any = None, run_dir: Path | None = None,
         root: Path = DL.ROOT) -> int:
    ap = argparse.ArgumentParser(prog="python -m analysis.d1_forward_look", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("status", "look"))
    ap.add_argument("--family", required=True, choices=T.FAMILIES)
    ap.add_argument("--horizon", required=True, type=int, choices=T.HORIZONS)
    args = ap.parse_args(list(argv) if argv is not None else None)
    engine = engine or ST.writer_engine
    try:
        open_window(args.family, root)
        where = run_dir or ST.run_dir()
        if args.command == "look":
            got = look(engine, where, args.family, args.horizon, root=root)
            out, code = {"status": got.status, "errors": list(got.errors), "result": got.data}, got.status != G.READ
        else:
            engine = engine() if callable(engine) else engine
            out, code = status(engine, state(engine, where, args.family, args.horizon, root=root)), 0
    except (DL.NotOpen, LookRefused) as exc:
        out, code = {"status": type(exc).__name__, "reason": str(exc)}, 2
    print(json.dumps(out, sort_keys=True))
    return int(code)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
