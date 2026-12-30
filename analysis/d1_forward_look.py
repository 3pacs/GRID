"""Forward D1: the comparison runner for one cell (GRID #1131; contract §10.9 rules 7 and 8; ``evals/e2v4``).

A cell is one family at one horizon. ``status`` counts how far it is from its look. ``snapshot`` freezes the cell once
its trigger is met. ``look`` takes the look over that frozen cell, once.

**Switched off**, three times over:

* Every command refuses a family with no committed window-open receipt that rests on the signed e2-v4
  (``ingestion.d1_forward.decision_log.windows``). None is committed. They refuse before a database connection is
  made or a file is created.
* ``snapshot`` refuses until rule 7's trigger is met, by counts alone, and ``look`` refuses without a snapshot.
* ``look`` reads prices only inside ``analysis.d1_look_gate.run_look``. That door is shut until the forward hypothesis
  is in the frozen admission spec, admitted by signature, and its look is registered for that day by the owner. It
  opens once per cell.

**The snapshot.** Rule 7 takes a look at the first session its trigger is met, and the look gate wants the look's date
registered on an earlier day. The snapshot joins the two without loosening either. It goes through the scheduled price
captures, oldest first, to the first one at whose end the counts met the trigger. Only a capture's end counts, so a
receipt or repair that lands between two captures is first seen at the next one. It records the cell as it was known at
that instant: the last matured session, the head of the decision log, the late events, one hash over every event and
one over the stored bar rows the counts rest on. The owner then registers a later date for the read. ``look`` rebuilds
the cell and its counts at the recorded instant, refuses if anything differs, and reads bars proven by that instant
only. An event that matures between the snapshot and the read never enters. Whether this is how rule 7 is read is the
owner's decision, to be made before W0 (``evals/e2v4/rules.json``).

**What ``status`` and ``snapshot`` read.** The decision log, the capture run records, the 8-Ks, and which bars are
stored. Their queries name no price column.

**Which bar is used** (rule 8, "Which version"). The first version stored for its key, and only once a receipt from a
qualified producer proves it. A later version never replaces it, even while the first has no receipt yet.

**Which filing version is used.** Also the first stored. If no qualified receipt proves it by the count's instant, or
its content no longer hashes to its version, its event counts as late unless it was logged, and it is reported apart.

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

from analysis import d1_listing_venue as LV
from analysis import d1_look_gate as G
from analysis import d1_selection as S
from analysis import d1_universe as G3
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

_EVENTS = text("SELECT DISTINCT ON (accession) * FROM ONLY d1_edgar_filings WHERE form = '8-K' "
               "AND acceptance_utc >= :lo AND acceptance_utc < :hi AND stored_at <= :hi ORDER BY accession, row_id")
_BAR_KEYS = text(
    "SELECT DISTINCT ON (b.perma_ticker, b.session_date) b.perma_ticker, b.session_date, b.row_id, b.producer_version "
    "FROM unnest(CAST(:ids AS text[]), CAST(:days AS date[])) AS k(i, d) JOIN ONLY d1_price_bars b "
    "ON b.perma_ticker = k.i AND b.session_date = k.d ORDER BY b.perma_ticker, b.session_date, b.row_id")
_BARS = text(
    "SELECT DISTINCT ON (b.perma_ticker, b.session_date) b.* "
    "FROM unnest(CAST(:ids AS text[]), CAST(:days AS date[])) AS k(i, d) JOIN ONLY d1_price_bars b "
    "ON b.perma_ticker = k.i AND b.session_date = k.d ORDER BY b.perma_ticker, b.session_date, b.row_id")
_STOP = text("SELECT * FROM ONLY d1_edgar_filings WHERE filer_ciks && CAST(:ciks AS text[]) "
             "AND acceptance_utc >= :lo AND acceptance_utc <= :hi AND stored_at <= :hi "
             "AND (form = ANY (CAST(:forms AS text[])) OR form = '8-K')")


class LookRefused(RuntimeError):
    """The snapshot or the look may not be taken now."""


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
    absent: tuple[DR.StoredEvent, ...]
    qualified: tuple[str, ...]


# ------------------------------------------------------------------------------------------ the stores


def _proven(receipts: Iterable[Any], row: Mapping[str, Any], at: datetime, qualified: Sequence[str]) -> bool:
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
                ) -> dict[str, dict[date, int]]:
    """The proven bar keys, each with the row it is."""
    out: dict[str, dict[date, int]] = defaultdict(dict)
    for row in _first_versions(engine, _BAR_KEYS, need, at, qualified):
        out[row["perma_ticker"]][row["session_date"]] = row["row_id"]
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


def _proven_filings(conn: Any, rows: Sequence[Mapping[str, Any]], at: datetime, qualified: Sequence[str]
                    ) -> list[Mapping[str, Any]]:
    """The filing versions that a qualified receipt proves by ``at`` and whose content still hashes to its version."""
    receipts = RD._receipts(conn, "d1_edgar_filings", sorted({r["accession"] for r in rows}))
    return [r for r in rows if _proven(receipts[r["accession"]], r, at, qualified)
            and RD._content_ok("d1_edgar_filings", r)]


def stored_events(engine: Any, window: DR.Window, at: datetime, qualified: Sequence[str],
                  cal: S.Calendar) -> tuple[list[DR.StoredEvent], set[str]]:
    """The family's 8-Ks stored by ``at`` whose day 0 is in the window (rule 3's counting cutoff), and the accessions
    whose first stored version is not proven (module docstring)."""
    lo = datetime.combine(window.w0, datetime.min.time(), tzinfo=S.ET) - timedelta(days=15)
    with engine.connect() as conn:
        rows = [r for r in conn.execute(_EVENTS, {"lo": lo, "hi": at}).mappings()
                if G3.family_of(r["items"]) == window.family]
        proven = {r["accession"] for r in _proven_filings(conn, rows, at, qualified)}
    events = {r["accession"]: DR.StoredEvent(r["accession"], window.family, S.day0_for(r["acceptance_utc"], cal))
              for r in rows}
    inside = [e for e in events.values() if e.day0 >= window.w0]
    return inside, {e.accession for e in inside} - proven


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


def _stopped(engine: Any, d: T.Decision, at: datetime, qualified: Sequence[str]) -> str | None:
    """The cause the filings proven by ``at`` state. It labels a missing bar and changes no count."""
    lo = datetime.combine(d.day0, datetime.min.time(), tzinfo=S.ET) - STOP_LOOKBACK
    with engine.connect() as conn:
        rows = conn.execute(_STOP, {"ciks": list(d.linked_ciks), "lo": lo, "hi": at,
                                    "forms": list(STOP_FORMS)}).mappings().all()
        return stop_cause(_proven_filings(conn, rows, at, qualified))


# ------------------------------------------------------------------------------------------ the cell


def held_sessions(w0: date, today: date, cal: S.Calendar) -> tuple[date, ...]:
    """The exchange calendar's sessions from the earliest placebo day 0 through ``today``. Never the dates of stored
    bars: a missing bar would then move an exit."""
    back = S._sessions_ending(w0, 1 + max(abs(s) for s in C.SHIFTS), cal)
    return tuple([*back, *PC.sessions_between(w0 + timedelta(days=1), today, cal)] if today > w0 else back)


def open_window(family: str, root: Path = DL.ROOT, qualified: Sequence[str] | None = None) -> DR.Window:
    """The family's window, or :class:`ingestion.d1_forward.decision_log.NotOpen`."""
    window = DL.windows(root, qualified).get(family)
    if window is None:
        raise DL.NotOpen(f"{family}: no window-open receipt is committed, so there is no forward window to read")
    return window


def _records(run_dir: Path, producer: str, kinds: Sequence[str]) -> list[dict]:
    """A producer's run records. A file with a broken chain is refused, never read around."""
    for path in sorted((Path(run_dir) / producer).glob("runs-*.jsonl")):
        if errs := ST.verify_chain(path):
            raise LookRefused(f"the {producer} record {path.name} is not an unbroken chain: {errs[0]}")
    return ST.read_records(run_dir, producer, kinds)


def state(engine: Any, run_dir: Path, family: str, horizon: int, *, root: Path = DL.ROOT,
          cal: S.Calendar | None = None, qualified: Sequence[str] | None = None, at: datetime | None = None,
          absent: Iterable[DR.StoredEvent] | None = None) -> State:
    """The cell as known at ``at`` (default: now), without a price. ``absent`` gives the late events a snapshot
    recorded, in place of the store's."""
    cal = cal or S.RegularCalendar()
    window = open_window(family, root, qualified)
    qualified = tuple(QV.producer_versions(QV.load()) if qualified is None else qualified)
    at = ST.db_now(engine) if at is None else at
    log = DR.load(DL.log_path(run_dir), at, _records(run_dir, DL.PRODUCER, ["append_receipt"]))
    held = held_sessions(window.w0, at.astimezone(S.ET).date(), cal)
    if held[0] < C.EARLIEST:
        raise ValueError(f"{family}: the placebo would reach back to {held[0]}, a parked session")
    matured = DR.matured_through(_records(run_dir, PC.PRODUCER, ["run_end"]), held, at)
    if matured is None:
        return State(window, horizon, at, log, held, None, (), {}, (), qualified)
    unproven: set[str] = set()
    if absent is None:
        logged = {d.accession for d in log.decisions if d.cell == (family, horizon)}
        absent, unproven = stored_events(engine, window, at, qualified, cal)
        absent = [e for e in absent if e.accession not in logged]
    absent = tuple(sorted(absent, key=lambda e: e.accession))
    events, added = DR.cell_events(log.decisions, window, horizon, stored=absent, matured=matured, held=held)
    added = {**added, "first_stored_version_not_proven": len(unproven)}
    return State(window, horizon, at, log, held, matured, tuple(events), added, absent, qualified)


def status(engine: Any, st: State) -> dict:
    """Counts only: the trigger, the events by class and kind, and any matured session with no SPY bar. Such a session
    is either a capture gap or a closure the calendar does not know yet; the trigger waits until it is settled.
    ``bars_sha256`` names the stored rows the counts rest on."""
    out = {"family": st.window.family, "horizon": st.horizon, "at": st.at.isoformat(), "w0": st.window.w0.isoformat(),
           "log": st.log.activity, "issuers_rekeyed": st.log.issuers_rekeyed, **st.added}
    if st.matured is None:
        return {**out, "state": "WAITING", "reason": "no scheduled price capture has matured a session yet"}
    since = {d for d in st.held if st.window.w0 <= d <= st.matured}
    need = DR.bars_needed(st.events, matured=st.matured, held=st.held, placebo=False)
    need[DR.SPY] = need.get(DR.SPY, set()) | since
    rows = stored_keys(engine, need, st.at, st.qualified)
    have = {i: set(days) for i, days in rows.items()}
    bars = DR.digest(sorted([i, day.isoformat(), n] for i, days in rows.items() for day, n in days.items()))
    kinds = Counter(d.cls + (f"/{d.exclusion_kind}" if d.exclusion_kind else "") for d in st.events)
    gaps = [d.isoformat() for d in sorted(since - have.get(DR.SPY, set()))]
    got = DR.trigger(st.events, st.window, st.horizon, matured=st.matured, held=st.held, stored_bars=have)
    if gaps and got["state"] == "MET":
        got["state"] = "WAITING"
    return {**out, "events": dict(sorted(kinds.items())), "sessions_without_spy_bar": gaps, "bars_sha256": bars,
            **got}


def _cell(family: str, horizon: int) -> dict:
    return {"family": family, "horizon": horizon, "e2_version": VERSION,
            "manifest_sha256": MF.verify()["manifest_sha256"]}


def _of_cell(run_dir: Path, kind: str, family: str, horizon: int) -> dict | None:
    """The cell's first record of ``kind`` in the runner's own run record."""
    return next((r for r in _records(run_dir, PRODUCER, [kind]) if (r["family"], r["horizon"]) == (family, horizon)),
                None)


def _run(run_dir: Path, at: datetime) -> ST.RunLog:
    run_id = f"{PRODUCER}-{at.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    return ST.RunLog(run_dir, PRODUCER, PRODUCER_VERSION, run_id)


def _frozen(st: State) -> dict:
    """What a snapshot fixes and a look must find again."""
    through = [d.isoformat() for d in st.held if d <= st.matured]
    return {"matured_through": st.matured.isoformat(), "log_head_sha256": st.log.head_sha256,
            "sessions_sha256": DR.digest(through), "events": len(st.events), "qualified": list(st.qualified),
            "cohort_sha256": DR.cohort_sha256(st.events),
            "absent": [[e.accession, e.day0.isoformat()] for e in st.absent]}


_FROZEN = ("matured_through", "log_head_sha256", "sessions_sha256", "events", "qualified", "cohort_sha256", "absent")


def _enough_logged(st: State) -> bool:
    """Whether the read events alone could meet the event count, before asking which of their bars are stored."""
    top = int(R.rule()["top_quintile"])
    return sum(d.cls == T.READ and d.quintile == top for d in st.events) >= int(
        C.rules()["look_trigger"]["top_quintile_events"])


def first_met(engine: Any, run_dir: Path, family: str, horizon: int, now: datetime, **kw: Any
              ) -> tuple[State, dict] | None:
    """The cell at the end of the first scheduled price capture whose counts met the trigger, or ``None``. Every
    capture is asked in turn, oldest first: a count can fall as well as rise, so none is skipped for a later one's."""
    for at in sorted({end for _, end in DR.capture_ends(_records(run_dir, PC.PRODUCER, ["run_end"]), now)}):
        if not _enough_logged(state(engine, run_dir, family, horizon, at=at, absent=(), **kw)):
            continue
        st = state(engine, run_dir, family, horizon, at=at, **kw)
        counts = status(engine, st)
        if counts["state"] == "MET":
            return st, counts
    return None


def _same_counts(counts: Mapping[str, Any]) -> dict:
    """``status`` without what may differ when the same instant is asked again: how far the log has grown since, and
    the unproven filings, which a look takes from the snapshot."""
    log = {k: v for k, v in counts["log"].items() if k != "records_after_now"}
    return json.loads(json.dumps({**counts, "log": log, "first_stored_version_not_proven": None}))


def snapshot(engine: Any, run_dir: Path, family: str, horizon: int, *, root: Path = DL.ROOT,
             cal: S.Calendar | None = None, qualified: Sequence[str] | None = None) -> dict:
    """Freeze the cell at the first capture that met its trigger (module docstring), by counts alone. A second call
    returns the one on record. ``engine`` may be a callable that makes the engine."""
    open_window(family, root, qualified)
    MF.verify_builds_on()
    if (old := _of_cell(run_dir, "trigger_snapshot", family, horizon)) is not None:
        return old
    engine = engine() if callable(engine) else engine
    now = ST.db_now(engine)
    met = first_met(engine, run_dir, family, horizon, now, root=root, cal=cal, qualified=qualified)
    if met is None:
        raise LookRefused(f"{family} +{horizon}: the look trigger has not been MET")
    st, counts = met
    with _run(run_dir, now) as log:
        if _of_cell(run_dir, "trigger_snapshot", family, horizon) is not None:  # read again under the run lock
            raise LookRefused(f"{family} +{horizon}: another run took this cell's snapshot")
        return log.write("trigger_snapshot", **_cell(family, horizon), frozen_at=st.at.isoformat(),
                         taken_db=now.isoformat(), trigger=counts, **_frozen(st))


def read(engine: Any, st: State, need: Mapping[str, set[date]]) -> dict:
    """The look itself: the only code here that reads a price. Called by the door."""
    bars = read_bars(engine, need, st.at, st.qualified)
    return DR.look(st.events, st.log.decisions, matured=st.matured, held=st.held, bars=bars,
                   stopped=lambda d: _stopped(engine, d, st.at, st.qualified))


def look(engine: Any, run_dir: Path, family: str, horizon: int, *, root: Path = DL.ROOT,
         cal: S.Calendar | None = None, qualified: Sequence[str] | None = None) -> G.LookResult:
    """Take the cell's one look over its snapshot (module docstring). ``engine`` may be a callable that makes the
    engine, so that a closed window opens no connection."""
    open_window(family, root, qualified)
    MF.verify_builds_on()
    cell = _cell(family, horizon)
    snap = _of_cell(run_dir, "trigger_snapshot", family, horizon)
    if snap is None:
        raise LookRefused(f"{family} +{horizon}: no trigger snapshot is on record")
    if any(snap[k] != v for k, v in cell.items()):
        raise LookRefused(f"{family} +{horizon}: the snapshot was taken by another {VERSION}")
    engine = engine() if callable(engine) else engine
    late = [DR.StoredEvent(a, family, date.fromisoformat(d)) for a, d in snap["absent"]]
    st = state(engine, run_dir, family, horizon, root=root, cal=cal, qualified=snap["qualified"],
               at=datetime.fromisoformat(snap["frozen_at"]), absent=late)
    again = {} if st.matured is None else _frozen(st)
    if changed := sorted(k for k in _FROZEN if again.get(k) != snap[k]):
        raise LookRefused(f"{family} +{horizon}: the cell is not the one the snapshot froze: {', '.join(changed)}")
    if _same_counts(status(engine, st)) != _same_counts(snap["trigger"]):
        raise LookRefused(f"{family} +{horizon}: the counts are not the ones the snapshot froze")
    need = DR.bars_needed(st.events, matured=st.matured, held=st.held, placebo=True)
    with _run(run_dir, ST.db_now(engine)) as log:
        if _of_cell(run_dir, "d1_look", family, horizon) is not None:
            raise LookRefused(f"{family} +{horizon}: this cell's look is already on record")
        log.write("run_start", **cell, snapshot_sha256=snap["sha256"])  # proves the record can be written first

        def reader(request: dict[str, Any]) -> dict:
            result = read(engine, st, need)
            log.write("d1_look", **cell, run_at=ST.db_now(engine).isoformat(), frozen_at=snap["frozen_at"],
                      snapshot_sha256=snap["sha256"], result=result, trigger=snap["trigger"], request=request)
            return result

        got = G.run_look(R.rules()["streams"][STREAM]["hypotheses"][family], f"+{horizon}", reader)
        log.write("run_end", **cell, status=got.status)
        return got


def main(argv: Iterable[str] | None = None, *, engine: Any = None, run_dir: Path | None = None,
         root: Path = DL.ROOT) -> int:
    ap = argparse.ArgumentParser(prog="python -m analysis.d1_forward_look", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("status", "snapshot", "look"))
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
        elif args.command == "snapshot":
            got = snapshot(engine, where, args.family, args.horizon, root=root)
            out, code = {"status": "SNAPSHOT", **{k: got[k] for k in ("sha256", "frozen_at", "trigger")}}, 0
        else:
            engine = engine() if callable(engine) else engine
            out, code = status(engine, state(engine, where, args.family, args.horizon, root=root)), 0
    except (DL.NotOpen, LookRefused) as exc:
        out, code = {"status": type(exc).__name__, "reason": str(exc)}, 2
    print(json.dumps(out, sort_keys=True))
    return int(code)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
