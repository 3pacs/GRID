"""Forward D1: the writer of the ``d1_forward_v1`` decision log (GRID #1131; contract §10.9 rules 2, 3, 5, 6 and 8).

After a session's ``universe_run decide`` (20:01 New York time), ``write`` turns that run's decision lines into the
``e2-stream-v1`` records e2-v3 reads: one per event and horizon, whatever the event's class. It adds what the
universe run leaves to the selection: the side, the strength and the quintile of each read event.

**Switched off.** A family is written only from its W₀, and W₀ exists only in its window-open receipt
(``docs/research/d1-window-open/<family>.json``). :func:`windows` trusts a receipt only when all of this holds:

* its bytes are those of the checked-out commit, and that commit is on ``origin/main``. A file someone placed or
  edited on the host opens nothing;
* the release registry of the same commit holds e2-v4 signed off, at the manifest hash of the code that runs, and the
  receipt names that hash;
* the receipt names this writer's version, and the qualified-versions record holds it (§10.7).

None is committed, so ``write`` refuses before it opens a database connection or creates a file. Nothing here opens a
window, and no timer is installed. Opening one is the owner's own decision.

**What it refuses to log.** A run before D, or at or after the entry session's 09:30; a universe run that does not
rest on the qualified-versions record; a log whose chain is broken. An event with no record is not lost: the look
finds its 8-K in the store and counts it input-excluded as late (rule 3).

**Side and strength.** The bars are replayed at D again, with the same qualified versions the universe run used. The
61 closes ending at P₋₁ and the day-0 close are put on rule 5's basis (adjusted back from day 0 by each session's
dividend and split), and ``analysis.d1_ranking`` gives the strength. The universe run checks 60 of those 61 closes. A
61st that is not available at D, or a volatility of zero, makes the event input-excluded, by that bar's kind.

**Once, and on disk before the open.** The log is read, checked and extended under one exclusive lock, and a prediction
id it already holds is not written again. The database clock is read again inside the lock, and at or after the entry
open nothing is appended. Once the lines are on disk the run records an ``append_receipt`` with the log's last line and
the database clock. If that clock has passed the entry open there is no receipt, the run ends ``LATE``, and the reader
counts those decisions as late. The log is ``<run dir>/decision_log/d1_forward_v1.jsonl``, and each run keeps its own
hash-chained run record beside it.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from analysis import d1_forward_universe as FU
from analysis import d1_ranking as K
from analysis import d1_selection as S
from evals.e2v3 import STREAM
from evals.e2v3 import d1_stream as T
from evals.e2v4 import VERSION
from evals.e2v4 import d1_reader as DR
from evals.e2v4 import manifest as MF
from evals.e2v4 import source_log as SL
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR

PRODUCER = "decision_log"
PRODUCER_VERSION = "d1-decision-log-v1"
ROOT = Path(__file__).resolve().parents[2]
WINDOWS = Path("docs/research/d1-window-open")
REGISTRY = Path("evals/RELEASED.json")
MAIN = "refs/remotes/origin/main"
CODE = ("ingestion/d1_forward/decision_log.py", "ingestion/d1_forward/reader.py", "ingestion/d1_forward/store.py",
        "ingestion/d1_forward/universe_run.py", "analysis/d1_forward_universe.py", "analysis/d1_ranking.py",
        "analysis/d1_selection.py", "analysis/d1_visibility.py", "evals/e2v3/d1_stream.py",
        "evals/e2v4/d1_reader.py", "evals/e2v4/source_log.py", "evals/e2v4/rules.json")


class NotOpen(RuntimeError):
    """No family's forward window is open for this session, so there is nothing to log."""


class WriteRefused(RuntimeError):
    """The session's decisions may not be logged by this run."""


def _git(root: Path, *args: str) -> bytes:
    try:
        done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, timeout=30, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError(f"window-open receipt: git could not be asked ({type(exc).__name__})") from None
    if done.returncode:
        raise ValueError(f"window-open receipt: git {args[0]} refused, so nothing proves the receipt is committed")
    return done.stdout


def _committed(root: Path, rel: Path) -> bytes:
    """``rel``'s bytes, which must be the checked-out commit's."""
    data = (Path(root) / rel).read_bytes()
    if _git(root, "show", f"HEAD:./{rel.as_posix()}") != data:
        raise ValueError(f"{rel.name}: the file is not the committed one")
    return data


def _check_release(root: Path, receipt: Mapping[str, Any], qualified: Sequence[str] | None) -> None:
    """The receipt rests on the signed e2-v4 that runs and on a qualified writer, or ``ValueError``."""
    running = MF.verify()["manifest_sha256"]
    entries = json.loads(_committed(root, REGISTRY))["entries"]
    signed = [e for e in entries if e.get("path") == "evals/e2v4" and e.get("version") == VERSION]
    if len(signed) != 1 or signed[0].get("manifest_sha256") != running:
        raise ValueError(f"window-open receipt: the release registry does not hold the {VERSION} that runs")
    approval = str(signed[0].get("approved_by") or "").strip()
    if not approval or approval.startswith("PENDING"):
        raise ValueError(f"window-open receipt: {VERSION} is not signed off in the release registry")
    if (receipt.get("e2_version"), receipt.get("e2_manifest_sha256")) != (VERSION, running):
        raise ValueError(f"window-open receipt: it was not sealed for the {VERSION} that runs")
    if receipt.get("decision_log_producer") != PRODUCER_VERSION:
        raise ValueError(f"window-open receipt: it was not sealed for {PRODUCER_VERSION}")
    if PRODUCER_VERSION not in (QV.producer_versions(QV.load()) if qualified is None else qualified):
        raise ValueError(f"window-open receipt: {PRODUCER_VERSION} is not in the qualified-versions record")


def windows(root: Path = ROOT, qualified: Sequence[str] | None = None) -> dict[str, DR.Window]:
    """Each family's open window, from its receipt (module docstring). A family without one is absent; a receipt that
    does not check raises. ``qualified`` replaces the record's producer versions, for tests."""
    out = {}
    for family in T.FAMILIES:
        path = Path(root) / WINDOWS / f"{family}.json"
        if path.is_symlink():
            raise ValueError(f"{path.name}: a window-open receipt may not be a symlink")
        if path.exists():
            receipt = json.loads(_committed(root, WINDOWS / path.name))
            _git(root, "merge-base", "--is-ancestor", "HEAD", MAIN)
            _check_release(root, receipt, qualified)
            window = DR.Window.from_receipt(receipt)
            if window.family != family:
                raise ValueError(f"{path.name} opens {window.family}")
            out[family] = window
    return out


def log_path(run_dir: Path) -> Path:
    return Path(run_dir) / PRODUCER / f"{STREAM}.jsonl"


# ------------------------------------------------------------------------------------------ side and strength


def adjusted_closes(bars: Mapping[date, FU.Bar | str], sessions: Sequence[date]) -> list[Decimal] | str:
    """Rule 5's adjusted closes for ``sessions`` (day 0 last), or the exclusion kind of the first bar that has none.

    Day 0's is its raw close. Each earlier one is the next session's adjusted close divided by one plus that next
    session's daily return, (close_u + div_u) / (close_{u-1} / split_u) - 1."""
    got: list[FU.Bar] = []
    for day in sessions:
        bar = bars.get(day)
        if not isinstance(bar, FU.Bar):
            return FU._kind(bar)
        if bar.close <= 0:
            return FU.KIND_MISSING
        got.append(bar)
    out = [got[-1].close]
    for prev, cur in zip(reversed(got[:-1]), reversed(got[1:]), strict=True):
        split = cur.split_factor if cur.split_factor != 0 else Decimal(1)
        out.append(out[-1] * (prev.close / split) / (cur.close + cur.div_cash))
    return out[::-1]


def call_of(decision: Mapping[str, Any], window: DR.Window, acceptance: datetime,
            bars: Mapping[date, FU.Bar | str], cal: S.Calendar) -> tuple[str, dict]:
    """A read event's class and call fields: ``READ`` with its side, strength and quintile, or ``EXCLUDED``."""
    day0 = date.fromisoformat(decision["day0"])
    prev = S.prev_close_date(acceptance, cal)
    window_days = S._sessions_ending(prev, S.VOL_CLOSES, cal)
    after = [d for d in S._sessions_ending(day0, 40, cal) if d > prev]
    closes = adjusted_closes(bars, [*window_days, *after])
    if isinstance(closes, str):
        return T.EXCLUDED, {"exclusion_kind": closes}
    base, c0 = [float(x) for x in closes[:len(window_days)]], float(closes[-1])
    got = K.event_strength(base, c0)
    if got.value is None or got.value <= 0:
        return T.EXCLUDED, {"exclusion_kind": FU.KIND_MISSING}
    strength = repr(got.value)
    linked = sorted(decision["linked_ciks"])
    return T.READ, {"side": 1 if closes[-1] > closes[len(window_days) - 1] else -1, "strength": strength,
                    "quintile": window.quintile(Decimal(strength)), "breakpoints_sha256": window.breakpoints_sha256,
                    "issuer_cik": linked[0], "linked_ciks": linked, "sector_etf": decision["sector"],
                    "median_dollar_volume": repr(float(decision["median_dollar_volume"])), "perma": decision["perma"]}


# ------------------------------------------------------------------------------------------ the run


def _decisions(run_dir: Path, session: date, record: Mapping) -> tuple[str, list[dict], list[str]]:
    """The session's universe run (its decision log), its decision lines and the versions it read."""
    run_id = UR.decision_log(run_dir, session)
    if run_id is None:
        raise WriteRefused(f"session {session} has no universe run that ended OK")
    lines = [r for r in ST.read_records(run_dir, UR.PRODUCER, ["run_start", "decision"]) if r["run_id"] == run_id]
    start = next(r for r in lines if r["kind"] == "run_start")
    why = QV.check_decide_run(record, start)
    if why:
        raise WriteRefused(f"universe run {run_id} does not rest on the record: {'; '.join(why)}")
    return run_id, [r for r in lines if r["kind"] == "decision"], list(start["qualified"])


def _append(path: Path, records: Sequence[Mapping[str, Any]], clock: Callable[[], datetime], before: datetime
            ) -> tuple[int, str | None]:
    """Append the records the log does not hold, after its verified last line, in one write. The first append writes
    the header. Returns how many were written and the sha256 of the log's last line (``None`` for no log).

    The check, the choice of new records, the clock and the write are under one exclusive lock, so two writers never
    extend the same line. At or after ``before`` nothing is written."""
    with open(path.with_name(path.name + ".lock"), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)  # released when the file closes
        pairs = SL.verify(path, prereg_sha256=DR.prereg_sha256()) if path.exists() else []
        have = {r.get("prediction_id") for _, r in pairs}
        new = [r for r in records if r["prediction_id"] not in have]
        if not new:
            return 0, SL.sha256_hex(pairs[-1][0]) if pairs else None
        now = clock()
        if now >= before:
            raise WriteRefused("the entry session opened before the records could be appended")
        data = SL.extend(pairs, [*([] if pairs else [T.header(DR.prereg_sha256(), now.isoformat())]), *new])
        with open(path, "ab") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if not pairs:  # the new file's name must be on disk too
            folder = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(folder)
            finally:
                os.close(folder)
        return len(new), SL.sha256_hex(data[:-1].rsplit(b"\n", 1)[-1])


def write(engine: Any, run_dir: Any, session: date, *, root: Path = ROOT, cal: S.Calendar | None = None,
          record: Mapping | None = None, qualified_writer: Sequence[str] | None = None) -> dict:
    """Log session ``session``'s decisions for every family whose window holds it (module docstring). ``engine`` and
    ``run_dir`` may be callables that give them, so that a closed window needs neither. Returns the ``run_end``."""
    cal = cal or S.RegularCalendar()
    if not cal.is_open(session):
        raise WriteRefused(f"{session} is not a regular session")
    open_now = {f: w for f, w in windows(root, qualified_writer).items() if session >= w.w0}
    if not open_now:
        raise NotOpen(f"no forward D1 window is open at {session}: no family has a window-open receipt with W0 by then")
    record = QV.load() if record is None else record
    engine = engine() if callable(engine) else engine
    run_dir = run_dir() if callable(run_dir) else run_dir
    d, entry = T.deadline(session), S.next_session(session, cal)
    now = ST.db_now(engine)
    if not d <= now < T.entry_open(entry):
        raise WriteRefused(f"session {session} is logged from {d.isoformat()} until its entry open; the database "
                           f"clock is {now.isoformat()}")
    source, lines, qualified = _decisions(run_dir, session, record)
    lines = [x for x in lines if x["family"] in open_now]
    run_id = f"{PRODUCER}-{now.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    with ST.RunLog(run_dir, PRODUCER, PRODUCER_VERSION, run_id) as log:
        code = ST.code_identity(CODE)
        log.write("run_start", session=session.isoformat(), universe_run=source, qualified=sorted(qualified),
                  windows={f: w.breakpoints_sha256 for f, w in sorted(open_now.items())}, code=code)
        try:
            calls = _calls(engine, lines, open_now, session, d, qualified, cal)
            at = ST.db_now(engine)
            if at >= T.entry_open(entry):
                raise WriteRefused("the entry session opened before the records were ready")
            exits = {h: _nth_session(session, h, cal) for h in T.HORIZONS}
            records = [T.record(accession=x["accession"], family=x["family"], horizon=h, day0=session, entry_date=entry,
                                exit_date=exits[h], run_at=at.isoformat(), cls=cls, code_sha=code["revision"], **call)
                       for x, (cls, call) in calls for h in T.HORIZONS]
            for r in records:
                T.parse(r)  # a record the reader would refuse is never written
            written, head = _append(log_path(run_dir), records, lambda: ST.db_now(engine), T.entry_open(entry))
            done = ST.db_now(engine)
            in_time = done < T.entry_open(entry)
            if in_time and head is not None:
                log.write("append_receipt", session=session.isoformat(), through_sha256=head,
                          completed_db=done.isoformat())
            elif not in_time:
                log.write("failure", stage="append", error="Late", reason="on disk only after the entry open")
        except Exception as exc:
            log.write("failure", stage="write", error=type(exc).__name__, reason=ST._short(exc))
            log.write("run_end", session=session.isoformat(), status="FAILED")
            raise
        counts = Counter(f"{x['family']}/{cls}" for x, (cls, _) in calls)
        return log.write("run_end", session=session.isoformat(), status="OK" if in_time else "LATE", events=len(calls),
                         records=len(records), written=written, counts=dict(sorted(counts.items())))


def _nth_session(day: date, n: int, cal: S.Calendar) -> date:
    for _ in range(n):
        day = S.next_session(day, cal)
    return day


def _calls(engine: Any, lines: Sequence[Mapping[str, Any]], open_now: Mapping[str, DR.Window], session: date,
           d: datetime, qualified: Sequence[str], cal: S.Calendar) -> list[tuple[Mapping, tuple[str, dict]]]:
    read = [x for x in lines if x["class"] == T.READ]
    filings = RD.read_filings(engine, [x["accession"] for x in read], d, qualified) if read else {}
    accepted = {}
    for x in read:
        one = filings[x["accession"]].one
        if one is None:  # the universe run read exactly one version at this same D
            raise WriteRefused(f"{x['accession']}: its 8-K no longer replays as one version at D")
        accepted[x["accession"]] = one["acceptance_utc"].astimezone(UTC)
    bars: dict[str, dict[date, FU.Bar | str]] = {}
    if read:
        first = min(S._sessions_ending(S.prev_close_date(a, cal), S.VOL_CLOSES, cal)[0] for a in accepted.values())
        days = UR.PC.sessions_between(first, session, cal)
        got = RD.read_bars(engine, [x["perma"] for x in read], first, session, days, d, qualified)
        bars = {i: {day: (FU.Bar(r.one["close"], r.one["volume"], r.one["div_cash"], r.one["split_factor"]) if r.one
                          else (r.exclusion or RD.MISSING)) for day, r in per.items()} for i, per in got.items()}
    out: list[tuple[Mapping, tuple[str, dict]]] = []
    for x in lines:
        if x["class"] == T.READ:
            call = call_of(x, open_now[x["family"]], accepted[x["accession"]], bars.get(x["perma"], {}), cal)
        elif x["class"] == T.EXCLUDED:
            call = (T.EXCLUDED, {"exclusion_kind": x["exclusion_kind"]})
        else:
            call = (x["class"], {})
        out.append((x, call))
    return out


def main(argv: Iterable[str] | None = None, *, engine: Any = None, run_dir: Path | None = None,
         root: Path = ROOT) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.decision_log", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    w = sub.add_parser("write", help="log one session's decisions; refused while no window is open")
    w.add_argument("--session", required=True, type=date.fromisoformat)
    args = ap.parse_args(list(argv) if argv is not None else None)
    try:
        end = write(engine or ST.writer_engine, run_dir or ST.run_dir, args.session, root=root)
    except (NotOpen, WriteRefused) as exc:
        print(json.dumps({"status": type(exc).__name__, "reason": str(exc)}, sort_keys=True))
        return 2
    print(json.dumps({k: end[k] for k in ("run_id", "status", "session", "events", "written")}, sort_keys=True))
    return 0 if end["status"] == "OK" else 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
