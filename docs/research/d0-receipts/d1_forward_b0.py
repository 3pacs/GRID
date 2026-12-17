"""Forward D1: the sealed receipt of the burn-in start B₀ (contract §10.9 rule 2; GRID #1129).

Rule 2: "The burn-in starts at B₀, the first session on which the three forward producers run under the forward
clock rule: the EDGAR collector, the price capture and the universe-and-identity run. Each must be at a producer
version the independent reviewer has qualified (§10.7). A sealed receipt records B₀." The owner ruled that the agent
records B₀ automatically and then tells him.

**What it reads.** Only the producers' run records under the D1 run directory (``GRID_D1_RUN_DIR``, or ``--root``),
through the functions their own CLIs call, as the morning check does, and the qualified-versions record in this
tree. No database, no writer password, no lock, no price, no outcome and no holdout. It writes nothing: the receipt
goes to standard output.

**What it decides.** Each regular session from the first one on which any of the three producers has a run record,
through ``--through``, in order, until one passes all three:

1. **collector**: ``edgar_collector status --session S`` is ``OK`` (ruling (c)), and every poll that status reads
   (started from the previous session's close less the acceptance margin, up to D) ran at the qualified collector
   version, its ``run_start`` files hashing as the record's named files.
2. **capture**: a scheduled ``daily`` capture of S ended ``OK`` or ``PARTIAL`` with ``before_deadline: true``, at the
   qualified capture version.
3. **universe run**: a ``snapshot`` of S ended ``OK`` with ``before_deadline: true`` at the qualified universe-run
   version with ``dirty: false``; and S's decision log (its first ``OK`` decide) has ``decision_log: true`` and its
   ``run_start`` rests on the record (``qualified_versions audit-run``: trusted).

B₀ is the first session that passes. Every earlier session is listed with why it did not.

**What it records.** For each run it relies on: the run id, the producer version, the ``run_start`` revision and
``dirty`` (the collector and the capture record none), whether ``files_sha256`` equals the record's named files, and
the ``run_start`` and ``run_end`` lines it read: file, line number, ``seq`` and the line's own chain ``sha256``. The
receipt is sealed with the sha256 of its canonical body (``receipt_sha256``).

**As of the seal.** Every derivation reads the records as of one instant, ``records_as_of`` (the moment it ran,
unless given): a line whose ``at`` is later is not read, for the collector's status and the decision log too. So a
later run (a hand capture, a later snapshot, a rerun) never changes what the receipt derives.

**Re-verifying.** ``--verify RECEIPT`` checks the seal, re-reads every cited line and re-hashes it by the chain rule
(``store._line_sha``), then derives the receipt again from the records with the receipt's own ``through`` and
``records_as_of`` and compares everything but the seal. It exits 0 when all of that holds.

Run from a checkout (repository root on ``PYTHONPATH``):
``GRID_D1_RUN_DIR=<run dir> python docs/research/d0-receipts/d1_forward_b0.py --through 2026-12-16``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from analysis import d1_forward_rules as R
from analysis import d1_selection as S
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR

SCHEMA = "d1-forward-b0/1"
ENDED = ("OK", "PARTIAL")
KINDS = ("run_start", "run_end")
COLLECTOR_KINDS = ("run_start", "coverage", "run_end")  # what the collector's status reads
SCRIPT = Path(__file__).resolve()
RULE = ("contract §10.9 rule 2: the burn-in starts at B₀, the first session on which the three forward producers "
        "run under the forward clock rule, each at a producer version the independent reviewer has qualified (§10.7)")


def canonical(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def seal(body: Mapping[str, Any]) -> dict[str, Any]:
    body = {k: v for k, v in body.items() if k != "receipt_sha256"}
    return {**body, "receipt_sha256": hashlib.sha256(canonical(body)).hexdigest()}


# ------------------------------------------------------------------------------------------------- the records


def lines(root: Path, producer: str, kinds: Iterable[str] = KINDS, *,
          as_of: datetime | None = None) -> Iterator[tuple[dict, dict]]:
    """``(record, where)`` for each line of ``kinds`` in a producer's run records, streamed file by file in date
    order, leaving out any line whose ``at`` is after ``as_of``. ``where`` cites the line: file (relative to the run
    directory), line number, ``seq`` and its ``sha256``. A capture warm-up file holds about a million lines, so only
    lines naming one of ``kinds`` are parsed (the records are compact, sorted-key JSON); the parsed ``kind`` still
    decides."""
    marks = [f'"kind":"{k}"' for k in kinds]
    want = set(kinds)
    for path in sorted((Path(root) / producer).glob("runs-*.jsonl")):
        with open(path, encoding="ascii") as fh:
            for n, line in enumerate(fh, start=1):
                if any(m in line for m in marks):
                    rec = json.loads(line)
                    if rec.get("kind") in want and (as_of is None or R._ts(rec["at"]) <= as_of):
                        yield rec, {"file": f"{producer}/{path.name}", "line": n, "seq": rec.get("seq"),
                                    "sha256": rec.get("sha256")}


def _runs(pairs: Iterable[tuple[dict, dict]]) -> dict[str, dict]:
    """Each run's ``run_start`` and ``run_end`` with where each was read, by run id."""
    out: dict[str, dict] = {}
    for rec, where in pairs:
        if rec.get("kind") not in KINDS:
            continue
        run = out.setdefault(rec["run_id"], {})
        run.setdefault(rec["kind"], (rec, where))  # a run writes one of each; the first is the one cited
    return out


def _et_date(at: str) -> date:
    return datetime.fromisoformat(at).astimezone(S.ET).date()


# ------------------------------------------------------------------------------------------------- the checks


def _version(record: Mapping, run: Mapping, version: str, *, need_dirty: bool) -> dict:
    """A run's code against the record: its version, revision, dirty, and whether its files hash as named."""
    start, where_start = run.get("run_start", (None, None))
    end, where_end = run.get("run_end", (None, None))
    why: list[str] = []
    code = (start or {}).get("code") or {}
    named = QV.entry(record, version)["named_files"]
    if start is None:
        why.append("no run_start")
    elif start.get("producer_version") != version:
        why.append(f"version {start.get('producer_version')!r}, not {version!r}")
    files_match = bool(code) and (code.get("files_sha256") or {}) == named
    if start is not None and not files_match:
        why.append("files_sha256 differs from the record's named files")
    if start is not None and not code.get("revision"):
        why.append("no revision")
    if need_dirty and start is not None and code.get("dirty") is not False:
        why.append(f"dirty is {code.get('dirty')!r}, not false")
    rid = (start or end or {}).get("run_id")
    return {"run_id": rid, "producer_version": (start or end or {}).get("producer_version"),
            "revision": code.get("revision"), "dirty": code.get("dirty"), "files_match_record": files_match,
            "qualified": not why, "why": why, "run_start_line": where_start, "run_end_line": where_end}


def check_collector(records: list[dict], record: Mapping, runs: Mapping[str, dict], session: date,
                    cal: S.Calendar) -> dict:
    # ``edgar_collector status``: EC.session_status, fed the same lines as of the seal.
    st = R.session_collector_status(R.polls_from_records(records), session, cal)
    d = datetime.combine(session, S.DEADLINE_ET, tzinfo=S.ET).astimezone(UTC)
    since = R._close(R._prev_session(session, cal), cal) - S.ACCEPTANCE_MARGIN
    relied = []
    for rid, run in runs.items():
        end = run.get("run_end", (None,))[0]
        first = end or run.get("run_start", (None,))[0]  # a poll stopped before its run_end still counts (FAILED)
        if first and first.get("mode") == "poll" and first.get("started_db") \
                and since <= R._ts(first["started_db"]) < d:
            v = _version(record, run, EC.PRODUCER_VERSION, need_dirty=False)
            relied.append({**v, "status": (end or {}).get("status", "FAILED (no run_end)"),
                           "continuous": (end or {}).get("continuous"), "started_db": first["started_db"],
                           "ended_db": (end or {}).get("ended_db"), "closing": rid == st.closing_run_id})
    relied.sort(key=lambda r: (r["started_db"], r["run_id"]))
    why = [] if st.status == "OK" else [f"status {st.status}: {st.reason}"]
    why += [f"poll {r['run_id']}: {'; '.join(r['why'])}" for r in relied if not r["qualified"]]
    return {"ok": not why, "why": why, "status": st.status, "reason": st.reason,
            "closing_run_id": st.closing_run_id, "polls": relied}


def check_capture(record: Mapping, runs: Mapping[str, dict], session: date) -> dict:
    found = []
    for run in runs.values():
        end = run.get("run_end", (None,))[0]
        if end and end.get("mode") == "daily" and end.get("session") == session.isoformat():
            v = _version(record, run, PC.PRODUCER_VERSION, need_dirty=False)
            on_rule = bool(end.get("scheduled")) and end.get("status") in ENDED and end.get("before_deadline") is True
            found.append({**v, "scheduled": end.get("scheduled"), "status": end.get("status"),
                          "before_deadline": end.get("before_deadline"), "stored_new": end.get("stored_new"),
                          "failed": end.get("failed"), "counts": on_rule and v["qualified"]})
    found.sort(key=lambda r: r["run_end_line"]["line"] if r["run_end_line"] else 0)
    ok = any(r["counts"] for r in found)
    why = [] if ok else (["no scheduled daily capture of the session"] if not found else
                         ["no scheduled daily capture ended OK or PARTIAL before D at the qualified version"])
    return {"ok": ok, "why": why, "runs": found}


def decision_log(ends: Iterable[dict], session: date) -> str | None:
    """``universe_run.decision_log`` on the lines as of the seal: the session's first decide that ended OK."""
    for r in ends:
        if r.get("mode") == "decide" and r.get("session") == session.isoformat() and r.get("status") == "OK":
            return r["run_id"]
    return None


def check_universe(ends: list[dict], record: Mapping, runs: Mapping[str, dict], session: date) -> dict:
    snaps, decides = [], []
    for run in runs.values():
        end = run.get("run_end", (None,))[0]
        if not end or end.get("session") != session.isoformat():
            continue
        v = _version(record, run, UR.PRODUCER_VERSION, need_dirty=True)
        if end.get("mode") == "snapshot":
            snaps.append({**v, "status": end.get("status"), "before_deadline": end.get("before_deadline"),
                          "counts": end.get("status") == "OK" and end.get("before_deadline") is True
                          and v["qualified"]})
        elif end.get("mode") == "decide":
            decides.append({**v, "status": end.get("status"), "decision_log": end.get("decision_log"),
                            "events": end.get("events")})
    log_id = decision_log(ends, session)
    decide = next((d for d in decides if d["run_id"] == log_id), None)
    why: list[str] = []
    if not any(s["counts"] for s in snaps):
        why.append("no snapshot" if not snaps else "no OK snapshot before D at the qualified version")
    if decide is None:
        why.append("no decide" if not decides else "no OK decide")
    else:
        start = runs[log_id]["run_start"][0] if "run_start" in runs[log_id] else {}
        audit = QV.check_decide_run(record, start)
        decide["audit_why"] = audit
        if decide["decision_log"] is not True:
            why.append("the decision log's run_end lacks decision_log: true")
        if audit:
            why.append("audit-run not trusted: " + "; ".join(audit))
    snaps.sort(key=lambda r: r["run_end_line"]["line"] if r["run_end_line"] else 0)
    return {"ok": not why, "why": why, "snapshots": snaps, "decision_log_run_id": log_id, "decide": decide}


def candidate_sessions(all_runs: Mapping[str, Mapping[str, dict]], through: date, cal: S.Calendar) -> list[date]:
    """The regular sessions from the ET date of the first run record of any of the three producers through
    ``through``."""
    ats = [rec["at"] for runs in all_runs.values() for run in runs.values() for rec, _ in run.values()]
    if not ats:
        return []
    d, out = min(_et_date(a) for a in ats), []
    while d <= through:
        if cal.is_open(d):
            out.append(d)
        d += timedelta(days=1)
    return out


def derive(root: Path, through: date, *, as_of: datetime | None = None, record_path: Path | None = None,
           cal: S.Calendar | None = None) -> dict:
    """The sealed B₀ receipt from the run records under ``root`` as of ``as_of`` (default: now), examining sessions
    through ``through``."""
    cal = cal or S.RegularCalendar()
    if as_of is not None and as_of.tzinfo is None:
        raise ValueError("as_of must be time-zone aware")
    as_of = (as_of or datetime.now(UTC)).astimezone(UTC)
    record_path = Path(record_path or QV.RECORD_PATH)
    record = QV.load(record_path)
    col = list(lines(root, EC.PRODUCER, COLLECTOR_KINDS, as_of=as_of))
    uni = list(lines(root, UR.PRODUCER, as_of=as_of))
    all_runs = {EC.PRODUCER: _runs(col), PC.PRODUCER: _runs(lines(root, PC.PRODUCER, as_of=as_of)),
                UR.PRODUCER: _runs(uni)}
    col_records = [r for r, _ in col]
    uni_ends = [r for r, _ in uni if r.get("kind") == "run_end"]
    sessions, b0 = [], None
    for s in candidate_sessions(all_runs, through, cal):
        row = {"session": s.isoformat(),
               "collector": check_collector(col_records, record, all_runs[EC.PRODUCER], s, cal),
               "capture": check_capture(record, all_runs[PC.PRODUCER], s),
               "universe_run": check_universe(uni_ends, record, all_runs[UR.PRODUCER], s)}
        row["all_three"] = all(row[k]["ok"] for k in ("collector", "capture", "universe_run"))
        sessions.append(row)
        if row["all_three"]:
            b0 = s
            break
    versions = {p: v for p, v in ((EC.PRODUCER, EC.PRODUCER_VERSION), (PC.PRODUCER, PC.PRODUCER_VERSION),
                                  (UR.PRODUCER, UR.PRODUCER_VERSION))}
    return seal({
        "schema": SCHEMA, "issue": "https://github.com/3pacs/GRID/issues/1129", "rule": RULE,
        "b0": b0.isoformat() if b0 else None, "through": through.isoformat(),
        "producer_versions": versions,
        "record_sha256": hashlib.sha256(record_path.read_bytes()).hexdigest(),
        "record_named_files": {v: QV.entry(record, v)["named_files"] for v in versions.values()},
        "script_sha256": hashlib.sha256(SCRIPT.read_bytes()).hexdigest(),
        "reads": "the three producers' run records (run_start and run_end lines) and the qualified-versions record; "
                 "no database, no price, no outcome, no holdout; writes nothing",
        "records_as_of": as_of.isoformat(),
        "sessions": sessions,
    })


# ------------------------------------------------------------------------------------------------- verify


def cited_lines(receipt: Mapping) -> list[dict]:
    out: list[dict] = []

    def walk(x: Any) -> None:
        if isinstance(x, dict):
            for k, v in x.items():
                if k in ("run_start_line", "run_end_line") and isinstance(v, dict):
                    out.append(v)
                else:
                    walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)

    walk(receipt.get("sessions"))
    return out


def verify(receipt: Mapping, root: Path, *, record_path: Path | None = None, cal: S.Calendar | None = None) -> list[str]:
    """Why ``receipt`` does not hold against the run records under ``root`` (empty when it does)."""
    why: list[str] = []
    body = {k: v for k, v in receipt.items() if k != "receipt_sha256"}
    if receipt.get("receipt_sha256") != hashlib.sha256(canonical(body)).hexdigest():
        why.append("receipt_sha256 does not match the receipt body")
    if receipt.get("schema") != SCHEMA:
        why.append(f"schema {receipt.get('schema')!r}")
    cites = cited_lines(receipt)
    by_file: dict[str, dict[int, dict]] = {}
    for c in cites:
        by_file.setdefault(c["file"], {})[c["line"]] = c
    for rel, want in sorted(by_file.items()):
        path = Path(root) / rel
        if not path.is_file():
            why.append(f"{rel}: missing")
            continue
        left = dict(want)
        with open(path, encoding="ascii") as fh:
            for n, line in enumerate(fh, start=1):
                c = left.pop(n, None)
                if c is None:
                    continue
                rec = json.loads(line)
                sha = rec.pop("sha256", None)
                if sha != c["sha256"] or ST._line_sha(rec) != sha or rec.get("seq") != c["seq"]:
                    why.append(f"{rel}:{n}: the line does not hash as cited")
                if not left:
                    break
        why += [f"{rel}:{n}: no such line" for n in sorted(left)]
    again = derive(root, date.fromisoformat(receipt["through"]), as_of=datetime.fromisoformat(receipt["records_as_of"]),
                   record_path=record_path, cal=cal)
    strip = ("receipt_sha256", "script_sha256")
    if {k: v for k, v in again.items() if k not in strip} != {k: v for k, v in receipt.items() if k not in strip}:
        why.append("the records derive a different receipt")
    if again["script_sha256"] != receipt.get("script_sha256"):
        why.append("this script differs from the one that derived the receipt")
    return why


def main(argv: Iterable[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", type=Path, default=None, help="the D1 run directory (default: $GRID_D1_RUN_DIR)")
    ap.add_argument("--through", type=date.fromisoformat, help="the last session to examine (derive)")
    ap.add_argument("--as-of", type=datetime.fromisoformat, help="read the records as of this instant (derive; "
                    "default: now)")
    ap.add_argument("--verify", type=Path, help="a receipt to verify against the records")
    args = ap.parse_args(list(argv) if argv is not None else None)
    root = args.root or (Path(os.environ["GRID_D1_RUN_DIR"]) if os.environ.get("GRID_D1_RUN_DIR") else None)
    if root is None:
        ap.error("no run directory: set GRID_D1_RUN_DIR or pass --root")
    if args.verify:
        why = verify(json.loads(args.verify.read_text(encoding="utf-8")), root)
        print(json.dumps({"ok": not why, "why": why}, indent=1))
        return 0 if not why else 1
    if args.through is None:
        ap.error("--through is required to derive")
    print(json.dumps(derive(root, args.through, as_of=args.as_of), indent=1, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
