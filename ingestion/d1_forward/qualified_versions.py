"""The qualified-versions record of forward D1 (GRID #1129; contract §10.7, §10.9 rules 2 and 3).

The record is ``docs/research/d1-qualified-versions.json``. It holds one entry per version a reviewer qualified:
the three producers and the reader. Each entry holds:
- the version string, or ``reader``;
- the commit it was reviewed at, and any later head where a reviewer re-confirmed it unchanged;
- every file its ``CODE`` names (``named_files``), and every other file that decides its output
  (``unnamed_deciding_files``: ``d1_selection.py`` for the collector and the capture, and the calendar and
  ``d1_ranking.py`` for all three producers), each with its sha256;
- the verdict, its URL and the reviewing session.

**The rule** (the 7723061145 verdict, item 6). A version stands at a head only if every file of its entry still has
the recorded hash. A ``decide`` run is trusted only when its ``run_start.code`` shows ``dirty: false`` and the
universe run's hashes, and its qualified list names only producer versions of the record.

What this module adds:
- :func:`producer_versions` is the ``--qualified`` input of ``universe_run decide``, read from the record. It
  refuses, and prints nothing, when any entry's file differs from the record or the reader has no entry. So
  ``--qualified "$(python -m ingestion.d1_forward.qualified_versions versions)"`` fails closed: an empty list makes
  ``decide`` refuse to run. Nothing defaults silently. ``universe_run.py`` itself is unchanged, since its hash is
  part of ``d1-universe-run-v2``.
- :func:`check_decide_run` applies the rule to a ``decide`` run's ``run_start``.
- :func:`session_tally` counts a session's decision log for the burn-in and window-open counts. It counts each
  ``unreadable`` failure line (an 8-K row that does not parse) as an event and an input exclusion, by accession
  (note U1 of the 7723061145 verdict: rule 3 counts every input exclusion).
- :func:`tables_check` is the receipts design §9 refusal of a receipts table or store with row-level security or a
  child table (note D1), run before ``decide`` rather than inside the qualified reader.

This module writes nothing and reads no D1 price or outcome. ``tests/test_d1_qualified_versions.py`` fails when any
recorded file's hash differs from the file in the tree, so qualified code cannot change without a new record.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

from sqlalchemy import text

from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR

ROOT = Path(__file__).resolve().parents[2]
RECORD_PATH = ROOT / "docs" / "research" / "d1-qualified-versions.json"
SCHEMA = "d1-qualified-versions/1"
READER = "reader"
PRODUCER = "producer"
UNREADABLE_KIND = "unreadable"

#: The tables a forward-D1 read trusts (design §9: none may carry row-level security or a child table).
D1_TABLES = ("d1_visibility_receipts", "d1_edgar_filings", "d1_price_bars", "d1_snapshots")

#: Each name resolved as the reader resolves it, through the search path.
_TABLE_STATE = text(
    "SELECT t.n, c.oid IS NOT NULL, coalesce(c.relrowsecurity, false), coalesce(c.relforcerowsecurity, false), "
    "EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = c.oid) "
    "FROM unnest(CAST(:names AS text[])) AS t(n) LEFT JOIN pg_class c ON c.oid = to_regclass(t.n)")


class QualificationError(RuntimeError):
    """The record does not stand at this tree, or a run does not rest on it."""


def load(path: Path | None = None) -> dict:
    """The record, checked for shape: every entry has a version, a kind, a reviewed commit, files with hashes, a
    verdict and its URL; versions are unique; exactly one entry is the reader."""
    rec = json.loads(Path(path or RECORD_PATH).read_text(encoding="utf-8"))
    if rec.get("schema") != SCHEMA:
        raise QualificationError(f"the record's schema is {rec.get('schema')!r}, not {SCHEMA!r}")
    entries = rec.get("entries") or []
    for e in entries:
        missing = [k for k in ("version", "kind", "reviewed_commit", "named_files", "unnamed_deciding_files",
                               "verdict", "verdict_url") if not e.get(k) and e.get(k) != {}]
        if missing or not e["named_files"]:
            raise QualificationError(f"entry {e.get('version')!r} lacks {missing or ['named_files']}")
        if e["kind"] not in (PRODUCER, READER):
            raise QualificationError(f"entry {e['version']!r} has kind {e['kind']!r}")
    versions = [e["version"] for e in entries]
    if len(set(versions)) != len(versions):
        raise QualificationError("a version is recorded twice")
    if [e["kind"] for e in entries].count(READER) != 1:
        raise QualificationError("the record needs exactly one reader entry")
    return rec


def files_of(entry: Mapping) -> dict[str, str]:
    return {**entry["named_files"], **entry["unnamed_deciding_files"]}


def file_sha256(rel: str, root: Path = ROOT) -> str | None:
    p = Path(root) / rel
    return hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else None


def mismatches(record: Mapping, root: Path = ROOT) -> list[dict]:
    """Every recorded file whose hash in the tree at ``root`` differs from the record (None: the file is gone)."""
    out = []
    for e in record["entries"]:
        for rel, want in sorted(files_of(e).items()):
            got = file_sha256(rel, root)
            if got != want:
                out.append({"version": e["version"], "path": rel, "recorded": want, "on_disk": got})
    return out


def producer_versions(record: Mapping, root: Path = ROOT) -> list[str]:
    """The producer versions ``decide`` may trust (its ``--qualified``). Refuses unless every entry, the reader's
    included, stands at ``root``."""
    bad = mismatches(record, root)
    if bad:
        raise QualificationError("qualified code differs from the record: " + ", ".join(
            f"{b['version']}:{b['path']}" for b in bad))
    return sorted(e["version"] for e in record["entries"] if e["kind"] == PRODUCER)


def entry(record: Mapping, version: str) -> dict:
    for e in record["entries"]:
        if e["version"] == version:
            return e
    raise QualificationError(f"{version!r} is not in the record")


def check_decide_run(record: Mapping, run_start: Mapping) -> list[str]:
    """Why a ``decide`` run's ``run_start`` does not rest on the record (empty when it does)."""
    why: list[str] = []
    if run_start.get("kind") != "run_start" or run_start.get("mode") != "decide":
        return ["not a decide run_start"]
    version = run_start.get("producer_version")
    try:
        e = entry(record, version)
    except QualificationError as exc:
        return [str(exc)]
    code = run_start.get("code") or {}
    if code.get("dirty") is not False:
        why.append(f"dirty is {code.get('dirty')!r}, not false")
    if not code.get("revision"):
        why.append("no revision")
    if (code.get("files_sha256") or {}) != e["named_files"]:
        why.append("files_sha256 differs from the record's named files")
    producers = {x["version"] for x in record["entries"] if x["kind"] == PRODUCER}
    qualified = run_start.get("qualified") or []
    if not qualified:
        why.append("no qualified versions")
    extra = sorted(set(qualified) - producers)
    if extra:
        why.append(f"qualified names versions outside the record: {extra}")
    return why


def session_tally(root: Path, session: date) -> dict:
    """A session's decision log, counted (rule 3). Each ``unreadable`` failure line is one more event and one more
    input exclusion of kind ``unreadable``, by accession; an accession that also has a decision counts once, as
    its decision. Returns the run, the events, the counts by class, and the input exclusions by kind."""
    run_id = UR.decision_log(root, session)
    if run_id is None:
        return {"session": session.isoformat(), "run_id": None, "events": 0, "by_class": {},
                "input_exclusions": {}, "unreadable_accessions": []}
    recs = [r for r in ST.read_records(root, UR.PRODUCER, ["decision", "failure"]) if r.get("run_id") == run_id]
    decisions = {r["accession"]: r for r in recs if r["kind"] == "decision"}
    unreadable = sorted({r["accession"] for r in recs if r["kind"] == "failure" and r.get("stage") == UR.UNREADABLE
                         and r.get("accession") and r["accession"] not in decisions})
    by_class = Counter(r["class"] for r in decisions.values())
    kinds = Counter(r["exclusion_kind"] for r in decisions.values() if r.get("exclusion_kind"))
    if unreadable:
        by_class["EXCLUDED"] += len(unreadable)
        kinds[UNREADABLE_KIND] += len(unreadable)
    return {"session": session.isoformat(), "run_id": run_id, "events": len(decisions) + len(unreadable),
            "by_class": dict(sorted(by_class.items())), "input_exclusions": dict(sorted(kinds.items())),
            "unreadable_accessions": unreadable}


def tables_check(engine: Any, tables: Sequence[str] = D1_TABLES) -> list[str]:
    """Why the forward-D1 tables are not safe to read (design §9): a table missing, or with row-level security, or
    with a child table. Empty when they are safe."""
    with engine.connect() as conn:
        rows = {r[0]: r for r in conn.execute(_TABLE_STATE, {"names": list(tables)})}
    why = []
    for t in tables:
        r = rows.get(t)
        if r is None or not r[1]:
            why.append(f"{t}: missing")
            continue
        if r[2] or r[3]:
            why.append(f"{t}: row-level security")
        if r[4]:
            why.append(f"{t}: has a child table")
    return why


def _parse_session(s: str) -> date:
    return date.fromisoformat(s)


def main(argv: Iterable[str] | None = None, *, engine: Any = None, root: Path | None = None,
         record_path: Path | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingestion.d1_forward.qualified_versions", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("versions", help="print the --qualified list; exit 1, printing nothing, unless every entry stands")
    sub.add_parser("check", help="print every entry and whether it stands at this tree")
    a = sub.add_parser("audit-run", help="check a session's decision-log run_start against the record")
    a.add_argument("--session", type=_parse_session, required=True)
    t = sub.add_parser("tally", help="count a session's decision log, unreadable lines included")
    t.add_argument("--session", type=_parse_session, required=True)
    sub.add_parser("tables", help="refuse row-level security or child tables on the forward-D1 tables")
    args = ap.parse_args(list(argv) if argv is not None else None)
    try:
        rec = load(record_path)
    except (OSError, ValueError, QualificationError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    if args.cmd == "versions":
        try:
            print(",".join(producer_versions(rec)))
        except QualificationError as exc:
            print(f"refused: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.cmd == "check":
        bad = mismatches(rec)
        stands = {e["version"]: not any(b["version"] == e["version"] for b in bad) for e in rec["entries"]}
        print(json.dumps({"stands": stands, "mismatches": bad}, indent=2, sort_keys=True))
        return 0 if not bad else 1
    if args.cmd == "tables":
        why = tables_check(engine if engine is not None else UR.read_engine())
        print(json.dumps({"refusals": why}, sort_keys=True))
        return 0 if not why else 1
    runs = Path(root) if root is not None else ST.run_dir()
    if args.cmd == "tally":
        print(json.dumps(session_tally(runs, args.session), sort_keys=True))
        return 0
    run_id = UR.decision_log(runs, args.session)
    start = next((r for r in ST.read_records(runs, UR.PRODUCER, ["run_start"]) if r.get("run_id") == run_id), None)
    why = ["no decision log"] if start is None else check_decide_run(rec, start)
    print(json.dumps({"session": args.session.isoformat(), "run_id": run_id, "trusted": not why, "why": why},
                     sort_keys=True))
    return 0 if not why else 1


if __name__ == "__main__":
    raise SystemExit(main())
