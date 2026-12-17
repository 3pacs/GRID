"""Idea queue for the intraday module factory: the file the factory takes its next run from, one run at a time.

``analysis/cross_section_queue.py`` does this for the cross-section factory; this is the same thing for
``analysis/module_factory.py``. Each entry in ``docs/research/module-factory-queue.json`` is one idea to rank on the
development days: what it is, where it came from, how it differs from the runs already on the ledger, and the run
file terms that test it (features, thresholds, decision times, horizons). An entry is reviewed like any other change
before it is merged; a scheduled job then needs no person to launch it.

The order is the queue's: ``next`` is the first entry whose status is ``queued`` and whose run the ledger has not
declared. An entry's run id carries its version (``mfq-<id>-v<version>``); a run the ledger declared is never run
again, whether it ended in a result or was abandoned, so an entry gets one look per version and a failing entry can
not loop. A changed entry is a new version, never an edit.

What a run is, and is not: a development-days ranking under the run's own max-T bar. A selected module is a candidate
for the pre-screen and a live slot, never a finding (``module_factory`` report ``note``). Every run adds to the
ledger's count of modules declared, which is the record of how wide the search has been.

    python -m analysis.module_factory_queue status [--queue Q] [--ledger L --anchor A]
    python -m analysis.module_factory_queue run --data-dir DIR --ledger L --anchor A --out-root ROOT [--queue Q] \\
        [--oi-archive FILE] [--macro FILE]

``run`` prints one JSON line. Exit 0: a run was recorded, or nothing is queued (``"idle": true``). Exit 2: refused
before anything was declared. An entry that needs a frozen side input (``oi_archive_sha256``, ``macro_sha256``) runs
only when that file is passed; until it is staged, mark the entry ``blocked`` so it does not hold the queue.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from analysis import ledger_steered_exploration as lse
from analysis import module_factory as mf
from analysis.cross_section_queue import declared
from analysis.offline_research_proof import write_once

SCHEMA = "module-factory-idea-queue/1"
DEFAULT_QUEUE = Path(__file__).resolve().parent.parent / "docs" / "research" / "module-factory-queue.json"
STATUSES = ("queued", "blocked", "retired")
# run file terms an entry or the defaults may set; run_id is derived, symbol is the factory's own
RUN_KEYS = set(mf.RunFile.__dataclass_fields__) - {"run_id", "symbol"}
NOTE_KEYS = {"id", "version", "status", "blocked_reason", "retired_reason", "idea", "source", "differs_from"}
REQUIRED_RUN = ("first_session", "last_session", "decision_times", "horizons", "features", "z_thresholds")


class QueueError(ValueError):
    """A queue file the reader refuses."""


def run_id(entry: dict) -> str:
    return f"mfq-{entry['id']}-v{entry['version']}"


def run_file(queue: dict, entry: dict) -> dict:
    """The factory run file for one entry: the queue's defaults, then the entry's own run terms. Deterministic, so
    the same entry gives the same file."""
    body = {k: queue["defaults"][k] for k in sorted(queue["defaults"])}
    body.update({k: entry[k] for k in sorted(entry) if k in RUN_KEYS})
    body["run_id"] = run_id(entry)
    return body


def _entry_problem(e: dict) -> str | None:
    if not isinstance(e, dict) or set(e) - NOTE_KEYS - RUN_KEYS:
        return f"unknown keys {sorted(set(e) - NOTE_KEYS - RUN_KEYS) if isinstance(e, dict) else e}"
    if not (isinstance(e.get("id"), str) and e["id"] and all(c.isalnum() or c == "-" for c in e["id"])):
        return "id is letters, digits and '-'"
    if type(e.get("version")) is not int or e["version"] < 1:
        return "version is a whole number from 1"
    if e.get("status") not in STATUSES:
        return f"status is one of {STATUSES}"
    for need in ("idea", "source", "differs_from"):
        if not (isinstance(e.get(need), str) and e[need].strip()):
            return f"{need} is required: say it in a sentence"
    if e["status"] == "blocked" and not e.get("blocked_reason"):
        return "a blocked entry says why"
    if e["status"] == "retired" and not e.get("retired_reason"):
        return "a retired entry says why"
    return None


def load_queue(path: Path = DEFAULT_QUEUE) -> dict:
    """The queue, checked: every entry well formed, (id, version) unique, and every queued entry's run file one the
    factory accepts (so the development window and the holdout refusal are the factory's own)."""
    q = json.loads(Path(path).read_text())
    if not isinstance(q, dict) or q.get("schema") != SCHEMA or not isinstance(q.get("entries"), list) \
            or not isinstance(q.get("defaults"), dict):
        raise QueueError(f"not a {SCHEMA} file")
    if set(q["defaults"]) - RUN_KEYS:
        raise QueueError(f"defaults may set run file terms only: {sorted(set(q['defaults']) - RUN_KEYS)}")
    seen = set()
    for e in q["entries"]:
        why = _entry_problem(e)
        if why:
            raise QueueError(f"entry {e.get('id') if isinstance(e, dict) else e}: {why}")
        if (e["id"], e["version"]) in seen:
            raise QueueError(f"entry {e['id']} v{e['version']} appears twice")
        seen.add((e["id"], e["version"]))
        if e["status"] == "queued":
            body = run_file(q, e)
            missing = [k for k in REQUIRED_RUN if k not in body]
            if missing:
                raise QueueError(f"entry {e['id']}: no {missing} in the entry or the defaults")
            try:
                mf.RunFile.from_dict(body)
            except (mf.RunFileError, TypeError) as exc:
                raise QueueError(f"entry {e['id']}: the factory refuses its run file ({exc})") from exc
    return q


def status(queue: dict, ledger: lse.Ledger | None = None) -> list[dict]:
    runs = declared(ledger)
    out = []
    for e in queue["entries"]:
        row = {"id": e["id"], "version": e["version"], "status": e["status"], "run_id": run_id(e),
               "run": runs.get(run_id(e)), "why": e.get("blocked_reason") or e.get("retired_reason")}
        if e["status"] == "queued":
            row["modules"] = mf.RunFile.from_dict(run_file(queue, e)).trial_count()
        out.append(row)
    return out


def next_entry(queue: dict, ledger: lse.Ledger | None) -> dict | None:
    runs = declared(ledger)
    return next((e for e in queue["entries"] if e["status"] == "queued" and run_id(e) not in runs), None)


def run_next(queue_path: Path, data_dir: Path, ledger: lse.Ledger, out_root: Path, oi_archive: Path | None = None,
             macro_snapshot: Path | None = None) -> dict | None:
    """Run the next queued entry through the factory; ``None`` when nothing is queued. Writes ``<run id>.run.json``
    once, then the factory's output in ``<out_root>/<run id>/``. Returns the factory's report."""
    q = load_queue(queue_path)
    e = next_entry(q, ledger)
    if e is None:
        return None
    body = run_file(q, e)
    spec = mf.RunFile.from_dict(body)
    # the side inputs are passed with, and only with, the entries that name them (module_factory.run checks the hashes)
    oi = oi_archive if spec.oi_archive_sha256 else None
    macro = macro_snapshot if spec.macro_sha256 else None
    if (spec.oi_archive_sha256 and oi is None) or (spec.macro_sha256 and macro is None):
        raise QueueError(f"entry {e['id']} needs a frozen side input that was not passed; stage it or mark the entry blocked")
    out_root = Path(out_root)
    out_root.mkdir(parents=True, exist_ok=True)
    rf = out_root / f"{run_id(e)}.run.json"
    if rf.exists():  # an earlier attempt stopped before the ledger declared it: the same file is reused, never changed
        if json.loads(rf.read_text()) != body:
            raise QueueError(f"{rf.name} exists and differs from the entry: a changed entry is a new version")
    else:
        write_once(rf, body)
    if (out_root / run_id(e)).exists():
        raise QueueError(f"{run_id(e)}/ exists although the ledger never declared that run: look at it, then move it away")
    return mf.run(rf, data_dir, ledger, out_root / run_id(e), oi_archive=oi, macro_snapshot=macro)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("status")
    s.add_argument("--queue", type=Path, default=DEFAULT_QUEUE)
    s.add_argument("--ledger", type=Path)
    s.add_argument("--anchor", type=Path)
    r = sub.add_parser("run")
    r.add_argument("--queue", type=Path, default=DEFAULT_QUEUE)
    for name in ("--data-dir", "--ledger", "--anchor", "--out-root"):
        r.add_argument(name, required=True, type=Path)
    r.add_argument("--oi-archive", type=Path, help="frozen OCC archive copy, for entries that name oi_archive_sha256")
    r.add_argument("--macro", type=Path, help="frozen factory-macro/1 snapshot, for entries that name macro_sha256")
    a = ap.parse_args(argv)
    try:
        if a.cmd == "status":
            ledger = mf.open_ledger(a.ledger, a.anchor, None) if a.ledger else None
            print(json.dumps(status(load_queue(a.queue), ledger), indent=1))
            return 0
        rep = run_next(a.queue, a.data_dir, mf.open_ledger(a.ledger, a.anchor, None), a.out_root,
                       oi_archive=a.oi_archive, macro_snapshot=a.macro)
    except (QueueError, mf.RunFileError) as e:
        print(json.dumps({"ok": False, "refused": str(e)}))
        return 2
    if rep is None:
        print(json.dumps({"ok": True, "idle": True}))
        return 0
    print(json.dumps({"ok": True, "idle": False, "run_id": rep["run_id"], "modules": rep["trial_count"],
                      "tested": rep["tested"], "selected": len(rep["selected"]),
                      "critical_t": rep["max_t"].get("critical_t")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
