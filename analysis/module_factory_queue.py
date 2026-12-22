"""Idea queue for the intraday module factory: the file the factory takes its next run from, one run at a time.

``analysis/cross_section_queue.py`` does this for the cross-section factory; this is the same thing for
``analysis/module_factory.py``. Each entry in ``docs/research/module-factory-queue.json`` is one idea to rank on the
development days: what it is, where it came from, how it differs from the runs already on the ledger, and the run
file terms that test it (features, thresholds, decision times, horizons). An entry is reviewed like any other change.

What a run is, and is not: a development-days ranking under that run's own max-T bar. The bar covers one run. It is
not evidence across the queue, and splitting a question into entries does not shrink the search: ``search`` in every
status and result line counts the modules of the whole queue file and everything the ledger ever declared. A selected
module is a candidate for the pre-screen and the separate forward test, never a finding.

Order and bounds. ``next`` is the first entry whose status is ``queued`` and whose run the ledger has not declared.
An entry's run id carries its version (``mfq-<id>-v<version>``); a declared run is never run again, so an entry gets
one look per version. A changed entry is a new version, never an edit. The file's ``batch`` states how many entries
may be queued at once and how many modules each may hold; a file beyond its own bounds is refused.

Overlap. A queued entry names, in ``overlaps``, every earlier run that judged any of its features in any of its
windows. ``run`` works the same list out from the ledger's declarations and refuses the entry when the two differ, so
an entry is reviewed against the runs it really overlaps. Naming them clears nothing: neither this run's bar nor the
list makes a candidate that several overlapping runs produced stronger.

One writer, one read. ``run`` takes the ledger's lock (``analysis.ledger_lock``) before it reads anything and keeps
it until the run has its result or abandonment on the ledger. Under the lock it reads the queue file once: those
bytes are hashed against the pin, parsed and run, and the path is not opened again. A second ``run`` on the same
ledger, from any out root, is
refused (exit 75) and declares nothing.

Nothing repeats. ``run`` ends in one of three ways:

- a result on the ledger, or nothing queued (exit 0);
- a configuration refusal: no ledger file, or a pin that does not match (exit 78). The pins are the queue file's
  sha256, the approved stage's manifest sha256, the digest of the approved factory code, and, for a one-time run, the
  ledger head it was approved on. All are compared under the lock, before the ledger is written;
- anything else: a queue or staged manifest that cannot be read, a refusal before the declaration, a run the
  factory abandoned, or a run the ledger shows declared with no result. That writes a **hold** next to the ledger (``<ledger>.queue-hold.json``) and exits 2. While the
  hold is there, ``run`` does nothing but say so (``"repeat": true``), whatever changed in the meantime. A person
  reads it and releases it by its fingerprint; a run left open is closed first with ``close-open``.

    python -m analysis.module_factory_queue status [--queue Q] [--ledger L --anchor A] [--data-dir DIR]
    python -m analysis.module_factory_queue run --queue-sha256 HEX --data-manifest-sha256 HEX --code-sha256 HEX \\
        --data-dir DIR --ledger L --anchor A --out-root ROOT [--ledger-head-sha256 HEX] [--queue Q] \\
        [--oi-archive FILE] [--macro FILE] [--volume FILE]
    python -m analysis.module_factory_queue close-open --ledger L --anchor A --run-id ID --reason TEXT
    python -m analysis.module_factory_queue release --ledger L --fingerprint HEX

Every command prints one JSON document. An entry that needs a frozen side input (``oi_archive_sha256``,
``macro_sha256``, ``volume_sha256``) runs only when that file is passed; until it is staged, the entry is ``blocked``.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from analysis import ledger_steered_exploration as lse
from analysis import module_factory as mf
from analysis.cross_section_queue import declared
from analysis.ledger_lock import LedgerBusy, ledger_lock
from analysis.offline_research_proof import write_once

SCHEMA = "module-factory-idea-queue/2"
HOLD_SCHEMA = "module-factory-queue-hold/1"
ROOT = Path(__file__).resolve().parent.parent
DEFAULT_QUEUE = Path(__file__).resolve().parent.parent / "docs" / "research" / "module-factory-queue.json"
STATUSES = ("queued", "blocked", "retired")
# run file terms an entry or the defaults may set; run_id is derived, symbol is the factory's own
RUN_KEYS = set(mf.RunFile.__dataclass_fields__) - {"run_id", "symbol"}
NOTE_KEYS = {"id", "version", "status", "blocked_reason", "retired_reason", "idea", "source", "differs_from", "part_of", "overlaps"}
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
    if "overlaps" in e and not (isinstance(e["overlaps"], list) and all(isinstance(r, str) and r for r in e["overlaps"])
                                and len(set(e["overlaps"])) == len(e["overlaps"])):
        return "overlaps is a list of earlier run ids, each once"
    if e["status"] == "queued" and "overlaps" not in e:
        return "a queued entry names the earlier runs it overlaps (overlaps: [] if none)"
    if "part_of" in e and not isinstance(e["part_of"], str):
        return "part_of is another entry's id"
    if e["status"] == "blocked" and not e.get("blocked_reason"):
        return "a blocked entry says why"
    if e["status"] == "retired" and not e.get("retired_reason"):
        return "a retired entry says why"
    return None


def load_queue(path: Path = DEFAULT_QUEUE) -> dict:
    """The queue file at ``path``, read once and checked (:func:`parse_queue`)."""
    return parse_queue(Path(path).read_bytes())


def parse_queue(raw: bytes | str) -> dict:
    """The queue in ``raw``, checked: every entry well formed, (id, version) unique, and every queued entry's run
    file one the factory accepts (so the development window and the holdout refusal are the factory's own)."""
    try:
        q = json.loads(raw)
    except ValueError as exc:
        raise QueueError(f"the queue is not JSON ({exc})") from exc
    if not isinstance(q, dict) or q.get("schema") != SCHEMA or not isinstance(q.get("entries"), list) \
            or not isinstance(q.get("defaults"), dict):
        raise QueueError(f"not a {SCHEMA} file")
    if set(q["defaults"]) - RUN_KEYS:
        raise QueueError(f"defaults may set run file terms only: {sorted(set(q['defaults']) - RUN_KEYS)}")
    batch = q.get("batch")
    if set(q) - {"schema", "batch", "defaults", "entries"} or not isinstance(batch, dict) \
            or set(batch) != {"max_queued_entries", "max_queued_modules"} \
            or any(type(v) is not int or v < 0 for v in batch.values()):
        raise QueueError("batch states max_queued_entries and max_queued_modules, whole numbers")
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
                modules = mf.RunFile.from_dict(body).trial_count()
            except (mf.RunFileError, TypeError) as exc:
                raise QueueError(f"entry {e['id']}: the factory refuses its run file ({exc})") from exc
            if modules > batch["max_queued_modules"]:
                raise QueueError(f"entry {e['id']}: {modules} modules, over the file's own bound of "
                                 f"{batch['max_queued_modules']} for a queued entry")
    ids = {e["id"] for e in q["entries"]}
    for e in q["entries"]:
        if "part_of" in e and (e["part_of"] not in ids or e["part_of"] == e["id"]):
            raise QueueError(f"entry {e['id']}: part_of names another entry of this file")
    if sum(e["status"] == "queued" for e in q["entries"]) > batch["max_queued_entries"]:
        raise QueueError(f"more than {batch['max_queued_entries']} queued entries, over the file's own bound")
    return q


def _modules(queue: dict, e: dict) -> int | None:
    """An entry's module count; ``None`` when the factory does not accept its run file as written (a blocked or
    retired entry may wait for a side input's hash)."""
    try:
        return mf.RunFile.from_dict(run_file(queue, e)).trial_count()
    except (mf.RunFileError, TypeError, KeyError):
        return None


def search(queue: dict, ledger: lse.Ledger | None = None) -> dict:
    """How wide the search is: the modules of every entry of the file, whatever its status, and everything the
    ledger ever declared. A part and the entry it was split from are both counted."""
    counts = {e["id"]: _modules(queue, e) for e in queue["entries"]}
    return {"queue_entries": len(counts), "queue_modules": sum(v for v in counts.values() if v is not None),
            "uncounted_entries": sorted(k for k, v in counts.items() if v is None),
            "ledger_modules_declared": None if ledger is None else lse.declared_trial_count(ledger)}


def status(queue: dict, ledger: lse.Ledger | None = None) -> list[dict]:
    runs = declared(ledger)
    out = []
    for e in queue["entries"]:
        row = {"id": e["id"], "version": e["version"], "status": e["status"], "run_id": run_id(e),
               "run": runs.get(run_id(e)), "why": e.get("blocked_reason") or e.get("retired_reason")}
        row["modules"] = _modules(queue, e)
        if ledger is not None and row["modules"] is not None and row["run"] is None:
            row["overlaps_on_ledger"] = overlapping_runs(ledger, run_file(queue, e))
        if "part_of" in e:
            row["part_of"] = e["part_of"]
        out.append(row)
    return out


def _windows(body: dict) -> set[tuple[str, int]]:
    """(decision time, minute of day the hold ends) for every window of a run file; ``close`` ends at 16:00, so a
    hold to the close and a timed hold that ends there are one window."""
    out = set()
    for t in body.get("decision_times") or ():
        start = int(t[:2]) * 60 + int(t[3:])
        for h in body.get("horizons") or ():
            if f"{t}+{h}" not in (body.get("skip_windows") or ()):
                out.add((t, 16 * 60 if h == "close" else start + int(h[:-1])))
    return out


def overlapping_runs(ledger: lse.Ledger | None, body: dict) -> list[str]:
    """Earlier factory runs on the ledger that judged any of this run file's features in any of its windows, in
    ledger order. Read from the declarations alone (run files), never from a result."""
    if ledger is None:
        return []
    features, windows, out = set(body["features"]), _windows(body), []
    for rec in ledger.records:
        earlier = rec.get("run_file") if rec.get("kind") == lse.FACTORY_DECLARED else None
        if not isinstance(earlier, dict) or rec.get("run_id") == body.get("run_id"):
            continue
        try:
            shared = features & set(earlier.get("features") or ()) and windows & _windows(earlier)
        except (TypeError, ValueError):
            shared = False  # another factory's run file: no intraday features or windows
        if shared:
            out.append(rec["run_id"])
    return out


def next_entry(queue: dict, ledger: lse.Ledger | None) -> dict | None:
    runs = declared(ledger)
    return next((e for e in queue["entries"] if e["status"] == "queued" and run_id(e) not in runs), None)


def run_next(queue_path: Path, data_dir: Path, ledger: lse.Ledger, out_root: Path, oi_archive: Path | None = None,
             macro_snapshot: Path | None = None, volume_snapshot: Path | None = None) -> dict | None:
    """Read the queue file once and run its next queued entry through the factory; ``None`` when nothing is
    queued. For callers that hold no pin (tests, a run by hand); the scheduler's path is :func:`run_once`."""
    q = load_queue(queue_path)
    e = next_entry(q, ledger)
    if e is None:
        return None
    return run_entry(q, e, data_dir, ledger, out_root, oi_archive=oi_archive, macro_snapshot=macro_snapshot,
                     volume_snapshot=volume_snapshot)


def run_entry(q: dict, e: dict, data_dir: Path, ledger: lse.Ledger, out_root: Path, oi_archive: Path | None = None,
              macro_snapshot: Path | None = None, expected_manifest_sha256: str | None = None,
              volume_snapshot: Path | None = None) -> dict:
    """Run one entry of an already checked queue. Nothing is read from the queue's path here: the run file is built
    from ``q`` and ``e`` and handed to the factory as it is. Writes ``<run id>.run.json`` once as the record, then
    the factory's output in ``<out_root>/<run id>/``. Returns the factory's report."""
    body = run_file(q, e)
    spec = mf.RunFile.from_dict(body)
    found = overlapping_runs(ledger, body)
    if sorted(found) != sorted(e["overlaps"]):
        raise QueueError(f"entry {e['id']} names the earlier runs {sorted(e['overlaps'])} as its overlap; the ledger "
                         f"shows {sorted(found)}. The entry is reviewed against the runs it really overlaps")
    # the side inputs are passed with, and only with, the entries that name them (module_factory.run checks the hashes)
    oi = oi_archive if spec.oi_archive_sha256 else None
    macro = macro_snapshot if spec.macro_sha256 else None
    volume = volume_snapshot if spec.volume_sha256 else None
    if (spec.oi_archive_sha256 and oi is None) or (spec.macro_sha256 and macro is None) \
            or (spec.volume_sha256 and volume is None):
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
    return mf.run(rf, data_dir, ledger, out_root / run_id(e), oi_archive=oi, macro_snapshot=macro, body=body,
                  expected_manifest_sha256=expected_manifest_sha256, volume_snapshot=volume)


def sha256_file(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def code_files(root: Path = ROOT) -> list[Path]:
    """The source files of every module this process has loaded from ``root``: the factory code a run evaluates."""
    found = set()
    for module in list(sys.modules.values()):
        name = getattr(module, "__file__", None)
        if name and Path(name).resolve().is_relative_to(root):
            found.add(Path(name).resolve())
    return sorted(found)


def code_digest(root: Path = ROOT) -> str:
    """One sha256 over :func:`code_files`: each file's path under ``root`` and the sha256 of its bytes, in path order.
    A run names the digest it was approved with, so the same queue file under other factory code is refused."""
    h = hashlib.sha256()
    for f in code_files(root):
        h.update(f.relative_to(root).as_posix().encode() + b"\0" + sha256_file(f).encode() + b"\n")
    return h.hexdigest()


def hold_path(ledger_path: Path) -> Path:
    return Path(str(Path(ledger_path).resolve()) + ".queue-hold.json")


def read_hold(ledger_path: Path) -> dict | None:
    path = hold_path(ledger_path)
    return json.loads(path.read_text()) if path.exists() else None


def _hold(ledger_path: Path, *, kind: str, reason: str, run: str | None, context: dict) -> dict:
    """Write the hold (the caller holds the ledger's lock and saw no hold). Its fingerprint names what was refused:
    the ledger, the entry and version, the reviewed queue file and the inputs as they were."""
    what = {"kind": kind, "reason": reason, "run_id": run, **context}
    body = {"schema": HOLD_SCHEMA, **what,
            "fingerprint": hashlib.sha256(json.dumps(what, sort_keys=True).encode()).hexdigest(),
            "held_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    write_once(hold_path(ledger_path), body)
    return body


def _held_line(hold: dict, repeat: bool) -> dict:
    return {"ok": False, "held": True, "repeat": repeat, "kind": hold["kind"], "run_id": hold["run_id"],
            "refused": hold["reason"], "fingerprint": hold["fingerprint"][:16],
            "next": "read it, fix or block the entry, then release the hold by its fingerprint"
                    + ("; close the open run first (close-open)" if hold["kind"] == "open_run" else "")}


def run_once(queue_path: Path, queue_sha256: str, data_dir: Path, ledger_path: Path, anchor_path: Path, out_root: Path,
             oi_archive: Path | None = None, macro_snapshot: Path | None = None, *,
             data_manifest_sha256: str | None = None, code_sha256: str | None = None,
             ledger_head_sha256: str | None = None, volume_snapshot: Path | None = None) -> tuple[int, dict]:
    """One call of the scheduler: (exit code, the line to print). See the module docstring for the three endings.

    The pins. ``queue_sha256`` is always checked. ``data_manifest_sha256`` (the approved stage), ``code_sha256``
    (:func:`code_digest` of the approved factory code) and ``ledger_head_sha256`` (the exact ledger state a one-time
    run was approved on) are checked when given; the command line requires the first two. Every pin is compared
    under the ledger's lock and before the ledger is written: a mismatch is a configuration refusal (exit 78)."""
    ledger_path, anchor_path = Path(ledger_path), Path(anchor_path)
    if not ledger_path.is_file() or not anchor_path.is_file():
        return 78, {"ok": False, "config": True, "refused": "no ledger or anchor file at the paths given"}
    try:
        with ledger_lock(ledger_path):
            hold = read_hold(ledger_path)
            if hold is not None:
                return 2, _held_line(hold, repeat=True)
            context = {"ledger_file": ledger_path.name, "queue_sha256": None, "ledger_id": None, "genesis_sha256": None,
                       "data_manifest_sha256": None, "oi_archive_passed": oi_archive is not None,
                       "macro_passed": macro_snapshot is not None, "volume_passed": volume_snapshot is not None}
            rid = None
            try:
                # The queue is read once, under the lock. These bytes are the ones hashed against the pin, parsed,
                # and run; the path is not opened again, so a file put in its place later changes nothing here.
                raw = Path(queue_path).read_bytes()
                context["queue_sha256"] = hashlib.sha256(raw).hexdigest()
                if context["queue_sha256"] != queue_sha256:
                    return 78, {"ok": False, "config": True, "queue_sha256": context["queue_sha256"],
                                "refused": "the queue file is not the reviewed one: its sha256 differs from the one named"}
                context["code_sha256"] = code_digest()
                if code_sha256 is not None and context["code_sha256"] != code_sha256:
                    return 78, {"ok": False, "config": True, "code_sha256": context["code_sha256"],
                                "refused": "the factory code is not the approved one: its digest differs from the one named"}
                context["data_manifest_sha256"] = sha256_file(Path(data_dir) / "MANIFEST.json")
                if data_manifest_sha256 is not None and context["data_manifest_sha256"] != data_manifest_sha256:
                    return 78, {"ok": False, "config": True, "data_manifest_sha256": context["data_manifest_sha256"],
                                "refused": "the staged data is not the approved stage: its manifest sha256 differs from the one named"}
                ledger = mf.open_ledger(ledger_path, anchor_path, None)
                context.update(ledger_id=ledger.genesis.get("ledger_id"), genesis_sha256=ledger.line_sha(0))
                if ledger_head_sha256 is not None and ledger.head != ledger_head_sha256:
                    return 78, {"ok": False, "config": True, "ledger_head_sha256": ledger.head,
                                "refused": "the ledger is not in the state this run was approved on: its head differs from the one named"}
                left_open = lse.factory_open_run(ledger)
                if left_open is not None:
                    rid = left_open[0].get("run_id")
                    return 2, _held_line(_hold(ledger_path, kind="open_run", run=rid, context=context,
                                               reason=f"run {rid} is declared on the ledger and has no result"), False)
                q = parse_queue(raw)
                e = next_entry(q, ledger)
                if e is None:
                    return 0, {"ok": True, "idle": True, "search": search(q, ledger)}
                rid = run_id(e)
                context["run_file_sha256"] = hashlib.sha256(json.dumps(run_file(q, e), sort_keys=True).encode()).hexdigest()
                rep = run_entry(q, e, data_dir, ledger, out_root, oi_archive=oi_archive, macro_snapshot=macro_snapshot,
                                expected_manifest_sha256=data_manifest_sha256, volume_snapshot=volume_snapshot)
            except Exception as exc:  # whatever it was, the queue stops here until a person has read it
                state = None
                try:
                    state = declared(lse.Ledger(ledger_path, anchor=anchor_path)).get(rid) if rid else None
                except Exception:
                    state = "unreadable"
                kind = {None: "refused_before_declaring", "abandoned": "abandoned", "open": "open_run"}.get(state, "ledger")
                return 2, _held_line(_hold(ledger_path, kind=kind, run=rid, context=context,
                                           reason=f"{type(exc).__name__}: {exc}"[:600]), False)
            return 0, {"ok": True, "idle": False, "run_id": rep["run_id"], "modules": rep["trial_count"],
                       "tested": rep["tested"], "selected": len(rep["selected"]),
                       "critical_t": rep["max_t"].get("critical_t"), "search": search(q, lse.Ledger(ledger_path, anchor=anchor_path)),
                       "note": "a development ranking under this run's own bar; not evidence across the queue"}
    except LedgerBusy as e:
        return 75, {"ok": False, "busy": True, "refused": str(e)}


def close_open(ledger_path: Path, anchor_path: Path, rid: str, reason: str) -> dict:
    """A person closes the run a stopped process left open: an abandonment, for exactly the run they name."""
    with ledger_lock(ledger_path):
        ledger = mf.open_ledger(ledger_path, anchor_path, None)
        left_open = lse.factory_open_run(ledger)
        if left_open is None or left_open[0].get("run_id") != rid:
            raise QueueError(f"the ledger's open run is {left_open[0].get('run_id') if left_open else 'none'}, not {rid}")
        if not reason.strip():
            raise QueueError("say why in a sentence")
        lse.record_factory_abandoned(ledger, reason=f"closed by an operator: {reason.strip()}")
        return {"ok": True, "closed": rid, "head_sha256": ledger.head}


def release(ledger_path: Path, fingerprint: str) -> dict:
    """A person lifts the hold they read, named by at least 12 characters of its fingerprint. The file is kept."""
    with ledger_lock(ledger_path):
        hold = read_hold(ledger_path)
        if hold is None:
            raise QueueError("there is no hold on this ledger's queue")
        if len(fingerprint) < 12 or not hold["fingerprint"].startswith(fingerprint):
            raise QueueError("that is not this hold's fingerprint (at least 12 characters of it)")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
        kept = hold_path(ledger_path).with_name(f"{Path(ledger_path).resolve().name}.queue-hold.released-{stamp}-"
                                                f"{hold['fingerprint'][:12]}.json")
        if kept.exists():
            raise QueueError("a hold with this fingerprint was released at this very instant: try again")
        hold_path(ledger_path).rename(kept)
        return {"ok": True, "released": hold["fingerprint"][:16], "kind": hold["kind"], "run_id": hold["run_id"],
                "kept_as": kept.name}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("status")
    s.add_argument("--queue", type=Path, default=DEFAULT_QUEUE)
    s.add_argument("--ledger", type=Path)
    s.add_argument("--anchor", type=Path)
    s.add_argument("--data-dir", type=Path, help="also print the stage's manifest sha256 and check its files")
    r = sub.add_parser("run")
    r.add_argument("--queue", type=Path, default=DEFAULT_QUEUE)
    r.add_argument("--queue-sha256", required=True, help="sha256 of the reviewed queue file; any other file is refused")
    r.add_argument("--data-manifest-sha256", required=True, help="sha256 of the approved stage's MANIFEST.json")
    r.add_argument("--code-sha256", required=True, help="digest of the approved factory code, as status prints it")
    r.add_argument("--ledger-head-sha256", help="for a one-time run: the ledger head it was approved on")
    for name in ("--data-dir", "--ledger", "--anchor", "--out-root"):
        r.add_argument(name, required=True, type=Path)
    r.add_argument("--oi-archive", type=Path, help="frozen OCC archive copy, for entries that name oi_archive_sha256")
    r.add_argument("--macro", type=Path, help="frozen factory-macro/1 snapshot, for entries that name macro_sha256")
    r.add_argument("--volume", type=Path, help="frozen factory-volume/1 snapshot, for entries that name volume_sha256")
    c = sub.add_parser("close-open", help="record the abandonment of the run a stopped process left open")
    c.add_argument("--ledger", required=True, type=Path)
    c.add_argument("--anchor", required=True, type=Path)
    c.add_argument("--run-id", required=True)
    c.add_argument("--reason", required=True)
    x = sub.add_parser("release", help="lift the hold on this ledger's queue, named by its fingerprint")
    x.add_argument("--ledger", required=True, type=Path)
    x.add_argument("--fingerprint", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "run":
        code, line = run_once(a.queue, a.queue_sha256, a.data_dir, a.ledger, a.anchor, a.out_root,
                              oi_archive=a.oi_archive, macro_snapshot=a.macro,
                              data_manifest_sha256=a.data_manifest_sha256, code_sha256=a.code_sha256,
                              ledger_head_sha256=a.ledger_head_sha256, volume_snapshot=a.volume)
        print(json.dumps(line))
        return code
    try:
        if a.cmd == "status":
            ledger = mf.open_ledger(a.ledger, a.anchor, None) if a.ledger else None
            q = load_queue(a.queue)
            pins = {"interpreter": {"executable": str(Path(sys.executable).resolve()), "version": sys.version.split()[0]},
                    "queue_sha256": sha256_file(a.queue), "code_sha256": code_digest(),
                    "code_files": [f.relative_to(ROOT).as_posix() for f in code_files()]}
            if a.data_dir:  # the stage as a run would check it: the manifest's hash, then its files against it
                manifest, pins["data_manifest_sha256"] = mf.check_data(a.data_dir)
                mf.verify_data(a.data_dir, manifest)
                pins["stage_files_match_manifest"] = True
            if ledger is not None:
                pins["ledger_head_sha256"], pins["ledger_records"] = ledger.head, len(ledger.records)
            print(json.dumps({**pins, "batch": q["batch"], "entries": status(q, ledger),
                              "search": search(q, ledger), "hold": read_hold(a.ledger) if a.ledger else None}, indent=1))
            return 0
        done = close_open(a.ledger, a.anchor, a.run_id, a.reason) if a.cmd == "close-open" \
            else release(a.ledger, a.fingerprint)
    except LedgerBusy as e:
        print(json.dumps({"ok": False, "busy": True, "refused": str(e)}))
        return 75
    except (QueueError, mf.RunFileError, ValueError, OSError) as e:
        print(json.dumps({"ok": False, "refused": str(e)}))
        return 2
    print(json.dumps(done))
    return 0


if __name__ == "__main__":
    sys.exit(main())
