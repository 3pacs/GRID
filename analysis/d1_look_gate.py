"""Admission-before-read gate for a D-track look (contract §8, gap G14; research only).

A look reads a holdout. The contract admits a hypothesis only after an authenticated admission
(``analysis.d0_admission``), so nothing may touch a holdout before that check has passed. This
module is the one door: ``run_look`` verifies the admission first and only then calls the reader
it was given. The reader is injected, so the gate holds no data access of its own and tests can
prove, with a recording reader, that a denied look makes **zero** reads.

The door is bound to committed state (G14 activation review on #1129, blocker B1). ``run_look``
takes only the hypothesis id, the cell and the reader. It reads the manifest from
``docs/research/d0-coverage-manifest-v0.json`` under :data:`COMMITTED_ROOT`, the checkout this
module was loaded from. It verifies the admission against that same root, so the contract,
``allowed_signers``, the signatures, every receipt and the look ledger come from the committed
tree. It uses the real UTC date. A caller cannot supply a root, a manifest, a ledger or a clock.

One look per cell (contract §4, §5.2, §7.2, §7.3; first-admission requirement of the activation
review). A *key* is hypothesis x cell x the one frozen window the look opens: the window the
frozen spec names in ``scope`` (the D1 holdout, the D2 forward window), never dev and holdout
together. The ledger is ``docs/research/d0-admission/look-ledger.jsonl``: append-only JSON lines,
each carrying its sequence number and the sha256 of the line before it.

* **REGISTERED** is the spend. ``register_look`` appends it for an admitted hypothesis, naming one
  ``look_date`` strictly after the day it is written; the line is committed through review before
  that date (record before reading, §7.2). A key is registered at most once, ever.
* **OPENED** is appended, flushed and synced by the door before the reader runs, on ``look_date``
  only, and at most once per key.
* **CLOSED** records how the read ended (``READ`` or ``READ_FAILED``). It is a record only.

So a key with no registration is denied; a repeat is denied with zero reads; a failed read and a
crashed read are spent (their OPENED line stands); and a registration whose date passes unread is
spent as abandoned, because no second registration is accepted. A ledger that cannot be read,
parsed or chained, or that sits behind a symlink, denies every look. A ledger that cannot be
appended to denies the look before the read.

Git is the anchor where there is one (review note N2 on the one-look change). When the root is a
git checkout, the ledger committed at ``HEAD`` must be a byte prefix of the ledger on disk: lines
are only ever added after the committed ones. A ledger that was truncated, deleted or rewritten
after it was committed is refused by ``check`` and denies every registration and every look. A
root with no ``.git`` entry has no anchor and is reported as such by ``check``.

What this does not prove: that a ledger line was committed. The trust boundary is the checkout on
disk (activation review, note 3). Commit the REGISTERED line before its date and the OPENED and
CLOSED lines with the result; a deploy tree that is replaced loses uncommitted lines. The anchor
does not cover a line that was never committed, or a tree whose ``.git`` was removed or rewound.

Fail-closed rules, each pinned by a test:

* No override. ``run_look`` has no ``accepted`` argument; whether the verifier is accepted is the
  committed ``VERIFIER_ACCEPTED`` flag and nothing else.
* No caller-supplied root, manifest, ledger or date. A committed manifest that cannot be read or
  parsed, or that is reached through a symlink, denies the look.
* The named hypothesis must itself be an ``ADMITTED`` row. ``admission_errors`` returns nothing
  for a manifest with no admitted rows, so an empty result alone is not permission.
* The cell must be one of the hypothesis's frozen cells (``None`` when it has none).
* Any error from the verifier, for any ADMITTED row in the manifest, denies the look.
* A verifier that raises denies the look. A reader that is not callable denies it. A reader that
  raises is reported as ``READ_FAILED`` and is not retried.
* One call makes at most one read. The request is built fresh for each read: a reader that edits
  it cannot change the frozen spec.

``_run_look`` and ``_register_look`` are the private seams behind the doors. They take a manifest,
root and date so that the synthetic tests can exercise the admitted path with throwaway keys in a
temporary tree. No module outside ``tests/`` may call them; a test scans the repository for that.

Not built here: interim reads (§7.3 lets a read be labelled interim; this door has no interim
mode, so every read through it is the one look). The gate does not score anything or know any
real holdout.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any, Callable, Mapping

from analysis import d0_admission as A
from analysis import d0_manifest as M

GATE_VERSION = "d1-look-gate-v3"
DENIED = "DENIED"
READ = "READ"
READ_FAILED = "READ_FAILED"

LEDGER_SCHEMA = "d1-look-ledger/1"
LEDGER_PATH = A.SIGNATURE_DIR / "look-ledger.jsonl"
REGISTERED = "REGISTERED"
OPENED = "OPENED"
CLOSED = "CLOSED"
_KINDS = (REGISTERED, OPENED, CLOSED)
_ENTRY_KEYS: dict[str, frozenset[str]] = {
    REGISTERED: frozenset({"schema", "seq", "prev", "kind", "hypothesis", "cell", "window", "manifest_sha256",
                           "registered_on", "look_date"}),
    OPENED: frozenset({"schema", "seq", "prev", "kind", "hypothesis", "cell", "window", "manifest_sha256",
                       "opened_on", "gate"}),
    CLOSED: frozenset({"schema", "seq", "prev", "kind", "hypothesis", "cell", "window", "outcome"}),
}

#: The committed repository the door binds to: the checkout holding this module, never a caller's.
COMMITTED_ROOT = Path(__file__).resolve().parents[1]

#: Passed in place of a reader when a look is being registered, not made.
_NO_READER: Any = object()


@dataclass(frozen=True)
class LookResult:
    """What one call did. ``events`` is the ordered log; a denied look has no ``read_started``."""

    status: str
    hypothesis: Any
    errors: tuple[str, ...]
    events: tuple[tuple[str, str], ...]
    data: Any = None
    cell: Any = None


def _committed_manifest(root: Path) -> tuple[Any, str | None]:
    """The manifest as committed under ``root``, read once; ``(None, reason)`` if unreadable."""
    escaped = A.tree_path_errors(root, M.MANIFEST_PATH, "committed manifest")
    if escaped:
        return None, f"committed manifest unreadable: {escaped[0]}"
    path = Path(root) / M.MANIFEST_PATH
    try:
        return json.loads(path.read_text(encoding="utf-8")), None
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        return None, f"committed manifest unreadable ({type(exc).__name__}): {path}"


# ---- the frozen window and cell a look opens ----

def look_window(spec: Mapping[str, Any]) -> dict[str, Any]:
    """The one window a look on this frozen spec opens, as a fresh dict: its ``scope`` window only."""
    name = spec["scope"]
    span = spec["window"][name]
    if isinstance(span, str):
        return {"name": name, "start": span, "end": None}
    start, end = span
    return {"name": name, "start": start, "end": end}


def _cell_error(hypothesis: str, spec: Mapping[str, Any], cell: Any) -> str | None:
    cells = list(spec.get("cells") or [])
    if not cells:
        return None if cell is None else f"{hypothesis}: has no cells; the cell must be None, not {cell!r}"
    if not isinstance(cell, str) or cell not in cells:
        return f"{hypothesis}: cell must be one of {cells}, not {cell!r}"
    return None


def _key(entry: Mapping[str, Any]) -> str:
    """hypothesis x cell x window, as one comparable string."""
    return json.dumps([entry.get("hypothesis"), entry.get("cell"), entry.get("window")], sort_keys=True)


# ---- the look ledger ----

def _line_sha(line: bytes) -> str:
    return hashlib.sha256(line).hexdigest()


def _entry_errors(entry: Any, n: int) -> list[str]:
    where = f"look ledger line {n}"
    if not isinstance(entry, dict):
        return [f"{where}: not a JSON object"]
    kind = entry.get("kind")
    if kind not in _KINDS:
        return [f"{where}: unknown kind {kind!r}"]
    if set(entry) != _ENTRY_KEYS[kind]:
        return [f"{where}: fields {sorted(entry)} are not exactly the {kind} fields"]
    if entry["schema"] != LEDGER_SCHEMA:
        return [f"{where}: schema is not {LEDGER_SCHEMA}"]
    hid, cell = entry["hypothesis"], entry["cell"]
    spec = A.frozen_hypothesis(hid)
    if spec is None:
        return [f"{where}: {hid!r} is not a supported hypothesis"]
    cell_err = _cell_error(hid, spec, cell)
    if cell_err:
        return [f"{where}: {cell_err}"]
    if entry["window"] != look_window(spec):
        return [f"{where}: window is not the frozen {spec['scope']} window of {hid}"]
    if kind == CLOSED:
        return [] if entry["outcome"] in (READ, READ_FAILED) else [f"{where}: outcome is not READ or READ_FAILED"]
    digest = entry["manifest_sha256"]
    if not (isinstance(digest, str) and len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)):
        return [f"{where}: manifest_sha256 is not a lowercase sha256 hex digest"]
    if kind == OPENED:
        if A.parse_date(entry["opened_on"]) is None:
            return [f"{where}: opened_on is not a real YYYY-MM-DD date"]
        return [] if isinstance(entry["gate"], str) and entry["gate"] else [f"{where}: gate is not named"]
    registered_on, look_date = A.parse_date(entry["registered_on"]), A.parse_date(entry["look_date"])
    if registered_on is None or look_date is None:
        return [f"{where}: registered_on and look_date must be real YYYY-MM-DD dates"]
    if look_date <= registered_on:
        return [f"{where}: look_date must be after registered_on (the registration is committed first)"]
    return []


def parse_ledger(raw: bytes) -> tuple[list[dict[str, Any]], list[str]]:
    """The ledger's entries in order, and every reason the ledger cannot be trusted (empty = sound)."""
    if not raw:
        return [], []
    if not raw.endswith(b"\n"):
        return [], ["look ledger: the last line is not terminated (a torn write)"]
    entries: list[dict[str, Any]] = []
    state: dict[str, dict[str, Any]] = {}
    prev = ""
    for n, line in enumerate(raw[:-1].split(b"\n"), 1):
        try:
            entry = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return entries, [f"look ledger line {n}: not UTF-8 JSON"]
        errs = _entry_errors(entry, n)
        if errs:
            return entries, errs
        if A.canonical(entry) != line:
            return entries, [f"look ledger line {n}: not in canonical form"]
        if type(entry["seq"]) is not int or entry["seq"] != n:  # 1.0 and True are not sequence numbers
            return entries, [f"look ledger line {n}: seq is not the integer {n}"]
        if entry["prev"] != prev:
            return entries, [f"look ledger line {n}: prev does not match the line before it (the chain is broken)"]
        seen = state.setdefault(_key(entry), {})
        kind = entry["kind"]
        if kind in seen:
            return entries, [f"look ledger line {n}: a second {kind} for {entry['hypothesis']} cell {entry['cell']!r}"]
        if kind == OPENED:
            reg = seen.get(REGISTERED)
            if reg is None:
                return entries, [f"look ledger line {n}: OPENED without a registration before it"]
            if entry["opened_on"] != reg["look_date"]:
                return entries, [f"look ledger line {n}: opened on a date other than the registered look_date"]
        if kind == CLOSED and OPENED not in seen:
            return entries, [f"look ledger line {n}: CLOSED without an OPENED before it"]
        seen[kind] = entry
        entries.append(entry)
        prev = _line_sha(line)
    return entries, []


def _ledger_file(root: Path) -> tuple[Path | None, str | None]:
    escaped = A.tree_path_errors(root, LEDGER_PATH, "look ledger")
    if escaped:
        return None, escaped[0]
    path = Path(root).resolve() / LEDGER_PATH
    if path.exists() and not path.is_file():
        return None, f"look ledger: {LEDGER_PATH} is not a regular file"
    return path, None


def _git(root: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    """One read-only git query against ``root``. No ``GIT_*`` variable of the caller reaches it.

    Replace refs are ignored (a replaced blob is not the committed one), and git may not fetch a missing
    object or prompt: in a partial clone a ledger blob that is not on disk is an unreadable anchor.
    """
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update({"GIT_OPTIONAL_LOCKS": "0", "GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0"})
    return subprocess.run(["git", "--no-replace-objects", "-C", str(root), *args], stdin=subprocess.DEVNULL,
                          capture_output=True, env=env, timeout=30, check=False)


def committed_ledger(root: Path) -> tuple[bytes | None, str | None]:
    """The ledger's bytes at ``HEAD``: ``(bytes, None)``, ``(None, None)`` when ``root`` is not a git
    checkout (no anchor), or ``(None, reason)`` when it is one and the committed ledger cannot be read.

    A checkout with no commit yet (``HEAD`` names a branch that does not exist), or whose ``HEAD`` has no
    ledger, anchors the empty ledger. A ``HEAD`` that names a commit git cannot read is an error.
    """
    root = Path(root).resolve()
    if not os.path.lexists(root / ".git"):
        return None, None
    where = "look ledger git anchor"
    try:
        top = _git(root, "rev-parse", "--show-toplevel")
        if top.returncode != 0:
            return None, f"{where}: git cannot read this checkout"
        if Path(os.fsdecode(top.stdout).rstrip("\n")).resolve() != root:
            return None, f"{where}: the checkout's top level is not the committed root"
        if _git(root, "rev-parse", "--verify", "--quiet", "HEAD^{commit}").returncode != 0:
            branch = _git(root, "symbolic-ref", "--quiet", "HEAD")
            ref = os.fsdecode(branch.stdout).strip()
            if branch.returncode == 0 and ref and _git(root, "show-ref", "--verify", "--quiet", ref).returncode == 1:
                return b"", None  # an unborn branch: nothing has been committed
            return None, f"{where}: HEAD does not name a commit git can read"
        tree = _git(root, "ls-tree", "-z", "HEAD", "--", LEDGER_PATH.as_posix())
        if tree.returncode != 0:
            return None, f"{where}: git cannot list HEAD"
        if not tree.stdout:
            return b"", None
        meta = tree.stdout.split(b"\t", 1)[0].split()
        if len(meta) != 3 or meta[0] != b"100644" or meta[1] != b"blob":
            return None, f"{where}: the ledger at HEAD is not a regular file"
        blob = _git(root, "cat-file", "blob", meta[2].decode("ascii"))
        if blob.returncode != 0:
            return None, f"{where}: git cannot read the ledger at HEAD"
        return blob.stdout, None
    except (OSError, subprocess.SubprocessError, UnicodeError) as exc:
        return None, f"{where}: git could not be run ({type(exc).__name__})"


def anchor_errors(root: Path, raw: bytes) -> list[str]:
    """Why ``raw`` (the ledger on disk) does not continue the ledger committed at ``HEAD`` (empty = it does,
    or there is no git checkout to anchor to)."""
    committed, err = committed_ledger(root)
    if err:
        return [err]
    if committed is None or raw.startswith(committed):
        return []
    return [("look ledger git anchor: the ledger on disk does not start with the ledger committed at HEAD "
             "(truncated, deleted or rewritten after commit)")]


def read_ledger(root: Path) -> tuple[list[dict[str, Any]], list[str]]:
    """The ledger under ``root`` (a missing file is an empty ledger) and why it cannot be trusted."""
    path, err = _ledger_file(root)
    if path is None:
        return [], [str(err)]
    raw = b""
    if path.exists():
        try:
            raw = path.read_bytes()
        except OSError as exc:
            return [], [f"look ledger unreadable ({type(exc).__name__})"]
    anchor = anchor_errors(root, raw)
    if anchor:
        return [], anchor
    return parse_ledger(raw)


def _key_entries(entries: list[dict[str, Any]], hypothesis: str, cell: Any, window: dict[str, Any]
                 ) -> dict[str, dict[str, Any]]:
    want = _key({"hypothesis": hypothesis, "cell": cell, "window": window})
    return {e["kind"]: e for e in entries if _key(e) == want}


def _open_denial(seen: Mapping[str, Mapping[str, Any]], hypothesis: str, cell: Any, today: date) -> str | None:
    """Why this key may not be opened today (None = it may)."""
    label = f"{hypothesis} cell {cell!r}"
    if OPENED in seen:
        return f"{label}: this look is spent (opened {seen[OPENED]['opened_on']}); one look per cell"
    reg = seen.get(REGISTERED)
    if reg is None:
        return f"{label}: no registration in the look ledger (record before reading)"
    look_date = A.parse_date(reg["look_date"])
    if look_date is None or today < look_date:
        return f"{label}: registered for {reg['look_date']}; the door does not open before that date"
    if today > look_date:
        return f"{label}: this look is spent (registered for {reg['look_date']} and abandoned unread)"
    return None


def _append(root: Path, build: Callable[[list[dict[str, Any]]], tuple[dict[str, Any] | None, str | None]],
            *, create: bool = False) -> tuple[dict[str, Any] | None, str | None]:
    """Under an exclusive lock: read and check the ledger, let ``build`` decide, append its entry, sync.

    ``build`` gets the sound entries and returns ``(fields, None)`` to append or ``(None, reason)`` to
    refuse. Returns the entry written, or ``(None, reason)``; nothing is written on a refusal. Only a
    registration (``create``) may start the file: a missing ledger is an empty one, and a look or a
    close against it is refused without creating anything.
    """
    path, err = _ledger_file(root)
    if path is None:
        return None, err
    flags = os.O_RDWR | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
    try:
        if not path.exists():
            anchor = anchor_errors(root, b"")  # a committed ledger that is gone from disk is not an empty one
            if anchor:
                return None, anchor[0]
            if not create:
                fields, why = build([])
                return None, why if fields is None else "look ledger: the file does not exist"
            path.parent.mkdir(parents=True, exist_ok=True)
            flags |= os.O_CREAT
        fd = os.open(path, flags, 0o644)
    except OSError as exc:
        return None, f"look ledger cannot be opened for append ({type(exc).__name__})"
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        raw = b""
        while chunk := os.read(fd, 1 << 16):
            raw += chunk
        errs = anchor_errors(root, raw)
        entries, errs = ([], errs) if errs else parse_ledger(raw)
        if errs:
            return None, errs[0]
        fields, why = build(entries)
        if fields is None:
            return None, why
        last = raw[:-1].split(b"\n")[-1] if raw else None
        entry = {**fields, "schema": LEDGER_SCHEMA, "seq": len(entries) + 1,
                 "prev": _line_sha(last) if last is not None else ""}
        line = A.canonical(entry) + b"\n"
        refused = parse_ledger(raw + line)[1]
        if refused:  # never write a line the ledger's own rules would refuse
            return None, refused[0]
        if os.write(fd, line) != len(line):
            return None, "look ledger: short write"
        os.fsync(fd)
        return entry, None
    except OSError as exc:
        return None, f"look ledger cannot be written ({type(exc).__name__})"
    finally:
        os.close(fd)


# ---- the admission check ----

def _denials(manifest: Any, hypothesis: Any, cell: Any, reader: Any, repo_root: Path, today: date | None
             ) -> list[str]:
    if not isinstance(hypothesis, str) or not hypothesis:
        return [f"hypothesis id must be a non-empty string, not {type(hypothesis).__name__}"]
    spec = A.frozen_hypothesis(hypothesis)
    if spec is None:
        return [f"{hypothesis}: not a supported hypothesis (no frozen admission spec)"]
    cell_err = _cell_error(hypothesis, spec, cell)
    if cell_err:
        return [cell_err]
    if reader is not _NO_READER and not callable(reader):
        return ["reader is not callable"]
    try:
        errs = A.admission_errors(manifest, repo_root=repo_root, today=today)
    except Exception as exc:  # noqa: BLE001 - a verifier that cannot answer has not admitted anything
        return [f"the admission verifier raised {type(exc).__name__}: {exc}"]
    if errs:
        return list(errs)
    rows = [h for h in manifest.get("hypotheses") or [] if isinstance(h, dict) and h.get("id") == hypothesis]
    if len(rows) != 1 or rows[0].get("status") != "ADMITTED":
        return [f"{hypothesis}: not an ADMITTED row in the manifest (nothing admitted is not permission to read)"]
    return []


def _deny(hypothesis: Any, cell: Any, errs: list[str]) -> LookResult:
    return LookResult(DENIED, hypothesis, tuple(errs), (("denied", errs[0]),), cell=cell)


def _run_look(manifest: Mapping[str, Any], hypothesis: str, cell: str | None,
              reader: Callable[[dict[str, Any]], Any], *, repo_root: Path, today: date | None) -> LookResult:
    """The seam behind the door: verify ``hypothesis`` in ``manifest``, spend the look in the ledger
    under ``repo_root``, and only then call ``reader`` once."""
    errs = _denials(manifest, hypothesis, cell, reader, repo_root, today)
    if errs:
        return _deny(hypothesis, cell, errs)
    on = today or A._today()
    window = look_window(A.frozen_hypothesis(hypothesis))
    digest = A.manifest_digest(manifest)

    def spend(entries: list[dict[str, Any]]) -> tuple[dict[str, Any] | None, str | None]:
        why = _open_denial(_key_entries(entries, hypothesis, cell, window), hypothesis, cell, on)
        if why:
            return None, why
        return {"kind": OPENED, "hypothesis": hypothesis, "cell": cell, "window": window,
                "manifest_sha256": digest, "opened_on": on.isoformat(), "gate": GATE_VERSION}, None

    opened, why = _append(repo_root, spend)
    if opened is None:
        return _deny(hypothesis, cell, [str(why)])
    request = {"hypothesis": hypothesis, "cell": cell, "window": look_window(A.frozen_hypothesis(hypothesis)),
               "manifest_sha256": digest, "gate": GATE_VERSION, "look_seq": opened["seq"]}
    events = [("admission_verified", hypothesis), ("look_spent", f"ledger line {opened['seq']}"),
              ("read_started", hypothesis)]
    try:
        data = reader(request)
    except Exception as exc:  # noqa: BLE001 - reported, never retried
        status, errors, data = READ_FAILED, (f"reader raised {type(exc).__name__}: {exc}",), None
    else:
        status, errors = READ, ()
    _, close_err = _append(repo_root, lambda _entries: ({"kind": CLOSED, "hypothesis": hypothesis, "cell": cell,
                                                         "window": window, "outcome": status}, None))
    events.append(("close_not_recorded", str(close_err)) if close_err else ("look_closed", status))
    return LookResult(status, hypothesis, errors, tuple(events), data, cell=cell)


def run_look(hypothesis: str, cell: str | None, reader: Callable[[dict[str, Any]], Any]) -> LookResult:
    """The door. Verify ``hypothesis`` against the committed manifest, root and today's UTC date; spend
    the one look on ``cell`` in the committed ledger; only then call ``reader`` once with the request."""
    manifest, err = _committed_manifest(COMMITTED_ROOT)
    if err is not None:
        return _deny(hypothesis, cell, [err])
    return _run_look(manifest, hypothesis, cell, reader, repo_root=COMMITTED_ROOT, today=None)


# ---- registration: the spend, recorded before the read ----

def _register_look(manifest: Mapping[str, Any], hypothesis: str, cell: str | None, look_date: Any,
                   *, repo_root: Path, today: date | None) -> LookResult:
    """The seam behind :func:`register_look`: append the one REGISTERED line for this key, or say why not."""
    errs = _denials(manifest, hypothesis, cell, _NO_READER, repo_root, today)
    if errs:
        return _deny(hypothesis, cell, errs)
    on = today or A._today()
    when = A.parse_date(look_date)
    if when is None or when <= on:
        why_not = (f"{hypothesis}: look_date must be a real YYYY-MM-DD date after today ({on.isoformat()}), "
                   "so the registration is committed before the look")
        return _deny(hypothesis, cell, [why_not])
    window = look_window(A.frozen_hypothesis(hypothesis))

    def register(entries: list[dict[str, Any]]) -> tuple[dict[str, Any] | None, str | None]:
        if _key_entries(entries, hypothesis, cell, window):
            return None, (f"{hypothesis} cell {cell!r}: already registered; a key is registered once "
                          "(a spent or abandoned look is not registered again)")
        return {"kind": REGISTERED, "hypothesis": hypothesis, "cell": cell, "window": window,
                "manifest_sha256": A.manifest_digest(manifest), "registered_on": on.isoformat(),
                "look_date": when.isoformat()}, None

    entry, why = _append(repo_root, register, create=True)
    if entry is None:
        return _deny(hypothesis, cell, [str(why)])
    return LookResult(REGISTERED, hypothesis, (), (("admission_verified", hypothesis),
                                                 ("look_registered", f"ledger line {entry['seq']}")), entry, cell=cell)


def register_look(hypothesis: str, cell: str | None, look_date: str) -> LookResult:
    """Record, in the committed tree's ledger, the one look on ``cell`` of an admitted ``hypothesis``.

    This is the spend: the key can never be registered again. Commit the line through review before
    ``look_date``; the door opens on that UTC date only."""
    manifest, err = _committed_manifest(COMMITTED_ROOT)
    if err is not None:
        return _deny(hypothesis, cell, [err])
    return _register_look(manifest, hypothesis, cell, look_date, repo_root=COMMITTED_ROOT, today=None)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="D-track look ledger: check it, or register one look.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check", help="verify the committed ledger's lines and chain")
    reg = sub.add_parser("register", help="append the one REGISTERED line for an admitted hypothesis and cell")
    reg.add_argument("hypothesis")
    reg.add_argument("--cell", default=None)
    reg.add_argument("--look-date", required=True)
    args = ap.parse_args(argv)
    if args.cmd == "check":
        entries, errs = read_ledger(COMMITTED_ROOT)
        for e in errs:
            print(f"ERROR {e}")
        if not errs:
            anchored = committed_ledger(COMMITTED_ROOT)[0] is not None
            print(f"OK ({len(entries)} lines; " + ("continues the ledger committed at HEAD)" if anchored
                                                 else "no git checkout, so no committed anchor)"))
        return 1 if errs else 0
    res = register_look(args.hypothesis, args.cell, args.look_date)
    for e in res.errors:
        print(f"DENIED {e}")
    if res.status == REGISTERED:
        print(f"REGISTERED {args.hypothesis} cell {args.cell!r} for {args.look_date}: commit {LEDGER_PATH}")
    return 0 if res.status == REGISTERED else 1


if __name__ == "__main__":
    sys.exit(main())
