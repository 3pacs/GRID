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
does not cover a line that was never committed, or a tree whose ``.git`` was rewound. The public
doors refuse a root with no ``.git`` entry at all (review note R3 on #1605, operator 2026-12-10).

One place (review note N1 on #1602; operator choice 2026-12-10). The anchor holds per checkout, so
two copies of the tree holding the same committed registration could each open it. A registration
therefore names the one place allowed to open it: ``place_sha256``, the sha256 of a random token in
:data:`PLACE_FILE`, a file under the running user's home and outside every checkout, created once
with ``place init``. The door opens only where the local token hashes to the registered value. The
ledger holds only the hash, so the public repository names no host. This stops a second checkout or
host from reading by accident; someone who copies the token file on purpose is outside it.

One basis (review note N3). A registration also records ``basis_sha256``: the sha256 of what the
admission rests on, namely the hypothesis's manifest row (without its admission signing date), the
manifest entries of its required inputs and of its blocking gaps (:func:`admission_basis`). The door
opens only while that basis is unchanged. The signatures sign the whole manifest and are re-verified
at the look, so an unrelated manifest edit, re-signed, does not spend a registered look; a change to
its row, inputs or gaps does (the look is then abandoned, since a key registers once).

A frozen window change (review note N4) is a new contract revision; it makes every existing line's
``window`` disagree with the spec, so the whole ledger is refused until a reviewed ledger step for
that revision exists. Nothing is planned for it here.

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
import pwd
import secrets
import stat
import subprocess
import sys
from typing import Any, Callable, Mapping

from analysis import d0_admission as A
from analysis import d0_manifest as M

GATE_VERSION = "d1-look-gate-v4"
DENIED = "DENIED"
READ = "READ"
READ_FAILED = "READ_FAILED"

LEDGER_SCHEMA = "d1-look-ledger/2"
LEDGER_PATH = A.SIGNATURE_DIR / "look-ledger.jsonl"
REGISTERED = "REGISTERED"
OPENED = "OPENED"
CLOSED = "CLOSED"
_KINDS = (REGISTERED, OPENED, CLOSED)
_ENTRY_KEYS: dict[str, frozenset[str]] = {
    REGISTERED: frozenset({"schema", "seq", "prev", "kind", "hypothesis", "cell", "window", "manifest_sha256",
                           "basis_sha256", "place_sha256", "registered_on", "look_date"}),
    OPENED: frozenset({"schema", "seq", "prev", "kind", "hypothesis", "cell", "window", "manifest_sha256",
                       "basis_sha256", "place_sha256", "opened_on", "gate"}),
    CLOSED: frozenset({"schema", "seq", "prev", "kind", "hypothesis", "cell", "window", "outcome"}),
}

#: The committed repository the door binds to: the checkout holding this module, never a caller's.
COMMITTED_ROOT = Path(__file__).resolve().parents[1]

#: The one file that names this host's reading place (review note N1 on #1602). It lives outside every
#: checkout, under the home directory of the user the process runs as (from the password database, not
#: ``$HOME``), so a second copy of the tree on the same or another host does not carry it.
def _default_place_file() -> Path | None:
    try:
        home = pwd.getpwuid(os.getuid()).pw_dir
    except KeyError:  # a uid with no password entry has no home to hold a place (review note N7 on #1607)
        return None
    return Path(home) / ".config" / "grid" / "d1-look-place"


PLACE_FILE: Path | None = _default_place_file()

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
        return json.loads(_read_regular(path).decode("utf-8")), None
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        return None, f"committed manifest unreadable ({type(exc).__name__}): {path}"


def _read_regular(path: Path) -> bytes:
    """The bytes of one regular file, opened without following a symlink and without waiting: a FIFO or a
    device at the path raises ``OSError`` instead of blocking the door (review note N-c on #1608)."""
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0))
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(f"not a regular file: {path}")
        raw = b""
        while chunk := os.read(fd, 1 << 16):
            raw += chunk
        return raw
    finally:
        os.close(fd)


# ---- the frozen window and cell a look opens ----

def look_window(spec: Mapping[str, Any]) -> dict[str, Any]:
    """The one window a look on this frozen spec opens, as a fresh dict: its ``scope`` window only."""
    name = spec["scope"]
    span = spec["window"][name]
    if isinstance(span, str):
        return {"name": name, "start": span, "end": None}
    start, end = span
    return {"name": name, "start": start, "end": end}


def is_sha256(value: Any) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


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


# ---- what a look rests on, and where it may be opened ----

def admission_basis(manifest: Mapping[str, Any], hypothesis: str) -> dict[str, Any] | None:
    """What this hypothesis's admission rests on: its manifest row (without the admission signing date),
    the manifest's entries for its required inputs, and its blocking gaps' entries. ``None`` when the
    manifest does not hold exactly one row for it.

    The signatures are not part of it: they sign the whole manifest, so they are re-verified at the look
    instead. An edit elsewhere in the manifest, re-signed, leaves the basis unchanged (review note N3).

    ``required_inputs`` and ``blocking_gaps`` are sorted: their order means nothing to the verifier, so a
    reordering must not cost a registered look (note N2 on #1607).

    The basis is the evidence, not the rules. The hypothesis's frozen spec entry and the contract body are
    bound by the signed admission statement (``frozen_spec_sha256``, ``contract_body_sha256``); changing
    either is a reviewed contract revision that forces both principals to sign again. A registered look
    whose evidence is unchanged then opens under the revised rules; that is intended (note N3 on #1607)."""
    rows = [h for h in manifest.get("hypotheses") or [] if isinstance(h, dict) and h.get("id") == hypothesis]
    if len(rows) != 1:
        return None
    row = {k: v for k, v in rows[0].items() if k != "admission"}
    for field in ("required_inputs", "blocking_gaps"):
        if isinstance(row.get(field), list) and all(isinstance(x, str) for x in row[field]):
            row[field] = sorted(row[field])
    want_inputs, want_gaps = row.get("required_inputs") or [], row.get("blocking_gaps") or []
    inputs = [i for i in manifest.get("inputs") or [] if isinstance(i, dict) and i.get("id") in want_inputs]
    gaps = [g for g in manifest.get("gaps") or [] if isinstance(g, dict) and g.get("id") in want_gaps]
    return {"row": row, "inputs": sorted(inputs, key=lambda i: str(i.get("id"))),
            "gaps": sorted(gaps, key=lambda g: str(g.get("id")))}


def basis_sha256(manifest: Mapping[str, Any], hypothesis: str) -> str | None:
    basis = admission_basis(manifest, hypothesis)
    return None if basis is None else hashlib.sha256(A.canonical(basis)).hexdigest()


def _place_token(raw: bytes) -> str | None:
    token = raw[:-1] if raw.endswith(b"\n") else raw
    try:
        text = token.decode("ascii")
    except UnicodeDecodeError:
        return None
    return text if is_sha256(text) else None


def _place_dir_error(path: Path) -> str | None:
    """Why the place file's directory cannot hold a place (None = it can): a symlink on the way, or a
    directory not owned by this user or writable by anyone else. A missing directory is not an error here."""
    where = "look place"
    if path.parent.is_symlink() or path.parent.parent.is_symlink():  # .config/grid: the home itself may be one
        return f"{where}: a directory on the way to the place file is a symlink"
    try:
        dst = os.stat(path.parent)
    except FileNotFoundError:
        return None
    except OSError as exc:
        return f"{where}: the place directory cannot be read ({type(exc).__name__})"
    return _place_dir_stat_error(dst, path)


def _place_dir_stat_error(dst: os.stat_result, path: Path) -> str | None:
    where = "look place"
    if not stat.S_ISDIR(dst.st_mode):
        return f"{where}: {path.parent} is not a directory"
    if dst.st_uid != os.getuid() or dst.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
        return (f"{where}: the place directory must be owned by this user and writable by no one else "
                f"(chmod 700 {path.parent})")
    return None


def _open_place_dir(path: Path) -> tuple[int | None, str | None]:
    """The place directory, opened and then checked: ``(fd, None)``; ``(None, None)`` when it does not
    exist; ``(None, reason)`` when it cannot hold a place.

    The place file is opened and created through this descriptor (``dir_fd``), so the directory that was
    checked is the one that is used: swapping the directory between the check and the open changes nothing
    (review note on #1609). The caller closes the descriptor."""
    where = "look place"
    dir_err = _place_dir_error(path)
    if dir_err:
        return None, dir_err
    try:
        dfd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0))
    except FileNotFoundError:
        return None, None
    except OSError as exc:
        return None, f"{where}: the place directory cannot be opened ({type(exc).__name__})"
    try:
        dir_err = _place_dir_stat_error(os.fstat(dfd), path)
    except OSError as exc:
        dir_err = f"{where}: the place directory cannot be read ({type(exc).__name__})"
    if dir_err:
        os.close(dfd)
        return None, dir_err
    return dfd, None


def _read_place_token() -> tuple[str | None, str | None]:
    """This host's place token: ``(token, None)``, or ``(None, reason)``.

    The token is 64 lowercase hex characters in :data:`PLACE_FILE`: one regular file (no hard link),
    reached without a symlink, owned by this user and readable or writable by no one else, in a
    directory owned by this user that no one else can write. That is what ``place init`` creates.
    Opening never blocks: a FIFO at the path is refused, not waited on (note N1 on #1607)."""
    path = PLACE_FILE
    where = "look place"
    if path is None:
        return None, f"{where}: this user has no home directory in the password database"
    missing = f"{where}: this host has no place file (python -m analysis.d1_look_gate place init)"
    dfd, dir_err = _open_place_dir(path)
    if dir_err:
        return None, dir_err
    if dfd is None:
        return None, missing
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0), dir_fd=dfd)
    except FileNotFoundError:
        return None, missing
    except OSError as exc:
        return None, f"{where}: the place file cannot be opened ({type(exc).__name__})"
    finally:
        os.close(dfd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None, f"{where}: the place file is not a regular file"
        if st.st_uid != os.getuid() or st.st_mode & 0o077:
            return None, f"{where}: the place file must be owned by this user and private to it (mode 0600)"
        if st.st_nlink != 1:
            return None, f"{where}: the place file has another name (a hard link)"
        raw = os.read(fd, 129)
    except OSError as exc:
        return None, f"{where}: the place file cannot be read ({type(exc).__name__})"
    finally:
        os.close(fd)
    token = _place_token(raw)
    if token is None:
        return None, f"{where}: the place file does not hold one 64-character lowercase hex token"
    return token, None


def local_place() -> tuple[str | None, str | None]:
    """sha256 of this host's place token: ``(digest, None)``, or ``(None, reason)``. The ledger records
    only this digest, so the public ledger names no host."""
    token, why = _read_place_token()
    return (None, why) if token is None else (hashlib.sha256(token.encode("ascii")).hexdigest(), None)


def init_place() -> tuple[str | None, str | None]:
    """Create this host's place token once; refuse if one exists. Returns its sha256 or the reason.

    The directory is checked before anything is written (review note N-a on #1608): an existing
    ``~/.config/grid`` made group-writable by a umask of 002 would otherwise receive a token the door
    then refuses. Nothing is changed for the operator; the refusal says what to run.

    Review notes on #1609: the file is created through the opened, checked directory (``dir_fd``), so a
    directory swapped in after the check is not written to; when init has to make ``.config`` it makes it
    private; and the token's mode is set to 0600 after creation, so a restrictive umask (0400) cannot
    leave a token its own owner cannot read."""
    path = PLACE_FILE
    if path is None:
        return None, "look place: this user has no home directory in the password database"
    dir_err = _place_dir_error(path)
    if dir_err:
        return None, dir_err
    try:
        path.parent.parent.mkdir(parents=True, exist_ok=True, mode=0o700)  # .config, private when made here
        path.parent.mkdir(exist_ok=True, mode=0o700)
    except OSError as exc:
        return None, f"look place: the place directory cannot be created ({type(exc).__name__})"
    dfd, dir_err = _open_place_dir(path)  # a directory made just now, or one that changed in between
    if dfd is None:
        return None, dir_err or "look place: the place directory is gone"
    try:
        try:
            fd = os.open(path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600,
                         dir_fd=dfd)
        except FileExistsError:
            return None, "look place: this host already has a place file; it is never replaced"
        except OSError as exc:
            return None, f"look place: the place file cannot be created ({type(exc).__name__})"
        try:
            os.fchmod(fd, 0o600)  # whatever the umask was
            line = (secrets.token_hex(32) + "\n").encode("ascii")
            if os.write(fd, line) != len(line):
                return None, "look place: short write"
            os.fsync(fd)
        except OSError as exc:
            return None, f"look place: the place file cannot be written ({type(exc).__name__})"
        finally:
            os.close(fd)
    finally:
        os.close(dfd)
    return local_place()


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
    for field in ("manifest_sha256", "basis_sha256", "place_sha256"):
        if not is_sha256(entry[field]):
            return [f"{where}: {field} is not a lowercase sha256 hex digest"]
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
            for field in ("place_sha256", "basis_sha256"):
                if entry[field] != reg[field]:
                    return entries, [f"look ledger line {n}: OPENED {field} is not the registered one"]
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


def _cause(proc: subprocess.CompletedProcess[bytes]) -> str:
    """git's own first line of complaint, for the operator (review note A5); never a secret."""
    first = proc.stderr.decode("utf-8", "replace").strip().splitlines()[:1]
    return f": {first[0][:200]}" if first else ""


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
            return None, f"{where}: git cannot read this checkout{_cause(top)}"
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


def _open_denial(seen: Mapping[str, Mapping[str, Any]], hypothesis: str, cell: Any, today: date,
                 place: str, basis: str) -> str | None:
    """Why this key may not be opened today, here, on this admission basis (None = it may)."""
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
    if reg["place_sha256"] != place:
        return f"{label}: registered to be opened at another place; this host's place is not the registered one"
    if reg["basis_sha256"] != basis:
        return (f"{label}: the admission it was registered on has changed (its row, inputs or gaps); "
                "the door does not open on a changed basis")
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
    place, place_err = local_place()
    if place is None:
        return _deny(hypothesis, cell, [str(place_err)])
    on = today or A._today()
    window = look_window(A.frozen_hypothesis(hypothesis))
    digest = A.manifest_digest(manifest)
    basis = str(basis_sha256(manifest, hypothesis))  # one ADMITTED row exists: _denials checked it

    def spend(entries: list[dict[str, Any]]) -> tuple[dict[str, Any] | None, str | None]:
        why = _open_denial(_key_entries(entries, hypothesis, cell, window), hypothesis, cell, on, place, basis)
        if why:
            return None, why
        return {"kind": OPENED, "hypothesis": hypothesis, "cell": cell, "window": window,
                "manifest_sha256": digest, "basis_sha256": basis, "place_sha256": place,
                "opened_on": on.isoformat(), "gate": GATE_VERSION}, None

    opened, why = _append(repo_root, spend)
    if opened is None:
        return _deny(hypothesis, cell, [str(why)])
    request = {"hypothesis": hypothesis, "cell": cell, "window": look_window(A.frozen_hypothesis(hypothesis)),
               "manifest_sha256": digest, "basis_sha256": basis, "gate": GATE_VERSION, "look_seq": opened["seq"]}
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


def _unanchored(root: Path) -> str | None:
    """Why the public doors refuse ``root`` outright: it has no ``.git``, so no committed anchor (R3 on #1605)."""
    if os.path.lexists(Path(root) / ".git"):
        return None
    return "the committed root is not a git checkout: with no committed ledger to anchor to, no look is registered or opened"


def run_look(hypothesis: str, cell: str | None, reader: Callable[[dict[str, Any]], Any]) -> LookResult:
    """The door. Verify ``hypothesis`` against the committed manifest, root and today's UTC date; spend
    the one look on ``cell`` in the committed ledger; only then call ``reader`` once with the request.
    Refused outright where the committed root is not a git checkout, and anywhere but the registered place."""
    unanchored = _unanchored(COMMITTED_ROOT)
    if unanchored:
        return _deny(hypothesis, cell, [unanchored])
    manifest, err = _committed_manifest(COMMITTED_ROOT)
    if err is not None:
        return _deny(hypothesis, cell, [err])
    return _run_look(manifest, hypothesis, cell, reader, repo_root=COMMITTED_ROOT, today=None)


# ---- registration: the spend, recorded before the read ----

def _register_look(manifest: Mapping[str, Any], hypothesis: str, cell: str | None, look_date: Any, place: Any,
                   *, repo_root: Path, today: date | None) -> LookResult:
    """The seam behind :func:`register_look`: append the one REGISTERED line for this key, or say why not."""
    errs = _denials(manifest, hypothesis, cell, _NO_READER, repo_root, today)
    if errs:
        return _deny(hypothesis, cell, errs)
    if not is_sha256(place):
        why_not = f"{hypothesis}: place must be the sha256 that `place show` prints on the host that will open the look"
        return _deny(hypothesis, cell, [why_not])
    if place == _read_place_token()[0]:  # the raw token is 64 hex too; registered, it would never open (N5 on #1607)
        why_not = f"{hypothesis}: place is this host's raw place token, not its sha256; pass what `place show` prints"
        return _deny(hypothesis, cell, [why_not])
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
                "manifest_sha256": A.manifest_digest(manifest), "basis_sha256": basis_sha256(manifest, hypothesis),
                "place_sha256": place, "registered_on": on.isoformat(), "look_date": when.isoformat()}, None

    entry, why = _append(repo_root, register, create=True)
    if entry is None:
        return _deny(hypothesis, cell, [str(why)])
    return LookResult(REGISTERED, hypothesis, (), (("admission_verified", hypothesis),
                                                 ("look_registered", f"ledger line {entry['seq']}")), entry, cell=cell)


def register_look(hypothesis: str, cell: str | None, look_date: str, place: str) -> LookResult:
    """Record, in the committed tree's ledger, the one look on ``cell`` of an admitted ``hypothesis``.

    This is the spend: the key can never be registered again. ``place`` is the sha256 that ``place show``
    prints on the one host that will open the look; the door opens there only, on the UTC ``look_date``
    only, and only while the admission's basis is the one registered. Commit the line through review
    before ``look_date``."""
    unanchored = _unanchored(COMMITTED_ROOT)
    if unanchored:
        return _deny(hypothesis, cell, [unanchored])
    manifest, err = _committed_manifest(COMMITTED_ROOT)
    if err is not None:
        return _deny(hypothesis, cell, [err])
    return _register_look(manifest, hypothesis, cell, look_date, place, repo_root=COMMITTED_ROOT, today=None)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="D-track look ledger: check it, or register one look.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check", help="verify the committed ledger's lines and chain")
    reg = sub.add_parser("register", help="append the one REGISTERED line for an admitted hypothesis and cell")
    reg.add_argument("hypothesis")
    reg.add_argument("--cell", default=None)
    reg.add_argument("--look-date", required=True)
    reg.add_argument("--place", required=True, help="the sha256 `place show` prints on the host that will open it")
    plc = sub.add_parser("place", help="this host's reading place: show its sha256, or create it once")
    plc.add_argument("action", choices=["show", "init"])
    args = ap.parse_args(argv)
    if args.cmd == "place":
        digest, why = local_place() if args.action == "show" else init_place()
        print(f"PLACE {digest}" if digest else f"ERROR {why}")
        return 0 if digest else 1
    if args.cmd == "check":
        entries, errs = read_ledger(COMMITTED_ROOT)
        for e in errs:
            print(f"ERROR {e}")
        if not errs:
            anchored = committed_ledger(COMMITTED_ROOT)[0] is not None
            print(f"OK ({len(entries)} lines; " + ("continues the ledger committed at HEAD)" if anchored
                                                 else "no git checkout, so no committed anchor: the doors refuse here)"))
        return 1 if errs else 0
    res = register_look(args.hypothesis, args.cell, args.look_date, args.place)
    for e in res.errors:
        print(f"DENIED {e}")
    if res.status == REGISTERED:
        print(f"REGISTERED {args.hypothesis} cell {args.cell!r} for {args.look_date}: commit {LEDGER_PATH}")
    return 0 if res.status == REGISTERED else 1


if __name__ == "__main__":
    sys.exit(main())
