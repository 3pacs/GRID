#!/usr/bin/env python3
"""Change ``feature_registry.model_eligible`` for core and astrological features, keeping a pre-image (#1301).

``model_eligible`` is a global switch read by the Oracle, inference, discovery, feature selection and the
auto_regime BUY gate. The migration ``eligibility_core_20261122`` only creates the change log
(``feature_eligibility_changes``); this operator script is the only thing that flips the flags.

Two plans (``--plan``, default ``core_on_astro_off_20261122``). Only rows that are not deprecated and whose flag
differs are touched:

* ``core_on_astro_off_20261122``: turn on 13 core market and flow features (among them vix_spot and
  yld_curve_2s10s, which the retired ``scripts/fix_model_eligible.py`` switched off) and turn off ephemeris rows
  and 22 astrological ones;
* ``regime_three_on_20261222``: turn on exactly vix_spot (id 11), yld_curve_2s10s (id 1) and dxy_index (id 14),
  the three the owner approved on 2026-12-22 (vault D-0260), and turn nothing off.

The receipt names its plan, so an apply of one plan refuses the other plan's receipt.

Modes (nothing is written to any database without ``--apply``)::

    # 1. on the host that runs the GRID units, as the user they run as: a dry run, which prints the evidence
    #    receipt and its sha256 and saves the receipt's exact bytes to a new file
    python scripts/apply_eligibility_change.py --plan regime_three_on_20261222 --receipt-out receipt.json
    # 2. the owner reviews receipt.json; 3. within 30 minutes, the same host applies exactly that receipt
    python scripts/apply_eligibility_change.py --plan regime_three_on_20261222 --apply \
        --approved-receipt receipt.json --approved-receipt-sha256 <hex>

    # rolling one set back: a dry run prints a rollback receipt; within 30 minutes, apply exactly that receipt
    python scripts/apply_eligibility_change.py --rollback <uuid> --receipt-out rollback.json
    python scripts/apply_eligibility_change.py --rollback <uuid> --apply --approved-receipt rollback.json \
        --approved-receipt-sha256 <hex>

The database URL comes from the environment variable named by ``--db-url-env`` (default
``GRID_ELIGIBILITY_DB_URL``, which keeps it out of argv), else ``config.settings.DB_URL``. The script prints a
JSON report and exits 0, 2 when it refused, or 1 on an error.

**Prerequisite gate (apply only).** The plan changes what the Oracle and auto_regime act on, so ``--apply``
refuses unless every deployed code tree carries both prerequisites:

* the Oracle feature-polarity fix: #1350's merge commit ``9d777445`` must be in the tree's HEAD history
  (``git merge-base --is-ancestor``, ``ANCESTOR_PREREQUISITES``). #1350 landed without a contract literal, and a
  commit is stronger than one: a tree that predates it, or whose history is missing, refuses;
* ``scripts/auto_regime.py``: ``REGIME_HYSTERESIS_RULE = "auto-regime-own-bindings-hysteresis-v1"`` as a
  module-level string literal (``PREREQUISITES``), added by auto_regime's own declared bindings plus hysteresis
  (#1307). The file is read with ``ast``; nothing is imported or executed.

**Deployed-code evidence.** Configuration is not proof of what runs, so the gate collects positive evidence for
every unit in ``SERVICE_UNITS``, the deployed service inventory (the scheduler and grid-realtime are pinned to
exact releases). From ``systemctl show``: LoadState, ActiveState, SubState, MainPID, WorkingDirectory and
NeedDaemonReload. Then, read-only:

* an *active* unit must name a MainPID. Its ``/proc/<pid>/cwd`` is read (the PID's start time is read before and
  after, so a restart in between is caught) and must resolve to the same directory as the configured
  WorkingDirectory. That tree is the one checked. A deleted, unreadable or different cwd refuses;
* an *inactive* or *failed* unit runs no process, so nothing it loaded reads flags now. Its evidence is its
  configuration: the resolved WorkingDirectory, which is what systemd uses when it next starts it. This is the
  trade-off: refusing every stopped unit would block the apply whenever an inventory unit is stopped on purpose
  (grid-hermes was stopped for weeks in October). The receipt records the state, so a unit that starts between
  the dry run and the apply refuses;
* any other state (activating, deactivating, reloading), a loaded unit with no absolute WorkingDirectory, a
  NeedDaemonReload unit (its files changed since systemd loaded them, so a restart would not use the reported
  configuration), or an inventory unit that is not loaded refuses. So does a host without systemctl: run on the
  host that runs the GRID units, as the user they run as (``/proc/<pid>/cwd`` of another user's process is
  unreadable, and git refuses a checkout owned by someone else);
* every tree (this script's, each ``--code-root`` and each unit's) needs an exact code identity: ``git
  rev-parse --show-toplevel HEAD HEAD^{tree}`` and ``git status --porcelain --untracked-files=no`` (fixed argv,
  ``--no-optional-locks`` and no fsmonitor, so nothing is written; ``git diff`` would write a refreshed index). The
  tree must be its checkout's top, HEAD a full commit id, the index and tracked files must match HEAD, and a
  ``<live_path>.releases/<name>`` directory must be named for its HEAD. It must also carry both literals.

* **code identity (#1383).** The cwd is not proof of the code, so the command line is bound too: the running
  process's ``/proc/<pid>/cmdline`` and the unit's ExecStart must be equal, and each must name an entry file inside
  its tree: ``python -m <module>`` (the module's file under the tree), ``python -m uvicorn <module>:app ...`` (the
  app module's file) or ``python <script>`` (resolved against the tree). Only those shapes, the venv interpreter
  and ``-u``/``-B`` are accepted; a wrapper (flock, bash), any other interpreter option, uvicorn's ``--app-dir`` or
  ``--reload``, an absolute script outside the tree, or a module not in the tree refuses. From the process's
  environment only ``PYTHONPATH`` and ``PYTHONSAFEPATH`` are kept (the rest may hold secrets): a ``PYTHONPATH``
  entry outside the tree, or ``PYTHONSAFEPATH``, refuses. A stopped unit's environment is not read
  (EnvironmentFile holds secrets);
* **restart receipt.** A process imports at start, so for every running unit the receipt records when its
  process started (``/proc/<pid>/stat`` with the boot time) and when its tree's code last changed on disk (the
  newest mtime of its tracked files, or HEAD's last reflog entry). A process that started before its code last
  changed (an in-place checkout or edit) refuses: restart it.

Only the MainPID is checked, not the other processes in a unit's cgroup. They are forked from it, and a child
that execs code from another tree is not covered.

**The owner receipt.** A dry run of the plan prints a receipt: the evidence above for each unit and tree, every
refusal, the rows the plan would change, the database target (password redacted) and the identity of the backend
it read them on, the change set the apply will record, the deploy locks it will hold, the host, its boot id and
the time. It prints the receipt's sha256 over its canonical JSON, and ``--receipt-out FILE`` saves exactly those bytes
to a new file. Making it writes to no database. ``--apply`` requires ``--approved-receipt FILE`` and
``--approved-receipt-sha256 HEX``. Before opening a connection it refuses if:

* the file's sha256 is not the approved one, or the file is not a canonical receipt;
* the receipt records any refusal or no planned rows;
* the receipt is older than ``RECEIPT_MAX_AGE_S`` (30 minutes), or stamped ahead of this host's clock;
* the evidence collected again now differs from the receipt on any field: host, boot id, database target, each
  unit's state, MainPID, process start time, configured and resolved directory and cwd, each tree's HEAD, tree
  hash, cleanliness, release name and literals. A restart (new MainPID or start time) or a repin between dry run
  and apply refuses.

Every divergence is named. In the write transaction the backend must be the receipt's, the receipt's change set
must not be recorded yet (a receipt writes once), and the rows the plan would change must equal the receipt's
planned rows, before and after the locked update, or nothing is written.

**Write boundary (#1383).** ``main`` verifies the receipt before connecting, and the transaction can then wait on
locks. So, inside the write transaction, the apply takes the deploy's own lock (``<live_path>.releases/.lock``,
which ``scripts/deploy_release_swap.sh`` holds for its whole run) without waiting, changes the rows, collects the
evidence again and compares it with the receipt, and only then commits; the lock is released after the commit. A
deploy that holds the lock refuses the apply. A restart, repin or in-place change that lands after the first probe
and before the re-check refuses, and nothing is written. What remains: a restart between the re-check and the
commit (milliseconds), which runs the same tree unless a repin, and a repin needs the lock. A tree outside a
``.releases`` directory has no deploy lock; the re-check covers it.

**Database identity (#1383).** A redacted DSN names a target, not a backend. The dry run reads the backend's
identity in its read-only transaction (``pg_control_system().system_identifier``, the checkpoint timeline, the
database oid, the postmaster's start time, the server address and port, recovery state, version), and the write
reads it again on its own connection: any difference, or a standby, refuses. No superuser is needed.

**Write target (Codex 6047746132).** A server and database are still not the rows a write changes: the script
names ``feature_registry`` and ``feature_eligibility_changes`` unqualified, so the session's search_path picks
the schema, and two schemas of one database can hold the same rows. So the identity also records the search_path
and, for each relation, the schema and oid it resolves to, and the write must find them as its dry run did. The
write then pins its own transaction's search_path to exactly the approved schemas, so a relation created later
earlier on the path cannot be resolved in its place, and reads both relations again right before the commit.

**Migration authority (every write).** Checked in ``pg_catalog`` on the open connection, never taken from a
flag. The connected role must own ``feature_eligibility_changes`` or be a member of its owner role, and must be
able to UPDATE ``feature_registry``. The application role ``grid`` must exist and must not be able to write a
pre-image: it may not be the owner or a member of it (a superuser is a member of every role), may not hold
INSERT, UPDATE, DELETE, TRUNCATE or TRIGGER on the log or USAGE/UPDATE on its sequence, and no trigger on
``feature_registry`` or the log may run a function it controls (a trigger runs with the privileges of the role
whose write fired it). Nor may anything a constraint, default, index, trigger (WHEN clause included), rule,
policy or column type on either table reaches through ``pg_depend``: a function, operator, operator class or
family, or type ``grid`` controls (an UPDATE of ``feature_registry`` evaluates them in the same session). Both
tables must be ordinary permanent tables outside any inheritance tree, and the log's id must come from its own
sequence; neither may have a rule, a policy or row-level security. A write pins the approved relations, then takes
SHARE ROW EXCLUSIVE on both tables before this check and holds it to the commit, so no such object can be added
between the check and the write. Because a built-in that runs SQL text leaves no pg_depend row, the write
also checks its outcome, last before the commit (deferred triggers fired first, search_path and relations pinned
again): the log must have gained exactly this run's rows, as written, every earlier row and the log's triggers
must be unchanged, no function, role, membership or grant that bears on the log may have changed, and the
authority check must still pass, or the whole write rolls back. Expressions on either table may not call a
built-in that runs SQL text or changes session settings (SQL_RUNNING_BUILTINS), and grid may not be able
to administer roles (CREATEROLE or superuser, through any role it belongs to). When ``grid`` itself ran the migration it owns the
log, and every write is refused until a superuser runs the statements the report lists under
``ownership_fix_sql`` (``scripts/operator_sql/eligibility_change_log_owner_20261222.sql``).

**One change set per run.** An apply takes a transaction-scoped advisory lock, records each changed row's
pre-image under a new ``change_set`` uuid and flips the flag in the same statement, reads the set back and
compares it with what it changed. A run that finds nothing to change records nothing.

**Scoped rollback.** ``--rollback X`` restores only change set X's rows. Each row must still be what X left:
the feature id exists, its name is the recorded name, its flag equals X's recorded new value, and no later
change set that is still in effect changed it. If any row diverges the whole rollback is refused and the
divergent rows are reported; nothing is partly restored. A set can be rolled back once, a rollback set cannot
itself be rolled back (apply again instead), and the rollback is recorded as its own change set
(``action = 'rollback'``, ``rolls_back = X``).

**Rollback authorization (#1383).** A rollback is a write, so it needs an approved receipt as an apply does:
``--rollback X`` (a dry run) prints a rollback receipt with the rows it would restore, the backend it read them on,
the change set the rollback will record, the host, its boot id and the time; ``--rollback X --apply`` takes that
file and its sha256. Before connecting it refuses a receipt for another set, another host, boot or database
target, one older than 30 minutes or one that records a refusal; inside the write transaction the backend and its
relations must be the receipt's, its change set unused, and the rows the rollback locks and restores exactly its
rows. After the rollback holds its row locks, and right before the commit, it checks the receipt's age again: a
receipt that expired while the connection or a lock was waited for writes nothing. It never
consults the deployed-code evidence or the prerequisite gate: an emergency rollback restores the flags that were
in place before, whatever is deployed, so it works while the forward prerequisites fail.

**Bounded waits and blockers.** Every run sets ``lock_timeout`` (``--lock-timeout``, default 5 s) and
``statement_timeout`` (``--statement-timeout``, default 60 s) for its transaction. Before a write takes any lock,
it lists other sessions holding or waiting for anything stronger than a read lock on ``feature_registry`` or the
log, or holding this script's advisory lock, and refuses while any exists. A dry run reports them under
``blockers``. A lock wait that still runs out is reported as a refusal with the blockers at that moment, and
nothing is written.
"""

from __future__ import annotations

import argparse
import ast
import fcntl
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess  # nosec B404 - fixed argv to systemctl and git, no shell
import sys
import uuid
from contextlib import AbstractContextManager, ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import DBAPIError

ROOT = Path(__file__).resolve().parents[1]

APP_ROLE = "grid"
DB_URL_ENV = "GRID_ELIGIBILITY_DB_URL"
# Serializes apply and rollback runs (pg_advisory_xact_lock, released at commit or rollback).
ADVISORY_LOCK_KEY = 130120261122
LOG_TRIGGER_FUNCTION = "feature_eligibility_changes_append_only"


@dataclass(frozen=True)
class Plan:
    name: str
    enable: tuple[str, ...]
    disable: tuple[str, ...]
    disable_prefix: Optional[str]  # None: no prefix rule (an empty prefix would match every name)


PLAN = Plan(
    name="core_on_astro_off_20261122",
    enable=(
        "vix_spot", "vix9d_spot", "vix3m_spot", "vvix", "implied_correlation_3m",
        "yld_curve_2s10s", "yld_curve_3m10y", "fed_funds_rate",
        "finra_dix_sp500", "finra_short_volume_ratio_market",
        "finra_short_volume_ratio_spy", "finra_short_volume_ratio_qqq",
        "finra_short_volume_ratio_iwm",
    ),
    disable=(
        "days_to_full_moon", "days_to_new_moon", "jupiter_saturn_angle",
        "lunar_eclipse_proximity", "lunar_illumination", "lunar_phase",
        "mars_volatility_index", "mercury_retrograde", "planetary_stress_index",
        "solar_eclipse_proximity", "venus_cycle_phase", "chinese_element",
        "chinese_lunar_month", "chinese_yin_yang", "chinese_zodiac_year",
        "dasha_cycle_phase", "feng_shui_flying_star", "iching_hexagram_of_day",
        "nakshatra_index", "nakshatra_quality", "rahu_ketu_axis", "tithi",
    ),
    disable_prefix="ephemeris",
)

# The owner's approval of 2026-12-22 (vault D-0260): these three only. They are fed daily and back auto_regime's
# vix, yield-curve and dollar concepts; nothing is turned off.
REGIME_THREE_ON = Plan(
    name="regime_three_on_20261222",
    enable=("vix_spot", "yld_curve_2s10s", "dxy_index"),
    disable=(),
    disable_prefix=None,
)

PLANS = {p.name: p for p in (PLAN, REGIME_THREE_ON)}


@dataclass(frozen=True)
class Prerequisite:
    """A module-level string literal every deployed tree must declare."""

    path: str
    constant: str
    expected: str
    provided_by: str


@dataclass(frozen=True)
class AncestorPrerequisite:
    """A merged change every deployed tree's HEAD must contain (``git merge-base --is-ancestor``)."""

    name: str
    commit: str
    provided_by: str


PREREQUISITES = (
    Prerequisite("scripts/auto_regime.py", "REGIME_HYSTERESIS_RULE", "auto-regime-own-bindings-hysteresis-v1",
                 "auto_regime's own declared bindings plus hysteresis (#1307)"),
)
# The Oracle polarity fix landed as #1350 without a contract literal, so it is bound to its merge commit: a tree
# whose HEAD contains it carries the fix (stronger than a literal someone could add without the code).
ANCESTOR_PREREQUISITES = (
    AncestorPrerequisite("oracle_feature_polarity", "9d777445a23eb90b92b6cab812aece7b9bcf99c8",
                         "the Oracle feature-polarity fix, #1350 (merge commit 9d777445, 2026-11-22)"),
)

# Units whose code reads model_eligible (directly or through the Oracle, inference, discovery or auto_regime).
# The deployed service inventory the gate needs positive evidence for: every long-running GRID unit that runs
# analysis code and so reads feature_registry.model_eligible (grid-svr, 2026-11-22). Each must be loaded with an
# absolute WorkingDirectory, and that tree must carry the prerequisites. grid-scheduler and grid-realtime are
# pinned to exact releases, so a deploy alone does not move them.
SERVICE_UNITS = (
    "grid-api.service", "grid-hermes.service", "grid-scheduler.service",
    "grid-coordinator.service", "grid-worker.service", "grid-intelligence.service",
    "grid-realtime.service",
)


class Refused(Exception):
    """A check failed; nothing was written."""

    def __init__(self, reasons: Sequence[str], **details: Any) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = list(reasons)
        self.details = details


# ── prerequisite gate (no database) ─────────────────────────────────────────────────────────────────────────


def read_string_constant(path: Path, name: str) -> tuple[Optional[str], Optional[str]]:
    """Return ``(value, problem)`` for a module-level ``name = "literal"`` in ``path``, without importing it."""
    try:
        source = path.read_text(encoding="utf-8")
    except OSError as exc:
        return None, f"cannot read {path}: {exc.strerror or exc}"
    try:
        tree = ast.parse(source, filename=str(path))
    except SyntaxError as exc:
        return None, f"{path} does not parse: {exc.msg}"
    value: Optional[str] = None
    problem: Optional[str] = f"{name} is not defined at module level in {path}"
    for node in tree.body:  # the last top-level binding wins, as at import
        if isinstance(node, ast.Assign):
            targets, bound = node.targets, node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, bound = [node.target], node.value
        else:
            continue
        if not any(isinstance(t, ast.Name) and t.id == name for t in targets):
            continue
        if isinstance(bound, ast.Constant) and isinstance(bound.value, str):
            value, problem = bound.value, None
        else:
            value, problem = None, f"{name} in {path} is not a string literal"
    return value, problem


UnitShow = Callable[[str], Optional[dict[str, str]]]

# What systemctl is asked for each inventory unit.
UNIT_PROPERTIES = ("LoadState", "ActiveState", "SubState", "MainPID", "WorkingDirectory", "NeedDaemonReload",
                   "ExecStart")
# A unit in one of these states runs no process: its evidence is its configuration only (see the docstring).
STOPPED_STATES = ("inactive", "failed")
RELEASES_SUFFIX = ".releases"  # <live_path>.releases/<sha>/, scripts/deploy_release_swap.sh
SHA_HEX = re.compile(r"[0-9a-f]{40}")

RECEIPT_KIND = "grid-eligibility-apply-receipt"
RECEIPT_VERSION = 3               # 2 (#1383): backend identity, change set, entrypoints, restart receipts, locks;
                                  # 3 (Codex 6047746132): the backend names its search_path and both relations
ROLLBACK_RECEIPT_KIND = "grid-eligibility-rollback-receipt"
ROLLBACK_RECEIPT_VERSION = 2      # 2: as RECEIPT_VERSION 3
RECEIPT_MAX_AGE_S = 1800          # an apply refuses a receipt older than 30 minutes
RECEIPT_MAX_FUTURE_S = 60         # ... or one stamped more than a minute ahead of this host's clock
RECEIPT_MAX_BYTES = 1 << 20
SHA256_HEX = re.compile(r"[0-9a-f]{64}")


def systemctl_show(unit: str) -> Optional[dict[str, str]]:
    """``UNIT_PROPERTIES`` of ``unit``; None when this host has no systemctl."""
    exe = shutil.which("systemctl")
    if exe is None:
        return None
    proc = subprocess.run(  # nosec B603 - fixed argv, no shell
        [exe, "show", *(f"--property={p}" for p in UNIT_PROPERTIES), unit],
        capture_output=True, text=True, timeout=15, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"systemctl show {unit} exited {proc.returncode}: {proc.stderr.strip()}")
    return dict(line.split("=", 1) for line in proc.stdout.splitlines() if "=" in line)


def proc_cwd(pid: int) -> str:
    """The kernel's record of a process's working directory (``/proc/<pid>/cwd``). Raises OSError."""
    return os.readlink(f"/proc/{pid}/cwd")


def proc_start(pid: int) -> str:
    """Field 22 of ``/proc/<pid>/stat`` (start time in clock ticks since boot): with the boot id, it names one process."""
    with open(f"/proc/{pid}/stat", encoding="ascii", errors="replace") as fh:
        raw = fh.read()
    fields = raw[raw.rindex(")") + 2:].split()  # the command name may hold spaces and parentheses
    if len(fields) < 20 or not fields[19].isdigit():
        raise OSError(f"/proc/{pid}/stat has no start time")
    return fields[19]


def boot_id() -> str:
    with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as fh:
        return fh.read().strip()


def proc_cmdline(pid: int) -> list[str]:
    """The argv a process was started with (``/proc/<pid>/cmdline``). Raises OSError."""
    with open(f"/proc/{pid}/cmdline", "rb") as fh:
        raw = fh.read()
    parts = raw.split(b"\0")
    if parts and parts[-1] == b"":
        parts.pop()
    return [part.decode("utf-8", "replace") for part in parts]


# The only environment entries ever kept from a process: the rest of its environment may hold secrets.
PYTHON_ENV_KEYS = ("PYTHONPATH", "PYTHONSAFEPATH")


def proc_python_env(pid: int) -> dict[str, str]:
    """``PYTHON_ENV_KEYS`` of a process's environment, and nothing else. Raises OSError."""
    with open(f"/proc/{pid}/environ", "rb") as fh:
        raw = fh.read()
    found: dict[str, str] = {}
    for entry in raw.split(b"\0"):
        key, sep, value = entry.partition(b"=")
        name = key.decode("ascii", "replace")
        if sep and name in PYTHON_ENV_KEYS:
            found[name] = value.decode("utf-8", "replace")
    return found


def proc_clock(ticks: str) -> datetime:
    """The wall-clock start of a process from its ``/proc/<pid>/stat`` start time (clock ticks since boot)."""
    with open("/proc/stat", encoding="ascii") as fh:
        btime = next((int(line.split()[1]) for line in fh if line.startswith("btime ")), None)
    if btime is None:
        raise OSError("/proc/stat has no btime line")
    return datetime.fromtimestamp(btime + int(ticks) / os.sysconf("SC_CLK_TCK"), tz=timezone.utc)


def git_identity(tree: Path) -> dict[str, Any]:
    """HEAD, its tree and whether the index and the tracked files match it, read without writing.

    Cleanliness comes from ``git status``, not ``git diff``: with optional locks off, status refreshes stale stat
    info in memory only. ``git diff`` writes the refreshed index back even with ``--no-optional-locks`` (its
    ``refresh_index_quietly`` takes the index lock without checking optional locks), so it rewrote the index of
    any tree with a touched file. Status is also stricter: a staged change whose file was put back reads dirty.
    """
    exe = shutil.which("git")
    if exe is None:
        raise RuntimeError("git is not installed on this host")
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "LC_ALL": "C"}
    parsed = subprocess.run(  # nosec B603 - fixed argv, no shell
        [exe, "-C", str(tree), "--no-optional-locks", "rev-parse", "--show-toplevel", "HEAD", "HEAD^{tree}"],
        capture_output=True, text=True, timeout=30, check=False, env=env)
    lines = parsed.stdout.splitlines()
    if parsed.returncode != 0 or len(lines) != 3:
        raise RuntimeError(f"git rev-parse in {tree} exited {parsed.returncode}: {parsed.stderr.strip()}")
    status = subprocess.run(  # nosec B603 - fixed argv, no shell
        [exe, "-C", str(tree), "--no-optional-locks", "-c", "core.fsmonitor=false", "status", "--porcelain=v1",
         "-z", "--untracked-files=no", "--ignore-submodules=none"],
        capture_output=True, text=True, timeout=120, check=False, env=env)
    if status.returncode != 0:
        raise RuntimeError(f"git status in {tree} exited {status.returncode}: {status.stderr.strip()}")
    return {"toplevel": lines[0], "head": lines[1], "head_tree": lines[2], "clean": status.stdout == ""}


def _git_exe() -> str:
    exe = shutil.which("git")
    if exe is None:
        raise RuntimeError("git is not installed on this host")
    return exe


def git_is_ancestor(tree: Path, commit: str) -> bool:
    """Whether ``commit`` is in the history of ``tree``'s HEAD. RuntimeError when git cannot tell (an unknown
    commit: the tree predates it, or its history is missing)."""
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "LC_ALL": "C"}
    proc = subprocess.run(  # nosec B603 - fixed argv, no shell
        [_git_exe(), "-C", str(tree), "--no-optional-locks", "merge-base", "--is-ancestor", commit, "HEAD"],
        capture_output=True, text=True, timeout=60, check=False, env=env)
    if proc.returncode in (0, 1):
        return proc.returncode == 0
    raise RuntimeError(f"git merge-base --is-ancestor exited {proc.returncode}: {proc.stderr.strip()}")


REFLOG_TIME = re.compile(r"HEAD@\{(\d+)\}")


def git_code_changed_at(tree: Path) -> datetime:
    """When the code in ``tree`` last changed on disk: the newest mtime of its tracked files, or the time of
    HEAD's last reflog entry (a checkout or reset) when that is later. Read-only: no index refresh, no locks.

    Directory mtimes are not used: Python creates ``__pycache__`` inside package directories at import time.
    """
    exe = _git_exe()
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "LC_ALL": "C"}
    listed = subprocess.run(  # nosec B603 - fixed argv, no shell
        [exe, "-C", str(tree), "--no-optional-locks", "ls-files", "-z"],
        capture_output=True, text=True, timeout=60, check=False, env=env)
    if listed.returncode != 0:
        raise RuntimeError(f"git ls-files in {tree} exited {listed.returncode}: {listed.stderr.strip()}")
    newest = 0.0
    for rel in listed.stdout.split("\0"):
        if not rel:
            continue
        try:
            newest = max(newest, os.lstat(tree / rel).st_mtime)
        except FileNotFoundError:
            continue  # a deleted tracked file makes the tree dirty, which is refused on its own
    reflog = subprocess.run(  # nosec B603 - fixed argv, no shell
        [exe, "-C", str(tree), "--no-optional-locks", "reflog", "-1", "--date=unix", "--format=%gd", "HEAD"],
        capture_output=True, text=True, timeout=30, check=False, env=env)
    moved = REFLOG_TIME.fullmatch(reflog.stdout.strip()) if reflog.returncode == 0 else None
    if moved:
        newest = max(newest, float(moved.group(1)))
    if newest == 0.0:
        raise RuntimeError(f"{tree} has no tracked file and no reflog to date its code")
    return datetime.fromtimestamp(newest, tz=timezone.utc)


@contextmanager
def flock_deploy_lock(path: Path) -> Iterator[None]:
    """Hold the deploy's own lock (``<live_path>.releases/.lock``, ``scripts/deploy_release_swap.sh``) exclusively,
    without waiting: BlockingIOError while a deploy holds it. Opened read-only; nothing is written to the host."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Probes:
    """Every read of the host the evidence makes, and the deploy lock an apply holds; tests replace them."""

    show: UnitShow
    readlink: Callable[[int], str]
    pid_start: Callable[[int], str]
    git: Callable[[Path], dict[str, Any]]
    host: Callable[[], str]
    boot_id: Callable[[], str]
    now: Callable[[], datetime]
    cmdline: Callable[[int], list[str]]
    python_env: Callable[[int], dict[str, str]]
    clock: Callable[[str], datetime]
    code_changed_at: Callable[[Path], datetime]
    is_ancestor: Callable[[Path, str], bool]
    deploy_lock: Callable[[Path], AbstractContextManager[Any]]


def default_probes() -> Probes:
    return Probes(show=systemctl_show, readlink=proc_cwd, pid_start=proc_start, git=git_identity,
                  host=socket.gethostname, boot_id=boot_id, now=_utc_now, cmdline=proc_cmdline,
                  python_env=proc_python_env, clock=proc_clock, code_changed_at=git_code_changed_at,
                  is_ancestor=git_is_ancestor, deploy_lock=flock_deploy_lock)


def _resolved(path: str) -> Optional[str]:
    try:
        return str(Path(path).resolve(strict=True))
    except (OSError, RuntimeError):
        return None


def _inside(path: str, tree: str) -> bool:
    child, root = Path(path), Path(tree)
    return child == root or root in child.parents


# ── code identity: what a unit's process was started to run (#1383) ─────────────────────────────────────────
# A process's cwd is not proof of its code: an absolute script path, a module found elsewhere on sys.path, or a
# PYTHONPATH entry can load code from another tree. So the command line itself is bound. Only the launch shapes
# grid-svr uses are modelled (2026-11-24: ``python -m <module>``, ``python -m uvicorn <module>:app ...`` and
# ``python scripts/<file>.py ...``, venv interpreter, no PYTHONPATH); anything else refuses.
INTERPRETER_NAME = re.compile(r"python(\d+(\.\d+)*)?")
INTERPRETER_FLAGS = frozenset({"-u", "-B"})        # any other option can change what is imported, or is unknown
APP_LAUNCHERS = frozenset({"uvicorn"})             # library launchers whose first argument names the GRID module
LAUNCHER_REFUSED = frozenset({"--app-dir", "--reload", "--reload-dir"})
MODULE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*")
EXEC_ARGV = re.compile(r"argv\[\]=(.*?) ;")


def parse_exec_start(raw: Optional[str]) -> tuple[Optional[list[str]], Optional[str]]:
    """The argv of a unit's single ExecStart, from ``systemctl show``. (argv, problem)."""
    found = EXEC_ARGV.findall(raw or "")
    if len(found) != 1:
        return None, f"has {len(found)} ExecStart command lines, not one, so its entrypoint cannot be bound"
    return found[0].split(), None


def entrypoint(argv: Optional[Sequence[str]], tree: Optional[str],
               env: Optional[dict[str, str]] = None) -> tuple[dict[str, Any], list[str]]:
    """What ``argv`` runs when started in ``tree``: (record, problems). ``env`` is the process's PYTHON_ENV_KEYS
    (None for a configuration, whose environment is not read: EnvironmentFile holds secrets)."""
    record: dict[str, Any] = {"argv": None if argv is None else list(argv), "interpreter": None, "kind": None,
                              "entry": None, "entry_file": None, "python_env": None if env is None else dict(env)}
    if argv is None or tree is None:
        return record, []           # the missing command line or tree is reported on its own
    if not argv:
        return record, ["has an empty command line"]
    if not INTERPRETER_NAME.fullmatch(Path(argv[0]).name):
        return record, [f"is launched by {argv[0]}, not a python interpreter, so its entrypoint cannot be bound"]
    record["interpreter"] = argv[0]
    i = 1
    while i < len(argv) and argv[i].startswith("-") and argv[i] != "-m":
        if argv[i] not in INTERPRETER_FLAGS:
            return record, [f"runs python with {argv[i]}, which this check does not model (only "
                            f"{', '.join(sorted(INTERPRETER_FLAGS))} are accepted)"]
        i += 1
    if i >= len(argv) or (argv[i] == "-m" and i + 1 >= len(argv)):
        return record, ["names no script or module"]
    root = Path(tree)
    if argv[i] == "-m":
        module, rest = argv[i + 1], list(argv[i + 2:])
        if module in APP_LAUNCHERS:
            if not rest or rest[0].startswith("-"):
                return record, [f"runs {module} without its app as the first argument"]
            refused = [a for a in rest if a.split("=", 1)[0] in LAUNCHER_REFUSED]
            if refused:
                return record, [f"runs {module} with {refused[0]}, which loads code from outside its working "
                                "directory or reloads it"]
            kind, entry = "app", rest[0].split(":", 1)[0]
        else:
            kind, entry = "module", module
        if not MODULE_NAME.fullmatch(entry):
            return record, [f"names {entry!r}, which is not a module name"]
        base = root.joinpath(*entry.split("."))
        candidates = (base.with_suffix(".py"), base / ("__main__.py" if kind == "module" else "__init__.py"))
        found = next((c for c in candidates if c.is_file()), None)
        record.update(kind=kind, entry=entry)
        if found is None:
            return record, [f"runs {kind} {entry}, which is not a file in {tree}, so python would import it "
                            "from somewhere else on sys.path"]
    else:
        script = Path(argv[i])
        found = script if script.is_absolute() else root / script
        record.update(kind="script", entry=argv[i])
        if not found.is_file():
            return record, [f"runs {argv[i]}, which is not a file under {tree}"]
    resolved = _resolved(str(found))
    record["entry_file"] = resolved
    if resolved is None or not _inside(resolved, tree):
        return record, [f"runs {record['entry']}, which resolves to {resolved}, outside its tree {tree}"]
    problems: list[str] = []
    if env and env.get("PYTHONSAFEPATH"):
        problems.append("sets PYTHONSAFEPATH, so its working directory is not on sys.path")
    for entry_path in (env or {}).get("PYTHONPATH", "").split(os.pathsep):
        if entry_path:
            where = _resolved(entry_path if os.path.isabs(entry_path) else str(root / entry_path))
            if where is None or not _inside(where, tree):
                problems.append(f"has PYTHONPATH entry {entry_path} outside its tree {tree}, which can shadow "
                                "its modules")
    return record, problems


def unit_evidence(unit: str, probes: Probes) -> tuple[Optional[dict[str, Any]], list[str]]:
    """What runs ``unit`` and from where. Returns (record, problems); a None record means no systemctl."""
    record: dict[str, Any] = dict.fromkeys(
        ("load_state", "active_state", "sub_state", "main_pid", "process_start", "need_daemon_reload",
         "working_directory", "working_directory_resolved", "process_cwd", "evidence", "tree", "entrypoint",
         "process_entrypoint", "process_started_at", "restart_receipt"))
    try:
        props = probes.show(unit)
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        return record, [f"cannot ask systemd about {unit}: {exc}"]
    if props is None:
        return None, ["systemctl is not available on this host, so the deployed service inventory cannot be "
                      "checked; run --apply on the host that runs the GRID units"]
    state = props.get("ActiveState") or "unknown"
    try:
        main_pid = int(props.get("MainPID") or 0)
    except ValueError:
        main_pid = -1
    configured = (props.get("WorkingDirectory") or "").lstrip("-!")
    record.update(load_state=props.get("LoadState"), active_state=state, sub_state=props.get("SubState"),
                  main_pid=main_pid, need_daemon_reload=props.get("NeedDaemonReload") == "yes",
                  working_directory=configured)
    if props.get("LoadState") != "loaded":
        return record, [f"{unit} is in the deployed service inventory but is "
                        f"{props.get('LoadState') or 'unknown'} here, so its code tree cannot be checked"]
    if not configured.startswith("/"):
        return record, [f"{unit} is loaded but has no absolute WorkingDirectory, so its code tree cannot be checked"]
    problems: list[str] = []
    if record["need_daemon_reload"]:
        problems.append(f"{unit}'s unit files changed on disk since systemd loaded them, so a restart would not use "
                        "the configuration reported here; run systemctl daemon-reload (or revert the change) first")
    record["working_directory_resolved"] = _resolved(configured)
    if record["working_directory_resolved"] is None:
        problems.append(f"{unit}'s WorkingDirectory {configured} does not resolve to an existing directory")
    configured_argv, argv_problem = parse_exec_start(props.get("ExecStart"))
    if argv_problem:
        problems.append(f"{unit} {argv_problem}")
    record["entrypoint"], entry_problems = entrypoint(configured_argv, record["working_directory_resolved"])
    problems += [f"{unit}'s ExecStart {p}" for p in entry_problems]
    if state in STOPPED_STATES:
        if main_pid != 0:
            problems.append(f"{unit} is {state} but systemd reports MainPID {main_pid}")
        record.update(evidence="config_only", tree=record["working_directory_resolved"])
        return record, problems
    if state != "active":
        return record, problems + [f"{unit} is {state}; re-run when it is active or stopped"]
    if main_pid <= 0:
        return record, problems + [f"{unit} is active but systemd names no MainPID, so the running process's tree "
                                   "cannot be checked"]
    try:
        start = probes.pid_start(main_pid)
        link = probes.readlink(main_pid)
        argv = probes.cmdline(main_pid)
        env = probes.python_env(main_pid)
        start_after = probes.pid_start(main_pid)
        started_at = probes.clock(start)
    except (OSError, ValueError) as exc:
        return record, problems + [f"cannot read {unit}'s running process (PID {main_pid}): "
                                   f"{getattr(exc, 'strerror', None) or exc}; run as the user the GRID units run as"]
    record["process_start"] = start
    if start_after != start:
        return record, problems + [f"{unit}'s PID {main_pid} changed while it was read; re-run"]
    record["process_started_at"] = started_at.astimezone(timezone.utc).isoformat()
    if link.endswith(" (deleted)"):
        record["process_cwd"] = link
        return record, problems + [f"{unit}'s running process (PID {main_pid}) runs from a deleted directory {link}"]
    record["process_cwd"] = _resolved(link) or link
    record.update(evidence="running_process", tree=record["process_cwd"])
    if record["process_cwd"] != record["working_directory_resolved"]:
        problems.append(f"{unit}'s running process (PID {main_pid}) runs from {record['process_cwd']}, but its "
                        f"WorkingDirectory {configured} resolves to {record['working_directory_resolved']}; the "
                        "configuration is not what runs (restart the unit, or revert the repin)")
    record["process_entrypoint"], entry_problems = entrypoint(argv, record["process_cwd"], env)
    problems += [f"{unit}'s running process (PID {main_pid}) {p}" for p in entry_problems]
    if configured_argv is not None and list(argv) != configured_argv:
        problems.append(f"{unit}'s running process (PID {main_pid}) was started as {' '.join(argv)!r}, not its "
                        f"ExecStart {' '.join(configured_argv)!r}; restart the unit")
    return record, problems


def tree_evidence(tree: str, probes: Probes) -> tuple[dict[str, Any], list[str]]:
    """Exact code identity of ``tree`` plus the prerequisite literals it carries."""
    record: dict[str, Any] = {"toplevel": None, "head": None, "head_tree": None, "clean": None,
                              "release_label": None, "prerequisites": {}, "contains": {}, "code_changed_at": None}
    problems: list[str] = []
    path = Path(tree)
    if path.parent.name.endswith(RELEASES_SUFFIX):
        record["release_label"] = path.name
    try:
        record.update(probes.git(path))
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        problems.append(f"cannot read the git identity of {tree}: {exc}")
    else:
        if record["toplevel"] != tree:
            problems.append(f"{tree} is not the top of its git checkout ({record['toplevel']} is)")
        if not (isinstance(record["head"], str) and SHA_HEX.fullmatch(record["head"])):
            problems.append(f"{tree} has no full commit id at HEAD ({record['head']!r})")
        if record["clean"] is not True:
            problems.append(f"{tree}'s tracked files differ from its HEAD {record['head']}, so HEAD does not "
                            "identify the code there")
        if record["release_label"] is not None and record["release_label"] != record["head"]:
            problems.append(f"release directory {tree} is named {record['release_label']} but its HEAD is "
                            f"{record['head']}")
    for req in PREREQUISITES:
        found, problem = read_string_constant(path / req.path, req.constant)
        record["prerequisites"][req.constant] = found
        if problem is None and found != req.expected:
            problem = f"{req.constant} in {path / req.path} is {found!r}, not {req.expected!r}"
        if problem is not None:
            problems.append(f"{problem} (needs {req.provided_by})")
    for anc in ANCESTOR_PREREQUISITES:
        try:
            contained: Optional[bool] = probes.is_ancestor(path, anc.commit)
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            contained = None
            problems.append(f"cannot show that {tree}'s HEAD contains {anc.commit} ({exc}); the tree predates it "
                            f"or its history is missing (needs {anc.provided_by})")
        else:
            if not contained:
                problems.append(f"{tree}'s HEAD {record['head']} does not contain {anc.commit} "
                                f"(needs {anc.provided_by})")
        record["contains"][anc.name] = {"commit": anc.commit, "ancestor": contained}
    try:
        record["code_changed_at"] = probes.code_changed_at(path).astimezone(timezone.utc).isoformat()
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        problems.append(f"cannot date the code in {tree}: {exc}")
    return record, problems


def collect_evidence(extra: Sequence[Path] = (), units: Sequence[str] = SERVICE_UNITS,
                     probes: Optional[Probes] = None) -> dict[str, Any]:
    """The deployed-code evidence an apply needs: every inventory unit, every tree it runs, and this host.

    Positive evidence only: no systemctl, an inventory unit that is not loaded, a unit whose running process cannot
    be read or does not run from its configured directory, a tree without a clean git HEAD, or a missing or
    different literal is a refusal, never a note.
    """
    probes = probes or default_probes()
    problems: list[str] = []
    trees: dict[str, list[str]] = {}

    def add_tree(path: Optional[str], label: str) -> None:
        if path is not None:
            trees.setdefault(path, []).append(label)

    add_tree(_resolved(str(ROOT)), "this script's tree")
    for extra_root in extra:
        resolved = _resolved(str(extra_root))
        if resolved is None:
            problems.append(f"--code-root {extra_root} does not resolve to an existing directory")
        add_tree(resolved, "--code-root")
    unit_records: dict[str, Any] = {}
    for unit in units:
        record, unit_problems = unit_evidence(unit, probes)
        problems += unit_problems
        if record is None:
            break
        unit_records[unit] = record
        add_tree(record["tree"], unit)
    tree_records: dict[str, Any] = {}
    for tree, used_by in trees.items():
        record, tree_problems = tree_evidence(tree, probes)
        tree_records[tree] = {"used_by": sorted(used_by), **record}
        problems += tree_problems
    for unit, record in unit_records.items():
        problems += restart_receipt(unit, record, tree_records.get(record.get("tree") or ""))
    try:
        host_boot = probes.boot_id()
    except OSError as exc:
        host_boot = None
        problems.append(f"cannot read this host's boot id: {exc}")
    return {"host": probes.host(), "boot_id": host_boot, "units": unit_records, "trees": tree_records,
            "deploy_locks": deploy_locks(tree_records), "refusals": problems}


def restart_receipt(unit: str, record: dict[str, Any], tree: Optional[dict[str, Any]]) -> list[str]:
    """For a running unit, whether its process started after the code in its tree last changed (#1383).

    A process imports at start, so an in-place checkout or edit after it started leaves it running code that its
    tree no longer holds, while the tree's HEAD and cleanliness say otherwise. Sets ``restart_receipt``."""
    if record.get("evidence") != "running_process" or not record.get("process_started_at"):
        return []
    changed = (tree or {}).get("code_changed_at")
    if changed is None:
        return []                   # the tree's own problem is reported
    started = record["process_started_at"]
    after = datetime.fromisoformat(started) >= datetime.fromisoformat(changed)
    record["restart_receipt"] = {"process_started_at": started, "code_changed_at": changed,
                                 "started_after_code": after}
    if after:
        return []
    return [f"{unit}'s running process (PID {record['main_pid']}) started at {started}, before the code in "
            f"{record['tree']} last changed ({changed}); it may still run code loaded before that change "
            "(restart the unit)"]


def deploy_locks(trees: dict[str, Any]) -> list[str]:
    """The deploy locks covering the evidenced release trees: ``<live_path>.releases/.lock``, which
    ``scripts/deploy_release_swap.sh`` holds for its whole run (so a repin cannot land while it is held)."""
    return sorted({str(Path(t).parent / ".lock") for t in trees if Path(t).parent.name.endswith(RELEASES_SUFFIX)})


def check_prerequisites(roots: Sequence[tuple[str, Path]], problems: Sequence[str] = (),
                        notes: Sequence[str] = ()) -> dict[str, Any]:
    """The literal check alone: every root must carry every PREREQUISITES constant with its exact value."""
    checks = []
    refusals = list(problems)
    for label, root in roots:
        for req in PREREQUISITES:
            found, problem = read_string_constant(root / req.path, req.constant)
            ok = problem is None and found == req.expected
            if problem is None and not ok:
                problem = f"{req.constant} in {root / req.path} is {found!r}, not {req.expected!r}"
            checks.append({"tree": str(root), "used_by": label, "file": req.path, "constant": req.constant,
                           "expected": req.expected, "found": found, "ok": ok})
            if not ok:
                refusals.append(f"{problem} (needs {req.provided_by})")
    if not roots:
        refusals.append("no code tree to check")
    return {"ok": not refusals, "checks": checks, "refusals": refusals, "notes": list(notes)}


def deployed_prerequisites(extra: Sequence[Path] = (), show: Optional[UnitShow] = None,
                           probes: Optional[Probes] = None) -> dict[str, Any]:
    """The gate: the deployed-code evidence, and whether it refuses."""
    probes = probes or default_probes()
    if show is not None:
        probes = replace(probes, show=show)
    evidence = collect_evidence(extra, probes=probes)
    return {"ok": not evidence["refusals"], "refusals": list(evidence["refusals"]), "evidence": evidence,
            "checked_at": _stamp(probes.now())}


# ── the owner receipt ───────────────────────────────────────────────────────────────────────────────────────
# A dry run prints (and with --receipt-out saves) a receipt: the deployed-code evidence, the rows the plan would
# change, the database target, the host and the time. The owner reviews it; --apply takes the file and its sha256,
# re-collects the evidence and refuses on any divergence. Writing the receipt touches no database.


def _stamp(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def canonical(document: Any) -> bytes:
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def build_receipt(gate: dict[str, Any], planned: Optional[list[dict[str, Any]]], database: str,
                  backend: Optional[dict[str, Any]] = None, change_set: Optional[str] = None,
                  plan: Plan = PLAN) -> dict[str, Any]:
    evidence = gate["evidence"]
    return {"kind": RECEIPT_KIND, "version": RECEIPT_VERSION, "plan": plan.name, "created_at": gate["checked_at"],
            "max_age_seconds": RECEIPT_MAX_AGE_S, "database": database, "backend": backend,
            "change_set": change_set, "host": evidence["host"], "boot_id": evidence["boot_id"],
            "units": evidence["units"], "trees": evidence["trees"], "deploy_locks": evidence["deploy_locks"],
            "refusals": evidence["refusals"], "planned_changes": planned}


# Compared inside the write transaction, not against the host evidence: the planned rows (against the rows the
# apply actually locks), the backend identity (read on the write's own connection) and the change set it records.
IN_TRANSACTION_FIELDS = ("planned_changes", "backend", "change_set")


def _identity(receipt: dict[str, Any]) -> dict[str, Any]:
    """Every field an apply must find unchanged on the host: all of it but when it was made, its refusals (the
    live ones are reported on their own) and the fields compared inside the write transaction."""
    return {k: v for k, v in receipt.items() if k not in ("created_at", "refusals", *IN_TRANSACTION_FIELDS)}


def evidence_drift(receipt: dict[str, Any], live: dict[str, Any], database: str, plan: Plan = PLAN) -> list[str]:
    """Every host-evidence field of ``live`` (a gate) that differs from the approved ``receipt``, named."""
    expected = _identity(build_receipt(live, None, database, plan=plan))
    return [f"live evidence differs from the approved receipt: {d}" for d in divergences(_identity(receipt), expected)]


def divergences(approved: Any, live: Any, path: str = "receipt") -> list[str]:
    if isinstance(approved, dict) and isinstance(live, dict):
        found: list[str] = []
        for key in sorted(set(approved) | set(live)):
            where = f"{path}[{key!r}]"
            if key not in live:
                found.append(f"{where}: approved {approved[key]!r}, absent now")
            elif key not in approved:
                found.append(f"{where}: absent from the approved receipt, now {live[key]!r}")
            else:
                found += divergences(approved[key], live[key], where)
        return found
    return [] if approved == live else [f"{path}: approved {approved!r}, now {live!r}"]


def _by_feature(rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
    return {str(r["feature_id"]): {k: r[k] for k in ("name", "old_eligible", "new_eligible")} for r in rows}


def _load_receipt(path: Optional[Path], sha256_hex: Optional[str], kind: str, version: int,
                  how: str) -> tuple[Optional[dict[str, Any]], list[str]]:
    """Read an approved receipt and check its bytes: sha256, canonical JSON, kind and version."""
    if path is None or sha256_hex is None:
        return None, [f"{how} needs --approved-receipt and --approved-receipt-sha256: run its dry run on this host "
                      "with --receipt-out, have the owner review the receipt, then apply that file and its sha256"]
    wanted = sha256_hex.strip().lower()
    if not SHA256_HEX.fullmatch(wanted):
        return None, [f"--approved-receipt-sha256 {sha256_hex!r} is not a sha256 hex digest"]
    try:
        with open(path, "rb") as fh:
            raw = fh.read(RECEIPT_MAX_BYTES + 1)
    except OSError as exc:
        return None, [f"cannot read the approved receipt {path}: {exc.strerror or exc}"]
    if len(raw) > RECEIPT_MAX_BYTES:
        return None, [f"the approved receipt {path} is larger than {RECEIPT_MAX_BYTES} bytes"]
    actual = hashlib.sha256(raw).hexdigest()
    if actual != wanted:
        return None, [f"the approved receipt {path} has sha256 {actual}, not the approved {wanted}"]
    try:
        receipt = json.loads(raw.decode("ascii"))
    except (UnicodeDecodeError, ValueError) as exc:
        return None, [f"the approved receipt {path} is not JSON: {exc}"]
    if not isinstance(receipt, dict) or canonical(receipt) != raw:
        return None, [f"the approved receipt {path} is not a canonical receipt (write it with --receipt-out)"]
    if receipt.get("kind") != kind or receipt.get("version") != version:
        return None, [f"{path} is not a version {version} {kind}"]
    return receipt, []


def _age_refusals(receipt: dict[str, Any], now: datetime) -> list[str]:
    try:
        created = datetime.strptime(str(receipt.get("created_at")), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return [f"the approved receipt's created_at {receipt.get('created_at')!r} is not a UTC timestamp"]
    age = (now - created).total_seconds()
    if age > RECEIPT_MAX_AGE_S:
        return [f"the approved receipt is {int(age)} s old; an apply takes one at most {RECEIPT_MAX_AGE_S} s old "
                "(run a new dry run)"]
    if age < -RECEIPT_MAX_FUTURE_S:
        return [f"the approved receipt is stamped {int(-age)} s ahead of this host's clock"]
    return []


def _approvable(receipt: dict[str, Any], now: datetime) -> list[str]:
    """What every approved receipt must hold to approve a write: no refusals, planned rows, the backend it was
    made on and the change set the write will record, within its age."""
    refusals: list[str] = []
    if receipt.get("refusals"):
        refusals.append(f"the approved receipt records {len(receipt['refusals'])} refusal(s); it cannot approve a "
                        "write")
    if not isinstance(receipt.get("planned_changes"), list):
        refusals.append("the approved receipt has no planned changes (its dry run did not read the database)")
    if not isinstance(receipt.get("backend"), dict):
        refusals.append("the approved receipt has no database backend identity (its dry run did not read the "
                        "database)")
    try:
        uuid.UUID(str(receipt.get("change_set")))
    except ValueError:
        refusals.append(f"the approved receipt's change_set {receipt.get('change_set')!r} is not a uuid")
    return refusals + _age_refusals(receipt, now)


def verify_receipt(path: Optional[Path], sha256_hex: Optional[str], live: dict[str, Any], database: str,
                   now: datetime, plan: Plan = PLAN) -> tuple[Optional[dict[str, Any]], list[str]]:
    """Check an approved apply receipt against the live gate. Returns (receipt, refusals); every divergence is
    named."""
    receipt, refusals = _load_receipt(path, sha256_hex, RECEIPT_KIND, RECEIPT_VERSION, "--apply")
    if receipt is None:
        return None, refusals
    return receipt, _approvable(receipt, now) + evidence_drift(receipt, live, database, plan)


def build_rollback_receipt(rollback_of: uuid.UUID, report: dict[str, Any], database: str, host: str,
                           host_boot: Optional[str], created_at: datetime, change_set: str) -> dict[str, Any]:
    """The receipt a rollback dry run prints (#1383): the rows it would restore, the backend it read them on, the
    change set the rollback will record, this host and the time. No deployed-code evidence: an emergency rollback
    must not depend on the forward prerequisites."""
    planned = report.get("changes") if report.get("status") == "dry_run" else None
    return {"kind": ROLLBACK_RECEIPT_KIND, "version": ROLLBACK_RECEIPT_VERSION, "rollback_of": str(rollback_of),
            "created_at": _stamp(created_at), "max_age_seconds": RECEIPT_MAX_AGE_S, "database": database,
            "backend": report.get("backend"), "change_set": change_set, "host": host, "boot_id": host_boot,
            "refusals": list(report.get("refusals") or []), "planned_changes": planned}


def verify_rollback_receipt(path: Optional[Path], sha256_hex: Optional[str], rollback_of: uuid.UUID, host: str,
                            host_boot: Optional[str], database: str,
                            now: datetime) -> tuple[Optional[dict[str, Any]], list[str]]:
    """Check an approved rollback receipt before any connection: its bytes, age, set, host and database target."""
    receipt, refusals = _load_receipt(path, sha256_hex, ROLLBACK_RECEIPT_KIND, ROLLBACK_RECEIPT_VERSION,
                                      "--rollback with --apply")
    if receipt is None:
        return None, refusals
    refusals = _approvable(receipt, now)
    if receipt.get("rollback_of") != str(rollback_of):
        refusals.append(f"the approved receipt rolls back {receipt.get('rollback_of')}, not {rollback_of}")
    for key, live in (("host", host), ("boot_id", host_boot), ("database", database)):
        if receipt.get(key) != live:
            refusals.append(f"live evidence differs from the approved receipt: receipt[{key!r}]: approved "
                            f"{receipt.get(key)!r}, now {live!r}")
    return receipt, refusals


# ── migration authority (pg_catalog) ───────────────────────────────────────────────────────────────────────

AUTHORITY_SQL = text("""
SELECT pg_get_userbyid(c.relowner) AS owner,
       current_user::text AS connected_role,
       pg_has_role(current_user, c.relowner, 'MEMBER') AS connected_is_authority,
       coalesce(has_table_privilege(current_user, to_regclass('feature_registry'), 'UPDATE'), FALSE)
           AS connected_can_update_registry,
       EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :app) AS app_exists,
       ARRAY(SELECT x.relname::text FROM pg_class x
             WHERE x.oid IN (c.oid, to_regclass('feature_registry'))
               AND (x.relkind <> 'r' OR x.relpersistence <> 'p'
                    OR EXISTS (SELECT 1 FROM pg_inherits i WHERE x.oid IN (i.inhparent, i.inhrelid)))
             ORDER BY 1) AS irregular_tables,
       ARRAY(SELECT x.relname::text FROM pg_class x
             WHERE x.oid IN (c.oid, to_regclass('feature_registry'))
               AND (x.relrowsecurity OR x.relforcerowsecurity
                    OR EXISTS (SELECT 1 FROM pg_rewrite w WHERE w.ev_class = x.oid)
                    OR EXISTS (SELECT 1 FROM pg_policy y WHERE y.polrelid = x.oid))
             ORDER BY 1) AS tables_with_rules_or_policies,
       ARRAY(SELECT k.conrelid::regclass::text || '.' || k.conname::text FROM pg_constraint k
             WHERE k.contype = 'f'
               AND (k.confrelid = c.oid
                    OR (k.confrelid = to_regclass('feature_registry')
                        AND EXISTS (SELECT 1 FROM pg_attribute a
                                    WHERE a.attrelid = k.confrelid AND a.attnum = ANY(k.confkey)
                                      AND (a.attname = 'model_eligible' OR a.attgenerated <> ''))))
             ORDER BY 1) AS reaching_foreign_keys,
       s.seq::text AS log_sequence,
       ARRAY(SELECT DISTINCT d.refobjid::regclass::text FROM pg_attrdef a
             JOIN pg_attribute att ON att.attrelid = a.adrelid AND att.attnum = a.adnum AND att.attname = 'id'
             JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = a.oid
                             AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> c.oid
             WHERE a.adrelid = c.oid AND d.refobjid IS DISTINCT FROM s.seq ORDER BY 1) AS id_default_foreign_sequences
FROM pg_class c
CROSS JOIN LATERAL (
    SELECT to_regclass(pg_get_serial_sequence('feature_eligibility_changes', 'id')) AS seq
) s
WHERE c.oid = to_regclass('feature_eligibility_changes')
""")

# Every privilege is tested for each role the application role can become (itself, any role it inherits, and any
# it can SET ROLE to, NOINHERIT memberships included), not only for itself.
APP_PRIVILEGES_SQL = text("""
WITH RECURSIVE app_roles AS (
    SELECT r.oid FROM pg_roles r WHERE pg_has_role(:app, r.oid, 'MEMBER')
), reach(oid) AS (   -- the log, views over it, and views over those, followed to the end
    SELECT to_regclass('feature_eligibility_changes')::oid
    UNION
    SELECT w.ev_class FROM reach
    JOIN pg_depend d ON d.refclassid = 'pg_class'::regclass AND d.refobjid = reach.oid
                    AND d.classid = 'pg_rewrite'::regclass
    JOIN pg_rewrite w ON w.oid = d.objid
    WHERE w.ev_class <> reach.oid
)
SELECT pg_has_role(:app, c.relowner, 'MEMBER') AS app_is_authority,
       array_remove(ARRAY[
           CASE WHEN EXISTS (SELECT 1 FROM app_roles a WHERE has_any_column_privilege(a.oid, c.oid, 'INSERT'))
                THEN 'INSERT' END,
           CASE WHEN EXISTS (SELECT 1 FROM app_roles a WHERE has_any_column_privilege(a.oid, c.oid, 'UPDATE'))
                THEN 'UPDATE' END,
           CASE WHEN EXISTS (SELECT 1 FROM app_roles a WHERE has_table_privilege(a.oid, c.oid, 'DELETE'))
                THEN 'DELETE' END,
           CASE WHEN EXISTS (SELECT 1 FROM app_roles a WHERE has_table_privilege(a.oid, c.oid, 'TRUNCATE'))
                THEN 'TRUNCATE' END,
           CASE WHEN EXISTS (SELECT 1 FROM app_roles a WHERE has_table_privilege(a.oid, c.oid, 'TRIGGER'))
                THEN 'TRIGGER' END,
           CASE WHEN EXISTS (SELECT 1 FROM app_roles a WHERE has_sequence_privilege(a.oid, s.seq, 'USAGE'))
                THEN 'SEQUENCE USAGE' END,
           CASE WHEN EXISTS (SELECT 1 FROM app_roles a WHERE has_sequence_privilege(a.oid, s.seq, 'UPDATE'))
                THEN 'SEQUENCE UPDATE' END
       ], NULL) AS app_write_privileges,
       ARRAY(SELECT v.oid::regclass::text FROM reach v
             WHERE v.oid <> c.oid
               AND EXISTS (SELECT 1 FROM app_roles a
                           WHERE has_any_column_privilege(a.oid, v.oid, 'INSERT')
                              OR has_any_column_privilege(a.oid, v.oid, 'UPDATE')
                              OR has_table_privilege(a.oid, v.oid, 'DELETE'))
             ORDER BY 1) AS app_writable_views,
       -- Any SECURITY DEFINER function (outside the system schemas) whose owner can write the log, a view over
       -- it or its sequence, whether or not the application role holds EXECUTE: a trigger runs its function
       -- without that privilege. Fail closed; production has none.
       ARRAY(SELECT p.oid::regprocedure::text FROM pg_proc p
             WHERE p.prosecdef
               AND p.pronamespace NOT IN ('pg_catalog'::regnamespace, 'information_schema'::regnamespace)
               AND (pg_has_role(p.proowner, c.relowner, 'MEMBER')
                    OR has_table_privilege(p.proowner, c.oid, 'TRIGGER')
                    OR has_sequence_privilege(p.proowner, s.seq, 'USAGE')
                    OR has_sequence_privilege(p.proowner, s.seq, 'UPDATE')
                    OR EXISTS (SELECT 1 FROM reach v
                               WHERE has_any_column_privilege(p.proowner, v.oid, 'INSERT')
                                  OR has_any_column_privilege(p.proowner, v.oid, 'UPDATE')
                                  OR has_table_privilege(p.proowner, v.oid, 'DELETE')
                                  OR has_table_privilege(p.proowner, v.oid, 'TRUNCATE')))
             ORDER BY 1) AS app_executable_definer_functions,
       ARRAY(SELECT r.rolname::text FROM pg_roles r
             WHERE (r.rolsuper OR r.rolcreaterole) AND pg_has_role(:app, r.oid, 'MEMBER')
             ORDER BY 1) AS app_role_admin_via
FROM pg_class c
CROSS JOIN LATERAL (
    SELECT to_regclass(pg_get_serial_sequence('feature_eligibility_changes', 'id')) AS seq
) s
WHERE c.oid = to_regclass('feature_eligibility_changes')
""")

APP_CONTROLLED_TRIGGERS_SQL = text("""
SELECT c.relname::text AS table_name, t.tgname::text AS trigger_name, p.proname::text AS function_name,
       pg_get_userbyid(p.proowner) AS function_owner
FROM pg_trigger t
JOIN pg_class c ON c.oid = t.tgrelid
JOIN pg_proc p ON p.oid = t.tgfoid
WHERE NOT t.tgisinternal
  AND t.tgrelid IN (to_regclass('feature_registry'), to_regclass('feature_eligibility_changes'))
  AND pg_has_role(:app, p.proowner, 'MEMBER')
ORDER BY 1, 2
""")

# Not only triggers: an UPDATE of feature_registry also evaluates its CHECK constraints, index expressions, column
# defaults, trigger WHEN clauses and its columns' domain constraints, and rules and policies run too, all in the
# operator's session, which can write pre-images. So nothing on either table may reach, through pg_depend, a
# function, operator, operator class or family, or type the application role controls: the walk starts at every
# default, constraint, index, rule, policy, trigger (its function and its WHEN clause) and the tables' column
# types, and follows functions, operators (to their functions), operator classes and families (to their member
# operators and functions) and types (to a domain's own constraints), a few levels deep. System objects
# (oid < 16384) belong to the bootstrap superuser and are not followed.
APP_CONTROLLED_DEPENDENCIES_SQL = text("""
WITH RECURSIVE part(classid, objid, relid, kind) AS (
    SELECT 'pg_attrdef'::regclass, a.oid, a.adrelid, 'default' FROM pg_attrdef a
    UNION ALL SELECT 'pg_constraint'::regclass, k.oid, k.conrelid, 'constraint' FROM pg_constraint k
    UNION ALL SELECT 'pg_rewrite'::regclass, w.oid, w.ev_class, 'rule' FROM pg_rewrite w
    UNION ALL SELECT 'pg_policy'::regclass, y.oid, y.polrelid, 'policy' FROM pg_policy y
    UNION ALL SELECT 'pg_class'::regclass, i.indexrelid, i.indrelid, 'index' FROM pg_index i
    UNION ALL SELECT 'pg_trigger'::regclass, t.oid, t.tgrelid, 'trigger' FROM pg_trigger t
    UNION ALL SELECT 'pg_class'::regclass, c.oid, c.oid, 'column type' FROM pg_class c
), reach(classid, objid, relid, kind, depth) AS (
    SELECT d.refclassid, d.refobjid, part.relid, part.kind, 1
    FROM part
    JOIN pg_depend d ON d.classid = part.classid AND d.objid = part.objid
    WHERE part.relid IN (to_regclass('feature_registry'), to_regclass('feature_eligibility_changes'))
      AND d.refclassid IN ('pg_proc'::regclass, 'pg_operator'::regclass, 'pg_opclass'::regclass,
                           'pg_opfamily'::regclass, 'pg_type'::regclass)
      AND d.refobjid >= 16384
    UNION
    SELECT nxt.classid, nxt.objid, r.relid, r.kind, r.depth + 1
    FROM reach r
    CROSS JOIN LATERAL (
        SELECT d.refclassid AS classid, d.refobjid AS objid FROM pg_depend d
        WHERE d.classid = r.classid AND d.objid = r.objid
          AND d.refclassid IN ('pg_proc'::regclass, 'pg_operator'::regclass, 'pg_opclass'::regclass,
                               'pg_opfamily'::regclass, 'pg_type'::regclass, 'pg_constraint'::regclass)
        UNION ALL SELECT 'pg_constraint'::regclass, k.oid FROM pg_constraint k     -- a domain's own constraints
        WHERE r.classid = 'pg_type'::regclass AND k.contypid = r.objid
        UNION ALL SELECT 'pg_operator'::regclass, o.amopopr FROM pg_amop o          -- a family's members
        WHERE r.classid = 'pg_opfamily'::regclass AND o.amopfamily = r.objid
        UNION ALL SELECT 'pg_proc'::regclass, f.amproc FROM pg_amproc f
        WHERE r.classid = 'pg_opfamily'::regclass AND f.amprocfamily = r.objid
    ) nxt
    WHERE r.depth < 8 AND nxt.objid >= 16384
)
SELECT DISTINCT c.relname::text AS table_name, r.kind, o.name AS function_name, pg_get_userbyid(o.owner) AS
       function_owner
FROM reach r
JOIN pg_class c ON c.oid = r.relid
JOIN LATERAL (
    SELECT p.oid::regprocedure::text AS name, p.proowner AS owner FROM pg_proc p
    WHERE r.classid = 'pg_proc'::regclass AND p.oid = r.objid
    UNION ALL SELECT 'operator ' || x.oid::regoperator::text, x.oprowner FROM pg_operator x
    WHERE r.classid = 'pg_operator'::regclass AND x.oid = r.objid
    UNION ALL SELECT 'operator class ' || x.opcname, x.opcowner FROM pg_opclass x
    WHERE r.classid = 'pg_opclass'::regclass AND x.oid = r.objid
    UNION ALL SELECT 'operator family ' || x.opfname, x.opfowner FROM pg_opfamily x
    WHERE r.classid = 'pg_opfamily'::regclass AND x.oid = r.objid
    UNION ALL SELECT 'type ' || x.oid::regtype::text, x.typowner FROM pg_type x
    WHERE r.classid = 'pg_type'::regclass AND x.oid = r.objid
) o ON true
WHERE pg_has_role(:app, o.owner, 'MEMBER')
ORDER BY 1, 2, 3
""")

# A built-in that runs SQL text (or changes the session's role or settings) has no pg_depend row naming what it
# runs, so the walk above cannot see through it. No expression on either table may call one: checked on the
# deparsed definitions of every constraint, default or generated column, index and trigger (WHEN clause included).
SQL_RUNNING_BUILTINS = (
    "query_to_xml", "query_to_xmlschema", "query_to_xml_and_xmlschema", "table_to_xml", "table_to_xmlschema",
    "table_to_xml_and_xmlschema", "cursor_to_xml", "cursor_to_xmlschema", "schema_to_xml", "schema_to_xmlschema",
    "schema_to_xml_and_xmlschema", "database_to_xml", "database_to_xmlschema", "database_to_xml_and_xmlschema",
    "ts_stat", "ts_rewrite", "set_config", "dblink", "dblink_exec", "dblink_open", "dblink_send_query",
    "xpath_table", "crosstab", "connectby",
)
SQL_RUNNING_EXPRESSIONS_SQL = text("""
SELECT c.relname::text AS table_name, d.kind, d.definition
FROM (
    SELECT k.conrelid AS relid, 'constraint' AS kind, pg_get_constraintdef(k.oid) AS definition
    FROM pg_constraint k
    UNION ALL SELECT a.adrelid, 'default', pg_get_expr(a.adbin, a.adrelid) FROM pg_attrdef a
    UNION ALL SELECT i.indrelid, 'index', pg_get_indexdef(i.indexrelid) FROM pg_index i
    UNION ALL SELECT t.tgrelid, 'trigger', pg_get_triggerdef(t.oid) FROM pg_trigger t
) d
JOIN pg_class c ON c.oid = d.relid
WHERE d.relid IN (to_regclass('feature_registry'), to_regclass('feature_eligibility_changes'))
  AND d.definition ~* ('\\m(' || array_to_string(CAST(:names AS text[]), '|') || ')\\M')
ORDER BY 1, 2, 3
""")

# A write takes this before its authority check and holds it to the commit: it conflicts with every DDL that could
# add a constraint, default, index, trigger, rule or policy to either table (CREATE INDEX takes SHARE; CREATE
# TRIGGER takes SHARE ROW EXCLUSIVE; the others take ACCESS EXCLUSIVE), so what the check read is what the write
# runs under. The operator holds UPDATE on feature_registry and owns the log, which LOCK TABLE needs for this mode.
AUTHORITY_LOCK_SQL = text("LOCK TABLE feature_registry, feature_eligibility_changes IN SHARE ROW EXCLUSIVE MODE")

OWNERSHIP_FIX_SQL = (
    "-- as a superuser on this database, once; grid_eligibility_owner is an example name (grid must not be a member)",
    "CREATE ROLE grid_eligibility_owner NOLOGIN;",
    "ALTER TABLE feature_eligibility_changes OWNER TO grid_eligibility_owner;  -- its id sequence moves with it",
    "ALTER FUNCTION feature_eligibility_changes_append_only() OWNER TO grid_eligibility_owner;",
    "REVOKE ALL ON feature_eligibility_changes FROM grid;",
    "REVOKE ALL ON SEQUENCE feature_eligibility_changes_id_seq FROM grid;",
    "GRANT SELECT ON feature_eligibility_changes TO grid;",
    "GRANT SELECT, UPDATE ON feature_registry TO grid_eligibility_owner;",
    "GRANT grid_eligibility_owner TO <an operator login role that is not grid>;",
)


def check_authority(conn: Connection, app_role: Optional[str] = None) -> dict[str, Any]:
    app_role = app_role or APP_ROLE
    row = conn.execute(AUTHORITY_SQL, {"app": app_role}).mappings().one_or_none()
    if row is None:
        return {"change_log_exists": False, "ok": False,
                "refusals": ["feature_eligibility_changes does not exist (run alembic upgrade head first)"]}
    report: dict[str, Any] = {"change_log_exists": True, **dict(row), "app_role": app_role}
    refusals: list[str] = []
    if not row["connected_is_authority"]:
        refusals.append(f"connected as {row['connected_role']}, which neither owns feature_eligibility_changes "
                        f"(owner {row['owner']}) nor is a member of its owner")
    # Rows a plain read or UPDATE reaches through a child table, or a log that is a view, foreign, partitioned or
    # unlogged table, are not the log this tool trusts; neither is an id whose sequence is missing or another one.
    if row["irregular_tables"]:
        refusals.append("feature_registry and feature_eligibility_changes must be ordinary permanent tables outside "
                        f"any inheritance tree: {', '.join(row['irregular_tables'])} is not")
    # Neither table needs a rule, a policy or row-level security, and either can reach other relations (a view, a
    # table with its own triggers) that the dependency walk below does not follow: refused outright.
    if row["tables_with_rules_or_policies"]:
        refusals.append("feature_registry and feature_eligibility_changes may have no rule, policy or row-level "
                        f"security: {', '.join(row['tables_with_rules_or_policies'])} has one")
    # A foreign key on model_eligible (or on the log) would carry the write into another table's triggers.
    if row["reaching_foreign_keys"]:
        refusals.append("no foreign key may reference feature_registry.model_eligible or the change log: "
                        + ", ".join(row["reaching_foreign_keys"]))
    if row["log_sequence"] is None:
        refusals.append("feature_eligibility_changes.id has no owned sequence, so its privileges cannot be verified")
    if row["id_default_foreign_sequences"]:
        refusals.append("feature_eligibility_changes.id's default uses a sequence other than its own: "
                        + ", ".join(row["id_default_foreign_sequences"]))
    if not row["connected_can_update_registry"]:
        refusals.append(f"{row['connected_role']} cannot UPDATE feature_registry")
    separation_broken = False
    if not row["app_exists"]:
        refusals.append(f"the application role {app_role} does not exist, so its privileges cannot be verified")
    else:
        app = conn.execute(APP_PRIVILEGES_SQL, {"app": app_role}).mappings().one()
        triggers = [dict(t) for t in conn.execute(APP_CONTROLLED_TRIGGERS_SQL, {"app": app_role}).mappings()]
        sql_running = [dict(r) for r in conn.execute(SQL_RUNNING_EXPRESSIONS_SQL,
                                                     {"names": list(SQL_RUNNING_BUILTINS)}).mappings()]
        report["sql_running_expressions"] = sql_running
        if sql_running:
            separation_broken = True
            refusals.append(f"{len(sql_running)} expression(s) on feature_registry or feature_eligibility_changes call "
                            "a built-in that runs SQL text or changes session settings: "
                            + ", ".join(f"{r['table_name']} {r['kind']}" for r in sql_running))
        dependencies = [dict(d) for d in conn.execute(APP_CONTROLLED_DEPENDENCIES_SQL, {"app": app_role}).mappings()]
        report.update(app_is_authority=app["app_is_authority"],
                      app_write_privileges=list(app["app_write_privileges"] or []),
                      app_controlled_triggers=triggers, app_controlled_dependencies=dependencies)
        if app["app_is_authority"]:
            separation_broken = True
            refusals.append(f"the application role {app_role} owns feature_eligibility_changes or is a member of "
                            f"its owner {row['owner']} (or is a superuser), so it could write a pre-image")
        report["app_role_admin_via"] = list(app["app_role_admin_via"] or [])
        if app["app_role_admin_via"]:
            separation_broken = True
            refusals.append(f"the application role {app_role} can administer roles (CREATEROLE or superuser, through "
                            f"{', '.join(app['app_role_admin_via'])}), so it could grant itself the log's owner")
        report["app_executable_definer_functions"] = list(app["app_executable_definer_functions"] or [])
        if app["app_executable_definer_functions"]:
            separation_broken = True
            refusals.append("a SECURITY DEFINER function exists whose owner can write feature_eligibility_changes, a "
                            f"view over it or its sequence (a trigger would run it without EXECUTE): {', '.join(app['app_executable_definer_functions'])}")
        report["app_writable_views"] = list(app["app_writable_views"] or [])
        if app["app_writable_views"]:
            separation_broken = True
            refusals.append(f"the application role {app_role} can write through a view or rule over "
                            f"feature_eligibility_changes: {', '.join(app['app_writable_views'])}")
        if app["app_write_privileges"]:
            separation_broken = True
            refusals.append(f"the application role {app_role} holds {', '.join(app['app_write_privileges'])} "
                            "on feature_eligibility_changes or its sequence")
        if triggers:
            separation_broken = True
            refusals.append(f"{len(triggers)} trigger(s) on feature_registry or feature_eligibility_changes run a "
                            f"function {app_role} controls: "
                            + ", ".join(f"{t['table_name']}.{t['trigger_name']}" for t in triggers))
        if dependencies:
            separation_broken = True
            refusals.append(f"{len(dependencies)} column type(s), constraint(s), default(s), index(es), trigger(s), "
                            "rule(s) or policy(ies) on feature_registry or feature_eligibility_changes use a function, "
                            f"operator, operator class or family, or type {app_role} controls: "
                            + ", ".join(f"{d['table_name']} {d['kind']} {d['function_name']}" for d in dependencies))
    if separation_broken:
        report["ownership_fix_sql"] = list(OWNERSHIP_FIX_SQL)
    report["ok"] = not refusals
    report["refusals"] = refusals
    return report


# ── apply ────────────────────────────────────────────────────────────────────────────────────────────────────

TIMEOUTS_SQL = text("SELECT set_config('lock_timeout', :lock, true), set_config('statement_timeout', :stmt, true)")

# ── database backend identity (#1383) ───────────────────────────────────────────────────────────────────────
# A redacted DSN names a target, not a backend: after a DNS change or a failover the same URL reaches another
# server. So the write reads the identity of the backend it is actually connected to, on its own connection, and
# it must equal what the approved dry run read. system_identifier names the cluster (a streaming standby shares
# it), so the timeline, the postmaster's start time and the server address tell a promoted standby or a
# restarted server apart. pg_control_system() and pg_control_checkpoint() need no superuser (PG 15).
#
# A server and database are not a target either (Codex 6047746132): the script names feature_registry and
# feature_eligibility_changes unqualified, so the session's search_path picks the schema, and two schemas of one
# database can hold the same rows. So the identity also names the search_path and, for each of the two relations,
# the schema and oid it resolves to (RELATIONS_SQL). A write must find all of it as its dry run did; it then pins
# its own transaction's search_path to exactly the approved schemas (PIN_SEARCH_PATH_SQL), so a relation created
# later in another schema cannot be resolved instead, and it reads the relations again right before the commit.
BACKEND_SQL = text("""
SELECT (SELECT system_identifier FROM pg_control_system())::text AS system_identifier,
       (SELECT timeline_id FROM pg_control_checkpoint())::bigint AS timeline_id,
       current_database()::text AS database_name,
       (SELECT oid FROM pg_database WHERE datname = current_database())::bigint AS database_oid,
       to_char(pg_postmaster_start_time() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
           AS postmaster_started_at,
       host(inet_server_addr()) AS server_addr,
       inet_server_port() AS server_port,
       pg_is_in_recovery() AS in_recovery,
       current_setting('server_version_num') AS server_version_num,
       current_setting('search_path') AS search_path
""")
RELATIONS_SQL = text("""
SELECT v.relation, n.nspname::text AS schema_name, c.oid::bigint AS relation_oid
FROM (VALUES ('feature_eligibility_changes'), ('feature_registry')) AS v(relation)
LEFT JOIN pg_class c ON c.oid = to_regclass(v.relation)
LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
ORDER BY v.relation
""")
# Transaction-local; PostgreSQL quotes each schema name (quote_ident), so a name is never SQL.
PIN_SEARCH_PATH_SQL = text("""
SELECT set_config('search_path',
                  (SELECT string_agg(quote_ident(s), ', ' ORDER BY s) FROM unnest(CAST(:schemas AS text[])) AS s),
                  true)
""")
CHANGE_SET_USED_SQL = text("SELECT 1 FROM feature_eligibility_changes WHERE change_set = CAST(:change_set AS uuid) "
                           "LIMIT 1")


def relation_identity(conn: Connection) -> dict[str, Any]:
    """The schema and oid each relation the script names resolves to now (None for both when it does not)."""
    return {r["relation"]: {"schema": r["schema_name"], "oid": r["relation_oid"]}
            for r in conn.execute(RELATIONS_SQL).mappings()}


def backend_identity(conn: Connection) -> dict[str, Any]:
    return {**dict(conn.execute(BACKEND_SQL).mappings().one()), "relations": relation_identity(conn)}


def pin_relations(conn: Connection, approved: dict[str, Any]) -> list[str]:
    """Pin this transaction's search_path to the approved relations' schemas, then check that both relations
    resolve to the approved oids. Returns refusals."""
    relations = approved.get("relations")
    if not isinstance(relations, dict) or not relations or any(
            not isinstance(r, dict) or r.get("schema") is None or r.get("oid") is None for r in relations.values()):
        return [f"the approved receipt names no schema and oid for every relation ({relations!r}); nothing was written"]
    conn.execute(PIN_SEARCH_PATH_SQL, {"schemas": sorted({r["schema"] for r in relations.values()})})
    return relations_drift(conn, relations, "after pinning the search_path")


def relations_drift(conn: Connection, approved: dict[str, Any], when: str) -> list[str]:
    drift = divergences(approved, relation_identity(conn), "relations")
    if not drift:
        return []
    return [f"{when}, the relations this write would change are not the approved ones; nothing was written", *drift]


@dataclass(frozen=True)
class Approval:
    """What the owner approved, checked inside the write transaction (#1383): the rows, the backend the dry run
    read them on (with its search_path and the schema and oid of both relations), and the change set the write
    records (so one receipt writes once)."""

    changes: tuple[dict[str, Any], ...]
    backend: dict[str, Any]
    change_set: uuid.UUID

    @classmethod
    def from_receipt(cls, receipt: dict[str, Any]) -> Approval:
        return cls(changes=tuple(receipt["planned_changes"]), backend=dict(receipt["backend"]),
                   change_set=uuid.UUID(str(receipt["change_set"])))


@dataclass(frozen=True)
class WriteBoundary:
    """What a write holds and re-checks at its write (#1383). ``hold`` is entered before the flags change and
    released only after the commit; ``recheck`` runs after the change and before the commit and returns refusals.
    An apply's boundary holds its deploy locks and re-checks the deployed code and the receipt's age (``write_boundary``);
    a rollback's holds nothing and re-checks only its receipt's age (``rollback_boundary``)."""

    hold: Callable[[], AbstractContextManager[Any]]
    recheck: Callable[[], list[str]]
    locks: tuple[str, ...] = field(default=())


@contextmanager
def hold_deploy_locks(paths: Sequence[str], lock: Callable[[Path], AbstractContextManager[Any]]) -> Iterator[None]:
    """Hold every deploy lock in ``paths`` (sorted, never waiting). A busy or missing lock refuses."""
    with ExitStack() as stack:
        for path in sorted(paths):
            try:
                stack.enter_context(lock(Path(path)))
            except BlockingIOError:
                raise Refused([f"a deploy holds {path}; nothing was written; retry when it finishes"]) from None
            except OSError as exc:
                raise Refused([f"cannot take the deploy lock {path}: {exc.strerror or exc}; nothing was "
                               "written"]) from None
        yield

# ── bounded waits and blockers ──────────────────────────────────────────────────────────────────────────────
# Every run sets lock_timeout and statement_timeout for its own transaction (TIMEOUTS_SQL), so no wait is
# unbounded. Before a write takes any lock, BLOCKERS_SQL lists every other session that holds or waits for a
# lock stronger than AccessShareLock on feature_registry or the change log, or that holds this script's advisory
# lock. A write refuses while any exists ("retry when they finish") rather than queueing behind it. Plain reads
# (AccessShareLock) never block an apply. A lock wait that still runs out (a blocker that arrived after the
# preflight) becomes a refusal with the blockers at that moment, never a traceback.
LOCK_TIMEOUT_DEFAULT_S, STATEMENT_TIMEOUT_DEFAULT_S = 5, 60
BLOCKERS_SQL = text("""
SELECT l.pid, a.usename, a.application_name, a.state, l.locktype, l.mode, l.granted,
       coalesce(c.relname, '') AS relation,
       extract(epoch FROM (clock_timestamp() - a.xact_start))::int AS xact_seconds
FROM pg_locks l
LEFT JOIN pg_stat_activity a ON a.pid = l.pid
LEFT JOIN pg_class c ON c.oid = l.relation
WHERE l.pid <> pg_backend_pid()
  AND (
        (l.locktype = 'relation'
         AND l.relation IN (to_regclass('feature_registry'), to_regclass('feature_eligibility_changes'))
         AND l.mode <> 'AccessShareLock')
     OR (l.locktype = 'advisory' AND l.objsubid = 1
         AND ((l.classid::bigint << 32) | l.objid::bigint) = :key)
      )
ORDER BY l.pid, l.mode
""")
LOCK_WAIT_SQLSTATES = {"55P03": "lock_timeout", "57014": "statement_timeout"}


# The outcome check (#1301): whatever code an UPDATE of feature_registry ran in this session (a built-in that runs
# SQL text has no pg_depend row to find), the write commits only if the log gained exactly this run's rows, every
# earlier row is byte-for-byte what it was, the log's triggers and their function are unchanged, and the
# authority check still passes. Read under the locks the write holds, so nothing else can change them meanwhile.
LOG_STATE_SQL = text("""
SELECT (SELECT count(*) FROM ONLY feature_eligibility_changes
        WHERE CAST(:upto AS bigint) IS NULL OR id <= CAST(:upto AS bigint)) AS row_count,
       (SELECT coalesce(max(id), 0) FROM ONLY feature_eligibility_changes
        WHERE CAST(:upto AS bigint) IS NULL OR id <= CAST(:upto AS bigint)) AS max_id,
       (SELECT md5(coalesce(string_agg(t::text, E'\\n' ORDER BY t.id), '')) FROM ONLY feature_eligibility_changes t
        WHERE CAST(:upto AS bigint) IS NULL OR t.id <= CAST(:upto AS bigint)) AS rows_digest,
       (SELECT md5(coalesce(string_agg(t.tgname::text || ':' || t.tgenabled::text || ':' || t.tgfoid::text || ':'
                                       || md5(p.prosrc) || ':' || pg_get_triggerdef(t.oid), E'\\n'
                                       ORDER BY t.tgname), ''))
        FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid
        WHERE t.tgrelid = to_regclass('feature_eligibility_changes')) AS triggers_digest,
       (SELECT md5(concat_ws(E'\\n',
            (SELECT string_agg(concat_ws(':', p.oid, p.proname, p.proowner, p.prosecdef, p.prosrc,
                                         array_to_string(p.proconfig, ','), array_to_string(p.proacl, ',')),
                               E'\\n' ORDER BY p.oid)
             FROM pg_proc p WHERE pg_has_role(current_user, p.proowner, 'MEMBER')),
            (SELECT string_agg(concat_ws(':', x.oid, x.relname, x.relkind, x.relowner, array_to_string(x.relacl, ','),
                                         x.relhasrules, x.relhastriggers, array_to_string(x.reloptions, ',')), E'\\n' ORDER BY x.oid)
             FROM pg_class x WHERE pg_has_role(current_user, x.relowner, 'MEMBER')),
            (SELECT string_agg(concat_ws(':', d.oid, d.defaclrole, d.defaclnamespace, d.defaclobjtype,
                                         array_to_string(d.defaclacl, ',')), E'\\n' ORDER BY d.oid)
             FROM pg_default_acl d),
            (SELECT string_agg(concat_ws(':', m.roleid, m.member, m.admin_option), E'\\n'
                               ORDER BY m.roleid, m.member) FROM pg_auth_members m),
            (SELECT string_agg(concat_ws(':', r.oid, r.rolsuper, r.rolcreaterole, r.rolcanlogin, r.rolinherit,
                                         r.rolbypassrls), E'\\n' ORDER BY r.oid) FROM pg_roles r),
            (SELECT string_agg(concat_ws(':', x.oid, x.relowner, array_to_string(x.relacl, ','),
                                         x.relrowsecurity, x.relkind), E'\\n' ORDER BY x.oid)
             FROM pg_class x WHERE x.oid IN (to_regclass('feature_registry'),
                                             to_regclass('feature_eligibility_changes'),
                                             to_regclass(pg_get_serial_sequence('feature_eligibility_changes', 'id')))),
            (SELECT string_agg(concat_ws(':', a.attrelid, a.attnum, array_to_string(a.attacl, ',')), E'\\n'
                               ORDER BY a.attrelid, a.attnum)
             FROM pg_attribute a JOIN pg_class x ON x.oid = a.attrelid
             WHERE a.attrelid IN (to_regclass('feature_registry'), to_regclass('feature_eligibility_changes'))
                OR pg_has_role(current_user, x.relowner, 'MEMBER')),
            (SELECT string_agg(concat_ws(':', w.oid, pg_get_ruledef(w.oid)), E'\\n' ORDER BY w.oid)
             FROM pg_rewrite w JOIN pg_class x ON x.oid = w.ev_class
             WHERE pg_has_role(current_user, x.relowner, 'MEMBER')),
            (SELECT string_agg(concat_ws(':', t.oid, t.tgenabled, pg_get_triggerdef(t.oid)), E'\\n' ORDER BY t.oid)
             FROM pg_trigger t JOIN pg_class x ON x.oid = t.tgrelid
             WHERE pg_has_role(current_user, x.relowner, 'MEMBER'))))
       ) AS authority_digest
""")
LOG_NEW_ROWS_SQL = text("""
SELECT count(*) AS added,
       count(*) FILTER (WHERE change_set = CAST(:change_set AS uuid)) AS ours,
       count(*) FILTER (WHERE change_set = CAST(:change_set AS uuid) AND action = CAST(:action AS text)
                          AND rolls_back IS NOT DISTINCT FROM CAST(:rolls_back AS uuid)
                          AND (CAST(:plan AS text) IS NULL OR plan = CAST(:plan AS text))) AS ours_as_written
FROM ONLY feature_eligibility_changes WHERE id > :upto
""")


def log_state(conn: Connection, upto: Optional[int] = None) -> dict[str, Any]:
    return dict(conn.execute(LOG_STATE_SQL, {"upto": upto}).mappings().one())


def log_tampering(conn: Connection, before: dict[str, Any], change_set: uuid.UUID,
                  written: Sequence[dict[str, Any]], app_role: Optional[str],
                  approved_backend: dict[str, Any], *, action: str, rolls_back: Optional[uuid.UUID] = None,
                  plan: Optional[str] = None) -> list[str]:
    """Refusals when the log or the authority moved in ways this run's write does not explain. Runs last before
    the commit: deferred triggers fire first, and the search_path and both relations are pinned again, since
    code run during the write could have changed either."""
    conn.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
    pinned = pin_relations(conn, approved_backend)
    if pinned:
        return ["code that ran during the write moved the relations; nothing was written", *pinned]
    problems: list[str] = []
    after = log_state(conn, before["max_id"])
    if (after["row_count"], after["max_id"], after["rows_digest"]) != (
            before["row_count"], before["max_id"], before["rows_digest"]):
        problems.append("rows recorded before this write changed during it")
    if after["triggers_digest"] != before["triggers_digest"]:
        problems.append("the change log's triggers or their function changed during the write")
    if after["authority_digest"] != before["authority_digest"]:
        problems.append("a function, relation, role, membership, grant or default privilege that bears on the log changed during the write")
    new = conn.execute(LOG_NEW_ROWS_SQL, {
        "upto": before["max_id"], "change_set": str(change_set), "action": action,
        "rolls_back": None if rolls_back is None else str(rolls_back), "plan": plan}).mappings().one()
    if new["added"] != len(written) or new["ours"] != len(written) or new["ours_as_written"] != len(written):
        problems.append(f"the change log gained {new['added']} row(s), {new['ours']} of them this change set's; "
                        f"this write recorded {len(written)}")
    elif _rows(conn.execute(SET_ROWS_SQL, {"change_set": str(change_set)})) != list(written):
        problems.append("this change set's recorded rows differ from the rows the write returned")
    authority = check_authority(conn, app_role)
    if not authority["ok"]:
        problems.extend(f"after the write: {r}" for r in authority["refusals"])
    if problems:
        return ["code that ran during the write touched the change log or its authority; nothing was written",
                *problems]
    return []


def find_blockers(conn: Connection) -> list[dict[str, Any]]:
    """Other sessions that would make a write wait, or that a write would queue behind."""
    return [dict(r) for r in conn.execute(BLOCKERS_SQL, {"key": ADVISORY_LOCK_KEY}).mappings()]
LOCK_SQL = text("SELECT pg_advisory_xact_lock(:key)")

PLANNED_SQL = text("""
SELECT id AS feature_id, name, model_eligible AS old_eligible, (name = ANY(:enable)) AS new_eligible
FROM feature_registry
WHERE deprecated_at IS NULL
  AND ((name = ANY(:enable) AND model_eligible IS DISTINCT FROM TRUE)
    OR (((CAST(:prefix AS text) IS NOT NULL AND name LIKE CAST(:prefix AS text)) OR name = ANY(:disable))
        AND model_eligible IS DISTINCT FROM FALSE))
ORDER BY id
""")

# One statement: lock the rows, record their pre-image under the new change set, flip them.
APPLY_SQL = text("""
WITH targets AS (
    SELECT id, name, model_eligible AS old_eligible, (name = ANY(:enable)) AS new_eligible
    FROM feature_registry
    WHERE deprecated_at IS NULL
      AND ((name = ANY(:enable) AND model_eligible IS DISTINCT FROM TRUE)
        OR (((CAST(:prefix AS text) IS NOT NULL AND name LIKE CAST(:prefix AS text)) OR name = ANY(:disable))
            AND model_eligible IS DISTINCT FROM FALSE))
    FOR UPDATE
), recorded AS (
    INSERT INTO feature_eligibility_changes
        (change_set, action, feature_id, name, old_eligible, new_eligible, plan)
    SELECT CAST(:change_set AS uuid), 'apply', id, name, old_eligible, new_eligible, :plan FROM targets
)
UPDATE feature_registry f SET model_eligible = t.new_eligible
FROM targets t WHERE f.id = t.id
RETURNING f.id AS feature_id, f.name, t.old_eligible, t.new_eligible
""")

SET_ROWS_SQL = text("""
SELECT feature_id, name, old_eligible, new_eligible, action, rolls_back::text AS rolls_back, plan, id
FROM feature_eligibility_changes
WHERE change_set = CAST(:change_set AS uuid)
ORDER BY feature_id
""")


def _rows(result) -> list[dict[str, Any]]:
    return sorted(({k: r[k] for k in ("feature_id", "name", "old_eligible", "new_eligible")}
                   for r in result.mappings()), key=lambda r: r["feature_id"])


def planned_changes(conn: Connection, plan: Plan = PLAN) -> list[dict[str, Any]]:
    return _rows(conn.execute(PLANNED_SQL, _plan_params(plan)))


def _plan_params(plan: Plan) -> dict[str, Any]:
    if plan.disable_prefix is not None and not plan.disable_prefix:
        raise ValueError(f"plan {plan.name}: an empty disable_prefix would match every feature; use None")
    prefix = None if plan.disable_prefix is None else plan.disable_prefix + "%"
    return {"enable": list(plan.enable), "disable": list(plan.disable), "prefix": prefix}


def apply_plan(conn: Connection, change_set: uuid.UUID, plan: Plan = PLAN) -> list[dict[str, Any]]:
    changed = _rows(conn.execute(APPLY_SQL, {**_plan_params(plan), "change_set": str(change_set), "plan": plan.name}))
    recorded = _rows(conn.execute(SET_ROWS_SQL, {"change_set": str(change_set)}))
    if recorded != changed:
        raise RuntimeError(f"change set {change_set}: recorded rows {recorded} differ from changed rows {changed}")
    return changed


# ── rollback ─────────────────────────────────────────────────────────────────────────────────────────────────

ROLLED_BACK_BY_SQL = text("""
SELECT DISTINCT change_set::text FROM feature_eligibility_changes WHERE rolls_back = CAST(:change_set AS uuid)
""")

CURRENT_SQL = text("SELECT id, name, model_eligible FROM feature_registry WHERE id = ANY(:ids)")
CURRENT_FOR_UPDATE_SQL = text("SELECT id, name, model_eligible FROM feature_registry WHERE id = ANY(:ids) FOR UPDATE")

# A later change set that changed the same feature and has not itself been rolled back.
LATER_LIVE_SQL = text("""
SELECT c.feature_id, c.change_set::text AS change_set
FROM feature_eligibility_changes c
WHERE c.feature_id = ANY(:ids)
  AND c.action = 'apply'
  AND c.change_set <> CAST(:change_set AS uuid)
  AND c.id > (SELECT max(id) FROM feature_eligibility_changes WHERE change_set = CAST(:change_set AS uuid))
  AND NOT EXISTS (SELECT 1 FROM feature_eligibility_changes r WHERE r.rolls_back = c.change_set)
ORDER BY c.id
""")

ROLLBACK_SQL = text("""
WITH original AS (
    SELECT feature_id, name, old_eligible, new_eligible, plan
    FROM feature_eligibility_changes
    WHERE change_set = CAST(:target AS uuid) AND action = 'apply'
), targets AS (
    SELECT f.id, f.name, f.model_eligible AS current_eligible, o.old_eligible AS restore_to, o.plan
    FROM feature_registry f
    JOIN original o ON o.feature_id = f.id AND o.name = f.name
    WHERE f.model_eligible IS NOT DISTINCT FROM o.new_eligible
    FOR UPDATE OF f
), recorded AS (
    INSERT INTO feature_eligibility_changes
        (change_set, action, rolls_back, feature_id, name, old_eligible, new_eligible, plan)
    SELECT CAST(:change_set AS uuid), 'rollback', CAST(:target AS uuid), id, name, current_eligible, restore_to, plan
    FROM targets
)
UPDATE feature_registry f SET model_eligible = t.restore_to
FROM targets t WHERE f.id = t.id
RETURNING f.id AS feature_id, f.name, t.current_eligible AS old_eligible, t.restore_to AS new_eligible
""")


def plan_rollback(conn: Connection, target: uuid.UUID, *, lock: bool) -> list[dict[str, Any]]:
    """Rows a rollback of ``target`` would restore (as old -> new). Raises Refused on any divergence."""
    rows = conn.execute(SET_ROWS_SQL, {"change_set": str(target)}).mappings().all()
    if not rows:
        raise Refused([f"no change set {target} is recorded"])
    if any(r["action"] != "apply" for r in rows):
        raise Refused([f"{target} is a rollback (of {rows[0]['rolls_back']}); run --apply again instead"])
    rolled_back_by = conn.execute(ROLLED_BACK_BY_SQL, {"change_set": str(target)}).scalars().all()
    if rolled_back_by:
        raise Refused([f"{target} was already rolled back by {', '.join(rolled_back_by)}"])
    ids = [r["feature_id"] for r in rows]
    current = {r.id: r for r in conn.execute(CURRENT_FOR_UPDATE_SQL if lock else CURRENT_SQL, {"ids": ids})}
    later: dict[int, list[str]] = {}
    for r in conn.execute(LATER_LIVE_SQL, {"ids": ids, "change_set": str(target)}):
        later.setdefault(r.feature_id, []).append(r.change_set)
    divergent = []
    for r in rows:
        now = current.get(r["feature_id"])
        reasons = []
        if now is None:
            reasons.append("the feature id no longer exists")
        else:
            if now.name != r["name"]:
                reasons.append(f"its name is now {now.name!r}")
            if now.model_eligible != r["new_eligible"]:
                reasons.append(f"its flag is {now.model_eligible}, not the {r['new_eligible']} this set left")
        if r["feature_id"] in later:
            reasons.append(f"later change set(s) {', '.join(later[r['feature_id']])} changed it and are still in "
                           "effect (roll those back first)")
        if reasons:
            divergent.append({"feature_id": r["feature_id"], "recorded_name": r["name"],
                              "recorded_new_eligible": r["new_eligible"],
                              "current_name": None if now is None else now.name,
                              "current_eligible": None if now is None else now.model_eligible,
                              "reasons": reasons})
    if divergent:
        raise Refused([f"{len(divergent)} of {len(rows)} row(s) of change set {target} diverged; nothing restored"],
                      divergent=divergent)
    return [{"feature_id": r["feature_id"], "name": r["name"], "old_eligible": r["new_eligible"],
             "new_eligible": r["old_eligible"]} for r in rows]


def apply_rollback(conn: Connection, target: uuid.UUID, change_set: uuid.UUID,
                   approved: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    expected = plan_rollback(conn, target, lock=True)
    drift = divergences(_by_feature(approved), _by_feature(expected), "planned_changes")
    if drift:
        raise Refused(["the rows the rollback would restore differ from the approved receipt's; nothing was "
                       "written (run a new rollback dry run)", *drift])
    restored = _rows(conn.execute(ROLLBACK_SQL, {"target": str(target), "change_set": str(change_set)}))
    recorded = _rows(conn.execute(SET_ROWS_SQL, {"change_set": str(change_set)}))
    if not (restored == recorded == expected):
        raise RuntimeError(f"rollback of {target}: restored {restored}, recorded {recorded}, expected {expected}")
    return restored


# ── run ──────────────────────────────────────────────────────────────────────────────────────────────────────


def run(engine: Engine, *, write: bool, rollback_of: Optional[uuid.UUID] = None,
        prerequisites: Optional[dict[str, Any]] = None, app_role: Optional[str] = None, plan: Plan = PLAN,
        lock_timeout: str = f"{LOCK_TIMEOUT_DEFAULT_S}s",
        statement_timeout: str = f"{STATEMENT_TIMEOUT_DEFAULT_S}s",
        approval: Optional[Approval] = None, boundary: Optional[WriteBoundary] = None) -> dict[str, Any]:
    """One dry run, apply or rollback in one transaction.

    ``prerequisites`` is ``deployed_prerequisites()``. Every write needs ``approval``, from the receipt the owner
    approved (``main`` verifies it first): inside the write transaction the backend must be the one its dry run
    read (its search_path and both relations included), the transaction's search_path is then pinned to the
    approved schemas, its change set must be unused, and the rows the write locks and changes must be exactly its
    rows. Every write also needs ``boundary``, re-checked right before the commit with the relations: for an apply,
    the deploy locks it holds from before the change until after the commit and the evidence and age re-check; for
    a rollback, the age re-check alone.
    """
    mode = ("rollback" if rollback_of else "apply") + ("" if write else "_dry_run")
    report: dict[str, Any] = {"mode": mode, "plan": plan.name, "writes_to_database": False, "refusals": []}
    if rollback_of is None:
        if prerequisites is None:
            raise ValueError("an apply needs the prerequisite gate's result")
        report["prerequisites"] = prerequisites
        if write and not prerequisites["ok"]:
            report.update(status="refused", refusals=list(prerequisites["refusals"]))
            return report  # refused before any connection is opened
        if write and boundary is None:
            raise ValueError("an apply needs its write boundary (deploy locks and the evidence re-check)")
    else:
        report["rollback_of"] = str(rollback_of)
        if write and boundary is None:
            raise ValueError("a rollback needs its write boundary (the receipt's age re-check)")
    if write and approval is None:
        raise ValueError("a write needs the approved receipt's approval")
    would_refuse = [] if rollback_of is not None else list(prerequisites["refusals"])
    try:
        # Exit order: the transaction commits, the connection closes, then the deploy locks are released.
        with ExitStack() as held, engine.connect() as conn, conn.begin():
            if not write:
                conn.execute(text("SET TRANSACTION READ ONLY"))
            conn.execute(TIMEOUTS_SQL, {"lock": lock_timeout, "stmt": statement_timeout})
            backend = backend_identity(conn)
            report["backend"] = backend
            blockers = find_blockers(conn)
            report["blockers"] = blockers
            if blockers:
                reason = (f"{len({b['pid'] for b in blockers})} other session(s) hold or wait for locks on "
                          "feature_registry or the change log (or this script's advisory lock); retry when they finish")
                if write:
                    raise Refused([reason])
                would_refuse.append(reason)
            if write:
                conn.execute(LOCK_SQL, {"key": ADVISORY_LOCK_KEY})
                # The approved backend and relations come first, so the check, the lock and the write all name
                # the same two relations.
                assert approval is not None  # nosec B101 - checked above
                if backend.get("in_recovery"):
                    raise Refused(["the database is in recovery (a standby); nothing was written"])
                drift = divergences(approval.backend, backend, "backend")
                if drift:
                    raise Refused(["the database backend is not the one the approved receipt was made on; nothing "
                                   "was written (run a new dry run)", *drift])
                pinned = pin_relations(conn, approval.backend)
                if pinned:
                    raise Refused(pinned)
                # A first look decides whether this role may lock both tables; the check that counts runs below,
                # under the lock, which is held to the commit so the state checked is the state written under.
                if check_authority(conn, app_role)["ok"]:
                    conn.execute(AUTHORITY_LOCK_SQL)
                    moved = relations_drift(conn, approval.backend["relations"], "after locking both tables")
                    if moved:
                        raise Refused(moved)
            authority = check_authority(conn, app_role)
            report["authority"] = authority
            if write and not authority["ok"]:
                raise Refused(authority["refusals"])
            would_refuse += authority["refusals"]
            if not authority["change_log_exists"]:
                raise Refused(authority["refusals"])
            if write:
                assert approval is not None  # nosec B101 - checked above
                if conn.execute(CHANGE_SET_USED_SQL, {"change_set": str(approval.change_set)}).first():
                    raise Refused([f"change set {approval.change_set} is already recorded: an approved receipt "
                                   "writes once (run a new dry run)"])
                report["change_set"] = str(approval.change_set)
            if rollback_of is None:
                if not write:
                    report.update(status="dry_run", changes=planned_changes(conn, plan))
                else:
                    assert approval is not None and boundary is not None  # nosec B101 - checked above
                    approved = _by_feature(approval.changes)
                    drift = divergences(approved, _by_feature(planned_changes(conn, plan)), "planned_changes")
                    if drift:
                        raise Refused(["the rows the plan would change differ from the approved receipt's; "
                                       "nothing was written (run a new dry run)", *drift])
                    held.enter_context(boundary.hold())
                    before = log_state(conn)
                    changes = apply_plan(conn, approval.change_set, plan)
                    tampered = log_tampering(conn, before, approval.change_set, changes, app_role,
                                             approval.backend, action="apply", plan=plan.name)
                    if tampered:
                        raise Refused(tampered)
                    drift = divergences(approved, _by_feature(changes), "planned_changes")
                    if drift:  # a row changed between the check and the locked update: roll the whole set back
                        raise Refused(["the rows changed while the apply ran; nothing was written", *drift])
                    late = boundary.recheck()
                    if late:
                        raise Refused(["the write-boundary re-check found the deployed code changed after the "
                                       "receipt was verified; nothing was written", *late])
                    moved = relations_drift(conn, approval.backend["relations"], "right before the commit")
                    if moved:
                        raise Refused(moved)
                    report["write_boundary"] = {"deploy_locks_held": list(boundary.locks), "rechecked": True}
                    if changes:
                        report.update(status="applied", changes=changes, writes_to_database=True)
                    else:
                        report.update(status="nothing_to_change", changes=[])
            else:
                if not write:
                    report.update(status="dry_run", changes=plan_rollback(conn, rollback_of, lock=False))
                else:
                    assert approval is not None and boundary is not None  # nosec B101 - checked above
                    held.enter_context(boundary.hold())
                    before = log_state(conn)
                    restored = apply_rollback(conn, rollback_of, approval.change_set, approval.changes)
                    tampered = log_tampering(conn, before, approval.change_set, restored, app_role,
                                             approval.backend, action="rollback", rolls_back=rollback_of)
                    if tampered:
                        raise Refused(tampered)
                    late = boundary.recheck()
                    if late:
                        raise Refused(["the rollback's re-check right before the commit refused it; nothing was "
                                       "written (run a new rollback dry run)", *late])
                    moved = relations_drift(conn, approval.backend["relations"], "right before the commit")
                    if moved:
                        raise Refused(moved)
                    report.update(status="rolled_back", changes=restored, writes_to_database=True,
                                  write_boundary={"deploy_locks_held": list(boundary.locks), "rechecked": True})
    except Refused as refused:
        report.update(status="refused", refusals=refused.reasons, **refused.details)
        report["writes_to_database"] = False
        report.pop("change_set", None)
        return report
    except DBAPIError as exc:
        which = LOCK_WAIT_SQLSTATES.get(getattr(getattr(exc, "orig", None), "pgcode", None))
        if which is None:
            raise
        limit = lock_timeout if which == "lock_timeout" else statement_timeout
        with engine.connect() as conn:
            blockers = find_blockers(conn)
        report.update(status="refused", writes_to_database=False, blockers=blockers,
                      refusals=[f"a lock wait exceeded {which} {limit}; the transaction was rolled back and "
                                "nothing was written; retry when the blocking sessions finish"])
        report.pop("change_set", None)
        return report
    if not write:
        report["would_refuse"] = would_refuse
    return report


def _bounded_seconds(low: int, high: int):
    def parse(raw: str) -> int:
        value = int(raw)
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(f"must be between {low} and {high} seconds")
        return value
    return parse


def _redacted(url: str) -> str:
    from sqlalchemy.engine import make_url

    return make_url(url).render_as_string(hide_password=True)


def _write_receipt(path: Path, body: bytes) -> None:
    """Save the receipt to a new file (never over an existing one)."""
    with open(path, "xb") as fh:
        fh.write(body)


def _boot_or_none(probes: Probes) -> Optional[str]:
    try:
        return probes.boot_id()
    except OSError:
        return None


def _refused_before_connecting(mode: str, refusals: list[str], database: str, approved: Optional[Path],
                               plan: Plan = PLAN, **extra: Any) -> int:
    report = {"mode": mode, "plan": plan.name, "status": "refused", "refusals": refusals,
              "writes_to_database": False, **extra,
              "approved_receipt": None if approved is None else str(approved), "database": database}
    print(json.dumps(report, indent=2, default=str))
    return 2


def write_boundary(receipt: dict[str, Any], code_roots: Sequence[Path], database: str,
                   probes: Probes, plan: Plan = PLAN) -> WriteBoundary:
    """The apply's write boundary for ``receipt``: hold its deploy locks, then collect the evidence again and
    compare it with the receipt (and its age) right before the commit."""
    locks = tuple(receipt.get("deploy_locks") or ())

    def recheck() -> list[str]:
        live = deployed_prerequisites(code_roots, probes=probes)
        return list(live["refusals"]) + evidence_drift(receipt, live, database, plan) + _age_refusals(
            receipt, probes.now())

    return WriteBoundary(hold=lambda: hold_deploy_locks(locks, probes.deploy_lock), recheck=recheck, locks=locks)


def rollback_boundary(receipt: dict[str, Any], probes: Probes) -> WriteBoundary:
    """A rollback's write boundary (Codex 6047746132): no deploy lock and no forward prerequisite, only the
    receipt's age, read again after the rollback holds its row locks and right before the commit. A receipt that
    expired while the connection or a lock was waited for writes nothing."""
    return WriteBoundary(hold=nullcontext, recheck=lambda: _age_refusals(receipt, probes.now()))


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true", help="write (default: dry run); with --rollback, roll back")
    ap.add_argument("--rollback", type=uuid.UUID, metavar="CHANGE_SET", help="roll back this change set")
    ap.add_argument("--plan", choices=sorted(PLANS), default=None,
                    help=f"which flags to change (default {PLAN.name}); the receipt names it")
    ap.add_argument("--code-root", type=Path, action="append", default=[],
                    help="another deployed code tree the prerequisite gate must also find (repeatable)")
    ap.add_argument("--receipt-out", type=Path, metavar="FILE",
                    help="dry run (of the plan or of --rollback): also save the receipt's canonical bytes to this "
                         "new file")
    ap.add_argument("--approved-receipt", type=Path, metavar="FILE", help="--apply: the receipt the owner approved")
    ap.add_argument("--approved-receipt-sha256", metavar="HEX", help="--apply: the sha256 the owner approved")
    ap.add_argument("--lock-timeout", type=_bounded_seconds(1, 60), default=LOCK_TIMEOUT_DEFAULT_S,
                    help=f"seconds any lock may be waited for (1-60, default {LOCK_TIMEOUT_DEFAULT_S})")
    ap.add_argument("--statement-timeout", type=_bounded_seconds(10, 600), default=STATEMENT_TIMEOUT_DEFAULT_S,
                    help=f"seconds any statement may run (10-600, default {STATEMENT_TIMEOUT_DEFAULT_S})")
    ap.add_argument("--db-url-env", default=DB_URL_ENV,
                    help=f"environment variable holding the database URL (default {DB_URL_ENV}); "
                         "unset falls back to config.settings.DB_URL")
    args = ap.parse_args(argv)
    if args.receipt_out and args.apply:
        ap.error("--receipt-out belongs to a dry run")
    if (args.approved_receipt or args.approved_receipt_sha256) and not args.apply:
        ap.error("--approved-receipt and --approved-receipt-sha256 belong to --apply")
    if args.rollback and args.code_root:
        ap.error("--code-root belongs to the plan: a rollback does not check the deployed code")
    if args.rollback and args.plan:
        ap.error("--plan belongs to an apply: a rollback restores the change set it names")
    plan = PLANS[args.plan] if args.plan else PLAN

    db_url = os.environ.get(args.db_url_env)
    if not db_url:
        from config import settings

        db_url = settings.DB_URL
    from sqlalchemy import create_engine

    database = _redacted(db_url)
    timeouts = {"lock_timeout": f"{args.lock_timeout}s", "statement_timeout": f"{args.statement_timeout}s"}
    probes = default_probes()
    if args.rollback:
        return _main_rollback(args, db_url, database, timeouts, probes, create_engine)

    gate = deployed_prerequisites(args.code_root, probes=probes)
    receipt = None
    if args.apply:
        receipt, receipt_refusals = verify_receipt(args.approved_receipt, args.approved_receipt_sha256, gate,
                                                   database, probes.now(), plan)
        refusals = list(gate["refusals"]) + receipt_refusals
        if refusals:  # refused before any connection is opened
            return _refused_before_connecting("apply", refusals, database, args.approved_receipt, plan,
                                              prerequisites=gate)
    engine = create_engine(db_url, pool_pre_ping=True)
    try:
        if receipt is not None:
            report = run(engine, write=True, prerequisites=gate, approval=Approval.from_receipt(receipt), plan=plan,
                         boundary=write_boundary(receipt, args.code_root, database, probes, plan), **timeouts)
        else:
            report = run(engine, write=False, prerequisites=gate, plan=plan, **timeouts)
    finally:
        engine.dispose()
    report["database"] = database
    if receipt is not None:
        report.update(approved_receipt=str(args.approved_receipt),
                      approved_receipt_sha256=args.approved_receipt_sha256.strip().lower())
    else:
        planned = report.get("changes") if report.get("status") == "dry_run" else None
        new_receipt = build_receipt(gate, planned, database, backend=report.get("backend"),
                                    change_set=str(uuid.uuid4()), plan=plan)
        _emit_receipt(report, new_receipt, args.receipt_out)
    print(json.dumps(report, indent=2, default=str))
    return 2 if report["status"] == "refused" else 0


def _emit_receipt(report: dict[str, Any], receipt: dict[str, Any], out: Optional[Path]) -> None:
    body = canonical(receipt)
    report.update(receipt=receipt, receipt_sha256=hashlib.sha256(body).hexdigest())
    if out:
        _write_receipt(out, body)
        report["receipt_file"] = str(out)


def _main_rollback(args: argparse.Namespace, db_url: str, database: str, timeouts: dict[str, str], probes: Probes,
                   create_engine: Callable[..., Engine]) -> int:
    """``--rollback``: a dry run prints the rollback receipt; ``--apply`` writes exactly an approved one (#1383).

    The deployed-code evidence and the prerequisite gate are never consulted: an emergency rollback restores the
    flags that were in place before, whatever is deployed. What binds it is the owner's approval of the exact
    rows, on the exact backend and relations, under the change set the receipt names, within 30 minutes (checked
    before connecting and again right before the commit), on this host."""
    host, host_boot = probes.host(), _boot_or_none(probes)
    receipt = None
    if args.apply:
        receipt, refusals = verify_rollback_receipt(args.approved_receipt, args.approved_receipt_sha256,
                                                    args.rollback, host, host_boot, database, probes.now())
        if refusals:
            return _refused_before_connecting("rollback", refusals, database, args.approved_receipt,
                                              rollback_of=str(args.rollback))
    engine = create_engine(db_url, pool_pre_ping=True)
    try:
        report = run(engine, write=args.apply, rollback_of=args.rollback,
                     approval=None if receipt is None else Approval.from_receipt(receipt),
                     boundary=None if receipt is None else rollback_boundary(receipt, probes), **timeouts)
    finally:
        engine.dispose()
    report["database"] = database
    if receipt is not None:
        report.update(approved_receipt=str(args.approved_receipt),
                      approved_receipt_sha256=args.approved_receipt_sha256.strip().lower())
    else:
        _emit_receipt(report, build_rollback_receipt(args.rollback, report, database, host, host_boot, probes.now(),
                                                     str(uuid.uuid4())), args.receipt_out)
    print(json.dumps(report, indent=2, default=str))
    return 2 if report["status"] == "refused" else 0


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    sys.exit(main())
