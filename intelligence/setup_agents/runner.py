"""Run one prompt through a subscription CLI, paced, with a kill switch and a ledger.

The setup-hunting agents use the owner's subscriptions, not per-token API keys:
Claude Haiku through the Claude Code CLI, Gemini through the Gemini CLI and
Luna (gpt-5.6-luna) through the Codex CLI. A subscription is billed by its
usage caps (a rolling window and a weekly cap), so the budget here is pacing:

* ``min_interval_s`` -- at least this long between two calls of one agent;
* ``max_calls`` per ``window_s`` -- at most this many calls of one agent in
  the rolling window;
* after a usage-limit answer, back off ``backoff_s`` doubling per consecutive
  limited call, up to ``max_backoff_s``.

The pacing state is read from the run ledger itself (``runs.jsonl``), so a
restart cannot reset it. A per-agent ``flock`` keeps two processes from
calling one agent at once.

Kill switch: a file named ``STOP`` in the data directory stops every agent;
``STOP.<agent>`` stops one. Nothing is called while it exists.

Safety follows ``intelligence/hermes/codex_provider.py``: list argv, never a
shell; the prompt goes on stdin; a throwaway working directory; no tools for
Haiku (``--tools ""``), read-only sandbox for Codex. The ledger records a hash
of the prompt and of the answer, never their text.

The default caps are starting points, to be replaced by what the phase-0 soak
measures on each plan. Nothing here schedules itself.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from loguru import logger as log

LEDGER_SCHEMA = "setup-agent-run/1"
OUT_PLACEHOLDER = "{out}"

#: Text in a failed call's output that means the plan's usage cap was hit.
LIMIT_PATTERN = re.compile(
    r"usage limit|rate[ -]?limit|quota|too many requests|\b429\b|limit reached|"
    r"resource[_ ]exhausted|try again (later|at)|resets? at",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class AgentSpec:
    """How to call one subscription CLI and how hard to pace it."""

    name: str
    argv: tuple[str, ...]
    output: str = "stdout"  # "stdout" | "file" (argv carries OUT_PLACEHOLDER)
    timeout_s: int = 300
    min_interval_s: float = 60.0
    window_s: float = 5 * 3600.0
    max_calls: int = 100
    backoff_s: float = 900.0
    max_backoff_s: float = 6 * 3600.0


#: Starting points (owner plans 2026-12-22: Claude and ChatGPT $200 tiers,
#: Gemini $100 tier). Replace with the soak's measured ceilings.
DEFAULT_SPECS: dict[str, AgentSpec] = {
    "haiku": AgentSpec(
        name="haiku",
        argv=(
            "claude", "-p",
            "--model", "claude-haiku-5-5",
            "--output-format", "text",
            "--tools", "",
            "--no-session-persistence",
            "--strict-mcp-config",
        ),
        timeout_s=180,
        min_interval_s=30.0,
        max_calls=300,
    ),
    "gemini": AgentSpec(
        # Flags to be confirmed once the Gemini CLI is installed and logged
        # in on the host (phase 0); it reads the prompt from stdin.
        name="gemini",
        argv=("gemini",),
        timeout_s=600,
        min_interval_s=120.0,
        max_calls=60,
    ),
    "luna": AgentSpec(
        name="luna",
        argv=(
            "codex", "exec",
            "--sandbox", "read-only",
            "--skip-git-repo-check",
            "--model", "gpt-5.6-luna",
            "--output-last-message", OUT_PLACEHOLDER,
            "-",
        ),
        output="file",
        timeout_s=900,
        min_interval_s=300.0,
        max_calls=20,
    ),
}


@dataclass(frozen=True)
class RunResult:
    """What one ``run`` did. ``status``: ok | skipped | limited | failed."""

    agent: str
    status: str
    reason: str = ""
    text: str = ""
    duration_s: float = 0.0
    retry_after_s: float = 0.0


def _now() -> float:
    return time.time()


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def read_ledger(data_dir: Path) -> list[dict[str, Any]]:
    """Every ledger line that parses; a torn last line is skipped."""
    path = Path(data_dir) / "runs.jsonl"
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(row, dict) and row.get("schema") == LEDGER_SCHEMA:
            rows.append(row)
    return rows


def _append_ledger(data_dir: Path, row: dict[str, Any]) -> None:
    path = Path(data_dir) / "runs.jsonl"
    line = json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n"
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(line)
        fh.flush()
        os.fsync(fh.fileno())


def stopped(data_dir: Path, agent: str) -> str | None:
    """The kill-switch file in force for ``agent``, or None."""
    for name in ("STOP", f"STOP.{agent}"):
        if (Path(data_dir) / name).exists():
            return name
    return None


def pacing_wait(spec: AgentSpec, rows: list[dict[str, Any]], now: float) -> tuple[float, str]:
    """Seconds ``spec.name`` must still wait at ``now`` and why (0 = may run).

    Derived from the ledger only: the last call, the calls in the rolling
    window, and the run of consecutive usage-limited calls at the end.
    """
    mine = sorted(
        (r for r in rows if r.get("agent") == spec.name and isinstance(r.get("ts"), (int, float))),
        key=lambda r: r["ts"],
    )
    if not mine:
        return 0.0, ""

    waits: list[tuple[float, str]] = []

    limited_run = 0
    for row in reversed(mine):
        if row.get("status") != "limited":
            break
        limited_run += 1
    if limited_run:
        backoff = min(spec.backoff_s * 2 ** (limited_run - 1), spec.max_backoff_s)
        waits.append((mine[-1]["ts"] + backoff - now, f"usage-limit backoff x{limited_run}"))

    waits.append((mine[-1]["ts"] + spec.min_interval_s - now, "min interval"))

    in_window = [r["ts"] for r in mine if r["ts"] > now - spec.window_s]
    if len(in_window) >= spec.max_calls:
        oldest = sorted(in_window)[len(in_window) - spec.max_calls]
        waits.append((oldest + spec.window_s - now, "window cap"))

    wait, why = max(waits, key=lambda w: w[0])
    return (wait, why) if wait > 0 else (0.0, "")


@contextmanager
def _agent_lock(data_dir: Path, agent: str) -> Iterator[bool]:
    """Non-blocking per-agent lock; yields False when another process holds it."""
    path = Path(data_dir) / f".lock.{agent}"
    with open(path, "a+") as fh:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _call(spec: AgentSpec, prompt: str) -> tuple[int | None, str, str]:
    """Run the CLI once. Returns (exit code or None on timeout, answer, stderr)."""
    with tempfile.TemporaryDirectory(prefix=f"setup_agent_{spec.name}_") as td:
        out_path = os.path.join(td, "last_message.txt")
        argv = [out_path if a == OUT_PLACEHOLDER else a for a in spec.argv]
        try:
            # List argv, no shell, prompt on stdin.
            proc = subprocess.run(
                argv,
                check=False,
                input=prompt,
                capture_output=True,
                text=True,
                timeout=spec.timeout_s,
                cwd=td,
            )
        except subprocess.TimeoutExpired:
            return None, "", f"timed out after {spec.timeout_s}s"
        answer = (proc.stdout or "").strip()
        if spec.output == "file" and os.path.exists(out_path):
            with open(out_path, encoding="utf-8") as fh:
                answer = fh.read().strip() or answer
        return proc.returncode, answer, proc.stderr or ""


def run(
    agent: str,
    prompt: str,
    *,
    task: str,
    data_dir: Path,
    specs: dict[str, AgentSpec] | None = None,
    now: Callable[[], float] = _now,
    caller: Callable[[AgentSpec, str], tuple[int | None, str, str]] = _call,
) -> RunResult:
    """Run ``prompt`` through ``agent`` if the kill switch and pacing allow it.

    Skips are not written to the ledger (they spend nothing). Every call that
    reached the CLI is, with its status, duration and hashes.
    """
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    spec = (specs or DEFAULT_SPECS).get(agent)
    if spec is None:
        return RunResult(agent, "skipped", f"unknown agent {agent!r}")
    if not prompt.strip():
        return RunResult(agent, "skipped", "empty prompt")
    stop = stopped(data_dir, agent)
    if stop:
        return RunResult(agent, "skipped", f"kill switch {stop}")
    if caller is _call and shutil.which(spec.argv[0]) is None:
        return RunResult(agent, "skipped", f"CLI {spec.argv[0]!r} not on PATH")

    with _agent_lock(data_dir, agent) as held:
        if not held:
            return RunResult(agent, "skipped", "another process is calling this agent")
        wait, why = pacing_wait(spec, read_ledger(data_dir), now())
        if wait > 0:
            return RunResult(agent, "skipped", f"paced: {why}", retry_after_s=wait)

        started = now()
        try:
            code, answer, stderr = caller(spec, prompt)
        except OSError as exc:
            code, answer, stderr = -1, "", f"{type(exc).__name__}: {exc}"
        duration = max(0.0, now() - started)

        if code == 0 and answer:
            status, reason = "ok", ""
        elif LIMIT_PATTERN.search(f"{stderr}\n{answer}"):
            status, reason = "limited", stderr.strip()[:300] or "usage limit"
        elif code is None:
            status, reason = "failed", stderr
        else:
            status, reason = "failed", (stderr.strip()[:300] or f"exit {code}, no answer")

        _append_ledger(data_dir, {
            "schema": LEDGER_SCHEMA,
            "ts": started,
            "utc": datetime.fromtimestamp(started, UTC).isoformat(),
            "agent": agent,
            "task": task,
            "status": status,
            "exit_code": code,
            "duration_s": round(duration, 3),
            "prompt_sha256": _sha(prompt),
            "prompt_chars": len(prompt),
            "answer_sha256": _sha(answer) if answer else None,
            "answer_chars": len(answer),
            "reason": reason[:300],
        })

    if status == "limited":
        log.warning("setup agent {a} hit a usage limit: {r}", a=agent, r=reason[:120])
    elif status == "failed":
        log.warning("setup agent {a} failed: {r}", a=agent, r=reason[:120])
    return RunResult(agent, status, reason, answer if status == "ok" else "", duration)


def usage_summary(data_dir: Path, *, since_s: float, now: float | None = None) -> dict[str, dict[str, Any]]:
    """Calls per agent and status in the last ``since_s`` seconds (for the soak)."""
    cutoff = (now if now is not None else _now()) - since_s
    out: dict[str, dict[str, Any]] = {}
    for row in read_ledger(data_dir):
        if not isinstance(row.get("ts"), (int, float)) or row["ts"] < cutoff:
            continue
        agent = out.setdefault(row.get("agent", "?"), {"calls": 0, "by_status": {}, "seconds": 0.0})
        agent["calls"] += 1
        agent["by_status"][row.get("status", "?")] = agent["by_status"].get(row.get("status", "?"), 0) + 1
        agent["seconds"] = round(agent["seconds"] + float(row.get("duration_s") or 0.0), 3)
    return out
