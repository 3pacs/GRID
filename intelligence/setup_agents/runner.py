"""Run one prompt through a subscription CLI, paced, with a kill switch and a ledger.

The setup-hunting agents use the owner's subscriptions, not per-token API keys:
Claude Haiku through the Claude Code CLI, Gemini through the Antigravity CLI
(``agy``) and Luna (gpt-5.6-luna) through the Codex CLI. A subscription is billed by its
usage caps (a rolling window and a weekly cap), so the budget here is pacing:

* ``min_interval_s`` -- at least this long from the end of one call of an agent
  to the start of its next;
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
Haiku (``--safe-mode --tools ""``); Gemini as its own unprivileged user whose
host settings and PreToolUse hook deny every tool. In addition:

* the child gets a minimal environment from ``ENV_ALLOWLIST``: no API keys,
  database credentials or tokens reach it (an inherited ``ANTHROPIC_API_KEY``
  would also move Claude from the subscription to per-token billing);
* the child runs in its own process group, killed as a group on timeout;
* a ``started`` row is appended before every call and counts for pacing, so
  a crash mid-call cannot reset the pace;
* a usage limit is never inferred from the model's own words: Haiku's and
  Gemini's structured results decide, other CLIs only by a failed call's
  stderr;
* a Gemini answer is used only if every line of the stream is an event, every
  ``init`` event reports the ``strict`` permission mode, and there is exactly
  one ``result``;
* the ledger and the log hold a classified reason (``exit 2``,
  ``limit:usage limit``, ``timeout``) and hashes, never prompt, answer or
  stderr text;
* an agent marked ``enabled=False`` is refused: Luna (Codex), because its
  read-only sandbox can still read local files and repeat them in an answer.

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
import signal
import stat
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

#: The only environment variables a CLI child inherits. Subscription auth
#: lives in the CLIs' own config directories under HOME.
ENV_ALLOWLIST = (
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LC_ALL", "LC_CTYPE",
    "TERM", "TMPDIR", "TZ",
    "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME",
    "CODEX_HOME", "CLAUDE_CONFIG_DIR",
)

#: Outcome statuses that back off when they end the ledger.
BACKOFF_STATUSES = frozenset({"limited", "timeout"})

#: Text in a failed call's output that means the plan's usage cap was hit.
LIMIT_PATTERN = re.compile(
    r"usage limit|rate[ -]?limit|quota|too many requests|\b429\b|limit reached|"
    r"resource[_ ]exhausted|try again (later|at)|resets? at",
    re.IGNORECASE,
)

#: The CLI's own notice that its sign-in is missing, expired or refused.
AUTH_PATTERN = re.compile(
    r"failed to authenticate|not logged in|please run /login|auth login|setup-token|"
    r"oauth token|invalid (api key|bearer token|authentication)",
    re.IGNORECASE,
)

#: Where a host keeps a CLI's long-lived sign-in token, under HOME.
SECRET_DIR = Path(".config") / "grid-setup-agents"


class SecretRefused(RuntimeError):
    """The sign-in token file exists but may not be used. Never quotes it."""


@dataclass(frozen=True)
class AgentSpec:
    """How to call one subscription CLI and how hard to pace it."""

    name: str
    argv: tuple[str, ...]
    #: "stdout"; "file" (argv carries OUT_PLACEHOLDER); "claude_json", the
    #: Claude Code CLI's structured result, whose error fields (not the
    #: model's text) decide whether a call hit a limit; or "agy_stream", the
    #: Antigravity CLI's stream-json events, read the same way.
    output: str = "stdout"
    #: "text" (the prompt as is) or "agy_stream" (one stream-json user event).
    stdin_format: str = "text"
    timeout_s: int = 300
    min_interval_s: float = 60.0
    window_s: float = 5 * 3600.0
    max_calls: int = 100
    backoff_s: float = 900.0
    max_backoff_s: float = 6 * 3600.0
    enabled: bool = True
    disabled_reason: str = ""
    env_passthrough: tuple[str, ...] = ()
    #: (variable, file name in SECRET_DIR): a sign-in token for this CLI only,
    #: used when the variable is not already set. See ``secret_env``.
    secret_file: tuple[str, str] | None = None


#: Starting points. Replace with the ceilings the phase-0 soak measures.
DEFAULT_SPECS: dict[str, AgentSpec] = {
    "haiku": AgentSpec(
        name="haiku",
        argv=(
            "claude", "-p",
            "--safe-mode",
            "--model", "claude-haiku-5-5",
            "--output-format", "json",
            "--tools", "",
            "--no-session-persistence",
            "--strict-mcp-config",
        ),
        output="claude_json",
        timeout_s=180,
        min_interval_s=30.0,
        max_calls=300,
        # Unattended hosts sign in with `claude setup-token`; only this CLI
        # sees that token.
        env_passthrough=("CLAUDE_CODE_OAUTH_TOKEN",),
        secret_file=("CLAUDE_CODE_OAUTH_TOKEN", "claude-oauth-token"),
    ),
    "gemini": AgentSpec(
        # The Antigravity CLI (agy), run as its own unprivileged user through
        # a fixed root-owned wrapper: an empty workspace, deny-by-default
        # settings (strict tool permission, no non-workspace access, deny
        # rules for commands, file reads and writes, URLs and MCP), a
        # root-owned PreToolUse hook that denies every tool call, and the
        # prompt on stdin as a stream-json event. The
        # wrapper's own time limit (170 s) is below this timeout, because
        # this process cannot signal the other user's processes.
        name="gemini",
        argv=("sudo", "-n", "-u", "agyreader", "/opt/agy/agy-reader"),
        output="agy_stream",
        stdin_format="agy_stream",
        timeout_s=180,
        min_interval_s=60.0,
        max_calls=60,
        # Host canary test 2026-12-23: file read, command, web search and
        # file write were all denied; a planted file never came back.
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
        # Codex's read-only sandbox still lets it read files (a .env, CLI
        # tokens) and repeat them in its answer. Refused here until it runs
        # with no shell or file tools, or as a separate user whose HOME holds
        # only the CLI's auth. Luna's builder work runs in its own panes.
        enabled=False,
        disabled_reason="read-only sandbox can still read local secrets; needs tools off or its own user",
    ),
}


@dataclass(frozen=True)
class RunResult:
    """What one ``run`` did. ``status``: ok | skipped | limited | timeout | failed."""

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


def _calls(rows: list[dict[str, Any]], agent: str) -> list[dict[str, Any]]:
    return sorted(
        (r for r in rows if r.get("agent") == agent and isinstance(r.get("ts"), (int, float))),
        key=lambda r: r["ts"],
    )


def pacing_wait(spec: AgentSpec, rows: list[dict[str, Any]], now: float) -> tuple[float, str]:
    """Seconds ``spec.name`` must still wait at ``now`` and why (0 = may run).

    Derived from the ledger only. ``started`` rows set the interval and the
    window count (a call that crashed before its outcome still counts); the
    run of consecutive ``limited`` / ``timeout`` outcomes at the end sets the
    backoff; any other outcome (``ok`` or ``failed``) ends that run.
    """
    mine = _calls(rows, spec.name)
    starts = [r["ts"] for r in mine if r.get("status") == "started"]
    outcomes = [r for r in mine if r.get("status") != "started"]
    if not starts and not outcomes:
        return 0.0, ""

    waits: list[tuple[float, str]] = []

    bad_run = 0
    for row in reversed(outcomes):
        if row.get("status") not in BACKOFF_STATUSES:
            break
        bad_run += 1
    if bad_run:
        backoff = min(spec.backoff_s * 2 ** (bad_run - 1), spec.max_backoff_s)
        waits.append((outcomes[-1]["ts"] + backoff - now, f"backoff x{bad_run}"))

    if starts:
        # From the end of the last call when it has one, else from its start.
        waits.append((max(r["ts"] for r in mine) + spec.min_interval_s - now, "min interval"))
        in_window = [t for t in starts if t > now - spec.window_s]
        if len(in_window) >= spec.max_calls:
            oldest = in_window[len(in_window) - spec.max_calls]
            waits.append((oldest + spec.window_s - now, "window cap"))

    if not waits:
        return 0.0, ""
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


def child_env(
    environ: dict[str, str] | None = None, extra: tuple[str, ...] = (),
) -> dict[str, str]:
    """The minimal environment a CLI child gets: ``ENV_ALLOWLIST`` plus the
    spec's own ``env_passthrough`` (its CLI's sign-in token, nothing else)."""
    source = os.environ if environ is None else environ
    return {k: source[k] for k in (*ENV_ALLOWLIST, *extra) if k in source}


def secret_env(spec: AgentSpec, environ: dict[str, str] | None = None) -> dict[str, str]:
    """The sign-in variable read from ``spec.secret_file``, or {}.

    {} when the spec names no file, the variable is already set, or there is
    no file (the CLI then uses its own login). A file that is not a private
    regular file of this user, or does not hold one plain token, is refused.
    """
    source = os.environ if environ is None else environ
    if spec.secret_file is None or source.get(spec.secret_file[0]):
        return {}
    variable, name = spec.secret_file
    path = Path(source.get("HOME") or Path.home()) / SECRET_DIR / name
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return {}
    except OSError as exc:
        raise SecretRefused(f"token file not readable ({type(exc).__name__})") from None
    with os.fdopen(fd, "rb") as fh:
        info = os.fstat(fh.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
            raise SecretRefused("token file is not a regular file of this user")
        if stat.S_IMODE(info.st_mode) & 0o077:
            raise SecretRefused("token file is open to other users (chmod 600)")
        raw = fh.read(4097)
    token = raw.strip()
    if not re.fullmatch(rb"[\x21-\x7e]{20,4096}", token):
        raise SecretRefused("token file does not hold one plain token")
    return {variable: token.decode("ascii")}


def find_cli(name: str, environ: dict[str, str] | None = None) -> str | None:
    """The CLI's path: ``PATH``, then ``~/.local/bin`` (cron's PATH lacks it)."""
    source = os.environ if environ is None else environ
    path = source.get("PATH", os.defpath)
    if source.get("HOME"):
        path = os.pathsep.join((path, os.path.join(source["HOME"], ".local", "bin")))
    return shutil.which(name, path=path)


def _kill_group(proc: subprocess.Popen[bytes]) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        # Gone already, or owned by another user (a child run through sudo):
        # that child's own time limit ends it.
        pass


def _decode(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def stdin_payload(spec: AgentSpec, prompt: str) -> bytes:
    """What the CLI reads on stdin: the prompt, or one stream-json user event."""
    if spec.stdin_format == "agy_stream":
        event = {"event": "user", "message": {"content": prompt}}
        return (json.dumps(event, ensure_ascii=True) + "\n").encode("ascii")
    return prompt.encode("utf-8")


#: The only agy tool-permission mode the reader accepts. Any other mode in the
#: stream's init event means the host settings are not the deny-by-default
#: ones, and the answer is discarded.
AGY_REQUIRED_PERMISSION_MODE = "strict"


def _agy_events(stdout: str) -> list[dict[str, Any]] | None:
    """Every non-empty stdout line as an event, or None if any line is not one.

    Split on "\n" only: ``str.splitlines`` also splits inside a JSON string
    on U+2028, U+2029 and NEL, which a model's answer may contain.
    """
    events: list[dict[str, Any]] = []
    for line in stdout.split("\n"):
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
        except json.JSONDecodeError:
            return None
        if not isinstance(doc, dict) or not isinstance(doc.get("event"), str):
            return None
        events.append(doc)
    return events


def _classify_agy(code: int | None, stdout: str, stderr: str, prompt: str) -> tuple[str, str, str]:
    if code is None:
        return "timeout", "timeout", ""
    events = _agy_events(stdout)
    results = [e.get("result") for e in events or [] if e.get("event") == "result"]
    if events is None or len(results) != 1 or not isinstance(results[0], dict):
        if code != 0 and LIMIT_PATTERN.search(stderr.replace(prompt, " ") if prompt else stderr):
            return "limited", "limit:cli stderr", ""
        return "failed", f"exit {code}, no structured result", ""
    result = results[0]
    inits = [e.get("init") for e in events if e.get("event") == "init"]
    modes = {i.get("permission_mode") if isinstance(i, dict) else None for i in inits}
    if result.get("status") == "SUCCESS" and modes != {AGY_REQUIRED_PERMISSION_MODE}:
        # Fail closed: no init, or any init not strict, means the answer may
        # have come from a session with tools.
        shown = sorted(str(m) for m in modes) or ["none"]
        return "failed", f"unsafe agent config: permission_mode {','.join(shown)}"[:80], ""
    if result.get("status") == "SUCCESS":
        response = result.get("response")
        if code == 0 and isinstance(response, str) and response.strip():
            return "ok", "", response.strip()
        return "failed", f"exit {code}, empty result", ""
    # The error field is written by the CLI, not the model.
    error = result.get("error") if isinstance(result.get("error"), str) else ""
    if LIMIT_PATTERN.search(error):
        return "limited", "limit:cli error", ""
    return "failed", f"cli error {str(result.get('finished_reason') or 'unknown')[:40]}", ""


def _call(spec: AgentSpec, prompt: str) -> tuple[int | None, str, str]:
    """Run the CLI once. Returns (exit code or None on timeout, answer, stderr).

    The child runs in its own session; on timeout the whole process group is
    killed, and whatever it printed is returned for limit classification.
    """
    with tempfile.TemporaryDirectory(prefix=f"setup_agent_{spec.name}_") as td:
        out_path = os.path.join(td, "last_message.txt")
        argv = [out_path if a == OUT_PLACEHOLDER else a for a in spec.argv]
        argv[0] = find_cli(argv[0]) or argv[0]
        # Both of these raise before any child starts.
        payload = stdin_payload(spec, prompt)
        env = child_env(extra=spec.env_passthrough) | secret_env(spec)
        # List argv, no shell, prompt on stdin, minimal environment.
        proc = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=td,
            env=env,
            start_new_session=True,
        )
        try:
            out_b, err_b = proc.communicate(payload, timeout=spec.timeout_s)
        except subprocess.TimeoutExpired:
            _kill_group(proc)
            try:
                out_b, err_b = proc.communicate(timeout=5)
            except subprocess.TimeoutExpired as drain:
                # A descendant that left the group still holds the pipes:
                # keep what was read, close our ends and reap the child.
                out_b, err_b = drain.stdout, drain.stderr
                for pipe in (proc.stdout, proc.stderr):
                    if pipe is not None:
                        pipe.close()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    # Another user's child that outlives its kill. Do not hold
                    # the agent lock for it: the timeout backoff keeps the
                    # next call well clear of it.
                    pass
            return None, _decode(out_b).strip(), f"timed out after {spec.timeout_s}s\n{_decode(err_b)}"
        except BaseException:  # Ctrl-C or a stop signal: leave no child behind
            _kill_group(proc)
            raise
        answer = _decode(out_b).strip()
        if spec.output == "file" and os.path.exists(out_path):
            with open(out_path, encoding="utf-8", errors="replace") as fh:
                answer = fh.read().strip() or answer
        return proc.returncode, answer, _decode(err_b)


def classify(
    code: int | None, answer: str, stderr: str, prompt: str = "", output: str = "stdout",
) -> tuple[str, str, str]:
    """(status, reason, answer) for one call. The reason never quotes output.

    A usage limit is never inferred from the model's own words: an exit-0
    answer is ``ok``. For ``claude_json`` the CLI's structured fields decide
    (``is_error``, ``api_error_status``); for ``agy_stream`` the stream must
    be all events, strict, with one ``result`` whose ``error`` field (the
    CLI's, not the model's) decides; otherwise only a failed call's
    stderr is matched, with the prompt's own text removed first (Codex
    echoes the prompt on stderr).
    """
    if output == "agy_stream":
        return _classify_agy(code, answer, stderr, prompt)
    if output == "claude_json" and code is not None:
        try:
            doc = json.loads(answer) if answer else None
        except json.JSONDecodeError:
            doc = None
        if not isinstance(doc, dict) or doc.get("type") != "result":
            if code != 0 and LIMIT_PATTERN.search(stderr.replace(prompt, " ") if prompt else stderr):
                return "limited", "limit:cli stderr", ""
            return "failed", f"exit {code}, no structured result", ""
        result = doc.get("result") if isinstance(doc.get("result"), str) else ""
        if doc.get("is_error"):
            status_code = doc.get("api_error_status")
            if status_code == 429:
                return "limited", "limit:api 429", ""
            if not doc.get("api_error_status") and LIMIT_PATTERN.search(result):
                # is_error with no API status: the text is the CLI's own notice.
                return "limited", "limit:cli notice", ""
            if status_code in (401, 403) or (not status_code and AUTH_PATTERN.search(result)):
                return "failed", "sign-in expired or refused", ""
            return "failed", f"cli error {doc.get('subtype') or 'unknown'} {status_code or ''}".strip()[:80], ""
        if code == 0 and result.strip():
            return "ok", "", result.strip()
        return "failed", f"exit {code}, empty result", ""

    if code == 0 and answer:
        return "ok", "", answer
    scrubbed = stderr.replace(prompt, " ") if prompt else stderr
    match = LIMIT_PATTERN.search(scrubbed)
    if match:
        return "limited", f"limit:{match.group(0).lower()}", ""
    if code is None:
        return "timeout", "timeout", ""
    if code == 0:
        return "failed", "exit 0, no answer", ""
    return "failed", f"exit {code}", ""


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
    reached the CLI gets a ``started`` row before it and an outcome row after.
    """
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    spec = (specs or DEFAULT_SPECS).get(agent)
    if spec is None:
        return RunResult(agent, "skipped", f"unknown agent {agent!r}")
    if spec.name != agent:
        return RunResult(agent, "skipped", f"spec name {spec.name!r} does not match {agent!r}")
    if not spec.enabled:
        return RunResult(agent, "skipped", f"disabled: {spec.disabled_reason or 'not enabled'}")
    if not prompt.strip():
        return RunResult(agent, "skipped", "empty prompt")
    stop = stopped(data_dir, agent)
    if stop:
        return RunResult(agent, "skipped", f"kill switch {stop}")
    if caller is _call and find_cli(spec.argv[0]) is None:
        return RunResult(agent, "skipped", f"CLI {spec.argv[0]!r} not on PATH")

    with _agent_lock(data_dir, agent) as held:
        if not held:
            return RunResult(agent, "skipped", "another process is calling this agent")
        wait, why = pacing_wait(spec, read_ledger(data_dir), now())
        if wait > 0:
            return RunResult(agent, "skipped", f"paced: {why}", retry_after_s=wait)

        started = now()
        call_id = _sha(f"{agent}:{started}:{os.getpid()}:{_sha(prompt)}")[:16]
        base = {"schema": LEDGER_SCHEMA, "agent": agent, "task": task, "call_id": call_id}
        _append_ledger(data_dir, {
            **base, "ts": started, "utc": datetime.fromtimestamp(started, UTC).isoformat(),
            "status": "started", "prompt_sha256": _sha(prompt), "prompt_chars": len(prompt),
        })
        try:
            code, answer, stderr = caller(spec, prompt)
        except SecretRefused as exc:  # its text is ours and never quotes the file
            code, answer, stderr = -1, "", ""
            status, reason = "failed", str(exc)
        except Exception as exc:  # noqa: BLE001 - any crash is a recorded failure
            code, answer, stderr = -1, "", ""
            status, reason = "failed", f"runner error {type(exc).__name__}"
        else:
            status, reason, answer = classify(code, answer, stderr, prompt, spec.output)
        ended = now()

        _append_ledger(data_dir, {
            **base, "ts": ended, "utc": datetime.fromtimestamp(ended, UTC).isoformat(),
            "status": status, "reason": reason, "exit_code": code,
            "duration_s": round(max(0.0, ended - started), 3),
            "answer_sha256": _sha(answer) if answer else None, "answer_chars": len(answer),
            "stderr_sha256": _sha(stderr) if stderr else None,
        })

    if status != "ok":
        log.warning("setup agent {a} {s}: {r}", a=agent, s=status, r=reason)
    return RunResult(agent, status, reason, answer if status == "ok" else "",
                     max(0.0, ended - started))


def usage_summary(data_dir: Path, *, since_s: float, now: float | None = None) -> dict[str, dict[str, Any]]:
    """Calls per agent and status in the last ``since_s`` seconds (for the soak)."""
    cutoff = (now if now is not None else _now()) - since_s
    out: dict[str, dict[str, Any]] = {}
    for row in read_ledger(data_dir):
        if row.get("status") == "started":
            continue
        if not isinstance(row.get("ts"), (int, float)) or row["ts"] < cutoff:
            continue
        agent = out.setdefault(row.get("agent", "?"), {"calls": 0, "by_status": {}, "seconds": 0.0})
        agent["calls"] += 1
        agent["by_status"][row.get("status", "?")] = agent["by_status"].get(row.get("status", "?"), 0) + 1
        agent["seconds"] = round(agent["seconds"] + float(row.get("duration_s") or 0.0), 3)
    return out
