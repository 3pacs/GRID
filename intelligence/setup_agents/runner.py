"""Run one prompt through a subscription CLI, paced, with a kill switch and a ledger.

Two roles (the owner's rule, 2026-12-29): a ``runner``
(Haiku, Gemini, Luna) fetches, reads, formats and drafts; a ``reasoner`` (a frontier
model: Opus) judges and decides. A caller whose job is a judgement asks for
``role="reasoner"`` and a runner is refused. A caller that names no role is not
checked. Reasoning that proves itself is then written as code, which needs
neither.

The setup-hunting agents use the owner's subscriptions, not per-token API keys:
Claude Haiku and Opus through the Claude Code CLI, Gemini through the Antigravity CLI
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
Haiku and Opus (``--safe-mode --tools ""``); Gemini as its own unprivileged user whose
host settings and PreToolUse hook deny every tool. In addition:

* the child gets a minimal environment from ``ENV_ALLOWLIST``: no API keys,
  database credentials or tokens reach it (an inherited ``ANTHROPIC_API_KEY``
  would also move Claude from the subscription to per-token billing);
* the child runs in its own process group, killed as a group on timeout and on
  a stop signal;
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
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from loguru import logger as log

LEDGER_SCHEMA = "setup-agent-run/1"

#: What an agent may be asked to do. See the module's first paragraph.
RUNNER, REASONER = "runner", "reasoner"
ROLES = (RUNNER, REASONER)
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
    r"resource[_ ]exhausted|try again (later|at)|resets? at|(hit|reached) your (\w+ )?limit",
    re.IGNORECASE,
)

#: The part of ``LIMIT_PATTERN`` that only a usage cap says. "Try again later"
#: alone may also come with a dead sign-in.
USAGE_PATTERN = re.compile(
    r"usage limit|rate[ -]?limit|quota|too many requests|\b429\b|limit reached|resource[_ ]exhausted|"
    r"(hit|reached) your (\w+ )?limit",
    re.IGNORECASE,
)

#: The CLI's own notice that its sign-in is missing, expired or refused.
AUTH_PATTERN = re.compile(
    r"failed to authenticate|not logged in|please run /login|oauth token (has )?(expired|been revoked|revoked)|"
    r"invalid (api key|bearer token|authentication)",
    re.IGNORECASE,
)

#: The reason recorded for a sign-in failure; ``pacing_wait`` reads it back.
SIGNIN_REASON = "sign-in expired or refused"

#: How every ``SecretRefused`` text starts.
TOKEN_REFUSED = "token file"

#: Outcomes that say nothing about the plan's limits: a caller's own shorter
#: deadline, and a run that was told to stop. They do not end a backoff, and
#: only ``DEADLINES_PER_BACKOFF`` deadlines in a row start one.
NEUTRAL_STATUSES = frozenset({"deadline", "interrupted"})

#: This many deadlines with no answer between them count as one ``timeout``: a
#: CLI that always hangs must not be called at full pace by hurried callers.
DEADLINES_PER_BACKOFF = 3

#: A call cut off sooner than this says nothing about a hang.
HANG_MIN_S = 30.0

#: First line of ``_call``'s stderr when the child may have outlived its kill.
STILL_RUNNING = "timed out; the CLI may still be running"

#: Where a host keeps a CLI's long-lived sign-in token, under HOME.
SECRET_DIR = Path(".config") / "grid-setup-agents"


class SecretRefused(RuntimeError):
    """The sign-in token file exists but may not be used. Never quotes it."""


@dataclass(frozen=True)
class AgentSpec:
    """How to call one subscription CLI and how hard to pace it."""

    name: str
    argv: tuple[str, ...]
    #: RUNNER unless the spec says otherwise: judging is the exception.
    role: str = RUNNER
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
    #: Wait after a sign-in failure. Flat and short: such a call spends
    #: nothing, and the next one should work soon after the owner signs in.
    signin_retry_s: float = 300.0
    #: False when the child runs as another user, so this process cannot end
    #: it: a caller may then not ask for a shorter time limit.
    stoppable: bool = True
    enabled: bool = True
    disabled_reason: str = ""
    env_passthrough: tuple[str, ...] = ()
    #: (variable, file name in SECRET_DIR): a sign-in token for this CLI only,
    #: used when the variable is not already set. See ``secret_env``.
    secret_file: tuple[str, str] | None = None

    @property
    def model(self) -> str | None:
        """The model named in ``argv``, or None when the CLI's own settings choose it."""
        return self.argv[self.argv.index("--model") + 1] if "--model" in self.argv[:-1] else None


def _claude_spec(name: str, model: str, *extra: str, **kw: Any) -> AgentSpec:
    """A model behind the Claude Code CLI: no tools, no user config, structured output."""
    return AgentSpec(
        name=name,
        argv=(
            "claude", "-p",
            "--safe-mode",
            "--model", model,
            *extra,
            "--output-format", "json",
            "--tools", "",
            "--no-session-persistence",
            "--strict-mcp-config",
        ),
        output="claude_json",
        # Unattended hosts sign in with `claude setup-token`; only this CLI
        # sees that token.
        env_passthrough=("CLAUDE_CODE_OAUTH_TOKEN",),
        secret_file=("CLAUDE_CODE_OAUTH_TOKEN", "claude-oauth-token"),
        **kw,
    )


#: Starting points. Replace with the ceilings the phase-0 soak measures.
DEFAULT_SPECS: dict[str, AgentSpec] = {
    "haiku": _claude_spec("haiku", "claude-haiku-5-5", timeout_s=180, min_interval_s=30.0, max_calls=300),
    # The judge. Few calls, each with room to think: it shares its plan with
    # the owner's own sessions.
    "opus": _claude_spec(
        "opus", "claude-opus-5-6", "--effort", "high",
        role=REASONER, timeout_s=600, min_interval_s=30.0, max_calls=30,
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
        stoppable=False,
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
    """What one ``run`` did. ``status``: ok | skipped | limited | timeout |
    deadline | interrupted | failed."""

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


def _signin_failed(row: dict[str, Any]) -> bool:
    """The call failed on its sign-in, so it never reached the plan."""
    reason = str(row.get("reason") or "")
    return row.get("status") == "failed" and (reason == SIGNIN_REASON or reason.startswith(TOKEN_REFUSED))


def pacing_wait(spec: AgentSpec, rows: list[dict[str, Any]], now: float) -> tuple[float, str]:
    """Seconds ``spec.name`` must still wait at ``now`` and why (0 = may run).

    Derived from the ledger only. ``started`` rows set the interval and the
    window count (a call that crashed before its outcome still counts); the
    run of consecutive ``limited`` / ``timeout`` outcomes at the end sets the
    backoff. ``ok`` and ``failed`` end that run; ``NEUTRAL_STATUSES`` and
    sign-in failures are passed over, except that every
    ``DEADLINES_PER_BACKOFF`` deadlines in it count as one timeout. A failed
    ``background`` call is passed over altogether: see :func:`run`.
    """
    mine = _calls(rows, spec.name)
    starts = [r["ts"] for r in mine if r.get("status") == "started"]
    outcomes = [r for r in mine if r.get("status") != "started" and not (r.get("background") and r.get("status") != "ok")]
    if not starts and not outcomes:
        return 0.0, ""

    waits: list[tuple[float, str]] = []

    bad, hurried = [], []
    for row in reversed(outcomes):
        if row.get("status") in BACKOFF_STATUSES:
            bad.append(row["ts"])
        elif row.get("status") == "deadline":
            if row.get("duration_s", HANG_MIN_S) >= HANG_MIN_S:
                hurried.append(row["ts"])
        elif row.get("status") not in NEUTRAL_STATUSES and not _signin_failed(row):
            break
    steps = len(bad) + len(hurried) // DEADLINES_PER_BACKOFF
    if steps:
        # Hurried calls too few to count do not move the backoff's start.
        last = max(bad[:1] + (hurried[:1] if len(hurried) >= DEADLINES_PER_BACKOFF else []))
        backoff = min(spec.backoff_s * 2 ** (steps - 1), spec.max_backoff_s)
        waits.append((last + backoff - now, f"backoff x{steps}"))
    if outcomes and _signin_failed(outcomes[-1]):
        waits.append((outcomes[-1]["ts"] + spec.signin_retry_s - now, "sign-in failed"))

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
        raise SecretRefused(f"{TOKEN_REFUSED} not readable ({type(exc).__name__})") from None
    with os.fdopen(fd, "rb") as fh:
        info = os.fstat(fh.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
            raise SecretRefused(f"{TOKEN_REFUSED} is not a regular file of this user")
        if stat.S_IMODE(info.st_mode) & 0o077:
            raise SecretRefused(f"{TOKEN_REFUSED} is open to other users (chmod 600)")
        raw = fh.read(4097)
    token = raw.strip()
    if not re.fullmatch(rb"[\x21-\x7e]{20,4096}", token):
        raise SecretRefused(f"{TOKEN_REFUSED} does not hold one plain token")
    return {variable: token.decode("ascii")}


def cli_path(environ: dict[str, str] | None = None) -> str:
    """The PATH a CLI is looked up on and runs with: the absolute entries of
    ``PATH``, then ``~/.local/bin`` (cron's PATH lacks it)."""
    source = os.environ if environ is None else environ
    parts = [p for p in source.get("PATH", os.defpath).split(os.pathsep) if os.path.isabs(p)]
    if os.path.isabs(source.get("HOME", "")):
        parts.append(os.path.join(source["HOME"], ".local", "bin"))
    return os.pathsep.join(dict.fromkeys(parts))


def find_cli(name: str, environ: dict[str, str] | None = None) -> str | None:
    """The CLI's path on ``cli_path``, or None."""
    return shutil.which(name, path=cli_path(environ))


class _Stops:
    """What the stop-signal handler and ``stops_held`` share."""

    held = 0
    pending: int | None = None


STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP, signal.SIGQUIT)


def _on_stop(signum: int, _frame: object) -> None:
    # One stop is enough: a second must not interrupt the clean-up.
    for sig in STOP_SIGNALS:
        signal.signal(sig, signal.SIG_IGN)
    if _Stops.held:
        _Stops.pending = signum
        return
    raise SystemExit(128 + signum)


def install_stop_handlers() -> None:
    """For a command-line process: a stop signal ends the CLI and leaves a
    ledger row, then exits with 128 + the signal. An ignored signal (nohup)
    stays ignored."""
    for sig in STOP_SIGNALS:
        if signal.getsignal(sig) is not signal.SIG_IGN:
            signal.signal(sig, _on_stop)


@contextmanager
def stops_held() -> Iterator[None]:
    """Put a stop off until the block is done: a child must not start, and a
    ledger row must not be written, halfway."""
    _Stops.held += 1
    try:
        yield
    finally:
        _Stops.held -= 1
    if not _Stops.held and _Stops.pending is not None:
        signum, _Stops.pending = _Stops.pending, None
        raise SystemExit(128 + signum)


def _kill_group(proc: subprocess.Popen[bytes]) -> None:
    """End the child's process group, if the child has not been reaped yet."""
    if proc.returncode is not None:
        return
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
    killed, and whatever it printed is returned for limit classification. Any
    exception, a stop signal included, kills the group too and carries
    ``child_ended``: whether the child and its descendants are known to be
    gone. An exception without it was raised before any child started.
    """
    proc: subprocess.Popen[bytes] | None = None
    try:
        with tempfile.TemporaryDirectory(prefix=f"setup_agent_{spec.name}_") as td:
            out_path = os.path.join(td, "last_message.txt")
            argv = [out_path if a == OUT_PLACEHOLDER else a for a in spec.argv]
            # Both of these raise before any child starts.
            payload = stdin_payload(spec, prompt)
            env = child_env(extra=spec.env_passthrough) | {"PATH": cli_path()} | secret_env(spec)
            with stops_held():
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
                note = f"timed out after {spec.timeout_s}s"
                try:
                    out_b, err_b = proc.communicate(timeout=5)
                except subprocess.TimeoutExpired as drain:
                    # A descendant that left the group, or a child of another
                    # user, still holds the pipes: keep what was read, close
                    # our ends, and do not hold the agent lock for it.
                    out_b, err_b = drain.stdout, drain.stderr
                    for pipe in (proc.stdout, proc.stderr):
                        if pipe is not None:
                            pipe.close()
                    _ended(proc)
                    note = STILL_RUNNING
                return None, _decode(out_b).strip(), f"{note}\n{_decode(err_b)}"
            answer = _decode(out_b).strip()
            if spec.output == "file" and os.path.exists(out_path):
                with open(out_path, encoding="utf-8", errors="replace") as fh:
                    answer = fh.read().strip() or answer
            return proc.returncode, answer, _decode(err_b)
    except BaseException as exc:
        if proc is not None:
            _kill_group(proc)
            exc.child_ended = _gone(proc)  # type: ignore[attr-defined]
        raise


def _gone(proc: subprocess.Popen[bytes]) -> bool:
    """Whether a killed child and everything that holds its pipes have ended."""
    try:
        proc.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        return False
    except (OSError, ValueError, AttributeError):
        # The pipes are closed already, or the stop cut the first
        # ``communicate`` short before it had set itself up.
        return _ended(proc)
    return True


def _ended(proc: subprocess.Popen[bytes]) -> bool:
    """Reap the child, waiting at most 5 s. False when it is still there."""
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        return False
    return True


def _notice(text: str) -> str:
    """"limit", "signin" or "" for the CLI's own words. A named usage cap wins
    even beside "please run /login"; a dead sign-in wins over "try again later"."""
    if USAGE_PATTERN.search(text):
        return "limit"
    if AUTH_PATTERN.search(text):
        return "signin"
    return "limit" if LIMIT_PATTERN.search(text) else ""


def _wrong_author(served: object, model: str, sole: bool) -> str:
    """Why the CLI's per-model usage does not show ``model`` as the author, or ""."""
    if not isinstance(served, dict) or not served:
        return "the CLI did not name its model"
    asked = {k for k in served if k == model or k.startswith((f"{model}-", f"{model}["))}
    if not asked:
        return "another model answered"
    if not sole:
        return ""
    wrote = {k: v.get("outputTokens") if isinstance(v, dict) else None for k, v in served.items()}
    if any(type(n) is not int or n < 0 for n in wrote.values()):
        return "the CLI did not say which model wrote the answer"
    if not any(wrote[k] for k in asked) or any(n for k, n in wrote.items() if k not in asked):
        return "another model wrote some or all of the answer"
    return ""


def classify(
    code: int | None, answer: str, stderr: str, prompt: str = "", output: str = "stdout",
    model: str | None = None, sole_author: bool = False,
) -> tuple[str, str, str]:
    """(status, reason, answer) for one call. The reason never quotes output.

    A usage limit is never inferred from the model's own words: an exit-0
    answer is ``ok``. For ``claude_json`` the CLI's structured fields decide
    (``is_error``, ``api_error_status``); for ``agy_stream`` the stream must
    be all events, strict, with one ``result`` whose ``error`` field (the
    CLI's, not the model's) decides; otherwise only a failed call's
    stderr is matched, with the prompt's own text removed first (Codex
    echoes the prompt on stderr).

    With ``model``, a ``claude_json`` answer counts only if the CLI's own usage
    report names that model: a plan can serve another one. A name there proves
    only that the model took part, so a judgement also sets ``sole_author``: that
    model wrote output tokens and no other model did.
    """
    if output == "agy_stream":
        return _classify_agy(code, answer, stderr, prompt)
    if output == "claude_json" and code is not None:
        try:
            doc = json.loads(answer) if answer else None
        except json.JSONDecodeError:
            doc = None
        if not isinstance(doc, dict) or doc.get("type") != "result":
            shown = stderr.replace(prompt, " ") if prompt else stderr
            notice = _notice(shown) if code != 0 else ""
            if notice == "signin":
                return "failed", SIGNIN_REASON, ""
            if notice == "limit":
                return "limited", "limit:cli stderr", ""
            return "failed", f"exit {code}, no structured result", ""
        result = doc.get("result") if isinstance(doc.get("result"), str) else ""
        if doc.get("is_error"):
            status_code = doc.get("api_error_status")
            if status_code == 429:
                return "limited", "limit:api 429", ""
            if status_code == 401:
                return "failed", SIGNIN_REASON, ""
            if not status_code or status_code == 403:
                # The text is the CLI's or the service's own notice.
                notice = _notice(result)
                if notice == "signin":
                    return "failed", SIGNIN_REASON, ""
                if notice == "limit":
                    return "limited", "limit:cli notice", ""
            return "failed", f"cli error {doc.get('subtype') or 'unknown'} {status_code or ''}".strip()[:80], ""
        if code == 0 and result.strip():
            doubt = _wrong_author(doc.get("modelUsage"), model, sole_author) if model else ""
            return ("failed", doubt, "") if doubt else ("ok", "", result.strip())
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
    deadline_s: int | None = None,
    role: str | None = None,
    background: bool = False,
    specs: dict[str, AgentSpec] | None = None,
    now: Callable[[], float] = _now,
    caller: Callable[[AgentSpec, str], tuple[int | None, str, str]] = _call,
) -> RunResult:
    """Run ``prompt`` through ``agent`` if the kill switch and pacing allow it.

    Skips are not written to the ledger (they spend nothing). Every call that
    reached the CLI gets a ``started`` row before it and an outcome row after,
    also when a stop signal ends it.

    ``role`` is what the job needs. An agent with another role is not called,
    so a judgement never falls to a model that is there to fetch and format.

    ``deadline_s`` is a caller's own shorter time limit. A call it cuts off is
    ``deadline``, not ``timeout``: one caller's hurry must not back the agent
    off for the others.

    ``background`` is for a caller that must not get in anyone's way. Its call
    counts toward the interval and the window, and its answer shows that the
    agent is up, but when it fails no later caller waits longer for it. The
    caller itself has to stop asking.
    """
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    spec = (specs or DEFAULT_SPECS).get(agent)
    if spec is None:
        return RunResult(agent, "skipped", f"unknown agent {agent!r}")
    if spec.name != agent:
        return RunResult(agent, "skipped", f"spec name {spec.name!r} does not match {agent!r}")
    if role is not None and spec.role != role:
        return RunResult(agent, "skipped", f"{agent} is a {spec.role}; this job needs a {role}")
    if not spec.enabled:
        return RunResult(agent, "skipped", f"disabled: {spec.disabled_reason or 'not enabled'}")
    shortened = deadline_s is not None and deadline_s < spec.timeout_s
    if deadline_s is not None and deadline_s < 1:
        return RunResult(agent, "skipped", "the deadline must be at least 1 s")
    if shortened and not spec.stoppable:
        return RunResult(agent, "skipped", f"cannot be stopped early: allow at least {spec.timeout_s} s")
    if shortened:
        spec = replace(spec, timeout_s=deadline_s)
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
        base = {"schema": LEDGER_SCHEMA, "agent": agent, "task": task, "call_id": call_id,
                **({"background": True} if background else {})}
        def outcome(status: str, reason: str, code: int | None, answer: str = "", stderr: str = "") -> float:
            ended = now()
            _append_ledger(data_dir, {
                **base, "ts": ended, "utc": datetime.fromtimestamp(ended, UTC).isoformat(),
                "status": status, "reason": reason, "exit_code": code,
                "duration_s": round(max(0.0, ended - started), 3),
                "answer_sha256": _sha(answer) if answer else None, "answer_chars": len(answer),
                "stderr_sha256": _sha(stderr) if stderr else None,
            })
            return ended

        ended: float | None = None
        try:
            with stops_held():
                _append_ledger(data_dir, {
                    **base, "ts": started, "utc": datetime.fromtimestamp(started, UTC).isoformat(),
                    "status": "started", "prompt_sha256": _sha(prompt), "prompt_chars": len(prompt),
                })
            code, answer, stderr = caller(spec, prompt)
            with stops_held():  # an answer that is here gets its own row
                status, reason, answer = classify(
                    code, answer, stderr, prompt, spec.output, spec.model, sole_author=spec.role == REASONER)
                if status == "timeout" and stderr.startswith(STILL_RUNNING):
                    reason = "timeout; the CLI may still be running"
                elif status == "timeout" and shortened:
                    status, reason = "deadline", f"no answer within the caller's {deadline_s} s"
                ended = now()
                try:
                    ended = outcome(status, reason, code, answer, stderr)
                except OSError as exc:
                    # The call was made and its answer is here. A second,
                    # different row would only mislead the pacing.
                    log.warning("setup agent {a}: outcome row not written ({e})", a=agent, e=type(exc).__name__)
        except Exception as exc:  # noqa: BLE001 - any crash is a recorded failure
            # A SecretRefused text is ours and never quotes the file.
            status, answer = "failed", ""
            reason = str(exc) if isinstance(exc, SecretRefused) else f"runner error {type(exc).__name__}"
            with stops_held():
                ended = outcome(status, reason, -1)
        except BaseException as exc:  # a stop signal: leave the receipt, then go
            child_ended = getattr(exc, "child_ended", None)
            if ended is None and (child_ended is None or (spec.stoppable and child_ended)):
                outcome("interrupted", "stopped", None)
            elif ended is None:
                outcome("timeout", "stopped; the CLI may still be running", None)
            raise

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
