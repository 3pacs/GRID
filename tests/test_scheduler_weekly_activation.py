"""The weekly automatic grid-scheduler activation, and what it must never be.

A merge to main deploys a new release, but grid-scheduler keeps running the
release it was last activated onto until someone dispatches deploy.yml by hand
with ``activate_scheduler=true`` and ``acknowledge_scheduler_interruption=true``.
``.github/workflows/scheduler-weekly-activation.yml`` adds one automatic
activation, approved by the owner on 2026-12-17: Sunday 02:00 UTC, onto the
live release. Any other activation still needs the manual dispatch.

Three groups of guards:

1. The weekly workflow: its cron, that the schedule is its only trigger, that
   it shares the deploy concurrency group, that it builds nothing and restarts
   nothing but grid-scheduler, that every step after the decision is behind
   the no-op guard, that it calls the same gate script as the manual path and
   that its restart, verify and record-refresh steps are deploy.yml's own.
2. deploy.yml: a push never activates the scheduler, and that file has no
   schedule trigger.
3. ``scripts/scheduler_weekly_activation_plan.sh``, run for real against Git
   checkouts and a live process in a temp directory: the no-op, the
   activation, and each refusal.
"""

from __future__ import annotations

import os
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

# A plain import, deliberately, not `pytest.importorskip("yaml")` -- see
# test_deploy_restarts_hermes.py for why an importorskip here would let every
# guard in this file vanish silently.
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
DEPLOY_YML = WORKFLOWS / "deploy.yml"
WEEKLY_YML = WORKFLOWS / "scheduler-weekly-activation.yml"
PLAN_SCRIPT = REPO_ROOT / "scripts" / "scheduler_weekly_activation_plan.sh"
GATE_SCRIPT = REPO_ROOT / "scripts" / "scheduler_activation_gate.sh"

ACTIVATE_ONLY = "${{ steps.plan.outputs.action == 'activate' }}"
MANUAL_ONLY = "${{ inputs.activate_scheduler == true }}"
MANUAL_SHA = "${{ github.sha }}"
WEEKLY_SHA = "${{ steps.plan.outputs.live_sha }}"


def _load(path: Path) -> dict:
    with open(path, encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def _triggers(workflow: dict) -> dict:
    # PyYAML's YAML 1.1 resolver reads the bare `on:` key as the boolean True.
    return workflow[True]


def _weekly_steps() -> list[dict]:
    return _load(WEEKLY_YML)["jobs"]["activate"]["steps"]


def _deploy_steps() -> list[dict]:
    return _load(DEPLOY_YML)["jobs"]["deploy"]["steps"]


def _step_named(steps: list[dict], needle: str) -> dict:
    for step in steps:
        if needle.lower() in (step.get("name") or "").lower():
            return step
    raise AssertionError(f"no step named like {needle!r}")


def _index(steps: list[dict], needle: str) -> int:
    return steps.index(_step_named(steps, needle))


# --------------------------------------------------------------------------
# 1. The weekly workflow
# --------------------------------------------------------------------------


@pytest.mark.unit
def test_cron_is_sunday_0200_utc():
    assert _triggers(_load(WEEKLY_YML))["schedule"] == [{"cron": "0 2 * * 0"}]


@pytest.mark.unit
def test_schedule_is_the_only_trigger():
    """The trigger list is the authorization. A push, a manual dispatch or a
    call from another workflow would each be an activation nobody approved."""
    assert set(_triggers(_load(WEEKLY_YML))) == {"schedule"}
    for job_name, job in _load(WEEKLY_YML)["jobs"].items():
        assert job.get("if") == "github.event_name == 'schedule'", (
            f"job {job_name!r} must run on the schedule event only"
        )


@pytest.mark.unit
def test_restart_window_opens_at_the_cron_minute_and_closes_before_the_weekly_group():
    """A late run must not restart. The window the plan script enforces has to
    describe the same slot as the cron, and close before the scheduler's own
    Sunday weekly pull group, which has no catch-up when interrupted."""
    workflow = _load(WEEKLY_YML)
    minute, hour, dom, month, dow = _triggers(workflow)["schedule"][0]["cron"].split()
    env = workflow["env"]
    assert (dom, month) == ("*", "*")
    assert env["RESTART_WINDOW_DOW"] == dow == "0"
    assert env["RESTART_WINDOW_OPEN"] == f"{int(hour):02d}{int(minute):02d}"
    assert int(env["RESTART_WINDOW_OPEN"]) < int(env["RESTART_WINDOW_CLOSE"])

    scheduler_source = (REPO_ROOT / "ingestion" / "scheduler.py").read_text(encoding="utf-8")
    weekly_group = re.search(
        r'schedule\.every\(\)\.sunday\.at\("(\d\d):(\d\d)"\)\.do\(run_pull_group, "weekly"',
        scheduler_source,
    )
    assert weekly_group, (
        "the Sunday weekly pull group is no longer registered the way this test reads it; "
        "re-check the restart window against the scheduler's Sunday jobs"
    )
    assert int(env["RESTART_WINDOW_CLOSE"]) <= int(weekly_group.group(1) + weekly_group.group(2))

    plan_run = _step_named(_weekly_steps(), "decide")["run"]
    for name in ("RESTART_WINDOW_DOW", "RESTART_WINDOW_OPEN", "RESTART_WINDOW_CLOSE"):
        assert f'"${name}"' in plan_run, f"the plan script is not given {name}"


@pytest.mark.unit
def test_activation_shares_the_deploy_concurrency_group():
    """Same fixed group as deploy.yml, so the two never run at once, and a
    started run is never cancelled part-way."""
    deploy_group = _load(DEPLOY_YML)["concurrency"]
    job = _load(WEEKLY_YML)["jobs"]["activate"]
    assert job["concurrency"]["group"] == deploy_group["group"] == "deploy-grid-release"
    assert job["concurrency"]["cancel-in-progress"] is False
    assert deploy_group["cancel-in-progress"] is False
    assert job["runs-on"] == _load(DEPLOY_YML)["jobs"]["deploy"]["runs-on"]


@pytest.mark.unit
def test_waits_for_running_deploys_before_joining_the_group():
    """A concurrency group keeps one pending run: a run that joins while a
    deploy is running cancels a deploy already waiting. So the wait happens in
    a job outside the group, and the group is on the activation job alone."""
    workflow = _load(WEEKLY_YML)
    assert "concurrency" not in workflow, (
        "a workflow-level group would put the waiting job inside the group too"
    )
    wait = workflow["jobs"]["wait-for-deploys"]
    assert "concurrency" not in wait
    assert workflow["jobs"]["activate"]["needs"] == ["wait-for-deploys"]
    run = wait["steps"][0]["run"]
    assert "--workflow deploy.yml" in run
    assert 'select(.status != "completed")' in run
    assert "set -euo pipefail" in run and run.rstrip().endswith("exit 1")
    assert workflow["permissions"] == {"contents": "read", "actions": "read"}


@pytest.mark.unit
def test_builds_nothing_and_restarts_only_grid_scheduler():
    runs = "\n".join(
        step.get("run", "")
        for job in _load(WEEKLY_YML)["jobs"].values()
        for step in job["steps"]
    )
    for forbidden in (
        "deploy_release_swap",
        "deploy_build_hook",
        "deploy_release_rollback",
        "alembic",
        "pip install",
        "npm ",
        "check_systemd_unit_drift",
    ):
        assert forbidden not in runs, f"the weekly activation must not run {forbidden!r}"
    # Comment lines inside a script are not commands.
    commands = "\n".join(
        line for line in runs.splitlines() if not line.lstrip().startswith("#")
    )
    changed_units = set(
        re.findall(r"systemctl\s+(?:re)?(?:start|stop|load|enable|disable|kill)\S*\s+(\S+)", commands)
    )
    assert changed_units == {"grid-scheduler"}, changed_units
    assert re.findall(r"systemctl\s+(\S+)\s+grid-scheduler", commands).count("restart") == 1
    assert not re.search(r"systemctl\s+(start|stop|enable|disable|kill)\b", commands)


@pytest.mark.unit
def test_every_step_after_the_decision_is_behind_the_noop_guard():
    """When grid-scheduler already runs the live release the plan step prints
    action=noop and nothing else may run, except the failure reporter."""
    steps = _weekly_steps()
    plan_at = _index(steps, "decide")
    plan = steps[plan_at]
    assert plan["id"] == "plan"
    assert "if" not in plan
    assert "scripts/scheduler_weekly_activation_plan.sh" in plan["run"]
    assert '>> "$GITHUB_OUTPUT"' in plan["run"]
    assert "action=noop" in plan["run"] and "GITHUB_STEP_SUMMARY" in plan["run"], (
        "a no-op run must say so in the job summary"
    )
    for step in steps[:plan_at]:
        assert "run" not in step, f"{step} runs before the decision"
    after = steps[plan_at + 1 :]
    assert after, "nothing after the decision step"
    for step in after:
        condition = str(step.get("if"))
        if condition == "failure()":
            assert "systemctl restart" not in step["run"] and "sudo" not in step["run"]
            continue
        assert "steps.plan.outputs.action == 'activate'" in condition, (
            f"step {step.get('name')!r} has gate {condition!r}: it would run on a no-op"
        )


@pytest.mark.unit
def test_scheduled_path_goes_through_the_gate_script():
    steps = _weekly_steps()
    gate = _step_named(steps, "require explicit interruption acknowledgment")
    assert gate["if"] == ACTIVATE_ONLY
    # The same script, read from the same place, as the manual path's gate
    # step; only the argument differs.
    manual_gate = next(
        step
        for step in _deploy_steps()
        if "scripts/scheduler_activation_gate.sh" in step.get("run", "")
    )
    script_call = 'bash "$DEPLOY_PATH/scripts/scheduler_activation_gate.sh" '
    assert manual_gate["run"].startswith(script_call)
    assert manual_gate["run"] == script_call + '"${{ inputs.acknowledge_scheduler_interruption }}"'
    assert gate["run"] == script_call + "\"${{ github.event_name == 'schedule' }}\""
    assert _index(steps, "require explicit interruption acknowledgment") < _index(
        steps, "restart grid-scheduler"
    ), "the gate must run before the restart"


@pytest.mark.unit
@pytest.mark.parametrize(("rendered", "expected"), [("true", 0), ("false", 1)])
def test_gate_passes_only_for_the_schedule_event(rendered, expected):
    """`github.event_name == 'schedule'` renders as the literal true or false.
    The gate must refuse the false an added trigger would produce."""
    result = subprocess.run(
        ["bash", str(GATE_SCRIPT), rendered], capture_output=True, text=True, timeout=10
    )
    assert result.returncode == expected


@pytest.mark.unit
@pytest.mark.parametrize(
    "needle",
    [
        "restart grid-scheduler",
        "verify grid-scheduler runs the deployed tree",
        "verify effective pool config and clean initialization",
        "refresh runtime preservation record",
    ],
)
def test_restart_and_post_restart_checks_are_the_manual_paths_own(needle):
    """The scheduled path must not grow its own, weaker restart or checks.
    The manual path expects the commit it just deployed; the scheduled one
    expects the live release's own HEAD. Nothing else may differ."""
    manual = _step_named(_deploy_steps(), needle)
    weekly = _step_named(_weekly_steps(), needle)
    assert manual["if"] == MANUAL_ONLY
    assert weekly["if"] == ACTIVATE_ONLY
    assert WEEKLY_SHA not in manual["run"] and MANUAL_SHA not in weekly["run"]
    assert weekly["run"].replace(WEEKLY_SHA, MANUAL_SHA) == manual["run"], (
        f"'{needle}' differs between deploy.yml and the weekly workflow"
    )
    assert "set -euo pipefail" in weekly["run"]


@pytest.mark.unit
def test_shared_steps_keep_their_order_and_fail_the_run():
    steps = _weekly_steps()
    order = [
        _index(steps, "require explicit interruption acknowledgment"),
        _index(steps, "restart grid-scheduler"),
        _index(steps, "verify grid-scheduler runs the deployed tree"),
        _index(steps, "verify effective pool config and clean initialization"),
        _index(steps, "refresh runtime preservation record"),
    ]
    assert order == sorted(order)
    workflow = _load(WEEKLY_YML)
    for job in workflow["jobs"].values():
        assert "continue-on-error" not in job
        for step in job["steps"]:
            assert "continue-on-error" not in step, (
                f"step {step.get('name')!r} would hide a failed restart or check"
            )
    failure = _step_named(steps, "report failure")
    assert failure["if"] == "failure()"
    assert "::error::" in failure["run"] and "GITHUB_STEP_SUMMARY" in failure["run"]


# --------------------------------------------------------------------------
# 2. deploy.yml: a push never activates the scheduler
# --------------------------------------------------------------------------


@pytest.mark.unit
def test_deploy_workflow_has_no_schedule_trigger_and_activation_defaults_off():
    triggers = _triggers(_load(DEPLOY_YML))
    assert set(triggers) == {"push", "workflow_dispatch"}, (
        "deploy.yml builds and swaps a release on every run; it must not gain a schedule"
    )
    inputs = triggers["workflow_dispatch"]["inputs"]
    assert inputs["activate_scheduler"]["default"] is False
    assert inputs["acknowledge_scheduler_interruption"]["default"] is False


@pytest.mark.unit
def test_push_never_activates_the_scheduler():
    """On a push every `inputs.*` value is empty, so a step gated on exactly
    `inputs.activate_scheduler == true` cannot run. Every step in deploy.yml
    that restarts, gates, verifies or records a scheduler activation must
    carry exactly that gate: no `github.event_name == 'push'`, no do_restart."""
    touching = [
        step
        for step in _deploy_steps()
        if re.search(
            r"systemctl\s+\S*start\s+grid-scheduler"
            r"|scheduler_activation_gate\.sh"
            r"|deploy_refresh_runtime_preservation\.sh"
            r"|grid-scheduler-restart-ts"
            r"|grid-scheduler\.service\.d",
            step.get("run", ""),
        )
    ]
    names = {step["name"] for step in touching}
    assert {
        "Require explicit interruption acknowledgment",
        "Restart grid-scheduler (activate_scheduler only)",
        "Verify effective pool config and clean initialization",
        "Refresh runtime preservation record (activate_scheduler only)",
    } <= names, names
    for step in touching:
        assert step.get("if") == MANUAL_ONLY, (
            f"deploy.yml step {step['name']!r} has gate {step.get('if')!r}; a push "
            "or a routine do_restart must never reach a scheduler activation"
        )
    verify = _step_named(_deploy_steps(), "verify grid-scheduler runs the deployed tree")
    assert verify["if"] == MANUAL_ONLY


@pytest.mark.unit
def test_no_other_workflow_restarts_the_scheduler():
    """deploy.yml (manual, acknowledged) and the weekly workflow (schedule
    only) are the two places a workflow may restart grid-scheduler."""
    restarting = set()
    for path in sorted(WORKFLOWS.glob("*.y*ml")):
        text = path.read_text(encoding="utf-8")
        if re.search(r"systemctl\s+\S*start\s+grid-scheduler", text):
            restarting.add(path.name)
    assert restarting == {"deploy.yml", "scheduler-weekly-activation.yml"}


# --------------------------------------------------------------------------
# 3. scripts/scheduler_weekly_activation_plan.sh, run for real
# --------------------------------------------------------------------------

WINDOW = ("0", "0200", "0245")


def _epoch(day: int, hour: int, minute: int) -> str:
    return str(int(datetime(2026, 12, day, hour, minute, tzinfo=timezone.utc).timestamp()))


# 2026-12-20 is a Sunday.
IN_WINDOW = _epoch(20, 2, 10)


def _git(cwd: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.invalid",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.invalid",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_SYSTEM": os.devnull,
    }
    return subprocess.run(
        ["git", *args], cwd=cwd, env=env, check=True, capture_output=True, text=True, timeout=30
    ).stdout.strip()


class _Sandbox:
    """<root>/grid_release -> <root>/grid_release.releases/new, with `old` an
    ancestor of `new`, and one live process per directory to stand in for the
    scheduler."""

    def __init__(self, root: Path):
        self.root = Path(os.path.realpath(root))
        self.releases = self.root / "grid_release.releases"
        self.old = self.releases / "old"
        self.new = self.releases / "new"
        self.live = self.root / "grid_release"
        self.old.mkdir(parents=True)
        _git(self.old, "init", "-q", "-b", "main")
        (self.old / "f").write_text("1\n")
        _git(self.old, "add", "f")
        _git(self.old, "commit", "-q", "-m", "one")
        _git(self.releases, "clone", "-q", str(self.old), str(self.new))
        (self.new / "f").write_text("2\n")
        _git(self.new, "commit", "-q", "-am", "two")
        self.old_sha = _git(self.old, "rev-parse", "HEAD")
        self.new_sha = _git(self.new, "rev-parse", "HEAD")
        self.point_live_at(self.new)
        self._processes: list[subprocess.Popen] = []

    def point_live_at(self, target: Path) -> None:
        if self.live.is_symlink():
            self.live.unlink()
        self.live.symlink_to(target)

    def process_in(self, directory: Path) -> str:
        process = subprocess.Popen(["sleep", "120"], cwd=directory)
        self._processes.append(process)
        return str(process.pid)

    def plan(self, pid: str, *, state: str = "active", now: str = IN_WINDOW) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["bash", str(PLAN_SCRIPT), str(self.live), state, pid, *WINDOW, now],
            capture_output=True,
            text=True,
            timeout=30,
        )

    def close(self) -> None:
        for process in self._processes:
            process.kill()
            process.wait(timeout=10)


@pytest.fixture
def sandbox(tmp_path):
    box = _Sandbox(tmp_path)
    try:
        yield box
    finally:
        box.close()


def _outputs(result: subprocess.CompletedProcess) -> dict[str, str]:
    return dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)


@pytest.mark.unit
class TestWeeklyActivationPlan:
    def test_assumed_dates(self):
        assert datetime(2026, 12, 20, tzinfo=timezone.utc).strftime("%A") == "Sunday"

    def test_noop_when_the_scheduler_already_runs_the_live_release(self, sandbox):
        result = sandbox.plan(sandbox.process_in(sandbox.new))
        assert result.returncode == 0, result.stderr
        assert _outputs(result) == {
            "action": "noop",
            "live_release": str(sandbox.new),
            "live_sha": sandbox.new_sha,
            "scheduler_release": str(sandbox.new),
        }
        assert "already runs the live release" in result.stderr

    def test_noop_needs_no_window_and_ignores_an_unfinished_deploy_marker(self, sandbox):
        """Nothing is restarted on a no-op, so the restart-only checks do not
        apply: a late run that finds the scheduler current still succeeds."""
        (sandbox.releases / ".activation-in-progress").write_text("label=x swapped_at=y\n")
        result = sandbox.plan(sandbox.process_in(sandbox.new), now=_epoch(23, 15, 0))
        assert result.returncode == 0, result.stderr
        assert _outputs(result)["action"] == "noop"

    def test_noop_compares_resolved_paths_not_the_link(self, sandbox):
        """/proc/<pid>/cwd never reports a symlink, so the literal live link
        can never equal it (the 2026-09-22 verify bug). Both sides are
        resolved."""
        via_link = sandbox.root / "via-link"
        via_link.symlink_to(sandbox.new)
        result = sandbox.plan(sandbox.process_in(via_link))
        assert result.returncode == 0, result.stderr
        assert _outputs(result)["action"] == "noop"

    def test_activates_when_the_scheduler_runs_an_older_release(self, sandbox):
        result = sandbox.plan(sandbox.process_in(sandbox.old))
        assert result.returncode == 0, result.stderr
        assert _outputs(result) == {
            "action": "activate",
            "live_release": str(sandbox.new),
            "live_sha": sandbox.new_sha,
            "scheduler_release": str(sandbox.old),
        }

    @pytest.mark.parametrize(
        ("day", "hour", "minute", "allowed"),
        [
            (20, 2, 0, True),  # the cron minute
            (20, 2, 44, True),  # last minute of the window
            (20, 2, 45, False),  # the close is exclusive
            (20, 3, 0, False),  # the scheduler's own weekly group
            (20, 1, 59, False),  # before it opens
            (21, 2, 10, False),  # Monday: a run delayed by a day
            (19, 2, 10, False),  # Saturday
        ],
    )
    def test_restart_only_inside_the_window(self, sandbox, day, hour, minute, allowed):
        result = sandbox.plan(sandbox.process_in(sandbox.old), now=_epoch(day, hour, minute))
        if allowed:
            assert result.returncode == 0, result.stderr
            assert _outputs(result)["action"] == "activate"
        else:
            assert result.returncode == 1
            assert "action" not in _outputs(result)
            assert "outside the restart window" in result.stderr

    @pytest.mark.parametrize("state", ["inactive", "failed", "activating", "deactivating", ""])
    def test_never_starts_a_scheduler_that_is_not_running(self, sandbox, state):
        result = sandbox.plan(sandbox.process_in(sandbox.old), state=state)
        assert result.returncode == 1
        assert "action" not in _outputs(result)
        assert "not active" in result.stderr

    @pytest.mark.parametrize("pid", ["0", "", "abc"])
    def test_refuses_without_a_main_pid(self, sandbox, pid):
        result = sandbox.plan(pid)
        assert result.returncode == 1
        assert "action" not in _outputs(result)

    def test_refuses_when_a_deploy_did_not_finish(self, sandbox):
        (sandbox.releases / ".activation-in-progress").write_text("label=x swapped_at=y\n")
        result = sandbox.plan(sandbox.process_in(sandbox.old))
        assert result.returncode == 1
        assert "action" not in _outputs(result)
        assert ".activation-in-progress" in result.stderr

    def test_never_moves_the_scheduler_backwards(self, sandbox):
        """After a rollback the live release is older than the scheduler's.
        Moving a writer back is a separate decision, never this run's."""
        sandbox.point_live_at(sandbox.old)
        result = sandbox.plan(sandbox.process_in(sandbox.new))
        assert result.returncode == 1
        assert "action" not in _outputs(result)
        assert "only moves the scheduler forward" in result.stderr

    def test_refuses_a_scheduler_outside_any_checkout(self, sandbox):
        elsewhere = sandbox.root / "elsewhere"
        elsewhere.mkdir()
        result = sandbox.plan(sandbox.process_in(elsewhere))
        assert result.returncode == 1
        assert "action" not in _outputs(result)

    def test_refuses_a_live_link_outside_the_release_root(self, sandbox):
        outside = sandbox.root / "outside"
        _git(sandbox.root, "clone", "-q", str(sandbox.new), str(outside))
        sandbox.point_live_at(outside)
        result = sandbox.plan(sandbox.process_in(sandbox.old))
        assert result.returncode == 1
        assert "action" not in _outputs(result)
        assert "not a direct child" in result.stderr

    def test_refuses_a_missing_live_link(self, sandbox):
        sandbox.live.unlink()
        result = sandbox.plan(sandbox.process_in(sandbox.old))
        assert result.returncode == 1
        assert "action" not in _outputs(result)

    def test_usage_error_is_not_a_decision(self, sandbox):
        result = subprocess.run(
            ["bash", str(PLAN_SCRIPT), str(sandbox.live), "active"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == 2
        assert result.stdout == ""

    def test_reads_only(self, sandbox):
        """The plan script decides; it must not restart or write anything."""
        source = PLAN_SCRIPT.read_text(encoding="utf-8")
        commands = "\n".join(
            line for line in source.splitlines() if not line.lstrip().startswith("#")
        )
        assert "systemctl" not in commands
        assert not re.search(r"\b(tee|rm|mv|cp|mkdir|touch)\b", commands)
        before = sorted(p.name for p in sandbox.releases.iterdir())
        sandbox.plan(sandbox.process_in(sandbox.old))
        assert sorted(p.name for p in sandbox.releases.iterdir()) == before
