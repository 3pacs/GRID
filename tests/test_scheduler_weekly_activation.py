"""The weekly grid-scheduler activation: proof-only now, and what it must never be.

A merge to main deploys a new release, but grid-scheduler keeps running the
release it was last activated onto until someone dispatches deploy.yml by hand
with ``activate_scheduler=true`` and ``acknowledge_scheduler_interruption=true``.
The owner approved one automatic activation on 2026-12-17 (Sunday 02:00 UTC,
onto the live release). ``.github/workflows/scheduler-weekly-activation.yml``
is where it runs, and in this change it runs proof-only: it reports what a
restart run would do and restarts nothing, because nothing the scheduler
exposes proves it is idle. Any activation still needs the manual dispatch.

Four groups of guards:

1. The weekly workflow: its cron, that the schedule is its only trigger, that
   it is proof-only with no idle proof configured, that it never enters the
   deploy concurrency group, that it builds nothing, and that its
   post-restart steps are deploy.yml's own.
2. deploy.yml: a push never activates the scheduler, and that file has no
   schedule trigger.
3. ``scripts/scheduler_weekly_activation_plan.sh`` (the read-only plan), run
   for real against Git checkouts and a live process in a temp directory,
   and ``scripts/scheduler_weekly_activation_deploy_queue.sh`` against a
   local stand-in for the API. A deploy that is queued, running or moving
   the live link makes the answer "busy / no proof", never a finding.
4. ``scripts/scheduler_weekly_activation_apply.sh`` (the mutation step), run
   for real with stand-ins for ``sudo``, ``systemctl`` and the clock: what
   changes between the plan and the mutation, and between the first write and
   the restart, must leave zero writes and zero restarts.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
APPLY_SCRIPT = REPO_ROOT / "scripts" / "scheduler_weekly_activation_apply.sh"
CHECKS_SCRIPT = REPO_ROOT / "scripts" / "scheduler_weekly_activation_checks.sh"
QUEUE_SCRIPT = REPO_ROOT / "scripts" / "scheduler_weekly_activation_deploy_queue.sh"

PLANNED_ONLY = "${{ steps.plan.outputs.action == 'activate' }}"
RESTARTED_ONLY = "${{ steps.apply.outputs.outcome == 'restarted' }}"
MANUAL_ONLY = "${{ inputs.activate_scheduler == true }}"
MANUAL_SHA = "${{ github.sha }}"
WEEKLY_SHA = "${{ steps.plan.outputs.live_sha }}"
DROPIN_PATH = "/etc/systemd/system/grid-scheduler.service.d/zz-release-worktree.conf"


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


def _commands(text: str) -> str:
    """Script text without its comment lines: comments are not commands."""
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))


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
def test_this_change_is_proof_only_and_restarts_need_a_reviewed_change():
    """Unattended restarts stay off until proof-only runs exist and an idle
    proof exists. The switch is two constants in the workflow file, so turning
    it on takes a pull request that also changes this test. Nothing outside
    the file (a repository variable, a secret, an input) can flip it."""
    workflow = _load(WEEKLY_YML)
    assert workflow["env"]["ACTIVATION_MODE"] == "proof-only"
    assert workflow["env"]["IDLE_PROOF_SCRIPT"] == "", (
        "no idle proof exists; naming one here is half of enabling restarts"
    )
    text = WEEKLY_YML.read_text(encoding="utf-8")
    for outside in ("vars.", "secrets.", "inputs.", "github.event.inputs"):
        assert outside not in _commands(text), f"the mode must not depend on {outside}"
    for job in workflow["jobs"].values():
        assert "ACTIVATION_MODE" not in (job.get("env") or {})
        for step in job["steps"]:
            assert "ACTIVATION_MODE" not in (step.get("env") or {})
            assert "IDLE_PROOF_SCRIPT" not in (step.get("env") or {})
    apply_run = _step_named(_weekly_steps(), "re-validate")["run"]
    assert '--mode "$ACTIVATION_MODE"' in apply_run
    assert '--idle-proof "$IDLE_PROOF_SCRIPT"' in apply_run


@pytest.mark.unit
def test_restart_window_opens_at_the_cron_minute_and_closes_before_the_weekly_group():
    """The window the scripts enforce has to describe the same slot as the
    cron, and close before the scheduler's own Sunday weekly pull group."""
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

    steps = _weekly_steps()
    plan_run = _step_named(steps, "plan (read-only")["run"]
    for name in ("RESTART_WINDOW_DOW", "RESTART_WINDOW_OPEN", "RESTART_WINDOW_CLOSE"):
        assert f'"${name}"' in plan_run, f"the plan script is not given {name}"
    apply_run = _step_named(steps, "re-validate")["run"]
    for option, name in (
        ("--window-dow", "RESTART_WINDOW_DOW"),
        ("--window-open", "RESTART_WINDOW_OPEN"),
        ("--window-close", "RESTART_WINDOW_CLOSE"),
    ):
        assert f'{option} "${name}"' in apply_run, f"the mutation step is not given {name}"


@pytest.mark.unit
def test_proof_only_never_enters_the_deployment_group():
    """A concurrency group keeps one running and one pending run, and a run
    that joins takes the pending place from whatever waits there. A proof run
    in deploy.yml's group could displace a waiting deploy, and no check made
    before joining can rule that out (a deploy can be queued between the check
    and the join). So no job of this workflow may be in that group, at the
    workflow level or its own."""
    deploy = _load(DEPLOY_YML)
    assert deploy["concurrency"] == {"group": "deploy-grid-release", "cancel-in-progress": False}
    deploy_group = deploy["concurrency"]["group"]

    workflow = _load(WEEKLY_YML)
    assert "concurrency" not in workflow, "a workflow-level group covers every job"
    assert list(workflow["jobs"]) == ["activate"]
    for job_name, job in workflow["jobs"].items():
        group = job["concurrency"]["group"]
        assert group == "scheduler-weekly-activation-proof", job_name
        assert deploy_group not in group and "${{" not in group, (
            f"job {job_name!r} must have a fixed group that is never the deploy group"
        )
        assert job["concurrency"]["cancel-in-progress"] is False
    assert deploy_group not in _commands(WEEKLY_YML.read_text(encoding="utf-8"))
    # Nothing here waits in front of the deploy queue either: no job to wait
    # in, and no polling loop over deploy runs.
    for job in workflow["jobs"].values():
        assert "needs" not in job
    assert "gh run" not in _commands(WEEKLY_YML.read_text(encoding="utf-8"))


@pytest.mark.unit
def test_outside_the_deploy_group_the_job_can_only_be_proof_only():
    """A job that is not serialized with deploys must not restart anything.
    The two constants keep the restart path off; a step ahead of the plan
    fails the run for any other mode, so flipping them is not enough. How a
    restart run is serialized belongs to the change that enables restarts."""
    workflow = _load(WEEKLY_YML)
    assert workflow["env"]["ACTIVATION_MODE"] == "proof-only"
    steps = _weekly_steps()
    guard = _step_named(steps, "refuse any mode but proof-only")
    assert guard["if"] == "${{ env.ACTIVATION_MODE != 'proof-only' }}"
    assert guard["run"].rstrip().endswith("exit 1")
    assert "::error::" in guard["run"]
    assert steps.index(guard) < _index(steps, "plan (read-only")
    assert "continue-on-error" not in guard


@pytest.mark.unit
def test_the_deploy_queue_is_read_not_waited_for():
    """The proof run cannot hold deploys off, so it asks: once before the
    plan, once more in the apply script after its own reads. A queue that
    cannot be read is "unknown", which the scripts treat as busy."""
    workflow = _load(WEEKLY_YML)
    assert workflow["permissions"] == {"contents": "read", "actions": "read"}
    steps = _weekly_steps()
    plan = _step_named(steps, "plan (read-only")
    assert plan["env"] == {"GH_TOKEN": "${{ github.token }}"}
    assert (
        'deploys="$(bash scripts/scheduler_weekly_activation_deploy_queue.sh || echo unknown)"'
        in plan["run"]
    )
    assert plan["run"].index("scheduler_weekly_activation_deploy_queue.sh") < plan["run"].index(
        "scheduler_weekly_activation_plan.sh"
    )
    assert '"$RESTART_WINDOW_CLOSE" "$deploys" > "$plan"' in plan["run"]
    # Busy is a successful run that says so, and stops there.
    busy_at = plan["run"].index('[ "$action" = "busy" ]')
    noop_at = plan["run"].index('[ "$action" = "noop" ]')
    assert busy_at < noop_at
    busy_branch = plan["run"][busy_at:noop_at]
    assert "Busy / no proof" in busy_branch and "GITHUB_STEP_SUMMARY" in busy_branch
    assert "exit" not in busy_branch
    apply_run = _step_named(steps, "re-validate")["run"]
    assert "--deploy-queue-probe scripts/scheduler_weekly_activation_deploy_queue.sh" in apply_run
    assert "outcome=busy" in apply_run

    probe = _commands(QUEUE_SCRIPT.read_text(encoding="utf-8"))
    assert "/actions/workflows/deploy.yml/runs" in probe
    assert not re.search(r"(-X|--request|--data|-d|--upload-file|-T)\b", probe), "one GET, nothing else"


@pytest.mark.unit
def test_builds_nothing_and_only_the_apply_script_can_restart():
    """No build, swap, migration or unit sync, and no service command in the
    workflow itself: the one restart the scheduled path can issue is
    grid-scheduler's, inside the apply script, after its checks."""
    runs = _commands(
        "\n".join(
            step.get("run", "")
            for job in _load(WEEKLY_YML)["jobs"].values()
            for step in job["steps"]
        )
    )
    for forbidden in (
        "deploy_release_swap",
        "deploy_build_hook",
        "deploy_release_rollback",
        "alembic",
        "pip install",
        "npm ",
        "check_systemd_unit_drift",
        "daemon-reload",
    ):
        assert forbidden not in runs, f"the weekly workflow must not run {forbidden!r}"
    assert not re.search(r"systemctl\s+(re)?(start|stop|load|enable|disable|kill)", runs)

    apply_commands = _commands(APPLY_SCRIPT.read_text(encoding="utf-8"))
    changed = re.findall(
        r"systemctl\s+((?:re)?(?:start|stop|load|enable|disable|kill)\S*)\s+(\S+)", apply_commands
    )
    assert changed == [("restart", "grid-scheduler")], changed
    for forbidden in ("alembic", "pip install", "npm ", "deploy_release_swap", "deploy_release_rollback"):
        assert forbidden not in apply_commands


@pytest.mark.unit
def test_every_step_after_the_plan_is_gated():
    """A no-op plan runs nothing else. Without a restart, no post-restart
    step runs: a proof-only run stops at the report."""
    steps = _weekly_steps()
    plan_at = _index(steps, "plan (read-only")
    plan = steps[plan_at]
    assert plan["id"] == "plan"
    assert "if" not in plan
    assert "scripts/scheduler_weekly_activation_plan.sh" in plan["run"]
    assert '>> "$GITHUB_OUTPUT"' in plan["run"]
    assert '"$action" = "noop"' in plan["run"] and "GITHUB_STEP_SUMMARY" in plan["run"], (
        "a no-op run must say so in the job summary"
    )
    before = steps[:plan_at]
    assert [step.get("name") or step.get("uses") for step in before] == [
        "actions/checkout@v7",
        "Refuse any mode but proof-only",
    ], "nothing else may run before the plan"

    apply_at = _index(steps, "re-validate")
    apply = steps[apply_at]
    assert apply["id"] == "apply"
    assert apply["if"] == PLANNED_ONLY
    assert "scripts/scheduler_weekly_activation_apply.sh" in apply["run"]
    for step in steps[plan_at + 1 : apply_at]:
        assert step["if"] == PLANNED_ONLY
        assert "sudo" not in step["run"]
    after = steps[apply_at + 1 :]
    assert after
    for step in after:
        condition = str(step.get("if"))
        if condition == "failure()":
            assert "sudo" not in step["run"]
            continue
        assert "steps.apply.outputs.outcome == 'restarted'" in condition, (
            f"step {step.get('name')!r} has gate {condition!r}: it would run without a restart"
        )


@pytest.mark.unit
def test_mutation_step_is_given_the_plan_and_the_schedule_acknowledgement():
    """The apply script re-checks against what the plan saw, so it must be
    handed exactly that. The acknowledgement the gate script receives is
    whether this run is the approved schedule event, nothing else."""
    apply = _step_named(_weekly_steps(), "re-validate")
    assert apply["env"] == {
        "LIVE_RELEASE": "${{ steps.plan.outputs.live_release }}",
        "LIVE_SHA": "${{ steps.plan.outputs.live_sha }}",
        "SCHEDULER_PID": "${{ steps.plan.outputs.scheduler_pid }}",
        "ACKNOWLEDGED": "${{ github.event_name == 'schedule' }}",
        "GH_TOKEN": "${{ github.token }}",
    }
    for fragment in (
        '--deploy-path "$DEPLOY_PATH"',
        '--live-release "$LIVE_RELEASE"',
        '--live-sha "$LIVE_SHA"',
        '--scheduler-pid "$SCHEDULER_PID"',
        '--acknowledged "$ACKNOWLEDGED"',
        f"--dropin {DROPIN_PATH}",
        '--restart-ts-file "$RUNNER_TEMP/grid-scheduler-restart-ts"',
    ):
        assert fragment in apply["run"], fragment
    assert "set -euo pipefail" in apply["run"] and 'exit "$rc"' in apply["run"]
    # The same gate script as the manual path, consulted inside the apply
    # script (the behaviour is exercised in TestWeeklyActivationApply).
    assert "scheduler_activation_gate.sh" in _commands(APPLY_SCRIPT.read_text(encoding="utf-8"))
    manual_gate = [
        step for step in _deploy_steps() if "scripts/scheduler_activation_gate.sh" in step.get("run", "")
    ]
    assert len(manual_gate) == 1


@pytest.mark.unit
def test_apply_writes_the_same_drop_in_as_the_manual_path():
    """The scheduled path has its own mutation script because it needs checks
    the manual path does not have. What it writes must still be what the
    manual step writes: the same file, the same content, the same reload."""
    manual = _step_named(_deploy_steps(), "restart grid-scheduler")["run"]
    apply_text = APPLY_SCRIPT.read_text(encoding="utf-8")
    assert f"DROPIN={DROPIN_PATH}" in manual
    assert """printf '%s\\n' '[Service]' "WorkingDirectory=$SCHEDULER_RELEASE" | sudo tee "$DROPIN" >/dev/null""" in manual
    assert """printf '%s\\n' '[Service]' "WorkingDirectory=$EXPECT_LIVE" | sudo tee "$DROPIN" >/dev/null""" in apply_text
    for shared in (
        'sudo cp -a "$DROPIN" "$BACKUP"',
        'BACKUP="${DROPIN}.bak-$(date -u +%Y%m%dT%H%M%SZ)"',
        "sudo systemctl daemon-reload",
        "sudo systemctl restart grid-scheduler",
    ):
        assert shared in manual and shared in apply_text, shared
    assert '"$RUNNER_TEMP/grid-scheduler-restart-ts"' in manual


@pytest.mark.unit
@pytest.mark.parametrize(
    "needle",
    [
        "verify grid-scheduler runs the deployed tree",
        "verify effective pool config and clean initialization",
        "refresh runtime preservation record",
    ],
)
def test_post_restart_checks_are_the_manual_paths_own(needle):
    """The scheduled path must not grow its own, weaker checks. The manual
    path expects the commit it just deployed; the scheduled one expects the
    live release's own HEAD. Nothing else may differ."""
    manual = _step_named(_deploy_steps(), needle)
    weekly = _step_named(_weekly_steps(), needle)
    assert manual["if"] == MANUAL_ONLY
    assert weekly["if"] == RESTARTED_ONLY
    assert WEEKLY_SHA not in manual["run"] and MANUAL_SHA not in weekly["run"]
    assert weekly["run"].replace(WEEKLY_SHA, MANUAL_SHA) == manual["run"], (
        f"'{needle}' differs between deploy.yml and the weekly workflow"
    )
    assert "set -euo pipefail" in weekly["run"]


@pytest.mark.unit
def test_steps_keep_their_order_and_fail_the_run():
    steps = _weekly_steps()
    order = [
        _index(steps, "plan (read-only"),
        _index(steps, "re-validate"),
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


@pytest.mark.unit
def test_no_rollback_anywhere_on_the_scheduled_path():
    """A failed restart or a failed check is reported, not undone. The apply
    script takes back only its own drop-in write, and only before the restart
    was issued (see TestWeeklyActivationApply)."""
    text = _commands(WEEKLY_YML.read_text(encoding="utf-8")) + _commands(
        APPLY_SCRIPT.read_text(encoding="utf-8")
    )
    assert "deploy_release_rollback" not in text
    assert ".previous-release" not in text
    apply_commands = _commands(APPLY_SCRIPT.read_text(encoding="utf-8"))
    restart_at = apply_commands.index("sudo systemctl restart grid-scheduler")
    pending_cleared_at = apply_commands.rindex("PENDING=0", 0, restart_at)
    between = apply_commands[pending_cleared_at:restart_at]
    assert "withdraw_dropin" not in between
    assert "withdraw_dropin" not in apply_commands[restart_at:], (
        "nothing may be undone once the restart is issued"
    )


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
            r"|scheduler_weekly_activation"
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
    assert "scheduler_weekly_activation" not in _commands(DEPLOY_YML.read_text(encoding="utf-8"))


@pytest.mark.unit
def test_no_other_workflow_can_restart_the_scheduler():
    """deploy.yml (manual, acknowledged) restarts it in a step of its own; the
    weekly workflow (schedule only) is the one caller of the apply script."""
    restarting, applying = set(), set()
    for path in sorted(WORKFLOWS.glob("*.y*ml")):
        commands = _commands(path.read_text(encoding="utf-8"))
        if re.search(r"systemctl\s+\S*start\s+grid-scheduler", commands):
            restarting.add(path.name)
        if "scheduler_weekly_activation_apply" in commands:
            applying.add(path.name)
    assert restarting == {"deploy.yml"}
    assert applying == {"scheduler-weekly-activation.yml"}


# --------------------------------------------------------------------------
# Sandbox shared by groups 3 and 4
# --------------------------------------------------------------------------

WINDOW = ("0", "0200", "0245")


def _epoch(day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(2026, 12, day, hour, minute, second, tzinfo=timezone.utc).timestamp())


# 2026-12-20 is a Sunday.
IN_WINDOW = _epoch(20, 2, 10)

SYSTEMCTL_STAND_IN = """#!/usr/bin/env bash
# Stand-in for systemctl: answers from files, records every call, and applies
# a drop-in to the "effective" working directory on daemon-reload the way
# systemd would. Files with several lines are read one line per call, and the
# last line repeats: that is how a value changes between two checks.
d={shim}
echo "$*" >> "$d/systemctl.log"
pop() {{
  head -n 1 "$1"
  if [ "$(wc -l < "$1")" -gt 1 ]; then sed -i 1d "$1"; fi
}}
case "$1" in
  is-active) pop "$d/state" ;;
  show)
    case "$*" in
      *MainPID*) pop "$d/pid" ;;
      *WorkingDirectory*) cat "$d/effective-workdir" ;;
    esac ;;
  daemon-reload)
    if [ -e "$d/fail-next-daemon-reload" ]; then rm "$d/fail-next-daemon-reload"; exit 1; fi
    if [ -f "{dropin}" ]; then
      sed -n 's/^WorkingDirectory=//p' "{dropin}" > "$d/effective-workdir"
    else
      cp "$d/base-workdir" "$d/effective-workdir"
    fi ;;
  restart)
    if [ -e "$d/fail-restart" ]; then exit 1; fi ;;
esac
"""

SUDO_STAND_IN = """#!/usr/bin/env bash
# Stand-in for sudo: records the call, then runs it unprivileged.
echo "$*" >> {shim}/sudo.log
[ "$1" = "-n" ] && shift
exec "$@"
"""

DATE_STAND_IN = """#!/usr/bin/env bash
# Stand-in for date: `date -u +%s` reads the test's clock, one line per call
# (the last line repeats). Every other form goes to the real date.
if [ "$*" = "-u +%s" ]; then
  head -n 1 {shim}/clock
  if [ "$(wc -l < {shim}/clock)" -gt 1 ]; then sed -i 1d {shim}/clock; fi
else
  exec {real_date} "$@"
fi
"""

QUEUE_PROBE_STAND_IN = """#!/usr/bin/env bash
# Stand-in for the deploy-queue read: prints the next line of the file (the
# last one repeats). A line saying "fail" is a read that did not work.
answer="$(head -n 1 {shim}/deploy-queue)"
if [ "$(wc -l < {shim}/deploy-queue)" -gt 1 ]; then sed -i 1d {shim}/deploy-queue; fi
echo probe >> {shim}/deploy-queue.log
if [ "$answer" = "fail" ]; then exit 1; fi
echo "$answer"
"""

IDLE_PROOF_STAND_IN = """#!/usr/bin/env bash
# Stand-in idle proof: exits with the next status in the file (the last one
# repeats), and records the PID it was asked about.
echo "$1" >> {shim}/idle-proof.log
status="$(head -n 1 {shim}/idle-status)"
if [ "$(wc -l < {shim}/idle-status)" -gt 1 ]; then sed -i 1d {shim}/idle-status; fi
exit "$status"
"""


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


def _lines(*values: object) -> str:
    return "".join(f"{value}\n" for value in values)


class _Sandbox:
    """<root>/grid_release -> <root>/grid_release.releases/new, with `old` an
    ancestor of `new`; one live process per directory to stand in for the
    scheduler; and a fake host: a unit drop-in directory plus stand-ins for
    sudo, systemctl and the clock on PATH."""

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

        # The fake host.
        self.shim = self.root / "shim"
        self.shim.mkdir()
        self.unit_dir = self.root / "etc" / "grid-scheduler.service.d"
        self.unit_dir.mkdir(parents=True)
        self.dropin = self.unit_dir / "zz-release-worktree.conf"
        self.prior_dropin = f"[Service]\nWorkingDirectory={self.old}\n"
        self.dropin.write_text(self.prior_dropin)
        self.restart_ts = self.root / "runner-temp" / "grid-scheduler-restart-ts"
        self.restart_ts.parent.mkdir()
        self.summary = self.root / "summary.md"
        self.idle_proof = self.root / "idle-proof.sh"
        self.queue_probe = self.root / "deploy-queue.sh"
        stand_ins = {
            "systemctl": SYSTEMCTL_STAND_IN,
            "sudo": SUDO_STAND_IN,
            "date": DATE_STAND_IN,
        }
        for name, body in stand_ins.items():
            path = self.shim / name
            path.write_text(
                body.format(shim=self.shim, dropin=self.dropin, real_date=shutil.which("date"))
            )
            path.chmod(0o755)
        self.idle_proof.write_text(IDLE_PROOF_STAND_IN.format(shim=self.shim))
        self.queue_probe.write_text(QUEUE_PROBE_STAND_IN.format(shim=self.shim))
        self.set_queue(0)
        (self.shim / "base-workdir").write_text(_lines(self.old))
        (self.shim / "effective-workdir").write_text(_lines(self.old))
        self.set_state("active")
        self.set_clock(IN_WINDOW)
        self.set_idle(0)
        self.before = self.host_files()

    # -- the world -------------------------------------------------------
    def point_live_at(self, target: Path) -> None:
        if self.live.is_symlink():
            self.live.unlink()
        self.live.symlink_to(target)

    def process_in(self, directory: Path) -> str:
        process = subprocess.Popen(["sleep", "120"], cwd=directory)
        self._processes.append(process)
        return str(process.pid)

    def set_state(self, *states: str) -> None:
        (self.shim / "state").write_text(_lines(*states))

    def set_pid(self, *pids: object) -> None:
        (self.shim / "pid").write_text(_lines(*pids))

    def set_clock(self, *epochs: int) -> None:
        (self.shim / "clock").write_text(_lines(*epochs))

    def set_idle(self, *statuses: int) -> None:
        (self.shim / "idle-status").write_text(_lines(*statuses))

    def set_queue(self, *answers: object) -> None:
        """What the deploy-queue stand-in prints, one answer per read."""
        (self.shim / "deploy-queue").write_text(_lines(*answers))

    def newer_release(self) -> Path:
        """A third release, one commit past `new`: what a deploy would swap in."""
        newer = self.releases / "newer"
        _git(self.releases, "clone", "-q", str(self.new), str(newer))
        (newer / "f").write_text("3\n")
        _git(newer, "commit", "-q", "-am", "three")
        return newer

    # -- the scripts -----------------------------------------------------
    def plan(
        self,
        pid: str,
        *,
        state: str = "active",
        now: int = IN_WINDOW,
        deploys: object = 0,
        path_prefix: Path | None = None,
    ) -> subprocess.CompletedProcess:
        env = dict(os.environ)
        if path_prefix is not None:
            env["PATH"] = f"{path_prefix}{os.pathsep}{env['PATH']}"
        return subprocess.run(
            ["bash", str(PLAN_SCRIPT), str(self.live), state, pid, *WINDOW, str(deploys), str(now)],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def planned(self, *, now: int = IN_WINDOW) -> dict[str, str]:
        """A scheduler on the old release, and a plan that says: activate."""
        pid = self.process_in(self.old)
        self.set_pid(pid)
        result = self.plan(pid, now=now)
        assert result.returncode == 0, result.stderr
        plan = _outputs(result)
        assert plan["action"] == "activate"
        return plan

    def apply(
        self,
        plan: dict[str, str],
        *,
        mode: str,
        acknowledged: str = "true",
        idle_proof: object = "default",
        queue_probe: object = "default",
    ) -> subprocess.CompletedProcess:
        proof = str(self.idle_proof) if idle_proof == "default" else str(idle_proof or "")
        probe = str(self.queue_probe) if queue_probe == "default" else str(queue_probe or "")
        return subprocess.run(
            [
                "bash", str(APPLY_SCRIPT),
                "--mode", mode,
                "--deploy-path", str(self.live),
                "--live-release", plan["live_release"],
                "--live-sha", plan["live_sha"],
                "--scheduler-pid", plan["scheduler_pid"],
                "--window-dow", WINDOW[0],
                "--window-open", WINDOW[1],
                "--window-close", WINDOW[2],
                "--acknowledged", acknowledged,
                "--dropin", str(self.dropin),
                "--restart-ts-file", str(self.restart_ts),
                "--idle-proof", proof,
                "--deploy-queue-probe", probe,
                "--summary-file", str(self.summary),
            ],
            env={**os.environ, "PATH": f"{self.shim}{os.pathsep}{os.environ['PATH']}"},
            capture_output=True,
            text=True,
            timeout=60,
        )  # fmt: skip

    # -- what happened on the fake host ------------------------------------
    def host_files(self) -> dict[str, bytes]:
        """Every file a mutation could create or change: the unit directory
        and the runner's restart timestamp."""
        found = {}
        for base in (self.root / "etc", self.restart_ts.parent):
            for path in sorted(base.rglob("*")):
                if path.is_file():
                    found[str(path.relative_to(self.root))] = path.read_bytes()
        return found

    def _log(self, name: str) -> list[str]:
        path = self.shim / name
        return path.read_text().splitlines() if path.exists() else []

    def sudo_calls(self) -> list[str]:
        return self._log("sudo.log")

    def service_changes(self) -> list[str]:
        """systemctl calls that change something (is-active and show only read)."""
        return [line for line in self._log("systemctl.log") if line.split()[0] not in ("is-active", "show")]

    def restarts(self) -> list[str]:
        return [line for line in self._log("systemctl.log") if line.split()[0] in ("restart", "start", "stop")]

    def effective_workdir(self) -> str:
        return (self.shim / "effective-workdir").read_text().strip()

    def assert_zero_writes_and_zero_restarts(self) -> None:
        assert self.sudo_calls() == [], "nothing may be attempted with sudo"
        assert self.service_changes() == [], "no daemon-reload, no restart"
        assert self.host_files() == self.before, "no file on the host may change"
        assert not self.restart_ts.exists()
        assert self.effective_workdir() == str(self.old)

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


# --------------------------------------------------------------------------
# 3. scripts/scheduler_weekly_activation_plan.sh, run for real
# --------------------------------------------------------------------------


@pytest.mark.unit
class TestWeeklyActivationPlan:
    def test_assumed_dates(self):
        assert datetime(2026, 12, 20, tzinfo=timezone.utc).strftime("%A") == "Sunday"

    def test_noop_when_the_scheduler_already_runs_the_live_release(self, sandbox):
        pid = sandbox.process_in(sandbox.new)
        result = sandbox.plan(pid)
        assert result.returncode == 0, result.stderr
        assert _outputs(result) == {
            "action": "noop",
            "live_release": str(sandbox.new),
            "live_sha": sandbox.new_sha,
            "scheduler_release": str(sandbox.new),
            "scheduler_pid": pid,
        }
        assert "already runs the live release" in result.stderr

    def test_noop_needs_no_window(self, sandbox):
        """Nothing is restarted on a no-op, so the restart window does not
        apply: a late run that finds the scheduler current still succeeds."""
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
        pid = sandbox.process_in(sandbox.old)
        result = sandbox.plan(pid)
        assert result.returncode == 0, result.stderr
        assert _outputs(result) == {
            "action": "activate",
            "live_release": str(sandbox.new),
            "live_sha": sandbox.new_sha,
            "scheduler_release": str(sandbox.old),
            "scheduler_pid": pid,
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
    def test_plans_a_restart_only_inside_the_window(self, sandbox, day, hour, minute, allowed):
        result = sandbox.plan(sandbox.process_in(sandbox.old), now=_epoch(day, hour, minute))
        if allowed:
            assert result.returncode == 0, result.stderr
            assert _outputs(result)["action"] == "activate"
        else:
            assert result.returncode == 1
            assert _outputs(result)["action"] == "refuse"
            assert "outside the restart window" in _outputs(result)["reason"]

    @pytest.mark.parametrize("state", ["inactive", "failed", "activating", "deactivating", ""])
    def test_never_plans_to_start_a_scheduler_that_is_not_running(self, sandbox, state):
        result = sandbox.plan(sandbox.process_in(sandbox.old), state=state)
        assert result.returncode == 1
        assert _outputs(result)["action"] == "refuse"
        assert "not active" in _outputs(result)["reason"]

    @pytest.mark.parametrize("pid", ["0", "", "abc"])
    def test_refuses_without_a_main_pid(self, sandbox, pid):
        result = sandbox.plan(pid)
        assert result.returncode == 1
        assert _outputs(result)["action"] == "refuse"

    # -- busy / no proof ---------------------------------------------------

    @pytest.mark.parametrize("where", ["old", "new"])
    @pytest.mark.parametrize(
        ("deploys", "expected"),
        [
            (1, "1 deploy run(s) queued or in progress"),
            (3, "3 deploy run(s) queued or in progress"),
            ("unknown", "the deploy queue could not be read"),
            ("", "the deploy queue could not be read"),
            ("0 0", "the deploy queue could not be read"),
        ],
    )
    def test_a_queued_or_running_deploy_is_busy_not_a_finding(self, sandbox, where, deploys, expected):
        """The handoff case: the queue was empty a moment ago and a deploy is
        queued now. Whatever the host shows is about to change, so the plan
        says neither "current" nor "behind". Busy is a successful answer."""
        result = sandbox.plan(sandbox.process_in(getattr(sandbox, where)), deploys=deploys)
        assert result.returncode == 0, result.stderr
        outputs = _outputs(result)
        assert outputs["action"] == "busy"
        assert expected in outputs["reason"]
        assert "::error::" not in result.stderr

    @pytest.mark.parametrize("where", ["old", "new"])
    def test_an_unfinished_deploy_marker_is_busy(self, sandbox, where):
        (sandbox.releases / ".activation-in-progress").write_text("label=x swapped_at=y\nsecond line\n")
        result = sandbox.plan(sandbox.process_in(getattr(sandbox, where)))
        assert result.returncode == 0, result.stderr
        outputs = _outputs(result)
        assert outputs["action"] == "busy"
        assert ".activation-in-progress" in outputs["reason"]
        assert "second line" not in result.stdout, "the reason must stay one output line"

    @pytest.mark.parametrize("where", ["old", "new"])
    @pytest.mark.parametrize("change", ["link", "commit", "marker"])
    def test_a_deploy_that_moves_the_live_release_between_two_reads_is_busy(self, sandbox, where, change):
        """A deploy the queue read did not see swaps the live link, or commits
        to it, or leaves its marker, while the plan is between its first and
        its last read. The plan compares the two reads and says busy; it does
        not report a no-op or an activation built from half of each."""
        newer = sandbox.newer_release()
        marker = sandbox.releases / ".activation-in-progress"
        moves = {
            "link": f"ln -sfn {newer} {sandbox.live}",
            "commit": (
                f"git -C {sandbox.new} -c user.name=t -c user.email=t@example.invalid "
                "commit -q --allow-empty -m moved"
            ),
            "marker": f"echo label=x > {marker}",
        }
        # The plan reads the scheduler's working directory through
        # `sudo -n readlink` between its two reads of the live release: this
        # stand-in makes the deploy's move at exactly that point.
        moving = sandbox.root / "moving-bin"
        moving.mkdir()
        (moving / "sudo").write_text(
            f'#!/usr/bin/env bash\n{moves[change]}\n[ "$1" = "-n" ] && shift\nexec "$@"\n'
        )
        (moving / "sudo").chmod(0o755)
        result = sandbox.plan(sandbox.process_in(getattr(sandbox, where)), path_prefix=moving)
        assert result.returncode == 0, result.stderr
        outputs = _outputs(result)
        assert outputs["action"] == "busy", outputs
        expected = ".activation-in-progress" if change == "marker" else "changed while this run read it"
        assert expected in outputs["reason"]

    def test_never_moves_the_scheduler_backwards(self, sandbox):
        """After a rollback the live release is older than the scheduler's.
        Moving a writer back is a separate decision, never this run's."""
        sandbox.point_live_at(sandbox.old)
        result = sandbox.plan(sandbox.process_in(sandbox.new))
        assert result.returncode == 1
        assert _outputs(result)["action"] == "refuse"
        assert "only moves the scheduler forward" in _outputs(result)["reason"]

    def test_refuses_a_scheduler_outside_any_checkout(self, sandbox):
        elsewhere = sandbox.root / "elsewhere"
        elsewhere.mkdir()
        result = sandbox.plan(sandbox.process_in(elsewhere))
        assert result.returncode == 1
        assert _outputs(result)["action"] == "refuse"

    def test_refuses_a_live_link_outside_the_release_root(self, sandbox):
        outside = sandbox.root / "outside"
        _git(sandbox.root, "clone", "-q", str(sandbox.new), str(outside))
        sandbox.point_live_at(outside)
        result = sandbox.plan(sandbox.process_in(sandbox.old))
        assert result.returncode == 1
        assert "not a direct child" in _outputs(result)["reason"]

    def test_refuses_a_missing_live_link(self, sandbox):
        sandbox.live.unlink()
        result = sandbox.plan(sandbox.process_in(sandbox.old))
        assert result.returncode == 1
        assert _outputs(result)["action"] == "refuse"

    def test_usage_error_is_not_a_decision(self, sandbox):
        result = subprocess.run(
            ["bash", str(PLAN_SCRIPT), str(sandbox.live), "active"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == 2
        assert result.stdout == ""

    def test_the_plan_and_the_shared_checks_only_read(self, sandbox):
        for script in (PLAN_SCRIPT, CHECKS_SCRIPT, QUEUE_SCRIPT):
            commands = _commands(script.read_text(encoding="utf-8"))
            assert "systemctl" not in commands, script.name
            assert not re.search(r"\b(tee|rm|mv|cp|mkdir|touch)\b", commands), script.name
            assert not re.search(r"\bsudo\b(?! -n readlink)", commands), script.name
        sandbox.plan(sandbox.process_in(sandbox.old))
        assert sandbox.host_files() == sandbox.before


# --------------------------------------------------------------------------
# 3b. scripts/scheduler_weekly_activation_deploy_queue.sh, against a stand-in
# --------------------------------------------------------------------------


class _DeployApi:
    """A local stand-in for the one API route the deploy-queue read uses."""

    def __init__(self) -> None:
        self.statuses: list[str] = []
        self.http_status = 200
        self.body: str | None = None
        self.requests: list[tuple[str, str, str | None]] = []
        self.url = ""

    def payload(self) -> bytes:
        if self.body is not None:
            return self.body.encode()
        return json.dumps({"workflow_runs": [{"status": status} for status in self.statuses]}).encode()


@pytest.fixture
def deploy_api():
    api = _DeployApi()

    class Handler(BaseHTTPRequestHandler):
        def _answer(self) -> None:
            api.requests.append((self.command, self.path, self.headers.get("Authorization")))
            body = api.payload()
            self.send_response(api.http_status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _answer

        def log_message(self, *args) -> None:  # keep test output quiet
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    api.url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        yield api
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def _queue_env(api_url: str, **extra: str) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if key not in ("GH_TOKEN", "GITHUB_TOKEN")}
    env.update(
        GH_TOKEN="test-token",
        GITHUB_REPOSITORY="example/repo",
        GITHUB_API_URL=api_url,
        no_proxy="127.0.0.1",
        NO_PROXY="127.0.0.1",
    )
    env.update(extra)
    return env


def _read_queue(env: dict[str, str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["bash", str(QUEUE_SCRIPT)], env=env, capture_output=True, text=True, timeout=60
    )


@pytest.mark.unit
class TestDeployQueueRead:
    @pytest.mark.parametrize(
        ("statuses", "count"),
        [
            ([], "0"),
            (["completed", "completed"], "0"),
            (["queued", "completed"], "1"),
            (["in_progress", "queued", "completed", "waiting", "pending", "requested"], "5"),
        ],
    )
    def test_counts_every_run_that_is_not_completed(self, deploy_api, statuses, count):
        deploy_api.statuses = statuses
        result = _read_queue(_queue_env(deploy_api.url))
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == count
        assert deploy_api.requests == [
            ("GET", "/repos/example/repo/actions/workflows/deploy.yml/runs?per_page=30", "Bearer test-token")
        ], "one GET of the deploy workflow's runs, nothing else"

    @pytest.mark.parametrize(
        "broken",
        ["http_500", "http_403", "not_json", "no_runs_key", "runs_not_a_list", "run_without_status"],
    )
    def test_a_queue_that_cannot_be_read_is_a_failure_never_zero(self, deploy_api, broken):
        if broken.startswith("http_"):
            deploy_api.http_status = int(broken.removeprefix("http_"))
        else:
            deploy_api.body = {
                "not_json": "<html>busy</html>",
                "no_runs_key": '{"message": "Not Found"}',
                "runs_not_a_list": '{"workflow_runs": {"status": "completed"}}',
                "run_without_status": '{"workflow_runs": [{"id": 1}]}',
            }[broken]
        result = _read_queue(_queue_env(deploy_api.url))
        assert result.returncode != 0
        assert result.stdout.strip() == ""

    def test_no_token_or_no_answer_is_a_failure(self, deploy_api):
        env = _queue_env(deploy_api.url)
        del env["GH_TOKEN"]
        result = _read_queue(env)
        assert result.returncode != 0 and result.stdout.strip() == ""
        assert deploy_api.requests == []
        result = _read_queue(_queue_env("http://127.0.0.1:1"))
        assert result.returncode != 0 and result.stdout.strip() == ""


@pytest.mark.unit
class TestThePlanStepItself:
    """The workflow's own plan step, run as written: the deploy-queue read,
    the plan script and what the step makes of the answer."""

    def _run(self, sandbox, api_url: str, where: str) -> tuple[subprocess.CompletedProcess, dict[str, str], str]:
        pid = sandbox.process_in(getattr(sandbox, where))
        sandbox.set_pid(pid)
        step = _step_named(_weekly_steps(), "plan (read-only")
        assert "${{" not in step["run"]
        github_output = sandbox.root / "github-output"
        workflow_env = {key: str(value) for key, value in _load(WEEKLY_YML)["env"].items()}
        workflow_env.update(
            DEPLOY_PATH=str(sandbox.live),
            RUNNER_TEMP=str(sandbox.restart_ts.parent),
            GITHUB_OUTPUT=str(github_output),
            GITHUB_STEP_SUMMARY=str(sandbox.summary),
        )
        env = _queue_env(api_url, **workflow_env)
        env["PATH"] = f"{sandbox.shim}{os.pathsep}{env['PATH']}"
        result = subprocess.run(
            ["bash", "-c", step["run"]], cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=60
        )
        outputs = dict(
            line.split("=", 1) for line in github_output.read_text().splitlines() if "=" in line
        )
        summary = sandbox.summary.read_text() if sandbox.summary.exists() else ""
        return result, outputs, summary

    @pytest.mark.parametrize("where", ["old", "new"])
    def test_a_deploy_in_the_queue_makes_the_step_report_busy_and_succeed(self, sandbox, deploy_api, where):
        deploy_api.statuses = ["queued", "in_progress", "completed"]
        result, outputs, summary = self._run(sandbox, deploy_api.url, where)
        assert result.returncode == 0, result.stderr
        assert outputs["action"] == "busy"
        assert "2 deploy run(s) queued or in progress" in outputs["reason"]
        assert "**Busy / no proof:**" in summary
        assert "No-op" not in summary and "is behind" not in summary
        assert "::notice::busy / no proof" in result.stdout
        assert "::warning::" not in result.stdout and "::error::" not in result.stdout

    def test_an_unreadable_queue_makes_the_step_report_busy_and_succeed(self, sandbox):
        result, outputs, summary = self._run(sandbox, "http://127.0.0.1:1", "new")
        assert result.returncode == 0, result.stderr
        assert outputs["action"] == "busy"
        assert "could not be read" in outputs["reason"]
        assert "**Busy / no proof:**" in summary

    def test_an_empty_queue_lets_the_step_report_what_it_found(self, sandbox, deploy_api):
        result, outputs, summary = self._run(sandbox, deploy_api.url, "new")
        assert result.returncode == 0, result.stderr
        assert outputs["action"] == "noop"
        assert "**No-op:**" in summary
        sandbox.summary.unlink()
        result, outputs, summary = self._run(sandbox, deploy_api.url, "old")
        assert result.returncode == 0, result.stderr
        assert outputs["action"] == "activate"
        assert "Mode: proof-only" in summary


# --------------------------------------------------------------------------
# 4. scripts/scheduler_weekly_activation_apply.sh, run for real
# --------------------------------------------------------------------------


@pytest.mark.unit
class TestWeeklyActivationApply:
    # -- proof-only ------------------------------------------------------

    def test_proof_only_with_no_idle_proof_reports_a_refusal_and_touches_nothing(self, sandbox):
        """This change's configuration: proof-only, no idle proof. The run
        succeeds, says a restart run would have refused, and names the idle
        check as the reason."""
        plan = sandbox.planned()
        result = sandbox.apply(plan, mode="proof-only", idle_proof=None)
        assert result.returncode == 0, result.stderr
        outputs = _outputs(result)
        assert outputs["mode"] == "proof-only"
        assert outputs["outcome"] == "would-refuse"
        assert outputs["reasons"].startswith("idle: not proven")
        sandbox.assert_zero_writes_and_zero_restarts()
        report = sandbox.summary.read_text()
        for check in ("window", "live", "scheduler", "marker", "gate"):
            assert f"- {check}: **ok**" in report, report
        assert "- idle: **REFUSED**" in report
        assert "Nothing was written or restarted" in report

    def test_proof_only_never_writes_even_when_every_check_holds(self, sandbox):
        plan = sandbox.planned()
        result = sandbox.apply(plan, mode="proof-only")
        assert result.returncode == 0, result.stderr
        assert _outputs(result)["outcome"] == "would-restart"
        assert _outputs(result)["reasons"] == ""
        sandbox.assert_zero_writes_and_zero_restarts()
        assert "would have restarted grid-scheduler" in sandbox.summary.read_text()

    def test_proof_only_reports_every_refusal_not_just_the_first(self, sandbox):
        plan = sandbox.planned()
        sandbox.set_clock(_epoch(20, 3, 5))
        sandbox.set_pid(999999)
        result = sandbox.apply(plan, mode="proof-only", acknowledged="false", idle_proof=None)
        assert result.returncode == 0, result.stderr
        outputs = _outputs(result)
        assert outputs["outcome"] == "would-refuse"
        for check in ("window:", "scheduler:", "gate:", "idle:"):
            assert check in outputs["reasons"], outputs["reasons"]
        sandbox.assert_zero_writes_and_zero_restarts()

    # -- proof-only: busy / no proof ---------------------------------------

    @pytest.mark.parametrize(
        ("answers", "expected"),
        [
            ((1,), "deploys: 1 deploy run(s) queued or in progress"),
            (("fail",), "deploys: the deploy queue could not be read"),
            (("",), "deploys: the deploy queue could not be read"),
        ],
    )
    def test_a_deploy_queued_during_the_handoff_is_busy(self, sandbox, answers, expected):
        """The queue was empty when the plan ran (the plan said: activate). A
        deploy is queued before this step reads the host. The proof run is
        not in the deploy group and cannot hold it off, so it reports busy,
        whatever the other checks say, and succeeds."""
        plan = sandbox.planned()
        sandbox.set_queue(*answers)
        result = sandbox.apply(plan, mode="proof-only")
        assert result.returncode == 0, result.stderr
        outputs = _outputs(result)
        assert outputs["outcome"] == "busy"
        assert outputs["reasons"].startswith(expected)
        sandbox.assert_zero_writes_and_zero_restarts()
        report = sandbox.summary.read_text()
        assert "Busy / no proof" in report
        assert "would have" not in report, "busy must not be dressed up as a finding"

    @pytest.mark.parametrize("probe", [None, "missing"])
    def test_without_a_working_queue_read_a_proof_run_is_busy(self, sandbox, probe):
        plan = sandbox.planned()
        queue_probe = sandbox.root / "no-such-probe.sh" if probe == "missing" else None
        result = sandbox.apply(plan, mode="proof-only", queue_probe=queue_probe)
        assert result.returncode == 0, result.stderr
        assert _outputs(result)["outcome"] == "busy"
        assert "could not be read" in _outputs(result)["reasons"]
        sandbox.assert_zero_writes_and_zero_restarts()

    @pytest.mark.parametrize("change", ["marker", "live_moved", "live_commit"])
    def test_a_live_release_that_moved_since_the_plan_is_busy(self, sandbox, change):
        """The queue reads empty both times, but the host shows a deploy went
        through or is half-way: the live link or its commit is not what the
        plan read, or the marker is there. Busy, not "would refuse"."""
        plan = sandbox.planned()
        if change == "marker":
            (sandbox.releases / ".activation-in-progress").write_text("label=x\n")
        elif change == "live_moved":
            sandbox.point_live_at(sandbox.newer_release())
        else:
            (sandbox.new / "f").write_text("3\n")
            _git(sandbox.new, "commit", "-q", "-am", "three")
        result = sandbox.apply(plan, mode="proof-only", idle_proof=None)
        assert result.returncode == 0, result.stderr
        outputs = _outputs(result)
        assert outputs["outcome"] == "busy"
        assert outputs["reasons"].startswith("marker:" if change == "marker" else "live:")
        assert "idle:" not in outputs["reasons"], "only what moved is reported as the reason"
        sandbox.assert_zero_writes_and_zero_restarts()

    def test_the_queue_is_read_after_the_host(self, sandbox):
        """Asked last: an answer taken before the host reads could be stale by
        the time they finish."""
        plan = sandbox.planned()
        result = sandbox.apply(plan, mode="proof-only")
        assert result.returncode == 0, result.stderr
        probe_at = (sandbox.shim / "deploy-queue.log").stat().st_mtime_ns
        host_at = (sandbox.shim / "systemctl.log").stat().st_mtime_ns
        assert probe_at >= host_at
        assert (sandbox.shim / "deploy-queue.log").read_text().splitlines() == ["probe"]

    def test_restart_mode_does_not_read_the_queue(self, sandbox):
        """How a restart run is serialized with deploys is not decided in
        this change; the probe is a proof-only read."""
        plan = sandbox.planned()
        sandbox.set_queue(5)
        result = sandbox.apply(plan, mode="restart")
        assert result.returncode == 0, result.stderr
        assert _outputs(result)["outcome"] == "restarted"
        assert not (sandbox.shim / "deploy-queue.log").exists()

    # -- restart: the path that is switched off --------------------------

    def test_restart_writes_the_drop_in_then_restarts_once(self, sandbox):
        plan = sandbox.planned()
        sandbox.set_clock(_epoch(20, 2, 10, 5), _epoch(20, 2, 10, 7))
        result = sandbox.apply(plan, mode="restart")
        assert result.returncode == 0, result.stderr
        outputs = _outputs(result)
        assert outputs["outcome"] == "restarted"
        assert outputs["dropin_withdrawn"] == "not-needed"
        assert sandbox.dropin.read_text() == f"[Service]\nWorkingDirectory={sandbox.new}\n"
        backups = list(sandbox.unit_dir.glob("zz-release-worktree.conf.bak-*"))
        assert len(backups) == 1 and backups[0].read_text() == sandbox.prior_dropin
        assert sandbox.service_changes() == ["daemon-reload", "restart grid-scheduler"]
        assert sandbox.effective_workdir() == str(sandbox.new)
        # The timestamp the post-restart check searches logs from: the clock
        # read at the restart boundary, never the plan's.
        assert sandbox.restart_ts.read_text() == f"{_epoch(20, 2, 10, 7)}\n"
        # The idle proof was asked twice, about the planned PID.
        assert (sandbox.shim / "idle-proof.log").read_text().splitlines() == [plan["scheduler_pid"]] * 2

    def test_first_activation_without_a_prior_drop_in(self, sandbox):
        sandbox.dropin.unlink()
        sandbox.before = sandbox.host_files()
        plan = sandbox.planned()
        result = sandbox.apply(plan, mode="restart")
        assert result.returncode == 0, result.stderr
        assert sandbox.dropin.read_text() == f"[Service]\nWorkingDirectory={sandbox.new}\n"
        assert list(sandbox.unit_dir.glob("*.bak-*")) == []
        assert sandbox.restarts() == ["restart grid-scheduler"]

    def test_restart_mode_alone_restarts_nothing_without_an_idle_proof(self, sandbox):
        """Flipping the mode is half the switch. With no idle proof the run
        refuses before any write, however good everything else looks."""
        plan = sandbox.planned()
        result = sandbox.apply(plan, mode="restart", idle_proof=None)
        assert result.returncode == 1
        outputs = _outputs(result)
        assert outputs["outcome"] == "refused"
        assert outputs["reasons"].startswith("idle: not proven")
        sandbox.assert_zero_writes_and_zero_restarts()

    # -- between the plan and the mutation -------------------------------

    def test_delayed_runner_crossing_the_window_close_after_the_plan(self, sandbox):
        """The plan is accepted at 02:44. The runner reaches the mutation step
        at 02:46. Nothing may be written: not the directory, not a backup,
        not the drop-in, not the timestamp."""
        plan = sandbox.planned(now=_epoch(20, 2, 44))
        sandbox.set_clock(_epoch(20, 2, 46))
        result = sandbox.apply(plan, mode="restart")
        assert result.returncode == 1
        outputs = _outputs(result)
        assert outputs["outcome"] == "refused"
        assert "window:" in outputs["reasons"] and "02:46:00 UTC" in outputs["reasons"]
        sandbox.assert_zero_writes_and_zero_restarts()

    @pytest.mark.parametrize(("slow_call", "wrote"), [(1, False), (2, True)])
    def test_window_closing_while_the_idle_proof_runs(self, sandbox, slow_call, wrote):
        """The idle proof may take up to a minute. The clock is read after it,
        so a proof that returns past the close cannot carry the run across:
        before the first write that is zero writes; at the restart boundary
        the drop-in is put back. Either way no restart."""
        plan = sandbox.planned(now=_epoch(20, 2, 44))
        sandbox.set_clock(_epoch(20, 2, 44, 30))
        slow_proof = sandbox.root / "slow-idle-proof.sh"
        slow_proof.write_text(
            "#!/usr/bin/env bash\n"
            f'echo "$1" >> {sandbox.shim}/idle-proof.log\n'
            f'if [ "$(wc -l < {sandbox.shim}/idle-proof.log)" -ge {slow_call} ]; then\n'
            f"  echo {_epoch(20, 2, 45, 10)} > {sandbox.shim}/clock\n"
            "fi\n"
            "exit 0\n"
        )
        result = sandbox.apply(plan, mode="restart", idle_proof=slow_proof)
        assert result.returncode == 1
        outputs = _outputs(result)
        assert "window:" in outputs["reasons"] and "02:45:10 UTC" in outputs["reasons"]
        assert sandbox.restarts() == []
        if wrote:
            assert outputs["outcome"] == "refused-at-restart-boundary"
            assert outputs["dropin_withdrawn"] == "yes"
            assert sandbox.dropin.read_text() == sandbox.prior_dropin
            assert sandbox.effective_workdir() == str(sandbox.old)
            assert not sandbox.restart_ts.exists()
        else:
            assert outputs["outcome"] == "refused"
            sandbox.assert_zero_writes_and_zero_restarts()

    def test_changed_pid_after_the_plan(self, sandbox):
        """Something restarted the scheduler after the plan. The plan was
        about a process that no longer exists."""
        plan = sandbox.planned()
        sandbox.set_pid(int(plan["scheduler_pid"]) + 1)
        result = sandbox.apply(plan, mode="restart")
        assert result.returncode == 1
        assert _outputs(result)["outcome"] == "refused"
        assert "not the pid" in _outputs(result)["reasons"]
        sandbox.assert_zero_writes_and_zero_restarts()

    def test_a_job_that_becomes_active_after_the_plan(self, sandbox):
        plan = sandbox.planned()
        sandbox.set_idle(1)
        result = sandbox.apply(plan, mode="restart")
        assert result.returncode == 1
        assert _outputs(result)["outcome"] == "refused"
        assert "idle: not proven" in _outputs(result)["reasons"]
        sandbox.assert_zero_writes_and_zero_restarts()

    @pytest.mark.parametrize(
        "change",
        ["stopped", "marker", "live_moved", "live_commit", "not_acknowledged", "idle_proof_missing"],
    )
    def test_every_other_change_after_the_plan_is_a_clean_skip(self, sandbox, change):
        plan = sandbox.planned()
        kwargs: dict[str, object] = {}
        expected = {
            "stopped": "scheduler:",
            "marker": "marker:",
            "live_moved": "live:",
            "live_commit": "live:",
            "not_acknowledged": "gate:",
            "idle_proof_missing": "idle:",
        }[change]
        if change == "stopped":
            sandbox.set_state("inactive")
        elif change == "marker":
            (sandbox.releases / ".activation-in-progress").write_text("label=x\n")
        elif change == "live_moved":
            newer = sandbox.releases / "newer"
            _git(sandbox.releases, "clone", "-q", str(sandbox.new), str(newer))
            sandbox.point_live_at(newer)
        elif change == "live_commit":
            (sandbox.new / "f").write_text("3\n")
            _git(sandbox.new, "commit", "-q", "-am", "three")
        elif change == "not_acknowledged":
            kwargs["acknowledged"] = "false"
        elif change == "idle_proof_missing":
            kwargs["idle_proof"] = sandbox.root / "no-such-proof.sh"
        result = sandbox.apply(plan, mode="restart", **kwargs)
        assert result.returncode == 1
        outputs = _outputs(result)
        assert outputs["outcome"] == "refused"
        assert expected in outputs["reasons"], outputs["reasons"]
        sandbox.assert_zero_writes_and_zero_restarts()

    # -- between the first write and the restart -------------------------

    def _assert_withdrawn_and_not_restarted(self, sandbox, result):
        assert result.returncode == 1
        outputs = _outputs(result)
        assert outputs["dropin_withdrawn"] == "yes"
        assert sandbox.restarts() == [], "the restart must never be issued"
        assert not sandbox.restart_ts.exists()
        assert sandbox.dropin.read_text() == sandbox.prior_dropin, "the unit must be as it was"
        assert sandbox.effective_workdir() == str(sandbox.old)
        return outputs

    def test_window_closing_between_the_write_and_the_restart(self, sandbox):
        """Inside the window before the write, past the close at the restart
        boundary. The restart is not issued and the drop-in is put back, so
        nothing this run did is in effect after the cut-off."""
        plan = sandbox.planned(now=_epoch(20, 2, 44))
        sandbox.set_clock(_epoch(20, 2, 44, 50), _epoch(20, 2, 45, 5))
        result = sandbox.apply(plan, mode="restart")
        outputs = self._assert_withdrawn_and_not_restarted(sandbox, result)
        assert outputs["outcome"] == "refused-at-restart-boundary"
        assert "window:" in outputs["reasons"] and "02:45:05 UTC" in outputs["reasons"]

    def test_pid_changing_between_the_write_and_the_restart(self, sandbox):
        plan = sandbox.planned()
        pid = int(plan["scheduler_pid"])
        sandbox.set_pid(pid, pid + 1)
        result = sandbox.apply(plan, mode="restart")
        outputs = self._assert_withdrawn_and_not_restarted(sandbox, result)
        assert outputs["outcome"] == "refused-at-restart-boundary"
        assert "scheduler:" in outputs["reasons"]

    def test_a_job_becoming_active_between_the_write_and_the_restart(self, sandbox):
        plan = sandbox.planned()
        sandbox.set_idle(0, 1)
        result = sandbox.apply(plan, mode="restart")
        outputs = self._assert_withdrawn_and_not_restarted(sandbox, result)
        assert outputs["outcome"] == "refused-at-restart-boundary"
        assert "idle: not proven" in outputs["reasons"]

    def test_withdrawing_a_first_drop_in_removes_it(self, sandbox):
        sandbox.dropin.unlink()
        plan = sandbox.planned()
        sandbox.set_idle(0, 1)
        result = sandbox.apply(plan, mode="restart")
        assert result.returncode == 1
        assert _outputs(result)["dropin_withdrawn"] == "yes"
        assert not sandbox.dropin.exists()
        assert sandbox.restarts() == []
        assert sandbox.effective_workdir() == str(sandbox.old)

    def test_a_failed_reload_withdraws_the_drop_in_and_never_restarts(self, sandbox):
        plan = sandbox.planned()
        (sandbox.shim / "fail-next-daemon-reload").write_text("")
        result = sandbox.apply(plan, mode="restart")
        outputs = self._assert_withdrawn_and_not_restarted(sandbox, result)
        assert outputs["outcome"] == "failed"

    # -- after the restart is issued: nothing is undone --------------------

    def test_a_failed_restart_command_fails_the_run_and_undoes_nothing(self, sandbox):
        plan = sandbox.planned()
        (sandbox.shim / "fail-restart").write_text("")
        result = sandbox.apply(plan, mode="restart")
        assert result.returncode == 1
        outputs = _outputs(result)
        assert outputs["outcome"] == "failed"
        assert outputs["dropin_withdrawn"] == "not-needed"
        assert sandbox.dropin.read_text() == f"[Service]\nWorkingDirectory={sandbox.new}\n"
        assert sandbox.restarts() == ["restart grid-scheduler"], "issued once, never retried"

    # -- usage -----------------------------------------------------------

    @pytest.mark.parametrize("mode", ["", "dry-run", "RESTART", "true"])
    def test_an_unknown_mode_is_a_usage_error_not_a_restart(self, sandbox, mode):
        plan = sandbox.planned()
        result = sandbox.apply(plan, mode=mode)
        assert result.returncode == 2
        assert result.stdout == ""
        sandbox.assert_zero_writes_and_zero_restarts()
