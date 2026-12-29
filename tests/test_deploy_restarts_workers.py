"""Deploy-integrity guards for the long-running workers: grid-goal-worker@grid-svr and grid-worker.

Both keep the release they booted in. The goal worker ran the frozen
/home/grid/grid_v4/grid_repo checkout on py3.10 until 2026-11-05; grid-worker
ran the 2026-11-27 release until 2026-12-22. Every test runs for both. These
tests run the exact deploy.yml blocks against rejecting fake commands (no real
systemctl/sudo is ever reached) and pin the policy: restart only an active,
running, enabled instance already pointed at $DEPLOY_PATH, never write a
drop-in, never start a stopped unit, fail a crash-loop, and verify the running
tree afterwards.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEPLOY_YML = os.path.join(REPO_ROOT, ".github", "workflows", "deploy.yml")
_EXPECTED_SHA = "0123456789abcdef0123456789abcdef01234567"
# (systemd unit, step label in deploy.yml)
CASES = [("grid-goal-worker@grid-svr", "grid-goal-worker"), ("grid-worker", "grid-worker")]


@pytest.fixture(params=CASES, ids=[c[1] for c in CASES])
def case(request):
    return request.param


def _steps() -> list[dict]:
    with open(DEPLOY_YML, encoding="utf-8") as handle:
        return yaml.safe_load(handle)["jobs"]["deploy"]["steps"]


def _step(needle: str) -> dict:
    for step in _steps():
        if needle.lower() in (step.get("name") or "").lower():
            return step
    raise AssertionError(f"deploy.yml has no step named like {needle!r}")


_FAKE = r"""
import json, os, sys, time
from pathlib import Path

UNIT = os.environ["FAKE_UNIT"]
path = Path(os.environ["FAKE_STATE"])
state = json.loads(path.read_text())
cmd, args = Path(sys.argv[0]).name, sys.argv[1:]


def _worker(**changes):
    # The simulated grid-worker rewrites its status file (scripts/worker.py DrainControl).
    w = state["worker"]
    w.update(changes)
    receipt = {"protocol": 1, "pid": w["pid"], "boot_id": "boot-A", "start_ticks": w["start_ticks"],
               "worker_id": 7, "draining": w["draining"],
               "drain_requested_at": w["requested_at"], "active_jobs": w["active"],
               "drained": w["draining"] and w["active"] == 0, "updated_at": time.time()}
    Path(state["status_file"]).write_text(json.dumps(receipt))


if cmd == "sudo":
    cmd, args = args[0], args[1:]
state["calls"].append([cmd, *args])
out, rc = "", 0
if cmd == "systemctl":
    if args[:2] == ["show", UNIT]:
        i = state["queries"]; state["queries"] += 1
        item = state["states"][min(i, len(state["states"]) - 1)]
        if isinstance(item, dict):
            out, rc = item.get("raw", ""), item.get("status", 0)
        else:
            active, sub, unit, wd = item.split("|")
            out = (f"WorkingDirectory={wd}\nActiveState={active}\n"
                   f"SubState={sub}\nUnitFileState={unit}\n")
    elif args == ["try-restart", UNIT]:
        state["restarts"] += 1
        state["events"].append(f"try-restart(active={state['worker']['active']})")
    elif args == ["show", "-p", "MainPID", "--value", UNIT]:
        pids = state["pids"]
        j = state["pid_queries"]; state["pid_queries"] += 1
        out = str(pids[min(j, len(pids) - 1)]) + "\n"
    elif args[0] == "status":
        out = "fake status\n"
    else:
        raise SystemExit(f"unexpected systemctl {args!r}")
elif cmd == "kill":
    if len(args) != 3 or args[0] != "-s" or args[1] not in ("USR1", "USR2"):
        raise SystemExit(f"unexpected kill {args!r}")
    sig, target, w = "SIG" + args[1], int(args[2]), state["worker"]
    if target != w["pid"]:
        state["events"].append(f"{sig}->{target}")
    else:
        state["events"].append(sig)
        if not w["understands"]:
            raise SystemExit(f"{sig} sent to a worker that does not speak the drain protocol")
        if sig == "SIGUSR1" and w.get("replaced_on_drain"):
            # The worker exits on the request and systemd's replacement writes its own file.
            w["pid"], w["start_ticks"] = 5555, 55550
            _worker(draining=False, requested_at=None, active=0)
        elif sig == "SIGUSR1" and w["responds"]:
            _worker(draining=True, requested_at=time.time(), active=1 if w["busy_polls"] != 0 else 0)
        elif sig == "SIGUSR2":
            _worker(draining=False, requested_at=None)
elif cmd == "journalctl":
    out = "fake journal\n"
elif cmd == "sleep":
    w = state.get("worker")
    if w and w["draining"] and w["active"] and isinstance(w["busy_polls"], int):
        w["busy_polls"] -= 1
        if w["busy_polls"] <= 0:
            # The side-effecting job commits and reports completion only now.
            state["events"].append("job-completed")
            _worker(active=0)
elif cmd == "chmod":
    if args != ["+x", "scripts/deploy_verify_release_tree.sh"]:
        raise SystemExit(f"unexpected chmod {args!r}")
elif cmd == "readlink":
    if len(args) == 1 and args[0].startswith("/proc/") and args[0].endswith("/cwd"):
        out = state["cwd"] + "\n"
    elif len(args) == 2 and args[0] == "-f":
        out = args[1] + "\n"
    else:
        rc = 1
elif cmd == "git":
    if args != ["-C", state["deploy"], "rev-parse", "HEAD"]:
        raise SystemExit(f"unexpected git {args!r}")
    out = state["sha"] + "\n"
else:
    raise SystemExit(f"unexpected command (never forwarded): {cmd} {args!r}")
path.write_text(json.dumps(state))
sys.stdout.write(out)
raise SystemExit(rc)
"""


#: How the simulated grid-worker answers a drain. ``advertise``: it wrote a status file at
#: start; ``file_pid``: the pid in it; ``understands``: SIGUSR1/2 are handled (False = a
#: worker that predates the protocol, which a signal would kill); ``responds``: it acts on
#: SIGUSR1; ``busy_polls``: sleeps until its running job finishes (0 = idle, None = never).
IDLE = {"advertise": True, "file_pid": None, "understands": True, "responds": True, "busy_polls": 0,
        "file_start_ticks": None}


def _ticks(pid: int) -> int:
    """Start time (clock ticks) the fake /proc gives *pid*."""
    return pid * 10


def _run(tmp_path, case, *, states, pids=(4242,), cwd=None, sha=_EXPECTED_SHA, worker=None,
         drain_timeout=None, drain_pids=None, recheck_state=None):
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    for name in ("sudo", "systemctl", "journalctl", "sleep", "chmod",
                 "readlink", "git", "mkdir", "tee", "curl", "kill"):
        leaf = fake_bin / name
        leaf.write_text(f"#!{sys.executable}\n" + _FAKE)
        leaf.chmod(0o700)
    (fake_bin / "bash").symlink_to("/bin/bash")
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    helper = scripts / "deploy_verify_release_tree.sh"
    helper.write_bytes((Path(REPO_ROOT) / "scripts/deploy_verify_release_tree.sh").read_bytes())
    helper.chmod(0o700)
    (scripts / "worker_drain_receipt.py").write_bytes(
        (Path(REPO_ROOT) / "scripts/worker_drain_receipt.py").read_bytes())
    (fake_bin / "python3").symlink_to(sys.executable)
    unit, label = case
    drains = label == "grid-worker"
    first_pid = pids[0]
    if drains:
        # The drain step reads MainPID twice (before signalling; before try-restart, or before
        # resuming) ahead of the settle window's two reads, and the unit state once more before
        # try-restart.
        pids = (*(drain_pids or (first_pid, first_pid)), *pids)
        states = [states[0], recheck_state or states[0], *states[1:]]
    w = dict(IDLE, **(worker or {}))
    status_file = tmp_path / "worker-status.json"
    proc = tmp_path / "proc"
    (proc / "sys/kernel/random").mkdir(parents=True)
    (proc / "sys/kernel/random/boot_id").write_text("boot-A\n")
    for pid in set(pids):
        (proc / str(pid)).mkdir()
        # The real layout: the command name in parentheses may hold spaces and ')'.
        (proc / str(pid) / "stat").write_text(
            f"{pid} (python3 (x) y) S 1 {pid} {pid} 0 -1 4194560 " + "0 " * 12 + f"{_ticks(pid)} 0 0\n")
    file_pid = w["file_pid"] or first_pid
    sim = {"pid": file_pid, "start_ticks": w["file_start_ticks"] or _ticks(file_pid),
           "draining": False, "requested_at": None, "active": 0,
           "understands": w["understands"], "responds": w["responds"], "busy_polls": w["busy_polls"],
           "replaced_on_drain": w.get("replaced_on_drain", False)}
    if drains and w["advertise"]:
        stale = bool(w.get("stale"))  # a drained receipt left by an earlier, abandoned request
        status_file.write_text(json.dumps({
            "protocol": 1, "pid": sim["pid"], "boot_id": "boot-A", "start_ticks": sim["start_ticks"],
            "worker_id": 7, "draining": stale,
            "drain_requested_at": 1.0 if stale else None, "active_jobs": 0, "drained": stale,
            "updated_at": 1.0}))
    deploy = str(tmp_path / "release")
    states = [s.replace("{DEPLOY}", deploy) if isinstance(s, str) else s for s in states]
    state_path = tmp_path / "state.json"
    state_path.write_text(json.dumps({
        "states": states, "queries": 0, "calls": [], "restarts": 0,
        "pids": list(pids), "pid_queries": 0,
        "cwd": cwd or deploy, "deploy": deploy, "sha": sha,
        "events": [], "worker": sim, "status_file": str(status_file),
    }))
    output = tmp_path / "output"
    output.write_text("")
    env = {"PATH": str(fake_bin), "FAKE_STATE": str(state_path), "FAKE_UNIT": unit,
           "DEPLOY_PATH": deploy, "GITHUB_OUTPUT": str(output), "LC_ALL": "C",
           "GRID_WORKER_STATUS_FILE": str(status_file), "GRID_WORKER_PROC_ROOT": str(proc),
           "GRID_WORKER_KILL": str(fake_bin / "kill")}
    if drain_timeout is not None:
        env["GRID_WORKER_DRAIN_TIMEOUT_S"] = str(drain_timeout)

    def sh(run):
        return subprocess.run(["/bin/bash", "-e", "-o", "pipefail", "-c", run],
                              cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30,
                              check=False)

    results = [sh(_step(f"restart {label}")["run"])]
    if results[0].returncode == 0 and output.read_text().splitlines()[-1:] == ["verify=true"]:
        verify = _step(f"verify {label} ")["run"].replace("${{ github.sha }}", _EXPECTED_SHA)
        results.append(sh(verify))
    state = json.loads(state_path.read_text())
    state["results"] = results
    state["output"] = output.read_text().splitlines()
    return state


ELIGIBLE = "active|running|enabled|{DEPLOY}"


@pytest.mark.unit
def test_restart_step_is_gated_like_the_api_and_never_writes_a_dropin(case):
    unit, label = case
    step = _step(f"restart {label}")
    run = step["run"]
    assert "github.event_name == 'push' || inputs.do_restart == true" in step["if"]
    assert 'systemctl try-restart "$unit"' in run
    assert "systemctl restart" not in run
    assert "systemctl start" not in run
    assert "service.d" not in run and "tee" not in run and "daemon-reload" not in run
    names = [s.get("name") for s in _steps()]
    assert f"unit={unit}\n" in run
    assert names.index(f"Restart {label}") > names.index(
        "Verify grid-coordinator runs the deployed tree")


@pytest.mark.unit
@pytest.mark.parametrize("label,step_id", [
    ("grid-coordinator", "coordinator_restart"),
    ("grid-goal-worker", "goal_worker_restart"),
    ("grid-worker", "grid_worker_restart"),
    ("astrogrid-api", "astrogrid_api_restart"),
])
def test_verify_step_reads_the_restart_step_that_ran_before_it(label, step_id):
    """GitHub evaluates `if:`, so running the two scripts cannot show that the verify step would run. An unknown
    step id reads as an empty string there: a renamed `id` would skip verification with the deploy still green."""
    steps = _steps()
    names = [s.get("name") for s in steps]
    assert names.count(f"Restart {label}") == names.count(f"Verify {label} runs the deployed tree") == 1
    at = names.index(f"Restart {label}")
    restart, verify = steps[at], steps[at + 1]
    assert verify["name"] == f"Verify {label} runs the deployed tree"
    assert [s.get("id") for s in steps].count(step_id) == 1 and restart["id"] == step_id
    trigger = "github.event_name == 'push' || inputs.do_restart == true"
    assert restart["if"] == f"${{{{ {trigger} }}}}"
    assert verify["if"] == f"${{{{ ({trigger}) && steps.{step_id}.outputs.verify == 'true' }}}}"
    # Neither step may turn a failure into a green deploy.
    assert not restart.get("continue-on-error") and not verify.get("continue-on-error")


@pytest.mark.unit
def test_eligible_worker_restarts_and_verifies_running_tree(tmp_path, case):
    state = _run(tmp_path, case, states=[ELIGIBLE])
    assert [r.returncode for r in state["results"]] == [0, 0], state["results"][-1].stderr
    assert state["restarts"] == 1
    assert state["output"] == ["verify=false", "verify=true"]
    assert "exactly matches expected" in state["results"][-1].stdout


@pytest.mark.unit
def test_worker_that_comes_back_after_a_few_polls_is_accepted(tmp_path, case):
    state = _run(tmp_path, case, states=[
        ELIGIBLE, "activating|start|enabled|{DEPLOY}", "activating|start|enabled|{DEPLOY}", ELIGIBLE,
    ])
    assert [r.returncode for r in state["results"]] == [0, 0]
    assert state["restarts"] == 1


@pytest.mark.unit
@pytest.mark.parametrize("held", [
    "inactive|dead|enabled|{DEPLOY}",
    "active|running|disabled|{DEPLOY}",
    "failed|failed|enabled|{DEPLOY}",
    "activating|auto-restart|enabled|{DEPLOY}",
    "active|running|enabled|/home/grid/grid_v4/grid_repo",
    "active|running|enabled|",
    "active|running|masked|{DEPLOY}",
])
def test_held_or_unmoved_worker_is_never_restarted(tmp_path, case, held):
    state = _run(tmp_path, case, states=[held])
    assert [r.returncode for r in state["results"]] == [0]
    assert state["restarts"] == 0
    assert state["output"] == ["verify=false"]
    assert all(c[0] == "systemctl" and c[1] == "show" for c in state["calls"])


@pytest.mark.unit
@pytest.mark.parametrize("bad", [
    {"status": 1, "raw": ""},
    {"raw": "ActiveState=active\nSubState=running\nUnitFileState=enabled\n"},
    {"raw": "ActiveState=active\nActiveState=active\nSubState=running\nUnitFileState=enabled\nWorkingDirectory=/x\n"},
    {"raw": "ActiveState=active\nSubState=running\nUnitFileState=enabled\nWorkingDirectory=/x\nBogus=1\n"},
])
def test_unreadable_state_fails_before_any_restart(tmp_path, case, bad):
    state = _run(tmp_path, case, states=[bad])
    assert state["results"][0].returncode != 0
    assert state["restarts"] == 0


@pytest.mark.unit
def test_never_running_after_restart_fails_the_deploy(tmp_path, case):
    state = _run(tmp_path, case, states=[ELIGIBLE, "activating|auto-restart|enabled|{DEPLOY}"])
    assert state["results"][0].returncode == 1
    assert "not running after restart" in state["results"][0].stdout
    assert len(state["results"]) == 1


@pytest.mark.unit
def test_crash_loop_detected_by_pid_change_fails_the_deploy(tmp_path, case):
    state = _run(tmp_path, case, states=[ELIGIBLE], pids=(4242, 4300))
    assert state["results"][0].returncode == 1
    assert "did not stay up" in state["results"][0].stdout
    assert len(state["results"]) == 1


@pytest.mark.unit
def test_crashed_during_settle_window_fails_the_deploy(tmp_path, case):
    state = _run(tmp_path, case, states=[ELIGIBLE, ELIGIBLE, "failed|failed|enabled|{DEPLOY}"])
    assert state["results"][0].returncode == 1
    assert "did not stay up" in state["results"][0].stdout


@pytest.mark.unit
@pytest.mark.parametrize("stopped_at", [1, 2])
def test_operator_stop_racing_the_restart_leaves_tree_unverified(tmp_path, case, stopped_at):
    states = [ELIGIBLE] * stopped_at + ["inactive|dead|enabled|{DEPLOY}"]
    state = _run(tmp_path, case, states=states)
    assert [r.returncode for r in state["results"]] == [0]
    assert state["output"] == ["verify=false"]
    assert "tree unverified" in state["results"][0].stdout


@pytest.mark.unit
@pytest.mark.parametrize("wrong", ["cwd", "sha"])
def test_verify_rejects_wrong_cwd_or_sha(tmp_path, case, wrong):
    kw = {"cwd": "/home/grid/grid_v4/grid_repo"} if wrong == "cwd" else {"sha": "f" * 40}
    state = _run(tmp_path, case, states=[ELIGIBLE], **kw)
    assert state["results"][0].returncode == 0
    assert state["results"][-1].returncode != 0


# ── grid-worker is drained before its restart ────────────────────────────────
# Review of #1838 (agent-handoffs GRID/2026-12-22-pr1838-worker-restart-review.md): the reaper
# retries a cut-off job, it does not undo one that committed before reporting completion. The
# restart therefore waits for a drain receipt and is deferred when there is none.

GW = ("grid-worker", "grid-worker")


@pytest.mark.unit
def test_idle_worker_is_drained_then_restarted_and_verified(tmp_path):
    state = _run(tmp_path, GW, states=[ELIGIBLE])
    assert [r.returncode for r in state["results"]] == [0, 0], state["results"][0].stdout
    assert state["events"] == ["SIGUSR1", "try-restart(active=0)"]
    assert state["output"] == ["verify=false", "verify=true"]
    assert "drained after 0s" in state["results"][0].stdout


@pytest.mark.unit
def test_side_effecting_job_running_at_the_drain_defers_restart_until_it_completes(tmp_path):
    """The failure-mode fixture the review asked for: a job has committed its side effects and has
    not reported completion when the deploy arrives. No restart until it has; then restart and verify."""
    state = _run(tmp_path, GW, states=[ELIGIBLE], worker={"busy_polls": 3})
    assert [r.returncode for r in state["results"]] == [0, 0], state["results"][0].stdout
    assert state["events"] == ["SIGUSR1", "job-completed", "try-restart(active=0)"]
    assert state["restarts"] == 1
    assert state["output"] == ["verify=false", "verify=true"]
    assert "drained after 6s" in state["results"][0].stdout


@pytest.mark.unit
def test_drain_that_does_not_finish_in_time_is_cancelled_and_restart_deferred(tmp_path):
    state = _run(tmp_path, GW, states=[ELIGIBLE], worker={"busy_polls": None}, drain_timeout=6)
    assert [r.returncode for r in state["results"]] == [0]
    assert state["events"] == ["SIGUSR1", "SIGUSR2"]
    assert state["restarts"] == 0
    assert state["output"] == ["verify=false"]
    out = state["results"][0].stdout
    assert "restart deferred after 6s" in out and "1 claimed job(s) still running" in out
    assert "::warning::" in out


@pytest.mark.unit
@pytest.mark.parametrize("worker,why", [
    ({"advertise": False, "understands": False}, "no status file"),
    ({"file_pid": 999, "understands": False}, "belongs to pid 999"),
    # After a reboot or pid reuse: same pid, but the file was written by an earlier process.
    ({"file_start_ticks": 1, "understands": False}, "written by an earlier process"),
])
def test_worker_without_a_receipt_is_never_signalled_and_restart_deferred(tmp_path, worker, why):
    """A worker that predates the protocol dies on SIGUSR1 (Python's default action), so it gets
    no signal at all: the fake fails the step if it receives one."""
    state = _run(tmp_path, GW, states=[ELIGIBLE], worker=worker)
    assert [r.returncode for r in state["results"]] == [0], state["results"][0].stdout
    assert state["events"] == []
    assert state["restarts"] == 0
    assert state["output"] == ["verify=false"]
    assert "restart deferred, not drained" in state["results"][0].stdout
    assert why in state["results"][0].stdout


@pytest.mark.unit
@pytest.mark.parametrize("worker", [{"responds": False}, {"responds": False, "stale": True}])
def test_receipt_older_than_this_request_never_counts(tmp_path, worker):
    """Only a receipt for this deploy's own request counts, never one left by an earlier one."""
    state = _run(tmp_path, GW, states=[ELIGIBLE], worker=worker, drain_timeout=4)
    assert state["events"] == ["SIGUSR1", "SIGUSR2"]
    assert state["restarts"] == 0
    assert state["output"] == ["verify=false"]
    assert "restart deferred after 4s" in state["results"][0].stdout


@pytest.mark.unit
def test_only_grid_worker_is_drained():
    """The goal worker's step is unchanged: it claims no coordinator jobs."""
    assert "USR1" not in _step("restart grid-goal-worker")["run"]
    run = _step("restart grid-worker")["run"]
    assert run.index("signal_worker USR1") < run.index('sudo systemctl try-restart "$unit"')
    # The checked pid is signalled, never "the unit's main process now" (systemctl kill).
    assert '-s "$1" "$pid"' in run and "systemctl kill" not in run and "sudo kill" not in run


@pytest.mark.unit
def test_drained_process_replaced_before_the_restart_defers_it(tmp_path):
    """Codex on #1935: a receipt names a pid, try-restart names the unit. If the drained process
    exits and systemd's replacement is running (and claiming) by the time of the restart, the
    restart would cut off the replacement's job. The step re-reads the main pid first."""
    state = _run(tmp_path, GW, states=[ELIGIBLE], drain_pids=(4242, 5555))
    assert [r.returncode for r in state["results"]] == [0], state["results"][0].stdout
    assert state["events"] == ["SIGUSR1"]
    assert state["restarts"] == 0
    assert state["output"] == ["verify=false"]
    assert "drained process 4242 is no longer the running one (main pid now 5555" in state["results"][0].stdout


@pytest.mark.unit
def test_unit_no_longer_eligible_after_the_drain_is_not_restarted(tmp_path):
    state = _run(tmp_path, GW, states=[ELIGIBLE], recheck_state="activating|auto-restart|enabled|{DEPLOY}")
    # Same main pid, so it is resumed rather than left drained.
    assert state["events"] == ["SIGUSR1", "SIGUSR2"]
    assert state["restarts"] == 0
    assert "is no longer the running one" in state["results"][0].stdout


@pytest.mark.unit
def test_worker_replaced_mid_drain_stops_the_wait_and_is_not_signalled_again(tmp_path):
    """Receipt exit 4 mid-drain (the asked process is gone): no waiting out the timeout, and the
    replacement, which never saw the request, gets no SIGUSR2."""
    state = _run(tmp_path, GW, states=[ELIGIBLE], worker={"replaced_on_drain": True},
                 drain_pids=(4242, 5555))
    assert state["events"] == ["SIGUSR1"]
    assert state["restarts"] == 0
    out = state["results"][0].stdout
    assert "restart deferred after 0s" in out and "belongs to pid 5555" in out


@pytest.mark.unit
def test_timeout_never_resumes_a_process_other_than_the_drained_one(tmp_path):
    state = _run(tmp_path, GW, states=[ELIGIBLE], worker={"busy_polls": None}, drain_timeout=4,
                 drain_pids=(4242, 5555))
    assert state["events"] == ["SIGUSR1"]
    assert state["restarts"] == 0


@pytest.mark.unit
def test_recheck_defer_resumes_the_drained_process_when_it_is_still_main(tmp_path):
    """Reviewer note B on #1935: deferring at the pre-restart recheck must not leave the same,
    still-running process drained until the next deploy."""
    state = _run(tmp_path, GW, states=[ELIGIBLE], recheck_state="active|running|disabled|{DEPLOY}")
    assert state["events"] == ["SIGUSR1", "SIGUSR2"]
    assert state["restarts"] == 0
    assert state["worker"]["draining"] is False
