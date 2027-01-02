"""Going back to an older release: scripts/release_switch.py, the --switch mode of
scripts/deploy_release_rollback.sh, and the deploy.yml steps that call them.

The steps run as written, against real git checkouts and real processes. Only systemctl, sudo,
curl and psycopg2 are stand-ins: the fake systemctl starts one ``sleep`` per unit in the directory
its unit names, so what a service "runs" is read from /proc as on the server.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[1]
SCRIPTS = REPO / "scripts"
WORKFLOW = yaml.safe_load((REPO / ".github" / "workflows" / "deploy.yml").read_text(encoding="utf-8"))
STEPS = WORKFLOW["jobs"]["deploy"]["steps"]

FAKE_SYSTEMCTL = f"""#!{sys.executable}
import json, os, pathlib, signal, subprocess, sys
root = pathlib.Path(os.environ["FAKE_UNITS"])
args = sys.argv[1:]
verb = args[0]
def load(name):
    name = name if name.endswith(".service") else name + ".service"
    return root / name, json.loads((root / name).read_text())
def start(unit):
    return subprocess.Popen(["sleep", "300"], cwd=os.path.realpath(unit["wd"]), start_new_session=True,
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).pid
if verb == "list-units":
    for path in sorted(root.iterdir()):
        if json.loads(path.read_text())["pid"]:
            print(path.name, "loaded active running x")
elif verb == "show":
    props = [p for a in args for p in a.removeprefix("--property=").split(",") if a.startswith("--property=")]
    value = "--value" in args
    if "-p" in args:  # systemctl show -p X --value unit
        props = [args[args.index("-p") + 1]]
    _, unit = load([a for a in args[1:] if not a.startswith("-") and a not in props][-1])
    known = {{"MainPID": str(unit["pid"]), "WorkingDirectory": unit["wd"], "Type": unit["type"],
             "ActiveState": "active" if unit["pid"] else "failed", "SubState": "running" if unit["pid"] else "failed", "UnitFileState": unit["enabled"]}}
    for p in props:
        print(known[p] if value else f"{{p}}={{known[p]}}")
elif verb in ("restart", "try-restart"):
    path, unit = load(args[-1])
    os.kill(unit["pid"], signal.SIGKILL)
    broken = unit.get("broken")
    unit["pid"] = 0 if broken else start(unit)
    path.write_text(json.dumps(unit))
    if broken:
        sys.exit(1)
    with open(os.environ["RESTART_LOG"], "a") as log:
        log.write(path.name + "\\n")
"""
FAKE_PSYCOPG2 = """
import os
class _Cursor:
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def execute(self, sql): pass
    def fetchall(self): return [(r,) for r in os.environ["FAKE_DB"].split()]
class _Conn:
    def cursor(self): return _Cursor()
    def close(self): pass
def connect(**kwargs):
    if os.environ["FAKE_DB"] == "down":
        raise OSError("secret-host refused")
    return _Conn()
"""


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", *args],
        cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def _step(name: str) -> dict:
    found = [s for s in STEPS if s.get("name") == name]
    assert len(found) == 1, name
    return found[0]


class Server:
    """Two releases, old then new, with new live and its services running."""

    def __init__(self, tmp: Path, migrate: bool = False, packages: bool = False) -> None:
        self.tmp, self.live = tmp, tmp / "grid_release"
        self.releases = tmp / "grid_release.releases"
        self.units, self.bin = tmp / "units", tmp / "bin"
        for d in (self.releases, self.units, self.bin, tmp / "py"):
            d.mkdir()
        src = tmp / "src"
        (src / "migrations" / "versions").mkdir(parents=True)
        _git(src, "init", "-q")
        (src / "requirements.txt").write_text("a==1\n")
        self._migration(src, "one", None)
        self.old = self._release(src)
        (src / "code.py").write_text("x = 1\n")
        if migrate:
            self._migration(src, "two", "one")
        if packages:
            (src / "requirements.txt").write_text("a==2\n")
        self.new = self._release(src)
        self.live.symlink_to(self.releases / self.new)
        (self.releases / ".previous-release").write_text(f"{self.releases / self.old}\n")
        for name, text in (("systemctl", FAKE_SYSTEMCTL), ("curl", "#!/bin/sh\n"),
                           ("sudo", '#!/bin/sh\n[ "$1" = -n ] && shift\nexec "$@"\n')):
            (self.bin / name).write_text(text)
            (self.bin / name).chmod(0o755)
        (tmp / "py" / "psycopg2.py").write_text(FAKE_PSYCOPG2)
        # The steps chmod the scripts, so they get a copy.
        self.work = tmp / "workspace"
        (self.work / "scripts").mkdir(parents=True)
        for script in [*SCRIPTS.glob("deploy_*.sh"), SCRIPTS / "source_grid_env.sh",
                       SCRIPTS / "release_switch.py", SCRIPTS / "worker_drain_receipt.py"]:
            shutil.copy(script, self.work / "scripts")
        self.log = tmp / "restarts"
        self.log.touch()
        self.env = {
            **os.environ, "PATH": f"{self.bin}:{os.environ['PATH']}", "PYTHONPATH": str(tmp / "py"),
            "FAKE_UNITS": str(self.units), "RESTART_LOG": str(self.log),
            "FAKE_DB": "two" if migrate else "one", "DB_NAME": "x", "DB_USER": "x", "DB_PASSWORD": "x",
            "DEPLOY_PATH": str(self.live), "RUNNER_TEMP": str(tmp), "GITHUB_WORKSPACE": str(self.work),
            "GITHUB_REF": "refs/heads/main", "GITHUB_STEP_SUMMARY": str(tmp / "summary"),
            "GITHUB_OUTPUT": str(tmp / "output"), "GRID_WORKER_STATUS_FILE": str(tmp / "no-receipt.json"),
        }

    @staticmethod
    def _migration(src: Path, rev: str, down: str | None) -> None:
        (src / "migrations" / "versions" / f"{rev}.py").write_text(
            f'"""Adds {rev}."""\nimport not_installed\nrevision: str = "{rev}"\ndown_revision = {down!r}\n')

    def _release(self, src: Path) -> str:
        _git(src, "add", "-A")
        _git(src, "commit", "-qm", "x")
        sha = _git(src, "rev-parse", "HEAD")
        _git(self.tmp, "clone", "-q", str(src), str(self.releases / sha))
        return sha

    def unit(self, name: str, wd: Path | None = None, runs: str | None = None, kind: str = "simple",
             enabled: str = "enabled", broken: bool = False) -> None:
        started_in = self.releases / runs if runs else (wd or self.live).resolve()
        pid = subprocess.Popen(["sleep", "300"], cwd=started_in, start_new_session=True).pid
        (self.units / f"{name}.service").write_text(json.dumps(
            {"pid": pid, "wd": str(wd or self.live), "type": kind, "enabled": enabled, "broken": broken}))

    def runs(self, name: str) -> str:
        pid = json.loads((self.units / f"{name}.service").read_text())["pid"]
        return Path(os.readlink(f"/proc/{pid}/cwd")).name

    def step(self, name: str, to: str, accept: str = "", **env: str) -> subprocess.CompletedProcess:
        run = _step(name)["run"]
        assert "${{" not in run
        return subprocess.run(["bash", "-e", "-c", run], cwd=self.work, capture_output=True, text=True, env={
            **self.env, "RELEASE_SHA": to, "ROLLBACK_ACCEPT": accept, "DO_RESTART": "true",
            "ACTIVATIONS": "false", **env})

    def check(self, to: str, accept: str = "", **env: str) -> subprocess.CompletedProcess:
        return self.step("Check the release to go back to", to, accept, **env)

    def switch(self, to: str) -> subprocess.CompletedProcess:
        return self.step("Switch to the older release", to)

    def restart_coordinator(self, to: str) -> None:
        for name in ("Restart grid-coordinator", "Verify grid-coordinator runs the deployed tree"):
            done = self.step(name, to)
            assert done.returncode == 0, done.stdout + done.stderr

    def finish(self, to: str, wait: str = "0") -> subprocess.CompletedProcess:
        self.step("Clear activation-in-progress marker", to)
        run = _step("Move the remaining services off the release that was left")["run"]
        run = run.replace("release_switch.py census", f"release_switch.py census --wait {wait}")
        return subprocess.run(["bash", "-e", "-c", run], cwd=self.work, env=self.env, capture_output=True, text=True)

    def stop(self) -> None:
        for path in self.units.iterdir():
            pid = json.loads(path.read_text())["pid"]
            try:
                if pid:  # 0 would be this process group
                    os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


@pytest.fixture
def make(tmp_path: Path):
    made: list[Server] = []

    def build(**kwargs: bool) -> Server:
        made.append(Server(tmp_path, **kwargs))
        return made[-1]
    yield build
    for server in made:
        server.stop()


def _code(done: subprocess.CompletedProcess) -> str:
    found = re.search(r"rollback_accept=([0-9a-f]{12})", done.stdout)
    assert found, done.stdout + done.stderr
    return found[1]


def test_goes_back_and_forward_again_with_the_services(make) -> None:
    server = make()
    server.unit("grid-coordinator")
    for target in (server.old, server.new):
        checked = server.check(target)
        assert checked.returncode == 0, checked.stdout + checked.stderr
        assert "No database, package or service difference" in checked.stdout
        assert server.switch(target).returncode == 0
        assert (server.releases / ".activation-in-progress").read_text().startswith(f"label={target} ")
        assert server.runs("grid-coordinator") != target  # the switch alone moves no service
        server.restart_coordinator(target)
        done = server.finish(target)
        assert done.returncode == 0, done.stdout + done.stderr
        assert server.live.resolve().name == server.runs("grid-coordinator") == target
        assert not (server.releases / ".activation-in-progress").exists()


def test_refuses_an_older_release_that_does_not_know_an_applied_change(make) -> None:
    server = make(migrate=True)
    refused = server.check(server.old)
    assert refused.returncode == 5
    assert "change two is applied and the target release does not know it (Adds two.)" in refused.stdout
    assert server.live.resolve().name == server.new and not (server.tmp / "release-switch.json").exists()
    assert server.check(server.old, "0" * 12).returncode == 5
    accepted = server.check(server.old, _code(refused))
    assert accepted.returncode == 0 and "::warning::" in accepted.stdout


def test_refuses_when_the_target_needs_a_change_the_database_lacks(make) -> None:
    server = make(migrate=True)
    server.env["FAKE_DB"] = "one"
    assert server.check(server.old).returncode == 0
    assert server.switch(server.old).returncode == 0 and server.finish(server.old).returncode == 0
    back = server.check(server.new)
    assert back.returncode == 5 and "needs change two, which is not applied" in back.stdout


def test_an_unreadable_database_is_a_refusal_without_connection_details(make) -> None:
    server = make()
    refused = server.check(server.old, FAKE_DB="down")
    assert refused.returncode == 5 and "could not be read" in refused.stdout
    assert "secret-host" not in refused.stdout + refused.stderr


def test_an_old_code_does_not_accept_a_new_difference(make) -> None:
    server = make(packages=True)
    code = _code(server.check(server.old))
    assert server.check(server.old, code).returncode == 0
    server.unit("grid-scheduler", wd=server.releases / server.new)
    assert server.check(server.old, code).returncode == 5


def test_services_a_deploy_does_not_restart(make) -> None:
    server = make()
    server.unit("grid-extractor")
    server.unit("grid-scheduler", wd=server.releases / server.new)
    third = "d" * 40
    (server.releases / third).mkdir()
    server.unit("grid-backlinker", runs=third)
    server.unit("grid-nightly", kind="oneshot")
    refused = server.check(server.old)
    assert refused.returncode == 5
    assert "grid-extractor.service is restarted too" in refused.stdout
    assert "grid-scheduler.service is pinned" in refused.stdout
    assert f"::warning::grid-backlinker.service already runs another release, {third}" in refused.stdout
    assert "grid-nightly" not in refused.stdout
    assert server.check(server.old, _code(refused)).returncode == 0
    assert server.switch(server.old).returncode == 0
    done = server.finish(server.old)
    assert done.returncode == 0, done.stdout + done.stderr
    assert f"::warning::grid-scheduler.service runs {server.new}" in done.stdout
    assert f"::warning::grid-backlinker.service runs {third} and was left alone" in done.stdout
    assert server.log.read_text().split() == ["grid-extractor.service"]
    assert server.runs("grid-extractor") == server.old and server.runs("grid-scheduler") == server.new


def test_a_busy_worker_left_behind_fails_and_the_run_can_be_repeated(make) -> None:
    server = make()
    server.unit("grid-worker")
    assert server.check(server.old).returncode == 0 and server.switch(server.old).returncode == 0
    deferred = server.step("Restart grid-worker", server.old)
    assert deferred.returncode == 0 and "restart deferred" in deferred.stdout
    done = server.finish(server.old)
    assert done.returncode == 1 and f"::error::grid-worker.service runs {server.new}" in done.stdout
    # the same dispatch again, once it is idle
    assert server.check(server.old).returncode == 0 and server.switch(server.old).returncode == 0
    subprocess.run(["systemctl", "try-restart", "grid-worker"], env=server.env, check=True)
    assert server.finish(server.old).returncode == 0


def test_a_leftover_marker_is_refused_kept_and_can_be_accepted(make) -> None:
    server = make()
    marker = server.releases / ".activation-in-progress"
    marker.write_text(f"label={server.new} swapped_at=x\n")
    refused = server.check(server.old)
    assert refused.returncode == 5 and "never finished" in refused.stdout and marker.exists()
    assert server.check(server.old, _code(refused)).returncode == 0
    assert server.switch(server.old).returncode == 0
    clear = _step("Clear activation-in-progress marker")["if"]
    assert "always()" in clear and "steps.release_switch.outcome == 'success'" in clear


def test_an_accepted_marker_does_not_cover_a_newer_one(make) -> None:
    server = make()
    marker = server.releases / ".activation-in-progress"
    marker.write_text("label=a swapped_at=x\n")
    assert server.check(server.old, _code(server.check(server.old))).returncode == 0
    marker.write_text("label=b swapped_at=x\n")
    assert server.switch(server.old).returncode == 1
    # and once more under the lock, for one that arrives after the second comparison
    plan = json.loads((server.tmp / "release-switch.json").read_text())
    (server.tmp / "release-switch.json.services").write_text("this switch")
    saved = server.releases / ".last-switch-services"
    locked = ["bash", str(server.work / "scripts" / "deploy_release_rollback.sh"), str(server.live),
              "--schema-compatible", "--override-stuck-activation", "--switch", server.new, server.old, plan["state"],
              str(server.tmp / "release-switch.json.services")]
    assert subprocess.run(locked, capture_output=True, check=False).returncode == 7
    assert server.live.resolve().name == server.new and marker.read_text().startswith("label=b ")
    assert not saved.exists()
    marker.write_text("label=a swapped_at=x\n")
    saved.write_text("another switch")  # made after the check: refused, and its record is kept
    assert subprocess.run(locked, capture_output=True, check=False).returncode == 7
    assert saved.read_text() == "another switch"
    saved.unlink()
    assert subprocess.run(locked, capture_output=True, check=False).returncode == 0
    assert saved.read_text() == "this switch"
    assert server.live.resolve().name == server.old


def test_a_database_change_between_check_and_switch_refuses(make) -> None:
    server = make(migrate=True)
    assert server.check(server.old, _code(server.check(server.old))).returncode == 0
    server.env["FAKE_DB"] = "one"
    refused = server.switch(server.old)
    assert refused.returncode == 1 and "changed since the check" in refused.stdout
    assert server.live.resolve().name == server.new


def test_a_service_that_dies_in_its_restart_fails_this_run_and_the_next(make) -> None:
    server = make()
    server.unit("grid-extractor", broken=True)
    assert server.check(server.old, _code(server.check(server.old))).returncode == 0
    assert server.switch(server.old).returncode == 0
    done = server.finish(server.old)
    assert done.returncode == 1 and "grid-extractor.service could not be restarted" in done.stdout
    assert "::error::grid-extractor.service is not running (failed/failed)" in done.stdout
    again = server.check(server.old)
    assert again.returncode == 5 and "grid-extractor.service ran before this switch" in again.stdout
    # accepting that it stays down, or having started it, lets the second run finish
    assert server.check(server.old, _code(again)).returncode == 0
    assert server.switch(server.old).returncode == 0
    assert "is not running, as accepted" in server.finish(server.old).stdout
    server.unit("grid-extractor")
    assert server.check(server.old).returncode == 0 and server.switch(server.old).returncode == 0
    assert server.finish(server.old).returncode == 0


def test_a_disabled_worker_is_a_hold_and_is_never_restarted_undrained(make) -> None:
    server = make()
    server.unit("grid-worker", enabled="disabled")
    refused = server.check(server.old)
    assert "grid-worker.service is not enabled, so it is on hold" in refused.stdout
    assert server.check(server.old, _code(refused)).returncode == 0
    assert server.switch(server.old).returncode == 0
    assert server.step("Restart grid-worker", server.old).returncode == 0
    done = server.finish(server.old)
    assert done.returncode == 0 and f"::warning::grid-worker.service runs {server.new}" in done.stdout
    assert server.log.read_text() == ""


def test_api_and_hermes_move_even_when_pinned_because_the_deploy_repoints_them(make) -> None:
    for unit in ("grid-api", "grid-hermes"):
        assert "zz-release-worktree.conf" in _step(f"Restart {unit}")["run"]
    server = make()
    for unit in ("grid-api", "grid-hermes"):
        server.unit(unit, wd=server.releases / server.new)
    assert server.check(server.old).returncode == 0  # nothing claims that they stay
    assert server.switch(server.old).returncode == 0
    assert server.finish(server.old).returncode == 1  # not repointed here, so not on the target
    for unit in ("grid-api", "grid-hermes"):
        server.unit(unit)
    assert server.finish(server.old).returncode == 0


def test_a_deploy_service_that_stopped_is_not_passed_over(make) -> None:
    server = make()
    server.unit("grid-coordinator", broken=True)
    assert server.check(server.old).returncode == 0 and server.switch(server.old).returncode == 0
    subprocess.run(["systemctl", "try-restart", "grid-coordinator"], env=server.env, check=False)
    done = server.finish(server.old)
    assert done.returncode == 1 and "::error::grid-coordinator.service is not running" in done.stdout


def test_a_switch_that_died_before_the_move_can_be_repeated(make) -> None:
    server = make()
    assert server.check(server.old).returncode == 0 and server.switch(server.old).returncode == 0
    server.finish(server.old)
    (server.releases / ".last-switch").write_text(f"from={server.old} to={server.new}\n")
    assert server.check(server.new).returncode == 0 and server.switch(server.new).returncode == 0
    assert server.live.resolve().name == server.new


@pytest.mark.parametrize("problem", ["short", "absent", "live", "edited", "other-commit", "unrecorded",
                                     "branch", "no-restart", "activation"])
def test_refuses_a_switch_that_cannot_be_made(make, problem: str) -> None:
    server = make()
    target, env = server.old, {}
    if problem == "short":
        target = server.old[:12]
    elif problem == "absent":
        target = "a" * 40
    elif problem == "live":
        target = server.new
    elif problem == "edited":
        (server.releases / server.old / "requirements.txt").write_text("b\n")
    elif problem == "other-commit":
        target = "b" * 40
        (server.releases / server.old).rename(server.releases / target)
    elif problem == "unrecorded":
        (server.releases / ".previous-release").write_text("/elsewhere\n")
    else:
        env = {"branch": {"GITHUB_REF": "refs/heads/x"}, "no-restart": {"DO_RESTART": "false"},
               "activation": {"ACTIVATIONS": "true"}}[problem]
    checked = server.check(target, **env)
    if problem == "unrecorded":  # decided under the lock, by the switch
        assert checked.returncode == 0 and server.switch(target).returncode == 7
    else:
        assert checked.returncode == 1, checked.stdout + checked.stderr
    assert server.live.resolve().name == server.new
    assert not (server.releases / ".activation-in-progress").exists()


def test_a_deploy_that_lands_in_between_is_not_undone(make) -> None:
    server = make()
    assert server.check(server.old).returncode == 0
    third = "c" * 40
    (server.releases / third).mkdir()
    server.live.unlink()
    server.live.symlink_to(server.releases / third)
    assert server.switch(server.old).returncode == 1
    assert server.live.resolve().name == third


def test_report_names_a_service_left_on_an_old_release(make) -> None:
    server = make()
    server.unit("grid-extractor", runs=server.old)
    server.unit("grid-api")
    done = server.step("Report services left on another release", server.new)
    assert done.returncode == 0
    assert "::warning::grid-extractor.service" in done.stdout and "grid-api" not in done.stdout
    assert _step("Report services left on another release")["continue-on-error"] is True
    (server.bin / "systemctl").write_text("#!/bin/sh\nexit 1\n")
    broken = server.step("Report services left on another release", server.new)
    assert broken.returncode == 0 and "services not compared" in broken.stdout


def test_revisions_of_this_repository_are_readable() -> None:
    sys.path.insert(0, str(SCRIPTS))
    try:
        import release_switch
    finally:
        sys.path.remove(str(SCRIPTS))
    graph = release_switch.read_revisions(REPO)
    parents = {p for up, _ in graph.values() for p in up}
    assert parents <= set(graph)
    assert release_switch.ancestry(graph, set(graph) - parents) == set(graph)


def test_workflow_builds_nothing_when_going_back() -> None:
    for name in ("Set up Node (this job only)", "Build release tree"):
        assert _step(name)["if"] == "${{ !inputs.rollback_to }}"
    assert "!inputs.rollback_to" in WORKFLOW["jobs"]["verify"]["if"]
    assert WORKFLOW["jobs"]["deploy"]["env"]["RELEASE_SHA"] == "${{ inputs.rollback_to || github.sha }}"
    names = [s.get("name") for s in STEPS]
    order = ["Build release tree", "Check the release to go back to", "Switch to the older release",
             "Restart grid-api", "Verify astrogrid-api runs the deployed tree",
             "Move the remaining services off the release that was left", "Clear activation-in-progress marker"]
    assert [n for n in names if n in order] == order
    # Every service a deploy restarts is checked against the release this run makes live.
    for step in STEPS:
        name = step.get("name", "")
        if name.startswith("Verify") and "activate_" not in step.get("if", ""):
            assert '"$RELEASE_SHA"' in step["run"], name


def test_the_smoke_job_runs_although_going_back_skips_verify() -> None:
    """GitHub adds success() to an ``if`` without a status function, and success() is false once any
    earlier job was skipped. Going back skips verify, so the smoke job was skipped in the live test."""
    condition = WORKFLOW["jobs"]["dad-smoke"]["if"]
    assert "!cancelled()" in condition
    assert "needs.deploy.result == 'success'" in condition
    assert "inputs.do_restart == true" in condition


def test_the_smoke_job_installs_no_packages_after_going_back() -> None:
    """Every release shares the server's packages, and the smoke job checks out the newest commit."""
    assert WORKFLOW["jobs"]["dad-smoke"]["with"]["install_dependencies"] == "${{ !inputs.rollback_to }}"
    smoke = yaml.safe_load((REPO / ".github" / "workflows" / "dad-smoke.yml").read_text(encoding="utf-8"))
    triggers = smoke[True]  # YAML 1.1 reads the key ``on`` as true
    for trigger in ("workflow_dispatch", "workflow_call"):
        flag = triggers[trigger]["inputs"]["install_dependencies"]
        assert flag["type"] == "boolean" and flag["default"] is True, trigger
    installs = [s for s in smoke["jobs"]["smoke"]["steps"] if re.search(r"\bpip3?\b|\buv\b", s.get("run", ""))]
    assert [s["if"] for s in installs] == ["${{ inputs.install_dependencies }}"]


def test_the_smoke_result_belongs_to_its_own_run() -> None:
    """A shared file would let a run that fails early upload an earlier run's result as its own."""
    text = (REPO / ".github" / "workflows" / "dad-smoke.yml").read_text(encoding="utf-8")
    steps = yaml.safe_load(text)["jobs"]["smoke"]["steps"]
    written = re.search(r'--json "([^"]+)"', next(s["run"] for s in steps if s.get("id") == "smoke")).group(1)
    uploaded = next(s["with"]["path"] for s in steps if "upload-artifact" in s.get("uses", ""))
    for shell, expression in (("$RUNNER_TEMP", "${{ runner.temp }}"), ("${GITHUB_RUN_ID}", "${{ github.run_id }}"),
                              ("${GITHUB_RUN_ATTEMPT}", "${{ github.run_attempt }}")):
        assert shell in written
        written = written.replace(shell, expression)
    assert written == uploaded
