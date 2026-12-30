#!/usr/bin/env python3
"""Checks around stepping GRID back to an older release (deploy.yml, input ``rollback_to``).

Standard library, plus psycopg2 for reading ``alembic_version`` in a read-only session.

    release_switch.py preflight --live-path P --to SHA --state F [--accept CODE]
        Compares the release to go to with the one being left and prints every difference
        that switching files does not undo:
          - database changes the target release does not know, or needs and lacks
          - Python package files that differ (all releases share the installed packages)
          - services running the release being left that the usual restarts skip: one set to
            the live path is restarted by ``restart-others``, one pinned to a release stays
          - an activation marker left by a deploy that never finished
        Exit 0 when there is none, or when CODE is the code printed for exactly this state.
        Exit 5 when there are some and CODE is missing or is for another list.
        Exit 1 when the switch cannot be made at all.
    release_switch.py switch --live-path P --state F
        Compares again and refuses if anything changed, then makes the switch through
        deploy_release_rollback.sh, which checks the deploy records once more under its lock.
    release_switch.py restart-others --live-path P --state F
        Restarts the services the preflight listed for it. Exit 1 if one could not be.
    release_switch.py census --live-path P --state F [--wait S]
        After the restarts: exit 1 unless every service that had to move is up on the new
        release, and none is on the one that was left except those listed as staying.
    release_switch.py report --live-path P
        Warns about services set to the live path that run another release. Always exit 0.

Which releases may be switched to, and the switch itself, are decided under the deploy lock
by scripts/deploy_release_rollback.sh.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, NamedTuple

SHA = re.compile(r"[0-9a-f]{40}")
# Restarted by deploy.yml on every deploy, wherever they are set to: it points them at the live
# path first. grid-hermes only while it is enabled.
REPOINTED = {"grid-api.service", "grid-hermes.service"}
# The same, but only when enabled and set to the live path. A disabled one is on hold, and
# restarting a worker is only safe through the drain in its own step, never from here.
RESTARTED = {
    "grid-coordinator.service",
    "grid-goal-worker@grid-svr.service", "grid-worker.service", "astrogrid-api.service",
}
# Exit by themselves when the live path moves; systemd starts them again.
SELF_RESTARTING = {"grid-gamma-time.service", "grid-spy-band-flags.service"}
PACKAGE_FILES = (
    "requirements.txt",
    "deploy/python314/requirements-runtime.txt",
    "deploy/python314/constraints-3.14.txt",
)
SHOWN = "MainPID,WorkingDirectory,Type,UnitFileState,ActiveState,SubState"
UNREADABLE = "unreadable"
# In the releases folder. The order is shared with deploy_release_rollback.sh.
SAVED_SERVICES = ".last-switch-services"
STATE_FILES = (".activation-in-progress", ".previous-release", ".last-switch", SAVED_SERVICES)


class Refused(Exception):
    """The switch cannot be made; no code accepts it."""


def _git(checkout: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", str(checkout), *args],
        capture_output=True, text=True, check=False)
    if done.returncode:
        raise Refused(f"cannot read the checkout of release {checkout.name}")
    return done.stdout


def check_release(directory: Path, sha: str) -> None:
    """*directory* is a real release folder holding exactly commit *sha*, tracked files unedited."""
    if directory.is_symlink() or not directory.is_dir():
        raise Refused(f"release {sha} is not on this server")
    if _git(directory, "rev-parse", "--show-toplevel").strip() != str(directory.resolve()):
        raise Refused(f"release {sha} is not a checkout of its own")
    if _git(directory, "rev-parse", "HEAD").strip() != sha:
        raise Refused(f"release folder {sha} holds another commit")
    if _git(directory, "status", "--porcelain", "--untracked-files=no"):
        raise Refused(f"release {sha} has edited tracked files")


def last_switch(releases: Path) -> tuple[str, str] | None:
    """(from, to) of the last switch made by deploy_release_rollback.sh, if it is readable."""
    try:
        text = (releases / ".last-switch").read_text(encoding="utf-8")
    except OSError:
        return None
    found = re.fullmatch(r"from=([0-9a-f]{40}) to=([0-9a-f]{40})\n", text)
    return (found[1], found[2]) if found else None


def release_left(live_path: Path, target: str) -> str:
    """The release a switch to *target* leaves. When the live path already names the target
    (a second run after a failed restart), the one the last switch left."""
    live = live_path.resolve().name
    if not live_path.is_symlink() or not SHA.fullmatch(live):
        raise Refused("the live path does not point at a release named after its commit")
    if live != target:
        return live
    switch = last_switch(Path(f"{live_path}.releases"))
    if switch is None or switch[1] != target or switch[0] == target:
        raise Refused(f"release {target} is already live, and not because of a rollback")
    return switch[0]


def read_revisions(release: Path) -> dict[str, tuple[tuple[str, ...], str]]:
    """revision -> (parents, first docstring line), read without importing the migrations."""
    graph: dict[str, tuple[tuple[str, ...], str]] = {}
    for path in sorted((release / "migrations" / "versions").glob("*.py")):
        found: dict[str, object] = {}
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in tree.body:
                targets = node.targets if isinstance(node, ast.Assign) else (
                    [node.target] if isinstance(node, ast.AnnAssign) and node.value else [])
                for item in targets:
                    if isinstance(item, ast.Name) and item.id in ("revision", "down_revision", "depends_on"):
                        found[item.id] = ast.literal_eval(node.value)
        except (OSError, SyntaxError, ValueError) as exc:
            raise Refused(f"cannot read database change {path.name} of release {release.name}") from exc
        if not isinstance(found.get("revision"), str) or "down_revision" not in found:
            raise Refused(f"database change {path.name} of release {release.name} names no revision")
        parents: list[str] = []
        for key in ("down_revision", "depends_on"):
            value = found.get(key)
            parents += [value] if isinstance(value, str) else list(value or ())
        doc = (ast.get_docstring(tree) or "").strip().splitlines()
        graph[found["revision"]] = (tuple(parents), doc[0] if doc else "")
    if not graph:
        raise Refused(f"release {release.name} has no database changes to compare")
    return graph


def ancestry(graph: dict, heads: set[str]) -> set[str]:
    seen: set[str] = set()
    todo = list(heads)
    while todo:
        rev = todo.pop()
        if rev not in seen:
            seen.add(rev)
            todo += graph.get(rev, ((), ""))[0]
    return seen


def database_revisions() -> set[str] | None:
    """The revisions stamped in the live database, or None when it cannot be read."""
    try:
        import psycopg2

        conn = psycopg2.connect(
            host=os.environ.get("DB_HOST", "localhost"), port=os.environ.get("DB_PORT", "5432"),
            dbname=os.environ["DB_NAME"], user=os.environ["DB_USER"], password=os.environ["DB_PASSWORD"],
            connect_timeout=10, options="-c default_transaction_read_only=on -c statement_timeout=10000")
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT version_num FROM alembic_version")
                return {row[0] for row in cur.fetchall()} or None
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001 - logs are public: name the kind of failure only
        print(f"database revision not readable ({type(exc).__name__})", file=sys.stderr)
        return None


def database_differences(target: dict, left: dict, stamped: set[str] | None) -> list[str]:
    if stamped is None:
        return ["database: its revision could not be read, so nothing shows the target release fits it"]
    graph = {**left, **target}
    applied = ancestry(graph, stamped)
    out = [f"database: change {rev} is applied and the target release does not know it"
           + (f" ({graph[rev][1]})" if rev in graph and graph[rev][1] else "")
           for rev in sorted(applied - set(target))]
    out += [f"database: the target release needs change {rev}, which is not applied"
            for rev in sorted(set(target) - applied)]
    return out


def package_hashes(release: Path) -> dict[str, str]:
    out = {}
    for name in PACKAGE_FILES:
        try:
            out[name] = hashlib.sha256((release / name).read_bytes()).hexdigest()
        except FileNotFoundError:
            out[name] = "absent"
    return out


def _systemctl(*args: str) -> str:
    done = subprocess.run(["systemctl", *args], capture_output=True, text=True, check=False)
    if done.returncode:
        raise Refused(f"systemctl {args[0]} failed")
    return done.stdout


def _cwd(pid: str) -> str:
    link = f"/proc/{pid}/cwd"
    try:
        return os.readlink(link)
    except PermissionError:
        done = subprocess.run(["sudo", "-n", "readlink", link], capture_output=True, text=True, check=False)
        return done.stdout.strip() if done.returncode == 0 else ""
    except OSError:
        return ""


class Service(NamedTuple):
    release: str  # the release its main process runs in, or UNREADABLE
    workdir: str
    enabled: bool
    state: str  # ActiveState/SubState


def on_live_path(workdir: str, live_path: Path) -> bool:
    return workdir == str(live_path) or workdir.startswith(f"{live_path}/")


def _show(unit: str) -> dict[str, str]:
    text = _systemctl("show", f"--property={SHOWN}", "--", unit)
    return dict(line.partition("=")[::2] for line in text.splitlines())


def running_services(live_path: Path) -> dict[str, Service]:
    """GRID daemons that run from a release, or are set to. One whose process folder is gone,
    unreadable or elsewhere is UNREADABLE: it must not pass for one that has moved."""
    releases = f"{live_path}.releases/"
    listed = _systemctl("list-units", "--type=service", "--state=active,activating", "--plain",
                        "--no-legend", "--no-pager", "grid-*", "astrogrid-*")
    out: dict[str, Service] = {}
    for unit in sorted({line.split()[0] for line in listed.splitlines() if line.split()}):
        shown = _show(unit)
        pid, workdir = shown.get("MainPID", ""), shown.get("WorkingDirectory", "")
        if shown.get("Type") == "oneshot":
            continue
        cwd = _cwd(pid) if pid.isdigit() and pid != "0" else ""
        if cwd.startswith(releases):
            release = cwd[len(releases):].split("/")[0].removesuffix(" (deleted)")
        elif on_live_path(workdir, live_path) or workdir.startswith(releases):
            release = UNREADABLE
        else:
            continue
        out[unit] = Service(release, workdir, shown.get("UnitFileState") == "enabled",
                            f"{shown.get('ActiveState')}/{shown.get('SubState')}")
    return out


def usual_restart(unit: str, service: Service, live_path: Path) -> bool:
    """Whether the deploy steps, or the service itself, take it to the new release."""
    if unit in REPOINTED:
        return unit == "grid-api.service" or service.enabled
    return service.workdir == str(live_path) and (
        unit in SELF_RESTARTING or (unit in RESTARTED and service.enabled))


def left_marker(releases: Path) -> str | None:
    try:
        text = (releases / ".activation-in-progress").read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    found = re.match(r"label=([A-Za-z0-9._-]+) ", text)
    return found[1] if found else "unknown"


def deploy_state(releases: Path) -> str:
    """Hash of the exact deploy records. deploy_release_rollback.sh computes the same one under
    the lock and refuses when it differs, so an acceptance never covers a newer marker."""
    lines = ""
    for name in STATE_FILES:
        try:
            lines += f"{name} {hashlib.sha256((releases / name).read_bytes()).hexdigest()}\n"
        except FileNotFoundError:
            lines += f"{name} absent\n"
    return hashlib.sha256(lines.encode()).hexdigest()


def compare(live_path: Path, target: str) -> dict[str, Any]:
    """Everything the switch depends on, read now. ``code`` changes when any of it does."""
    if not SHA.fullmatch(target):
        raise Refused("rollback_to must be the full 40-character commit of a release")
    releases = Path(f"{live_path}.releases")
    state = deploy_state(releases)
    left = release_left(live_path, target)
    check_release(releases / target, target)
    if not (releases / left).is_dir():
        raise Refused(f"release {left}, the one being left, is not on this server")

    stamped = database_revisions()
    packages = {sha: package_hashes(releases / sha) for sha in (target, left)}
    differences = database_differences(
        read_revisions(releases / target), read_revisions(releases / left), stamped)
    differences += [f"packages: {name} differs, and the installed packages stay as they are"
                    for name in PACKAGE_FILES if packages[target][name] != packages[left][name]]

    required, restart, stay, held, older = [], [], [], [], {}
    services = running_services(live_path)
    for unit, service in services.items():
        if usual_restart(unit, service, live_path):
            required.append(unit)
        elif not on_live_path(service.workdir, live_path):
            if service.release in (left, UNREADABLE):
                stay.append(unit)
        elif service.release == target:
            required.append(unit)
        elif unit in REPOINTED | RESTARTED and service.release in (left, UNREADABLE):
            held.append(unit)
        elif service.release in (left, UNREADABLE):
            required.append(unit)
            restart.append(unit)
        else:
            older[unit] = service.release
    differences += [f"service: {unit} is not enabled, so it is on hold and stays on the release being left"
                    for unit in held]
    down = [unit for unit in earlier_required(live_path, left, target) if unit not in services]
    differences += [f"service: {unit} is restarted too, which cuts off what it is doing" for unit in restart]
    differences += [f"service: {unit} is pinned to the release being left, or cannot be read, and is not touched"
                    for unit in stay]
    differences += [f"service: {unit} ran before this switch was first tried and is not running now; "
                    "start it by hand, or accept that it stays down" for unit in down]
    marker = left_marker(releases)
    if marker is not None:
        differences.append(f"deploy: the activation of {marker} never finished; "
                           "check that no deploy or rollback is running")
    bound = [left, target, state, sorted(stamped or ()), packages, differences]
    return {"from": left, "to": target, "state": state, "marker": marker is not None,
            "database": sorted(stamped or ()), "required": required, "restart": restart, "stay": stay + held,
            "older": older, "down": down, "differences": differences,
            "code": hashlib.sha256(json.dumps(bound, sort_keys=True).encode()).hexdigest()[:12]}


def earlier_required(live_path: Path, left: str, target: str) -> list[str]:
    """The services the first try of this same switch had to move. One that died in it is no
    longer running, so a second try would not see it."""
    if live_path.resolve().name != target:
        return []
    try:
        saved = json.loads(Path(f"{live_path}.releases", SAVED_SERVICES).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return []
    except (OSError, ValueError) as exc:
        raise Refused(f"cannot read {SAVED_SERVICES}, the services the first try had to move") from exc
    return saved["required"] if (saved["from"], saved["to"]) == (left, target) else []


def preflight(live_path: Path, target: str, accept: str, state: Path) -> int:
    plan = compare(live_path, target)
    print(f"from {plan['from']}\nto   {plan['to']}")
    print(f"database at {', '.join(plan['database']) or 'an unknown revision'}")
    for unit, release in plan["older"].items():
        print(f"::warning::{unit} already runs another release, {release}, and is left alone")
    if plan["differences"]:
        print("Switching files does not undo these differences:")
        for line in plan["differences"]:
            print(f"  - {line}")
        if accept != plan["code"]:
            print(f"::error::Refused, nothing was changed. If each line above was checked and is acceptable, "
                  f"run again with rollback_accept={plan['code']}")
            return 5
        print("::warning::Going on: rollback_accept names exactly these differences.")
    elif accept:
        print("rollback_accept was given, but there is nothing to accept.")
    else:
        print("No database, package or service difference found.")
    state.write_text(json.dumps(plan), encoding="utf-8")
    return 0


def switch(live_path: Path, state: Path) -> int:
    plan = json.loads(state.read_text(encoding="utf-8"))
    if compare(live_path, plan["to"])["code"] != plan["code"]:
        raise Refused("something changed since the check (database, packages, services or deploy records); "
                      "nothing was switched, run it again")
    first = earlier_required(live_path, plan["from"], plan["to"])
    # Only the script puts it in the releases folder, under the lock and after its own checks:
    # a refused switch must not replace the record of the one that was made.
    services = state.with_name(f"{state.name}.services")
    services.write_text(json.dumps(
        {"from": plan["from"], "to": plan["to"], "required": sorted({*first, *plan["required"]})}), encoding="utf-8")
    script = Path(__file__).resolve().parent / "deploy_release_rollback.sh"
    # --schema-compatible: the preflight compared the database, or its list was accepted.
    return subprocess.run(["bash", str(script), str(live_path), "--schema-compatible",
                           *(["--override-stuck-activation"] if plan["marker"] else []),
                           "--switch", plan["from"], plan["to"], plan["state"], str(services)], check=False).returncode


def restart_others(live_path: Path, state: Path) -> int:
    plan = json.loads(state.read_text(encoding="utf-8"))
    failed = 0
    for unit, service in running_services(live_path).items():
        # Look again: one that stopped, moved or was pinned since the preflight is left alone.
        if (unit in plan["restart"] and service.release in (plan["from"], UNREADABLE)
                and on_live_path(service.workdir, live_path)):
            print(f"restarting {unit}", flush=True)
            if subprocess.run(["sudo", "systemctl", "try-restart", "--", unit], check=False).returncode:
                print(f"::error::{unit} could not be restarted")
                failed = 1
    return failed


def census(live_path: Path, state: Path, wait: float) -> int:
    plan = json.loads(state.read_text(encoding="utf-8"))
    until = time.monotonic() + wait
    while True:
        services = running_services(live_path)
        # Every one that had to move, and any other found on the release that was left.
        wrong = [unit for unit in plan["required"]
                 if unit not in services or services[unit].release != plan["to"]
                 or services[unit].state != "active/running"]
        wrong += [unit for unit, service in services.items()
                  if service.release in (plan["from"], UNREADABLE) and unit not in (*wrong, *plan["stay"])]
        if not wrong or time.monotonic() >= until:
            break
        time.sleep(3)
    for unit, service in services.items():
        print(f"{unit}: {service.release} ({service.state})")
    for unit in plan["stay"]:
        if unit in services:
            print(f"::warning::{unit} runs {services[unit].release}, as listed before the switch")
    for unit in plan["older"]:
        if unit in services and unit not in wrong:
            print(f"::warning::{unit} runs {services[unit].release} and was left alone")
    for unit in plan["down"]:
        if unit not in services:
            print(f"::warning::{unit} is not running, as accepted")
    for unit in wrong:
        if unit in services:
            found = f"runs {services[unit].release} ({services[unit].state})"
        else:
            shown = _show(unit)
            found = f"is not running ({shown.get('ActiveState')}/{shown.get('SubState')})"
        print(f"::error::{unit} {found}, not the release that is now live. "
              "Run the same rollback again once that is fixed or the service is idle.")
    return 1 if wrong else 0


def report(live_path: Path) -> int:
    try:
        live = live_path.resolve().name
        for unit, service in running_services(live_path).items():
            if on_live_path(service.workdir, live_path) and service.release != live:
                print(f"::warning::{unit} is set to the live release but runs {service.release}; "
                      "it needs a restart by hand")
    except (Refused, OSError) as exc:
        print(f"::warning::services not compared ({type(exc).__name__})")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("preflight", "switch", "restart-others", "census", "report"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--live-path", type=Path, required=True)
        if name != "report":
            cmd.add_argument("--state", type=Path, required=True)
        if name == "preflight":
            cmd.add_argument("--to", required=True)
            cmd.add_argument("--accept", default="")
        if name == "census":
            cmd.add_argument("--wait", type=float, default=90)
    args = parser.parse_args(argv)
    try:
        if args.cmd == "preflight":
            return preflight(args.live_path, args.to, args.accept, args.state)
        if args.cmd == "switch":
            return switch(args.live_path, args.state)
        if args.cmd == "restart-others":
            return restart_others(args.live_path, args.state)
        if args.cmd == "census":
            return census(args.live_path, args.state, args.wait)
        return report(args.live_path)
    except Refused as exc:
        print(f"::error::Refused: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
