#!/usr/bin/env python3
"""Checks around stepping GRID back to an older release (deploy.yml, input ``rollback_to``).

Standard library, plus psycopg2 for one read of ``alembic_version``. Writes nothing on the
server except the ``--state`` file the caller names.

    release_switch.py preflight --live-path P --to SHA --state F [--accept CODE]
        Compares the release to go to with the one being left and prints every difference
        that switching files does not undo:
          - database changes the target release does not know, or needs and lacks
          - Python package files that differ (all releases share the installed packages)
          - services running the release being left that the usual restarts skip: one set to
            the live path is restarted by ``restart-others``, one pinned to a release stays
          - an activation marker left by a deploy that never finished
        Exit 0 when there is none, or when CODE is the code printed for exactly this list.
        Exit 5 when there are some and CODE is missing or is for another list.
        Exit 1 when the switch cannot be made at all.
    release_switch.py switch --live-path P --state F
        Makes the switch the preflight approved, through deploy_release_rollback.sh.
    release_switch.py restart-others --live-path P --state F
        Restarts the services the preflight listed for it.
    release_switch.py census --live-path P --state F [--wait S]
        After the restarts: exit 1 while a service still runs the release that was left,
        unless the preflight listed it as pinned.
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

SHA = re.compile(r"[0-9a-f]{40}")
# Restarted by deploy.yml on every deploy, when active and set to the live path.
RESTARTED = {
    "grid-api.service", "grid-hermes.service", "grid-coordinator.service",
    "grid-goal-worker@grid-svr.service", "grid-worker.service", "astrogrid-api.service",
}
# Exit by themselves when the live path moves; systemd starts them again.
SELF_RESTARTING = {"grid-gamma-time.service", "grid-spy-band-flags.service"}
PACKAGE_FILES = (
    "requirements.txt",
    "deploy/python314/requirements-runtime.txt",
    "deploy/python314/constraints-3.14.txt",
)
SHOWN = "MainPID,WorkingDirectory,Type,UnitFileState"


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


def package_differences(target: Path, left: Path) -> list[str]:
    def content(root: Path, name: str) -> bytes | None:
        try:
            return (root / name).read_bytes()
        except FileNotFoundError:
            return None
    return [f"packages: {name} differs, and the installed packages stay as they are"
            for name in PACKAGE_FILES if content(target, name) != content(left, name)]


def _systemctl(*args: str) -> str:
    done = subprocess.run(["systemctl", *args], capture_output=True, text=True, check=False)
    if done.returncode:
        raise Refused(f"systemctl {args[0]} failed")
    return done.stdout


def _cwd(pid: str, proc: str) -> str:
    link = f"{proc}/{pid}/cwd"
    try:
        return os.readlink(link)
    except PermissionError:
        done = subprocess.run(["sudo", "-n", "readlink", link], capture_output=True, text=True, check=False)
        return done.stdout.strip() if done.returncode == 0 else ""
    except OSError:
        return ""


def running_services(live_path: Path, proc: str = "/proc") -> dict[str, tuple[str, str, bool]]:
    """unit -> (release its main process runs in, configured directory, enabled), daemons only.

    A daemon whose process folder cannot be read is given the release "unreadable": it must
    not pass for one that has moved.
    """
    releases = f"{live_path}.releases/"
    listed = _systemctl("list-units", "--type=service", "--state=active,activating", "--plain",
                        "--no-legend", "--no-pager", "grid-*", "astrogrid-*")
    out: dict[str, tuple[str, str, bool]] = {}
    for unit in sorted({line.split()[0] for line in listed.splitlines() if line.split()}):
        shown = dict(line.partition("=")[::2] for line in
                     _systemctl("show", f"--property={SHOWN}", "--", unit).splitlines())
        pid, workdir = shown.get("MainPID", ""), shown.get("WorkingDirectory", "")
        if shown.get("Type") == "oneshot" or not pid.isdigit() or pid == "0":
            continue
        cwd, enabled = _cwd(pid, proc), shown.get("UnitFileState") == "enabled"
        if cwd.startswith(releases):
            out[unit] = (cwd[len(releases):].split("/")[0].removesuffix(" (deleted)"), workdir, enabled)
        elif not cwd and (workdir == str(live_path) or workdir.startswith(releases)):
            out[unit] = ("unreadable", workdir, enabled)
    return out


def usual_restart(unit: str, workdir: str, enabled: bool, live_path: Path) -> bool:
    """Whether the deploy steps, or the service itself, take it to the new release."""
    return workdir == str(live_path) and (unit in SELF_RESTARTING or (unit in RESTARTED and enabled))


def left_marker(releases: Path) -> str | None:
    try:
        text = (releases / ".activation-in-progress").read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    found = re.match(r"label=([A-Za-z0-9._-]+) ", text)
    return found[1] if found else "unknown"


def preflight(live_path: Path, target: str, accept: str, state: Path) -> int:
    if not SHA.fullmatch(target):
        raise Refused("rollback_to must be the full 40-character commit of a release")
    releases = Path(f"{live_path}.releases")
    left = release_left(live_path, target)
    check_release(releases / target, target)
    if not (releases / left).is_dir():
        raise Refused(f"release {left}, the one being left, is not on this server")

    differences = database_differences(
        read_revisions(releases / target), read_revisions(releases / left), database_revisions())
    differences += package_differences(releases / target, releases / left)
    stay, restart = [], []
    for unit, (release, workdir, enabled) in running_services(live_path).items():
        if release in (left, "unreadable") and not usual_restart(unit, workdir, enabled, live_path):
            (restart if workdir == str(live_path) else stay).append(unit)
    differences += [f"service: {unit} is restarted too, which cuts off what it is doing" for unit in restart]
    differences += [f"service: {unit} is pinned to the release being left and stays on it" for unit in stay]
    marker = left_marker(releases)
    if marker is not None:
        differences.append(f"deploy: the activation of {marker} never finished; "
                           "check that no deploy or rollback is running")

    print(f"from {left}\nto   {target}")
    if differences:
        code = hashlib.sha256("\n".join([left, target, *differences]).encode()).hexdigest()[:12]
        print("Switching files does not undo these differences:")
        for line in differences:
            print(f"  - {line}")
        if accept != code:
            print(f"::error::Refused, nothing was changed. If each line above was checked and is acceptable, "
                  f"run again with rollback_accept={code}")
            return 5
        print("::warning::Going on: rollback_accept names exactly these differences.")
    elif accept:
        print("rollback_accept was given, but there is nothing to accept.")
    else:
        print("No database, package or service difference found.")
    state.write_text(json.dumps({"from": left, "to": target, "stay": stay,
                                 "restart": restart, "marker": marker is not None}),
                     encoding="utf-8")
    return 0


def switch(live_path: Path, state: Path) -> int:
    plan = json.loads(state.read_text(encoding="utf-8"))
    script = Path(__file__).resolve().parent / "deploy_release_rollback.sh"
    # --schema-compatible: the preflight compared the database, or its list was accepted.
    return subprocess.run(["bash", str(script), str(live_path), "--schema-compatible",
                           *(["--override-stuck-activation"] if plan["marker"] else []),
                           "--switch", plan["from"], plan["to"]], check=False).returncode


def restart_others(live_path: Path, state: Path) -> int:
    plan = json.loads(state.read_text(encoding="utf-8"))
    for unit, (release, workdir, _) in running_services(live_path).items():
        # Look again: one that stopped or moved since the preflight is left alone.
        if unit in plan["restart"] and release in (plan["from"], "unreadable") and workdir == str(live_path):
            print(f"restarting {unit}")
            if subprocess.run(["sudo", "systemctl", "try-restart", "--", unit], check=False).returncode:
                print(f"::error::{unit} could not be restarted")
    return 0  # the census decides


def census(live_path: Path, state: Path, wait: float) -> int:
    plan = json.loads(state.read_text(encoding="utf-8"))
    until = time.monotonic() + wait
    while True:
        services = running_services(live_path)
        behind = sorted(u for u, (release, _, _) in services.items()
                        if release in (plan["from"], "unreadable") and u not in plan["stay"])
        if not behind or time.monotonic() >= until:
            break
        time.sleep(3)
    for unit, (release, _, _) in services.items():
        print(f"{unit}: {release}")
    for unit in plan["stay"]:
        if services.get(unit, ("",))[0] in (plan["from"], "unreadable"):
            print(f"::warning::{unit} still runs {plan['from']}, as listed before the rollback")
    for unit in behind:
        print(f"::error::{unit} does not run the release that is now live. "
              "Run the same rollback again once it is idle.")
    return 1 if behind else 0


def report(live_path: Path) -> int:
    try:
        live = live_path.resolve().name
        for unit, (release, workdir, _) in running_services(live_path).items():
            if workdir == str(live_path) and release != live:
                print(f"::warning::{unit} is set to the live release but runs {release}; "
                      "it needs a restart by hand")
    except Refused as exc:
        print(f"::warning::services not compared: {exc}")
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
