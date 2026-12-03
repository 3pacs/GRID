"""deploy/python314/install_base_units.sh, offline: temp unit dir, stub systemctl, stub install.

The installed fixtures are built from the repo units by putting /usr/bin/python3 back and dropping the comment block
above ExecStart, i.e. what the PR claims the host has. Real host parity is the script's own preflight, run there.
"""
from __future__ import annotations

import grp
import hashlib
import os
import pwd
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy" / "python314" / "install_base_units.sh"
SRC = ROOT / "server_setup"
UNITS = ["grid-api", "grid-hermes", "grid-scheduler", "grid-coordinator", "grid-worker"]
VENV = "ExecStart=/data/grid_v4/grid_venv-314/bin/python "
OLD = "ExecStart=/usr/bin/python3 "

SYSTEMCTL_STUB = """#!/usr/bin/env bash
here=$(dirname "$0")
echo "$*" >> "$here/systemctl.log"
case "$1" in
  daemon-reload) if [ -n "${STUB_BUMP_PID:-}" ]; then echo 2 > "$here/pid"; fi ;;
  show)
    case "$3" in
      MainPID) cat "$here/pid" 2>/dev/null || echo 1 ;;
      ExecStart) echo "{ path=/data/grid_v4/grid_venv-314/bin/python ; argv[]=/data/grid_v4/grid_venv-314/bin/python $5 ; ignore_errors=no ; start_time=[x] }" ;;
      NeedDaemonReload) echo no ;;
    esac ;;
esac
exit 0
"""

# STUB_FAIL_UNIT: leave a half-written file and fail, like a full disk mid-copy.
# STUB_AFTER_UNIT + STUB_TOUCH_FILE: after installing that unit, append a line to another file (an outside writer).
INSTALL_STUB = """#!/usr/bin/env bash
dest="${@: -1}"
name=$(basename "$dest")
if [ "$name" = "${STUB_FAIL_UNIT:-}" ]; then echo "[Unit" > "$dest"; exit 1; fi
%s "$@" || exit $?
if [ "$name" = "${STUB_AFTER_UNIT:-}" ]; then echo "# changed by someone else" >> "$STUB_TOUCH_FILE"; fi
"""


def installed_text(repo_text: str) -> str:
    lines = repo_text.split("\n")
    at = next(i for i, line in enumerate(lines) if line.startswith("ExecStart="))
    top = at
    while top > 0 and lines[top - 1].startswith("# "):
        top -= 1
    assert top < at and lines[at].startswith(VENV)
    lines[at] = OLD + lines[at][len(VENV):]
    return "\n".join(lines[:top] + lines[at:])


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def executable(path: Path, text: str) -> Path:
    path.write_text(text)
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return path


@pytest.fixture
def host(tmp_path: Path) -> dict:
    target, backups, stub, src = tmp_path / "etc", tmp_path / "backups", tmp_path / "bin", tmp_path / "src"
    target.mkdir()
    stub.mkdir()
    src.mkdir()
    for u in UNITS:
        shutil.copyfile(SRC / f"{u}.service", src / f"{u}.service")
        (target / f"{u}.service").write_text(installed_text((SRC / f"{u}.service").read_text()))
        os.utime(target / f"{u}.service", (1_700_000_000, 1_700_000_000))
    executable(stub / "systemctl", SYSTEMCTL_STUB)
    real_install = shutil.which("install")
    assert real_install
    executable(stub / "install", INSTALL_STUB % real_install)
    original = {u: (target / f"{u}.service").read_bytes() for u in UNITS}
    return {"target": target, "backups": backups, "stub": stub, "src": src, "original": original}


def run(host: dict, *args: str, fail_install: bool = False, **extra: str) -> subprocess.CompletedProcess:
    env = dict(
        os.environ,
        GRID_UNITS_SRC=str(host["src"]),
        GRID_UNITS_INSTALL=str(host["stub"] / "install"),
        GRID_UNITS_TARGET=str(host["target"]),
        GRID_UNITS_BACKUP_ROOT=str(host["backups"]),
        GRID_UNITS_SYSTEMCTL=str(host["stub"] / "systemctl"),
        GRID_UNITS_OWNER=pwd.getpwuid(os.getuid()).pw_name,
        GRID_UNITS_GROUP=grp.getgrgid(os.getgid()).gr_name,
        **extra,
    )
    if fail_install:
        env["STUB_FAIL_UNIT"] = "grid-scheduler.service"
    return subprocess.run(["bash", str(SCRIPT), *args], capture_output=True, text=True, env=env, check=False)


def systemctl_calls(host: dict) -> list[str]:
    log = host["stub"] / "systemctl.log"
    return [c for c in log.read_text().splitlines() if not c.startswith("show ")] if log.exists() else []


def live(host: dict, u: str) -> bytes:
    return (host["target"] / f"{u}.service").read_bytes()


def run_dirs(host: dict) -> list[Path]:
    return sorted(host["backups"].glob("run-*"))


def assert_before_images(run_dir: Path, expected: dict) -> None:
    sums = dict(reversed(line.split("  ")) for line in (run_dir / "SHA256SUMS").read_text().splitlines())
    for u in UNITS:
        assert (run_dir / f"{u}.service").read_bytes() == expected[u]
        assert sums[f"{u}.service"] == sha(run_dir / f"{u}.service")


def test_repo_units_have_the_shape_the_script_expects():
    for u in UNITS:
        text = (SRC / f"{u}.service").read_text()
        assert sum(line.startswith("ExecStart=") for line in text.splitlines()) == 1
        assert installed_text(text) != text


def test_check_is_read_only(host):
    result = run(host, "check")
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("pending") == 5 and "preflight PASS" in result.stdout
    assert all(live(host, u) == host["original"][u] for u in UNITS)
    assert not host["backups"].exists() and systemctl_calls(host) == []


def test_happy_path_writes_all_five_then_one_reload_and_no_restart(host):
    result = run(host, "apply")
    assert result.returncode == 0, result.stdout + result.stderr
    assert all(live(host, u) == (host["src"] / f"{u}.service").read_bytes() for u in UNITS)
    assert all(stat.S_IMODE((host["target"] / f"{u}.service").stat().st_mode) == 0o644 for u in UNITS)
    assert systemctl_calls(host) == ["daemon-reload"]
    (run_dir,) = run_dirs(host)
    assert_before_images(run_dir, host["original"])
    assert "effective ExecStart and MainPID unchanged" in result.stdout


@pytest.mark.parametrize(
    ("unit", "old", "new"),
    [
        ("grid-worker", "RestartSec=15", "RestartSec=20"),                    # last unit: all five are checked first
        ("grid-api", "EnvironmentFile=", "# local note\nEnvironmentFile="),   # an extra comment elsewhere
        ("grid-scheduler", "-m ingestion.scheduler", "-m ingestion.scheduler --once"),  # ExecStart arguments
        ("grid-hermes", OLD, "ExecStart=/usr/bin/python3.10 "),               # a different old interpreter
    ],
)
def test_one_unexpected_difference_aborts_before_any_write(host, unit, old, new):
    path = host["target"] / f"{unit}.service"
    text = path.read_text()
    assert old in text
    path.write_text(text.replace(old, new, 1))
    tampered = path.read_bytes()

    assert run(host, "check").returncode == 2
    result = run(host, "apply")
    assert result.returncode == 2, result.stdout + result.stderr
    assert "preflight FAILED" in result.stderr and f"MISMATCH  {unit}.service" in result.stdout
    for u in UNITS:
        assert live(host, u) == (tampered if u == unit else host["original"][u])
    assert systemctl_calls(host) == []


def test_write_failure_on_unit_three_restores_units_one_to_three(host):
    result = run(host, "apply", fail_install=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "WRITE FAILED grid-scheduler.service" in result.stderr
    for u in UNITS:
        assert live(host, u) == host["original"][u]
        assert (host["target"] / f"{u}.service").stat().st_mtime == 1_700_000_000
    assert "restored  grid-api.service" in result.stdout and "restored  grid-hermes.service" in result.stdout
    assert "wrote     grid-coordinator.service" not in result.stdout
    assert systemctl_calls(host) == []


def test_retry_keeps_the_first_runs_before_images(host):
    assert run(host, "apply", fail_install=True).returncode == 1
    first = run_dirs(host)[0]
    first_bytes = {p.relative_to(first): p.read_bytes() for p in first.rglob("*") if p.is_file()}

    retry = run(host, "apply")
    assert retry.returncode == 0, retry.stdout + retry.stderr
    again = run(host, "apply")          # nothing left to write: a fresh run dir, no reload
    assert again.returncode == 0 and "nothing to write" in again.stdout

    dirs = run_dirs(host)
    assert len(dirs) == 3 and len({d.name for d in dirs}) == 3
    assert {p.relative_to(first): p.read_bytes() for p in first.rglob("*") if p.is_file()} == first_bytes
    assert_before_images(first, host["original"])
    images = [{u: (d / f"{u}.service").read_bytes() for u in UNITS} for d in dirs]
    repo = {u: (host["src"] / f"{u}.service").read_bytes() for u in UNITS}
    assert images.count(host["original"]) == 2 and images.count(repo) == 1   # failed run, retry, no-op run
    assert systemctl_calls(host) == ["daemon-reload"]


def test_restore_puts_the_before_images_back(host):
    assert run(host, "apply").returncode == 0
    (run_dir,) = run_dirs(host)
    result = run(host, "restore", str(run_dir))
    assert result.returncode == 0, result.stdout + result.stderr
    assert all(live(host, u) == host["original"][u] for u in UNITS)
    assert systemctl_calls(host) == ["daemon-reload", "daemon-reload"]


def test_changed_main_pid_after_reload_fails_the_post_check(host):
    result = run(host, "apply", STUB_BUMP_PID="1")
    assert result.returncode == 3, result.stdout + result.stderr
    assert "restore" in result.stderr


def test_unit_drifted_after_capture_is_left_as_found_and_earlier_writes_restored(host):
    """Unit 1 valid and written; unit 2 changed by an outside writer after capture (during unit 1's install)."""
    hermes = host["target"] / "grid-hermes.service"
    result = run(host, "apply", STUB_AFTER_UNIT="grid-api.service", STUB_TOUCH_FILE=str(hermes))
    assert result.returncode == 1, result.stdout + result.stderr
    assert "wrote     grid-api.service" in result.stdout
    assert "DRIFT     grid-hermes.service" in result.stderr
    assert live(host, "grid-api") == host["original"]["grid-api"]                 # this run's write undone
    assert live(host, "grid-hermes") == host["original"]["grid-hermes"] + b"# changed by someone else\n"
    for u in UNITS[2:]:                                                           # nothing later written
        assert live(host, u) == host["original"][u]
    assert "wrote     grid-scheduler" not in result.stdout
    assert systemctl_calls(host) == []


def test_repo_source_changed_after_preflight_installs_the_staged_bytes(host):
    """The approved bytes are staged and pinned at preflight; a later change to the source is not installed."""
    approved = (host["src"] / "grid-hermes.service").read_bytes()
    result = run(host, "apply", STUB_AFTER_UNIT="grid-api.service",
                 STUB_TOUCH_FILE=str(host["src"] / "grid-hermes.service"))
    assert result.returncode == 0, result.stdout + result.stderr
    assert (host["src"] / "grid-hermes.service").read_bytes() != approved
    assert live(host, "grid-hermes") == approved
    (run_dir,) = run_dirs(host)
    assert (run_dir / "incoming" / "grid-hermes.service").read_bytes() == approved
    assert systemctl_calls(host) == ["daemon-reload"]
