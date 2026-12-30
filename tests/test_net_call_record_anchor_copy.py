"""The weekly copy of the net-call record's anchor file: only that file leaves, only as an append, and trouble is loud."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from tests.test_e2_witness_sync import LINE1, LINE2, Witness, _git, _joined, _tools, _value

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "scripts" / "net_call_record_anchor_copy.sh"
SYSTEMD = REPO / "deploy" / "systemd"
FOLDER = "05-GRID/Paper-Log/net-call-record"
NAME = "net_call_record_v1.anchors.jsonl"
CLONE = "/home/grid/dev/obsidian-vault-netcallwitness"


class Copy(Witness):
    def __init__(self, tmp_path: Path) -> None:
        super().__init__(tmp_path)
        self.seen = tmp_path / "status-args"
        self.python = tmp_path / "python"
        self.other = tmp_path / "obsidian-vault-other"
        self.status(0)
        (self.board / "net_call_record_v1.jsonl").write_bytes(b'{"calls":"PRIVATE"}\n')

    def status(self, code: int) -> None:
        """A stand-in for `status`: notes its arguments and the copy it was given, prints a private call, exits with ``code``."""
        self.python.write_text(f'#!/usr/bin/env bash\necho "$@" > {self.seen}\ncat "${{@: -1}}" >> {self.seen}\n'
                               f'echo PRIVATE; echo PRIVATE >&2\nexit {code}\n', encoding="utf-8")
        self.python.chmod(0o755)

    def anchors(self, data: bytes) -> None:
        (self.board / NAME).write_bytes(data)

    def go(self, path: Path | None = None, sync: Path | None = None) -> subprocess.CompletedProcess:
        env = {**os.environ, "E2_VAULT_SYNC": str(sync or self.good_sync), "E2_WITNESS_LOCK_WAIT_S": "2",
               "E2_PAPERLOG_CLONE": str(self.paperlog), "NET_CALL_LOG_DIR": str(self.board), "NET_CALL_LOCK": str(self.lock),
               "NET_CALL_PYTHON": str(self.python), "NET_CALL_OTHER_CLONES": str(self.other)}
        return subprocess.run(["bash", str(SCRIPT), str(path or self.clone)], env=env, capture_output=True, text=True)

    def pushed(self) -> str:
        return _git(self.origin, "show", f"main:{FOLDER}/{NAME}")


@pytest.fixture
def c(tmp_path):
    missing = _tools()
    if missing:
        pytest.skip(f"{missing} is not available")
    return Copy(tmp_path)


def test_only_the_anchor_file_leaves_and_the_record_is_checked_against_the_pushed_copy(c):
    c.anchors(LINE1)
    result = c.go()
    assert result.returncode == 0, result.stdout + result.stderr
    assert sorted(_git(c.origin, "show", "--name-only", "--format=", "main").split()) == [f"{FOLDER}/.gitattributes", f"{FOLDER}/{NAME}"]
    assert _git(c.origin, "log", "-1", "--format=%s", "main").startswith("net-call record: witness anchors")
    seen = c.seen.read_text()
    assert seen.startswith(f"-B -m scripts.net_call_record status --log-dir {c.board} --anchor ") and seen.endswith(LINE1.decode())
    assert "PRIVATE" not in result.stdout + result.stderr + _git(c.origin, "grep", "-l", "", "main")
    before = c.origin_head()
    assert c.go().returncode == 0 and c.origin_head() == before          # Saturday, nothing new: no commit
    c.anchors(LINE1 + LINE2)
    assert c.go().returncode == 0 and c.pushed().encode() == LINE1 + LINE2


@pytest.mark.parametrize("data", [LINE2, LINE2 + LINE1, LINE1[:-9] + b'"t9"}\n' + LINE2], ids=["cut", "reordered", "rebuilt"])
def test_a_rewritten_record_never_replaces_the_copy(c, data):
    c.anchors(LINE1)
    assert c.go().returncode == 0
    before = c.origin_head()
    c.anchors(data)
    result = c.go()
    assert result.returncode == 4 and "not a pure append" in result.stdout
    assert c.origin_head() == before
    c.anchors(LINE1 + LINE2)                                             # put right: the next run goes through by itself
    assert c.go().returncode == 0


def test_a_record_that_has_stopped_is_copied_and_still_fails(c):
    c.anchors(LINE1)
    c.status(1)
    result = c.go()
    assert result.returncode == 7 and "status fails" in result.stdout and "PRIVATE" not in result.stdout + result.stderr
    assert c.pushed().encode() == LINE1


def test_no_anchor_file_another_jobs_clone_and_a_lost_push_all_fail(c):
    before = c.origin_head()
    assert c.go().returncode == 6
    c.anchors(LINE1)
    assert c.go(sync=c.dead_sync).returncode == 5
    c.clone.rename(c.other)
    result = c.go(c.other)
    assert result.returncode == 2 and "another job" in result.stdout
    assert c.go(c.tmp / "nowhere").returncode == 2
    assert c.origin_head() == before


@pytest.mark.unit
def test_the_unit_runs_the_script_on_its_own_clone_once_a_week_with_two_more_tries():
    service = _joined((SYSTEMD / "grid-net-call-record-anchor-copy.service.template").read_text(encoding="utf-8"))
    assert _value(service, "ExecStart") == f"/bin/bash /data/grid_v4/grid_release/scripts/net_call_record_anchor_copy.sh {CLONE}"
    assert _value(service, "User") == "grid" and _value(service, "UMask") == "0077"
    timer = _joined((SYSTEMD / "grid-net-call-record-anchor-copy.timer.template").read_text(encoding="utf-8"))
    assert _value(timer, "OnCalendar") == "Fri,Sat,Sun *-*-* 22:15:00 America/New_York"
    assert f'CLONE="${{1:-{CLONE}}}"' in SCRIPT.read_text(encoding="utf-8")
    text = SCRIPT.read_text(encoding="utf-8")
    record = (SYSTEMD / "grid-net-call-record.service.template").read_text(encoding="utf-8")
    assert f"05-GRID/Paper-Log/net-call-record/{NAME}" in record         # the place written in the record's first line
    assert '"05-GRID/Paper-Log/net-call-record"' in text and "/tmp/grid-net-call-record.lock" in text and "/tmp/grid-net-call-record.lock" in record
