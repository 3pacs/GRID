"""The weekly copy of the net-call record's anchor file: only that file leaves, only as an append, and trouble is loud."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.test_e2_witness_sync import LINE1, LINE2, Witness, _git, _joined, _tools, _value
from tests.test_net_call_record import FRI, MON, at, world  # noqa: F401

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

    def status(self, code: int, said: str = "PRIVATE") -> None:
        """A stand-in for `status`: notes its arguments and the last file named, prints a private call, exits with ``code``."""
        self.python.write_text(f'#!/usr/bin/env bash\necho "$@" >> {self.seen}\n[ ! -f "${{@: -1}}" ] || cat "${{@: -1}}" >> {self.seen}\n'
                               f"echo PRIVATE >&2\necho '{said}'\nexit {code}\n", encoding="utf-8")
        self.python.chmod(0o755)

    def real_status(self, world) -> None:  # noqa: F811
        """The real command line, on the record in ``world`` and at its time."""
        driver = self.tmp / "driver.py"
        driver.write_text(f"""
import sys
from datetime import datetime
from pathlib import Path
from scripts import net_call_record as n
real, now = n.load_registration, datetime.fromisoformat({world.now.isoformat()!r})
n.load_registration = lambda repo=None: real(Path({str(world.repo)!r}))
class Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return now
n.datetime = Clock
sys.exit(n.main(sys.argv[4:]))
""", encoding="utf-8")
        self.python.write_text(f'#!/usr/bin/env bash\nPYTHONPATH="$PWD" exec {sys.executable} {driver} "$@"\n', encoding="utf-8")
        self.board = world.log_dir

    def anchors(self, data: bytes) -> None:
        (self.board / NAME).write_bytes(data)

    def go(self, path: Path | None = None, sync: Path | None = None, extra: dict | None = None) -> subprocess.CompletedProcess:
        env = {**os.environ, "E2_VAULT_SYNC": str(sync or self.good_sync), "E2_WITNESS_LOCK_WAIT_S": "2",
               "E2_PAPERLOG_CLONE": str(self.paperlog), "NET_CALL_LOG_DIR": str(self.board), "NET_CALL_LOCK": str(self.lock),
               "NET_CALL_PYTHON": str(self.python), "NET_CALL_OTHER_CLONES": str(self.other),
               "NET_CALL_TEST_ORIGIN": str(self.origin), **(extra or {})}
        return subprocess.run(["bash", str(SCRIPT), str(path or self.clone)], check=False, env=env, capture_output=True, text=True)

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
    asked = f"-B -m scripts.net_call_record status --log-dir {c.board}"
    assert seen.startswith(f"{asked}\n{asked} --anchor ") and seen.endswith(LINE1.decode())   # before the copy, then against it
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


def untouched(c, before: str) -> bool:
    return c.origin_head() == before and not (c.clone / "05-GRID").exists() and _git(c.clone, "log", "-1", "--format=%s") == "seed\n"


def test_a_record_that_has_stopped_is_copied_and_still_fails(c):
    c.anchors(LINE1)
    c.status(1, '{"newest_call": "PRIVATE",\n  "behind": [\n    "2027-01-04"\n  ]}')
    result = c.go()
    assert result.returncode == 7 and "left out a session" in result.stdout and "PRIVATE" not in result.stdout + result.stderr
    assert c.pushed().encode() == LINE1


@pytest.mark.parametrize("code", [1, 2, 127], ids=["python-crashed", "refused", "no-python"])
def test_a_record_status_does_not_vouch_for_is_never_copied(c, code):
    before = c.origin_head()
    c.anchors(LINE1)
    c.status(code)
    result = c.go()
    assert result.returncode == 6 and "nothing copied" in result.stdout and "PRIVATE" not in result.stdout + result.stderr
    assert untouched(c, before)


def test_with_the_real_record_healthy_stopped_and_broken(c, world):  # noqa: F811
    before = c.origin_head()
    world.open()
    log = world.log_dir / "net_call_record_v1.jsonl"
    good = log.read_bytes()
    log.write_bytes(good.replace(b"elsewhere", b"somewhere"))            # broken before the first copy
    c.real_status(world)
    result = c.go()
    assert result.returncode == 6 and untouched(c, before), result.stdout + result.stderr
    log.write_bytes(good)
    result = c.go()
    assert result.returncode == 0, result.stdout + result.stderr
    assert c.pushed().encode() == (world.log_dir / NAME).read_bytes()
    world.run(MON, 15, 31)
    world.now = at(FRI, 21)                                              # three sessions later, nobody ran it
    c.real_status(world)
    result = c.go()
    assert result.returncode == 7, result.stdout + result.stderr
    assert c.pushed().encode() == (world.log_dir / NAME).read_bytes() and c.pushed().count("\n") == 2
    assert "newest_call" not in result.stdout + result.stderr


@pytest.mark.parametrize("url", ["https://github.com/3pacs/GRID.git", "https://github.com/3pacs/obsidian-vault-public", "https://x:secret@evil.example/3pacs/obsidian-vault",
                                 "https://github.com.evil.example/3pacs/obsidian-vault"])
@pytest.mark.parametrize("how", ["fetch", "pushurl", "second-pushurl", "insteadOf"])
def test_any_other_destination_is_refused_before_a_byte_is_written(c, url, how):
    before = c.origin_head()
    c.anchors(LINE1)
    if how == "fetch":
        _git(c.clone, "remote", "set-url", "origin", url)
        _git(c.clone, "remote", "set-url", "--push", "origin", str(c.origin))
    elif how == "insteadOf":
        _git(c.clone, "config", f"url.{url}.pushInsteadOf", str(c.origin))
    else:
        if how == "second-pushurl":
            _git(c.clone, "remote", "set-url", "--add", "--push", "origin", str(c.origin))
        _git(c.clone, "remote", "set-url", "--add", "--push", "origin", url)
    result = c.go()
    assert result.returncode == 2 and "something other than" in result.stdout and "secret" not in result.stdout + result.stderr
    assert untouched(c, before)


@pytest.mark.parametrize("url", ["https://github.com/3pacs/obsidian-vault.git", "git@github.com:3pacs/obsidian-vault.git", "ssh://git@github.com/3pacs/obsidian-vault"])
def test_the_owners_vault_is_the_destination_and_a_local_one_is_for_tests_only(c, url):
    before = c.origin_head()
    c.anchors(LINE1)
    assert c.go(extra={"NET_CALL_TEST_ORIGIN": ""}).returncode == 2 and untouched(c, before)
    _git(c.clone, "remote", "set-url", "origin", url)
    c.status(2)                                                          # stops right after the address was accepted
    assert c.go(extra={"NET_CALL_TEST_ORIGIN": ""}).returncode == 6


@pytest.mark.parametrize("case, code", [("folder-link", 2), ("parent-link", 2), ("file-link", 4), ("attributes-link", 4), ("extra-file", 4), ("ignored-file", 4),
                                        ("stray", 3), ("off-main", 2)])
def test_a_clone_that_is_not_as_expected_is_refused_before_a_byte_is_written(c, case, code):
    before = c.origin_head()
    c.anchors(LINE1)
    outside, folder = c.tmp / "outside", c.clone / FOLDER
    outside.mkdir()
    folder.parent.mkdir(parents=True)
    if case == "folder-link":
        folder.symlink_to(outside)
    elif case == "parent-link":
        folder.parent.rmdir()
        folder.parent.symlink_to(outside)
    elif case == "stray":
        (c.clone / "note.md").write_text("x\n", encoding="utf-8")
    elif case == "off-main":
        _git(c.clone, "checkout", "-q", "-b", "side")
    else:
        folder.mkdir()
        if case == "file-link":
            (folder / NAME).symlink_to(outside / NAME)
        elif case == "attributes-link":
            (folder / ".gitattributes").symlink_to(outside / "a")
        else:
            (folder / "net_call_record_v1.jsonl").write_text("x\n", encoding="utf-8")
            if case == "ignored-file":
                (c.clone / ".git/info/exclude").write_text("*.jsonl\n", encoding="utf-8")
    result = c.go()
    assert result.returncode == code, result.stdout + result.stderr
    assert c.origin_head() == before and list(outside.iterdir()) == [] and not (folder / NAME).is_file()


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
    assert "NET_CALL_TEST_ORIGIN" not in (SYSTEMD / "grid-net-call-record-anchor-copy.service.template").read_text(encoding="utf-8")
    record = (SYSTEMD / "grid-net-call-record.service.template").read_text(encoding="utf-8")
    assert f"05-GRID/Paper-Log/net-call-record/{NAME}" in record         # the place written in the record's first line
    assert '"05-GRID/Paper-Log/net-call-record"' in text and "/tmp/grid-net-call-record.lock" in text and "/tmp/grid-net-call-record.lock" in record
