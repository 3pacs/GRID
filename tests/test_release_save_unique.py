"""What only an old release holds is saved before the deploy deletes it."""

from __future__ import annotations

import importlib.util
import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "release_save_unique.py"
spec = importlib.util.spec_from_file_location("release_save_unique", SCRIPT)
saver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(saver)


def git(repo, *args):
    subprocess.run(["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args], check=True, capture_output=True)


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


@pytest.fixture
def box(tmp_path):
    """An old release and the live one, which starts as its copy like in a deploy."""
    old, live = tmp_path / "releases" / "old", tmp_path / "releases" / "live"
    write(old / "app.py", "one\n")
    write(old / ".gitignore", "outputs/\n.server-logs/\n")
    git(tmp_path, "init", "-q", str(old))
    git(old, "add", ".")
    git(old, "commit", "-qm", "first")
    write(old / "outputs/seed.json", "seed")
    write(old / ".server-logs/errors.jsonl", '{"n": 1}\n')
    shutil.copytree(old, live, symlinks=True)
    (tmp_path / "outputs").mkdir()
    return old, live, tmp_path / "outputs" / "archive"


def run(box, capsys):
    code = saver.main([str(p) for p in box])
    out = capsys.readouterr()
    assert out.out == ""
    return code, out.err.strip()


def test_nothing_of_its_own_writes_nothing(box, capsys):
    old, _live, archive = box
    write(old / "pwa_dist/app.js", "built")
    write(old / "pwa/node_modules/x/index.js", "installed")
    write(old / "pkg/__pycache__/a.pyc", "compiled")
    assert run(box, capsys) == (0, "saved 0 files and 0 error log lines, 0 bytes")
    assert not archive.exists()


def test_saves_missing_differing_and_edited_files_and_new_error_lines(box, capsys):
    old, live, archive = box
    write(old / "outputs/research/only.json", "result")
    write(old / "outputs/seed.json", "newer")
    write(old / "app.py", "edited\n")
    write(old / ".server-logs/errors.jsonl", '{"n": 1}\n{"n": 2}\n')
    write(old / ".server-logs/errors.2026.jsonl", '{"n": 3}\n{"n": 4}\n')
    write(live / ".server-logs/errors.1.jsonl", '{"n": 3}\n')
    code, said = run(box, capsys)
    assert (code, said) == (0, "saved 3 files and 2 error log lines, 36 bytes")
    home = archive / "old" / "files"
    assert {str(p.relative_to(home)): p.read_text() for p in home.rglob("*") if p.is_file()} == {
        "outputs/research/only.json": "result",
        "outputs/seed.json": "newer",
        "app.py": "edited\n",
        ".server-logs/errors.jsonl": '{"n": 2}\n',
        ".server-logs/errors.2026.jsonl": '{"n": 4}\n',
    }
    assert (home / "app.py").stat().st_mode & 0o777 == 0o600
    assert archive.stat().st_mode & 0o777 == 0o700
    subprocess.run(["sha256sum", "--quiet", "-c", next((archive / "old").glob("SHA256SUMS-*")).name], cwd=archive / "old", check=True)
    # The release itself is untouched, and a second run changes nothing.
    assert (old / "outputs/research/only.json").read_text() == "result"
    before = sorted((p, p.stat().st_mtime_ns) for p in archive.rglob("*"))
    assert run(box, capsys) == (code, said)
    assert sorted((p, p.stat().st_mtime_ns) for p in archive.rglob("*")) == before


def test_keeps_a_release_whose_file_clashes_with_the_archive(box, capsys):
    old, _live, archive = box
    write(old / "outputs/a.json", "mine")
    write(archive / "old/files/outputs/a.json", "other")
    assert run(box, capsys) == (1, "not saved: the archive already holds another version of a file")
    assert (archive / "old/files/outputs/a.json").read_text() == "other"


@pytest.mark.parametrize("how", ["branch", "stash"])
def test_keeps_a_release_with_a_commit_of_its_own(box, capsys, how):
    old, _live, _archive = box
    write(old / "app.py", "local\n")
    if how == "stash":
        git(old, "stash")
    else:
        git(old, "commit", "-qam", "local")
    assert run(box, capsys) == (1, "not saved: it holds a commit that the live release lacks")


def test_compares_the_bytes_even_when_size_and_time_are_equal(box, capsys):
    old, live, archive = box
    write(old / "outputs/seed.json", "ABC")
    write(live / "outputs/seed.json", "XYZ")
    for copy in (old, live):
        os.utime(copy / "outputs/seed.json", ns=(10**18, 10**18))
    assert run(box, capsys)[0] == 0
    assert (archive / "old/files/outputs/seed.json").read_text() == "ABC"


def test_leaves_other_files_in_the_archive_alone(box, capsys):
    old, _live, archive = box
    write(old / "outputs/report", "mine")
    write(archive / "old/files/outputs/report.part", "someone else's")
    assert run(box, capsys)[0] == 0
    names = {p.name: p.read_text() for p in (archive / "old/files/outputs").iterdir()}
    assert names == {"report": "mine", "report.part": "someone else's"}


@pytest.mark.parametrize("linked", ["", "old", "old/files", "old/files/outputs"])
def test_never_writes_through_a_linked_folder(box, capsys, tmp_path, linked):
    old, _live, archive = box
    write(old / "outputs/a.json", "mine")
    outside = tmp_path / "outside"
    outside.mkdir()
    link = archive / linked if linked else archive
    link.parent.mkdir(parents=True, exist_ok=True)
    link.symlink_to(outside)
    assert run(box, capsys) == (1, "not saved: the archive folder is missing or linked")
    assert list(outside.iterdir()) == []


@pytest.mark.parametrize("to_folder", [False, True])
def test_keeps_a_release_with_a_symlink_of_its_own(box, capsys, to_folder):
    old, live, _archive = box
    target = "outputs" if to_folder else "outputs/seed.json"
    (old / "outputs-link").symlink_to(target)
    (live / "outputs-link").symlink_to(target)
    assert run(box, capsys)[0] == 0
    (live / "outputs-link").unlink()
    assert run(box, capsys) == (1, "not saved: it holds a symlink that the live release lacks")


def test_keeps_a_release_whose_older_stash_is_its_own(box, capsys):
    old, live, _archive = box
    for text in ("older\n", "newer\n"):
        write(old / "app.py", text)
        git(old, "stash")
    # The live release has the newest stash, which is all that refs/stash names.
    git(live, "fetch", "-q", str(old), "refs/stash:refs/stash")
    assert run(box, capsys) == (1, "not saved: it holds a commit that the live release lacks")


def test_refuses_too_much_a_missing_archive_and_the_live_release(box, capsys, monkeypatch, tmp_path):
    old, live, archive = box
    write(old / "outputs/a.json", "0123456789")
    monkeypatch.setattr(saver, "MAX_BYTES", 9)
    assert run(box, capsys)[0] == 1
    monkeypatch.undo()
    assert run((old, live, tmp_path / "nowhere" / "archive"), capsys) == (1, "not saved: the archive folder is missing or linked")
    assert run((live, live, archive), capsys) == (1, "not saved: unexpected folders")
    assert not archive.exists()


def test_a_broken_checkout_stays(box, capsys):
    old, _live, _archive = box
    (old / ".git/HEAD").write_text("broken\n")
    assert run(box, capsys)[0] == 1
