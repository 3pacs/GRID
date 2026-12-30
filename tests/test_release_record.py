"""The release record: what a release was built from, and who is named as its reviewer."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import release_record as rr

ROOT = Path(__file__).resolve().parents[1]
HEAD = "a" * 40


def _git(folder: Path, *args: str) -> str:
    env = {"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_SYSTEM": "/dev/null", "PATH": "/usr/bin:/bin:/usr/local/bin"}
    return subprocess.run(["git", "-C", str(folder), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
                          capture_output=True, text=True, check=True, env=env).stdout.strip()


@pytest.fixture
def release(tmp_path: Path) -> Path:
    """A release folder at a merge commit whose message names its reviewer."""
    folder = tmp_path / "rel"
    folder.mkdir()
    _git(folder, "init", "-q", "-b", "main")
    (folder / ".gitignore").write_text("pwa_dist/\n.release-record.*\n")
    (folder / "app.py").write_text("one\n")
    _git(folder, "add", ".")
    _git(folder, "commit", "-qm", "base")
    _git(folder, "checkout", "-qb", "work")
    (folder / "app.py").write_text("two\n")
    _git(folder, "commit", "-qam", "work")
    head = _git(folder, "rev-parse", "HEAD")
    _git(folder, "checkout", "-q", "main")
    _git(folder, "merge", "-q", "--no-ff", "work", "-m",
         f"Merge pull request #1\n\nTitle\n\nReviewed-by: Codex\nReviewed-head: {head}\n")
    (folder / "pwa_dist" / "assets").mkdir(parents=True)
    (folder / "pwa_dist" / "index.html").write_text("<html>")
    (folder / "pwa_dist" / "assets" / "a.js").write_text("1")
    return folder


def test_record_names_commit_build_packages_and_reviewer(release: Path) -> None:
    record = rr.write_record(release, _git(release, "rev-parse", "HEAD"), {"here": sys.executable})
    assert record == rr.read_record(release)
    assert record["commit"] == _git(release, "rev-parse", "HEAD")
    assert record["tree"] == _git(release, "rev-parse", "HEAD^{tree}")
    assert record["review"]["status"] == "recorded" and record["review"]["reviewers"] == ["Codex"]
    assert record["build"]["files"] == 2
    assert record["packages"]["here"]["packages"]["pytest"] == pytest.__version__
    assert rr.verify(release) == []
    assert _git(release, "status", "--porcelain") == ""    # the record is no edit to the release


@pytest.mark.parametrize("change", ["edited", "added", "renamed"])
def test_any_change_to_the_build_is_found(release: Path, change: str) -> None:
    rr.write_record(release, _git(release, "rev-parse", "HEAD"), {})
    asset = release / "pwa_dist/assets/a.js"
    if change == "edited":
        asset.write_text("2")
    elif change == "added":
        asset.with_name("b.js").write_text("1")
    else:
        asset.rename(asset.with_name("c.js"))
    assert [p.split(":")[0] for p in rr.verify(release)] == ["build"]


def test_edited_source_and_moved_commit_are_found(release: Path) -> None:
    rr.write_record(release, _git(release, "rev-parse", "HEAD"), {})
    (release / "app.py").write_text("by hand\n")
    assert rr.verify(release) == ["tracked files were edited after the release was built"]
    _git(release, "commit", "-qam", "by hand")
    assert [p.split(":")[0] for p in rr.verify(release)] == ["commit", "tree", "parents", "review"]


@pytest.mark.parametrize(("message", "status"), [
    (f"Merge\n\nReviewed-by: Codex\nReviewed-head: {HEAD}\n", "recorded"),
    (f"Merge\r\n\r\nreviewed-by: Codex\r\nreviewed-head: {HEAD.upper()}\r\n", "recorded"),
    (f"Merge\n\nReviewed-by: Codex\nReviewed-head: {'b' * 40}\n", "other_head"),
    ("Merge\n\nReviewed-by: Codex\nReviewed-head: aaaaaaa\n", "not_recorded"),    # a short id proves too little
    ("Merge\n\nReviewed-by: Codex\n", "not_recorded"),
    (f"Merge\n\nReviewed-by:\nReviewed-head: {HEAD}\n", "not_recorded"),
    (f"Merge\n\nReviewed-by: Codex\nReviewed-head: {HEAD}\nReviewed-head: {'b' * 40}\n", "not_recorded"),
    ("Merge\n\nReviewed by Codex\n", "not_recorded"),
    (f"Merge\n\nReviewed-by: Codex\nReviewed-head: {HEAD}\n\nMore text.\n", "not_recorded"),    # not final trailers
])
def test_a_reviewer_is_read_never_guessed(message: str, status: str) -> None:
    assert rr.review_of(message, ["c" * 40, HEAD])["status"] == status


def test_a_commit_that_merged_nothing_has_no_reviewed_head() -> None:
    message = f"Direct\n\nReviewed-by: Codex\nReviewed-head: {HEAD}\n"
    assert rr.review_of(message, ["c" * 40])["status"] == "other_head"


def test_a_failed_write_leaves_no_older_record(release: Path) -> None:
    rr.write_record(release, _git(release, "rev-parse", "HEAD"), {})
    shutil.rmtree(release / "pwa_dist")
    with pytest.raises(rr.RecordError, match="no built PWA"):
        rr.write_record(release, _git(release, "rev-parse", "HEAD"), {})
    assert not (release / rr.RECORD_NAME).exists()
    assert rr.main(["verify", str(release)]) == 1


def test_compare_shows_moved_packages_and_a_missing_list() -> None:
    def record(commit: str, **packages: dict) -> dict:
        return {"commit": commit, "build": {"sha256": "d", "tools": {}}, "packages": packages}

    def listed(**found: str) -> dict:
        return {"status": "listed", "python": "3.14.0", "packages": found}

    gone = {"status": "unavailable", "reason": "FileNotFoundError"}
    assert rr.compare(record("1", a=listed(x="1", y="1")), record("2", a=listed(x="2", z="1"))) == [
        "commit: 1 -> 2", "a: x 1 -> 2", "a: y 1 -> absent", "a: z absent -> 1"]
    assert rr.compare(record("1", a=gone), record("1", a=gone)) == ["a: packages can't be compared, a list is missing"]
    assert rr.compare(record("1", a=listed(x="1")), record("1", a=listed(x="1"))) == []


def test_an_unreadable_interpreter_is_unavailable_not_empty() -> None:
    assert rr.packages_of("/nonexistent/python") == {"status": "unavailable", "reason": "FileNotFoundError"}


def test_a_record_of_another_schema_is_refused(release: Path) -> None:
    (release / rr.RECORD_NAME).write_text(json.dumps({"schema": "other"}))
    with pytest.raises(rr.RecordError):
        rr.read_record(release)


def test_the_build_hook_records_after_the_build_and_before_any_migration() -> None:
    hook = (ROOT / "scripts/deploy_build_hook.sh").read_text(encoding="utf-8")
    steps = ["deploy_pin_candidate_sha.sh\" ", "rm -f .release-record.*", "release_record.py\" check-source",
             "npm run build", "\npip install", "release_record.py\" write",
             'if [ "$SKIP_MIGRATIONS"', "alembic upgrade head\n"]
    places = [hook.index(step) for step in steps]
    assert places == sorted(places)
    ignored = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert ".release-record.*" in ignored


def test_a_folder_that_is_not_exactly_the_commit_gets_no_record(release: Path) -> None:
    head = _git(release, "rev-parse", "HEAD")
    with pytest.raises(rr.RecordError, match="not at"):
        rr.write_record(release, "0" * 40, {})
    (release / "app.py").write_text("by hand\n")
    with pytest.raises(rr.RecordError, match="1 tracked files differ.*app.py"):
        rr.write_record(release, head, {})
    assert rr.main(["check-source", str(release), "--commit", head]) == 1
    _git(release, "checkout", "app.py")
    assert rr.main(["check-source", str(release), "--commit", head]) == 0


@pytest.mark.parametrize("kind", ["file", "folder", "build"])
def test_a_symlink_in_the_build_is_refused(release: Path, tmp_path: Path, kind: str) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "index.html").write_text("elsewhere")
    if kind == "build":
        shutil.rmtree(release / "pwa_dist")
        (release / "pwa_dist").symlink_to(outside)
    else:
        (release / "pwa_dist/link").symlink_to(outside if kind == "folder" else outside / "index.html")
    with pytest.raises(rr.RecordError, match="symlink|not a regular file"):
        rr.build_digest(release)


@pytest.mark.parametrize("output", ["[]", "{}", '{"python": "3", "packages": []}', '{"python": "3", "packages": {"a": 1}}', "x"])
def test_malformed_package_output_never_stops_a_deploy(tmp_path: Path, output: str) -> None:
    fake = tmp_path / "python"
    fake.write_text(f"#!/bin/sh\ncat <<'E'\n{output}\nE\n")
    fake.chmod(0o755)
    assert rr.packages_of(str(fake))["status"] == "unavailable"


@pytest.mark.parametrize(("path", "value", "problem"), [
    (("commit",), "abc", "commit"),
    (("parents",), None, "parents"),
    (("review", "status"), "approved", "no review"),
    (("build", "sha256"), "abc", "no build digest"),
    (("packages", "here", "packages", "pytest"), "0.0.1", "do not match their digest"),
    (("packages", "here"), {"status": "listed"}, "do not match their digest"),
])
def test_a_corrupted_record_is_refused(release: Path, path: tuple, value: object, problem: str) -> None:
    record = rr.write_record(release, _git(release, "rev-parse", "HEAD"), {"here": sys.executable})
    place = record
    for key in path[:-1]:
        place = place[key]
    place[path[-1]] = value
    (release / rr.RECORD_NAME).write_text(json.dumps(record))
    with pytest.raises(rr.RecordError, match=problem):
        rr.read_record(release)


@pytest.mark.parametrize("field", ["reviewers", "reviewed_heads", "merged_head", "parents"])
def test_an_altered_review_or_parent_no_longer_verifies(release: Path, field: str) -> None:
    record = rr.write_record(release, _git(release, "rev-parse", "HEAD"), {})
    if field == "parents":
        record["parents"] = [HEAD, HEAD]
    else:
        record["review"][field] = "x" if field == "merged_head" else ["Someone else"]
    (release / rr.RECORD_NAME).write_text(json.dumps(record))
    assert [p.split(":")[0] for p in rr.verify(release)] == ["parents" if field == "parents" else "review"]


def test_leftovers_and_untracked_sources_are_handled(release: Path) -> None:
    (release / ".release-record.json.partial").write_text("left by a killed run")
    (release / "pwa").mkdir()
    (release / "pwa/stray.js").write_text("1")
    record = rr.write_record(release, _git(release, "rev-parse", "HEAD"), {})
    assert record["untracked_pwa_files"] == ["pwa/stray.js"]
    assert sorted(p.name for p in release.glob(".release-record.*")) == [
        ".release-record.json", ".release-record.json.partial"]
    assert (release / rr.RECORD_NAME).stat().st_mode & 0o777 == 0o644
