"""What one GRID release was built from: commit, build digest, packages and named reviewer.

``deploy_build_hook.sh`` writes ``.release-record.json`` into the release folder after the PWA build. The file is
ignored by git, so it never counts as an edit to the release tree. Issue #1110 asks for a recorded artifact digest
and a reviewer named with the release.

    release_record.py check-source DIR --commit SHA    # exactly that commit, with no edited tracked file
    release_record.py write DIR --commit SHA --python system=python3 --python py314=/path/to/venv/bin/python
    release_record.py verify DIR            # does DIR still hold the commit, the build and the review it recorded?
    release_record.py compare DIR_A DIR_B   # what differs between two releases, packages included

- **Build digest:** SHA-256 over the sorted names and SHA-256s of every file in ``pwa_dist``. The same source
  gives the same digest under the same Node and npm (both recorded) and the same environment. A symlink or anything
  else that is no regular file is refused, because its content would lie outside the build.
- **Source:** ``write`` refuses a folder that is not at ``--commit`` or has edited tracked files. Files under ``pwa``
  that git doesn't track could still reach the build, so their names are recorded.
- **Packages:** releases share the interpreters, so stepping back to an older release does not bring its packages
  back. ``compare`` shows which ones moved. The list is what was installed when the release was built.
- **Reviewer:** what the merge commit's trailers claim, never guessed::

      Reviewed-by: Codex
      Reviewed-head: <full commit id of the pull request head that was reviewed>

  Without both lines the record says ``not_recorded``. When the reviewed head is not the head that was merged it says
  ``other_head``. This is a claim by whoever merged, not an authenticated review.

``verify`` reads files only. It says nothing about which release a running process uses
(``deploy_verify_release_tree.sh`` does that) nor about the packages installed now.
Exit codes: 0 fine or no difference; 1 a difference or a record that can't be made; 2 wrong usage.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

RECORD_NAME = ".release-record.json"
SCHEMA = "grid.release-record/1"
BUILD_DIR = "pwa_dist"
BUILD_TOOLS = ("node", "npm")
_SHA = re.compile(r"[0-9a-f]{40}")
_DIGEST = re.compile(r"[0-9a-f]{64}")
# Runs inside the interpreter being listed. Names are normalized as PEP 503 does.
_LIST_PACKAGES = """
import importlib.metadata as m, json, platform, re
found = {}
for d in m.distributions():
    name = d.metadata["Name"]
    if name:
        found.setdefault(re.sub(r"[-_.]+", "-", name).lower(), d.version)
print(json.dumps({"python": platform.python_version(), "packages": found}))
"""


class RecordError(Exception):
    """The record can't be made or read."""


def _git(folder: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(folder), *args], capture_output=True, text=True, check=False)
    if done.returncode:
        raise RecordError(f"git {args[0]} failed in {folder}: {done.stderr.strip()[:300]}")
    return done.stdout


def _digest_lines(pairs: dict[str, str]) -> str:
    return hashlib.sha256("".join(f"{k}\0{v}\n" for k, v in sorted(pairs.items())).encode()).hexdigest()


def build_digest(folder: Path) -> dict[str, Any]:
    """The digest and file count of the built PWA. Only regular files inside the build count, anything else is refused."""
    root = folder / BUILD_DIR
    files: dict[str, str] = {}
    if root.is_symlink():
        raise RecordError(f"{root} is a symlink, not a build")
    for path in sorted(root.rglob("*")):
        name = path.relative_to(root).as_posix()
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise RecordError(f"{BUILD_DIR}/{name} is not a regular file")
        if path.is_file():
            files[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    if "index.html" not in files:
        raise RecordError(f"{root} holds no built PWA (no index.html)")
    return {"sha256": _digest_lines(files), "files": len(files)}


def check_source(folder: Path, commit: str) -> None:
    """Raise unless ``folder`` is at ``commit`` and no tracked file differs from it."""
    head = _git(folder, "rev-parse", "HEAD").strip()
    if head != commit:
        raise RecordError(f"{folder} is at {head}, not at {commit}")
    edited = _git(folder, "status", "--porcelain", "--untracked-files=no").splitlines()
    if edited:
        raise RecordError(f"{len(edited)} tracked files differ from {commit}: {', '.join(e[3:] for e in edited[:5])}")


def commit_of(folder: Path) -> dict[str, Any]:
    """The checked-out commit, its tree and its parents, from the commit object itself (a shallow clone hides parents)."""
    raw = _git(folder, "cat-file", "commit", "HEAD")
    header, _, message = raw.partition("\n\n")
    fields = [line.split(" ", 1) for line in header.splitlines()]
    return {
        "commit": _git(folder, "rev-parse", "HEAD").strip(),
        "tree": next(v for k, v in fields if k == "tree"),
        "parents": [v for k, v in fields if k == "parent"],
        "subject": message.splitlines()[0] if message.strip() else "",
        "message": message,
    }


def review_of(message: str, parents: list[str]) -> dict[str, Any]:
    """The reviewer that the merge commit's final trailers name, and whether that review was of the merged head."""
    named: dict[str, list[str]] = {"reviewed-by": [], "reviewed-head": []}
    try:
        trailers = subprocess.run(["git", "interpret-trailers", "--parse", "--no-divider"], text=True, check=True,
                                  input=message.replace("\r\n", "\n"), capture_output=True).stdout
    except (OSError, subprocess.SubprocessError) as exc:
        raise RecordError(f"the commit message can't be read: {type(exc).__name__}") from exc
    for line in trailers.splitlines():
        key, sep, value = line.partition(":")
        if sep and key.lower() in named and value.strip():
            named[key.lower()].append(value.strip())
    merged = parents[1] if len(parents) == 2 else None
    reviewers, heads = named["reviewed-by"], [h.lower() for h in named["reviewed-head"]]
    if not reviewers or len(heads) != 1 or not _SHA.fullmatch(heads[0]):
        status = "not_recorded"
    elif heads[0] != merged:
        status = "other_head"
    else:
        status = "recorded"
    return {"status": status, "reviewers": reviewers, "reviewed_heads": heads, "merged_head": merged}


def _is_packages(found: Any) -> bool:
    return (isinstance(found, dict) and isinstance(found.get("python"), str)
            and isinstance(found.get("packages"), dict)
            and all(isinstance(k, str) and isinstance(v, str) for k, v in found["packages"].items()))


def packages_of(python: str) -> dict[str, Any]:
    """The packages ``python`` has installed. A list that can't be read is said to be unavailable, not empty."""
    try:
        # From "/", so that nothing in the current folder counts as installed.
        done = subprocess.run([python, "-c", _LIST_PACKAGES], capture_output=True, text=True, check=True, cwd="/",
                              timeout=120)
        found = json.loads(done.stdout)
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        return {"status": "unavailable", "reason": type(exc).__name__}
    if not _is_packages(found):
        return {"status": "unavailable", "reason": "unexpected output"}
    return {"status": "listed", "python": found["python"], "sha256": _digest_lines(found["packages"]),
            "packages": dict(sorted(found["packages"].items()))}


def tools_of() -> dict[str, str]:
    """The versions of the tools that built the PWA."""
    found = {}
    for tool in BUILD_TOOLS:
        try:
            found[tool] = subprocess.run([tool, "--version"], capture_output=True, text=True, check=True,
                                         timeout=60).stdout.strip() or "unavailable"
        except (OSError, subprocess.SubprocessError):
            found[tool] = "unavailable"
    return found


def make_record(folder: Path, commit: str, pythons: dict[str, str], *, now: datetime | None = None) -> dict[str, Any]:
    check_source(folder, commit)
    source = commit_of(folder)
    message = source.pop("message")
    untracked = _git(folder, "ls-files", "--others", "--exclude-standard", "--", "pwa").splitlines()
    return {
        "schema": SCHEMA,
        "recorded_at": (now or datetime.now(timezone.utc)).isoformat(timespec="seconds"),
        **source,
        "untracked_pwa_files": untracked,
        "review": review_of(message, source["parents"]),
        "build": {**build_digest(folder), "tools": tools_of()},
        "packages": {name: packages_of(python) for name, python in sorted(pythons.items())},
    }


def write_record(folder: Path, commit: str, pythons: dict[str, str]) -> dict[str, Any]:
    """Write the record in one step. A record copied from the previous release never survives a failure."""
    path = folder / RECORD_NAME
    path.unlink(missing_ok=True)
    record = make_record(folder, commit, pythons)
    handle, partial = tempfile.mkstemp(prefix=".release-record.", suffix=".partial", dir=folder)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as out:
            json.dump(record, out, indent=1, sort_keys=True)
            out.write("\n")
            os.fchmod(out.fileno(), 0o644)
        os.replace(partial, path)
    except BaseException:
        Path(partial).unlink(missing_ok=True)
        raise
    return record


def _problems_in(record: Any) -> str | None:
    """Why ``record`` is no usable record, or ``None``. Its package digests must match its own lists."""
    if not isinstance(record, dict) or record.get("schema") != SCHEMA:
        return f"not a {SCHEMA} record"
    texts = lambda value: isinstance(value, list) and all(isinstance(v, str) for v in value)  # noqa: E731
    if not all(isinstance(record.get(k), str) and _SHA.fullmatch(record[k]) for k in ("commit", "tree")):
        return "no full commit and tree"
    if not texts(record.get("parents")) or not texts(record.get("untracked_pwa_files")):
        return "no parents or untracked files"
    review, build, packages = record.get("review"), record.get("build"), record.get("packages")
    if (not isinstance(review, dict) or review.get("status") not in ("recorded", "other_head", "not_recorded")
            or not texts(review.get("reviewers")) or not texts(review.get("reviewed_heads"))):
        return "no review"
    if (not isinstance(build, dict) or not isinstance(build.get("sha256"), str) or not _DIGEST.fullmatch(build["sha256"])
            or type(build.get("files")) is not int or not isinstance(build.get("tools"), dict)):
        return "no build digest"
    if not isinstance(packages, dict):
        return "no packages"
    for name, found in packages.items():
        if isinstance(found, dict) and found.get("status") == "unavailable" and isinstance(found.get("reason"), str):
            continue
        if not _is_packages(found) or found.get("status") != "listed" or found.get("sha256") != _digest_lines(
                found["packages"]):
            return f"packages {name} do not match their digest"
    return None


def read_record(folder: Path) -> dict[str, Any]:
    path = folder / RECORD_NAME
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise RecordError(f"{folder} has no release record (built before records existed)") from exc
    except (OSError, ValueError) as exc:
        raise RecordError(f"{path} can't be read: {type(exc).__name__}") from exc
    problem = _problems_in(record)
    if problem:
        raise RecordError(f"{path}: {problem}")
    return record


def verify(folder: Path) -> list[str]:
    """What no longer matches the folder's own record. The review is read from the commit again, not believed."""
    record, commit, build = read_record(folder), commit_of(folder), build_digest(folder)
    commit["review"] = review_of(commit["message"], commit["parents"])
    problems = [f"{field}: recorded {record[field]}, now {commit[field]}"
                for field in ("commit", "tree", "parents", "review") if record[field] != commit[field]]
    if any(record["build"][k] != build[k] for k in build):
        problems.append(f"build: recorded {record['build']['sha256']} ({record['build']['files']} files), "
                        f"now {build['sha256']} ({build['files']} files)")
    if _git(folder, "status", "--porcelain", "--untracked-files=no").strip():
        problems.append("tracked files were edited after the release was built")
    return problems


def compare(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """What differs between two records, one line each."""
    pairs = [("commit", old["commit"], new["commit"]), ("build", old["build"]["sha256"], new["build"]["sha256"])]
    was, now = old["build"]["tools"], new["build"]["tools"]
    pairs += [(tool, was.get(tool, "absent"), now.get(tool, "absent")) for tool in sorted(set(was) | set(now))]
    lines = [f"{name}: {a} -> {b}" for name, a, b in pairs if a != b]
    for env in sorted(set(old["packages"]) | set(new["packages"])):
        a, b = old["packages"].get(env), new["packages"].get(env)
        if not a or not b or "unavailable" in (a["status"], b["status"]):
            lines.append(f"{env}: packages can't be compared, a list is missing")
            continue
        if a["python"] != b["python"]:
            lines.append(f"{env}: Python {a['python']} -> {b['python']}")
        was, now = a["packages"], b["packages"]
        lines += [f"{env}: {name} {was.get(name, 'absent')} -> {now.get(name, 'absent')}"
                  for name in sorted(set(was) | set(now)) if was.get(name) != now.get(name)]
    return lines


def summary(record: dict[str, Any]) -> str:
    review = record["review"]
    who = ", ".join(review["reviewers"]) or "nobody named"
    lines = ["## Release record", f"- commit `{record['commit']}` (tree `{record['tree']}`)",
             f"- build digest `{record['build']['sha256']}` over {record['build']['files']} files, "
             + ", ".join(f"{tool} {version}" for tool, version in record["build"]["tools"].items()),
             f"- review claimed by the merge: {review['status']} ({who})"]
    if record["untracked_pwa_files"]:
        lines.append(f"- {len(record['untracked_pwa_files'])} files under pwa are not in the commit")
    for env, found in record["packages"].items():
        lines.append(f"- packages {env}: " + (
            f"{len(found['packages'])} on Python {found['python']}, digest `{found['sha256']}`"
            if found["status"] == "listed" else f"unavailable ({found['reason']})"))
    return "\n".join(lines)


def _named_python(value: str) -> tuple[str, str]:
    name, sep, path = value.partition("=")
    if not (name and sep and path):
        raise argparse.ArgumentTypeError("expected NAME=PATH")
    return name, path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Record, verify or compare GRID releases.")
    commands = parser.add_subparsers(dest="command", required=True)
    write, source = commands.add_parser("write"), commands.add_parser("check-source")
    for command in (write, source):
        command.add_argument("folder", type=Path)
        command.add_argument("--commit", required=True)
    write.add_argument("--python", type=_named_python, action="append", default=[], metavar="NAME=PATH")
    commands.add_parser("verify").add_argument("folder", type=Path)
    both = commands.add_parser("compare")
    both.add_argument("old", type=Path)
    both.add_argument("new", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "check-source":
            check_source(args.folder, args.commit)
            print(f"{args.folder} is exactly {args.commit}")
            return 0
        if args.command == "write":
            record = write_record(args.folder, args.commit, dict(args.python))
            print(summary(record))
            if record["review"]["status"] != "recorded":
                print(f"::warning::release record: review {record['review']['status']}", file=sys.stderr)
            return 0
        found = verify(args.folder) if args.command == "verify" else compare(
            read_record(args.old), read_record(args.new))
    except RecordError as exc:
        print(f"release_record: {exc}", file=sys.stderr)
        return 1
    print("\n".join(found) or "no difference")
    return 1 if found else 0


if __name__ == "__main__":
    raise SystemExit(main())
