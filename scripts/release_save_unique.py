"""Save what only an old release holds, before the deploy deletes that release.

Usage: release_save_unique.py <release> <live release> <archive folder>

Some services write inside the checkout they run from: research results, charts,
checkpoints, the error log. A service that keeps running from an older release
leaves its only copy there. deploy_release_swap.sh runs this just before it
deletes a release, and keeps the release when this exits non-zero.

Every file that git doesn't track, or that differs from its commit, is compared
with the live release. One the live release lacks, or holds with other content,
is copied to <archive folder>/<release name>/files/ and read back. Of the error
logs only the lines that no live error log has are kept. Nothing is moved,
deleted or overwritten. Output is counts only, because deploy logs are public.

Standard library only: it runs on the host's Python before any environment.
"""

from __future__ import annotations

import fnmatch
import hashlib
import os
import shutil
import subprocess
import sys
from pathlib import Path

# Rebuilt from the commit by any deploy, so never the only copy of anything.
REBUILT_ANYWHERE = {".git", "node_modules", "__pycache__", ".venv", ".pytest_cache", ".ruff_cache"}
REBUILT_PATHS = {"pwa_dist", "pwa/dist"}
ERROR_LOGS = (".server-logs/errors.jsonl", ".server-logs/errors.*.jsonl", ".server-logs/errors_*.jsonl")
MAX_BYTES = 2 * 1024**3


class Refused(Exception):
    """The release must stay."""


def git(repo: Path, *args: str, stdin: str | None = None) -> str:
    command = ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", str(repo), *args]
    done = subprocess.run(command, input=stdin, capture_output=True, text=True, check=False)
    if done.returncode:
        raise Refused(f"git {args[0]} failed")
    return done.stdout


def is_checkout(path: Path) -> bool:
    return (path / ".git").exists()


def files(root: Path) -> list[str]:
    """Relative paths of regular files, without what a build recreates."""

    def fail(error: OSError) -> None:
        raise Refused("a folder can't be read") from error

    found = []
    for folder, folders, names in os.walk(root, onerror=fail):
        here = os.path.relpath(folder, root)
        inside = "" if here == "." else here + "/"
        folders[:] = [f for f in folders if f not in REBUILT_ANYWHERE and inside + f not in REBUILT_PATHS]
        found += [inside + n for n in names if not n.endswith(".pyc") and not os.path.islink(os.path.join(folder, n))]
    return found


def is_error_log(name: str) -> bool:
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in ERROR_LOGS)


def same(one: Path, other: Path) -> bool:
    if other.is_symlink() or not other.is_file():
        return False
    left_stat, right_stat = one.stat(), other.stat()
    if left_stat.st_size != right_stat.st_size:
        return False
    # Each release starts as `cp -a` of the one before it, which keeps the time
    # to the nanosecond, so an equal time means neither copy was written since.
    if left_stat.st_mtime_ns == right_stat.st_mtime_ns:
        return True
    with one.open("rb") as a, other.open("rb") as b:
        while True:
            left, right = a.read(1 << 20), b.read(1 << 20)
            if left != right:
                return False
            if not left:
                return True


def check_commits(release: Path, live: Path) -> None:
    """Refuse when a ref or stash points at a commit the live release lacks."""
    tips = sorted(set(git(release, "for-each-ref", "--format=%(objectname)").split()) | set(git(release, "rev-parse", "HEAD").split()))
    known = git(live, "cat-file", "--batch-check", stdin="\n".join(tips) + "\n")
    if any(line.endswith(" missing") for line in known.splitlines()):
        raise Refused("it holds a commit that the live release lacks")


def digest(path: Path) -> str:
    total = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            total.update(chunk)
    return total.hexdigest()


def put(target: Path, source: Path, data: bytes | None) -> str:
    """Copy source, or write data, to target once; returns its sha256."""
    wanted = hashlib.sha256(data).hexdigest() if data is not None else digest(source)
    if os.path.lexists(target):
        if target.is_symlink() or not target.is_file() or digest(target) != wanted:
            raise Refused("the archive already holds another version of a file")
        return wanted
    target.parent.mkdir(parents=True, exist_ok=True)
    part = target.with_name(target.name + ".part")
    with part.open("wb") as out:
        if data is not None:
            out.write(data)
        else:
            with source.open("rb") as handle:
                shutil.copyfileobj(handle, out, 1 << 20)
        out.flush()
        os.fsync(out.fileno())
    os.utime(part, ns=(source.stat().st_atime_ns, source.stat().st_mtime_ns))
    if digest(part) != wanted:
        raise Refused("a copy did not read back the same")
    os.link(part, target)
    part.unlink()
    return wanted


def save(release: Path, live: Path, archive: Path) -> tuple[int, int, int]:
    """Returns the number of files saved whole, of error lines, and of bytes."""
    names = files(release)
    if is_checkout(release):
        check_commits(release, live)
        tracked = set(git(release, "ls-files", "-z").split("\0"))
        edited = set(git(release, "diff", "--name-only", "--no-renames", "-z", "HEAD").split("\0"))
        names = [n for n in names if n not in tracked or n in edited]
    live_lines: set[bytes] = set()
    for name in files(live / ".server-logs") if (live / ".server-logs").is_dir() else []:
        if is_error_log(".server-logs/" + name):
            live_lines.update((live / ".server-logs" / name).read_bytes().splitlines())

    whole = [n for n in sorted(names) if not is_error_log(n) and not same(release / n, live / n)]
    lines = {}
    for name in sorted(n for n in names if is_error_log(n)):
        only = [line for line in (release / name).read_bytes().splitlines() if line not in live_lines]
        if only:
            lines[name] = b"\n".join(only) + b"\n"
    size = sum((release / n).stat().st_size for n in whole) + sum(map(len, lines.values()))
    if not whole and not lines:
        return 0, 0, 0
    if size > MAX_BYTES:
        raise Refused("more than 2 GB is found only there")
    if archive.is_symlink() or not archive.parent.is_dir():
        raise Refused("the archive folder is missing or linked")

    home = archive / release.name
    rows = [(put(home / "files" / n, release / n, None), n) for n in whole]
    rows += [(put(home / "files" / n, release / n, data), n) for n, data in lines.items()]
    listing = "".join(f"{sha}  files/{name}\n" for sha, name in rows).encode()
    put(home / f"SHA256SUMS-{hashlib.sha256(listing).hexdigest()[:12]}", release, listing)
    return len(whole), sum(data.count(b"\n") for data in lines.values()), size


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print("usage: release_save_unique.py <release> <live release> <archive folder>", file=sys.stderr)
        return 2
    release, live, archive = (Path(a) for a in argv)
    os.umask(0o077)
    try:
        if release.is_symlink() or not release.is_dir() or not live.is_dir() or release.resolve() == live.resolve():
            raise Refused("unexpected folders")
        whole, lines, size = save(release, live, archive)
    except Refused as why:
        print(f"not saved: {why}", file=sys.stderr)
        return 1
    except OSError as error:
        print(f"not saved: {type(error).__name__}", file=sys.stderr)
        return 1
    print(f"saved {whole} files and {lines} error log lines, {size} bytes", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
