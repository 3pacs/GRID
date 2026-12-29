"""Run the PostgreSQL tests that every other CI job skips, and fail on a skip.

Most test files that need a live PostgreSQL skip when none is offered. The
suite shards never offer one: they do not set ``GRID_TEST_DB_URL``, and the
``pg_engine`` fixture's default URL does not match their container. The
"Backend Tests contracts" job, the PIT job and three focused workflows run a
large part of those tests against a real database. The rest skipped in every
automatic run. ``tests/postgres_ci_manifest.json`` names them:

* ``run``: the files this module runs. Each entry gets a database of its own,
  created for it and dropped afterwards, so one entry's tables never meet
  another's. ``"database": "empty"`` is a database with nothing in it (the
  file creates what it needs); ``"migrated"`` is a copy of the template the
  workflow builds the documented way (``schema.sql``, then every alembic
  revision). The whole file runs with ``GRID_TEST_DB_URL``, ``DB_*`` and the
  libpq ``PG*`` variables all naming that database, whatever the caller's
  environment said. A skipped test, a failed test, an error or an entry that
  ran nothing fails the run. There is no expected-failure list.

  An entry is one file, with one intended exception, so the manifest is 63
  files in 62 databases: ``tests/contracts/test_migration.py`` and
  ``tests/contracts/test_dead_letter.py`` share a database, in that order,
  because the dead-letter tests need the tables the migration test creates.
  Roles belong to the server, not to a database, so a role one file creates
  is visible to the files after it.
* ``not_run``: the files no job runs, each with the reason. They are listed
  so the gap stays visible; nothing reads them at run time. Files that accept
  only a private cluster of their own are in ``tests/postgres_private_ci.py``.

The server must be on a loopback address, and this module creates and drops
only databases named ``pgci_<n>_test``. Never point it at a shared server.

    python -m tests.postgres_ci list
    python -m tests.postgres_ci run --admin-url 'postgresql://<user>:<password>@127.0.0.1:<port>/postgres' \
        --migrated-template TEMPLATE [--report-dir DIR] [--only tests/test_x.py ...]

Used by ``.github/workflows/postgres-tests.yml``. Standard library only, apart
from ``psycopg2`` (imported when a database is created).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "tests" / "postgres_ci_manifest.json"
DATABASES = ("empty", "migrated")
NOT_RUN_KINDS = ("fails", "needs-setup", "opt-in")
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
DATABASE_NAME = re.compile(r"pgci_\d{3}_test")
PYTEST_TIMEOUT_SECONDS = 180


@dataclass(frozen=True)
class RunEntry:
    files: tuple[str, ...]
    database: str
    note: str = ""


@dataclass(frozen=True)
class NotRun:
    file: str
    kind: str
    tests: int
    reason: str


@dataclass(frozen=True)
class Manifest:
    run: tuple[RunEntry, ...]
    not_run: tuple[NotRun, ...]


@dataclass(frozen=True)
class Server:
    """Where the throwaway PostgreSQL is. ``database`` is the one to connect to for CREATE/DROP DATABASE."""

    user: str
    password: str
    host: str
    port: int
    database: str

    def url(self, database: str) -> str:
        host = f"[{self.host}]" if ":" in self.host else self.host
        return f"postgresql://{self.user}:{self.password}@{host}:{self.port}/{database}"


@dataclass
class Verdict:
    """What one entry's pytest run showed. ``problems`` empty means every test ran and passed.

    ``tests``, ``passed``, ``skipped`` and ``failed`` count the test cases in the entry's JUnit report
    (``failed`` includes errors); a problem without a test case, such as a missing report, counts in none.
    """

    tests: int = 0
    passed: int = 0
    skipped: int = 0
    failed: int = 0
    problems: list[str] = field(default_factory=list)


def load_manifest(path: Path = MANIFEST, root: Path = ROOT) -> Manifest:
    """Read and check the manifest. Anything unclear raises ValueError, so a typo fails the job."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    run: list[RunEntry] = []
    seen: set[str] = set()

    def claim(name: object) -> str:
        if not isinstance(name, str) or not name.startswith("tests/") or not name.endswith(".py"):
            raise ValueError(f"not a test file path: {name!r}")
        if name in seen:
            raise ValueError(f"listed twice: {name}")
        if not (root / name).is_file():
            raise ValueError(f"no such file: {name}")
        seen.add(name)
        return name

    for item in raw["run"]:
        database = item.get("database")
        if database not in DATABASES:
            raise ValueError(f"database must be one of {DATABASES}, got {database!r}")
        files = tuple(claim(name) for name in item["files"])
        if not files:
            raise ValueError("a run entry lists no file")
        run.append(RunEntry(files=files, database=database, note=str(item.get("note", ""))))

    not_run: list[NotRun] = []
    for item in raw["not_run"]:
        kind, reason, tests = item.get("kind"), str(item.get("reason", "")).strip(), item.get("tests")
        if kind not in NOT_RUN_KINDS:
            raise ValueError(f"kind must be one of {NOT_RUN_KINDS}, got {kind!r}")
        if not reason:
            raise ValueError(f"no reason given for {item.get('file')!r}")
        if not isinstance(tests, int) or isinstance(tests, bool) or tests < 1:
            raise ValueError(f"tests must be a positive count for {item.get('file')!r}")
        not_run.append(NotRun(file=claim(item.get("file")), kind=kind, tests=tests, reason=reason))

    if not run:
        raise ValueError("the manifest runs nothing")
    return Manifest(run=tuple(run), not_run=tuple(not_run))


def parse_admin_url(url: str) -> Server:
    """Split the admin URL. Refuses a server that is not on a loopback address."""
    parts = urlsplit(url)
    if parts.scheme not in ("postgresql", "postgres"):
        raise ValueError("the admin URL must start with postgresql://")
    host = parts.hostname or ""
    if host not in LOOPBACK_HOSTS:
        raise ValueError(f"refusing {host or 'an empty host'!r}: this runner creates and drops databases, loopback only")
    database = parts.path.lstrip("/")
    if not parts.username or parts.password is None or not parts.port or not database:
        raise ValueError("the admin URL needs a user, a password, a port and a database")
    return Server(user=unquote(parts.username), password=unquote(parts.password), host=host, port=parts.port, database=database)


def database_name(index: int) -> str:
    name = f"pgci_{index:03d}_test"
    if not DATABASE_NAME.fullmatch(name):
        raise ValueError(f"entry number out of range: {index}")
    return name


def _case_id(case: ET.Element) -> str:
    return f"{case.get('classname', '?')}::{case.get('name', '?')}"


def _one_line(text: str | None, limit: int = 240) -> str:
    return " ".join((text or "").split())[:limit]


def judge(junit: Path, returncode: int) -> Verdict:
    """Read one entry's JUnit file. A skip is a problem exactly like a failure."""
    # The file is the one this process just had pytest write, never outside input.
    verdict = Verdict()
    try:
        cases = list(ET.parse(junit).getroot().iter("testcase"))
    except (OSError, ET.ParseError) as exc:
        verdict.problems.append(f"no readable JUnit report (pytest exit {returncode}): {_one_line(str(exc))}")
        return verdict
    if not cases:
        verdict.problems.append(f"no test ran (pytest exit {returncode})")
        return verdict
    for case in cases:
        verdict.tests += 1
        bad = [child for child in case if child.tag in ("skipped", "failure", "error")]
        if not bad:
            verdict.passed += 1
            continue
        first = bad[0]
        if first.tag == "skipped":
            label = "SKIPPED"
            verdict.skipped += 1
        else:
            label = "FAILED"
            verdict.failed += 1
        verdict.problems.append(f"{label} {_case_id(case)}: {_one_line(first.get('message') or first.text)}")
    if returncode != 0 and not verdict.problems:
        verdict.problems.append(f"pytest exit {returncode} with no failing test in the report")
    return verdict


def child_environment(server: Server, database: str, base: dict[str, str] | None = None) -> dict[str, str]:
    """The environment for one entry's pytest: every database setting names that entry's own database.

    That includes the libpq variables. A caller may export ``PGDATABASE`` for its own ``psql`` (the workflow
    does, for the template); left in place, a connection opened without an explicit database, by libpq or by
    ``psql``, would reach that database instead of the entry's. ``base`` is copied, never changed.
    """
    env = dict(os.environ if base is None else base)
    env.update({
        "GRID_TEST_DB_URL": server.url(database),
        "DB_HOST": server.host,
        "DB_PORT": str(server.port),
        "DB_NAME": database,
        "DB_USER": server.user,
        "DB_PASSWORD": server.password,
        "PGHOST": server.host,
        "PGPORT": str(server.port),
        "PGDATABASE": database,
        "PGUSER": server.user,
        "PGPASSWORD": server.password,
    })
    return env


def pytest_command(files: tuple[str, ...], junit: Path) -> list[str]:
    return [
        sys.executable, "-m", "pytest", *files,
        "-q", "-rs", "--tb=short", f"--timeout={PYTEST_TIMEOUT_SECONDS}",
        "-p", "no:cacheprovider", "-p", "no:xdist",
        f"--junitxml={junit}", "-o", "junit_family=xunit1",
    ]


def _admin_execute(server: Server, statement: str) -> None:
    import psycopg2  # imported here: `list` and the unit tests need no driver

    conn = psycopg2.connect(server.url(server.database))
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(statement)
    finally:
        conn.close()


def run_entry(entry: RunEntry, index: int, server: Server, migrated_template: str, report_dir: Path) -> Verdict:
    """Create the entry's database, run its files, judge the report, drop the database."""
    database = database_name(index)
    template = "template0" if entry.database == "empty" else migrated_template
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", template):
        raise ValueError(f"not a plain database name: {template!r}")
    junit = report_dir / f"{index:03d}.xml"
    # Names are checked above; CREATE DATABASE takes no bound parameters.
    _admin_execute(server, f'CREATE DATABASE "{database}" TEMPLATE "{template}"')
    try:
        done = subprocess.run(
            pytest_command(entry.files, junit), cwd=ROOT, env=child_environment(server, database),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False,
        )
    finally:
        _admin_execute(server, f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')
    verdict = judge(junit, done.returncode)
    if verdict.problems:
        print(f"::group::pytest output: {' '.join(entry.files)}")
        print(done.stdout[-12000:])
        print("::endgroup::")
    return verdict


def run(manifest: Manifest, server: Server, migrated_template: str, report_dir: Path, only: list[str]) -> int:
    report_dir.mkdir(parents=True, exist_ok=True)
    entries = [(i, e) for i, e in enumerate(manifest.run, start=1) if not only or set(only) & set(e.files)]
    if not entries:
        print("nothing selected")
        return 1
    failed: list[tuple[RunEntry, Verdict]] = []
    total = Verdict()
    files = 0
    for index, entry in entries:
        verdict = run_entry(entry, index, server, migrated_template, report_dir)
        total.tests += verdict.tests
        total.passed += verdict.passed
        total.skipped += verdict.skipped
        total.failed += verdict.failed
        files += len(entry.files)
        status = "FAIL" if verdict.problems else "ok  "
        print(f"{status} {verdict.passed:4d} passed  {entry.database:8s} {' '.join(entry.files)}", flush=True)
        if verdict.problems:
            failed.append((entry, verdict))
    print()
    for entry, verdict in failed:
        for problem in verdict.problems:
            print(f"::error::{' '.join(entry.files)}: {problem}")
    summary = summary_line(total, files, len(entries), sum(len(v.problems) for _, v in failed))
    print(summary)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as handle:
            handle.write(summary + "\n")
    return 1 if failed else 0


def summary_line(total: Verdict, files: int, databases: int, problems: int) -> str:
    """The run's last line: the JUnit totals over every entry, and how many problems were reported."""
    return (
        f"PostgreSQL tests: {files} files in {databases} databases; "
        f"JUnit totals: tests={total.tests} passed={total.passed} skipped={total.skipped} failed={total.failed}; "
        f"problems={problems}"
    )


def _list(manifest: Manifest) -> int:
    for entry in manifest.run:
        print(f"run      {entry.database:8s} {' '.join(entry.files)}")
    for item in manifest.not_run:
        print(f"not run  {item.kind:11s} {item.file} ({item.tests} tests): {item.reason}")
    print(
        f"{sum(len(e.files) for e in manifest.run)} files run in {len(manifest.run)} databases, "
        f"{len(manifest.not_run)} files ({sum(i.tests for i in manifest.not_run)} tests) not run"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="print the manifest")
    runner = sub.add_parser("run", help="run every manifest entry in a database of its own")
    runner.add_argument("--admin-url", required=True, help="loopback server, database to connect to for CREATE DATABASE")
    runner.add_argument("--migrated-template", required=True, help="database built from schema.sql and alembic upgrade head")
    runner.add_argument("--report-dir", type=Path, default=None, help="where the JUnit files go (default: a temporary directory)")
    runner.add_argument("--only", nargs="*", default=[], help="run only the entries that contain these files")
    args = parser.parse_args(argv)
    try:
        manifest = load_manifest()
        if args.command == "list":
            return _list(manifest)
        server = parse_admin_url(args.admin_url)
    except ValueError as exc:
        print(f"::error::{exc}")
        return 2
    report_dir = args.report_dir or Path(tempfile.mkdtemp(prefix="postgres-tests-"))
    return run(manifest, server, args.migrated_template, report_dir, args.only)


if __name__ == "__main__":
    sys.exit(main())
