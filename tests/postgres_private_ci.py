"""Run the PostgreSQL tests that accept only a private cluster of their own.

``tests/postgres_ci.py`` gives each listed test file a database on the CI
service container. The files below refuse that database on purpose: each one
accepts only a throwaway cluster it can recognise, by a directory name, a
database name or a role that no real server has. Nothing in CI built those
clusters, so these tests skipped in every automatic run.

This module builds them. For each entry it makes a new directory under
``/tmp``, runs ``initdb`` there, starts the server, creates the one database
the file asks for, runs the file, then stops the server and deletes the
directory. The guards in the test files are unchanged. A skipped test, a
failed test, an error or an entry that ran nothing fails the run, by the same
rule as ``tests/postgres_ci.py`` (``judge``).

A cluster listens on its own Unix socket only, unless its test needs TCP; then
it listens on ``127.0.0.1`` at a port the system picks. It never touches a
server it did not start, and it refuses to run as root (PostgreSQL does too).

Run it from a clean clone. It refuses a checkout that holds a ``.env``, because
``config.py`` loads that file in every test process. The tests get no other
database setting from the caller, and Langfuse is off with its keys removed.

    python -m tests.postgres_private_ci list
    python -m tests.postgres_private_ci run --bindir /usr/lib/postgresql/15/bin \
        [--report-dir DIR] [--only tests/test_x.py ...]

Used by ``.github/workflows/postgres-private-tests.yml``.
"""

from __future__ import annotations

import argparse
import getpass
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from tests import postgres_ci as pgci

ROOT = pgci.ROOT
#: Every revision after this one runs on a fresh ``schema.sql``; migration-replay.yml stamps the same one.
BASELINE = "7e4dfecce247"
#: The database role GRID runs as. Some migrations grant to it only where it exists, as on the real server.
APPLICATION_ROLE = "grid"
#: Where every database setting points unless the entry's own cluster listens on TCP.
NO_SERVER = "no-database.invalid"
COMMAND_TIMEOUT_SECONDS = 120


@dataclass(frozen=True)
class PrivateEntry:
    """One test file and the cluster it accepts.

    ``variable`` is the environment variable the file reads, and ``value`` what it must hold, with
    ``{root}``, ``{port}`` and ``{user}`` filled in. ``database`` is None for a file that starts its own
    cluster: it only needs to know where the PostgreSQL programs are (``{bindir}``).
    """

    file: str
    variable: str
    value: str
    database: str | None = None
    prefix: str = "grid-private-pg."
    port: int | None = None  # a socket's port number is only part of its file name; None means TCP, any free port
    role: str | None = None  # a login role without superuser rights that owns the database
    migrated: bool = False  # schema.sql and every alembic revision, as on a new server


ENTRIES: tuple[PrivateEntry, ...] = (
    PrivateEntry("tests/test_sec_financial_periods_pg.py", "SEC_TEST_POSTGRES_BIN", "{bindir}"),
    PrivateEntry(
        "tests/test_market_state_readiness_postgres.py", "GRID_STATE_TEST_DB_URL",
        "postgresql+psycopg2:///grid_state_test?host={root}/socket&port={port}",
        database="grid_state_test", prefix="grid-state-pg.", port=55432,
    ),
    PrivateEntry(
        "tests/test_options_capture_panel_pg.py", "D2_PANEL_TEST_URL",
        "postgresql+psycopg2:///d2_test?host={root}/socket&port={port}",
        database="d2_test", prefix="grid-d2-pg.", port=55433,
    ),
    PrivateEntry(
        "tests/test_av_transcript_pg.py", "GRID_AV_TEST_PG_ROOT", "{root}",
        database="av_coverage_test", prefix="grid-av-qualification.", port=55439,
    ),
    PrivateEntry(
        "tests/test_fred_short_transactions_pg.py", "GRID_TEST_DB_URL",
        "postgresql+psycopg2://fred805_writer@127.0.0.1:{port}/fred805_safety_test",
        database="fred805_safety_test", role="fred805_writer",
    ),
    PrivateEntry(
        "tests/test_wing_iv_migration_pg.py", "GRID_WING_IV_TEST_DSN",
        "postgresql+psycopg2://{user}@127.0.0.1:{port}/grid_wing_iv_test_ci",
        database="grid_wing_iv_test_ci",
    ),
    PrivateEntry(
        "tests/test_astrogrid_insights_native.py", "ASTROGRID_INSIGHT_TEST_DB_URL",
        "postgresql+psycopg2://{user}@127.0.0.1:{port}/astrogrid_insight_e2e_ci",
        database="astrogrid_insight_e2e_ci", migrated=True,
    ),
    PrivateEntry(
        "tests/test_astrogrid_order_flow_native.py", "ASTROGRID_FLOW_TEST_DB_URL",
        "postgresql+psycopg2://{user}@127.0.0.1:{port}/astrogrid_insight_e2e_flow_ci",
        database="astrogrid_insight_e2e_flow_ci", migrated=True,
    ),
)


def settings_environment(host: str, port: int, database: str, user: str) -> dict[str, str]:
    """GRID's own settings and libpq's, naming one database. ``config.Settings`` refuses an empty password."""
    return {
        "DB_HOST": host, "DB_PORT": str(port), "DB_NAME": database, "DB_USER": user, "DB_PASSWORD": "unused-trust-auth",
        # no PGUSER: a socket URL without a user must keep meaning the account that runs the tests
        "PGHOST": host, "PGPORT": str(port), "PGDATABASE": database,
    }


def clean_environment(base: dict[str, str] | None = None) -> dict[str, str]:
    """A copy of the environment that names no database and can send nothing to Langfuse.

    Taking a setting out is not enough: ``config.Settings``, the ``pg_engine`` fixture and libpq all fall back
    to a server on this machine. So each of them is given a host that can't exist (``.invalid`` never resolves).
    """
    source = os.environ if base is None else base
    own = {entry.variable for entry in ENTRIES} | {"DATABASE_URL"}
    env = {k: v for k, v in source.items() if not k.startswith(("PG", "DB_", "LANGFUSE_")) and k not in own}
    env |= settings_environment(NO_SERVER, 1, "no_database", "nobody")
    env["GRID_TEST_DB_URL"] = f"postgresql://nobody@{NO_SERVER}:1/no_database"
    env["LANGFUSE_ENABLED"] = "false"
    return env


def _run(command: list[str], *, env: dict[str, str] | None = None) -> None:
    """Run one setup command. Its output goes to a file: a server it leaves running would hold a pipe open."""
    with tempfile.TemporaryFile() as output:
        done = subprocess.run(
            command, cwd=ROOT, env=env or clean_environment(), stdin=subprocess.DEVNULL,
            stdout=output, stderr=subprocess.STDOUT, timeout=COMMAND_TIMEOUT_SECONDS, check=False,
        )
        if done.returncode != 0:
            output.seek(0)
            said = output.read().decode("utf-8", errors="replace")[-4000:]
            raise RuntimeError(f"{Path(command[0]).name} exited {done.returncode}:\n{said}")


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@contextmanager
def private_cluster(entry: PrivateEntry, bindir: Path) -> Iterator[dict[str, str]]:
    """Start the entry's cluster and yield the values its ``value`` template can use. Always stopped and deleted."""
    root = Path(tempfile.mkdtemp(prefix=entry.prefix, dir="/tmp"))
    data, sockets = root / "pgdata", root / "socket"
    sockets.mkdir()
    tcp = entry.port is None
    port = entry.port or _free_port()
    user = APPLICATION_ROLE  # on GRID's server this role owns the tables and runs the migrations
    if not tcp:
        # A socket URL with no user name connects as the account running the tests.
        user = getpass.getuser()
    try:
        _run([str(bindir / "initdb"), "-D", str(data), "-U", user, "--auth=trust", "--encoding=UTF8", "--no-locale"])
        with (data / "postgresql.conf").open("a", encoding="utf-8") as config:
            config.write(
                f"\nlisten_addresses = '{'127.0.0.1' if tcp else ''}'\nport = {port}\n"
                f"unix_socket_directories = '{sockets}'\ntimezone = 'UTC'\nfsync = off\n"
            )
        _run([str(bindir / "pg_ctl"), "-D", str(data), "-l", str(root / "postgres.log"), "-w", "start"])
        psql = [str(bindir / "psql"), "-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", str(sockets), "-p", str(port), "-U", user]
        # Every name below is a constant in this module, never outside input.
        if user != APPLICATION_ROLE:
            _run([*psql, "-d", "postgres", "-c", f'CREATE ROLE "{APPLICATION_ROLE}" NOLOGIN'])
        if entry.role:
            _run([*psql, "-d", "postgres", "-c", f'CREATE ROLE "{entry.role}" LOGIN NOSUPERUSER'])
        owner = f' OWNER "{entry.role}"' if entry.role else ""
        _run([*psql, "-d", "postgres", "-c", f'CREATE DATABASE "{entry.database}"{owner}'])
        if entry.migrated:
            _migrate(entry, psql, user, port)
        yield {"root": str(root), "port": str(port), "user": user, "bindir": str(bindir)}
    finally:
        if (data / "postmaster.pid").exists():
            _run([str(bindir / "pg_ctl"), "-D", str(data), "-m", "immediate", "-w", "stop"])
        shutil.rmtree(root)


def _migrate(entry: PrivateEntry, psql: list[str], user: str, port: int) -> None:
    """The documented new-database steps, as postgres-tests.yml runs them."""
    env = clean_environment() | settings_environment("127.0.0.1", port, str(entry.database), user)
    _run([*psql, "-d", str(entry.database), "-f", str(ROOT / "schema.sql")])
    _run([sys.executable, "-m", "alembic", "stamp", BASELINE], env=env)
    _run([*psql, "-d", str(entry.database), "-c", "CREATE ROLE grid_d1_writer NOLOGIN"])
    _run([sys.executable, "-m", "alembic", "upgrade", "head"], env=env)


def child_environment(entry: PrivateEntry, values: dict[str, str], base: dict[str, str] | None = None) -> dict[str, str]:
    """What the entry's pytest sees: the one variable it reads and, for a cluster on TCP, settings that name it."""
    env = clean_environment(base)
    if entry.database is not None and entry.port is None:
        env |= settings_environment("127.0.0.1", int(values["port"]), entry.database, entry.role or values["user"])
    return env | {entry.variable: entry.value.format(**values)}


def _pytest(entry: PrivateEntry, values: dict[str, str], junit: Path) -> pgci.Verdict:
    env = child_environment(entry, values)
    done = subprocess.run(
        pgci.pytest_command((entry.file,), junit), cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False,
    )
    verdict = pgci.judge(junit, done.returncode)
    if verdict.problems:
        print(f"::group::pytest output: {entry.file}")
        print(done.stdout[-12000:])
        print("::endgroup::")
    return verdict


def run_entry(entry: PrivateEntry, bindir: Path, junit: Path) -> pgci.Verdict:
    if entry.database is None:
        return _pytest(entry, {"bindir": str(bindir)}, junit)
    try:
        with private_cluster(entry, bindir) as values:
            return _pytest(entry, values, junit)
    except (RuntimeError, subprocess.TimeoutExpired) as exc:
        return pgci.Verdict(problems=[f"the private cluster failed: {exc}"])


def run(bindir: Path, report_dir: Path, only: list[str]) -> int:
    report_dir.mkdir(parents=True, exist_ok=True)
    entries = [entry for entry in ENTRIES if not only or entry.file in only]
    if not entries or set(only) - {entry.file for entry in entries}:
        print("::error::--only names a file that is not listed here")
        return 1
    problems = tests = 0
    for entry in entries:
        verdict = run_entry(entry, bindir, report_dir / f"{Path(entry.file).stem}.xml")
        tests += verdict.passed
        problems += len(verdict.problems)
        print(f"{'FAIL' if verdict.problems else 'ok  '} {verdict.passed:4d} passed  {entry.file}", flush=True)
        for problem in verdict.problems:
            print(f"::error::{entry.file}: {problem}")
    summary = f"PostgreSQL private-cluster tests: {len(entries)} files, {tests} passed, problems={problems}"
    print(summary)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as handle:
            handle.write(summary + "\n")
    return 1 if problems else 0


def check_checkout(root: Path = ROOT) -> str | None:
    """Why this checkout can't be used, or None. ``config.py`` loads ``.env`` into every process that imports it."""
    if (root / ".env").exists():
        return f"{root / '.env'} exists and GRID would load it, live credentials included: run this from a clean clone"
    return None


def check_bindir(bindir: Path) -> str | None:
    """Why these PostgreSQL programs can't be used, or None."""
    if not bindir.is_absolute():
        return "--bindir must be an absolute path"
    missing = [name for name in ("initdb", "pg_ctl", "psql") if not (bindir / name).is_file()]
    return f"not in {bindir}: {', '.join(missing)}" if missing else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="print the files and the database each one accepts")
    runner = sub.add_parser("run", help="run every file in a private cluster")
    runner.add_argument("--bindir", required=True, type=Path, help="where initdb, pg_ctl and psql are")
    runner.add_argument("--report-dir", type=Path, default=None, help="where the JUnit files go (default: a temporary directory)")
    runner.add_argument("--only", nargs="*", default=[], help="run only these files")
    args = parser.parse_args(argv)
    if args.command == "list":
        for entry in ENTRIES:
            print(f"{entry.file}  {entry.database or 'starts its own cluster'}{'  migrated' if entry.migrated else ''}")
        return 0
    refusal = check_checkout() or check_bindir(args.bindir)
    if refusal is None and os.geteuid() == 0:
        refusal = "run this as an ordinary account: PostgreSQL refuses to start as root"
    if refusal:
        print(f"::error::{refusal}")
        return 2
    return run(args.bindir, args.report_dir or Path(tempfile.mkdtemp(prefix="postgres-private-tests-")), args.only)


if __name__ == "__main__":
    sys.exit(main())
