"""The PostgreSQL tests job: its manifest, its skip rule and its workflow.

``tests/postgres_ci.py`` runs the test files whose PostgreSQL tests skipped in
every other CI job, each in a database of its own, and fails on a skip. These
tests need no database: they check the manifest against the tree, the verdict
on hand-written JUnit reports, the loopback-only rule and the workflow wiring.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

from tests import ci_scheduling
from tests import postgres_ci as pgci

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"


def _write_manifest(tmp_path: Path, run: list[dict], not_run: list[dict] | None = None) -> Path:
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"run": run, "not_run": not_run or []}), encoding="utf-8")
    return path


def _tree(tmp_path: Path, *names: str) -> Path:
    for name in names:
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("", encoding="utf-8")
    return tmp_path


def _junit(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "report.xml"
    path.write_text(f'<testsuites><testsuite name="pytest">{body}</testsuite></testsuites>', encoding="utf-8")
    return path


# --------------------------------------------------------------------------
# The manifest in the tree
# --------------------------------------------------------------------------


def test_the_manifest_loads_and_every_file_is_listed_once() -> None:
    manifest = pgci.load_manifest()
    run_files = [name for entry in manifest.run for name in entry.files]
    not_run_files = [item.file for item in manifest.not_run]
    assert len(run_files) == len(set(run_files)) >= 40
    assert not set(run_files) & set(not_run_files)
    assert {entry.database for entry in manifest.run} <= set(pgci.DATABASES)
    assert all(item.reason and item.tests >= 1 for item in manifest.not_run)


def test_every_listed_file_is_gated_on_a_database() -> None:
    """A file with no database gate has nothing to skip and does not belong in the manifest."""
    manifest = pgci.load_manifest()
    names = [name for entry in manifest.run for name in entry.files] + [item.file for item in manifest.not_run]
    ungated = [
        name for name in names
        if not ci_scheduling.module_touches_db(str(ROOT / name))
        and not re.search(r"postgres|pg14|_DB_URL|_TEST_URL|_DSN|PG_ROOT", (ROOT / name).read_text(encoding="utf-8"), re.I)
    ]
    assert ungated == []


def test_one_file_per_database_except_the_contracts_pair() -> None:
    """The dead-letter tests need the tables the migration test creates: one database, in that order."""
    manifest = pgci.load_manifest()
    shared = [entry for entry in manifest.run if len(entry.files) > 1]
    assert [entry.files for entry in shared] == [("tests/contracts/test_migration.py", "tests/contracts/test_dead_letter.py")]
    assert shared[0].database == "empty" and shared[0].note


def test_the_documented_counts_are_the_manifest_s() -> None:
    manifest = pgci.load_manifest()
    files, databases = sum(len(entry.files) for entry in manifest.run), len(manifest.run)
    assert files == databases + 1
    said = f"{files} files in {databases} databases"
    assert said in " ".join((pgci.__doc__ or "").split())
    assert said in json.loads(pgci.MANIFEST.read_text(encoding="utf-8"))["_about"]
    workflow_text = (WORKFLOWS / "postgres-tests.yml").read_text(encoding="utf-8")
    assert said in " ".join(line.strip().lstrip("# ") for line in workflow_text.splitlines())


def test_the_manifest_has_no_expected_failure_list() -> None:
    raw = json.loads(pgci.MANIFEST.read_text(encoding="utf-8"))
    assert set(raw) == {"_about", "run", "not_run"}
    assert all(set(entry) <= {"files", "database", "note"} for entry in raw["run"])


# --------------------------------------------------------------------------
# Manifest checks
# --------------------------------------------------------------------------


def test_a_good_manifest_is_read(tmp_path: Path) -> None:
    root = _tree(tmp_path, "tests/test_a.py", "tests/test_b.py", "tests/test_c.py")
    path = _write_manifest(
        tmp_path,
        [{"files": ["tests/test_a.py", "tests/test_b.py"], "database": "empty", "note": "in order"}],
        [{"file": "tests/test_c.py", "kind": "opt-in", "tests": 3, "reason": "its own switch"}],
    )
    manifest = pgci.load_manifest(path, root)
    assert manifest.run == (pgci.RunEntry(("tests/test_a.py", "tests/test_b.py"), "empty", "in order"),)
    assert manifest.not_run == (pgci.NotRun("tests/test_c.py", "opt-in", 3, "its own switch"),)


@pytest.mark.parametrize(
    ("run", "not_run", "message"),
    [
        ([{"files": ["tests/test_a.py"], "database": "shared"}], [], "database must be one of"),
        ([{"files": ["tests/test_missing.py"], "database": "empty"}], [], "no such file"),
        ([{"files": ["scripts/run.py"], "database": "empty"}], [], "not a test file path"),
        ([{"files": [], "database": "empty"}], [], "lists no file"),
        ([{"files": ["tests/test_a.py", "tests/test_a.py"], "database": "empty"}], [], "listed twice"),
        (
            [{"files": ["tests/test_a.py"], "database": "empty"}],
            [{"file": "tests/test_a.py", "kind": "opt-in", "tests": 1, "reason": "x"}],
            "listed twice",
        ),
        (
            [{"files": ["tests/test_a.py"], "database": "empty"}],
            [{"file": "tests/test_b.py", "kind": "opt-in", "tests": 1, "reason": " "}],
            "no reason given",
        ),
        (
            [{"files": ["tests/test_a.py"], "database": "empty"}],
            [{"file": "tests/test_b.py", "kind": "expected-failure", "tests": 1, "reason": "x"}],
            "kind must be one of",
        ),
        (
            [{"files": ["tests/test_a.py"], "database": "empty"}],
            [{"file": "tests/test_b.py", "kind": "fails", "tests": 0, "reason": "x"}],
            "positive count",
        ),
        ([], [], "runs nothing"),
    ],
)
def test_an_unclear_manifest_is_refused(tmp_path: Path, run: list, not_run: list, message: str) -> None:
    root = _tree(tmp_path, "tests/test_a.py", "tests/test_b.py", "scripts/run.py")
    with pytest.raises(ValueError, match=message):
        pgci.load_manifest(_write_manifest(tmp_path, run, not_run), root)


# --------------------------------------------------------------------------
# The verdict on a JUnit report
# --------------------------------------------------------------------------

PASSED = '<testcase classname="tests.test_a" name="test_one"/>'


def test_all_passed_is_clean(tmp_path: Path) -> None:
    verdict = pgci.judge(_junit(tmp_path, PASSED + '<testcase classname="tests.test_a" name="test_two"/>'), 0)
    assert (verdict.passed, verdict.problems) == (2, [])
    assert (verdict.tests, verdict.skipped, verdict.failed) == (2, 0, 0)


def test_a_skip_is_a_problem(tmp_path: Path) -> None:
    body = PASSED + (
        '<testcase classname="tests.test_a" name="test_db">'
        '<skipped type="pytest.skip" message="PostgreSQL not available">x</skipped></testcase>'
    )
    verdict = pgci.judge(_junit(tmp_path, body), 0)
    assert verdict.passed == 1
    assert verdict.problems == ["SKIPPED tests.test_a::test_db: PostgreSQL not available"]
    assert (verdict.tests, verdict.skipped, verdict.failed) == (2, 1, 0)


def test_an_expected_failure_mark_is_a_problem_too(tmp_path: Path) -> None:
    body = '<testcase classname="tests.test_a" name="test_x"><skipped type="pytest.xfail" message="known"/></testcase>'
    assert pgci.judge(_junit(tmp_path, body), 0).problems == ["SKIPPED tests.test_a::test_x: known"]


@pytest.mark.parametrize("tag", ["failure", "error"])
def test_a_failure_or_an_error_is_a_problem(tmp_path: Path, tag: str) -> None:
    body = PASSED + f'<testcase classname="tests.test_a" name="test_db"><{tag} message="boom\n again">t</{tag}></testcase>'
    verdict = pgci.judge(_junit(tmp_path, body), 1)
    assert verdict.passed == 1
    assert verdict.problems == ["FAILED tests.test_a::test_db: boom again"]
    assert (verdict.tests, verdict.skipped, verdict.failed) == (2, 0, 1)


def test_setup_and_teardown_errors_of_one_test_count_once(tmp_path: Path) -> None:
    body = '<testcase classname="tests.test_a" name="test_db"><error message="setup"/><error message="teardown"/></testcase>'
    verdict = pgci.judge(_junit(tmp_path, body), 1)
    assert verdict.problems == ["FAILED tests.test_a::test_db: setup"]
    assert (verdict.tests, verdict.passed, verdict.skipped, verdict.failed) == (1, 0, 0, 1)


def test_the_last_line_gives_the_junit_totals() -> None:
    total = pgci.Verdict(tests=12, passed=10, skipped=1, failed=1)
    assert pgci.summary_line(total, files=3, databases=2, problems=2) == (
        "PostgreSQL tests: 3 files in 2 databases; JUnit totals: tests=12 passed=10 skipped=1 failed=1; problems=2"
    )


def test_nothing_ran_is_a_problem(tmp_path: Path) -> None:
    assert pgci.judge(_junit(tmp_path, ""), 5).problems == ["no test ran (pytest exit 5)"]


def test_a_missing_report_is_a_problem(tmp_path: Path) -> None:
    (problem,) = pgci.judge(tmp_path / "absent.xml", 4).problems
    assert problem.startswith("no readable JUnit report (pytest exit 4)")


def test_a_failed_pytest_with_a_clean_report_is_a_problem(tmp_path: Path) -> None:
    assert pgci.judge(_junit(tmp_path, PASSED), 3).problems == ["pytest exit 3 with no failing test in the report"]


# --------------------------------------------------------------------------
# The server and the per-entry database
# --------------------------------------------------------------------------


def test_only_a_loopback_server_is_accepted() -> None:
    server = pgci.parse_admin_url("postgresql://grid:testpass@127.0.0.1:55432/postgres")
    assert server == pgci.Server("grid", "testpass", "127.0.0.1", 55432, "postgres")
    assert server.url("pgci_001_test") == "postgresql://grid:testpass@127.0.0.1:55432/pgci_001_test"
    for url in (
        "postgresql://grid:testpass@db.internal:5432/postgres",
        "postgresql://grid:testpass@10.0.0.5:5432/postgres",
        "postgresql://grid:testpass@:5432/postgres",
    ):
        with pytest.raises(ValueError, match="loopback only"):
            pgci.parse_admin_url(url)


@pytest.mark.parametrize(
    "url",
    [
        "mysql://grid:testpass@127.0.0.1:3306/postgres",
        "postgresql://grid:testpass@127.0.0.1/postgres",
        "postgresql://grid:testpass@127.0.0.1:5432/",
        "postgresql://127.0.0.1:5432/postgres",
    ],
)
def test_an_incomplete_admin_url_is_refused(url: str) -> None:
    with pytest.raises(ValueError):
        pgci.parse_admin_url(url)


def test_each_entry_gets_a_disposable_database_name() -> None:
    assert pgci.database_name(7) == "pgci_007_test"
    assert pgci.database_name(7).endswith("_test")  # the suffix many of the tests require
    with pytest.raises(ValueError):
        pgci.database_name(1000)


def test_every_database_setting_of_the_child_names_its_own_database() -> None:
    """The workflow exports PGDATABASE for the template; a test's implicit libpq or psql connection must not go there."""
    server = pgci.Server("grid", "testpass", "127.0.0.1", 55432, "postgres")
    parent = {
        "DB_NAME": "pgci_migrated_template",
        "PGDATABASE": "pgci_migrated_template",
        "PGHOST": "elsewhere",
        "PGPORT": "5432",
        "PGUSER": "someone",
        "PGPASSWORD": "other",
        "KEEP": "1",
    }
    before = dict(parent)
    env = pgci.child_environment(server, "pgci_003_test", base=parent)
    assert env == {
        "KEEP": "1",
        "GRID_TEST_DB_URL": "postgresql://grid:testpass@127.0.0.1:55432/pgci_003_test",
        "DB_HOST": "127.0.0.1",
        "DB_PORT": "55432",
        "DB_NAME": "pgci_003_test",
        "DB_USER": "grid",
        "DB_PASSWORD": "testpass",
        "PGHOST": "127.0.0.1",
        "PGPORT": "55432",
        "PGDATABASE": "pgci_003_test",
        "PGUSER": "grid",
        "PGPASSWORD": "testpass",
    }
    assert "pgci_migrated_template" not in env.values()
    assert parent == before  # the caller's mapping is copied, never changed


def test_the_pytest_command_reports_skips_and_runs_in_one_process(tmp_path: Path) -> None:
    command = pgci.pytest_command(("tests/test_a.py", "tests/test_b.py"), tmp_path / "r.xml")
    assert command[1:5] == ["-m", "pytest", "tests/test_a.py", "tests/test_b.py"]
    assert "-rs" in command and f"--junitxml={tmp_path / 'r.xml'}" in command
    assert command[command.index("no:xdist") - 1] == "-p"
    # nothing that would hide a test from the verdict
    assert not [arg for arg in command if arg.startswith(("--deselect", "-k", "-m=", "--ignore"))]


def test_a_bad_admin_url_stops_the_run_before_any_database(capsys: pytest.CaptureFixture[str]) -> None:
    code = pgci.main(["run", "--admin-url", "postgresql://grid:testpass@db.internal:5432/postgres", "--migrated-template", "t"])
    assert code == 2
    assert "loopback only" in capsys.readouterr().out


def test_list_prints_both_sections(capsys: pytest.CaptureFixture[str]) -> None:
    assert pgci.main(["list"]) == 0
    out = capsys.readouterr().out
    assert "run      " in out and "not run  " in out


# --------------------------------------------------------------------------
# The workflow
# --------------------------------------------------------------------------


@pytest.fixture(scope="module")
def workflow() -> dict:
    return yaml.safe_load((WORKFLOWS / "postgres-tests.yml").read_text(encoding="utf-8"))


def test_the_job_is_hosted_with_a_throwaway_postgres_15(workflow: dict) -> None:
    (job,) = workflow["jobs"].values()
    assert job["runs-on"] == "ubuntu-latest"
    service = job["services"]["postgres"]
    assert service["image"] == "postgres:15"
    # not the fixed 5432: a test with a hard-coded localhost:5432 URL cannot reach it
    assert service["ports"] == ["5432/tcp"]
    text = (WORKFLOWS / "postgres-tests.yml").read_text(encoding="utf-8")
    assert "secrets." not in text and "self-hosted" not in text
    assert workflow["permissions"] == {"contents": "read"}


def test_the_service_port_is_read_where_the_job_context_exists(workflow: dict) -> None:
    """``job.services`` is not available in a job-level ``env``; GitHub rejects the whole file if it is used there."""
    (job,) = workflow["jobs"].values()
    port = "${{ job.services.postgres.ports[5432] }}"
    assert not [value for value in job["env"].values() if "job." in str(value)]
    users = [step for step in job["steps"] if "alembic" in step.get("run", "") or "tests.postgres_ci run" in step.get("run", "")]
    assert len(users) == 2
    assert all(step["env"]["DB_PORT"] == port for step in users)


def test_the_job_runs_the_manifest_and_nothing_softens_a_failure(workflow: dict) -> None:
    (job,) = workflow["jobs"].values()
    steps = job["steps"]
    runs = [step for step in steps if "tests.postgres_ci run" in step.get("run", "")]
    assert len(runs) == 1
    assert "--admin-url" in runs[0]["run"] and "--migrated-template pgci_migrated_template" in runs[0]["run"]
    assert "continue-on-error" not in job
    assert all("continue-on-error" not in step for step in steps)
    assert all("|| true" not in step.get("run", "") for step in steps)


def test_the_template_is_built_like_the_migration_replay(workflow: dict) -> None:
    (job,) = workflow["jobs"].values()
    build = next(step for step in job["steps"] if step.get("name", "").startswith("Build the migrated template"))
    replay = (WORKFLOWS / "migration-replay.yml").read_text(encoding="utf-8")
    stamp = re.search(r"alembic stamp (\w+)", build["run"])
    assert stamp and f"alembic stamp {stamp.group(1)}" in replay
    lines = [line.strip() for line in build["run"].splitlines()]
    assert lines.index("psql -v ON_ERROR_STOP=1 -q -f schema.sql") < lines.index(stamp.group(0).join(["python -m ", ""]))
    assert lines[-1] == "python -m alembic upgrade head"


def test_grid_tests_keeps_its_jobs() -> None:
    """This job lives in its own workflow; GRID Tests and its required check are untouched."""
    jobs = yaml.safe_load((WORKFLOWS / "test.yml").read_text(encoding="utf-8"))["jobs"]
    assert "postgres-tests" not in jobs
    assert jobs["backend-tests"]["name"] == "Backend Tests"
