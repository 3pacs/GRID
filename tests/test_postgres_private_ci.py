"""The private-cluster PostgreSQL job: its list, its guards and its workflow. No database needed."""

from __future__ import annotations

import re
import string
import sys
from pathlib import Path

import pytest
import yaml

from tests import postgres_ci as pgci
from tests import postgres_private_ci as private

WORKFLOW = private.ROOT / ".github" / "workflows" / "postgres-private-tests.yml"


def _source(entry: private.PrivateEntry) -> str:
    return (private.ROOT / entry.file).read_text(encoding="utf-8")


def test_no_file_is_in_both_lists() -> None:
    manifest = pgci.load_manifest()
    elsewhere = {name for item in manifest.run for name in item.files} | {item.file for item in manifest.not_run}
    files = [entry.file for entry in private.ENTRIES]
    assert len(files) == len(set(files))
    assert not elsewhere & set(files)


@pytest.mark.parametrize("entry", private.ENTRIES, ids=lambda entry: Path(entry.file).stem)
def test_each_entry_offers_what_its_file_reads(entry: private.PrivateEntry) -> None:
    source = _source(entry)
    assert re.search(rf'environ\.get\("{entry.variable}"\)|getenv\("{entry.variable}"\)', source)
    fields = {name for _, name, _, _ in string.Formatter().parse(entry.value) if name}
    if entry.database is None:
        assert fields == {"bindir"}
        return
    assert fields <= {"root", "port", "user"}
    if entry.port is not None:
        assert entry.prefix in source
        # the file gets the port in its URL, or has it built in
        assert "port" in fields or str(entry.port) in source
    if entry.role:
        assert entry.role in source


POISONED = {
    "PATH": "/bin", "PGHOST": "db.internal", "PGSERVICE": "live", "PGPASSWORD": "live", "DB_HOST": "db.internal",
    "DB_PASSWORD": "live", "DATABASE_URL": "postgresql://db.internal/grid", "GRID_TEST_DB_URL": "postgresql://db.internal/grid",
    "LANGFUSE_ENABLED": "true", "LANGFUSE_PUBLIC_KEY": "live", "LANGFUSE_SECRET_KEY": "live", "LANGFUSE_HOST": "https://db.internal",
}
VALUES = {"root": "/tmp/x", "port": "54321", "user": "someone", "bindir": "/usr/lib/postgresql/15/bin"}


@pytest.mark.parametrize("entry", private.ENTRIES, ids=lambda entry: Path(entry.file).stem)
def test_no_inherited_setting_reaches_a_test(entry: private.PrivateEntry) -> None:
    before = dict(POISONED)
    env = private.child_environment(entry, VALUES, POISONED)
    assert POISONED == before  # copied, never changed
    assert env["PATH"] == "/bin"
    assert not [value for value in env.values() if "db.internal" in value or value == "live"]
    assert {k: v for k, v in env.items() if k.startswith("LANGFUSE_")} == {"LANGFUSE_ENABLED": "false"}
    assert env[entry.variable] == entry.value.format(**VALUES)
    # left out, these would mean localhost:5432 or the default socket
    if entry.database is not None and entry.port is None:
        expected = ("127.0.0.1", "54321", entry.database)
    else:
        expected = (private.NO_SERVER, "1", "no_database")
    assert (env["DB_HOST"], env["DB_PORT"], env["DB_NAME"]) == expected
    assert (env["PGHOST"], env["PGPORT"], env["PGDATABASE"]) == expected
    assert "PGUSER" not in env  # a socket URL without a user means the account that runs the tests
    if entry.variable != "GRID_TEST_DB_URL":
        assert private.NO_SERVER in env["GRID_TEST_DB_URL"]


def test_langfuse_stays_off_with_that_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Asked of the code that reads the switch: AstroGrid's tests import it, and it starts a client at import."""
    from astrogrid_api.observability import LangfuseTracer

    def tracer(env: dict[str, str]) -> LangfuseTracer:
        for name in POISONED:
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            if name.startswith("LANGFUSE_"):
                monkeypatch.setenv(name, value)
        return LangfuseTracer.from_env()

    assert tracer(POISONED).is_configured  # the caller's own environment would turn it on
    child = private.child_environment(private.ENTRIES[-1], VALUES, POISONED)
    assert not tracer(child).enabled
    # even if something put the keys back, the switch holds
    assert not tracer(child | {"LANGFUSE_PUBLIC_KEY": "live", "LANGFUSE_SECRET_KEY": "live"}).is_configured


def test_a_checkout_with_a_dotenv_is_refused_before_any_cluster(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    assert private.check_checkout(tmp_path) is None
    (tmp_path / ".env").write_text("DB_HOST=db.internal\n", encoding="utf-8")
    refusal = private.check_checkout(tmp_path)
    assert refusal and "clean clone" in refusal
    monkeypatch.setattr(private, "check_checkout", lambda: refusal)
    monkeypatch.setattr(private, "run", lambda *_a: pytest.fail("started a cluster"))
    assert private.main(["run", "--bindir", "/usr/lib/postgresql/15/bin"]) == 2
    assert "clean clone" in capsys.readouterr().out


def test_root_and_missing_programs_are_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    assert private.check_bindir(Path("bin")) == "--bindir must be an absolute path"
    assert "initdb, pg_ctl, psql" in (private.check_bindir(tmp_path) or "")
    for name in ("initdb", "pg_ctl", "psql"):
        (tmp_path / name).write_text("", encoding="utf-8")
    assert private.check_bindir(tmp_path) is None
    monkeypatch.setattr(private, "check_checkout", lambda: None)
    monkeypatch.setattr(private.os, "geteuid", lambda: 0)
    monkeypatch.setattr(private, "run", lambda *_a: pytest.fail("started as root"))
    assert private.main(["run", "--bindir", str(tmp_path)]) == 2
    assert "ordinary account" in capsys.readouterr().out


def test_an_unlisted_file_is_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert private.run(tmp_path, tmp_path / "out", ["tests/test_other.py"]) == 1
    assert "not listed" in capsys.readouterr().out


def test_a_cluster_that_does_not_start_is_a_problem_and_leaves_nothing(tmp_path: Path) -> None:
    entry = private.ENTRIES[1]
    for name in ("initdb", "pg_ctl", "psql"):
        script = tmp_path / name
        script.write_text(f"#!{sys.executable}\nimport sys\nprint('no space')\nsys.exit(3)\n", encoding="utf-8")
        script.chmod(0o755)
    before = set(Path("/tmp").glob(entry.prefix + "*"))
    verdict = private.run_entry(entry, tmp_path, tmp_path / "r.xml")
    (problem,) = verdict.problems
    assert "initdb exited 3" in problem and "no space" in problem
    assert set(Path("/tmp").glob(entry.prefix + "*")) == before


def test_the_migrated_database_is_built_like_the_other_jobs() -> None:
    replay = (private.ROOT / ".github" / "workflows" / "migration-replay.yml").read_text(encoding="utf-8")
    assert f"alembic stamp {private.BASELINE}" in replay


def test_the_job_is_hosted_and_nothing_softens_a_failure() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    workflow = yaml.safe_load(text)
    (job,) = workflow["jobs"].values()
    assert job["runs-on"] == "ubuntu-latest" and workflow["permissions"] == {"contents": "read"}
    assert "secrets." not in text and "self-hosted" not in text
    assert "continue-on-error" not in text and "|| true" not in text
    (step,) = [step for step in job["steps"] if "tests.postgres_private_ci run" in step.get("run", "")]
    assert "--only" not in step["run"]
