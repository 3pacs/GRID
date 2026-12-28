"""``scripts/lint_migrations.py``: old failures are listed, new ones fail."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts import lint_migrations as lint

NO_GRANT = "CREATE TABLE {name} (id BIGSERIAL PRIMARY KEY);\n"
GRANTS = "GRANT ALL ON {name} TO grid;\nGRANT USAGE, SELECT ON SEQUENCE {name}_id_seq TO grid;\n"


@pytest.fixture
def migrations(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A repo with one grandfathered file (two violations) and one clean one."""
    monkeypatch.setattr(lint, "DEFAULT_MIGRATIONS", tmp_path)
    monkeypatch.setattr(lint, "GRANDFATHERED", {"0001_old.sql": 2})
    (tmp_path / "0001_old.sql").write_text(NO_GRANT.format(name="old"))
    (tmp_path / "0002_clean.sql").write_text((NO_GRANT + GRANTS).format(name="clean"))
    return tmp_path


def _run(root: Path) -> int:
    return lint.main(["--migrations", str(root)])


def test_the_repo_passes_today() -> None:
    assert lint.main([]) == 0


def test_a_grandfathered_file_is_reported_and_passes(migrations: Path, capsys: pytest.CaptureFixture) -> None:
    assert _run(migrations) == 0
    assert "0001_old.sql (2 grandfathered)" in capsys.readouterr().out


def test_a_new_file_without_grants_fails(migrations: Path, capsys: pytest.CaptureFixture) -> None:
    (migrations / "0003_new.sql").write_text(NO_GRANT.format(name="fresh"))
    assert _run(migrations) == 1
    out = capsys.readouterr().out
    assert "GRANT ALL ON fresh TO grid" in out and "1 file(s) failing" in out


def test_a_new_violation_in_a_grandfathered_file_fails(migrations: Path) -> None:
    (migrations / "0001_old.sql").write_text(NO_GRANT.format(name="old") + NO_GRANT.format(name="more"))
    assert _run(migrations) == 1


@pytest.mark.parametrize("fixed", [True, False], ids=["fixed", "deleted"])
def test_a_stale_entry_fails(migrations: Path, capsys: pytest.CaptureFixture, fixed: bool) -> None:
    old = migrations / "0001_old.sql"
    if fixed:
        old.write_text((NO_GRANT + GRANTS).format(name="old"))
    else:
        old.unlink()
    assert _run(migrations) == 1
    assert "GRANDFATHERED is out of date" in capsys.readouterr().out


def test_another_directory_gets_no_grandfathering(
    migrations: Path, tmp_path_factory: pytest.TempPathFactory
) -> None:
    elsewhere = tmp_path_factory.mktemp("elsewhere")
    (elsewhere / "0001_old.sql").write_text(NO_GRANT.format(name="old"))
    assert _run(elsewhere) == 1
