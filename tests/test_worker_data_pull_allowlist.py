"""``DATA_PULL`` runs only scripts named in ``worker.DATA_PULL_SCRIPTS``.

A job's params come from whoever submitted it, so the handler must not turn
them into an arbitrary script path.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import worker

SCRIPTS_DIR = Path(worker.__file__).parent


@pytest.fixture
def runs(monkeypatch) -> list[list[str]]:
    calls: list[list[str]] = []

    def fake_run(cmd, **_kwargs):
        calls.append(cmd)
        return SimpleNamespace(stdout="ok", stderr="", returncode=0)

    monkeypatch.setattr(worker.subprocess, "run", fake_run)
    return calls


def test_nothing_is_allowed_by_default() -> None:
    assert worker.DATA_PULL_SCRIPTS == frozenset()


@pytest.mark.parametrize("script", [
    "worker.py",                                   # exists in scripts/, not allowed
    "../config.py",                                # leaves the directory
    "./worker.py",                                 # another spelling
    str(SCRIPTS_DIR / "worker.py"),                # absolute path
    ["worker.py"],                                 # not a string
    {"name": "worker.py"},
])
def test_a_script_off_the_list_never_runs(script, runs) -> None:
    result = worker.run_data_pull({"script": script})
    assert result == {"error": "Script is not allowed for DATA_PULL"}
    assert runs == []


def test_other_spellings_of_an_allowed_script_are_refused(monkeypatch, runs) -> None:
    monkeypatch.setattr(worker, "DATA_PULL_SCRIPTS", frozenset({"worker.py"}))
    for script in ("./worker.py", "../scripts/worker.py", str(SCRIPTS_DIR / "worker.py")):
        assert "error" in worker.run_data_pull({"script": script})
    assert runs == []


def test_an_allowed_script_runs(monkeypatch, runs) -> None:
    monkeypatch.setattr(worker, "DATA_PULL_SCRIPTS", frozenset({"worker.py"}))
    result = worker.run_data_pull({"script": "worker.py"})
    assert result["output"]["returncode"] == 0
    assert runs == [[worker.sys.executable, str(SCRIPTS_DIR / "worker.py")]]


def test_missing_name_or_missing_file_is_an_error(monkeypatch, runs) -> None:
    assert worker.run_data_pull({}) == {"error": "No script specified"}
    monkeypatch.setattr(worker, "DATA_PULL_SCRIPTS", frozenset({"no_such_script.py"}))
    assert worker.run_data_pull({"script": "no_such_script.py"}) == {
        "error": "Script not found: no_such_script.py",
    }
    assert runs == []
