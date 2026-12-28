"""scripts/source_grid_env.sh is the one place the grid-svr workflows find the GRID .env.

deploy.yml, dad-smoke.yml, ops-exec.yml and ops-bringup.yml each carried the
list of candidate files and the ``set -a; . file; set +a`` loop, and one of the
seven copies had already lost a candidate. These tests run the script on a
temporary tree in place of the server's paths, and keep a copy from coming back.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
LOADER = ROOT / "scripts" / "source_grid_env.sh"
USERS = {"deploy.yml": 2, "dad-smoke.yml": 1, "ops-exec.yml": 1, "ops-bringup.yml": 4}
CANDIDATES = (
    "/data/grid_v4/grid_release/.env",
    "/home/grid/grid_v4/grid_repo/.env",
    "/home/grid/grid_v4/grid_repo/grid/.env",
)


def _load(tmp_path: Path, present: dict[str, str], *extra: str, prologue: str = "set -euo pipefail") -> subprocess.CompletedProcess:
    """Source the loader with every candidate moved under tmp_path, then report what a child process sees."""
    script = LOADER.read_text(encoding="utf-8")
    for path in CANDIDATES:
        assert script.count(f"  {path} \\\n") == 1
        script = script.replace(f"  {path} \\\n", f"  {tmp_path}{path} \\\n")
    loader = tmp_path / "loader.sh"
    loader.write_text(script, encoding="utf-8")
    for path, body in present.items():
        target = Path(f"{tmp_path}{path}")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(body, encoding="utf-8")
    args = " ".join(f'"{tmp_path}{path}"' for path in extra)
    program = f"{prologue}\n. \"{loader}\" {args}\nLATER=not-exported\nbash -c 'echo \"child: ${{WHO-unset}} ${{LATER-unset}}\"'\n"
    return subprocess.run(["bash", "-c", program], capture_output=True, text=True, env={"PATH": "/usr/bin:/bin"}, check=False)


@pytest.mark.parametrize("first", range(3))
def test_the_first_file_that_exists_wins_and_is_exported(tmp_path: Path, first: int) -> None:
    present = {path: f"WHO=file{i}\n" for i, path in enumerate(CANDIDATES) if i >= first}
    done = _load(tmp_path, present)
    assert done.returncode == 0, done.stderr
    # The path is printed, never a value: the runner's log is public.
    assert done.stdout.splitlines() == [
        f"(env sourced from {tmp_path}{CANDIDATES[first]})", f"child: file{first} unset",
    ]


def test_an_extra_candidate_is_the_last_resort(tmp_path: Path) -> None:
    extra = "/data/other/.env"
    assert "child: extra unset" in _load(tmp_path, {extra: "WHO=extra\n"}, extra).stdout
    assert "child: main unset" in _load(tmp_path, {extra: "WHO=extra\n", CANDIDATES[2]: "WHO=main\n"}, extra).stdout


def test_no_file_loads_nothing_and_fails_nothing(tmp_path: Path) -> None:
    done = _load(tmp_path, {})
    assert (done.returncode, done.stdout, done.stderr) == (0, "child: unset unset\n", "")


def test_a_failing_line_in_the_file_still_stops_a_strict_step(tmp_path: Path) -> None:
    """As with the inline copies: errexit applies inside the file, and only when the step set it."""
    present = {CANDIDATES[0]: "WHO=a\nfalse\n"}
    assert _load(tmp_path, present).returncode != 0
    assert _load(tmp_path, present, prologue="set +e").returncode == 0


def test_no_workflow_step_carries_its_own_copy() -> None:
    for path in WORKFLOWS.glob("*.yml"):
        for line in path.read_text(encoding="utf-8").splitlines():
            code = line.split("#", 1)[0]
            assert not re.search(r"for \w+ in .*\.env\b", code), f"{path.name}: {line.strip()}"


@pytest.mark.parametrize("name", sorted(USERS))
def test_every_step_that_loads_the_env_has_the_checkout_it_needs(name: str) -> None:
    text = (WORKFLOWS / name).read_text(encoding="utf-8")
    used = 0
    for job in yaml.safe_load(text)["jobs"].values():
        checkout = None
        for step in job.get("steps", []):
            if str(step.get("uses", "")).startswith("actions/checkout@"):
                checkout = step
            if "source_grid_env.sh" not in step.get("run", ""):
                continue
            used += 1
            assert '. "$GITHUB_WORKSPACE/scripts/source_grid_env.sh"' in step["run"]
            assert checkout is not None, f"{name}: {step.get('name')} runs before a checkout"
            # ops-exec checks out only when it will load the env, on the same input the step tests.
            if "if" in checkout:
                assert checkout["if"] == "${{ inputs.source_env }}"
                assert job["env"]["SOURCE_ENV"] == "${{ inputs.source_env }}"
                assert '[ "$SOURCE_ENV" = "true" ]' in step["run"]
    assert used == USERS[name]


def test_the_values_never_reach_github_env() -> None:
    """The runner prints $GITHUB_ENV values in every later step's log."""
    code = "\n".join(line for line in LOADER.read_text(encoding="utf-8").splitlines() if not line.startswith("#"))
    assert "GITHUB_ENV" not in code and "GITHUB_OUTPUT" not in code
