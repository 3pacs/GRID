"""The hourly cron steps must import on the host's Python 3.10.

`scripts/grid_cron_env.sh` runs the release-path cron jobs on the system
interpreter (3.10.12, the floor in `python-floor-qualification.yml`), while
the test suite runs on 3.11 and later. `from datetime import UTC` (3.11+)
in `oracle/model_factory.py` therefore passed every check and failed the
hourly `oracle_trade_scoring` step on every run.

This test walks the imports reachable from each script the hourly catch-up
jobs start (function-level imports included, so the walk is wider than any
one run) and refuses `datetime.UTC` anywhere on that path. Use
`timezone.utc` there.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HOURLY_JOBS = ("scripts/grid_hourly_catchup.sh", "scripts/astrogrid_hourly_catchup.sh")
STEP = re.compile(r'"\$\{PYTHON_BIN\}"\s+(scripts/[\w./-]+\.py)')


def hourly_entry_scripts() -> list[str]:
    found: set[str] = set()
    for job in HOURLY_JOBS:
        found.update(STEP.findall((ROOT / job).read_text(encoding="utf-8")))
    return sorted(found)


def _resolve(module: str) -> Path | None:
    base = ROOT.joinpath(*module.split("."))
    if base.with_suffix(".py").is_file():
        return base.with_suffix(".py")
    if (base / "__init__.py").is_file():
        return base / "__init__.py"
    return None


def _imported_modules(path: Path, tree: ast.AST) -> list[str]:
    package = list(path.relative_to(ROOT).parent.parts)
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            prefix = package[: len(package) - node.level + 1] if node.level else []
            base = ".".join(prefix + ([node.module] if node.module else []))
            if base:
                names.append(base)
                names.extend(f"{base}.{alias.name}" for alias in node.names)
    return names


def import_closure(entries: list[str]) -> dict[Path, ast.AST]:
    seen: dict[Path, ast.AST] = {}
    todo = [ROOT / entry for entry in entries]
    while todo:
        path = todo.pop()
        if path in seen:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        seen[path] = tree
        for module in _imported_modules(path, tree):
            parts = module.split(".")
            for depth in range(1, len(parts) + 1):
                target = _resolve(".".join(parts[:depth]))
                if target is not None and target not in seen:
                    todo.append(target)
    return seen


def uses_datetime_utc(tree: ast.AST) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "datetime" and not node.level:
            if any(alias.name == "UTC" for alias in node.names):
                return True
        elif isinstance(node, ast.Attribute) and node.attr == "UTC":
            if isinstance(node.value, ast.Name) and node.value.id == "datetime":
                return True
    return False


def test_hourly_jobs_name_their_scripts():
    entries = hourly_entry_scripts()
    assert "scripts/score_oracle_trades.py" in entries
    assert all((ROOT / entry).is_file() for entry in entries), entries


def test_detector_sees_both_spellings():
    assert uses_datetime_utc(ast.parse("from datetime import UTC, date\n"))
    assert uses_datetime_utc(ast.parse("import datetime\nx = datetime.UTC\n"))
    assert not uses_datetime_utc(ast.parse("from datetime import timezone\nUTC = timezone.utc\n"))
    assert not uses_datetime_utc(ast.parse("from .datetime import UTC\n"))


def test_hourly_cron_import_path_has_no_datetime_utc():
    closure = import_closure(hourly_entry_scripts())
    assert ROOT / "oracle" / "model_factory.py" in closure, "the walk no longer reaches the scorer's modules"
    offenders = sorted(str(path.relative_to(ROOT)) for path, tree in closure.items() if uses_datetime_utc(tree))
    assert offenders == [], (
        "datetime.UTC needs Python 3.11; the hourly cron steps run on 3.10. "
        f"Use timezone.utc in: {offenders}"
    )
