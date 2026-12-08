"""Guard: the daily layout carries schwab-private rows and the owner's private view, so nothing that serves
people may import it (owner decision 2026-11-23: the vault is Anik's private repository; no contributor-facing
surface shows a private-use row). Mirrors tests/test_oracle_predictions_read_guard.py's rule for served code.
"""

from __future__ import annotations

import ast
import pathlib

REPO = pathlib.Path(__file__).resolve().parent.parent
SERVING = ("api", "astrogrid_api", "pwa", "astrogrid_web", "intelligence", "orchestration", "mcp_server.py", "mcp_server")
# Modules that may import the layout: itself, its command, its tests.
SANCTIONED = {"analysis/daily_layout.py", "scripts/daily_layout.py"}


def _imports_layout(path: pathlib.Path) -> bool:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (SyntaxError, UnicodeDecodeError):
        return False
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            names = {a.name for a in node.names}
            if node.module == "analysis.daily_layout" or (node.module == "analysis" and "daily_layout" in names):
                return True
            if node.module == "scripts.daily_layout" or (node.module == "scripts" and "daily_layout" in names):
                return True
        elif isinstance(node, ast.Import) and any(a.name in ("analysis.daily_layout", "scripts.daily_layout")
                                                  for a in node.names):
            return True
    return False


def test_no_serving_module_imports_the_daily_layout():
    offenders = []
    for top in SERVING:
        base = REPO / top
        files = [base] if base.is_file() else list(base.rglob("*.py")) if base.is_dir() else []
        offenders += [str(f.relative_to(REPO)) for f in files if _imports_layout(f)]
    assert not offenders, f"a served module imports the owner-only daily layout: {offenders}"


def test_only_the_command_and_its_tests_import_the_layout():
    found = set()
    for path in REPO.rglob("*.py"):
        rel = path.relative_to(REPO)
        if {"node_modules", ".git", "__pycache__"} & set(rel.parts) or rel.parts[0] == "tests":
            continue
        if _imports_layout(path):
            found.add(rel.as_posix())
    assert found <= SANCTIONED, found - SANCTIONED
