"""``scripts/td_backfill_universe.py`` is the unit's entry point and now only
delegates to ``scripts/close_backfill_universe.py`` for the universe, then the
gem cohort; ``scripts/td_backfill_gem_tickers.py`` only delegates for the gem
cohort.

The systemd units name these files, so the files stay; the Twelve Data code in
them is gone (owner decisions 2026-11-23: "drop the twelve stuff, get it from
our other sources instead", and 2026-12-06: the subscription is cancelled,
``ingestion/retired_feeds.py``). Local only: no network, no database.
"""

from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENTRY = ROOT / "scripts" / "td_backfill_universe.py"
GEM = ROOT / "scripts" / "td_backfill_gem_tickers.py"


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(a.name.split(".")[0] for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module.split(".")[0])
    return names


def _load_entry(monkeypatch, path: Path = ENTRY):
    """Load the file the way the unit runs it: by path, repo root not on sys.path."""
    monkeypatch.setattr(sys, "path", [p for p in sys.path if Path(p or ".").resolve() != ROOT])
    monkeypatch.delitem(sys.modules, "scripts", raising=False)
    monkeypatch.delitem(sys.modules, "scripts.close_backfill_universe", raising=False)
    spec = importlib.util.spec_from_file_location(f"entry_{path.stem}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)  # type: ignore[union-attr]
    return mod


def _fake(mod, monkeypatch, codes: dict[str, int]) -> list[list[str]]:
    calls: list[list[str]] = []

    def fake_main(argv=None):
        calls.append(list(argv))
        return codes[argv[0]]

    monkeypatch.setattr(mod.close_backfill_universe, "main", fake_main)
    return calls


def test_entry_delegates_the_universe_then_the_gem_cohort(monkeypatch):
    mod = _load_entry(monkeypatch)
    calls = _fake(mod, monkeypatch, {"universe": 0, "gem": 0})
    assert mod.main() == 0
    assert calls == [["universe"], ["gem"]]


def test_a_failed_universe_run_still_runs_the_gem_cohort_and_fails_the_unit(monkeypatch):
    mod = _load_entry(monkeypatch)
    calls = _fake(mod, monkeypatch, {"universe": 1, "gem": 0})
    assert mod.main() == 1 and calls == [["universe"], ["gem"]]
    calls = _fake(mod, monkeypatch, {"universe": 0, "gem": 1})
    assert mod.main() == 1


def test_gem_entry_delegates_to_the_stored_close_backfill_for_the_gem_cohort(monkeypatch):
    mod = _load_entry(monkeypatch, GEM)
    calls = _fake(mod, monkeypatch, {"gem": 7})
    assert mod.main() == 7
    assert calls == [["gem"]]


def test_entries_have_no_twelve_data_or_database_client_code():
    for path in (ENTRY, GEM):
        imported = _imported_modules(path)
        assert not imported & {"requests", "psycopg2", "urllib", "httpx", "time", "os"}, path
        source = path.read_text(encoding="utf-8")
        assert "os.environ" not in source and "api.twelvedata" not in source, path
        assert "TWELVEDATA_API_KEY" not in source.replace("``TWELVEDATA_API_KEY``", ""), path
        assert "source_catalog" not in source.replace("``source_catalog``", ""), path
