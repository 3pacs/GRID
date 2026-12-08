"""scripts/ignored_dependency_pins.py: every Dependabot-ignored pip package stays audited."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "ignored_dependency_pins", ROOT / "scripts" / "ignored_dependency_pins.py"
)
pins_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pins_mod)


def test_real_config_ignores_are_all_pinned_in_the_production_lock() -> None:
    names = pins_mod.ignored_pip_packages()
    assert names, "expected the pip / entry in .github/dependabot.yml to carry ignore rules"
    lines = pins_mod.ignored_pins()
    assert [line.split("==", 1)[0] for line in lines] == names
    assert all(line.split("==", 1)[1] for line in lines)


def _write(tmp_path: Path, dependabot: str, lock: str) -> tuple[Path, Path]:
    yml = tmp_path / "dependabot.yml"
    yml.write_text(dependabot)
    lockfile = tmp_path / "constraints.txt"
    lockfile.write_text(lock)
    return yml, lockfile


CONFIG = """
version: 2
updates:
  - package-ecosystem: pip
    directory: /
    ignore:
      - dependency-name: "Web_Sockets"
        versions: [">=17"]
      - dependency-name: "akshare"
        versions: [">=1.18.90"]
  - package-ecosystem: pip
    directory: /other
    ignore:
      - dependency-name: "not-this-one"
  - package-ecosystem: npm
    directory: /pwa
    ignore:
      - dependency-name: "react"
"""


def test_reads_only_the_pip_root_entry_and_canonicalizes(tmp_path: Path) -> None:
    yml, lock = _write(tmp_path, CONFIG, "# lock\nakshare==1.20.24\nweb-sockets==16.1.1 ; python_version >= '3.10'\n")
    assert pins_mod.ignored_pip_packages(yml) == ["akshare", "web-sockets"]
    assert pins_mod.ignored_pins(yml, lock) == ["akshare==1.20.24", "web-sockets==16.1.1"]


def test_an_ignored_package_missing_from_the_lock_fails_closed(tmp_path: Path) -> None:
    yml, lock = _write(tmp_path, CONFIG, "akshare==1.20.24\n")
    with pytest.raises(ValueError, match="web-sockets"):
        pins_mod.ignored_pins(yml, lock)


def test_no_ignore_rules_gives_an_empty_list(tmp_path: Path) -> None:
    yml, lock = _write(tmp_path, "version: 2\nupdates:\n  - package-ecosystem: pip\n    directory: /\n", "x==1\n")
    assert pins_mod.ignored_pins(yml, lock) == []
