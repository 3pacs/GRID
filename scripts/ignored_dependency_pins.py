#!/usr/bin/env python3
"""Write the production lock pins of every pip package Dependabot ignores.

``.github/dependabot.yml`` ignores some version ranges for the pip entry at
``/`` (requirements.txt floors must stay installable on Python 3.10.12). Ignore
rules may also filter Dependabot security updates. Neither requirements.txt
(``>=`` floors) nor ``deploy/python314/constraints-3.14.txt`` (the lock
production installs; not in GitHub's dependency graph) raises an advisory.
The pip-audit gate in ``.github/workflows/lock-advisories.yml`` checks the pins
this script writes. A known advisory against one of them turns that workflow
red. The fix is a lock bump in constraints-3.14.txt.

Usage:
    python scripts/ignored_dependency_pins.py OUT.txt

Exits 1 if an ignored package has no ``==`` pin in the lock, because the audit
would silently skip it.
"""
from __future__ import annotations

import sys
from pathlib import Path

import yaml
from packaging.utils import canonicalize_name

ROOT = Path(__file__).resolve().parents[1]
DEPENDABOT = ROOT / ".github" / "dependabot.yml"
LOCK = ROOT / "deploy" / "python314" / "constraints-3.14.txt"


def ignored_pip_packages(dependabot_yml: Path = DEPENDABOT) -> list[str]:
    """Canonical names of every ``ignore`` entry in the pip ``/`` update block."""
    config = yaml.safe_load(dependabot_yml.read_text()) or {}
    names: list[str] = []
    for entry in config.get("updates", []):
        if entry.get("package-ecosystem") != "pip" or entry.get("directory") != "/":
            continue
        for rule in entry.get("ignore", []) or []:
            names.append(canonicalize_name(rule["dependency-name"]))
    return sorted(set(names))


def lock_pins(lock: Path = LOCK) -> dict[str, str]:
    """``{canonical name: version}`` for every ``name==version`` line of ``lock``."""
    pins: dict[str, str] = {}
    for raw in lock.read_text().splitlines():
        line = raw.split("#", 1)[0].strip()
        if "==" not in line or line.startswith("-"):
            continue
        name, _, version = line.partition("==")
        pins[canonicalize_name(name.split("[", 1)[0].strip())] = version.split(";", 1)[0].strip()
    return pins


def ignored_pins(dependabot_yml: Path = DEPENDABOT, lock: Path = LOCK) -> list[str]:
    """``name==version`` lines for the ignored packages; ValueError if one is unpinned."""
    pins = lock_pins(lock)
    names = ignored_pip_packages(dependabot_yml)
    missing = [name for name in names if name not in pins]
    if missing:
        raise ValueError(f"ignored in {dependabot_yml.name} but not pinned in {lock.name}: {missing}")
    return [f"{name}=={pins[name]}" for name in names]


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        lines = ignored_pins()
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    Path(argv[1]).write_text("".join(f"{line}\n" for line in lines))
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
