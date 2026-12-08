#!/usr/bin/env python3
"""Audit the production lock pins of every pip package Dependabot ignores.

``.github/dependabot.yml`` ignores some version ranges for the pip entry at
``/`` (requirements.txt floors must stay installable on Python 3.10.12). Ignore
rules may also filter Dependabot security updates. Neither requirements.txt
(``>=`` floors) nor ``deploy/python314/constraints-3.14.txt`` (the lock
production installs; not in GitHub's dependency graph) raises an advisory.
``.github/workflows/lock-advisories.yml`` uses this script in two steps:

    python scripts/ignored_dependency_pins.py pins OUT.txt
        Write ``name==version`` for each ignored package's lock pin. Exits 1 if
        an ignored package is not pinned, because the audit would skip it.

    python scripts/ignored_dependency_pins.py classify PINS.txt REPORT.json RC SUMMARY.md
        Read pip-audit's JSON report (``-s osv -f json``) and its exit code.
        Print exactly one outcome, write a markdown summary, and exit 0:
          clean     the report parsed, every pin was audited, no advisory
          findings  the report parsed, every pin was audited, >=1 advisory
          error     no usable report: it is missing or unparseable, a pin is
                    missing or skipped, or a nonzero exit came with no advisory.
                    This means GRID could not scan; it is never an advisory.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import yaml
from packaging.utils import canonicalize_name

ROOT = Path(__file__).resolve().parents[1]
DEPENDABOT = ROOT / ".github" / "dependabot.yml"
LOCK = ROOT / "deploy" / "python314" / "constraints-3.14.txt"

CLEAN, FINDINGS, ERROR = "clean", "findings", "error"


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


def classify_report(pins_txt: Path, report_json: Path, exit_code: int) -> tuple[str, str]:
    """``(outcome, markdown)`` for one pip-audit run; see the module docstring."""
    try:
        expected = {
            canonicalize_name(name): version
            for name, _, version in (
                line.strip().partition("==") for line in pins_txt.read_text().splitlines() if line.strip()
            )
        }
    except OSError as exc:
        return ERROR, f"Could not scan: the pin list is unreadable ({type(exc).__name__})."
    if not expected:
        return ERROR, "Could not scan: the pin list is empty."
    try:
        report = json.loads(report_json.read_text())
        deps = report["dependencies"]
        audited = {canonicalize_name(d["name"]): d for d in deps}
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return ERROR, (
            f"Could not scan: no usable pip-audit report ({type(exc).__name__}; pip-audit exit {exit_code}). "
            "This usually means the vulnerability service or the tool install failed. It is not an advisory."
        )

    problems: list[str] = []
    rows: list[str] = []
    for name, version in sorted(expected.items()):
        dep = audited.get(name)
        if dep is None:
            problems.append(f"`{name}=={version}` is missing from the report")
            continue
        if "skip_reason" in dep or "vulns" not in dep:
            problems.append(f"`{name}=={version}` was skipped: {dep.get('skip_reason', 'no vulns field')}")
            continue
        if dep.get("version") != version:
            problems.append(f"`{name}` was audited at {dep.get('version')}, not the lock pin {version}")
            continue
        for vuln in dep["vulns"]:
            fixes = ", ".join(vuln.get("fix_versions") or []) or "none published"
            aliases = ", ".join(vuln.get("aliases") or [])
            rows.append(f"| {name} | {version} | {vuln.get('id')} | {aliases} | {fixes} |")
    if problems:
        return ERROR, "Could not scan every pin:\n" + "\n".join(f"- {p}" for p in problems)
    if rows:
        header = "| package | lock pin | advisory | aliases | fixed in |\n|---|---|---|---|---|\n"
        return FINDINGS, f"{len(rows)} known advisory(ies) (OSV):\n\n" + header + "\n".join(rows)
    if exit_code != 0:
        return ERROR, f"Could not scan: pip-audit exited {exit_code} but reported no advisory."
    return CLEAN, f"No known advisory (OSV) for {len(expected)} pin(s): " + ", ".join(
        f"`{n}=={v}`" for n, v in sorted(expected.items())
    )


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[1] == "pins":
        try:
            lines = ignored_pins()
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        Path(argv[2]).write_text("".join(f"{line}\n" for line in lines))
        print("\n".join(lines))
        return 0
    if len(argv) == 6 and argv[1] == "classify":
        try:
            exit_code = int(argv[4])
        except ValueError:
            exit_code = -1
        outcome, markdown = classify_report(Path(argv[2]), Path(argv[3]), exit_code)
        Path(argv[5]).write_text(markdown + "\n")
        print(outcome)
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
