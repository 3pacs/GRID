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
          clean     exit 0, a well-typed report, every pin audited, no advisory
          findings  exit 1, a well-typed report, every pin audited, at least
                    one advisory, each with a non-empty string id
          error     anything else: an exit other than 0 or 1 (a timeout's 124,
                    a signal, an unset value); a report that is missing,
                    unparseable or ill-typed; a pin missing, skipped or audited
                    at another version; or an exit code that disagrees with the
                    report. GRID could not scan; this is never an advisory.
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


# pip-audit's exit states (2.10.1): 0 = ran, no advisory; 1 = ran, >=1 advisory.
# Anything else (a timeout's 124, a signal, a crash, an unset value) is not a
# completed scan, whatever a leftover report file says.
EXIT_CLEAN, EXIT_FINDINGS = 0, 1


class _Malformed(ValueError):
    """The pip-audit report is not the shape ``-f json`` writes."""


def _str_list(value: object, what: str) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(v, str) and v.strip() for v in value):
        raise _Malformed(f"{what} is not a list of non-empty strings")
    return value


def _parse_report(text: str) -> dict[str, dict]:
    """``{canonical name: dependency}`` from a well-typed pip-audit JSON report."""
    report = json.loads(text)
    if not isinstance(report, dict) or not isinstance(report.get("dependencies"), list):
        raise _Malformed("top level is not an object with a `dependencies` list")
    audited: dict[str, dict] = {}
    for dep in report["dependencies"]:
        if not isinstance(dep, dict) or not isinstance(dep.get("name"), str) or not dep["name"].strip():
            raise _Malformed("a dependency entry has no name")
        name = canonicalize_name(dep["name"])
        if name in audited:
            raise _Malformed(f"`{name}` appears twice")
        if "skip_reason" not in dep:
            if not isinstance(dep.get("version"), str) or not isinstance(dep.get("vulns"), list):
                raise _Malformed(f"`{name}` has no string `version` and `vulns` list")
            for vuln in dep["vulns"]:
                if not isinstance(vuln, dict):
                    raise _Malformed(f"`{name}` has an advisory that is not an object")
                if not isinstance(vuln.get("id"), str) or not vuln["id"].strip():
                    raise _Malformed(f"`{name}` has an advisory with no id")
                _str_list(vuln.get("fix_versions"), f"`{name}` {vuln['id']} fix_versions")
                _str_list(vuln.get("aliases"), f"`{name}` {vuln['id']} aliases")
        audited[name] = dep
    return audited


def classify_report(pins_txt: Path, report_json: Path, exit_code: int) -> tuple[str, str]:
    """``(outcome, markdown)`` for one pip-audit run; see the module docstring. Never raises."""
    try:
        return _classify(pins_txt, report_json, exit_code)
    except Exception as exc:  # noqa: BLE001 -- any surprise is "could not scan", never an advisory
        return ERROR, f"Could not scan: the classifier failed ({type(exc).__name__}). It is not an advisory."


def _classify(pins_txt: Path, report_json: Path, exit_code: int) -> tuple[str, str]:
    try:
        expected: dict[str, str] = {}
        for line in pins_txt.read_text().splitlines():
            if not line.strip():
                continue
            name, sep, version = line.strip().partition("==")
            if not sep or not name.strip() or not version.strip():
                return ERROR, f"Could not scan: malformed pin line `{line.strip()}`."
            expected[canonicalize_name(name.strip())] = version.strip()
    except OSError as exc:
        return ERROR, f"Could not scan: the pin list is unreadable ({type(exc).__name__})."
    if not expected:
        return ERROR, "Could not scan: the pin list is empty."
    if exit_code not in (EXIT_CLEAN, EXIT_FINDINGS):
        return ERROR, (
            f"Could not scan: pip-audit exited {exit_code}, which is not a completed scan "
            "(0 = no advisory, 1 = advisory). It is not an advisory."
        )
    try:
        audited = _parse_report(report_json.read_text())
    except (OSError, ValueError) as exc:  # _Malformed and JSONDecodeError are ValueErrors
        detail = str(exc) if isinstance(exc, _Malformed) else type(exc).__name__
        return ERROR, (
            f"Could not scan: no usable pip-audit report ({detail}; pip-audit exit {exit_code}). "
            "This usually means the vulnerability service or the tool install failed. It is not an advisory."
        )

    problems: list[str] = []
    rows: list[str] = []
    for name, version in sorted(expected.items()):
        dep = audited.get(name)
        if dep is None:
            problems.append(f"`{name}=={version}` is missing from the report")
            continue
        if "skip_reason" in dep:
            problems.append(f"`{name}=={version}` was skipped: {dep['skip_reason']}")
            continue
        if dep["version"] != version:
            problems.append(f"`{name}` was audited at {dep['version']}, not the lock pin {version}")
            continue
        for vuln in dep["vulns"]:
            fixes = ", ".join(_str_list(vuln.get("fix_versions"), "fix_versions")) or "none published"
            aliases = ", ".join(_str_list(vuln.get("aliases"), "aliases"))
            rows.append(f"| {name} | {version} | {vuln['id']} | {aliases} | {fixes} |")
    if problems:
        return ERROR, "Could not scan every pin:\n" + "\n".join(f"- {p}" for p in problems)
    if rows and exit_code == EXIT_FINDINGS:
        header = "| package | lock pin | advisory | aliases | fixed in |\n|---|---|---|---|---|\n"
        return FINDINGS, f"{len(rows)} known advisory(ies) (OSV):\n\n" + header + "\n".join(rows)
    if not rows and exit_code == EXIT_CLEAN:
        return CLEAN, f"No known advisory (OSV) for {len(expected)} pin(s): " + ", ".join(
            f"`{n}=={v}`" for n, v in sorted(expected.items())
        )
    return ERROR, (
        f"Could not scan: pip-audit exited {exit_code} but the report lists {len(rows)} advisory(ies); "
        "the two disagree. It is not an advisory."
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
