"""scripts/ignored_dependency_pins.py: every Dependabot-ignored pip package stays audited."""
from __future__ import annotations

import importlib.util
import json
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


# --- classify_report: an advisory is only ever reported from a parsed, complete report ---

PINS = "akshare==1.20.24\nwebsockets==16.1.1\n"


def _classify(tmp_path: Path, report: object | None, exit_code: int, pins: str = PINS) -> tuple[str, str]:
    pins_txt = tmp_path / "pins.txt"
    pins_txt.write_text(pins)
    report_json = tmp_path / "audit.json"
    if isinstance(report, str):
        report_json.write_text(report)
    elif report is not None:
        report_json.write_text(json.dumps(report))
    return pins_mod.classify_report(pins_txt, report_json, exit_code)


def _dep(name: str, version: str, vulns: list[dict] | None = None) -> dict:
    return {"name": name, "version": version, "vulns": vulns or []}


VULN = {"id": "CVE-2099-1", "fix_versions": ["16.2"], "aliases": ["GHSA-xxxx"], "description": "d"}


def test_clean_report(tmp_path: Path) -> None:
    report = {"dependencies": [_dep("akshare", "1.20.24"), _dep("websockets", "16.1.1")], "fixes": []}
    outcome, md = _classify(tmp_path, report, 0)
    assert outcome == pins_mod.CLEAN
    assert "websockets==16.1.1" in md


def test_findings_need_a_parsed_complete_report(tmp_path: Path) -> None:
    report = {"dependencies": [_dep("akshare", "1.20.24"), _dep("websockets", "16.1.1", [VULN])], "fixes": []}
    outcome, md = _classify(tmp_path, report, 1)
    assert outcome == pins_mod.FINDINGS
    assert "CVE-2099-1" in md and "16.2" in md and "GHSA-xxxx" in md


@pytest.mark.parametrize("report", [None, "", "{not json", '{"fixes": []}', "[]"])
def test_missing_or_unparseable_report_is_an_error_not_an_advisory(tmp_path: Path, report: object) -> None:
    outcome, md = _classify(tmp_path, report, 1)
    assert outcome == pins_mod.ERROR
    assert "not an advisory" in md


def test_a_pin_missing_from_the_report_is_an_error(tmp_path: Path) -> None:
    report = {"dependencies": [_dep("websockets", "16.1.1", [VULN])], "fixes": []}
    outcome, md = _classify(tmp_path, report, 1)
    assert outcome == pins_mod.ERROR
    assert "akshare==1.20.24" in md


def test_a_skipped_pin_is_an_error(tmp_path: Path) -> None:
    report = {"dependencies": [_dep("akshare", "1.20.24"), {"name": "websockets", "skip_reason": "x"}]}
    assert _classify(tmp_path, report, 0)[0] == pins_mod.ERROR


def test_a_pin_audited_at_another_version_is_an_error(tmp_path: Path) -> None:
    report = {"dependencies": [_dep("akshare", "1.20.24"), _dep("websockets", "17.0")]}
    assert _classify(tmp_path, report, 0)[0] == pins_mod.ERROR


def test_nonzero_exit_without_findings_is_an_error(tmp_path: Path) -> None:
    report = {"dependencies": [_dep("akshare", "1.20.24"), _dep("websockets", "16.1.1")]}
    assert _classify(tmp_path, report, 1)[0] == pins_mod.ERROR


def test_empty_or_missing_pin_list_is_an_error(tmp_path: Path) -> None:
    assert _classify(tmp_path, {"dependencies": []}, 0, pins="")[0] == pins_mod.ERROR
    outcome, _ = pins_mod.classify_report(tmp_path / "absent.txt", tmp_path / "absent.json", 0)
    assert outcome == pins_mod.ERROR


def test_cli_classify_always_exits_zero_and_prints_one_outcome(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (tmp_path / "pins.txt").write_text(PINS)
    md = tmp_path / "summary.md"
    rc = pins_mod.main(["x", "classify", str(tmp_path / "pins.txt"), str(tmp_path / "none.json"), "1", str(md)])
    assert rc == 0
    assert capsys.readouterr().out.strip() == pins_mod.ERROR
    assert md.read_text().startswith("Could not scan")
