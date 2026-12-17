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


# --- a finding is only confirmed from exit 1 and a well-typed report with advisory ids ---

AK = _dep("akshare", "1.20.24")


def _ws(vulns: object) -> dict:
    return {"name": "websockets", "version": "16.1.1", "vulns": vulns}


@pytest.mark.parametrize(
    "vulns",
    [
        [{"fix_versions": ["16.2"]}],  # advisory with no id
        [{"id": "", "fix_versions": []}],  # empty id
        [{"id": "   "}],  # blank id
        [{"id": 123}],  # non-string id
        [{"id": None}],
        ["CVE-2099-1"],  # advisory not an object
        [None],
        "CVE-2099-1",  # vulns not a list
        {"id": "CVE-2099-1"},
        None,
        [{"id": "CVE-2099-1", "fix_versions": "16.2"}],  # fix_versions not a list
        [{"id": "CVE-2099-1", "fix_versions": [16.2]}],
        [{"id": "CVE-2099-1", "aliases": [None]}],
        [{"id": "CVE-2099-1", "aliases": "GHSA-x"}],
    ],
)
def test_malformed_advisories_are_errors_at_exit_1(tmp_path: Path, vulns: object) -> None:
    report = {"dependencies": [AK, _ws(vulns)]}
    outcome, md = _classify(tmp_path, report, 1)
    assert outcome == pins_mod.ERROR, md
    assert "not an advisory" in md


@pytest.mark.parametrize(
    "report",
    [
        {"dependencies": None},
        {"dependencies": {"websockets": []}},
        {"dependencies": [AK, None]},
        {"dependencies": [AK, {"version": "16.1.1", "vulns": []}]},  # no name
        {"dependencies": [AK, {"name": "", "version": "16.1.1", "vulns": []}]},
        {"dependencies": [AK, {"name": "websockets", "version": 16.1, "vulns": []}]},  # version not str
        {"dependencies": [AK, {"name": "websockets", "vulns": []}]},  # no version
        {"dependencies": [AK, _ws([VULN]), _ws([])]},  # duplicate entry
    ],
)
def test_ill_typed_reports_are_errors(tmp_path: Path, report: dict) -> None:
    for rc in (0, 1):
        assert _classify(tmp_path, report, rc)[0] == pins_mod.ERROR


@pytest.mark.parametrize("exit_code", [124, 137, 143, 2, -1, -15, 255])
def test_interrupted_or_abnormal_exit_is_an_error_even_with_a_finding_shaped_report(
    tmp_path: Path, exit_code: int
) -> None:
    report = {"dependencies": [AK, _ws([VULN])]}
    outcome, md = _classify(tmp_path, report, exit_code)
    assert outcome == pins_mod.ERROR
    assert f"exited {exit_code}" in md and "not an advisory" in md


def test_truncated_report_from_an_interrupted_write_is_an_error(tmp_path: Path) -> None:
    full = json.dumps({"dependencies": [AK, _ws([VULN])], "fixes": []})
    for cut in (1, len(full) // 2, len(full) - 1):
        assert _classify(tmp_path, full[:cut], 1)[0] == pins_mod.ERROR


def test_exit_code_must_agree_with_the_report(tmp_path: Path) -> None:
    finding_shaped = {"dependencies": [AK, _ws([VULN])]}
    clean_shaped = {"dependencies": [AK, _ws([])]}
    assert _classify(tmp_path, finding_shaped, 0)[0] == pins_mod.ERROR
    assert _classify(tmp_path, finding_shaped, 1)[0] == pins_mod.FINDINGS
    assert _classify(tmp_path, clean_shaped, 0)[0] == pins_mod.CLEAN
    assert _classify(tmp_path, clean_shaped, 1)[0] == pins_mod.ERROR


def test_a_finding_without_optional_fields_is_still_a_finding(tmp_path: Path) -> None:
    report = {"dependencies": [AK, _ws([{"id": "PYSEC-2099-7"}])]}
    outcome, md = _classify(tmp_path, report, 1)
    assert outcome == pins_mod.FINDINGS
    assert "PYSEC-2099-7" in md and "none published" in md


@pytest.mark.parametrize("pins", ["websockets\n", "==16.1.1\n", "websockets==\n"])
def test_malformed_pin_lines_are_errors(tmp_path: Path, pins: str) -> None:
    assert _classify(tmp_path, {"dependencies": [_ws([])]}, 0, pins=pins)[0] == pins_mod.ERROR


@pytest.mark.parametrize(
    "payload",
    ["null", "0", '"x"', "[[]]", '{"dependencies": [[]]}', '{"dependencies": [{"name": []}]}',
     '{"dependencies": [{"name": "websockets", "version": "16.1.1", "vulns": [{"id": "X", "fix_versions": {}}]}]}'],
)
def test_classify_never_raises(tmp_path: Path, payload: str) -> None:
    for rc in (0, 1, 124):
        assert _classify(tmp_path, payload, rc)[0] == pins_mod.ERROR
