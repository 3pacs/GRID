"""The forward-D1 qualified-versions record (GRID #1129; ``ingestion/d1_forward/qualified_versions.py``).

The first test is the guard: every file the record names must have its recorded sha256 in this tree, so qualified
code cannot change without a new record (and a new qualification). The rest test the record's checks, the
``--qualified`` list, the ``decide`` run audit and the session tally. No database, network or D1 data.
"""

from __future__ import annotations

import json
import shutil
from datetime import date
from pathlib import Path

import pytest

from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import edgar_collector_v2 as C2
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR
from ingestion.d1_forward import venue_history as VH
from ingestion.d1_forward import venue_history_v3 as V3
from ingestion.d1_forward import venue_history_v4 as V4

SESSION = date(2026, 12, 9)


@pytest.fixture(scope="module")
def record() -> dict:
    return QV.load()


def test_every_recorded_file_has_its_recorded_hash_in_this_tree(record: dict) -> None:
    bad = QV.mismatches(record)
    assert bad == [], (
        "qualified code differs from docs/research/d1-qualified-versions.json. A changed file needs a new version "
        "and a fresh §10.7 qualification before its entry changes: " + json.dumps(bad, indent=1))


def test_the_record_names_each_version_the_code_declares_with_its_own_code_list(record: dict) -> None:
    by = {e["version"]: e for e in record["entries"]}
    assert set(by) == {EC.PRODUCER_VERSION, C2.PRODUCER_VERSION, PC.PRODUCER_VERSION, UR.PRODUCER_VERSION,
                       VH.PRODUCER_VERSION, V3.PRODUCER_VERSION, V4.PRODUCER_VERSION, QV.READER}
    assert "d1-venue-history-v1" not in by  # NOT_QUALIFIED (7726413302)
    for mod in (EC, C2, PC, UR, VH, V3, V4):
        e = by[mod.PRODUCER_VERSION]
        assert (e["kind"], e["producer"]) == (QV.PRODUCER, mod.PRODUCER)
        assert set(e["named_files"]) == set(mod.CODE)  # a file added to CODE is a new version
        assert not set(e["named_files"]) & set(e["unnamed_deciding_files"])
    assert set(by[QV.READER]["named_files"]) == {"ingestion/d1_forward/reader.py", "analysis/d1_visibility.py"}
    assert RD.__file__.endswith("ingestion/d1_forward/reader.py")


def test_the_unnamed_deciding_files_are_the_ones_both_verdicts_name(record: dict) -> None:
    by = {e["version"]: e for e in record["entries"]}
    cal = {"ingestion/market_calendar.py", "analysis/d1_ranking.py"}
    for v in (EC.PRODUCER_VERSION, PC.PRODUCER_VERSION):
        assert set(by[v]["unnamed_deciding_files"]) == {"analysis/d1_selection.py", *cal}
        assert by[v]["reviewed_commit"].startswith("906ce4d1") and by[v]["verdict_url"].endswith("7722365001")
    assert set(by[UR.PRODUCER_VERSION]["unnamed_deciding_files"]) == cal
    for v in (UR.PRODUCER_VERSION, QV.READER):
        assert by[v]["reviewed_commit"].startswith("c614ec95") and by[v]["verdict_url"].endswith("7723061145")
    vh = by[VH.PRODUCER_VERSION]  # 7727667047: no unnamed deciding file
    assert vh["unnamed_deciding_files"] == {} and vh["reviewed_commit"].startswith("9093ed4f")
    assert vh["verdict_url"].endswith("7727667047")
    v3 = by[V3.PRODUCER_VERSION]  # 7826188307: no unnamed deciding file; v2's 11 files at v2's recorded hashes
    assert v3["unnamed_deciding_files"] == {} and v3["reviewed_commit"].startswith("1e3bb0e5")
    assert v3["verdict_url"].endswith("7826188307")
    assert {k: v for k, v in v3["named_files"].items() if k in vh["named_files"]} == vh["named_files"]
    v4 = by[V4.PRODUCER_VERSION]  # #1131 7852064045: no unnamed deciding file; v3's 12 files at v3's recorded hashes
    assert v4["unnamed_deciding_files"] == {} and v4["reviewed_commit"].startswith("73628dee")
    assert v4["verdict_url"].endswith("7852064045")
    assert {k: v for k, v in v4["named_files"].items() if k in v3["named_files"]} == v3["named_files"]
    c1, c2 = by[EC.PRODUCER_VERSION], by[C2.PRODUCER_VERSION]  # #1130 7855676323: v1's six files and v1's three
    assert c2["unnamed_deciding_files"] == c1["unnamed_deciding_files"] and c2["reviewed_commit"].startswith("bea5b710")
    assert c2["verdict_url"].endswith("7855676323")
    assert {k: v for k, v in c2["named_files"].items() if k in c1["named_files"]} == c1["named_files"]
    assert all(e["verdict"] == "QUALIFIED_WITH_NOTES" for e in record["entries"])


def test_the_qualified_list_is_the_seven_producer_versions(record: dict) -> None:
    assert QV.producer_versions(record) == sorted([EC.PRODUCER_VERSION, C2.PRODUCER_VERSION, PC.PRODUCER_VERSION,
                                                   UR.PRODUCER_VERSION, VH.PRODUCER_VERSION, V3.PRODUCER_VERSION,
                                                   V4.PRODUCER_VERSION])


def _tree(tmp_path: Path, record: dict) -> Path:
    for e in record["entries"]:
        for rel in QV.files_of(e):
            dst = tmp_path / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(QV.ROOT / rel, dst)
    return tmp_path


@pytest.mark.parametrize("rel", ["ingestion/market_calendar.py", "ingestion/d1_forward/reader.py",
                                 "analysis/d1_selection.py"])
def test_a_changed_file_refuses_the_whole_list(tmp_path: Path, record: dict, rel: str) -> None:
    root = _tree(tmp_path, record)
    assert QV.producer_versions(record, root)
    with (root / rel).open("a") as fh:
        fh.write("\n# an emergency closure\n")
    with pytest.raises(QV.QualificationError, match=rel):
        QV.producer_versions(record, root)
    assert {b["path"] for b in QV.mismatches(record, root)} == {rel}


def test_a_missing_file_refuses(tmp_path: Path, record: dict) -> None:
    root = _tree(tmp_path, record)
    (root / "analysis/d1_ranking.py").unlink()
    bad = QV.mismatches(record, root)
    assert bad and all(b["on_disk"] is None for b in bad)


def _write(tmp_path: Path, rec: dict) -> Path:
    p = tmp_path / "record.json"
    p.write_text(json.dumps(rec), encoding="utf-8")
    return p


@pytest.mark.parametrize("break_it", ["schema", "duplicate", "no_reader", "no_files", "no_url", "kind"])
def test_a_malformed_record_is_refused(tmp_path: Path, record: dict, break_it: str) -> None:
    rec = json.loads(json.dumps(record))
    if break_it == "schema":
        rec["schema"] = "other/1"
    elif break_it == "duplicate":
        rec["entries"].append(rec["entries"][0])
    elif break_it == "no_reader":
        rec["entries"] = [e for e in rec["entries"] if e["kind"] != QV.READER]
    elif break_it == "no_files":
        rec["entries"][0]["named_files"] = {}
    elif break_it == "no_url":
        del rec["entries"][0]["verdict_url"]
    else:
        rec["entries"][0]["kind"] = "collector"
    with pytest.raises(QV.QualificationError):
        QV.load(_write(tmp_path, rec))


def _start(record: dict, **over) -> dict:
    e = QV.entry(record, UR.PRODUCER_VERSION)
    base = {"kind": "run_start", "mode": "decide", "producer_version": UR.PRODUCER_VERSION,
            "qualified": QV.producer_versions(record),
            "code": {"files_sha256": dict(e["named_files"]), "revision": "c" * 40, "dirty": False}}
    base.update(over)
    return base


def test_a_clean_decide_run_on_the_recorded_code_is_trusted(record: dict) -> None:
    assert QV.check_decide_run(record, _start(record)) == []


@pytest.mark.parametrize(("over", "why"), [
    ({"dirty": True}, "dirty is True"),
    ({"dirty": None}, "dirty is None"),
    ({"revision": None}, "no revision"),
    ({"files_sha256": {"ingestion/d1_forward/universe_run.py": "0" * 64}}, "files_sha256 differs"),
])
def test_a_decide_run_off_the_recorded_code_is_not_trusted(record: dict, over: dict, why: str) -> None:
    start = _start(record)
    start["code"].update(over)
    assert any(why in w for w in QV.check_decide_run(record, start))


def test_a_decide_run_trusting_an_unrecorded_version_is_not_trusted(record: dict) -> None:
    got = QV.check_decide_run(record, _start(record, qualified=[*QV.producer_versions(record), "d1-rogue-v9"]))
    assert got == ["qualified names versions outside the record: ['d1-rogue-v9']"]
    assert QV.check_decide_run(record, _start(record, qualified=[])) == ["no qualified versions"]
    assert QV.check_decide_run(record, _start(record, producer_version="d1-universe-run-v1")) == [
        "'d1-universe-run-v1' is not in the record"]
    assert QV.check_decide_run(record, _start(record, mode="snapshot")) == ["not a decide run_start"]


def _decision(acc: str, cls: str, kind: str | None) -> dict:
    return {"accession": acc, "family": "earnings", "class": cls, "status": "S", "exclusion_kind": kind,
            "reason": "", "perma": None, "linked_ciks": [], "sector": None, "median_dollar_volume": None,
            "day0": SESSION.isoformat()}


def _decide_run(root: Path, run_id: str, *, unreadable: list[str], decisions: list[dict], status: str = "OK") -> None:
    with ST.RunLog(root, UR.PRODUCER, UR.PRODUCER_VERSION, run_id) as log:
        log.write("run_start", mode="decide", session=SESSION.isoformat(), qualified=["x"], code={})
        for a in unreadable:
            log.write("failure", stage=UR.UNREADABLE, accession=a, error="ValueError", reason="r")
        for d in decisions:
            log.write("decision", **d)
        log.write("run_end", mode="decide", session=SESSION.isoformat(), status=status)


def test_the_tally_counts_unreadable_lines_as_events_and_input_exclusions(tmp_path: Path) -> None:
    _decide_run(tmp_path, "failed", unreadable=["0000000009-26-000009"], decisions=[], status="FAILED")
    _decide_run(tmp_path, "log", unreadable=["0000000003-26-000003", "0000000003-26-000003", "0000000001-26-000001"],
                decisions=[_decision("0000000001-26-000001", "READ", None),
                           _decision("0000000002-26-000002", "EXCLUDED", "late")])
    _decide_run(tmp_path, "rerun", unreadable=["0000000004-26-000004"], decisions=[])
    got = QV.session_tally(tmp_path, SESSION)
    assert got["run_id"] == "log"  # the decision log only: not the failed run, not the rerun
    assert got["unreadable_accessions"] == ["0000000003-26-000003"]  # by accession; a decided one counts once
    assert got["events"] == 3
    assert got["by_class"] == {"EXCLUDED": 2, "READ": 1}
    assert got["input_exclusions"] == {"late": 1, "unreadable": 1}


def test_a_session_without_a_decision_log_tallies_nothing(tmp_path: Path) -> None:
    assert QV.session_tally(tmp_path, SESSION)["run_id"] is None


def test_the_versions_command_prints_the_list_or_refuses_printing_nothing(tmp_path: Path, record: dict,
                                                                         capsys) -> None:
    assert QV.main(["versions"]) == 0
    assert capsys.readouterr().out.strip() == ",".join(QV.producer_versions(record))
    rec = json.loads(json.dumps(record))
    rec["entries"][0]["named_files"][next(iter(rec["entries"][0]["named_files"]))] = "0" * 64
    assert QV.main(["versions"], record_path=_write(tmp_path, rec)) == 1
    out = capsys.readouterr()
    assert out.out == "" and "refused" in out.err  # so --qualified "$(...)" is empty and decide refuses


def test_the_check_command_reports_each_entry(capsys) -> None:
    assert QV.main(["check"]) == 0
    got = json.loads(capsys.readouterr().out)
    assert got["mismatches"] == [] and all(got["stands"].values())


def test_the_audit_and_tally_commands_read_the_session_run(tmp_path: Path, record: dict, capsys) -> None:
    assert QV.main(["audit-run", "--session", SESSION.isoformat()], root=tmp_path) == 1
    assert json.loads(capsys.readouterr().out)["why"] == ["no decision log"]
    start = _start(record)
    with ST.RunLog(tmp_path, UR.PRODUCER, UR.PRODUCER_VERSION, "log") as log:
        log.write("run_start", **{k: v for k, v in start.items() if k not in ("kind", "producer_version")},
                  session=SESSION.isoformat())
        log.write("run_end", mode="decide", session=SESSION.isoformat(), status="OK")
    assert QV.main(["audit-run", "--session", SESSION.isoformat()], root=tmp_path) == 0
    assert json.loads(capsys.readouterr().out) == {"run_id": "log", "session": SESSION.isoformat(),
                                                   "trusted": True, "why": []}
    assert QV.main(["tally", "--session", SESSION.isoformat()], root=tmp_path) == 0
    assert json.loads(capsys.readouterr().out)["events"] == 0
