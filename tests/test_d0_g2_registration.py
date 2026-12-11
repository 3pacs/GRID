"""G2 registration (GRID#1129): the EDGAR 8-K acceptance input and the typed G2 closure.

These tests read committed files only (no network, no database). They hold the manifest entry
for ``sec.edgar.8k_acceptance`` to its receipts, check that the receipts agree with each other,
and check that the G2 closure verifies while the input stays below ADMITTED.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M

ROOT = Path(__file__).resolve().parents[1]
REC = ROOT / "docs" / "research" / "d0-receipts"
INPUT_ID = "sec.edgar.8k_acceptance"


@pytest.fixture(scope="module")
def manifest() -> dict:
    return json.loads((ROOT / M.MANIFEST_PATH).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def entry(manifest: dict) -> dict:
    hits = [i for i in manifest["inputs"] if i["id"] == INPUT_ID]
    assert len(hits) == 1
    return hits[0]


@pytest.fixture(scope="module")
def result() -> dict:
    return json.loads((REC / "g2_edgar_acceptance.result.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def missing() -> dict:
    return json.loads((REC / "g2_edgar_acceptance_missing.result.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def verify() -> dict:
    return json.loads((REC / "g2_edgar_acceptance_verify.result.json").read_text(encoding="utf-8"))


def _sha(rel: str) -> str:
    return hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()


def test_manifest_validates(manifest: dict) -> None:
    assert M.validate(manifest, repo_root=ROOT) == []


def test_input_is_the_frozen_d1_input_and_stays_unreviewed(entry: dict) -> None:
    for hid in ("D1-F1", "D1-F2"):
        assert INPUT_ID in A.FROZEN_SPEC["hypotheses"][hid]["required_inputs"]
    assert entry["track"] == "D1"
    assert entry["admission_status"] == "CANDIDATE_UNREVIEWED"


def test_every_receipt_verifies_and_only_admission_and_clock4_remain(entry: dict) -> None:
    errs = A.input_errors(entry, ROOT)
    assert errs == [f"{INPUT_ID}: required input is not ADMITTED",
                    f"{INPUT_ID}: durable visibility applies but is not qualified"]
    rec = entry["receipts"]
    for path_key, sha_key in (("query", "query_sha256"), ("snapshot", "receipt_sha256"),
                              ("detail_query", "detail_query_sha256"),
                              ("detail_snapshot", "detail_receipt_sha256")):
        assert A.file_receipt_errors({"path": rec[path_key], "sha256": rec[sha_key]}, ROOT, path_key) == []
    assert rec["receipt_script_sha256"] == _sha("docs/research/d0-receipts/g2_edgar_acceptance_receipt.py")
    assert rec["exclusions"] == rec["detail_snapshot"]


def test_g2_closure_verifies(manifest: dict) -> None:
    gap = next(g for g in manifest["gaps"] if g["id"] == "G2")
    day = date(2026, 12, 11)
    sha, errs = A.gap_closure_errors("G2", gap, ROOT, admitted_on=day, today=day)
    assert errs == [] and sha == gap["closure"]["evidence"]["sha256"]
    body = json.loads((ROOT / gap["closure"]["evidence"]["path"]).read_text(encoding="utf-8"))
    for n, rec in enumerate(body["evidence"]):
        assert A.file_receipt_errors(rec, ROOT, f"evidence[{n}]") == []
    assert "G2" in A.FROZEN_SPEC["hypotheses"]["D1-F1"]["blocking_gaps"]  # the frozen spec is untouched


def test_closure_is_not_backdated_before_its_evidence(manifest: dict, missing: dict) -> None:
    gap = next(g for g in manifest["gaps"] if g["id"] == "G2")
    closed = gap["closure"]["closed_at"]
    stamps = [c["requested_at"][:10] for r in missing["results"] for c in r["checks"]]
    assert max(stamps) <= closed


def test_counts_agree_across_receipts(entry: dict, result: dict, verify: dict) -> None:
    rec = result["reconciliation"]
    assert rec["planned"] == rec["accepted"] + rec["conflicted"] + rec["missing"]
    cov = entry["coverage"]
    for key, rkey in (("planned_accessions", "planned"), ("accepted", "accepted"), ("missing", "missing"),
                      ("conflicted", "conflicted"), ("rows_sha256", "rows_sha256")):
        assert cov[key] == rec[rkey]
    files = result["files"]
    assert files["acceptance_8k.jsonl"]["lines"] == rec["accepted"]
    assert files["acceptance_8k.jsonl"]["sha256"] == rec["rows_sha256"] == verify["extracted_rows_sha256"]
    assert files["plan.jsonl"]["lines"] == rec["planned"]
    assert files["missing.jsonl"]["lines"] == rec["missing"]
    assert files["verify.json"]["sha256"] == _sha("docs/research/d0-receipts/g2_edgar_acceptance_verify.result.json")
    rows = result["rows"]
    assert sum(rows["by_contract_window"].values()) == rec["accepted"]
    assert sum(rows["by_family"].values()) == rec["accepted"]
    assert sum(rows["by_form"].values()) == rec["accepted"]
    assert cov["by_contract_window"] == rows["by_contract_window"]
    assert cov["by_family_and_window"] == rows["by_family_and_window"]


def test_verify_sample_found_no_mismatch(verify: dict) -> None:
    assert verify["achieved_sample"] == verify["requested_sample"] == len(verify["results"]) == 200
    assert verify["mismatches"] == 0 and all(r["match"] is True for r in verify["results"])


def test_every_missing_accession_was_checked_and_none_survives(result: dict, missing: dict) -> None:
    assert missing["missing_jsonl_sha256"] == result["files"]["missing.jsonl"]["sha256"]
    assert missing["missing"] == len(missing["results"]) == result["reconciliation"]["missing"]
    for r in missing["results"]:
        kinds = {(c["cik"], c["kind"]) for c in r["checks"]}
        want = {(str(int(c)), k) for c in r["plan"]["ciks"] for k in ("header", "submission", "index")}
        assert kinds == want
        assert all(c["status"] == "not_found" for c in r["checks"])
        assert r["resolution"] == "no_surviving_public_filing"


def test_receipts_name_the_job_at_its_revision(result: dict, entry: dict) -> None:
    assert result["code_revision"].startswith("54b98d77")
    assert result["module"]["sha256"] in entry["receipts"]["source_version"]
    run = (REC / "g2_edgar_acceptance_run.sh").read_text(encoding="utf-8")
    assert "for stage in plan fetch extract verify" in run
    assert "-m ingestion.edgar_acceptance_backfill" in run


def test_d1_status_no_longer_names_g2(manifest: dict) -> None:
    status = {h["id"]: h.get("status") for h in manifest["hypotheses"]}
    assert status["D1-F1"] == status["D1-F2"] == "BLOCKED: G14,G3,G15"


def test_public_receipts_carry_no_private_location() -> None:
    for p in REC.glob("g2_*"):
        text = p.read_text(encoding="utf-8")
        for needle in ("/home/", "agent-home", "grid_release", "grid_v4", "grid-svr"):
            assert needle not in text, (p.name, needle)
