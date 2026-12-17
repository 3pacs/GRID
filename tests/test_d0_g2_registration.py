"""G2 registration (GRID#1129): the EDGAR 8-K acceptance input and the typed G2 closure.

These tests read committed files only (no network, no database). They hold the manifest entry
for ``sec.edgar.8k_acceptance`` to its receipts, check that the receipts agree with each other,
and check that the G2 closure verifies while the input stays below ADMITTED.
"""

from __future__ import annotations

import copy
import hashlib
import json
from collections import Counter
from datetime import date, datetime
from pathlib import Path

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M
from ingestion import edgar_acceptance_backfill as B

ROOT = Path(__file__).resolve().parents[1]
REC = ROOT / "docs" / "research" / "d0-receipts"
INPUT_ID = "sec.edgar.8k_acceptance"
RUN_REVISION = "54b98d772b4cc4be89f8b84f4fc0c48b71028b6a"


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


@pytest.fixture(scope="module")
def edges() -> dict:
    return json.loads((REC / "g2_edgar_acceptance_edges.result.json").read_text(encoding="utf-8"))


def _stage(result: dict, key: str) -> dict:
    hits = [s for s in result["stages"] if key in s]
    assert len(hits) == 1
    return hits[0]


def _match(header_et: str, api_utc: str) -> bool:
    return B._header_matches(datetime.fromisoformat(header_et), B._parse_accept(api_utc))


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
                              ("detail_snapshot", "detail_receipt_sha256"),
                              ("edge_query", "edge_query_sha256"), ("edge_snapshot", "edge_receipt_sha256")):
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
    assert sum(rows["by_acceptance_year_et"].values()) == rec["accepted"]
    assert cov["by_contract_window"] == rows["by_contract_window"]
    assert cov["by_family_and_window"] == rows["by_family_and_window"]
    plan = _stage(result, "planned_ciks")
    assert cov["filers"] == plan["planned_ciks"] and plan["planned_accessions"] == rec["planned"]
    first, last = plan["window"]
    assert (cov["start"], cov["end"]) == (f"{first}-01-01", f"{last}-12-31")
    assert "by filing date" in cov["end_basis"]  # #1617 review N3: the plan's end is by filing date


def test_verify_sample_found_no_mismatch(verify: dict, result: dict) -> None:
    assert verify["achieved_sample"] == verify["requested_sample"] == verify["sampled"] == len(verify["results"]) == 200
    assert len({r["accession"] for r in verify["results"]}) == 200
    assert verify["mismatches"] == 0 and all(r["match"] is True for r in verify["results"])
    for r in verify["results"]:  # the flag is recomputed from the two clocks, not trusted
        assert _match(r["header_et"], r["api_utc"]) is True
    assert _stage(result, "mismatches") == {"mismatches": verify["mismatches"], "sampled": verify["sampled"]}


def test_every_missing_accession_was_checked_and_none_survives(result: dict, missing: dict) -> None:
    assert missing["missing_jsonl_sha256"] == result["files"]["missing.jsonl"]["sha256"]
    assert missing["missing"] == len(missing["results"]) == result["reconciliation"]["missing"]
    for r in missing["results"]:
        kinds = {(c["cik"], c["kind"]) for c in r["checks"]}
        want = {(str(int(c)), k) for c in r["plan"]["ciks"] for k in ("header", "submission", "index")}
        assert kinds == want
        assert all(c["status"] == "not_found" for c in r["checks"])
        assert r["resolution"] == "not_found_under_listed_filers"
    recount = Counter(f"{c['kind']}/{c['status']}" for r in missing["results"] for c in r["checks"])
    assert missing["statuses"] == dict(sorted(recount.items()))
    assert missing["resolutions"] == dict(Counter(r["resolution"] for r in missing["results"]))


def test_receipts_name_the_job_at_its_revision(result: dict, entry: dict) -> None:
    assert result["code_revision"] == RUN_REVISION
    assert {"run.sh", "run.log", "code_revision.txt"} <= set(result["files"])
    assert result["module"]["sha256"] in entry["receipts"]["source_version"]
    run = (REC / "g2_edgar_acceptance_run.sh").read_text(encoding="utf-8")
    assert "for stage in plan fetch extract verify" in run
    assert "-m ingestion.edgar_acceptance_backfill" in run
    assert 'rev-parse HEAD > "$OUT/code_revision.txt"' in run  # #1617 review N6: the job records its revision
    assert 'exec >> "$OUT/run.log" 2>&1' in run  # and its log


def test_d1_status_names_the_unqualified_clock_not_g2(manifest: dict) -> None:
    """#1617 review N1: with G2 closed, the EDGAR leg's remaining blocker is named in the status."""
    status = {h["id"]: h.get("status") for h in manifest["hypotheses"]}
    assert status["D1-F1"] == status["D1-F2"]
    blocked = status["D1-F1"].split(";")[0]
    assert blocked.startswith("BLOCKED:")
    assert "G2" not in [g.strip() for g in blocked.removeprefix("BLOCKED:").split(",")]
    assert "sec.edgar.8k_acceptance" in status["D1-F1"] and "clock 4 (durable visibility) unqualified" in status["D1-F1"]


def test_the_closure_keeps_its_not_claims(manifest: dict) -> None:
    gap = next(g for g in manifest["gaps"] if g["id"] == "G2")
    body = json.loads((ROOT / gap["closure"]["evidence"]["path"]).read_text(encoding="utf-8"))
    does_not = " | ".join(body["does_not"])
    for needle in ("qualify clock 4", "close G3", "read any price", "superseded 2026-12-09",
                   "listed filers", "accepted on 2025-12-31"):
        assert needle in does_not, needle
    assert "no surviving public filing" not in body["closes"]  # #1617 review N4: scoped to the listed filers


def test_a_recorded_closure_is_checked_even_when_nothing_is_admitted(manifest: dict) -> None:
    """#1617 review N7: a closure dated in the future fails the manifest check now, not at first admission."""
    m = copy.deepcopy(manifest)
    gap = next(g for g in m["gaps"] if g["id"] == "G2")
    gap["closure"]["closed_at"] = "2999-01-01"
    errs = M.validate(m, repo_root=ROOT)
    assert any(e.startswith("recorded closure of G2:") and "in the future" in e for e in errs)
    gap["closure"]["evidence"]["sha256"] = "0" * 64
    assert any(e.startswith("recorded closure of G2:") for e in M.validate(m, repo_root=ROOT))


def test_every_odd_date_row_was_reread_from_its_header(edges: dict, result: dict) -> None:
    """#1617 review N2: rows filed before their acceptance day, or accepted outside both windows."""
    odd = edges["odd_date_rows"]
    assert odd["rows_sha256"] == result["reconciliation"]["rows_sha256"]
    assert odd["reasons"]["filing_date_before_acceptance_day"] == result["rows"]["filing_date_before_acceptance_day_et"]
    assert odd["reasons"]["acceptance_day_outside_windows"] == result["rows"]["by_contract_window"]["outside"]
    assert odd["selected"] == len(odd["results"]) == len({r["accession"] for r in odd["results"]})
    assert odd["matched"] + odd["mismatched_or_unreadable"] == odd["selected"]
    for r in odd["results"]:
        if "error" not in r:  # the flag is recomputed from the two clocks, not trusted
            assert _match(r["header_et"], r["api_utc"]) is r["match"]
        assert r["filing_date"] < r["api_day_et"] or "acceptance_day_outside_windows" in r["why"]
    assert odd["matched"] == sum(1 for r in odd["results"] if r["match"] is True)


def test_the_end_of_window_shortfall_is_measured(edges: dict) -> None:
    """#1617 review N3: 8-Ks accepted by 2025-12-31 but filed 2026-01-02 are counted, not added."""
    end = edges["end_of_holdout_window"]
    early = end["accepted_by_2025_12_31"]
    assert end["accepted_on_or_before_2025_12_31_et"] == len(early)
    assert end["headers_read"] + end["headers_unreadable"] == end["daily_index"]["accessions_8k"]
    assert all(r["filing_date"] == "2026-01-02" and r["header_et"][:10] <= "2025-12-31" for r in early)
    assert end["by_family"] == dict(sorted(Counter(r["family"] for r in early).items()))
    assert end["by_acceptance_day_et"] == dict(sorted(Counter(r["header_et"][:10] for r in early).items()))


def test_the_edge_receipt_says_what_the_manifest_and_closure_say(edges: dict, entry: dict, manifest: dict) -> None:
    """#1619 review note 1: the headline claims (every odd-date row matches; 2 end-of-window rows, neither
    in a D1 family) are held to the receipt's own rows, so a receipt that says otherwise cannot be re-pinned
    under the same words."""
    odd, end = edges["odd_date_rows"], edges["end_of_holdout_window"]
    assert odd["mismatched_or_unreadable"] == 0 and odd["matched"] == odd["selected"] == len(odd["results"])
    assert all(r["match"] is True and "error" not in r for r in odd["results"])
    assert end["headers_unreadable"] == 0 and end["unreadable"] == []
    early = end["accepted_by_2025_12_31"]
    for r in early:  # the family is recomputed from the items, not trusted
        d1 = "F1" if "2.02" in r["items"] else "F2" if set(r["items"]) & {"1.01", "2.01", "1.02"} else "other"
        assert r["family"] == d1 == "other", r["accession"]
        assert r["form"] == "8-K" and r["header_et"][:10] == "2025-12-31"
    assert end["by_family"] == ({"other": len(early)} if early else {})

    closure = next(g for g in manifest["gaps"] if g["id"] == "G2")["closure"]
    closes = json.loads((ROOT / closure["evidence"]["path"]).read_text(encoding="utf-8"))["closes"]
    said = json.dumps(entry) + " " + closes
    n = odd["selected"]
    assert f"({n} rows, 2026-12-11), 0 mismatches (edge receipt)" in said
    assert f"all {n} rows filed before their acceptance day or accepted outside both windows match" in said
    assert f"all {n} rows filed before their acceptance day or accepted outside both windows re-read" in closes
    assert f"lists {len(early)} such accessions, neither in a D1 family (edge receipt)" in said and len(early) == 2


def test_public_receipts_carry_no_private_location() -> None:
    for p in REC.glob("g2_*"):
        text = p.read_text(encoding="utf-8")
        for needle in ("/home/", "agent-home", "grid_release", "grid_v4", "grid-svr"):
            assert needle not in text, (p.name, needle)
