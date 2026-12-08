"""The G15 closure draft (contract d0-contract-v0 §5.1, §9 G15) against the frozen G15 closure spec.

The draft in ``docs/research/d0-receipts/g15_closure.draft.json`` is the research owner's
proposal. Only the reviewer qualifies it, so it must be refused, and refused only because it is
not qualified. A synthetic copy with the reviewer's fields set (in tmp, never in the repository)
must pass the same check, so the shape is ready for review without any other edit.
"""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
import shutil

from analysis import d0_admission as A

ROOT = Path(__file__).resolve().parents[1]
DRAFT = "docs/research/d0-receipts/g15_closure.draft.json"
DESIGN = "docs/research/d0-g15-price-exception-v0.md"


def _draft() -> dict:
    return json.loads((ROOT / DRAFT).read_text(encoding="utf-8"))


def _write_json(root: Path, rel: str, obj: dict) -> dict:
    data = (json.dumps(obj, indent=1, sort_keys=True) + "\n").encode()
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return {"path": rel, "sha256": hashlib.sha256(data).hexdigest()}


def _qualified_copy(body: dict, closed_at: str = "2026-12-08") -> dict:
    out = copy.deepcopy(body)
    out.update({"state": A.CLOSED, "closed_at": closed_at, "qualified": True, "qualified_by": "reviewer"})
    return out


def test_draft_is_typed_for_g15_and_not_closed() -> None:
    body = _draft()
    assert body["schema"] == A.GAP_CLOSURE_SCHEMA
    assert body["gap"] == "G15"
    assert body["state"] != A.CLOSED
    assert body["qualified"] is False
    assert body["clock_backfill"] is False and body["outcome_read"] is False


def test_draft_refused_only_on_qualified_and_qualified_by() -> None:
    errs = A.g15_exception_errors(_draft(), ROOT, "G15")
    assert len(errs) == 2, errs
    assert any("qualified must be exactly true" in e for e in errs), errs
    assert any("qualified_by must be 'reviewer'" in e for e in errs), errs


def test_draft_retained_evidence_hashes_match_the_committed_files() -> None:
    body = _draft()
    assert body["retained_evidence"], "retained evidence must not be empty"
    for n, rec in enumerate(body["retained_evidence"]):
        assert A.file_receipt_errors(rec, ROOT, f"retained_evidence[{n}]") == []
    paths = {rec["path"] for rec in body["retained_evidence"]}
    assert DESIGN in paths


def test_draft_names_the_clocks_it_does_not_establish() -> None:
    body = _draft()
    joined = " ".join(body["clocks_not_established"]).lower()
    for clock in ("clock 2", "clock 3", "clock 4"):
        assert clock in joined, clock
    claims = " ".join(body["forbidden_claims"]).lower()
    for needle in ("excluded_late_input", "could have acted", "timeliness"):
        assert needle in claims, needle


def test_same_structure_with_reviewer_fields_passes_the_exception_check() -> None:
    assert A.g15_exception_errors(_qualified_copy(_draft()), ROOT, "G15") == []


def test_same_structure_closes_g15_in_a_synthetic_repo(tmp_path: Path) -> None:
    body = _qualified_copy(_draft())
    for rec in body["retained_evidence"]:
        dest = tmp_path / rec["path"]
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / rec["path"], dest)
    evidence = _write_json(tmp_path, "receipts/gaps/G15.closure.json", body)
    closure = {"state": A.CLOSED, "closed_at": body["closed_at"], "evidence": evidence}
    sha, errs = A.gap_closure_errors("G15", {"closure": closure}, tmp_path,
                                     admitted_on=A.parse_date("2026-12-09"),
                                     today=A.parse_date("2026-12-09"))
    assert errs == []
    assert sha == evidence["sha256"]


def test_the_unqualified_draft_does_not_close_g15(tmp_path: Path) -> None:
    body = _draft()
    for rec in body["retained_evidence"]:
        dest = tmp_path / rec["path"]
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / rec["path"], dest)
    evidence = _write_json(tmp_path, "receipts/gaps/G15.closure.json", body)
    closure = {"state": A.CLOSED, "closed_at": "2026-12-08", "evidence": evidence}
    sha, errs = A.gap_closure_errors("G15", {"closure": closure}, tmp_path,
                                     admitted_on=A.parse_date("2026-12-09"),
                                     today=A.parse_date("2026-12-09"))
    assert sha is None
    assert any("closure evidence state must be exactly 'CLOSED'" in e for e in errs), errs
    assert any("qualified must be exactly true" in e for e in errs), errs
