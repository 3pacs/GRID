"""The G15 closure draft (contract d0-contract-v0 §5.1, §9 G15) against the frozen G15 closure spec.

The draft in ``docs/research/d0-receipts/g15_closure.draft.json`` is the research owner's
proposal. Only the reviewer qualifies it, so it must be refused, and refused only because it is
not qualified. A synthetic copy with the reviewer's fields set (in tmp, never in the repository)
must pass the same check, so the shape is ready for review without any other edit.

Once the manifest's G15 entry carries a typed closure, its evidence is bound to the bytes the
reviewer reviewed (committed as :data:`REVIEWED`), never to the working-tree draft (review of #1584, N5).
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
MANIFEST = "docs/research/d0-coverage-manifest-v0.json"
#: The exact draft bytes the reviewer qualified, committed by the reviewer with the closure.
REVIEWED = "docs/research/d0-receipts/g15_closure.reviewed-draft.json"


def _strict_loads(data: bytes) -> dict:
    """JSON with duplicate keys refused (review of #1587, note R10): a repeated key could hide a second value."""
    def pairs(items: list[tuple[str, object]]) -> dict:
        keys = [k for k, _ in items]
        if len(keys) != len(set(keys)):
            raise ValueError(f"duplicate keys: {sorted(k for k in set(keys) if keys.count(k) > 1)}")
        return dict(items)
    return json.loads(data, object_pairs_hook=pairs)


def _draft() -> dict:
    return json.loads((ROOT / DRAFT).read_text(encoding="utf-8"))


def _write_json(root: Path, rel: str, obj: dict) -> dict:
    data = (json.dumps(obj, indent=1, sort_keys=True) + "\n").encode()
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return {"path": rel, "sha256": hashlib.sha256(data).hexdigest()}


#: The only fields the reviewer's CLOSED copy may change, plus the binding to the reviewed draft.
REVIEWER_FIELDS = ("state", "closed_at", "qualified", "qualified_by")


def _draft_sha256() -> str:
    return hashlib.sha256((ROOT / DRAFT).read_bytes()).hexdigest()


def _qualified_copy(body: dict, closed_at: str = "2026-12-08") -> dict:
    out = copy.deepcopy(body)
    out.update({"state": A.CLOSED, "closed_at": closed_at, "qualified": True, "qualified_by": "reviewer",
                "reviewed_draft_sha256": _draft_sha256()})
    return out


def closed_copy_errors(draft_bytes: bytes, closed: dict) -> list[str]:
    """Why ``closed`` is not the reviewed draft with only the reviewer's fields set.

    The frozen G15 check validates shape only (review of #1584, probes P3-P5), so content is bound
    here: the CLOSED copy names the sha256 of the exact draft bytes it qualifies and equals that draft
    everywhere except :data:`REVIEWER_FIELDS`.
    """
    errs: list[str] = []
    if closed.get("reviewed_draft_sha256") != hashlib.sha256(draft_bytes).hexdigest():
        errs.append("reviewed_draft_sha256 does not name the reviewed draft bytes")
    draft = json.loads(draft_bytes)
    skip = set(REVIEWER_FIELDS) | {"reviewed_draft_sha256"}
    for key in sorted((set(draft) | set(closed)) - skip):
        if draft.get(key) != closed.get(key):
            errs.append(f"{key} differs from the reviewed draft")
    return errs


def manifest_closure_binding_errors(repo_root: Path, gap: dict) -> list[str]:
    """Why the manifest's G15 closure is not the reviewed draft with only the reviewer's fields set.

    No closure yet: nothing to bind (``[]``). With one: its evidence must equal the bytes committed at
    :data:`REVIEWED` everywhere except the reviewer's fields, and ``reviewed_draft_sha256`` must be the
    sha256 of those bytes. The working-tree draft is never consulted, so editing it together with the
    closed copy cannot pass.
    """
    if gap.get("closure") is None:
        return []
    closure = gap["closure"]
    body, errs = A.receipt_json(closure.get("evidence") if isinstance(closure, dict) else None,
                                repo_root, "G15 closure evidence")
    if errs or body is None:
        return errs or ["G15 closure evidence is unreadable"]
    reviewed = repo_root / REVIEWED
    if not reviewed.is_file():
        return [f"G15 is closed but the reviewed draft {REVIEWED} is not committed"]
    raw = reviewed.read_bytes()
    try:
        _strict_loads(raw)
        _strict_loads((repo_root / closure["evidence"]["path"]).read_bytes())
    except ValueError as exc:
        return [f"G15 closure JSON refused: {exc}"]
    out = closed_copy_errors(raw, body)
    draft = json.loads(raw)
    if draft.get("state") == A.CLOSED or draft.get("qualified") is not False:
        out.append("the reviewed draft must be the unqualified DRAFT the reviewer read")
    return out


def _manifest_g15(repo_root: Path = ROOT) -> dict:
    manifest = json.loads((repo_root / MANIFEST).read_text(encoding="utf-8"))
    (gap,) = [g for g in manifest["gaps"] if g.get("id") == "G15"]
    return gap


def test_manifest_g15_closure_is_bound_to_the_reviewed_draft() -> None:
    # Trivially true while G15 has no closure; binding as soon as the reviewer adds one.
    gap = _manifest_g15()
    assert manifest_closure_binding_errors(ROOT, gap) == []
    if gap.get("closure") is None:
        assert _draft()["qualified"] is False


def _synthetic_closed_repo(tmp_path: Path, reviewed: dict, closed: dict) -> dict:
    (tmp_path / REVIEWED).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / REVIEWED).write_bytes((json.dumps(reviewed, indent=1, ensure_ascii=False) + "\n").encode())
    evidence = _write_json(tmp_path, "receipts/gaps/G15.closure.json", closed)
    return {"id": "G15", "closure": {"state": A.CLOSED, "closed_at": closed["closed_at"], "evidence": evidence}}


def test_manifest_binding_uses_the_reviewed_bytes_not_the_working_draft(tmp_path: Path) -> None:
    reviewed = _draft()
    raw = (json.dumps(reviewed, indent=1, ensure_ascii=False) + "\n").encode()
    closed = copy.deepcopy(reviewed)
    closed.update({"state": A.CLOSED, "closed_at": "2026-12-08", "qualified": True, "qualified_by": "reviewer",
                   "reviewed_draft_sha256": hashlib.sha256(raw).hexdigest()})
    assert manifest_closure_binding_errors(tmp_path, {"id": "G15"}) == []
    assert manifest_closure_binding_errors(tmp_path, _synthetic_closed_repo(tmp_path, reviewed, closed)) == []

    # Draft and closed copy edited together: the reviewed bytes still hold the original claims.
    edited = copy.deepcopy(closed)
    edited["forbidden_claims"] = ["nothing"]
    gap = _synthetic_closed_repo(tmp_path, reviewed, edited)
    assert manifest_closure_binding_errors(tmp_path, gap) == ["forbidden_claims differs from the reviewed draft"]

    # Without the reviewed bytes committed, a closure is refused.
    (tmp_path / REVIEWED).unlink()
    assert manifest_closure_binding_errors(tmp_path, gap) == [
        f"G15 is closed but the reviewed draft {REVIEWED} is not committed"]

    # A "reviewed draft" that is itself qualified is not what the reviewer read.
    gap = _synthetic_closed_repo(tmp_path, closed, closed)
    assert "the reviewed draft must be the unqualified DRAFT the reviewer read" in \
        manifest_closure_binding_errors(tmp_path, gap)


def test_closure_binding_refuses_duplicate_keys(tmp_path: Path) -> None:
    reviewed = _draft()
    raw = (json.dumps(reviewed, indent=1, ensure_ascii=False) + "\n").encode()
    closed = copy.deepcopy(reviewed)
    closed.update({"state": A.CLOSED, "closed_at": "2026-12-08", "qualified": True, "qualified_by": "reviewer",
                   "reviewed_draft_sha256": hashlib.sha256(raw).hexdigest()})
    gap = _synthetic_closed_repo(tmp_path, reviewed, closed)
    assert manifest_closure_binding_errors(tmp_path, gap) == []
    # The same reviewed bytes with a second "qualified" key appended: refused, whatever json.loads keeps.
    text = (tmp_path / REVIEWED).read_text()
    (tmp_path / REVIEWED).write_text(text.replace('"qualified": false', '"qualified": false,\n "qualified": false', 1))
    errs = manifest_closure_binding_errors(tmp_path, gap)
    assert errs and "duplicate keys" in errs[0]


def test_draft_json_has_no_duplicate_keys() -> None:
    def pairs(items: list[tuple[str, object]]) -> dict:
        keys = [k for k, _ in items]
        assert len(keys) == len(set(keys)), f"duplicate keys: {keys}"
        return dict(items)

    json.loads((ROOT / DRAFT).read_text(encoding="utf-8"), object_pairs_hook=pairs)


def test_closed_copy_may_change_only_the_reviewer_fields() -> None:
    raw = (ROOT / DRAFT).read_bytes()
    assert closed_copy_errors(raw, _qualified_copy(_draft())) == []
    for key, value in (("forbidden_claims", ["nothing"]), ("clocks_not_established", ["n/a"]),
                       ("price_basis", "raw close levels, dollar thresholds"), ("source", "any vendor"),
                       ("retained_evidence", [{"path": "README.md", "sha256": "0" * 64}])):
        bad = _qualified_copy(_draft())
        bad[key] = value
        assert closed_copy_errors(raw, bad) == [f"{key} differs from the reviewed draft"], key
    stale = _qualified_copy(_draft())
    stale["reviewed_draft_sha256"] = "0" * 64
    assert closed_copy_errors(raw, stale) == ["reviewed_draft_sha256 does not name the reviewed draft bytes"]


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
