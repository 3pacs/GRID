"""The M2-PUB-1 study-code record (docs/research/m2-pub-1-code.json): the tree sha256 recorded before W0.

The record cites the registration's pin and the tree of study code. If this test fails after W0 because a tree file
changed, the study is abandoned (M2 S1): do not re-record the tree after 2027-01-04.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from analysis import m2_pub_1 as P

ROOT = Path(__file__).resolve().parents[1]
DOC = json.loads((ROOT / "docs" / "research" / "m2-pub-1-code.json").read_text(encoding="utf-8"))


def test_cites_the_registration_pin() -> None:
    reg = ROOT / DOC["registration"]["path"]
    assert DOC["registration"]["sha256"] == P.RECORD_SHA256 == hashlib.sha256(reg.read_bytes()).hexdigest()
    pin = (ROOT / DOC["registration"]["pin_test"]).read_text(encoding="utf-8")
    assert f'REGISTERED_RECORD_SHA256 = "{P.RECORD_SHA256}"' in pin
    assert DOC["before_W0"] == P.W0.isoformat() and DOC["recorded_on"] < DOC["before_W0"]


def test_tree_sha256_is_the_study_code() -> None:
    assert [f["path"] for f in DOC["tree_files"]] == sorted(P.TREE_FILES)
    for f in DOC["tree_files"]:
        assert hashlib.sha256((ROOT / f["path"]).read_bytes()).hexdigest() == f["sha256"], f["path"]
    listing = "".join(f"{f['sha256']}  {f['path']}\n" for f in DOC["tree_files"])
    assert hashlib.sha256(listing.encode()).hexdigest() == DOC["tree_sha256"] == P.tree_sha256()


def test_code_receipt_accepts_the_tree_and_lists_drift() -> None:
    got = P.code_receipt()
    assert got["tree_sha256"] == DOC["tree_sha256"]
    assert set(DOC["dependencies_sha256"]) == set(P.DEPENDENCY_FILES)
    assert isinstance(got["dependency_drift"], list)


def test_code_receipt_refuses_a_changed_tree(tmp_path: Path) -> None:
    for rel in [*P.TREE_FILES, *P.DEPENDENCY_FILES, "docs/research/m2-pub-1-code.json"]:
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_bytes((ROOT / rel).read_bytes())
    assert P.code_receipt(tmp_path)["dependency_drift"] == []
    (tmp_path / "store" / "pit.py").write_bytes(b"# drift\n")
    assert P.code_receipt(tmp_path)["dependency_drift"] == ["store/pit.py"]
    (tmp_path / "analysis" / "m2_pub_1.py").write_bytes((ROOT / "analysis" / "m2_pub_1.py").read_bytes() + b"\n")
    try:
        P.code_receipt(tmp_path)
    except P.StudyError as e:
        assert "abandoned" in str(e)
    else:
        raise AssertionError("a changed tree was accepted")
