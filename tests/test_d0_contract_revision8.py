"""D0 contract revision 8 (independent reviewer = an independent Claude reviewer session), signed 2026-12-08 and
superseded by revision 9 (2026-12-12). History: these tests read the revision 8 file rebuilt from the signed file
(tests/_d0_contract_history.py), whose body hashes to the revision 8 pin.

Revision 8 was drafted as ten anchored replacements against the pinned revision 7 body, reviewed
(ACCEPT at eb8babcb) and applied at signing on 2026-12-08. These tests rebuild the revision 7 body by
reversing the replacements, prove the rebuild hashes to the revision 7 pin, and then check that the
signed body differs from it only in who reviews.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

from analysis import d0_admission as A
from analysis import d0_manifest as M
from tests._d0_contract_history import REVISION_8_BODY_SHA256, revision_8_file

ROOT = Path(__file__).resolve().parents[1]
FILE = revision_8_file()
DRAFT = json.loads((ROOT / "docs/research/d0-contract-revision-8-draft.json").read_text(encoding="utf-8"))
REVISION_7_BODY_SHA256 = "9bcb00213bc2bfef0f0dcfecc3e0bcc3ef698a1f84ef8a6ab203bde2ff899665"
FILL = DRAFT["filled_at_signing"]


def _filled(text: str) -> str:
    for k, v in FILL.items():
        text = text.replace(k, v)
    return text


def _rebuild_revision_7() -> str:
    text = FILE
    for c in reversed(DRAFT["changes"]):
        rep = _filled(c["replacement"])
        assert text.count(rep) == 1, c["section"]
        text = text.replace(rep, c["anchor"], 1)
    return text


BASE = _rebuild_revision_7()


def applied() -> str:
    """The revision 8 file (kept as a function so the structural checks read as before)."""
    return FILE


def between(text: str, start: str, end: str) -> str:
    return text[text.index(start): text.index(end)]


def test_the_signed_body_is_revision_8_pinned_and_rebuilds_to_the_revision_7_pin():
    assert DRAFT["base_revision"] == 7 and DRAFT["status"].startswith("APPLIED")
    assert DRAFT["base_body_sha256"] == REVISION_7_BODY_SHA256 == M.body_sha256(M.contract_body(BASE))
    assert M.body_sha256(M.contract_body(FILE)) == REVISION_8_BODY_SHA256 != REVISION_7_BODY_SHA256
    assert "**revision 8**" in M.contract_body(FILE) and REVISION_8_BODY_SHA256 not in FILE
    assert FILL == {"{SIGNED_AT}": "2026-12-08", "{OPERATOR_GO}": "Yes, both", "{REVIEWED_HEAD}": "eb8babcb"}


def test_every_anchor_occurs_once_and_the_result_keeps_one_body():
    out = applied()
    for c in DRAFT["changes"]:
        assert BASE.count(c["anchor"]) == 1, c["section"]
    assert out.count("<!-- D0-CONTRACT-BODY-BEGIN -->") == 1 and out.count("<!-- D0-CONTRACT-BODY-END -->") == 1
    assert not re.search(r"\{(SIGNED_AT|OPERATOR_GO|REVIEWED_HEAD)\}", out)
    assert set(FILL) == set(DRAFT["placeholders"])


def test_only_who_reviews_changes_sections_1_to_7_are_byte_identical():
    assert between(applied(), "## 1. Existing-work map", "## 8. Admission manifest") == \
        between(BASE, "## 1. Existing-work map", "## 8. Admission manifest")


def test_section_8_differs_only_by_the_reviewer_pointer_sentence():
    old = between(BASE, "## 8. Admission manifest", "## 9. Prioritised gap list")
    new = between(applied(), "## 8. Admission manifest", "## 9. Prioritised gap list")
    pointer = [c for c in DRAFT["changes"] if c["section"] == "§8 reviewer pointer"][0]
    assert new == old.replace(pointer["anchor"], pointer["replacement"], 1) != old


def test_no_live_header_or_gap_row_names_codex_as_the_current_reviewer():
    out = applied()
    header = between(out, "| Field | Value |", "**Status of every number")
    assert "**An independent Claude reviewer session** (named by the operator 2026-12-08" in header
    for gid in ("G14", "G15"):
        row = next(ln for ln in out.splitlines() if ln.startswith(f"| {gid} |"))
        assert "reviewed by Codex" not in row and "independent reviewer (§10.7" in row


def test_section_10_7_states_independence_separation_verdicts_keys_and_the_known_limit():
    s = between(applied(), "### 10.7 Revision 8", "<!-- D0-CONTRACT-BODY-END -->")
    for must in ("fresh context", "never acted as research owner", "states that its id is not among the authors'",
                 "names the artifacts and exact heads, not conclusions", "this rule is procedural",
                 "the operator confirms that `reviewer.session_id` names a session whose ACCEPT", "Rotation.", "fail verification, so each hypothesis admitted with it is refused", "Reviewer session signs",
                 "No verdict is withdrawn, deleted or ignored", "Each principal adds its own key",
                 "created once by a reviewer session, with the operator's one-time approval",
                 "passphrase-protected or hardware-backed, and no agent can use it",
                 "procedural, not enforced", "not from a different vendor or model",
                 "the only cryptographically separate party", "sections 1 to 8", "nothing is admitted"):
        assert must in s, must


ALLOWED_CHANGED_LINE_PREFIXES = (
    "# D0 research contract", "| Version |", "| Research owner (signs) |", "| Independent reviewer (signs",
    "**Status of every number", "(revision 6 was signed 2026-11-14 and is superseded)",
    "The independent reviewer then:", "| G14 |", "| G15 |",
)


def test_a_line_diff_touches_only_the_allowed_lines_plus_the_new_section_10_7():
    import difflib
    old_lines, new_lines = BASE.splitlines(), applied().splitlines()
    for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(a=old_lines, b=new_lines, autojunk=False).get_opcodes():
        if tag == "equal":
            continue
        for ln in old_lines[i1:i2]:  # every removed or replaced base line must be an allowed one
            assert ln.startswith(ALLOWED_CHANGED_LINE_PREFIXES), ln[:80]
        if tag == "insert":  # pure insertions only for the new section, just before the body end marker
            assert old_lines[i1] == "<!-- D0-CONTRACT-BODY-END -->", new_lines[j1][:80]


def test_the_frozen_admission_spec_is_untouched_by_the_draft():
    # who reviews changes; what the verifier requires does not
    assert hashlib.sha256(A.canonical(A.FROZEN_SPEC)).hexdigest() == A.FROZEN_SPEC_SHA256
    assert A.FROZEN_SPEC["g15_closure"]["qualified_by"] == "reviewer"


def _row(text: str, start: str) -> list[str]:
    line = next(ln for ln in text.splitlines() if ln.startswith(start))
    return line.split(" | ")


def test_changed_table_rows_change_only_their_value_or_owner_cell():
    # header rows: only the value cell (index 1 after splitting on " | ") changes;
    # gap rows: only the "Proposed owner" cell (index 3) changes. Gap, Blocks and Needs stay byte-identical.
    out = applied()
    for start, cell in (("| Version |", 1), ("| Research owner (signs) |", 1),
                        ("| Independent reviewer (signs", 1), ("| G14 |", 3), ("| G15 |", 3)):
        old, new = _row(BASE, start), _row(out, start)
        assert len(old) == len(new), start
        assert [c for i, c in enumerate(old) if i != cell] == [c for i, c in enumerate(new) if i != cell], start
        assert old[cell] != new[cell], start


def test_no_line_is_added_or_removed_outside_the_new_section_10_7():
    out = applied()
    before_new = out[: out.index("### 10.7 Revision 8")].splitlines()
    before_end = BASE[: BASE.index("<!-- D0-CONTRACT-BODY-END -->")].splitlines()
    assert len(before_new) == len(before_end)


def test_the_protective_sentences_survive_word_for_word():
    out = applied()
    for must in ("so any edit to the body fails the pin test", "Signing freezes the rules. It admits nothing",
                 "the D1 holdout stays unopened", "Source and synthetic tests only",
                 "**Until the reviewer has signed the admission manifest and G14 is closed, no input may carry `ADMITTED`.**"):
        assert out.count(must) == BASE.count(must) >= 1, must


def test_the_manifest_names_the_new_reviewer_and_keeps_codex_as_history():
    m = json.loads((ROOT / M.MANIFEST_PATH).read_text(encoding="utf-8"))
    r = m["reviewer"]
    assert r["agent"] == "Claude (independent reviewer session)" and r["named_at"] == "2026-12-08"
    assert r["contract_revision"] == 8 and r["signed"] is False
    assert [h["agent"] for h in r["history"]] == ["Codex"] and r["history"][0]["first_pass"]["verdict"] == "REQUEST_CHANGES"
    assert m["revision"] >= 8 and m["contract_body_sha256"] == M.D0_CONTRACT_BODY_SHA256
    sigs = [m["research_owner"]["signature"], *m["research_owner"].get("signature_history", [])]
    eight = [g for g in sigs if g["revision"] == 8]
    assert len(eight) == 1 and eight[0]["date"] == "2026-12-08" and eight[0]["admits_nothing"] is True


def test_a_signed_reviewer_object_must_carry_a_session_id():
    # section 10.7 rule 1 is procedural (the verifier does not require it); this test is the check
    r = json.loads((ROOT / M.MANIFEST_PATH).read_text(encoding="utf-8"))["reviewer"]
    if r.get("signed") is True:
        assert isinstance(r.get("session_id"), str) and r["session_id"].strip()


def test_the_key_model_documents_match_rule_4():
    readme = (ROOT / "docs/research/d0-admission/README.md").read_text(encoding="utf-8")
    signers = (ROOT / "docs/research/d0-admission/allowed_signers").read_text(encoding="utf-8")
    doc = A.__doc__ or ""
    for text in (readme, signers, doc):
        text = " ".join(text.replace("#", " ").split())
        assert "own" in text.lower() and "revision 8" in text and "passphrase-protected or hardware-backed" in text
    # Rule 4: each principal adds its own key in a reviewed commit, so key lines may appear after signing;
    # each one must pass the strict parser (one line per principal, no shared key, exact namespace option).
    assert A.parse_signers(ROOT / "docs/research/d0-admission/allowed_signers")[1] == []
