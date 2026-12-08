"""The D0 contract revision 8 draft (independent reviewer = an independent Claude reviewer session).

The draft is a set of anchored replacements against the signed revision 7 body. These tests check
that it applies mechanically, changes only who reviews, and leaves every rule untouched. Signing
is a separate commit on the operator's go.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

from analysis import d0_admission as A
from analysis import d0_manifest as M

ROOT = Path(__file__).resolve().parents[1]
FILE = (ROOT / M.CONTRACT_PATH).read_text(encoding="utf-8").replace("\r\n", "\n")
DRAFT = json.loads((ROOT / "docs/research/d0-contract-revision-8-draft.json").read_text(encoding="utf-8"))
FILL = {"{SIGNED_AT}": "2099-01-01", "{OPERATOR_GO}": "Sign and pin revision 8", "{REVIEWED_HEAD}": "0" * 8}


def applied(text: str = FILE) -> str:
    for c in DRAFT["changes"]:
        assert text.count(c["anchor"]) == 1, c["section"]
        text = text.replace(c["anchor"], c["replacement"], 1)
    for k, v in FILL.items():
        text = text.replace(k, v)
    return text


def between(text: str, start: str, end: str) -> str:
    return text[text.index(start): text.index(end)]


def test_the_draft_is_based_on_the_pinned_revision_7_body_and_is_unsigned():
    assert DRAFT["base_revision"] == 7
    assert DRAFT["base_body_sha256"] == M.D0_CONTRACT_BODY_SHA256 == M.body_sha256(M.contract_body(FILE))
    assert DRAFT["status"] == "DRAFT_UNSIGNED"
    assert "**revision 7**" in M.contract_body(FILE)  # the live contract is not edited by the draft


def test_every_anchor_occurs_once_and_the_result_keeps_one_body():
    out = applied()
    assert out.count("<!-- D0-CONTRACT-BODY-BEGIN -->") == 1 and out.count("<!-- D0-CONTRACT-BODY-END -->") == 1
    assert not re.search(r"\{(SIGNED_AT|OPERATOR_GO|REVIEWED_HEAD)\}", out)
    assert set(FILL) == set(DRAFT["placeholders"])


def test_only_who_reviews_changes_sections_1_to_7_are_byte_identical():
    assert between(applied(), "## 1. Existing-work map", "## 8. Admission manifest") == \
        between(FILE, "## 1. Existing-work map", "## 8. Admission manifest")


def test_section_8_differs_only_by_the_reviewer_pointer_sentence():
    old = between(FILE, "## 8. Admission manifest", "## 9. Prioritised gap list")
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
    old_lines, new_lines = FILE.splitlines(), applied().splitlines()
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
        old, new = _row(FILE, start), _row(out, start)
        assert len(old) == len(new), start
        assert [c for i, c in enumerate(old) if i != cell] == [c for i, c in enumerate(new) if i != cell], start
        assert old[cell] != new[cell], start


def test_no_line_is_added_or_removed_outside_the_new_section_10_7():
    out = applied()
    before_new = out[: out.index("### 10.7 Revision 8")].splitlines()
    before_end = FILE[: FILE.index("<!-- D0-CONTRACT-BODY-END -->")].splitlines()
    assert len(before_new) == len(before_end)


def test_the_protective_sentences_survive_word_for_word():
    out = applied()
    for must in ("so any edit to the body fails the pin test", "Signing freezes the rules. It admits nothing",
                 "the D1 holdout stays unopened", "Source and synthetic tests only",
                 "**Until the reviewer has signed the admission manifest and G14 is closed, no input may carry `ADMITTED`.**"):
        assert out.count(must) == FILE.count(must) >= 1, must
