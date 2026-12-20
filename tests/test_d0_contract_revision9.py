"""The signed D0 contract revision 9 (the G15 route for D1 price-only closes, the listing-venue rule, D1 refusals).

Revision 9 was drafted as anchored replacements against the signed revision 8 body. The operator signed the
statement naming the draft (SSH, namespace grid-d0-contract), an independent reviewer session accepted the draft at
a2f5392f (ACCEPT_WITH_NOTES, contract section 10.7), and the research owner applied it on 2026-12-12. The draft and
statement stay byte-for-byte as signed; ``docs/research/d0-contract-revision-9.applied.json`` records the fills.

Revision 10 (2026-12-13) superseded it, so these tests are history. They rebuild the revision 9 file from the signed
file (tests/_d0_contract_history.py) and the revision 8 body from that, each to its pin. They verify the signature,
check that applying the draft with the recorded fills gives exactly the revision 9 file, and keep every structural
check of the draft.
"""

from __future__ import annotations

import difflib
import hashlib
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M
from tests._d0_contract_history import (
    REVISION_8_BODY_SHA256,
    REVISION_9_APPLIED,
    REVISION_9_BODY_SHA256,
    revision_8_file,
    revision_9_file,
)

ROOT = Path(__file__).resolve().parents[1]
FILE = revision_8_file()  # the base the draft was written against
DRAFT_PATH = ROOT / "docs/research/d0-contract-revision-9-draft.json"
DRAFT = json.loads(DRAFT_PATH.read_text(encoding="utf-8"))
STATEMENT = (ROOT / "docs/research/d0-contract-revision-9.statement").read_text(encoding="utf-8")
FILL = REVISION_9_APPLIED["filled_at_signing"]
SIG_PATH = ROOT / "docs/research/d0-contract-revision-9.statement.sig"
PUB_PATH = ROOT / "docs/research/d0-contract-operator.pub"
OPERATOR_KEY_FINGERPRINT = "SHA256:gUGusnnPzn6LtE4pbvbVJSiDKRQt+6sCJU736QvxHYc"
SIGNED_FILE = revision_9_file()  # history since revision 10: the revision 9 file, rebuilt to its pin


def mechanically_applied(text: str = FILE) -> str:
    for c in DRAFT["changes"]:
        assert text.count(c["anchor"]) == 1, c["section"]
        text = text.replace(c["anchor"], c["replacement"], 1)
    for k, v in FILL.items():
        text = text.replace(k, v)
    return text


def applied() -> str:
    """The signed revision 9 file (kept as a function so the structural checks of the draft read as before)."""
    return SIGNED_FILE


def between(text: str, start: str, end: str) -> str:
    return text[text.index(start): text.index(end)]


def test_the_signed_file_is_the_draft_applied_with_the_recorded_fills_and_is_pinned():
    assert DRAFT["base_revision"] == 8 and DRAFT["base_body_sha256"] == REVISION_8_BODY_SHA256
    assert M.body_sha256(M.contract_body(FILE)) == REVISION_8_BODY_SHA256
    assert mechanically_applied() == SIGNED_FILE
    assert M.body_sha256(M.contract_body(SIGNED_FILE)) == REVISION_9_BODY_SHA256 == \
        "ef7c3ff5830d0ee6322991cc509833009b8ad66ad29f8d355ef488cf15072590"
    assert REVISION_9_APPLIED["body_sha256"] == REVISION_9_BODY_SHA256
    assert REVISION_9_APPLIED["base_body_sha256"] == REVISION_8_BODY_SHA256
    assert "**revision 9 signed by the research owner 2026-12-12**" in M.contract_body(SIGNED_FILE)
    assert REVISION_9_BODY_SHA256 not in SIGNED_FILE
    assert FILL == {"{SIGNED_AT}": "2026-12-12", "{REVIEWED_HEAD}": "a2f5392fca2c2efb923b5581452ece95e2782f39",
                    "{OPERATOR_SIG_SHA256}": "71427b8d2df0a658ca96b9cde0a6ecc7e6cf57623a2ad22b5011dab2041be6f7"}


def test_the_at_signing_records_name_revision_9():
    # the #1688 review: nothing else asserted these. Since revision 10 the manifest's revision 9 signature is history.
    manifest = json.loads((ROOT / M.MANIFEST_PATH).read_text(encoding="utf-8"))
    assert manifest["revision"] >= 9
    sig9 = [h for h in manifest["research_owner"]["signature_history"] if h["revision"] == 9]
    assert len(sig9) == 1 and sig9[0]["date"] == "2026-12-12"
    assert sig9[0]["applied_record"] == "docs/research/d0-contract-revision-9.applied.json"
    # the G15 closure is drafted under revision 9's route (section 10.8); revision 10 leaves it as it is
    closure = json.loads((ROOT / "docs/research/d0-receipts/g15_closure.draft.json").read_text(encoding="utf-8"))
    assert closure["contract_revision"] == 9


def test_the_signed_draft_and_statement_are_unchanged():
    # editing either would break the sha256 chain the signature covers; the applied record says it is applied
    assert DRAFT["status"] == "DRAFT_UNSIGNED"
    assert hashlib.sha256(DRAFT_PATH.read_bytes()).hexdigest() == REVISION_9_APPLIED["draft_sha256"] == \
        "ef5e2b81dc72e0d82d9f4a9b9b3e3cac04908a80aac6960c3b237ba715dead94"
    statement = (ROOT / "docs/research/d0-contract-revision-9.statement").read_bytes()
    assert hashlib.sha256(statement).hexdigest() == REVISION_9_APPLIED["statement_sha256"] == \
        "429f76936767d9307c3c0e36510d0ccd072a135892a8559d60ee00061c6ac7e7"
    assert hashlib.sha256(SIG_PATH.read_bytes()).hexdigest() == REVISION_9_APPLIED["signature_sha256"] == \
        FILL["{OPERATOR_SIG_SHA256}"]


def test_the_statement_names_this_exact_draft_and_the_base_pin():
    lines = dict(ln.split(": ", 1) for ln in STATEMENT.splitlines() if ": " in ln and not ln.startswith("The "))
    assert STATEMENT.splitlines()[0] == "grid-d0-contract-statement/1"
    assert lines["contract"] == "d0-contract-v0" and lines["revision"] == "9" and lines["issue"] == "#1129"
    assert lines["draft"] == "docs/research/d0-contract-revision-9-draft.json"
    assert lines["draft_sha256"] == hashlib.sha256(DRAFT_PATH.read_bytes()).hexdigest()
    assert lines["base_body_sha256"] == REVISION_8_BODY_SHA256
    assert '"go with both recommendations"' in STATEMENT and '"Yes, all three"' in STATEMENT
    assert '"Yes, exclude them"' in STATEMENT
    assert '"Yes, add 10-K covers"' in STATEMENT
    assert "qualifies nothing and admits nothing" in STATEMENT


def test_the_operator_key_fingerprint_is_pinned():
    pub = PUB_PATH.read_text(encoding="utf-8").split()
    assert pub[0] == "ssh-ed25519" and len(pub) >= 2
    import base64
    digest = base64.b64encode(hashlib.sha256(base64.b64decode(pub[1])).digest()).decode().rstrip("=")
    assert f"SHA256:{digest}" == OPERATOR_KEY_FINGERPRINT == REVISION_9_APPLIED["operator_key_fingerprint"]


@pytest.mark.skipif(shutil.which("ssh-keygen") is None, reason="ssh-keygen is not installed")
def test_the_statement_signature_verifies_against_the_operator_key(tmp_path: Path):
    # a throwaway allowed-signers file in tmp_path; the repository's allowed_signers is never edited
    signers = tmp_path / "allowed_signers"
    signers.write_text("operator " + PUB_PATH.read_text(encoding="utf-8").strip() + "\n", encoding="utf-8")
    statement = (ROOT / "docs/research/d0-contract-revision-9.statement").read_bytes()
    ok = subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(signers), "-I", "operator", "-n", "grid-d0-contract",
                         "-s", str(SIG_PATH)], input=statement, capture_output=True, check=False)
    assert ok.returncode == 0, ok.stderr.decode()
    assert OPERATOR_KEY_FINGERPRINT in ok.stdout.decode()
    bad = subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(signers), "-I", "operator", "-n", "grid-d0-contract",
                          "-s", str(SIG_PATH)], input=statement + b"x", capture_output=True, check=False)
    assert bad.returncode != 0  # the check is not vacuous: one changed byte fails it
    wrong_ns = subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(signers), "-I", "operator", "-n", "other",
                               "-s", str(SIG_PATH)], input=statement, capture_output=True, check=False)
    assert wrong_ns.returncode != 0


def test_every_anchor_occurs_once_and_the_result_keeps_one_body():
    out = applied()
    for c in DRAFT["changes"]:
        assert FILE.count(c["anchor"]) == 1, c["section"]
    assert out.count("<!-- D0-CONTRACT-BODY-BEGIN -->") == 1 and out.count("<!-- D0-CONTRACT-BODY-END -->") == 1
    assert not re.search(r"\{(SIGNED_AT|REVIEWED_HEAD|OPERATOR_SIG_SHA256)\}", out)
    assert set(FILL) == set(DRAFT["placeholders"])


def test_sections_1_to_4_6_and_7_are_byte_identical():
    for start, end in (("## 1. Existing-work map", "## 5. Track D1"), ("## 6. Track D2", "## 8. Admission manifest")):
        assert between(applied(), start, end) == between(FILE, start, end), start


def test_section_9_and_10_to_10_7_are_byte_identical():
    assert between(applied(), "## 9. Prioritised gap list", "### 10.8 Revision 9") == \
        between(FILE, "## 9. Prioritised gap list", "<!-- D0-CONTRACT-BODY-END -->")


def test_sections_5_and_8_change_only_by_the_named_sentences():
    named = {c["section"]: c for c in DRAFT["changes"]}
    for start, end, keys in (("## 5. Track D1", "## 6. Track D2", ("§5.1 universe", "§5.1 G15 route", "§5.4 table entry",
                                                                        "§5.4 rule 1")),
                             ("## 8. Admission manifest", "## 9. Prioritised gap list", ("§8 admission conditions",))):
        old = between(FILE, start, end)
        expect = old
        for k in keys:
            assert named[k]["replacement"].startswith(named[k]["anchor"]) or k == "§5.1 universe", k
            expect = expect.replace(named[k]["anchor"], named[k]["replacement"], 1)
        assert between(applied(), start, end) == expect != old


def test_the_section_5_and_8_changes_only_add_text():
    for c in DRAFT["changes"]:
        if c["section"].startswith(("§5", "§8")):
            if c["section"] == "§5.1 universe":  # a parenthesis inserted before "whose"
                assert c["replacement"].startswith("- **Universe:** US-listed common stocks (")
                assert c["replacement"].endswith(") whose")
            else:
                assert c["replacement"].startswith(c["anchor"]), c["section"]


def test_section_10_8_states_the_route_the_venue_rule_and_the_limits():
    s = between(applied(), "### 10.8 Revision 9", "<!-- D0-CONTRACT-BODY-END -->")
    for must in ('"go with both recommendations"', "**Pinned generation snapshot.**", "**Per-request window fence.**",
                 "**Agreement checks.**", "stay **unknown**", "never treated as timely", "`EXCLUDED_LATE_INPUT`",
                 "forbidden claims bind every result", "historical windows only",
                 "The forward period keeps §5.1's retrieval and durable-visibility receipts",
                 "Form 8-A12B", "Form 25 and 25-NSE", "2019-05-02", "never assumed to be listed",
                 "A filing accepted after the event never changes", "It qualifies nothing", '"Yes, all three"', '"Yes, exclude them"', "the link rests on a `security_master` ticker row flagged as contested", "open on or after the session before the acceptance", "Filers whose link did not resolve count too", "The first four checks look only at the filers whose link resolved", "g3_refusals_run2.result.json", "70.0 % and 46.2 %",
                 "**(a) Missing data.**", "These **count** as exclusions under §5.4 rule 1",
                 "**(b) Provably not a member.**", "An event is never assumed to be (b)",
                 "There is no separate threshold", "point-in-time identity rebuild", "never its dollar volumes",
                 "It reads no price file, price, return or outcome",
                 "It admits nothing", "reads no outcome and backfills no clock"):
        assert must in s, must


ALLOWED_CHANGED_LINE_PREFIXES = (
    "# D0 research contract", "| Version |", "| Research owner (signs) |", "**Status of every number",
    "(revisions 6 and 7, signed", "- **Universe:**", "      closed, the D1 holdout", "built on `PROXY_EOD_BY_DEADLINE`",
    "- it has a file or query receipt.", "1. **HOLD:** the EDGAR/universe gaps",
)


def test_a_line_diff_touches_only_the_allowed_lines_plus_the_new_text():
    old_lines, new_lines = FILE.splitlines(), applied().splitlines()
    inserts: list[str] = []
    for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(a=old_lines, b=new_lines, autojunk=False).get_opcodes():
        if tag == "equal":
            continue
        for ln in old_lines[i1:i2]:
            assert ln.startswith(ALLOWED_CHANGED_LINE_PREFIXES), ln[:80]
        if tag == "insert":  # exactly two pure insertions: the §8 paragraph and the new section 10.8
            inserts.append(new_lines[j1])
        elif tag != "replace" or (i2 - i1) != (j2 - j1):
            raise AssertionError(f"unexpected {tag} at base line {i1}")
    assert inserts == ["For a D1 price input read under a qualified G15 exception (§10.8), the exception's checks stand "
                       "in place of the first-availability receipt and the durable-visibility status. Every other "
                       "condition above still holds.",
                       "### 10.8 Revision 9: the G15 route for D1 price-only closes, the listing-venue rule, and D1 "
                       "universe refusals (2026-12-11)"]


def test_the_frozen_admission_spec_and_signers_are_untouched_by_the_draft():
    assert hashlib.sha256(A.canonical(A.FROZEN_SPEC)).hexdigest() == A.FROZEN_SPEC_SHA256
    assert A.FROZEN_SPEC["g15_closure"]["qualified_by"] == "reviewer"
    signers = (ROOT / "docs/research/d0-admission/allowed_signers").read_text(encoding="utf-8")
    # Keys are added later by each principal in its own reviewed commit (contract §10.7 rule 4); the draft
    # must not have added any of them, so every key line present must be one the strict parser accepts.
    assert A.parse_signers(ROOT / "docs/research/d0-admission/allowed_signers")[1] == []


def test_the_protective_sentences_survive_word_for_word():
    out = applied()
    for must in ("so any edit to the body fails the pin test", "Signing freezes the rules. It admits nothing",
                 "the D1 holdout stays unopened", "It cannot satisfy any D1 GO",
                 "**Until the reviewer has signed the admission manifest and G14 is closed, no input may carry `ADMITTED`.**",
                 "- **Forward period:** C₀'s retrieval time and durable-visibility receipt must both be at or before D."):
        assert out.count(must) == FILE.count(must) >= 1, must


def test_the_venue_rule_names_four_sources_and_keeps_proof_with_the_8k_cover():
    s10_8 = between(applied(), "### 10.8 Revision 9", "<!-- D0-CONTRACT-BODY-END -->")
    assert '"Yes, add 10-K covers"' in s10_8
    assert "10-K (or 10-KT) cover page from 2010" in s10_8 and "10-K/A or 10-KT/A is never read" in s10_8
    assert "A 10-K cover never proves a company unlisted by itself." in s10_8
    assert "makes the status unknown; it never makes it listed, except that the one-exchange rule" in s10_8
    assert "A registration of the common class adds its exchange, also when the status was unknown." in s10_8
    assert "only two are read in each stretch: the first 8-K cover and the first 10-K or 10-KT cover; later covers" in s10_8
    # the code breaks only a cover that would read as listed and speaks of a delisting (review of #1673)
    assert "shows the common class on an exchange and also speaks of a delisting" in s10_8
    assert "An 8-K cover that cannot be read, or has no 12(b) table, leaves the status as it was." in s10_8
    # what the code does, said in the text (second review of #1673): the one-exchange rule's conditions, the class order
    assert "a class title cannot be read, or no row reads as common" in s10_8
    assert "decided in this order: (b); identity look-ahead (rule 5), which is (a); below the floor; read; any other (a)" in s10_8
    assert "lower bound" not in s10_8
