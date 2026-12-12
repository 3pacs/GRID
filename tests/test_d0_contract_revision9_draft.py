"""The D0 contract revision 9 draft (the G15 route for D1 price-only closes, and the listing-venue rule).

The draft is a set of anchored replacements against the signed revision 8 body. These tests check that it applies
mechanically, changes only the sentences it names, leaves every other rule untouched, and that the statement the
operator signs names this exact draft. Applying it is a separate commit after the operator's signature and an
independent reviewer's ACCEPT (contract section 10.7).
"""

from __future__ import annotations

import difflib
import hashlib
import json
import re
from pathlib import Path

from analysis import d0_admission as A
from analysis import d0_manifest as M

ROOT = Path(__file__).resolve().parents[1]
FILE = (ROOT / M.CONTRACT_PATH).read_text(encoding="utf-8").replace("\r\n", "\n")
DRAFT_PATH = ROOT / "docs/research/d0-contract-revision-9-draft.json"
DRAFT = json.loads(DRAFT_PATH.read_text(encoding="utf-8"))
STATEMENT = (ROOT / "docs/research/d0-contract-revision-9.statement").read_text(encoding="utf-8")
FILL = {"{SIGNED_AT}": "2099-01-01", "{REVIEWED_HEAD}": "0" * 8, "{OPERATOR_SIG_SHA256}": "0" * 64}


def applied(text: str = FILE) -> str:
    for c in DRAFT["changes"]:
        assert text.count(c["anchor"]) == 1, c["section"]
        text = text.replace(c["anchor"], c["replacement"], 1)
    for k, v in FILL.items():
        text = text.replace(k, v)
    return text


def between(text: str, start: str, end: str) -> str:
    return text[text.index(start): text.index(end)]


def test_the_draft_is_based_on_the_pinned_revision_8_body_and_is_unsigned():
    assert DRAFT["base_revision"] == 8
    assert DRAFT["base_body_sha256"] == M.D0_CONTRACT_BODY_SHA256 == M.body_sha256(M.contract_body(FILE))
    assert DRAFT["status"] == "DRAFT_UNSIGNED"
    assert "**revision 8**" in M.contract_body(FILE) and "10.8" not in M.contract_body(FILE)


def test_the_statement_names_this_exact_draft_and_the_base_pin():
    lines = dict(ln.split(": ", 1) for ln in STATEMENT.splitlines() if ": " in ln and not ln.startswith("The "))
    assert STATEMENT.splitlines()[0] == "grid-d0-contract-statement/1"
    assert lines["contract"] == "d0-contract-v0" and lines["revision"] == "9" and lines["issue"] == "#1129"
    assert lines["draft"] == "docs/research/d0-contract-revision-9-draft.json"
    assert lines["draft_sha256"] == hashlib.sha256(DRAFT_PATH.read_bytes()).hexdigest()
    assert lines["base_body_sha256"] == M.D0_CONTRACT_BODY_SHA256
    assert '"go with both recommendations"' in STATEMENT and '"Yes, all three"' in STATEMENT
    assert '"Yes, exclude them"' in STATEMENT
    assert '"Yes, add 10-K covers"' in STATEMENT
    assert "qualifies nothing and admits nothing" in STATEMENT


def test_every_anchor_occurs_once_and_the_result_keeps_one_body():
    out = applied()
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
    assert not [ln for ln in signers.splitlines() if ln.strip() and not ln.startswith("#")]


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
