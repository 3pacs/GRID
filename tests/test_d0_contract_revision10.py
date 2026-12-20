"""The signed D0 contract revision 10 (D1 on the forward window).

Revision 10 was drafted as anchored replacements against the signed revision 9 body. The operator signed the
statement naming the draft (SSH, namespace grid-d0-contract). An independent reviewer session accepted the draft at
33316ea6 (ACCEPT_WITH_NOTES, contract section 10.7), and the research owner applied it on 2026-12-13. The draft and
statement stay byte for byte as signed; ``docs/research/d0-contract-revision-10.applied.json`` records the fills.

These tests verify the signature. They rebuild the revision 9 file from the signed file to its pin, and check that
applying the draft with the recorded fills gives exactly the signed, pinned file. They keep every check of the draft:
it changes only what it names, only adds text to §5 and §9, and leaves every other section untouched. They also
check that the signed statement names this exact draft and the revision 9 pin.
"""

from __future__ import annotations

import base64
import hashlib
import json
import math
import re
import shutil
import subprocess
from pathlib import Path
from statistics import NormalDist

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M
from tests._d0_contract_history import (
    REVISION_9_BODY_SHA256,
    REVISION_10_APPLIED,
    SIGNED_FILE,
    revision_9_file,
)

ROOT = Path(__file__).resolve().parents[1]
FILE = revision_9_file()  # the base the draft was written against, rebuilt from the signed file to its pin
R9_APPLIED = json.loads((ROOT / "docs/research/d0-contract-revision-9.applied.json").read_text(encoding="utf-8"))
DRAFT_PATH = ROOT / "docs/research/d0-contract-revision-10-draft.json"
DRAFT = json.loads(DRAFT_PATH.read_text(encoding="utf-8"))
STATEMENT_PATH = ROOT / "docs/research/d0-contract-revision-10.statement"
STATEMENT = STATEMENT_PATH.read_text(encoding="utf-8")
FILL = REVISION_10_APPLIED["filled_at_signing"]
SIG_PATH = ROOT / "docs/research/d0-contract-revision-10.statement.sig"
PUB_PATH = ROOT / "docs/research/d0-contract-operator.pub"
OPERATOR_KEY_FINGERPRINT = "SHA256:gUGusnnPzn6LtE4pbvbVJSiDKRQt+6sCJU736QvxHYc"
REVISION_10_BODY_SHA256 = "abf712c4c18ce6bfe3a3c562d9b9118d82f1aed06b5ba257d0f355c845f7c5dc"


def apply(text: str, draft: dict, fill: dict[str, str]) -> str:
    for c in draft["changes"]:
        assert text.count(c["anchor"]) == 1, c["section"]
        text = text.replace(c["anchor"], c["replacement"], 1)
    for k, v in fill.items():
        text = text.replace(k, v)
    return text


def rev9() -> str:
    """The signed revision 9 file."""
    return FILE


def rev10() -> str:
    """The signed revision 10 file."""
    return SIGNED_FILE


def between(text: str, start: str, end: str) -> str:
    return text[text.index(start): text.index(end)]


def section_10_9() -> str:
    return between(rev10(), "### 10.9 Revision 10", "<!-- D0-CONTRACT-BODY-END -->")


def test_the_draft_names_its_base_and_is_unsigned() -> None:
    assert DRAFT["status"] == "DRAFT_UNSIGNED" and DRAFT["base_revision"] == 9
    assert DRAFT["base_body_sha256"] == REVISION_9_BODY_SHA256 == M.body_sha256(M.contract_body(FILE))
    assert DRAFT["base_body_sha256"] == R9_APPLIED["body_sha256"] and R9_APPLIED["revision"] == 9
    assert DRAFT["base_applied_record"] == "docs/research/d0-contract-revision-9.applied.json"
    assert set(DRAFT["placeholders"]) == set(FILL)


def test_the_signed_file_is_the_draft_applied_with_the_recorded_fills_and_is_pinned() -> None:
    assert apply(rev9(), DRAFT, FILL) == SIGNED_FILE
    assert M.body_sha256(M.contract_body(SIGNED_FILE)) == M.D0_CONTRACT_BODY_SHA256 == REVISION_10_BODY_SHA256
    assert REVISION_10_APPLIED["body_sha256"] == REVISION_10_BODY_SHA256
    assert REVISION_10_APPLIED["base_body_sha256"] == REVISION_9_BODY_SHA256 == DRAFT["base_body_sha256"]
    assert REVISION_10_APPLIED["revision"] == 10 and REVISION_10_APPLIED["applied_at"] == "2026-12-13"
    assert M.D0_CONTRACT_BODY_SHA256 not in SIGNED_FILE
    # {SIGNED_AT} is the signature commit's date; the other two are the reviewed head and the .sig file's sha256
    assert FILL == {"{SIGNED_AT}": "2026-12-13", "{REVIEWED_HEAD}": "33316ea689259763a91e4450b72fe73ec4e5632f",
                    "{OPERATOR_SIG_SHA256}": "be3d43ab44b57884dfecae63c7e7617e0bdb53fa3081390f0de5bed833e7a9ce"}
    assert REVISION_10_APPLIED["independent_review"] == {"verdict": "ACCEPT_WITH_NOTES",
                                                         "head": FILL["{REVIEWED_HEAD}"]}


def test_the_signed_draft_statement_and_signature_are_unchanged() -> None:
    # editing either would break the sha256 chain the signature covers; the applied record says it is applied
    assert DRAFT["status"] == "DRAFT_UNSIGNED"
    assert hashlib.sha256(DRAFT_PATH.read_bytes()).hexdigest() == REVISION_10_APPLIED["draft_sha256"] == \
        "a0405195dd702b7d3b17d37b6900bb29b87f9f5aa2639914c52a53eb0ec57e04"
    assert hashlib.sha256(STATEMENT_PATH.read_bytes()).hexdigest() == REVISION_10_APPLIED["statement_sha256"] == \
        "65d473691c614cc1e40ee1ec7a199a0a174d9fc6d970fc58329109f20f9463fe"
    assert hashlib.sha256(SIG_PATH.read_bytes()).hexdigest() == REVISION_10_APPLIED["signature_sha256"] == \
        FILL["{OPERATOR_SIG_SHA256}"]


def test_the_at_signing_records_name_revision_10() -> None:
    # the draft's own at-signing list: the manifest's revision and date, the pin, and gaps G16 and G17
    manifest = json.loads((ROOT / M.MANIFEST_PATH).read_text(encoding="utf-8"))
    assert manifest["revision"] == 10 and manifest["revised_at"] == manifest["signed_at"] == "2026-12-13"
    assert manifest["contract_body_sha256"] == M.D0_CONTRACT_BODY_SHA256
    sig = manifest["research_owner"]["signature"]
    assert sig["revision"] == 10 and sig["date"] == "2026-12-13" and sig["admits_nothing"] is True
    assert sig["applied_record"] == "docs/research/d0-contract-revision-10.applied.json"
    assert FILL["{OPERATOR_SIG_SHA256}"] in sig["operator_go"] and FILL["{REVIEWED_HEAD}"] in sig["after_review"]
    assert [h["revision"] for h in manifest["research_owner"]["signature_history"]] == [9, 8]
    gaps = {g["id"]: g for g in manifest["gaps"]}
    for gid in ("G16", "G17"):
        assert gaps[gid]["status"].startswith("open (contract revision 10, section 10.9)")
        assert gaps[gid]["status"].endswith("; not closed") and "closure" not in gaps[gid]
    assert all("D1-F1-FWD" not in h.get("id", "") for h in manifest["hypotheses"])  # rule 10: a later change


def test_the_operator_key_fingerprint_is_pinned() -> None:
    pub = PUB_PATH.read_text(encoding="utf-8").split()
    assert pub[0] == "ssh-ed25519" and len(pub) >= 2
    digest = base64.b64encode(hashlib.sha256(base64.b64decode(pub[1])).digest()).decode().rstrip("=")
    assert f"SHA256:{digest}" == OPERATOR_KEY_FINGERPRINT == REVISION_10_APPLIED["operator_key_fingerprint"]


@pytest.mark.skipif(shutil.which("ssh-keygen") is None, reason="ssh-keygen is not installed")
def test_the_statement_signature_verifies_against_the_operator_key(tmp_path: Path) -> None:
    # a throwaway allowed-signers file in tmp_path; the repository's allowed_signers is never edited
    signers = tmp_path / "allowed_signers"
    signers.write_text("operator " + PUB_PATH.read_text(encoding="utf-8").strip() + "\n", encoding="utf-8")
    statement = STATEMENT_PATH.read_bytes()

    def verify(data: bytes, namespace: str = "grid-d0-contract") -> subprocess.CompletedProcess:
        return subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(signers), "-I", "operator", "-n", namespace,
                               "-s", str(SIG_PATH)], input=data, capture_output=True, check=False)

    ok = verify(statement)
    assert ok.returncode == 0, ok.stderr.decode()
    assert OPERATOR_KEY_FINGERPRINT in ok.stdout.decode()
    assert verify(statement + b"x").returncode != 0  # not vacuous: one changed byte fails it
    assert verify(statement.replace(b"revision: 10", b"revision: 11")).returncode != 0
    assert verify(statement, "grid-d0-admission").returncode != 0  # it cannot stand in for an admission signature


def test_it_applies_to_the_signed_revision_9_body() -> None:
    out = rev10()
    assert out.count("<!-- D0-CONTRACT-BODY-BEGIN -->") == 1 and out.count("<!-- D0-CONTRACT-BODY-END -->") == 1
    assert not re.search(r"\{(SIGNED_AT|REVIEWED_HEAD|OPERATOR_SIG_SHA256)\}", out)
    for v in R9_APPLIED["filled_at_signing"].values():  # revision 9's signing record survives
        assert v in out


def test_the_header_records_both_signatures() -> None:
    out = rev10()
    assert "v0 (revision 10 owner-signed 2026-12-13; revision 9 owner-signed 2026-12-12)" in out.splitlines()[0]
    assert ("**revision 10 signed by the research owner 2026-12-13** (§10.9); revision 9 was signed 2026-12-12 (§10.8), "
            "revision 8 on 2026-12-08 (§10.7), revision 7 on 2026-11-26 (§10.6) and revision 6 on 2026-11-14 (§10.5), "
            "all superseded.") in out
    assert "**Revision 9 signed 2026-12-12**" in out and "**Revision 10 signed 2026-12-13**" in out
    assert "The research owner signed revision 10 of this body on 2026-12-13; it supersedes revision 9, signed 2026-12-12\n" in out
    assert "and revision 10's hash is pinned, so any edit to the body fails the pin test" in out


def test_sections_1_to_4_6_7_and_8_are_byte_identical() -> None:
    for start, end in (("## 1. Existing-work map", "## 5. Track D1"), ("## 6. Track D2", "## 9. Prioritised gap list")):
        assert between(rev10(), start, end) == between(rev9(), start, end), start


def test_sections_10_to_10_8_are_byte_identical() -> None:
    assert between(rev10(), "## 10. Revision 2", "### 10.9 Revision 10") == \
        between(rev9(), "## 10. Revision 2", "<!-- D0-CONTRACT-BODY-END -->")


def test_sections_5_and_9_only_gain_text() -> None:
    for c in DRAFT["changes"]:
        if c["section"].startswith(("§5", "§9")):
            assert c["replacement"].startswith(c["anchor"]) and len(c["replacement"]) > len(c["anchor"]), c["section"]
    old5, new5 = between(rev9(), "## 5. Track D1", "## 6. Track D2"), between(rev10(), "## 5. Track D1", "## 6. Track D2")
    expect = old5
    for c in DRAFT["changes"]:
        if c["section"].startswith("§5"):
            expect = expect.replace(c["anchor"], c["replacement"], 1)
    assert new5 == expect != old5
    old9, new9 = between(rev9(), "## 9. Prioritised", "## 10. Revision 2"), between(rev10(), "## 9. Prioritised", "## 10. Revision 2")
    added = [ln for ln in new9.splitlines() if ln not in old9.splitlines()]
    assert [ln.split(" | ")[0] for ln in added] == ["| G16", "| G17"]
    assert [ln for ln in new9.splitlines() if ln not in added] == old9.splitlines()


def test_the_protective_sentences_survive_word_for_word() -> None:
    out, base = rev10(), rev9()
    for must in ("so any edit to the body fails the pin test", "Signing freezes the rules. It admits nothing",
                 "It cannot satisfy any D1 GO", "the D1 holdout (§5.2) stays unopened",
                 "**Until the reviewer has signed the admission manifest and G14 is closed, no input may carry `ADMITTED`.**",
                 "- **Forward period:** C₀'s retrieval time and durable-visibility receipt must both be at or before D.",
                 "The forward period keeps §5.1's retrieval and durable-visibility receipts"):
        assert out.count(must) == base.count(must) >= 1, must


def test_section_10_9_carries_the_rulings_and_the_seven_review_notes() -> None:
    s = section_10_9()
    for must in ('"Park it, go forward"', '"Yes, all three"', "**D1-F1-FWD** and **D1-F2-FWD**",
                 "None of its events is ever in a look", "at least 61 sessions", "This replaces §5.2's \"from the signing date\" for D1",
                 "all input exclusions of a cell together", "well above 90 %",
                 "`NOT_VISIBLE` → `EXCLUDED_LATE_INPUT`", "two or more versions → `EXCLUDED_REVISED_INPUT`",
                 "one data-quality tier", "frozen estimator in `analysis/d1_ranking.py`", "No historical price and no outcome is read",
                 "C₀ = P₋₁", "**not eligible**", "Monday-to-Sunday calendar week, US Eastern, that contains the event's day 0",
                 "σ = 4 % at +5 and 8 % at +20", "design effect is an assumed 2.5", "n_T ≥ 644",
                 "counts only, never an outcome", "156 weeks", "conservative if exclusions stay at most 10 %",
                 "Adjusted prices are never read", "total return from the entry open to the exit close", "never re-read to replace it", "`e2-stream-v1`", "seed 20261107",
                 "insider-buyer and supply-chain", "Rule 5 (identity look-ahead)** does not arise forward",
                 "Rule 1 (the G15 route)** does not apply forward",
                 "`sec.edgar.8k_forward`, `tiingo.eod_forward_capture` and `universe.d1_forward_snapshot`",
                 "`blocking_gaps`: G16 and G17", "d1-collector-shadow-observation-proposal-v0.md",
                 "d1-one-filing-run-plan-v0.md", "supersedes them for D1", "It qualifies nothing", "It admits nothing",
                 "applies no DDL, starts no timer, collector or burn-in, and reads no price or outcome",
                 "outside the Dow 30",
                 # pinned after the first review of #1689 (R5 and its notes)
                 "no 2019–2025 D1 price or outcome is read", "It is counted and reported",
                 "Each family's window opens on its own conditions", "**final span**",
                 "both use exactly this span", "a new final span is counted from the fix",
                 "This overrides §5.1, which makes the family HOLD", "Not counting a zero move as an exclusion is a relaxation",
                 "report the count of zero moves", "The assumed paired effect (top quintile minus declare-all)",
                 "the gate is a planning count, not a bound",
                 "for the stock, its sector ETF and SPY alike",
                 "counts only if its ex-date is after the entry session and on or before the exit session",
                 "If a run fails to store a bar, each later scheduled run tries again"):
        assert must in s, must
    assert len(DRAFT["review_notes_carried"]) == 7


def _num(pattern: str) -> tuple[str, ...]:
    m = re.search(pattern, section_10_9())
    assert m, pattern
    return m.groups()


def test_the_power_count_is_the_stated_arithmetic() -> None:
    """Every number of rule 7 is read from the text and recomputed, so an edit to any of them fails here."""
    s5, s20 = (float(x) / 100 for x in _num(r"σ = (\d+) % at \+5 and (\d+) % at \+20"))
    e5, e20 = (float(x) / 100 for x in _num(r"economic threshold, ([\d.]+) % at \+5 and ([\d.]+) % at \+20"))
    (deff,) = (float(x) for x in _num(r"The design effect is an assumed ([\d.]+)\."))
    z_text, tail = _num(r"z = ([\d.]+) \(one-sided ([\d.]+)\)")
    (n_t,) = (int(x) for x in _num(r"that needs n_T ≥ (\d+) at either horizon"))
    f1, f2, share = _num(r"\(([\d,]+) D1-F1 and ([\d,]+) D1-F2 events a year, with a top-quintile share of ([\d.]+)\)")
    w1, w2 = (int(x) for x in _num(r"about (\d+) weeks for D1-F1 and about (\d+) weeks for D1-F2"))
    assert f"σ · √({deff:g} · (1/n_T − 1/n_A))" in section_10_9()
    z = NormalDist().inv_cdf(float(tail))
    assert f"{z:.4f}" == z_text
    share_f = float(share)
    assert "When n_T = n_A / 5" in section_10_9() and share_f == 0.2
    for sigma, effect in ((s5, e5), (s20, e20)):
        assert math.ceil(deff * (1 - share_f) * (z * sigma / effect) ** 2) == n_t
    for per_year, weeks in ((int(f1.replace(",", "")), w1), (int(f2.replace(",", "")), w2)):
        assert math.ceil(n_t / (per_year * share_f) * 52) == weeks
    # the pessimistic case: a top-quintile share of 0.1 takes D1-F2 past the 156-week limit
    low, n_low, w_low = _num(r"At a top-quintile share of ([\d.]+), the readiness plan's pessimistic case, the count is "
                             r"n_T ≥ (\d+) and D1-F2 needs about (\d+) weeks, past the 156-week limit")
    assert math.ceil(deff * (1 - float(low)) * (z * s20 / e20) ** 2) == int(n_low)
    assert round(int(n_low) / (int(f2.replace(",", "")) * float(low)) * 52) == int(w_low) > 156


def _sic_table() -> list[tuple[list[tuple[int, int]], str]]:
    rows = re.findall(r"^\s*\| ([0-9–, ]+) \| (XL[A-Z]+) \|$", section_10_9(), flags=re.MULTILINE)
    out = []
    for codes, etf in rows:
        spans = []
        for part in codes.split(","):
            lo, _, hi = part.strip().partition("–")
            spans.append((int(lo), int(hi or lo)))
        out.append((spans, etf))
    return out


def sic_etf(code: int) -> str | None:
    """The table as the text says it is read: top to bottom, the first matching row wins."""
    assert "The first matching row wins, read top to bottom" in section_10_9()
    for spans, etf in _sic_table():
        if any(lo <= code <= hi for lo, hi in spans):
            return etf
    return None


def test_the_sic_table_maps_known_codes_and_leaves_9000_unmapped() -> None:
    assert len(_sic_table()) == 15
    assert {etf for _, etf in _sic_table()} == {"XLB", "XLC", "XLE", "XLF", "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY"}
    cases = {7372: "XLK", 3674: "XLK", 3571: "XLK", 2834: "XLV", 3841: "XLV", 8731: "XLV", 6021: "XLF", 6311: "XLF",
             6798: "XLRE", 6512: "XLRE", 4911: "XLU", 4924: "XLU", 4922: "XLE", 4610: "XLE", 1311: "XLE", 2911: "XLE",
             5331: "XLP", 5411: "XLP", 2080: "XLP", 2844: "XLP", 5961: "XLY", 3711: "XLY", 7011: "XLY", 3651: "XLY",
             3721: "XLI", 3812: "XLI", 4512: "XLI", 4953: "XLI", 7389: "XLI", 4813: "XLC", 2711: "XLC", 7812: "XLC",
             1040: "XLB", 2821: "XLB", 3312: "XLB", 9995: None, 6770: "XLF",
             # the five carve-outs (first review of #1689, R4)
             6324: "XLV", 1520: "XLY", 1522: "XLY", 1523: "XLI", 1531: "XLY", 3021: "XLY", 7311: "XLC", 5171: "XLE", 5172: "XLE", 5170: "XLP", 6321: "XLF"}
    for code, etf in cases.items():
        assert sic_etf(code) == etf, code
    # the unmapped codes the text states are exactly the codes the table leaves unmapped
    (stated,) = _num(r"Every other code is unmapped: ([0-9–, and]+)\. ")
    spans = [p.strip() for p in stated.replace(" and ", ", ").split(",")]
    stated_set: set[int] = set()
    for part in spans:
        lo, _, hi = part.partition("–")
        stated_set |= set(range(int(lo), int(hi or lo) + 1))
    assert stated_set == {c for c in range(10000) if sic_etf(c) is None}
    assert "makes the event `EXCLUDED_INPUT`, counted under rule 3's one 10 % limit" in section_10_9()
    assert "The table is fixed by this revision, before any forward event is read" in section_10_9()


def test_the_accepted_mismatches_are_named_and_map_as_stated() -> None:
    s = section_10_9()
    assert "**Known mismatches, accepted.**" in s
    for code, etf, held in ((7370, "XLK", "XLC"), (7389, "XLI", "XLF"), (3829, "XLK", "XLV"), (4700, "XLI", "XLY"),
                            (7990, "XLY", "XLC"), (5912, "XLP", "XLV"), (3841, "XLV", "XLI"), (2840, "XLP", "XLB"),
                            (7320, "XLI", "XLF"), (6798, "XLRE", "XLF")):
        assert sic_etf(code) == etf, code
        assert f"({code}, {etf}; " in s and held in s, code
    assert sic_etf(3600) == sic_etf(3670) == "XLK" and "(3600 and 3670, XLK; XLI)" in s


def test_the_statement_names_the_draft_and_the_revision_9_pin() -> None:
    first, *rest = STATEMENT.splitlines()
    assert first == "grid-d0-contract-statement/1"
    lines = dict(ln.split(": ", 1) for ln in rest if ": " in ln and not ln.startswith("The "))
    assert lines["contract"] == "d0-contract-v0" and lines["revision"] == "10" and lines["issue"] == "#1129"
    assert lines["base_body_sha256"] == REVISION_9_BODY_SHA256
    assert "applies_after" not in lines
    assert lines["draft"] == "docs/research/d0-contract-revision-10-draft.json"
    assert lines["draft_sha256"] == hashlib.sha256(DRAFT_PATH.read_bytes()).hexdigest()
    assert '"Park it, go forward"' in STATEMENT and '"Yes, all three"' in STATEMENT
    assert ('operator re-ruling (forward-D1 item 7, sector source), 2026-12-12: "Yes, use SIC codes" '
            "(supersedes the Tiingo sector ruling)") in STATEMENT.splitlines()
    assert "qualifies nothing and admits nothing" in STATEMENT and "no DDL, timer, collector run or burn-in" in STATEMENT


def test_the_frozen_spec_and_signers_are_untouched() -> None:
    assert hashlib.sha256(A.canonical(A.FROZEN_SPEC)).hexdigest() == A.FROZEN_SPEC_SHA256
    assert "D1-F1-FWD" not in A.FROZEN_SPEC["hypotheses"]
    signers = (ROOT / "docs/research/d0-admission/allowed_signers").read_text(encoding="utf-8")
    # Keys are added later by each principal in its own reviewed commit (contract §10.7 rule 4); the draft
    # must not have added any of them, so every key line present must be one the strict parser accepts.
    assert A.parse_signers(ROOT / "docs/research/d0-admission/allowed_signers")[1] == []


def test_no_host_path_or_address_in_the_draft() -> None:
    bad = re.compile(r"grid-svr|gridz4|/data/|/home/|\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b")
    assert not bad.search(DRAFT_PATH.read_text(encoding="utf-8")) and not bad.search(STATEMENT)


def test_rules_are_numbered_once_and_the_sector_ruling_is_carried() -> None:
    s109 = section_10_9()
    for n in range(1, 13):
        assert f"\n{n}. **" in s109, n
        assert f"{n}. {n}." not in s109
    assert '"Yes, use SIC codes"' in s109 and "7657071610" in s109
    assert "supersedes the Tiingo one" in s109
    assert "no paid upgrade and no new timer" in s109
    assert "`d1_edgar_filings.filer_sic`" in s109
    assert "PENDING RULING" not in s109 and "{SECTOR_RULING}" not in s109
    assert any("G16 and G17 as open gaps" in item for item in DRAFT["at_signing_not_in_this_draft"])


# Pinned after the second review of #1689 (R3): every binding number and sentence of §10.9, word for word. A change
# to any of them must fail a test other than the statement's draft sha256.
BINDING = (
    # rule 1
    "A forward event is never read under G15 (revision 9's rule 1 is historical only).",
    # rule 2
    "The burn-in runs at least 61 sessions.",
    ("A family's **final span** is a run of 61 consecutive burn-in sessions with no producer version change among "
     "them, ending at the session being tested."),
    ("The window opens for a family only if its input exclusions over its final span are at most 10 % of its eligible "
    "events in that span."),
    ("is sealed after D of the first session at which a final span meets this limit and rule 5's conditions, so that "
     "session's events are decided before it is sealed."),
    "An event is in a final span, as in a window, by its day 0.",
    ("**What a look reads.** A cell's look reads exactly the window events whose horizon is matured at the look. Its "
     "statistic, its declare-all baseline, its floors and its input and outcome exclusions are all counted over those "
     "events. An event not yet matured at the look is not in the cell, and is never read later."),
    "A scheduled capture that fails or does not run matures nothing; the next one that runs does.",
    "If either cell stops underpowered, the family is HOLD under §5.4 rule 2 from that session.",
    ("An outcome not yet matured is `PENDING` and outside the look (rule 7). Among the events a look reads, a horizon "
     "with a bar still not stored is `UNAVAILABLE` and counts as an outcome exclusion."),
    "**W₀** is the first session after the family's window-open receipt is published.",
    "It reads no outcome and publishes no outcome",
    # rule 3
    ("It is available by D only if the strict replay of its durable-visibility receipts at C = D shows exactly one "
    "version. Clocks 2 and 3 must also be at or before D."),
    "`UNPROVEN`, `AMBIGUOUS` or `INCONSISTENT` → `EXCLUDED_UNKNOWN_AVAILABILITY`",
    "**One limit.** §5.3's 10 % applies to all input exclusions of a cell together",
    # rule 4
    "The first matching row wins, read top to bottom",
    "changes only by a later signed revision",
    # rule 5
    "So the ranking order is strength, then liquidity, then accession.",
    ("If fewer than 100 of the family's events in its final span are read, or strict breakpoints do not exist, the "
    "window does not open for that family and its burn-in continues."),
    # rule 6
    "it is not an exclusion under §5.4 rule 1, because nothing is missing",
    ("A cell's **event weeks** are the distinct event weeks of its matured top-quintile events; events outside the top "
    "quintile do not count toward the 60."),
    # rule 7
    ("A cell is read once, at the first session on which its matured counts meet all three: at least 200 top-quintile "
    "events, at least 60 distinct event weeks of those top-quintile events (rule 6), and power at least 0.5 as above."),
    "The owner registers this trigger for each cell before W₀.",
    ("If a cell's trigger is not met within 156 weeks after W₀, the cell is STOP_UNDERPOWERED and its family is HOLD "
    "under §5.4 rule 2."),
    # rule 8
    ("A horizon's outcome uses every session from the entry session (day +1) through its exit session, for the event's "
    "Tiingo permanent id, its sector ETF (rule 4) and SPY: open, close, dividend and split factor."),
    ("A counted split scales the prices before its ex-date. A counted cash dividend is reinvested at the close of its "
    "ex-date."),
    "Each bar used is the first version stored for its key in `d1_price_bars`, whichever run stored it",
    ("The first scheduled price capture after 20:00 ET on the horizon's last session stores every bar of the span not "
    "yet stored"),
    "until the session of the cell's look. A horizon with any bar of its span still not stored then is `UNAVAILABLE`.",
    ("A company that stops trading before its exit session is `UNAVAILABLE`. These are reported apart from other "
    "outcome exclusions, by cause"),
    "They never decide an event's selection, direction or bucket.",
    ("top quintile minus declare-all, net of 10 bp per side, a block bootstrap by event week (rule 6) and issuer (CIK), "
    "B 10 000, seed 20261107"),
    # rule 9
    "(a) counts toward rule 3's limit; (b) is outside the universe.",
    ("An event is (a) unless the identity run links at least one of its filers to a security in that snapshot. With "
     "several filers, the filers that link must all name one security, and a filer that does not link does not block "
     "the event, as in history (`analysis/d1_universe.py`, co-registrants)."),
    "Filers that link to different securities make the event (a).",
    # the sixth review of #1689: the floor's window, late-stored 8-Ks, the zero move by D
    ("The floor is the median of the 60 sessions' raw close times raw volume ending the session before A (§5.1; a "
     "bar with zero volume counts 0), and it needs all 60 bars available by D. A company with fewer than 60 sessions "
     "with a stored bar by then (a bar with zero volume counts as one), or a window bar that is missing, late, of "
     "unknown availability, revised, or has volume and no positive close, makes the event "
     "input-excluded, counted by that bar's kind (missing input for a short history). Such an event is never below "
     "the floor."),
    ("An 8-K stored after D, by any later collector run, is still an event of its family: it is input-excluded as "
     "late, and counted. So a collector outage shows as late exclusions, not as missing events."),
    # the seventh review of #1689: when a late 8-K is counted; several filers' SIC codes; ambiguous co-registrants
    ("**Counting cutoff.** A window-open test counts the 8-Ks stored by the time its receipt is sealed, and a look "
     "counts those stored by the look. An 8-K stored later is reported, and changes neither. A window-open receipt is "
     "never sealed at a session whose scheduled collector run failed or did not run."),
    ("When several filers link, their SIC codes must map to one ETF; codes that map to different ETFs make the event "
     "`EXCLUDED_INPUT`, counted as an unmapped SIC."),
    ("A filer whose link is ambiguous (more than one security, or more than one share class) makes the event (a), as "
     "in history."),
    ("A bar or filing stored and receipted before D is available by D, whenever it was retrieved. That includes "
     "warm-up bars and older listing filings loaded before the window opens."),
    "every read event has every input proven by D (rule 3), and every other event is classed by rule 9's order.",
    # rule 10
    "`window`: `{\"forward_from\": W₀}`, from the window-open receipt;",
    "`scope`: `forward_from`;",
    "`judged_historical_d1`: false;",
    "`blocking_gaps`: G16 and G17.\n",
    # pinned after the third review of #1689 (R1-R3 and its notes)
    "Each must be at a producer version the independent reviewer has qualified (§10.7).",
    "The family's forward window runs from W₀ with no end date.",
    ("**Window membership.** An event is in the family's window if its day 0 is W₀ or later, whenever it was "
     "accepted. An event whose day 0 is before W₀ is never in a look."),
    "The receipt producer must be one the independent reviewer has qualified.",
    "A bar or filing stored and receipted before D is available by D, whenever it was retrieved.",
    "of every kind: late, unknown availability, revised, missing input, rule 9's (a).",
    "The historical hypotheses D1-F1 and D1-F2 stay parked at HOLD. Their holdout stays unopened",
    ("The sector of a forward event is read from the SIC code in the event's own 8-K header (EDGAR's \"STANDARD "
     "INDUSTRIAL CLASSIFICATION\" for the filer whose security the identity run links, rule 9)."),
    "part of the row's version, and proven by D like every input.",
    ("A header with no SIC code for that filer, or a SIC code the table below does not map, makes the event "
     "`EXCLUDED_INPUT`"),
    ("The event's excess return is its return minus the return of that ETF over the same span, and SPY-relative is "
     "reported alongside"),
    "from the strengths of that family's read events in its final span (rule 2).",
    "They are sealed in the window-open receipt and bind every forward event of the family.",
    ("Session u's daily return is (close_u + div_u) / (close_{u−1} / split_u) − 1, where div_u is its cash dividend "
     "per share and split_u its split factor, new shares per old share (0 and 1 when there is none), so a split or a "
     "dividend counts on its ex-date."),
    ("Each input close is adjusted back from day 0: day 0's adjusted close is its raw close C₀, and each earlier "
     "session's adjusted close is the next session's adjusted close divided by one plus that next session's daily "
     "return."),
    ("The day-0 move C₀ / P₋₁ − 1, the 60-session volatility, the strengths given to `analysis/d1_ranking.py` and "
     "rule 6's zero-move test all use these adjusted closes, for the burn-in's breakpoints and every window event "
     "alike. Liquidity is each session's raw close times its raw volume."),
    "(C₀ = P₋₁ on rule 5's adjusted closes, the move rounded to 10 decimal places)",
    # the fifth review of #1689: revision 9's rule 4 on the forward window
    ("**Order.** Each event gets one class, in this order: (b); below the floor, measured only on bars available by "
     "D (rule 3); not eligible (rule 6's zero move, measured on closes available by D); read; any other event is "
     "input-excluded: (a), late, unknown "
     "availability, revised, missing input, or a missing or unmapped SIC, each counted by kind. An event whose floor "
     "cannot be measured on bars available by D is input-excluded, not below the floor."),
    ("**Denominator.** A cell's eligible events are its read events plus its input-excluded events. Rule 2's "
     "window-open test and the cell's input and outcome 10 % tests (§5.3, counted separately) use that denominator. "
     "The declare-all baseline is the cell's read events."),
    ("**Per cell.** Each cell counts over its own look's events (rule 7). Rule 4's sentence that a family's input "
     "exclusions are the same in both of its horizon cells does not apply forward."),
    ('Forward, "the event\'s price request" is the input bars read by D: from the first bar of the 60-session '
     "volatility window through day 0."),
    ("A version change takes effect on the first session its version runs; that session may begin a span but not "
     "continue one."),
    "A capture that stores only some bars has run; a bar it did not store is missing (rule 8).",
    "still makes the event `EXCLUDED_INPUT`; §5.1 says nothing of a zero move.",
    ("An event's +h exit session is day +h, so the +5 horizon runs from the entry open on day +1 to the close of "
     "day +5. A horizon is matured once the first scheduled price capture after 20:00 ET on its exit session has run "
     "(rule 8). The trigger counts only matured horizons whose outcome bars are all stored; a horizon still missing a "
     "bar is not counted. A look is taken after the scheduled capture of its session has run."),
    "A family's verdict under §5.4 is taken when its second cell is read or stops.",
    ("It counts as stored once that version has its retrieval and durable-visibility receipts, and a later version "
     "never replaces it, even when the first has none yet."),
    "a later version is reported, not used.",
    "The rule is reviewed code, fixed before W₀.",
    "Other price feeds are not inputs to forward D1.",
    "**Rule 2 (listing venue)** applies to every forward event.",
    "adds D1-F1-FWD and D1-F2-FWD before W₀.",
    "It admits nothing. §8 and the G14 verifier apply in full to D1-F1-FWD and D1-F2-FWD",
    "D1-F1 and D1-F2 are left as they are.",
)


def test_every_binding_number_and_sentence_is_pinned() -> None:
    s = section_10_9()
    for must in BINDING:
        assert s.count(must) == 1, must


RULE_TOPICS = {2: "Burn-in, then the window", 3: "Inputs, receipts and exclusions", 4: "Sector (closes the sector gap",
               5: "Tier and breakpoints", 6: "Zero day-0 move and event weeks", 7: "Power gate and the one look",
               8: "Outcome prices", 9: "Revision 9's rules on the forward window"}
POINTERS = {"§5.1 outcome": {4}, "§5.1 variants": {6}, "§5.1 ranking bucket": {5}, "§5.2 forward": {2},
            "§5.3 floor": {6}, "§5.3 power gate": {7}, "§5.3 exclusions": {3, 8}, "§5.4 rule 1": {9},
            "§9 gaps G16 and G17": {2, 4}}


def test_every_pointer_outside_10_9_lands_on_its_topic() -> None:
    s = section_10_9()
    for n, topic in RULE_TOPICS.items():
        assert f"\n{n}. **{topic}" in s, n
    found = {}
    for c in DRAFT["changes"]:
        if c["section"] == "§10.9 (new)":
            continue
        refs = {int(x) for x in re.findall(r"§10\.9 rule (\d+)", c["replacement"])}
        if refs:
            found[c["section"]] = refs
    assert found == POINTERS


def test_the_new_gap_rows_are_exact() -> None:
    applied = rev10()
    assert ("| G16 | No forward D1 inputs with durable visibility: no forward stores, no receipt tables, no producers "
            "| every forward D1 admission (D1-F1-FWD, D1-F2-FWD) |") in applied
    assert ("| G17 | No sector as of A for the D1 universe (`analysis/sector_map` is current and curated, not dated) "
            "| every forward D1 outcome |") in applied
    assert "closed when the collector that stores it is qualified |" in applied


# The whole binding text of the draft: every anchored change, §10.9 included. Any edit to it, however small, must
# be made here too, on purpose. The semantic pins above say what each sentence means; this says nothing else moved.
CHANGES_SHA256 = "9da84def90e83be1266a13c211d2991200e67788f1705da4a63925ae96741f53"


def test_the_whole_binding_text_is_pinned() -> None:
    blob = json.dumps(DRAFT["changes"], ensure_ascii=False, sort_keys=True).encode()
    assert hashlib.sha256(blob).hexdigest() == CHANGES_SHA256


SIC_TABLE = [
    ("2830–2836, 3840–3851, 5122, 6324, 8000–8099, 8731", "XLV"),
    ("2840–2844, 5331, 5400–5499, 5912", "XLP"),
    ("3570–3579, 3661–3679, 3820–3839, 7370–7379", "XLK"),
    ("1520–1522, 1531, 3021, 3630–3639, 3651, 3710–3716", "XLY"),
    ("2700–2799, 4800–4899, 7311, 7800–7899", "XLC"),
    ("1200–1399, 2900–2999, 4610–4619, 4922–4923, 5171–5172", "XLE"),
    ("3812, 4950–4959", "XLI"),
    ("4900–4999", "XLU"),
    ("6500–6553, 6798", "XLRE"),
    ("6000–6799", "XLF"),
    ("0100–0999, 2000–2199, 5100–5199", "XLP"),
    ("1000–1099, 1400–1499, 2400–2499, 2600–2699, 2800–2899, 3000–3099, 3200–3399", "XLB"),
    ("3600–3699, 3800–3899", "XLK"),
    ("2200–2399, 2500–2599, 3100–3199, 3900–3999, 5200–5999, 7000–7299, 7500–7599, 7900–7999, 8200–8299", "XLY"),
    (("1500–1799, 3400–3569, 3580–3599, 3700–3799, 4000–4799, 5000–5099, 7300–7369, 7380–7499, 7600–7699, "
     "8100–8199, 8300–8999"), "XLI"),
]


def test_the_sic_table_is_pinned_row_for_row_in_order() -> None:
    rows = re.findall(r"^\s*\| ([0-9–, ]+) \| (XL[A-Z]+) \|$", section_10_9(), flags=re.MULTILINE)
    assert rows == SIC_TABLE


def test_the_statement_is_pinned_line_for_line() -> None:
    draft_sha = hashlib.sha256(DRAFT_PATH.read_bytes()).hexdigest()
    raw = STATEMENT_PATH.read_bytes()  # the operator signs bytes: LF line ends, one final newline
    assert b"\r" not in raw and raw.endswith(b"\n") and not raw.endswith(b"\n\n")
    assert STATEMENT.splitlines() == [
        "grid-d0-contract-statement/1",
        "contract: d0-contract-v0",
        "revision: 10",
        "issue: #1129",
        'operator ruling (historical D1), 2026-12-12: "Park it, go forward"',
        'operator ruling (forward-D1 plan items 2, 7 and 8), 2026-12-12: "Yes, all three"',
        ('operator re-ruling (forward-D1 item 7, sector source), 2026-12-12: "Yes, use SIC codes" (supersedes the '
        "Tiingo sector ruling)"),
        f"base_body_sha256: {REVISION_9_BODY_SHA256}",
        "draft: docs/research/d0-contract-revision-10-draft.json",
        f"draft_sha256: {draft_sha}",
        ("The operator approves applying this draft to the signed revision 9 contract body named above and pinning the "
        "result, once an independent reviewer session (contract section 10.7) has accepted the draft at an exact "
        "head. This signature qualifies nothing and admits nothing, and it approves no DDL, timer, collector run or "
        "burn-in."),
    ]
    assert REVISION_9_BODY_SHA256 == "ef7c3ff5830d0ee6322991cc509833009b8ad66ad29f8d355ef488cf15072590"
