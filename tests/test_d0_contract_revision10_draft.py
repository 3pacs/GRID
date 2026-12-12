"""The D0 contract revision 10 draft (D1 on the forward window).

Revision 10 is a set of anchored replacements against the signed revision 9 body (pinned). These tests check that
it applies mechanically, changes only what it names, only adds text to §5 and §9, leaves every other section
untouched, and that the statement the operator signs names this exact draft and the revision 9 pin. Applying it is a
separate commit after the operator's signature and an independent reviewer's ACCEPT (§10.7).
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from pathlib import Path
from statistics import NormalDist

from analysis import d0_admission as A
from analysis import d0_manifest as M

ROOT = Path(__file__).resolve().parents[1]
FILE = (ROOT / M.CONTRACT_PATH).read_text(encoding="utf-8").replace("\r\n", "\n")
R9_APPLIED = json.loads((ROOT / "docs/research/d0-contract-revision-9.applied.json").read_text(encoding="utf-8"))
DRAFT_PATH = ROOT / "docs/research/d0-contract-revision-10-draft.json"
DRAFT = json.loads(DRAFT_PATH.read_text(encoding="utf-8"))
STATEMENT = (ROOT / "docs/research/d0-contract-revision-10.statement").read_text(encoding="utf-8")
FILL = {"{SIGNED_AT}": "2099-06-30", "{REVIEWED_HEAD}": "1" * 8, "{OPERATOR_SIG_SHA256}": "1" * 64}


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
    return apply(rev9(), DRAFT, FILL)


def between(text: str, start: str, end: str) -> str:
    return text[text.index(start): text.index(end)]


def section_10_9() -> str:
    return between(rev10(), "### 10.9 Revision 10", "<!-- D0-CONTRACT-BODY-END -->")


def test_the_draft_names_its_base_and_is_unsigned() -> None:
    assert DRAFT["status"] == "DRAFT_UNSIGNED" and DRAFT["base_revision"] == 9
    assert DRAFT["base_body_sha256"] == M.D0_CONTRACT_BODY_SHA256 == M.body_sha256(M.contract_body(FILE))
    assert DRAFT["base_body_sha256"] == R9_APPLIED["body_sha256"] and R9_APPLIED["revision"] == 9
    assert DRAFT["base_applied_record"] == "docs/research/d0-contract-revision-9.applied.json"
    assert set(DRAFT["placeholders"]) == set(FILL)


def test_it_applies_to_the_signed_revision_9_body() -> None:
    out = rev10()
    assert out.count("<!-- D0-CONTRACT-BODY-BEGIN -->") == 1 and out.count("<!-- D0-CONTRACT-BODY-END -->") == 1
    assert not re.search(r"\{(SIGNED_AT|REVIEWED_HEAD|OPERATOR_SIG_SHA256)\}", out)
    for v in R9_APPLIED["filled_at_signing"].values():  # revision 9's signing record survives
        assert v in out


def test_the_header_records_both_signatures() -> None:
    out = rev10()
    assert "v0 (revision 10 owner-signed 2099-06-30; revision 9 owner-signed 2026-12-12)" in out.splitlines()[0]
    assert ("**revision 10 signed by the research owner 2099-06-30** (§10.9); revision 9 was signed 2026-12-12 (§10.8), "
            "revision 8 on 2026-12-08 (§10.7), revision 7 on 2026-11-26 (§10.6) and revision 6 on 2026-11-14 (§10.5), "
            "all superseded.") in out
    assert "**Revision 9 signed 2026-12-12**" in out and "**Revision 10 signed 2099-06-30**" in out
    assert "The research owner signed revision 10 of this body on 2099-06-30; it supersedes revision 9, signed 2026-12-12\n" in out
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
                 "σ = 4 % at +5 and 8 % at +20", "design effect is a conservative 2.5", "n_T ≥ 644",
                 "counts only, never an outcome", "156 weeks", "conservative if exclusions stay at most 10 %",
                 "Adjusted prices are never read", "total return from the entry open to the exit close", "never re-read to replace", "`e2-stream-v1`", "seed 20261107",
                 "insider-buyer and supply-chain", "Rule 5 (identity look-ahead)** does not arise forward",
                 "Rule 1 (the G15 route)** does not apply forward",
                 "`sec.edgar.8k_forward`, `tiingo.eod_forward_capture` and `universe.d1_forward_snapshot`",
                 "`blocking_gaps`: G16 and G17", "d1-collector-shadow-observation-proposal-v0.md",
                 "d1-one-filing-run-plan-v0.md", "supersedes them for D1", "It qualifies nothing", "It admits nothing",
                 "applies no DDL, starts no timer, collector or burn-in, and reads no price or outcome",
                 "outside the Dow 30"):
        assert must in s, must
    assert len(DRAFT["review_notes_carried"]) == 7


def test_the_power_count_is_the_stated_arithmetic() -> None:
    z = NormalDist().inv_cdf(0.9875)
    assert f"{z:.4f}" == "2.2414"
    for sigma, effect in ((0.04, 0.005), (0.08, 0.01)):
        assert math.ceil(2.5 * (1 - 0.2) * (z * sigma / effect) ** 2) == 644
    for per_year, weeks in ((4653, 36), (1716, 98)):
        assert math.ceil(644 / (per_year * 0.2) * 52) == weeks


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
             1040: "XLB", 2821: "XLB", 3312: "XLB", 9995: None, 6770: "XLF"}
    for code, etf in cases.items():
        assert sic_etf(code) == etf, code
    unmapped = [c for c in range(100, 9000) if sic_etf(c) is None]
    assert set(unmapped) == set(range(1100, 1200)) | set(range(1800, 2000)) | set(range(6800, 7000)) | set(range(7700, 7800))


def test_the_statement_names_the_draft_and_the_revision_9_pin() -> None:
    first, *rest = STATEMENT.splitlines()
    assert first == "grid-d0-contract-statement/1"
    lines = dict(ln.split(": ", 1) for ln in rest if ": " in ln and not ln.startswith("The "))
    assert lines["contract"] == "d0-contract-v0" and lines["revision"] == "10" and lines["issue"] == "#1129"
    assert lines["base_body_sha256"] == M.D0_CONTRACT_BODY_SHA256
    assert "applies_after" not in lines
    assert lines["draft"] == "docs/research/d0-contract-revision-10-draft.json"
    assert lines["draft_sha256"] == hashlib.sha256(DRAFT_PATH.read_bytes()).hexdigest()
    assert '"Park it, go forward"' in STATEMENT and '"Yes, all three"' in STATEMENT
    assert "qualifies nothing and admits nothing" in STATEMENT and "no DDL, timer, collector run or burn-in" in STATEMENT


def test_the_frozen_spec_and_signers_are_untouched() -> None:
    assert hashlib.sha256(A.canonical(A.FROZEN_SPEC)).hexdigest() == A.FROZEN_SPEC_SHA256
    assert "D1-F1-FWD" not in A.FROZEN_SPEC["hypotheses"]
    signers = (ROOT / "docs/research/d0-admission/allowed_signers").read_text(encoding="utf-8")
    assert not [ln for ln in signers.splitlines() if ln.strip() and not ln.startswith("#")]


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
