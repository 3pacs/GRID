"""G3 registration (GRID#1129): the sealed universe run, its two inputs and the typed G3 closure.

These tests read committed files only (no network, no database, no price file). They hold the manifest entries for
``tiingo.eod_incl_delisted`` and ``universe.liquid_us_equity_pit`` to their receipts, check that the receipts agree
with each other and with the G2 rows the run read, that the run was the pinned builder at the merged commit, that
no receipt carries a price-derived value beyond membership counts, and that the G3 closure verifies while both
inputs stay below ADMITTED.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date
from pathlib import Path

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M
from analysis import d1_universe as D

ROOT = Path(__file__).resolve().parents[1]
REC = ROOT / "docs" / "research" / "d0-receipts"
TIINGO, UNIVERSE = "tiingo.eod_incl_delisted", "universe.liquid_us_equity_pit"
RUN_REVISION = "7305013cb2dbc69bd09210e280d823c3ab7098e3"
#: The builder's dependencies as they were at RUN_REVISION (``git show 7305013c:<path> | sha256sum``).
DEPENDENCIES_AT_RUN = {
    "analysis/cross_section_factory.py": "fa28a9a2e53ebb6c4436d5e54c1ff0c280dea8287e50374f163b1c8cd12558ae",
    "analysis/smallcap_universe.py": "fc509f81786788439b58361cc39e49529b4529a41cbb80b93f77553c1080c5c1",
    "intelligence/people_events_pipeline/rules.py": "b3d6b86c4dda5cc5ed5f7c1a3d59be2b8137f1d28c00d48adbdf9439a50d0167",
}
PINNED_MODULE = "4ef3ac453b4f70ec42978697d058236a899c5d7b2ec7015c7ee8ba1951b6b8e5"


def _json(name: str) -> dict:
    return json.loads((REC / name).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def manifest() -> dict:
    return json.loads((ROOT / M.MANIFEST_PATH).read_text(encoding="utf-8"))


def _entry(manifest: dict, iid: str) -> dict:
    hits = [i for i in manifest["inputs"] if i["id"] == iid]
    assert len(hits) == 1
    return hits[0]


@pytest.fixture(scope="module")
def receipt() -> dict:
    return _json("g3_universe.result.json")


@pytest.fixture(scope="module")
def summary() -> dict:
    return _json("g3_universe_summary.result.json")


@pytest.fixture(scope="module")
def store() -> dict:
    return _json("g3_tiingo_store.result.json")


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_manifest_validates(manifest: dict) -> None:
    assert M.validate(manifest, repo_root=ROOT) == []


@pytest.mark.parametrize("iid", [TIINGO, UNIVERSE])
def test_inputs_are_the_frozen_d1_inputs_and_stay_unreviewed(manifest: dict, iid: str) -> None:
    for hid in ("D1-F1", "D1-F2"):
        assert iid in A.FROZEN_SPEC["hypotheses"][hid]["required_inputs"]
        assert "G3" in A.FROZEN_SPEC["hypotheses"][hid]["blocking_gaps"]  # the frozen spec is untouched
    e = _entry(manifest, iid)
    assert e["track"] == "D1" and e["admission_status"] == "CANDIDATE_UNREVIEWED"


@pytest.mark.parametrize("iid", [TIINGO, UNIVERSE])
def test_only_admission_first_availability_and_clock4_remain(manifest: dict, iid: str) -> None:
    assert A.input_errors(_entry(manifest, iid), ROOT) == [
        f"{iid}: required input is not ADMITTED",
        f"{iid}: first-availability receipt: not a file receipt (needs {{path, sha256}}; a string is not a receipt)",
        f"{iid}: durable visibility applies but is not qualified"]


def test_every_receipt_verifies(manifest: dict) -> None:
    u = _entry(manifest, UNIVERSE)["receipts"]
    assert A.file_receipt_errors({"path": u["detail_snapshot"], "sha256": u["detail_receipt_sha256"]}, ROOT, "d") == []
    assert u["receipt_script_sha256"] == _sha(REC / "g3_universe_receipt.py")
    assert u["identity_export_script_sha256"] == _sha(REC / "g3_security_master_export.py")
    for iid in (TIINGO, UNIVERSE):
        rec = _entry(manifest, iid)["receipts"]
        assert A.query_receipt_errors(rec, ROOT, iid) == []
        assert (ROOT / rec["exclusions"]).is_file()


def test_g3_closure_verifies(manifest: dict) -> None:
    gap = next(g for g in manifest["gaps"] if g["id"] == "G3")
    day = date(2026, 12, 11)
    sha, errs = A.gap_closure_errors("G3", gap, ROOT, admitted_on=day, today=day)
    assert errs == [] and sha == gap["closure"]["evidence"]["sha256"]
    body = json.loads((ROOT / gap["closure"]["evidence"]["path"]).read_text(encoding="utf-8"))
    for n, rec in enumerate(body["evidence"]):
        assert A.file_receipt_errors(rec, ROOT, f"evidence[{n}]") == []
    assert body["gap_text"] == gap["text"]


def test_the_run_was_the_pinned_builder_at_the_merged_commit(receipt: dict, summary: dict) -> None:
    assert summary["code"]["module_sha256"] == receipt["run"]["module_sha256"] == PINNED_MODULE
    assert summary["code"]["revision"] == receipt["run"]["revision"] == RUN_REVISION
    assert _sha(ROOT / "analysis" / "d1_universe.py") == PINNED_MODULE  # the module is unchanged since the run
    run = (REC / "g3_universe_run.sh").read_text(encoding="utf-8")
    assert f"REV={RUN_REVISION}" in run and f"PIN={PINNED_MODULE}" in run
    assert receipt["run"]["summary_sha256"] == _sha(REC / "g3_universe_summary.result.json")
    assert receipt["run"]["universe_jsonl_sha256"] == summary["universe_jsonl_sha256"]
    assert summary["schema"] == D.SCHEMA and summary["calendar"] == f"pinned XNYS: {D.CALENDAR[0][1]}"
    assert summary["rule"]["floor_usd"] == D.FLOOR_USD and summary["rule"]["window_sessions"] == D.WINDOW_SESSIONS


def test_the_run_read_the_registered_g2_rows(summary: dict, manifest: dict) -> None:
    g2 = _json("g2_edgar_acceptance.result.json")
    assert summary["inputs"]["events_sha256"] == g2["reconciliation"]["rows_sha256"]
    assert summary["inputs"]["events_sha256"] == _entry(manifest, "sec.edgar.8k_acceptance")["coverage"]["rows_sha256"]
    # every accepted G2 row is an event or a counted skip
    assert summary["events"] + sum(summary["rows_skipped"].values()) == g2["reconciliation"]["accepted"]
    fam = g2["rows"]["by_family_and_window"]
    d1_rows = sum(n for k, n in fam.items() if k.startswith("D1-"))
    assert summary["events"] + summary["rows_skipped"]["form_8k_a"] >= d1_rows > summary["events"]


def test_counts_agree_across_receipts(receipt: dict, summary: dict, manifest: dict, store: dict) -> None:
    for k in ("events", "members", "by_status"):
        assert receipt[k] == summary[k]
    assert sum(receipt["by_status"].values()) == receipt["events"]
    assert receipt["by_status"]["MEMBER"] == receipt["members"]
    assert set(receipt["by_status"]) <= set(D.STATUSES)
    cells = summary["by_family_window_status"]
    assert sum(sum(v.values()) for v in cells.values()) == receipt["events"]
    years = receipt["by_acceptance_year_family_status"]
    assert sorted(years) == [str(y) for y in range(2012, 2026)]
    assert sum(n for y in years.values() for f in y.values() for n in f.values()) == receipt["events"]
    for w, row in receipt["by_window_status"].items():
        total = sum(row.values())
        for st, n in row.items():
            assert receipt["share_of_window_events"][w][st] == round(n / total, 6)
    assert sum(receipt["per_cik_reasons"].values()) >= receipt["events"]
    ident = receipt["identity"]
    assert ident["resolved_events"] <= receipt["per_cik_reasons"]["RESOLVED"]  # co-registrants resolve per CIK
    resolved = sum(n for st, n in receipt["by_status"].items()
                   if st in ("MEMBER", "BELOW_FLOOR", "INSUFFICIENT_HISTORY", "MISSING_BAR", "BAD_BAR"))
    assert ident["resolved_events"] == resolved
    for key in ("acquirer_residual_ticker_not_held_at_a_by_status",):
        split = ident["acquirer_residual_by_status_and_claim_start"]
        for st, n in ident[key].items():
            assert sum(split[st].values()) == n
    for st, n in ident["acquirer_residual_nor_on_s_by_status"].items():
        assert n <= ident["acquirer_residual_ticker_not_held_at_a_by_status"][st]
    for st, n in ident["stale_tail_other_holder_on_s_by_status"].items():
        assert n <= ident["stale_tail_other_holder_during_file_life_by_status"][st]
    # the store and the run agree on the panel
    assert receipt["inputs"]["companies_with_price_files"] == summary["inputs"]["panel_price_files"]
    assert summary["inputs"]["panel_price_files"] == store["included_with_prices"] - store["included_with_prices_never_traded"]
    assert summary["inputs"]["panel_generation"] == store["generation"]
    assert summary["inputs"]["store_pull"]["vintage"] == store["fetch"]["vintage"] == "2026-11-19"
    assert summary["inputs"]["identifiers_sha256"] == receipt["inputs"]["identifiers_sha256"]
    t = _entry(manifest, TIINGO)
    assert t["coverage"]["price_vintage"] == "2026-11-19" and "2026-11-19" in t["provider"]
    assert t["coverage"]["company_list_sha256"] == summary["inputs"]["meta_sha256"]
    assert t["coverage"]["included_without_price_files"] == store["included_without_prices"]
    u = _entry(manifest, UNIVERSE)
    for k in ("events", "members", "by_status"):
        assert u["coverage"][k] == receipt[k]
    assert u["coverage"]["universe_jsonl_sha256"] == summary["universe_jsonl_sha256"]
    assert u["coverage"]["rows_skipped"] == summary["rows_skipped"]
    for cell, v in u["coverage"]["by_family_and_window"].items():
        assert v["events"] == sum(cells[cell].values()) and v["MEMBER"] == cells[cell].get("MEMBER", 0)


def test_d1_status_drops_g3_and_names_the_three_unqualified_clocks(manifest: dict) -> None:
    # The refusal and identity questions were ruled (2026-12-11/12) and historical D1 was parked as HOLD
    # (2026-12-12): the blocking head is unchanged and the park follows it.
    status = {h["id"]: h.get("status") for h in manifest["hypotheses"]}
    assert status["D1-F1"] == status["D1-F2"]
    head, _, tail = status["D1-F1"].partition("; historical: ")
    assert head == (
        "BLOCKED: G14,G15; inputs sec.edgar.8k_acceptance, tiingo.eod_incl_delisted and "
        "universe.liquid_us_equity_pit clock 4 (durable visibility) unqualified")
    assert tail.startswith("HOLD, parked (operator 2026-12-12") and "not yet ruled" not in status["D1-F1"]


_PRICE_KEY = re.compile(r"close|volume|return|outcome|dollar|price_level|median", re.IGNORECASE)


def _keys(obj: object) -> list[str]:
    if isinstance(obj, dict):
        return [k for k in obj] + [k2 for v in obj.values() for k2 in _keys(v)]
    if isinstance(obj, list):
        return [k for v in obj for k in _keys(v)]
    return []


def _numbers(obj: object, path: str = "") -> list[tuple[str, object]]:
    if isinstance(obj, dict):
        return [x for k, v in obj.items() for x in _numbers(v, f"{path}/{k}")]
    if isinstance(obj, list):
        return [x for n, v in enumerate(obj) for x in _numbers(v, f"{path}[{n}]")]
    return [(path, obj)] if isinstance(obj, (int, float)) and not isinstance(obj, bool) else []


def test_no_receipt_carries_a_price_derived_value(receipt: dict, summary: dict, store: dict) -> None:
    export = _json("g3_security_master_export.result.json")
    for body in (receipt, store, export):
        assert [k for k in _keys(body) if _PRICE_KEY.search(k)] == []
    # #1636 review note 3: values too, not only key names. Every number is an integer (a type check: it does not
    # prove the integer is a count), except, in the receipt only, the window shares (fractions of events) and, in
    # the summary only, the rule's floor (#1637 review note 2).
    allowed = {"receipt": lambda path, v: path.startswith("/share_of_window_events/") and 0 <= v <= 1,
               "summary": lambda path, v: path == "/rule/floor_usd"}
    for name, body in (("receipt", receipt), ("store", store), ("export", export), ("summary", summary)):
        for path, v in _numbers(body):
            if isinstance(v, float):
                assert name in allowed and allowed[name](path, v), (name, path)
    # the summary's only such key is the rule's own description of the measure
    assert [k for k in _keys(summary) if _PRICE_KEY.search(k)] == ["dollar_volume"]
    assert isinstance(summary["rule"]["dollar_volume"], str)
    assert "no price file" in receipt["reads"]


def test_the_closure_states_the_receipts_numbers(receipt: dict, store: dict) -> None:
    body = _json("g3_closure.json")
    text = body["closes"] + " ".join(body["does_not"])
    ident = receipt["identity"]
    sw = receipt["share_of_window_events"]
    assert f"{receipt['events']:,}" in text and f"{receipt['members']:,}" in text
    assert f"{receipt['by_status']['BELOW_FLOOR']:,}" in text
    assert f"{store['included']:,} included companies, {store['included_without_prices']:,}" in text
    assert f"{sw['development']['NO_PRICE_FILE_AT_A'] * 100:.1f} % of development" in text
    assert f"{sw['holdout']['NO_PRICE_FILE_AT_A'] * 100:.1f} % of holdout" in text
    refused = {w: (1 - sw[w]["MEMBER"] - sw[w]["BELOW_FLOOR"]) * 100 for w in sw}
    assert f"{refused['development']:.1f} % of development events and {refused['holdout']:.1f} % of holdout" in text
    assert f"{ident['acquirer_residual_by_status_and_claim_start']['MEMBER']['claim_began_0_30_days_before_file_end']} member events" in text
    assert f"{ident['stale_tail_other_holder_on_s_by_status']['MEMBER']:,} member events" in text
    assert f"{receipt['by_status']['MULTIPLE_SHARE_CLASSES']:,} events" in text
    years = receipt["store_limited_by_year"]
    assert f"from {years['2012']['NO_PRICE_FILE_AT_A']:,} in 2012 to {years['2025']['NO_PRICE_FILE_AT_A']:,} in 2025" in text
    msc = receipt["multiple_share_classes_by_year"].values()
    assert f"{min(msc)}-{max(msc)} a year" in text


def test_no_price_refusals_are_attributed_only_as_far_as_measured(receipt: dict, store: dict, manifest: dict) -> None:
    """#1635 reviews 1 and 2: the receipt's count is described as computed, and as neither a bound nor a cause."""
    measured = sum(receipt["coverage"]["no_price_file_and_only_unpriced_companies_under_the_ciks_tickers_by_year"].values())
    refused = receipt["by_status"]["NO_PRICE_FILE_AT_A"]
    assert measured < refused
    no_panel = store["included_without_prices"] + store["included_with_prices_never_traded"]
    body = _json("g3_closure.json")
    t = _entry(manifest, TIINGO)["missingness"]
    u = _entry(manifest, UNIVERSE)["notes"]
    for text in (" ".join(body["does_not"]), t, u):
        assert f"{measured:,} of" in text and "neither a bound nor an attribution" in text
        assert "by ticker string, without dates" in text
        assert f"{refused:,}" in text
        assert "lower bound" not in text and f"at least {measured:,}" not in text
        assert "because Tiingo" not in text and "undercounted" not in text  # no claim beyond what is measured
    for text in (" ".join(body["does_not"]), t):
        assert f"{no_panel:,} have no panel file" in text
        assert f"other {refused - measured:,}" in text


def test_the_universe_notes_state_the_receipts_numbers(receipt: dict) -> None:
    from analysis.d0_manifest import MANIFEST_PATH
    m = json.loads((ROOT / MANIFEST_PATH).read_text(encoding="utf-8"))
    notes = _entry(m, UNIVERSE)["notes"]
    ident = receipt["identity"]
    split = ident["acquirer_residual_by_status_and_claim_start"]["MEMBER"]
    assert f"{ident['acquirer_residual_ticker_not_held_at_a_by_status']['MEMBER']:,} member events" in notes
    assert f"{split['claim_began_over_400_days_before']:,} by a claim begun more than 400 days" in notes
    assert f"{split['claim_began_31_400_days_before']:,} by one begun 31-400 days" in notes
    assert f"{split['claim_began_0_30_days_before_file_end']} by one begun within 30 days" in notes
    assert f"{ident['stale_tail_other_holder_on_s_by_status']['MEMBER']:,} member events have another entity" in notes
    assert f"{ident['resolved_events_with_overlapping_rows_on_s_or_a_by_status']['MEMBER']:,} member events belong" in notes


def test_the_closure_leaves_the_exclusion_rule_and_identity_look_ahead_open(manifest: dict) -> None:
    """#1635 review notes 2 and 3: neither is settled by closing G3."""
    does_not = " ".join(_json("g3_closure.json")["does_not"])
    assert "section 5.4 rule 1" in does_not and "ruled before any look" in does_not
    assert "identity look-ahead" in does_not and "5.1 and 7.7" in does_not
    assert "ruling on the identity rules' use of later data" in \
        _entry(manifest, UNIVERSE)["clocks"]["durable_visibility"]["reason"]


def test_the_identity_export_is_the_one_the_run_read(summary: dict, manifest: dict) -> None:
    exp = _json("g3_security_master_export.result.json")
    assert exp["file_sha256"] == summary["inputs"]["identifiers_sha256"]
    assert exp["script_sha256"] == _sha(REC / "g3_security_master_export.py")
    u = _entry(manifest, UNIVERSE)["receipts"]
    assert A.file_receipt_errors({"path": u["identity_export_snapshot"], "sha256": u["identity_export_receipt_sha256"]},
                                 ROOT, "export") == []
    rows = exp["rows"]
    assert (f"{rows['security_master']:,} security_master rows, {rows['security_identifiers_cik']:,} CIK and "
            f"{rows['security_identifiers_ticker']:,} ticker identifier rows") in u["source_version"]


def test_the_tiingo_and_universe_text_states_the_store_and_status_numbers(manifest: dict, store: dict,
                                                                          receipt: dict) -> None:
    """#1635 review 2 note 4: the remaining figures in the entries' text are tied to the receipts."""
    t = _entry(manifest, TIINGO)
    assert f"{store['price_files_cut']:,} files cut, {store['rows_cut_outside_traded_life']:,} rows" in t["notes"]
    assert f"({store['included_active_without_prices']} of them active)" in t["missingness"]
    assert f"{store['price_files_with_a_blank_price']} price files carry a blank price " \
           f"({store['rows_with_a_blank_price']:,} rows)" in t["missingness"]
    assert f"{receipt['by_status']['MISSING_BAR']:,} events were refused" in t["missingness"]
    assert "BAD_BAR" not in receipt["by_status"]
    miss = _entry(manifest, UNIVERSE)["missingness"]
    names = {"NO_PRICE_FILE_AT_A": "no price file at acceptance", "NO_TICKER_AT_A": "no ticker held at acceptance",
             "FILE_NOT_OWNED": "file owned by no one or another entity", "NO_SECURITY_MASTER": "CIK not in security_master",
             "INSUFFICIENT_HISTORY": "too little history", "MISSING_BAR": "missing bar",
             "MULTIPLE_SHARE_CLASSES": "dual class", "CONFLICTING_PRICE_FILES": "conflicting files",
             "AMBIGUOUS_PRICE_FILE": "ambiguous file", "AMBIGUOUS_CO_REGISTRANTS": "co-registrants disagree"}
    refused = {st: n for st, n in receipt["by_status"].items() if st not in ("MEMBER", "BELOW_FLOOR")}
    assert set(refused) == set(names)
    for st, n in refused.items():
        assert f"{names[st]} {n:,}" in miss
    assert f"{sum(refused.values()):,} are refused" in miss and f"{receipt['events']:,} D1 events" in miss


def test_the_dependencies_are_the_ones_at_the_run_revision(summary: dict) -> None:
    """#1636 review note 3: the summary's dependency hashes are those of the merged commit."""
    assert set(summary["code"]["dependencies_sha256"]) == set(D.DEPENDENCIES)
    assert summary["code"]["dependencies_sha256"] == DEPENDENCIES_AT_RUN


def test_the_pinned_dependency_hashes_match_git_history() -> None:
    """Where the checkout has the run revision (not a shallow CI clone), DEPENDENCIES_AT_RUN is checked against it."""
    import subprocess
    # #1637 review note 5: skip only when the revision itself is absent; a missing path at a present revision fails.
    try:
        present = subprocess.run(["git", "-C", str(ROOT), "cat-file", "-e", f"{RUN_REVISION}^{{commit}}"],  # nosec B603 B607
                                 capture_output=True, check=False).returncode == 0
    except OSError:
        present = False
    if not present:
        pytest.skip("run revision not in this checkout's history")
    for rel, want in DEPENDENCIES_AT_RUN.items():
        blob = subprocess.run(["git", "-C", str(ROOT), "show", f"{RUN_REVISION}:{rel}"],  # nosec B603 B607
                              capture_output=True, check=True).stdout
        assert hashlib.sha256(blob).hexdigest() == want, rel


def test_the_panel_file_wording_and_the_tiingo_shares(manifest: dict, receipt: dict) -> None:
    """#1636 review notes 1 and 3: the 7,434 count is about panel files; the Tiingo copy of the shares is tested."""
    measured = f"{sum(receipt['coverage']['no_price_file_and_only_unpriced_companies_under_the_ciks_tickers_by_year'].values()):,}"
    texts = (" ".join(_json("g3_closure.json")["does_not"]), _entry(manifest, TIINGO)["missingness"],
             _entry(manifest, UNIVERSE)["notes"])
    for text in texts:
        sentence = text[text.index(measured):]
        sentence = sentence[:min(i for i in (sentence.find(". "), sentence.find(";", 200), len(sentence)) if i > 0)]
        assert "no panel file" in sentence and "no price file and" not in sentence and "priced one" not in sentence
        # #1637 review notes 1 and 3: both clauses, in all three texts
        assert "no panel file (no price file, or one with no traded day)" in sentence
        assert "with a panel file" in sentence and "with a price file" not in sentence
    sw = receipt["share_of_window_events"]
    t = _entry(manifest, TIINGO)["missingness"]
    assert (f"({sw['development']['NO_PRICE_FILE_AT_A'] * 100:.1f} % of development events, "
            f"{sw['holdout']['NO_PRICE_FILE_AT_A'] * 100:.1f} % of holdout events)") in t


def test_the_closure_says_the_panel_file_set_is_tied_by_count(receipt: dict, store: dict, summary: dict) -> None:
    """#1637 review note 4: the receipt checks the panel-file count against the run, not the set."""
    text = " ".join(_json("g3_closure.json")["does_not"])
    measured = f"{sum(receipt['coverage']['no_price_file_and_only_unpriced_companies_under_the_ciks_tickers_by_year'].values()):,}"
    n = store["included"] - store["included_without_prices"] - store["included_with_prices_never_traded"]
    assert n == summary["inputs"]["panel_price_files"]
    assert (f"the {n:,} included companies with a traded day equal the run's {n:,} panel price files, "
            "but the two sets were not compared") in text
    # #1657 review note 1: the bound/attribution caveat names the 7,434, not the 9,471 sentence before it
    assert f"{measured} is neither a bound nor an attribution" in text and "That count is neither" not in text


def test_the_early_years_sentence_is_what_the_receipt_shows(receipt: dict) -> None:
    """#1636 review note 3: refusals, and no-price refusals, are most frequent in the early development years."""
    assert "Refusals are most frequent in the early development years" in " ".join(_json("g3_closure.json")["does_not"])
    years = receipt["by_acceptance_year_family_status"]
    refused = {y: sum(n for f in fam.values() for st, n in f.items() if st not in ("MEMBER", "BELOW_FLOOR"))
               for y, fam in years.items()}
    no_price = {y: v.get("NO_PRICE_FILE_AT_A", 0) for y, v in receipt["store_limited_by_year"].items()}
    for counts in (refused, no_price):
        top = sorted(counts, key=counts.get, reverse=True)[:4]
        assert sorted(top) == ["2012", "2013", "2014", "2015"]
