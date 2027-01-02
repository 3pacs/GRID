"""R3 (#1085) corrections: what is applied, what is only noted, and that frozen files stay put."""

import copy
import json

import pytest

from analysis import r3_nvda_corrections as c
from analysis.r3_nvda_ledger import LEDGER_PATH, REPO


@pytest.fixture(scope="module")
def raw():
    return (REPO / LEDGER_PATH).read_bytes(), (REPO / c.CRITIC_PATH).read_bytes()


@pytest.fixture(scope="module")
def built(raw):
    return c.build(*raw)


@pytest.fixture(scope="module")
def frozen(raw):
    return [json.loads(line) for line in raw[0].decode("utf-8").splitlines()]


@pytest.fixture(scope="module")
def corrected():
    return c.load_corrected(as_of=c.CURRENT_REVIEW)


def flags(built, status):
    return [flag for flag in built["flags"] if flag["status"] == status]


def test_committed_file_reproduces(built):
    assert (REPO / c.CORRECTIONS_PATH).read_text(encoding="utf-8") == c.render(built)


@pytest.mark.parametrize("index", [0, 1])
def test_changed_inputs_are_refused(raw, index):
    changed = list(raw)
    changed[index] += b" "
    with pytest.raises(ValueError, match="hash mismatch"):
        c.build(*changed)


def test_every_flag_of_the_critic_report_is_carried(built):
    # The report's own totals: 161 corrected and 10 unverifiable on 455 records.
    assert len(built["flags"]) == 171 == sum(built["status_counts"].values())
    assert built["status_counts"][c.UNVERIFIABLE] == 10
    assert built["records_without_a_flag"] == 455 - 171


def test_flags_nobody_rechecked_are_marked_and_not_applied(built, frozen, corrected):
    open_flags = flags(built, c.NOT_RECHECKED)
    # 5 the re-check did not re-derive, and 76 uncounted ones in the set that was never re-checked.
    assert len(open_flags) == 81
    before = {record["id"]: record for record in frozen}
    after = {record["id"]: record for record in corrected["records"]}
    for flag in open_flags:
        assert flag["changes"] == []
        record = dict(after[flag["id"]])
        assert record.pop("correction")["status"] == c.NOT_RECHECKED
        assert record == before[flag["id"]]


def test_no_person_has_reviewed_it(built, corrected):
    assert built["review"]["person_reviewed"] is False
    assert "No person has reviewed the ledger" in corrected["review"]["statement"]


def test_only_agreed_rechecks_are_applied(built):
    applied = flags(built, c.APPLIED) + flags(built, c.PARTIAL)
    assert {flag["id"] for flag in applied} == set(c.REPLACEMENTS)
    assert all(flag["recheck"].startswith("AGREE") and flag["changes"] for flag in applied)


def test_counted_total_does_not_move(corrected, built):
    assert corrected["counted_total_usd_bn"] == pytest.approx(542.4)
    counted = flags(built, c.COUNTED)
    assert len(counted) == 4 and all(flag["changes"] == [] for flag in counted)


def test_corrected_values(corrected):
    record = {r["id"]: r for r in corrected["records"]}
    assert record["nvda-13f-20260630-intel"]["record_kind"] == "financial_fact"
    assert record["health-spacex-nameplate-1.7gw"]["amount"]["currency"] is None
    assert record["health-openai-crwv-credit-risk"]["amount"]["value"] is None
    assert "90 days" in record["anthropic-s1a-spacexai-120.5b"]["conditions"][-1]
    kept = record["health-anthropic-nscale-lambda-nvidia"]["conditions"]
    assert kept[0] == "compute powered by NVIDIA GPUs" and len(kept) == 3


def test_reader_refuses_a_correction_that_does_not_fit(built, frozen):
    def tamper(edit):
        changed = copy.deepcopy(built)
        edit(changed["flags"])
        return changed

    applied = next(i for i, f in enumerate(built["flags"]) if f["status"] == c.APPLIED)
    counted = next(i for i, f in enumerate(built["flags"]) if f["status"] == c.COUNTED)
    change = {"field": "value", "before": 36, "after": 1}
    cases = [
        (lambda f: f[applied]["changes"][0].update(before="other"), "not what the correction expects"),
        (lambda f: f[applied]["changes"][0].update(field="counted"), "cannot be corrected"),
        (lambda f: f[applied].update(status=c.NOT_RECHECKED), "only applied flags"),
        (lambda f: f[applied].update(unresolved_fields=["timing"]), "names unresolved fields"),
        (lambda f: f[applied].update(status=c.PARTIAL), "names unresolved fields"),
        (lambda f: f[counted].update(status=c.APPLIED, changes=[change]), "counted line"),
        (lambda f: f.append(f[0]), "unknown or repeated"),
    ]
    for edit, message in cases:
        with pytest.raises(ValueError, match=message):
            c._apply(frozen, tamper(edit))


def test_a_replacement_needs_an_agreed_recheck(raw, monkeypatch):
    monkeypatch.setitem(c.REPLACEMENTS, "health-nscale-nvidia-msa", {"circularity": "none"})
    with pytest.raises(ValueError, match="re-check agreed"):
        c.build(*raw)


def test_applying_leaves_the_frozen_records_alone(built, frozen):
    before = copy.deepcopy(frozen)
    c._apply(frozen, built)
    assert frozen == before


def test_edited_corrections_file_is_refused(built, monkeypatch, tmp_path):
    changed = copy.deepcopy(built)
    changed["review"]["person_reviewed"] = True
    path = tmp_path / "corrections.json"
    path.write_text(c.render(changed), encoding="utf-8")
    monkeypatch.setattr(c, "CORRECTIONS_PATH", path)
    with pytest.raises(ValueError, match="differs from a fresh build"):
        c.load_corrected(as_of=c.CURRENT_REVIEW)


def test_a_partial_finding_never_reads_as_fully_corrected(built, corrected):
    partial = flags(built, c.PARTIAL)
    assert {flag["id"] for flag in partial} == set(c.UNRESOLVED)
    assert all(flag["unresolved_fields"] and flag["changes"] for flag in partial)
    assert all(flag["unresolved_fields"] == [] for flag in flags(built, c.APPLIED))
    record = {r["id"]: r for r in corrected["records"]}
    target = record["health-oracle-investorday-net-debt-target"]
    assert target["amount"]["value"] is None and "amount.units" in target["correction"]["unresolved_fields"]
    # Whatever number is still disputed is withheld.
    for flag in partial:
        if "amount.value" in flag["unresolved_fields"]:
            assert record[flag["id"]]["amount"]["value"] is None


def test_a_disputed_amount_must_be_withheld(raw, monkeypatch):
    monkeypatch.setitem(c.UNRESOLVED, "health-nebius-q3-revenue", ("amount.value",))
    with pytest.raises(ValueError, match="withheld"):
        c.build(*raw)


def test_targets_and_flows_are_labelled(corrected):
    record = {r["id"]: r for r in corrected["records"]}
    fcf = record["health-oracle-investorday-fcf-timeline"]
    assert (fcf["record_kind"], fcf["amount"]["basis"]) == ("event", "unknown")
    assert "not realized cash flow" in fcf["conditions"][-1]
    spent = record["nvda-10q-q2fy27-h1-equity-purchases"]
    assert spent["amount"]["value"] == -42404 and spent["amount"]["basis"] == "cash_flow"


def test_13f_values_keep_the_filed_dollars(corrected, frozen):
    before = {r["id"]: r for r in frozen}
    for record in corrected["records"]:
        if record["id"].startswith("nvda-13f-20260630-") and record["correction"]["status"] == c.PARTIAL:
            assert record["amount"]["units"] == "millions"
            assert round(record["amount"]["value"] * 1e6) == before[record["id"]]["amount"]["value"]


def test_every_exported_line_says_what_it_is(built, capsys):
    assert c.main(["--records", "--as-of", c.CURRENT_REVIEW]) == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(lines) == 455
    for line in lines:
        note = line["correction"]
        assert note["person_reviewed"] is False and note["verified_fact"] is False
        assert note["built_at"] == c.BUILT_AT and note["inputs"] == built["inputs"]
    assert sum(line["correction"]["status"] == c.NO_FLAG for line in lines) == 284


def test_reading_for_an_earlier_decision_is_refused():
    for as_of in ("2026-11-25T00:00:00Z", c.BUILT_AT.replace("Z", "+01:00")):
        with pytest.raises(ValueError, match="did not exist"):
            c.load_corrected(as_of=as_of)
    with pytest.raises(ValueError):
        c.load_corrected(as_of="2027-01-01")  # no time zone
    with pytest.raises(TypeError):
        c.load_corrected()
    with pytest.raises(SystemExit):
        c.main(["--records"])
    assert c.load_corrected(as_of=c.BUILT_AT)["built_at"] == c.BUILT_AT
