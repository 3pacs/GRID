"""A NEW HOLDINGS 13F-HR/A is added to the filing it supplements.

Such an amendment lists only positions that the original left out (usually
under a confidential-treatment request). Until now the writer withheld every
comparison with one on either side, so a finished ``smart:etf_flows`` run was
always PARTIAL. The original and its supplements are now read in full and
merged, and the merged quarter stands under the last supplement's accession
and filing date, the way a restatement filed that day would.

Rules pinned here:

* a restatement replaces what was filed before it; supplements filed after
  the standing filing are added in (filing date, accession) order;
* a supplement counts from its own filing date, and a reader asked about an
  earlier moment still gets the original's comparison;
* a position listed again with the same totals counts once; one stated
  differently, a supplement that cannot be read in full, or one filed the
  same day as a restatement withholds the pair, and the run is PARTIAL.

The real writer runs against the fake EDGAR of
``tests/thirteenf_holdings_support.py`` (network replaced only).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from ingestion.altdata import institutional_flows as inst
from ingestion.smart_scheduler import _classify_outcome
from intelligence import dollar_flows
from intelligence import holdings_observations_13f as h13f
from tests import thirteenf_holdings_support as s

FILERS = {s.CIK_ALPHA: s.ALPHA}
(Q1_REPORT, Q1_FILED), (Q0_REPORT, Q0_FILED) = s.quarter_dates(1), s.quarter_dates(0)

PEER_A = {s.PEER_A_CUSIP: ("PEER A CORP", 50_000, 500)}
PEER_A_MORE = {s.PEER_A_CUSIP: ("PEER A CORP", 120_000, 1_000)}
PEER_B = {s.PEER_B_CUSIP: ("PEER B INC", 30_000, 300)}
ROOT = {s.ROOT_CUSIP: ("ROOT HOLDINGS INC", 260_000, 2_000)}


@pytest.fixture(autouse=True)
def _isolate(monkeypatch):
    monkeypatch.setattr(inst.InstitutionalFlowsPuller, "_resume_13f_at_cik", None)
    monkeypatch.setattr(dollar_flows, "_get_cusip_ticker_map", lambda: None)
    h13f.clear_snapshot_cache()
    yield
    h13f.clear_snapshot_cache()


@pytest.fixture()
def engine():
    return s.make_sqlite_engine()


def _edgar(prior: dict, current: dict, *amendments: s.Filing, **current_knobs) -> s.FakeEdgar:
    edgar = s.FakeEdgar()
    edgar.add(s.CIK_ALPHA, s.Filing("A-1", Q1_FILED, Q1_REPORT, dict(prior)))
    edgar.add(s.CIK_ALPHA, s.Filing("A-0", Q0_FILED, Q0_REPORT, dict(current), **current_knobs))
    for amendment in amendments:
        edgar.add(s.CIK_ALPHA, amendment)
    return edgar


def _supplement(accession: str, holdings: dict, *, filed: date = Q0_FILED + timedelta(days=2),
                report: date = Q0_REPORT, **knobs) -> s.Filing:
    return s.Filing(accession, filed, report, dict(holdings), form="13F-HR/A", amendment_type="NEW HOLDINGS", **knobs)


def _run(engine, monkeypatch, edgar) -> dict:
    (result,) = s.run_writer(engine, monkeypatch, edgar, FILERS)
    return result


def _actions(engine, accession: str) -> dict[str, str]:
    """``{cusip: action}`` of the stored change rows of one filing."""
    return {p["cusip"]: p["action"] for _sid, p in s.series_rows(engine, "13F:%")
            if p["filing_accession"] == accession}


def _receipt(engine, accession: str) -> dict:
    return [p for sid, p in s.series_rows(engine, "13F-FILING:%") if sid.endswith(f":{accession}")][-1]


def _held(engine, **as_of) -> dict[str, h13f.HoldingObservation]:
    return {h.ticker: h for h in h13f.read_13f_holdings_snapshot(engine, **as_of).holdings}


def _flows(engine, **as_of) -> list[tuple[str, str, str]]:
    flows = dollar_flows._normalize_13f_flows(engine, days=60, **as_of)
    return sorted((f["ticker"], f["evidence"]["filing_accession"], f["evidence"]["action"]) for f in flows)


def _read_before_the_last_run() -> datetime:
    """An instant after the rows moved by ``age_13f_rows`` and before the ones written now."""
    return datetime.now(timezone.utc) - timedelta(hours=12)


# ── The current quarter ────────────────────────────────────────────────────


def test_a_supplement_is_added_and_counts_only_from_its_own_filing_date(engine, monkeypatch):
    """The original leaves PEER_B out, so its own comparison closes it. The
    supplement filed two days later lists PEER_B unchanged and ROOT as new."""
    edgar = _edgar({**PEER_A, **PEER_B}, PEER_A_MORE, _supplement("A-0N", {**PEER_B, **ROOT}))
    edgar.today = Q0_FILED
    assert _run(engine, monkeypatch, edgar)["status"] == "SUCCESS"
    assert _actions(engine, "A-0") == {s.PEER_A_CUSIP: "INCREASED", s.PEER_B_CUSIP: "CLOSED"}
    s.set_receipt(engine, Q0_FILED, datetime.combine(Q0_FILED, datetime.min.time()).replace(hour=6))

    edgar.today = date.today()
    result = _run(engine, monkeypatch, edgar)

    assert result["status"] == "SUCCESS" and _classify_outcome([result])[0] == "SUCCESS"
    assert _actions(engine, "A-0N") == {s.PEER_A_CUSIP: "INCREASED", s.ROOT_CUSIP: "NEW"}   # PEER_B: held, unchanged
    rows = [p for _sid, p in s.series_rows(engine, "13F:%") if p["filing_accession"] == "A-0N"]
    assert {p["filing_date"] for p in rows} == {(Q0_FILED + timedelta(days=2)).isoformat()}  # never backdated
    assert {(p["form_type"], p["is_amendment"], p["replaces_accession"]) for p in rows} == {("13F-HR/A", True, "A-0")}
    receipt = _receipt(engine, "A-0N")
    assert receipt["comparison_status"] == "compared"
    assert [c["accession"] for c in receipt["curr_snapshot"]["components"]] == ["A-0", "A-0N"]
    assert receipt["curr_snapshot"]["table_entry_total"] == 3

    live = _held(engine)
    assert set(live) == {s.PEER_A, s.ROOT} and live[s.ROOT].filing_accession == "A-0N"
    # Asked about the day before the supplement was filed: the original's comparison.
    before = _held(engine, as_of=Q0_FILED + timedelta(days=1))
    assert set(before) == {s.PEER_A} and before[s.PEER_A].filing_accession == "A-0"


def test_a_position_the_supplement_lists_is_carried_through_instead_of_closed(engine, monkeypatch):
    """PEER_B was first seen in the quarter before. The original leaves it out
    (CLOSED); the supplement lists it unchanged, so it is still held."""
    edgar = s.three_quarter_scenario(current_declares_omissions=False)
    edgar.add(s.CIK_ALPHA, _supplement("A-0N", PEER_B))
    for today in (Q1_FILED, Q0_FILED):
        edgar.today = today
        _run(engine, monkeypatch, edgar)
        s.age_13f_rows(engine)
    h13f.clear_snapshot_cache()
    assert s.PEER_B not in _held(engine)

    edgar.today = date.today()
    _run(engine, monkeypatch, edgar)

    held = _held(engine)[s.PEER_B]
    assert (held.shares, held.carried_forward, held.held_through_report_date) == (300, True, Q0_REPORT)


def test_the_originals_rows_and_the_merged_rows_are_not_counted_twice(engine, monkeypatch):
    edgar = _edgar(PEER_A, {**PEER_A, **ROOT}, _supplement("A-0N", PEER_B))
    edgar.today = Q0_FILED
    _run(engine, monkeypatch, edgar)
    s.age_13f_rows(engine)
    edgar.today = date.today()
    _run(engine, monkeypatch, edgar)
    assert _actions(engine, "A-0") == {s.ROOT_CUSIP: "NEW"}
    assert _actions(engine, "A-0N") == {s.ROOT_CUSIP: "NEW", s.PEER_B_CUSIP: "NEW"}

    skipped: dict[str, int] = {}
    flows = dollar_flows._normalize_13f_flows(engine, days=60, skipped_counts=skipped)

    assert sorted((f["ticker"], f["evidence"]["filing_accession"]) for f in flows) == [
        (s.PEER_B, "A-0N"), (s.ROOT, "A-0N")]
    assert skipped["superseded_13f_vintages"] == 1


@pytest.mark.parametrize("form", ["supplement", "two_supplements", "restatement"])
def test_an_amendment_that_undoes_every_change_retires_the_originals_flows(engine, monkeypatch, form):
    """The original leaves PEER_B out (CLOSED). The amendment lists it as
    before, so nothing changed: that comparison stores a receipt and no row.
    With two supplements that receipt names the first as replaced, not the original."""
    later = Q0_FILED + timedelta(days=2)
    held = {**PEER_A, **PEER_B}
    amendments = {
        "supplement": [_supplement("A-0N", PEER_B)],
        "two_supplements": [_supplement("A-0M", PEER_B, filed=Q0_FILED + timedelta(days=1)),
                            _supplement("A-0N", PEER_A)],
        "restatement": [s.Filing("A-0N", later, Q0_REPORT, dict(held), form="13F-HR/A")],
    }[form]
    edgar = _edgar(held, PEER_A, *amendments)
    edgar.today = Q0_FILED
    _run(engine, monkeypatch, edgar)
    s.age_13f_rows(engine)
    closed = [(s.PEER_B, "A-0", "CLOSED")]
    assert _flows(engine) == closed

    edgar.today = date.today()
    result = _run(engine, monkeypatch, edgar)
    assert (result["status"], result["changes_detected"], result["receipts_inserted"]) == ("SUCCESS", 0, 1)
    assert _actions(engine, "A-0N") == {}

    skipped: dict[str, int] = {}
    assert _flows(engine, skipped_counts=skipped) == []
    assert (skipped["superseded_13f_vintages"], skipped["non_flow_13f"]) == (1, 0)
    assert _flows(engine, as_of_ts=_read_before_the_last_run()) == closed      # not known yet at that moment

    # A later run that cannot read the amendment does not bring the row back.
    s.age_13f_rows(engine, days=1)
    edgar.filings[s.CIK_ALPHA][-1].cover_entry_total = 9
    assert _run(engine, monkeypatch, edgar)["comparison_status"] == "withheld_incomplete"
    assert _flows(engine) == []


def test_a_second_run_writes_no_change_row(engine, monkeypatch):
    edgar = _edgar(PEER_A, PEER_A_MORE, _supplement("A-0N", ROOT))
    first = _run(engine, monkeypatch, edgar)
    second = _run(engine, monkeypatch, edgar)
    assert first["rows_inserted"] == 2
    assert (second["rows_inserted"], second["rows_unchanged"]) == (0, 2)


# ── The prior quarter ──────────────────────────────────────────────────────


def test_a_supplement_to_the_prior_quarter_completes_it(engine, monkeypatch):
    """The prior quarter's supplement lists ROOT, still held now: ROOT is not NEW."""
    edgar = _edgar(PEER_A, {**PEER_A_MORE, **ROOT},
                   _supplement("A-1N", {**ROOT, **PEER_B}, filed=Q1_FILED + timedelta(days=20), report=Q1_REPORT))

    result = _run(engine, monkeypatch, edgar)

    assert result["status"] == "SUCCESS" and _classify_outcome([result])[0] == "SUCCESS"
    assert _actions(engine, "A-0") == {s.PEER_A_CUSIP: "INCREASED", s.PEER_B_CUSIP: "CLOSED"}
    receipt = _receipt(engine, "A-0")
    assert receipt["prev_filing_accession"] == receipt["prev_snapshot"]["accession"] == "A-1N"
    assert receipt["prev_filing_date"] == (Q1_FILED + timedelta(days=20)).isoformat()
    assert receipt["prev_is_amendment"] is True


def test_a_prior_supplement_filed_after_the_current_filing_counts_from_when_it_was_read(engine, monkeypatch):
    """The current filing was first compared with the prior original alone and
    ROOT read as NEW. The prior quarter's supplement, filed later, shows ROOT
    was already held. Same rule as a late restatement of the prior quarter:
    the new comparison is a new vintage with its own receipt."""
    late = Q0_FILED + timedelta(days=3)
    edgar = _edgar(PEER_A, {**PEER_A_MORE, **ROOT}, _supplement("A-1N", ROOT, filed=late, report=Q1_REPORT))
    edgar.today = Q0_FILED
    _run(engine, monkeypatch, edgar)
    s.age_13f_rows(engine)
    assert set(_held(engine)) == {s.PEER_A, s.ROOT}
    root_new = [(s.ROOT, "A-0", "NEW")]           # PEER_A doubled its shares: no flow, it reads like a split
    assert _flows(engine) == root_new

    edgar.today = date.today()
    assert _run(engine, monkeypatch, edgar)["status"] == "SUCCESS"

    # ROOT did not change, so the new comparison writes no row for it.
    assert _flows(engine) == []
    assert _flows(engine, as_of_ts=_read_before_the_last_run()) == root_new
    assert _receipt(engine, "A-0")["prev_filing_date"] == late.isoformat()
    h13f.clear_snapshot_cache()
    now = h13f.read_13f_holdings_snapshot(engine)
    assert {h.ticker for h in now.holdings} == {s.PEER_A} and now.counts["stale_comparison"] == 1
    assert set(_held(engine, as_of_ts=_read_before_the_last_run())) == {s.PEER_A, s.ROOT}


def test_a_prior_supplement_that_leaves_no_change_retires_every_flow(engine, monkeypatch):
    """Zero replacement rows: only the new receipt says the old pair is stale."""
    edgar = _edgar(PEER_A, {**PEER_A, **ROOT}, _supplement(
        "A-1N", ROOT, filed=Q0_FILED + timedelta(days=3), report=Q1_REPORT))
    edgar.today = Q0_FILED
    _run(engine, monkeypatch, edgar)
    s.age_13f_rows(engine)
    assert _flows(engine) == [(s.ROOT, "A-0", "NEW")]
    edgar.today = date.today()
    assert _run(engine, monkeypatch, edgar)["changes_detected"] == 0
    assert _flows(engine) == []


# ── Order of amendments ────────────────────────────────────────────────────


def test_a_restatement_replaces_earlier_supplements_and_later_ones_are_added(engine, monkeypatch):
    def day(n: int) -> date:
        return Q0_FILED + timedelta(days=n)

    restated = s.Filing("A-0R", day(2), Q0_REPORT, dict(PEER_A_MORE), form="13F-HR/A")
    edgar = _edgar(PEER_A, {**PEER_A, **ROOT}, _supplement("A-0N1", PEER_B, filed=day(1)), restated,
                   _supplement("A-0N3", ROOT, filed=day(4)),
                   _supplement("A-0N2", {s.UNMAPPED_CUSIP: ("OTHER INC", 10_000, 100)}, filed=day(3)))

    assert _run(engine, monkeypatch, edgar)["status"] == "SUCCESS"

    receipt = _receipt(engine, "A-0N3")
    assert [c["accession"] for c in receipt["curr_snapshot"]["components"]] == ["A-0R", "A-0N2", "A-0N3"]
    assert receipt["replaces_accession"] == "A-0N2"
    assert _actions(engine, "A-0N3") == {                     # no PEER_B: the restatement dropped it
        s.PEER_A_CUSIP: "INCREASED", s.ROOT_CUSIP: "NEW", s.UNMAPPED_CUSIP: "NEW"}


@pytest.mark.parametrize("supplement", ["A-0N", "A-0S"])           # sorts before / after the restatement
def test_a_supplement_filed_the_same_day_as_a_restatement_is_not_added(engine, monkeypatch, supplement):
    day = Q0_FILED + timedelta(days=2)
    edgar = _edgar(PEER_A, {**PEER_A, **ROOT},
                   s.Filing("A-0R", day, Q0_REPORT, dict(PEER_A_MORE), form="13F-HR/A"))
    assert _run(engine, monkeypatch, edgar)["status"] == "SUCCESS"
    s.age_13f_rows(engine)
    assert set(_held(engine)) == {s.PEER_A}
    stored = s.series_rows(engine, "13F:%")

    edgar.add(s.CIK_ALPHA, _supplement(supplement, PEER_B, filed=day))
    result = _run(engine, monkeypatch, edgar)

    assert result["status"] == "FAILED"
    assert f"{supplement} filed the same day as a restatement" in result["error"]
    assert s.series_rows(engine, "13F:%") == stored
    assert _held(engine) == {}                                        # the restatement alone no longer stands


# ── A position on both lists ───────────────────────────────────────────────


def test_a_position_listed_again_unchanged_counts_once(engine, monkeypatch):
    edgar = _edgar(PEER_A, {**PEER_A, **ROOT}, _supplement("A-0N", {**ROOT, **PEER_B}))

    assert _run(engine, monkeypatch, edgar)["status"] == "SUCCESS"

    assert _receipt(engine, "A-0N")["curr_snapshot"]["relisted_cusips"] == [s.ROOT_CUSIP]
    (root,) = [p for _sid, p in s.series_rows(engine, "13F:%") if p["cusip"] == s.ROOT_CUSIP]
    assert (root["curr_shares"], root["curr_value_usd"]) == (2_000, 260_000)


def test_a_position_stated_differently_withholds_the_quarter(engine, monkeypatch):
    """500 more shares, or 500 instead of 2,000? The filing does not say."""
    edgar = _edgar(PEER_A, {**PEER_A, **ROOT},
                   _supplement("A-0N", {s.ROOT_CUSIP: ("ROOT HOLDINGS INC", 65_000, 500), **PEER_B}))

    result = _run(engine, monkeypatch, edgar)

    assert result["status"] == "FAILED" and "already listed differently" in result["error"]
    assert _receipt(engine, "A-0N")["curr_snapshot"]["disagreeing_cusips"] == [s.ROOT_CUSIP]
    assert s.series_rows(engine, "13F:%") == [] and _held(engine) == {}


def _line(cusip: str, shares: int, value: int, put_call: str | None = None) -> dict:
    line = {"cusip": cusip, "name": "X", "shares": str(shares), "share_type": "SH", "value_usd": value,
            "value_units": "usd", "value_multiplier": 1}
    return {**line, "put_call": put_call} if put_call else line


def test_an_option_and_its_underlying_shares_are_different_positions():
    held = [_line("AAA", 100, 1_000, "Put"), _line("BBB", 10, 100)]
    supplement = [_line("AAA", 40, 400), _line("BBB", 7, 70, "Call"), _line("AAA", 5, 50, "Put")]

    merged, relisted, disagreeing = inst._add_new_holdings(held, supplement)

    assert (relisted, disagreeing) == ([], [])
    by_cusip = inst._aggregate_holdings_by_cusip(merged)
    assert {c: (int(h["shares"]), h["value_usd"]) for c, h in by_cusip.items()} == {"AAA": (40, 400), "BBB": (10, 100)}


def test_split_lines_of_one_filing_are_compared_by_their_total():
    held = [_line("AAA", 60, 600), _line("AAA", 40, 400)]
    assert inst._add_new_holdings(held, [_line("aaa", 100, 1_000)]) == (held, ["AAA"], [])
    assert inst._add_new_holdings(held, [_line("AAA", 40, 400)]) == (held, [], ["AAA"])
    untyped = {**_line("AAA", 100, 1_000), "share_type": ""}          # no type reads as shares
    assert inst._add_new_holdings(held, [untyped]) == (held, ["AAA"], [])
    # Two lines of the supplement itself are two parts of one added position.
    merged, _again, _differs = inst._add_new_holdings(held, [_line("BBB", 1, 10), _line("BBB", 2, 20)])
    assert inst._aggregate_holdings_by_cusip(merged)["BBB"]["shares"] == 3


# ── A supplement that cannot be read in full ───────────────────────────────


@pytest.mark.parametrize("knobs,reason", [
    ({"fail": "timeout", "fail_on": "infotable"}, "A-0N fetch_failed:timeout"),
    ({"fail": "503", "fail_on": "infotable"}, "A-0N fetch_failed:http_503"),
    ({"cover_entry_total": 9}, "A-0N entry_count_mismatch"),
    ({"infotable": "malformed"}, "A-0N unparseable_infotable"),
], ids=["timeout", "503", "entry_count", "malformed"])
def test_an_unread_supplement_withholds_the_quarter_until_it_is_read(engine, monkeypatch, knobs, reason):
    edgar = _edgar(PEER_A, PEER_A_MORE, _supplement("A-0N", ROOT))
    edgar.today = Q0_FILED
    _run(engine, monkeypatch, edgar)
    s.age_13f_rows(engine)
    stored = s.series_rows(engine, "13F:%")
    supplement = edgar.filings[s.CIK_ALPHA][-1]
    for knob, value in knobs.items():
        setattr(supplement, knob, value)
    edgar.today = date.today()

    result = _run(engine, monkeypatch, edgar)

    # A finding about one component is never a finished check of the quarter.
    assert result["status"] == "FAILED" and reason in result["error"]
    assert _classify_outcome([result, {"feature": "13F:other", "status": "NO_DATA"}])[0] != "SUCCESS"
    assert s.series_rows(engine, "13F:%") == stored                   # the original alone is not compared again
    assert _receipt(engine, "A-0N")["comparison_status"] == "withheld_incomplete"
    assert _held(engine) == {}                                        # nor served as the quarter's holdings

    for knob in knobs:
        setattr(supplement, knob, {"infotable": "ok"}.get(knob))
    s.age_13f_rows(engine, days=1)
    assert _run(engine, monkeypatch, edgar)["status"] == "SUCCESS"
    assert set(_held(engine)) == {s.PEER_A, s.ROOT}


def test_an_unread_original_is_not_replaced_by_its_supplement(engine, monkeypatch):
    edgar = _edgar(PEER_A, PEER_A_MORE, _supplement("A-0N", ROOT), cover_entry_total=9)
    result = _run(engine, monkeypatch, edgar)
    assert result["status"] == "FAILED" and "A-0 entry_count_mismatch" in result["error"]
    assert s.series_rows(engine, "13F:%") == []


def test_a_supplement_whose_cover_stops_being_readable_unsettles_the_merged_quarter(engine, monkeypatch):
    """The withheld receipt lands on the same accession as the merged one, so
    an earlier success is not left standing as the latest word."""
    edgar = _edgar(PEER_A, PEER_A_MORE, _supplement("A-0N1", PEER_B), _supplement(
        "A-0N2", ROOT, filed=Q0_FILED + timedelta(days=4)))
    assert _run(engine, monkeypatch, edgar)["status"] == "SUCCESS"
    s.age_13f_rows(engine)
    edgar.filings[s.CIK_ALPHA][2].fail, edgar.filings[s.CIK_ALPHA][2].fail_on = "503", "cover"

    result = _run(engine, monkeypatch, edgar)

    assert result["status"] == "FAILED" and result["curr_snapshot"] == "unclassified_amendment"
    assert _receipt(engine, "A-0N2")["curr_snapshot"]["unclassified_accession"] == "A-0N1"
    assert _held(engine) == {}


def test_a_deadline_between_the_original_and_its_supplement_writes_nothing(engine, monkeypatch):
    edgar = _edgar(PEER_A, PEER_A_MORE, _supplement("A-0N", ROOT))
    seen: list[str] = []

    def get(url, headers=None, timeout=None):
        seen.append(url)
        return edgar.get(url, headers=headers, timeout=timeout)

    monkeypatch.setattr(inst.requests, "get", get)
    monkeypatch.setattr(inst.time, "sleep", lambda *_a: None)
    monkeypatch.setattr(inst, "TOP_13F_FILERS", dict(FILERS))
    inst._DEAD_CIKS.clear()

    (stop,) = inst.InstitutionalFlowsPuller(engine).pull_13f_only(
        should_continue=lambda: not any(url.endswith("/A0/infotable.xml") for url in seen))

    assert stop["stopped_by_budget"] and stop["items_read"] == 0
    assert seen[-1].endswith("/A0/infotable.xml")                     # no request after the deadline
    assert s.series_rows(engine, "13F%") == []


# ── Declared confidential omissions ────────────────────────────────────────


@pytest.mark.parametrize("supplement_declares", [False, True])
def test_a_supplement_does_not_prove_that_everything_omitted_is_now_listed(engine, monkeypatch, supplement_declares):
    edgar = _edgar({**PEER_A, **PEER_B}, PEER_A_MORE,
                   _supplement("A-0N", ROOT, confidential_omitted=supplement_declares), confidential_omitted=True)
    assert _run(engine, monkeypatch, edgar)["status"] == "SUCCESS"
    assert _actions(engine, "A-0N")[s.PEER_B_CUSIP] == "NOT_SHOWN"    # sold or still omitted: not CLOSED
