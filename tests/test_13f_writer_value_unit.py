"""The ETF-flows 13F writer states no dollars for a filing whose value unit is unsettled.

It scaled ``<value>`` by the filing date alone. A filer that goes on reporting
thousands after 2023-01-03 then came out 1,000 times too small in
``raw_series`` and ``dollar_flows``. The filing's own lines are now checked
(``value_unit_13f``): when they contradict the date, the dollars are unknown,
no change row or flow is written, and the receipt says why. Share counts hold.

The real writer runs against the fake EDGAR of
``tests/thirteenf_holdings_support.py`` (network replaced only).
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest
from loguru import logger
from sqlalchemy import text

from ingestion.altdata import institutional_flows as inst
from ingestion.altdata.value_unit_13f import ValueUnit
from ingestion.smart_scheduler import _classify_outcome
from intelligence import dollar_flows
from intelligence import holdings_observations_13f as h13f
from tests import thirteenf_holdings_support as s

FILERS = {s.CIK_ALPHA: s.ALPHA}
(Q1_REPORT, Q1_FILED), (Q0_REPORT, Q0_FILED) = s.quarter_dates(1), s.quarter_dates(0)

PRIOR = {s.PEER_A_CUSIP: ("PEER A CORP", 50_000, 500), s.PEER_B_CUSIP: ("PEER B INC", 30_000, 300)}
CURRENT = {s.PEER_A_CUSIP: ("PEER A CORP", 120_000, 1_000), s.ROOT_CUSIP: ("ROOT HOLDINGS INC", 260_000, 2_000)}
ADDED = {s.UNMAPPED_CUSIP: ("ADDED CO", 40_000, 400)}


def _in_thousands(holdings: dict) -> dict:
    return {cusip: (name, value // 1_000, shares) for cusip, (name, value, shares) in holdings.items()}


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


@pytest.fixture()
def warnings():
    seen: list[str] = []
    sink = logger.add(lambda m: seen.append(m.record["message"]), level="WARNING")
    yield seen
    logger.remove(sink)


def _edgar(prior: dict, current: dict, *amendments: s.Filing) -> s.FakeEdgar:
    edgar = s.FakeEdgar()
    for filing in (s.Filing("A-1", Q1_FILED, Q1_REPORT, dict(prior)),
                   s.Filing("A-0", Q0_FILED, Q0_REPORT, dict(current)), *amendments):
        edgar.add(s.CIK_ALPHA, filing)
    return edgar


def _run(engine, monkeypatch, edgar) -> dict:
    (result,) = s.run_writer(engine, monkeypatch, edgar, FILERS)
    return result


def _receipt(engine) -> dict:
    return s.series_rows(engine, "13F-FILING:%")[-1][1]


def _flows(engine, reasons: dict | None = None, days: int = 60) -> list[dict]:
    return dollar_flows._normalize_13f_flows(engine, days=days, quarantine_reasons=reasons)


@pytest.mark.parametrize("side", ["current", "prior", "both"])
def test_either_side_in_an_unsettled_unit_leaves_no_dollar_change(engine, monkeypatch, warnings, side):
    prior = _in_thousands(PRIOR) if side != "current" else PRIOR
    current = _in_thousands(CURRENT) if side != "prior" else CURRENT

    result = _run(engine, monkeypatch, _edgar(prior, current))

    assert (result["status"], result["reason"], result["rows_inserted"]) == ("NO_DATA", "value_unit_unsettled", 0)
    assert _classify_outcome([result])[0] == "NO_NEW_DATA"         # a finished check, not a failed read
    assert s.series_rows(engine, "13F:%") == [] and _flows(engine) == []
    receipt = _receipt(engine)
    assert (receipt["comparison_status"], receipt["withheld_reason"]) == ("withheld_incomplete", "value_unit_unsettled")
    units = {k: receipt[f"{k}_snapshot"]["value_unit"] for k in ("prev", "curr")}
    contradicted = {"multiplier": None, "basis": "contradicted", "priced_lines": 2, "below_one": 1.0}
    settled = {"multiplier": 1, "basis": "date_and_ratios", "priced_lines": 2, "below_one": 0.0}
    assert units == {"prev": settled if side == "current" else contradicted,
                     "curr": settled if side == "prior" else contradicted}
    # Not a "compared" receipt, so no older holding is carried through this filing either.
    snapshot = h13f.read_13f_holdings_snapshot(engine)
    assert snapshot.holdings == () and snapshot.counts["managers_latest_filing_unverified"] == 1
    (summary,) = [w for w in warnings if w.startswith("13F pass: dollars of")]
    assert f"{2 if side == 'both' else 1} filing(s)" in summary and "contradicted" in summary


def test_a_filing_in_its_dates_unit_is_compared_as_before(engine, monkeypatch, warnings):
    result = _run(engine, monkeypatch, _edgar(PRIOR, CURRENT))

    assert result["status"] == "SUCCESS" and _receipt(engine)["comparison_status"] == "compared"
    assert {(p["action"], p["curr_value_usd"]) for _sid, p in s.series_rows(engine, "13F:%")} == {
        ("INCREASED", 120_000.0), ("NEW", 260_000.0), ("CLOSED", 0.0)}
    assert sorted(f["amount_usd"] for f in _flows(engine)) == [30_000.0, 260_000.0]
    assert not [w for w in warnings if "withheld" in w]


@pytest.mark.parametrize(("filed", "values", "dollars"), [
    (date(2023, 1, 2), (25, 60), (25_000, 60_000)),             # thousands, as its date says
    (date(2023, 1, 2), (25_000, 60_000), (None, None)),         # dollars before the cutover
    (date(2023, 1, 3), (25_000, 60_000), (25_000, 60_000)),
    (date(2023, 1, 3), (25, 60), (None, None)),                 # thousands after it
])
def test_unknown_dollars_are_none_and_the_shares_stay(filed, values, dollars):
    holdings, _entries, _total = inst._parse_13f_infotable(s._infotable_xml({
        "FXAAAA001": ("A", values[0], 1_000), "FXBBBB002": ("B", values[1], 2_000)}),
        inst._13f_value_multiplier(filed))

    for _again in range(2):                                     # a second check changes nothing
        inst._check_value_unit(holdings, filed)
        assert tuple(h["value_usd"] for h in holdings) == dollars
        assert [inst._parse_share_count(h["shares"]) for h in holdings] == [1_000, 2_000]
        assert {h["value_units"] for h in holdings} == {"unknown" if None in dollars else "usd"}


def test_a_filing_read_alone_has_no_dollars_either(engine, monkeypatch):
    edgar = _edgar(PRIOR, _in_thousands(CURRENT))
    monkeypatch.setattr(inst.requests, "get", edgar.get)
    monkeypatch.setattr(inst.time, "sleep", lambda *_a: None)
    puller = inst.InstitutionalFlowsPuller(engine)

    holdings = puller._fetch_13f_holdings(s.CIK_ALPHA, "A-0", filing_date=Q0_FILED)
    assert [(h["shares"], h["value_usd"]) for h in holdings] == [("1000", None), ("2000", None)]
    settled = puller._fetch_13f_holdings(s.CIK_ALPHA, "A-1", filing_date=Q1_FILED)
    assert [h["value_usd"] for h in settled] == [50_000, 30_000]


@pytest.mark.parametrize("relisted", [False, True])
def test_one_unsettled_part_of_an_amended_quarter_withholds_it(engine, monkeypatch, relisted):
    """The original is in dollars and its supplement in thousands: each is checked by itself.
    A position both list can't be matched, which a new read would not change."""
    lines = _in_thousands({**ADDED, **CURRENT} if relisted else ADDED)
    supplement = s.Filing("A-0N", Q0_FILED + timedelta(days=2), Q0_REPORT, lines,
                          form="13F-HR/A", amendment_type="NEW HOLDINGS")

    result = _run(engine, monkeypatch, _edgar(PRIOR, CURRENT, supplement))

    assert (result["status"], result["reason"]) == ("NO_DATA", "value_unit_unsettled")
    assert s.series_rows(engine, "13F:%") == []
    parts = _receipt(engine)["curr_snapshot"]["components"]
    assert [(p["accession"], p["value_unit"]["multiplier"]) for p in parts] == [("A-0", 1), ("A-0N", None)]


def _run_without_the_check(engine, monkeypatch, edgar) -> dict:
    """The rows and receipt the writer left before it checked the unit."""
    with monkeypatch.context() as old_writer:
        old_writer.setattr(inst, "_check_value_unit", lambda _h, _d: ValueUnit(1, "date_only", 0, None))
        result = _run(engine, old_writer, edgar)
    with engine.begin() as conn:                                # nor did its receipts have the evidence
        for row_id, payload in conn.execute(text(
                "SELECT id, raw_payload FROM raw_series WHERE series_id LIKE '13F-FILING:%'")).fetchall():
            conn.execute(text("UPDATE raw_series SET raw_payload = :p WHERE id = :i"),
                         {"i": row_id, "p": payload.replace('"value_unit":', '"was_not_there":')})
    return result


@pytest.mark.parametrize(("prior", "current", "amounts"), [
    (PRIOR, _in_thousands(CURRENT), [260.0, 30_000.0]),         # NEW: 260,000, stated in thousands
    (_in_thousands(PRIOR), CURRENT, [30.0, 260_000.0]),         # CLOSED: 30,000, stated in thousands
], ids=["current", "prior"])
def test_rows_stored_before_the_check_make_no_flow_once_a_unit_is_found_unsettled(
    engine, monkeypatch, prior, current, amounts
):
    edgar = _edgar(prior, current)
    assert _run_without_the_check(engine, monkeypatch, edgar)["status"] == "SUCCESS"
    stored = s.series_rows(engine, "13F:%")
    assert sorted(f["amount_usd"] for f in _flows(engine)) == amounts
    s.age_13f_rows(engine, days=3)

    _run(engine, monkeypatch, edgar)
    reasons: dict[str, int] = {}
    assert _flows(engine, reasons) == [] and reasons == {"value_unit_unsettled": 3}
    assert s.series_rows(engine, "13F:%") == stored                                    # history is kept
    s.age_13f_rows(engine, days=2)

    # A later run that can't read the filing does not bring the old dollars back.
    edgar.filings[s.CIK_ALPHA][1].fail = "503"
    assert _run(engine, monkeypatch, edgar)["status"] == "FAILED"
    assert _flows(engine) == []


def test_last_quarters_rows_are_left_out_when_its_filing_is_found_unsettled_as_the_prior_side(engine, monkeypatch):
    """A-1 was the current filing when its rows were stored. The next run reads it only as the prior one."""
    edgar = _edgar(_in_thousands(PRIOR), CURRENT)
    edgar.add(s.CIK_ALPHA, s.Filing("A-2", s.quarter_dates(2)[1], s.quarter_dates(2)[0],
                                    {s.PEER_A_CUSIP: ("PEER A CORP", 50_000, 500)}))
    edgar.today = Q1_FILED
    _run_without_the_check(engine, monkeypatch, edgar)
    assert [f["amount_usd"] for f in _flows(engine, days=200)] == [30.0]
    s.age_13f_rows(engine)

    edgar.today = date.today()
    assert _run(engine, monkeypatch, edgar)["reason"] == "value_unit_unsettled"
    assert _flows(engine, days=200) == []


def test_a_merged_quarters_stored_rows_are_left_out_when_only_its_original_is_unsettled(engine, monkeypatch):
    """The merged rows stand under the supplement's accession, whose own lines are in dollars."""
    supplement = s.Filing("A-0N", Q0_FILED + timedelta(days=2), Q0_REPORT, dict(ADDED),
                          form="13F-HR/A", amendment_type="NEW HOLDINGS")
    edgar = _edgar(PRIOR, _in_thousands(CURRENT), supplement)
    _run_without_the_check(engine, monkeypatch, edgar)
    assert len(_flows(engine)) == 3
    s.age_13f_rows(engine)

    _run(engine, monkeypatch, edgar)
    assert _flows(engine) == []


@pytest.mark.parametrize("checked_between", [True, False])
def test_a_later_settled_supplement_does_not_bring_a_merged_quarters_dollars_back(
    engine, monkeypatch, checked_between
):
    """The second supplement's receipt lists the first as a part whose own lines are in dollars.
    The rows stored under the first were merged with an original that still is not."""
    first = s.Filing("A-0N", Q0_FILED + timedelta(days=2), Q0_REPORT, dict(ADDED),
                     form="13F-HR/A", amendment_type="NEW HOLDINGS")
    edgar = _edgar(PRIOR, _in_thousands(CURRENT), first)
    _run_without_the_check(engine, monkeypatch, edgar)
    assert len(_flows(engine)) == 3
    s.age_13f_rows(engine)
    if checked_between:
        _run(engine, monkeypatch, edgar)
        assert _flows(engine) == []
        s.age_13f_rows(engine)

    edgar.add(s.CIK_ALPHA, s.Filing(
        "A-0NN", Q0_FILED + timedelta(days=4), Q0_REPORT,
        {s.PEER_B_CUSIP: ("PEER B CORP", 70_000, 700)}, form="13F-HR/A", amendment_type="NEW HOLDINGS"))
    _run(engine, monkeypatch, edgar)

    parts = _receipt(engine)["curr_snapshot"]["components"]
    assert [(p["accession"], p["value_unit"]["multiplier"]) for p in parts] == [
        ("A-0", None), ("A-0N", 1), ("A-0NN", 1)]
    assert _flows(engine) == []
