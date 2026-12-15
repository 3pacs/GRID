"""The venue-history load's pure parts (GRID #1129; ``ingestion/d1_forward/venue_history.py``): the submissions
parser, the choice of filings, and the version it writes under. No database and no network.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import pytest

from analysis import d1_forward_universe as FU
from analysis import d1_listing_venue as LV
from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import venue_history as VH
from tests.d1_forward_support import FakeSEC


def _f(acc: str, form: str, y: int, m: int, d: int, h: int = 15) -> dict:
    return {"accession": acc, "form": form, "accepted": datetime(y, m, d, h, tzinfo=UTC)}


HISTORY = [
    _f("a01", "8-A12B", 2009, 3, 2),
    _f("a02", "10-K", 2009, 3, 20),      # before ANNUAL_FROM: not read
    _f("a03", "10-K", 2010, 3, 22),      # the stretch's first 10-K
    _f("a04", "10-K/A", 2010, 4, 1),     # an amendment the rule never reads
    _f("a05", "10-K", 2011, 3, 21),
    _f("a06", "8-K", 2018, 5, 1),        # before COVER_FROM: not read
    _f("a07", "8-K", 2019, 6, 3),        # the stretch's first 8-K
    _f("a08", "8-K/A", 2019, 6, 10),
    _f("a09", "8-K", 2019, 8, 1),
    _f("a10", "25-NSE", 2021, 2, 1),     # opens a new stretch
    _f("a11", "8-K", 2021, 2, 5),        # its first 8-K
    _f("a12", "10-KT", 2021, 9, 1),      # its first annual
    _f("a13", "15-12B", 2022, 1, 3),
    _f("a14", "8-K", 2026, 12, 10),      # the collector's (after --until)
    _f("a15", "8-A12B", 2026, 12, 11),
]
UNTIL = date(2026, 12, 9)


def test_the_load_takes_every_listing_filing_and_each_stretchs_first_covers() -> None:
    got = [f["accession"] for f in VH.select(HISTORY, UNTIL)]
    assert got == ["a01", "a03", "a07", "a10", "a11", "a12", "a13"]


def test_the_choice_is_what_venue_evidence_reads_from_the_stored_rows() -> None:
    # the universe run reads covers by cover_candidates over the stored rows: the loaded rows must give the same
    picked = VH.select(HISTORY, UNTIL)
    stored = [{"form": f["form"], "acceptance_utc": f["accepted"], "accession": f["accession"],
               "cover_12b": {"rule": LV.RULE_VERSION, "kind": "NONE", "exchanges": [], "reason": ""}} for f in picked]
    read = {e.accession for e in FU.venue_evidence(stored)}
    assert read == {f["accession"] for f in picked}


@pytest.mark.parametrize("cut", [date(2010, 1, 1), date(2019, 6, 4), date(2021, 2, 2), date(2021, 3, 1),
                                 date(2026, 12, 12)])
def test_the_choice_is_prefix_stable_so_the_collector_continues_it(cut: date) -> None:
    whole = VH.select(HISTORY, date(2027, 1, 1))
    assert VH.select(HISTORY, cut) == [f for f in whole if f["accepted"] < VH.until_instant(cut)]


def test_the_cut_is_midnight_new_york_time() -> None:
    late = [_f("x1", "8-A12B", 2026, 12, 9, 4), _f("x2", "8-A12B", 2026, 12, 9, 5)]  # 23:00 and 00:00 ET
    assert [f["accession"] for f in VH.select(late, UNTIL)] == ["x1"]


def test_a_filing_listed_twice_is_chosen_once() -> None:
    assert len(VH.select([HISTORY[0], HISTORY[0]], UNTIL)) == 1


def _page(rows: list[tuple[str, str, str]]) -> dict:
    return {"accessionNumber": [r[0] for r in rows], "form": [r[1] for r in rows],
            "acceptanceDateTime": [r[2] for r in rows], "filingDate": ["x"] * len(rows)}


def test_the_submissions_history_reads_every_page() -> None:
    cik = "0000999001"
    top = {"cik": "999001", "filings": {"recent": _page([("0000999001-21-000002", "8-K", "2021-02-05T15:00:00.000Z")]),
                                        "files": [{"name": "CIK0000999001-submissions-001.json"}]}}
    old = _page([("0000999001-09-000001", "8-A12B", "2009-03-02T21:01:02.000Z")])
    sec = FakeSEC({VH.SUBMISSIONS_URL.format(name=f"CIK{cik}.json"): json.dumps(top).encode(),
                   VH.SUBMISSIONS_URL.format(name="CIK0000999001-submissions-001.json"): json.dumps(old).encode()})
    got = VH.submissions(sec, cik)
    assert [(f["accession"], f["form"]) for f in got] == [("0000999001-21-000002", "8-K"),
                                                          ("0000999001-09-000001", "8-A12B")]
    assert got[1]["accepted"] == datetime(2009, 3, 2, 21, 1, 2, tzinfo=UTC)
    assert all(u.startswith("https://data.sec.gov/submissions/") for u in sec.asked)


@pytest.mark.parametrize("page", [
    {"accessionNumber": ["a"], "form": [], "acceptanceDateTime": ["2021-02-05T15:00:00.000Z"]},
    {"accessionNumber": ["a"], "form": ["8-K"], "acceptanceDateTime": ["2021-02-05 15:00:00"]},
])
def test_a_malformed_submissions_page_is_refused(page: dict) -> None:
    with pytest.raises(ValueError):
        VH._block(page)


def test_it_is_a_fourth_producer_never_the_collectors_version() -> None:
    assert VH.PRODUCER_VERSION == "d1-venue-history-v1" != EC.PRODUCER_VERSION
    assert VH.PRODUCER not in ("edgar_collector", "price_capture", "universe_run")
    assert VH.STORE == EC.STORE == "d1_edgar_filings"
    assert set(EC.CODE) <= set(VH.CODE)  # every row is the collector's code's row
    assert {"ingestion/d1_forward/venue_history.py", "ingestion/d1_forward/reader.py",
            "ingestion/d1_forward/price_capture.py", "intelligence/people_events_pipeline/rules.py"} <= set(VH.CODE)
    assert VH.COMPANY_LIST_WRITER == "d1-price-capture-v1"
    assert VH.LISTING_FORMS == frozenset((*LV.REG_FORMS, *LV.REM_FORMS, *LV.BREAK_FORMS))


@pytest.mark.parametrize(("v", "want"), [(999001, "0000999001"), ("999001", "0000999001"), ("0", None),
                                         ("abc", None), ("12345678901", None), (None, None)])
def test_a_cik_is_ten_digits(v, want) -> None:
    assert VH.cik10(v) == want


def test_the_command_refuses_a_limit_below_one(tmp_path) -> None:
    with pytest.raises(SystemExit):
        VH.main(["load", "--company-list", "2026-12-09", "--until", "2026-12-09", "--limit", "0"], root=tmp_path,
                engine=object(), read=object(), fetch=lambda u: b"")


def test_the_until_instant() -> None:
    assert VH.until_instant(date(2026, 7, 1)) == datetime(2026, 7, 1, 4, tzinfo=UTC)
    assert VH.until_instant(date(2026, 12, 1)) - VH.until_instant(date(2026, 11, 30)) == timedelta(days=1)
