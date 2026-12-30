"""intelligence.regime.treasury_calendar (treasury-calendar/1, #1310): Treasury refunding days from the published schedule."""

from __future__ import annotations

import copy
import json
from datetime import date

import pytest

from intelligence.regime import treasury_calendar as TC

EST, REF = TC.KINDS
SHIPPED = json.loads(TC.SCHEDULE_FILE.read_text())


def test_the_shipped_schedule_holds_the_published_february_2027_days():
    rows = {(r.kind, r.day.isoformat()) for r in TC.load_schedule()}
    assert {(EST, "2027-02-01"), (REF, "2027-02-03")} <= rows
    assert date(2027, 2, 1).weekday() == 0 and date(2027, 2, 3).weekday() == 2     # Treasury: Monday and Wednesday


@pytest.mark.parametrize(("as_of", "status", "today", "nxt", "ended"), [
    ("2026-12-25", "ok", [], {EST: 38, REF: 40}, []),
    ("2027-01-31", "ok", [], {EST: 1, REF: 3}, []),
    ("2027-02-01", "partial", [EST], {REF: 2}, [EST]),
    ("2027-02-02", "partial", [], {REF: 1}, [EST]),
    ("2027-02-03", "stale", [REF], {}, [EST, REF]),
    ("2027-02-04", "stale", [], {}, [EST, REF]),
])
def test_state_across_the_quarter(as_of, status, today, nxt, ended):
    st = TC.treasury_state(date.fromisoformat(as_of), TC.parse_schedule(SHIPPED))
    assert (st["status"], st["today"], st["ended"]) == (status, today, ended)
    assert {k: v["days_away"] for k, v in st["next"].items()} == nxt


@pytest.mark.parametrize("as_of", ["2019-06-14", "2026-12-23", "2026-12-24"])
def test_a_date_is_unknown_up_to_and_on_the_day_it_was_entered(as_of):
    st = TC.treasury_state(date.fromisoformat(as_of), TC.parse_schedule(SHIPPED))
    assert st["status"] == "unknown" and "next" not in st and "today" not in st


def test_no_release_time_is_ever_given():
    st = TC.treasury_state(date(2026, 12, 28), TC.parse_schedule(SHIPPED))
    assert [v["release_time"] for v in st["next"].values()] == [None, None]
    assert "no release time" in st["basis"]


def test_a_later_quarter_added_later_does_not_change_an_earlier_record():
    doc = copy.deepcopy(SHIPPED)
    before = TC.treasury_state(date(2027, 2, 2), TC.parse_schedule(doc))
    doc["releases"].append({"kind": EST, "date": "2027-05-03", "entered_on": "2027-02-03", "url": SHIPPED["releases"][0]["url"]})
    doc["releases"].reverse()                                        # file order does not matter
    assert TC.treasury_state(date(2027, 2, 2), TC.parse_schedule(doc)) == before
    assert TC.treasury_state(date(2027, 2, 4), TC.parse_schedule(doc))["next"][EST]["date"] == "2027-05-03"


@pytest.mark.parametrize(("change", "message"), [
    ({"kind": "auction"}, "unknown release kind"),
    ({"date": "2027-02-06"}, "weekend"),
    ({"date": "2027-02-30"}, "day"),
    ({"entered_on": "soon"}, "isoformat"),
    ({"url": "https://example.com/x"}, "not a Treasury page"),
])
def test_a_bad_row_is_refused(change, message):
    doc = copy.deepcopy(SHIPPED)
    doc["releases"][0].update(change)
    with pytest.raises(ValueError, match=message):
        TC.parse_schedule(doc)


def test_a_wrong_version_an_empty_list_and_a_repeat_are_refused():
    for doc, message in (({**SHIPPED, "version": "x"}, "not a"), ({**SHIPPED, "releases": []}, "no release"),
                         ({**SHIPPED, "releases": SHIPPED["releases"] + SHIPPED["releases"][:1]}, "twice")):
        with pytest.raises(ValueError, match=message):
            TC.parse_schedule(doc)
