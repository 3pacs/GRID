"""Link classes and the mechanism chain on research cards (GRID #1130 items 2 and 3; analysis/d1_research_cards.py).

Item 2: every link says what kind of relationship it records (observed, reference, ownership, financing or merely
inferred) and when it held. Item 3: the card traces the direct mechanism step by step, with what each step requires,
the record it rests on and its state, lists the counterexamples known by the cutoff, and never claims a link is
causal evidence.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest

from analysis import d1_edgar_headers as HD
from analysis import d1_event_envelopes as DE
from analysis import d1_research_cards as RC
from analysis import d1_selection as S
from analysis import evidence_envelope as E
from tests.test_d1_event_envelopes import decision, row
from tests.test_d1_research_cards import (
    ACC1,
    AT,
    DAY0,
    DAY_PREV,
    PERMA,
    D,
    bar_read,
    hist,
    linked,
    row_at,
)


def moved(day0_close: str | None = "105") -> dict:
    reads = {DAY_PREV: bar_read(DAY_PREV, "100"), DAY0: bar_read(DAY0, day0_close)}
    return RC.already_moved_of(DAY0, D, [DAY_PREV, DAY0], reads)


def chain(card: dict) -> dict[str, str]:
    return {s["step"]: s["state"] for s in card["body"]["mechanism"]["chain"]}


def counter(card: dict) -> list[str]:
    return [c["kind"] for c in card["body"]["mechanism"]["counterexamples"]]


# ------------------------------------------------------------------------------------------------ item 2


def test_every_link_kind_has_one_class_and_ownership_and_financing_are_reserved() -> None:
    assert set(E.LINK_CLASS) == set(E.LINK_KINDS) and set(E.LINK_CLASS.values()) <= set(E.LINK_CLASSES)
    assert E.LINK_CLASS == {E.SECURITY: E.REFERENCE, E.EVENT_TIME: E.OBSERVED, E.AMENDS: E.INFERRED,
                            E.AMENDED_BY: E.INFERRED}
    assert E.OWNERSHIP not in E.LINK_CLASS.values() and E.FINANCING not in E.LINK_CLASS.values()  # none in v1


def test_the_class_is_shown_but_not_hashed_into_the_link() -> None:
    body = {"ids": [], "basis": "B", "known_at": AT, "known_at_basis": "K", "effective": {"value": None,
                                                                                     "basis": "B"},
            "source": {"record": "r"}}
    x = E.link(E.EVENT_TIME, f"sec-8k:{ACC1}", body)
    assert x.link_class == E.OBSERVED and x.record()["class"] == E.OBSERVED
    assert "class" not in x.body and x.link_id == E.link(E.EVENT_TIME, f"sec-8k:{ACC1}", dict(body)).link_id


def test_a_card_shows_each_link_s_class_and_when_it_held(tmp_path: Path) -> None:
    h = linked(tmp_path)
    (sec,) = h.links_of(E.SECURITY)
    later = E.link(E.SECURITY, h.event_id, {**sec.body, "known_at": sec.known_at + timedelta(minutes=5)})
    h2 = E.EventHistory(h.event_id, h.status, h.versions, h.exclusion, h.reason, (sec, later), h.listing)
    shown = RC.card_of(h2, AT + timedelta(minutes=10))["body"]["inferred_links"]
    first, second = sorted(shown, key=lambda x: x["known_at"])
    assert first["class"] == second["class"] == E.REFERENCE
    assert first["valid"] == {"from": first["known_at"], "until": second["known_at"],
                              "until_basis": "A_LATER_LINK_OF_THIS_KIND"}
    assert second["valid"] == {"from": second["known_at"], "until": None, "until_basis": RC.OPEN_AT_CUTOFF}
    assert first["effective"] == E.canonical({"value": sec.body["effective"]["value"],
                                              "basis": sec.body["effective"]["basis"]})


# ------------------------------------------------------------------------------------------------ item 3


def test_a_card_read_at_d_confirms_every_step_and_claims_no_cause(tmp_path: Path) -> None:
    card = RC.card_of(linked(tmp_path), AT, moved())
    assert card["kind"] == RC.CARD
    assert chain(card) == {"FILING_VISIBLE": RC.CONFIRMED, "D1_FAMILY": RC.CONFIRMED, "SECURITY_AT_D": RC.CONFIRMED,
                           "DAY0_MOVE_AT_D": RC.CONFIRMED}
    steps = card["body"]["mechanism"]["chain"]
    assert all(s["requires"] for s in steps) and steps[2]["rests_on"] == [x["link_id"] for x in
                                                                           card["body"]["inferred_links"]]
    assert len(steps[3]["rests_on"]) == 2  # both bars' content hashes
    m = card["body"]["mechanism"]
    assert m["counterexamples"] == [] and m["second_order"] == {"steps": [], "basis": RC.NO_SECOND_ORDER}
    assert m["causal_claim"] == {"value": False, "basis": RC.NOT_CAUSAL}


def test_steps_not_yet_known_are_pending(tmp_path: Path) -> None:
    card = RC.card_of(hist(rows=[row_at()]), AT)  # no decision by the cutoff, no move read
    assert chain(card) == {"FILING_VISIBLE": RC.CONFIRMED, "D1_FAMILY": RC.CONFIRMED, "SECURITY_AT_D": RC.PENDING,
                           "DAY0_MOVE_AT_D": RC.PENDING}
    assert RC.card_of(linked(tmp_path), AT)["body"]["mechanism"]["chain"][3]["state"] == RC.PENDING


@pytest.mark.parametrize(("perma", "over"), [
    (PERMA, {"class": "EXCLUDED", "status": S.EXCLUDED_INPUT, "exclusion_kind": "a", "reason": "NO_BARS_BY_D"}),
    (None, {"class": "EXCLUDED", "status": S.EXCLUDED_INPUT, "reason": "NO_SECURITY"}),
])
def test_a_security_not_read_at_d_breaks_that_step(tmp_path: Path, perma: str | None, over: dict) -> None:
    card = RC.card_of(hist(tmp_path, rows=[row_at()], dec=decision(ACC1, perma, **over)), AT)
    assert chain(card)["SECURITY_AT_D"] == RC.BROKEN and card["kind"] == RC.ABSTENTION


def test_a_move_that_does_not_reproduce_breaks_that_step_and_is_a_counterexample(tmp_path: Path) -> None:
    card = RC.card_of(linked(tmp_path), AT, moved(None))
    assert chain(card)["DAY0_MOVE_AT_D"] == RC.BROKEN and counter(card) == [RC.MOVE_NOT_REPRODUCED]
    flat = RC.card_of(linked(tmp_path / "z"), AT, moved("100"))  # a zero move
    assert chain(flat)["DAY0_MOVE_AT_D"] == RC.BROKEN


def test_a_revised_filing_and_an_amendment_break_their_steps(tmp_path: Path) -> None:
    r1 = row_at()
    r2 = {**row_at(), "row_id": 2, "items": ["2.02"]}
    r2["row_sha256"] = r1["row_sha256"][::-1]
    revised = RC.card_of(hist(tmp_path, rows=[r1, r2], dec=decision(ACC1, PERMA)), AT)
    assert chain(revised)["FILING_VISIBLE"] == RC.BROKEN and counter(revised)[0] == RC.REVISED_INPUT
    amendment = RC.card_of(hist(rows=[row(ACC1, form="8-K/A")]), AT)
    assert chain(amendment)["D1_FAMILY"] == RC.BROKEN


def test_an_8k_a_taken_to_amend_the_event_is_a_counterexample_and_triggers_its_invalidation(tmp_path: Path) -> None:
    h = linked(tmp_path)
    back = E.link(E.AMENDED_BY, h.event_id, {
        "ids": [DE.event_id("0000999001-26-000099")], "basis": "SAME_FILER_SAME_PERIOD", "known_at": AT,
        "known_at_basis": "K", "effective": {"value": DAY0, "basis": "P"}, "source": {"record": "edgar_headers"}})
    h2 = E.EventHistory(h.event_id, h.status, h.versions, h.exclusion, h.reason, (*h.links, back), h.listing)
    card = RC.card_of(h2, AT, moved())
    (c,) = card["body"]["mechanism"]["counterexamples"]
    assert c == {"kind": "AN_8K_A_MAY_AMEND_IT", "rests_on": [back.link_id], "ids": list(back.ids),
                 "basis": "SAME_FILER_SAME_PERIOD"}
    (inv,) = [i for i in card["body"]["invalidation"] if "8-K/A" in i["condition"]]
    assert inv["state"] == RC.TRIGGERED and "SAME_FILER_SAME_PERIOD" in inv["basis"]
    assert inv["amended_by"] == list(back.ids)
    plain = [i for i in RC.card_of(h, AT)["body"]["invalidation"] if "8-K/A" in i["condition"]]
    assert plain[0]["state"] == RC.NOT_CHECKED  # nothing known: not "not triggered"
    assert card["kind"] == RC.CARD  # listed, not a new abstention rule: §10.9's rules are unchanged


def test_disagreeing_event_dates_are_a_counterexample(tmp_path: Path) -> None:
    h = linked(tmp_path)

    def et(day) -> E.Link:
        return E.link(E.EVENT_TIME, h.event_id, {"ids": [], "basis": "SGML_PERIOD_OF_REPORT", "known_at": AT,
                                                 "known_at_basis": "K",
                                                 "effective": {"value": day, "basis": "SGML_PERIOD_OF_REPORT"},
                                                 "source": {"record": "edgar_headers", "n": str(day)}})

    links = (*h.links, et(DAY0), et(DAY_PREV))
    h2 = E.EventHistory(h.event_id, h.status, h.versions, h.exclusion, h.reason, links, h.listing)
    card = RC.card_of(h2, AT)
    assert RC.EVENT_TIMES_DISAGREE in counter(card)
    assert sorted(x["class"] for x in card["body"]["inferred_links"]) == [E.OBSERVED, E.OBSERVED, E.REFERENCE]


def test_a_move_that_does_not_reproduce_is_broken_even_when_the_event_abstains_already(tmp_path: Path) -> None:
    over = {"class": "EXCLUDED", "status": S.EXCLUDED_INPUT, "exclusion_kind": "a", "reason": "NO_BARS_BY_D"}
    h = hist(tmp_path, rows=[row_at()], dec=decision(ACC1, PERMA, **over))
    card = RC.card_of(h, AT, moved(None))
    assert RC.MOVE_NOT_REPRODUCED not in counter(card)  # only an event that would be a card gets that reason
    assert chain(card)["DAY0_MOVE_AT_D"] == RC.BROKEN



# ------------------------------------------------------------------------------------------------ #1761 review notes

AMA, AMB = "0000999001-26-000099", "0000999001-26-000098"


def amended_by(h: E.EventHistory, acc: str, basis: str, at=AT) -> E.Link:
    return E.link(E.AMENDED_BY, h.event_id, {
        "ids": [DE.event_id(acc)], "basis": basis, "known_at": at, "known_at_basis": "K",
        "effective": {"value": DAY0, "basis": "P"}, "source": {"record": "edgar_headers", "a": acc, "b": basis}})


def with_links(h: E.EventHistory, *extra: E.Link) -> E.EventHistory:
    return E.EventHistory(h.event_id, h.status, h.versions, h.exclusion, h.reason, (*h.links, *extra), h.listing)


def amendment_line(card: dict) -> dict:
    (inv,) = [i for i in card["body"]["invalidation"] if "8-K/A" in i["condition"]]
    return inv


@pytest.mark.parametrize("basis", [HD.AMENDS_MANY, HD.AMENDS_UNSURE])
def test_an_unsettled_amendment_does_not_trigger_the_invalidation(tmp_path: Path, basis: str) -> None:
    h = linked(tmp_path)
    inv = amendment_line(RC.card_of(with_links(h, amended_by(h, AMA, basis)), AT))
    assert inv["state"] == RC.NOT_CHECKED and basis in inv["basis"] and "not settled" in inv["basis"]
    assert inv["amended_by"] == [DE.event_id(AMA)]
    both = amendment_line(RC.card_of(with_links(h, amended_by(h, AMA, basis),
                                                amended_by(h, AMB, HD.AMENDS_ONE)), AT))
    assert both["state"] == RC.TRIGGERED and both["amended_by"] == [DE.event_id(AMB)]  # only the settled one


def test_a_filing_that_is_itself_an_8k_a_says_so() -> None:
    inv = amendment_line(RC.card_of(hist(rows=[row(ACC1, form="8-K/A")]), AT))
    assert inv == {"condition": "the filing is an amendment, or an 8-K/A amends it", "state": RC.TRIGGERED,
                   "basis": "THE_FILING_IS_AN_8K_A"}


def test_two_amendments_both_stand_and_a_link_closes_only_at_one_naming_the_same_amendment(tmp_path: Path) -> None:
    h = linked(tmp_path)
    a1 = amended_by(h, AMA, HD.AMENDS_ONE, AT - timedelta(minutes=2))
    b1 = amended_by(h, AMB, HD.AMENDS_ONE, AT - timedelta(minutes=1))
    a2 = amended_by(h, AMA, HD.AMENDS_MANY, AT)
    shown = {x["link_id"]: x["valid"] for x in RC.card_of(with_links(h, a1, b1, a2), AT)["body"]["inferred_links"]}
    t = lambda x: E.canonical({"t": x})["t"]
    assert shown[b1.link_id] == {"from": t(b1.known_at), "until": None, "until_basis": RC.OPEN_AT_CUTOFF}
    assert shown[a1.link_id]["until"] == t(a2.known_at)  # not b1's: another amendment does not close it
    assert shown[a1.link_id]["until_basis"] == "A_LATER_LINK_WITH_THE_SAME_IDS"
    assert shown[a2.link_id]["until"] is None


def test_a_move_that_does_not_reproduce_rests_on_its_bars(tmp_path: Path) -> None:
    m = moved("100")  # a zero move: both bars read, so both hashes are there
    card = RC.card_of(linked(tmp_path), AT, m)
    (c,) = [x for x in card["body"]["mechanism"]["counterexamples"] if x["kind"] == RC.MOVE_NOT_REPRODUCED]
    assert c["rests_on"] == [b["content_sha256"] for b in m["bars"]] and len(c["rests_on"]) == 2
    assert c["rests_on"] == card["body"]["mechanism"]["chain"][3]["rests_on"]


def test_a_broken_step_says_which_reasons_broke_it(tmp_path: Path) -> None:
    over = {"class": "EXCLUDED", "status": S.EXCLUDED_INPUT, "exclusion_kind": "a", "reason": "NO_BARS_BY_D"}
    m = moved(None)
    steps = {s["step"]: s for s in RC.card_of(hist(tmp_path, rows=[row_at()], dec=decision(ACC1, PERMA, **over)),
                                              AT, m)["body"]["mechanism"]["chain"]}
    assert steps["SECURITY_AT_D"]["because"] == [RC.NOT_READ_AT_D]  # the read failed, not the link
    assert steps["DAY0_MOVE_AT_D"]["because"] == [f"MOVE_{m['state']}"] and m["state"] != RC.READ
    assert steps["FILING_VISIBLE"]["because"] == [] and steps["D1_FAMILY"]["because"] == []
    ok = {s["step"]: s for s in RC.card_of(linked(tmp_path / "ok"), AT, moved())["body"]["mechanism"]["chain"]}
    assert all(s["because"] == [] for s in ok.values())
    broken = RC.card_of(linked(tmp_path / "flat"), AT, moved("100"))["body"]["mechanism"]["chain"][3]
    assert broken["because"] == [RC.MOVE_NOT_REPRODUCED]
    amendment = RC.card_of(hist(rows=[row(ACC1, form="8-K/A")]), AT)["body"]["mechanism"]["chain"][1]
    assert amendment["because"] == [RC.NOT_AN_8K]



# ------------------------------------------------------------------------------------------------ #1763 review notes


def test_a_security_link_naming_another_security_replaces_the_earlier_one(tmp_path: Path) -> None:
    h = linked(tmp_path)
    (sec,) = h.links_of(E.SECURITY)
    other = E.link(E.SECURITY, h.event_id, {**sec.body, "ids": ["tiingo-perma:OTHER0000"],
                                            "known_at": sec.known_at + timedelta(minutes=5)})
    card = RC.card_of(with_links(h, other), AT + timedelta(minutes=10))
    shown = {x["link_id"]: x["valid"] for x in card["body"]["inferred_links"]}
    t = lambda x: E.canonical({"t": x})["t"]
    assert shown[sec.link_id] == {"from": t(sec.known_at), "until": t(other.known_at),
                                  "until_basis": "A_LATER_LINK_OF_THIS_KIND"}  # replaced, though the ids differ
    assert shown[other.link_id]["until"] is None
