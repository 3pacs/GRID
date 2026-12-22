"""The D1 live evidence sample (GRID #1130 item 8, #1131 item 8): six verbatim lines of the live card record.

``docs/research/d1-live-sample/cards-20261218T011647Z-26898222.sample.jsonl`` holds lines copied byte for byte from
the production card record written by the scheduled card unit on 2026-12-18 (run
``cards-20261218T011647Z-26898222``): its ``run_start``, one CARD, one abstention, one contradicted setup, the 8-K/A
that contradicts it, and its ``run_end``. These tests re-check them offline, with no database and no price: each
line's own hash and each card's version id recompute; each kind follows from the evidence the card carries; nothing
reads an outcome, a ranking or a holdout session. The sample's README says which receipts tie it to the live record.
"""

from __future__ import annotations

import hashlib
import itertools
import json
from datetime import date, datetime
from pathlib import Path

import pytest

from analysis import d1_card_record as CR
from analysis import evidence_envelope as E
from ingestion.d1_forward import store as ST

SAMPLE = Path(__file__).resolve().parents[1] / "docs/research/d1-live-sample/cards-20261218T011647Z-26898222.sample.jsonl"
RUN = "cards-20261218T011647Z-26898222"
CARD = "d1-card:0001628280-26-079770"
ABSTENTION = "d1-card:0000066382-26-000180"
CONTRADICTED = "d1-card:0001376139-26-000054"
AMENDMENT = "d1-card:0001376139-26-000058"
HOLDOUT_END = date(2025, 12, 31)


def _lines() -> list[dict]:
    return [json.loads(raw) for raw in SAMPLE.read_bytes().splitlines()]


def _cards() -> dict[str, dict]:
    return {d["card_id"]: d for d in _lines() if d["kind"] == "card"}


def _chain(card: dict) -> dict[str, dict]:
    return {s["step"]: s for s in card["body"]["mechanism"]["chain"]}


def _invalidation(card: dict, starts: str) -> dict:
    (line,) = [i for i in card["body"]["invalidation"] if i["condition"].startswith(starts)]
    return line


def _t(v: str) -> datetime:
    return datetime.fromisoformat(v)


def test_the_sample_is_one_run_in_record_order() -> None:
    lines = _lines()
    assert [d["kind"] for d in lines] == ["run_start", "card", "card", "card", "card", "run_end"]
    assert {d["run_id"] for d in lines} == {RUN}
    assert {d["producer"] for d in lines} == {CR.PRODUCER}
    assert {d["producer_version"] for d in lines} == {CR.RECORD_VERSION}
    seqs = [d["seq"] for d in lines]
    assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs)
    assert set(_cards()) == {CARD, ABSTENTION, CONTRADICTED, AMENDMENT}


def test_every_line_hash_recomputes() -> None:
    """A line's ``sha256`` is the record's own rule over the rest of the line, so no field was edited."""
    for d in _lines():
        body = {k: v for k, v in d.items() if k != "sha256"}
        assert ST._line_sha(body) == d["sha256"], d["seq"]


#: The sample file and each line's sha256, as copied from the live record (README "Where it comes from"). A forged
#: line whose hashes were recomputed still fails here (review note 1 on #1800).
SAMPLE_SHA256 = "d54de1f50e3d11dc0042946ba33710dac7fba7d85dc3fbc88e32922f06f7dcf4"
LINE_SHA256 = {
    893: "77694eddea1dbd73e0b08b09f4300d72b5902636b1241ca6f790ac46416d5941",
    908: "944525a51277a5ee415939148dcd7705f8e84dffe4986fbced1d00716ee71877",
    1469: "b2d7df5c27e3ca47773513bacecb4b9d6fadfa7f03b3b418fdcf31455074e88b",
    1470: "1ba5c33c0173f44d29f8c237c3b7d398def7216232e6f621e53438ec23d0ab83",
    1717: "9424dbeac7c71fc8e767454aeeee83310fccaeffbb06be25c3fa7c8b6e249824",
    1836: "93904e27f0ca8304dd5bd00925a0a11c82e4c7d9f77a7d273fc14ad9d6af2ed3",
}


def test_the_sample_is_the_pinned_copy() -> None:
    assert hashlib.sha256(SAMPLE.read_bytes()).hexdigest() == SAMPLE_SHA256
    assert {d["seq"]: d["sha256"] for d in _lines()} == LINE_SHA256


def test_adjacent_lines_are_chained() -> None:
    """Where two sample lines are adjacent in the record (seq 1469 and 1470), the later names the earlier."""
    lines = _lines()
    pairs = [(a, b) for a, b in itertools.pairwise(lines) if b["seq"] == a["seq"] + 1]
    assert [(a["seq"], b["seq"]) for a, b in pairs] == [(1469, 1470)]
    for a, b in pairs:
        assert b["prev_sha256"] == a["sha256"]


def test_every_card_version_id_is_the_hash_of_its_canonical_body() -> None:
    for d in _cards().values():
        body = d["body"]
        assert E.canonical(body) == body
        vid = hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
                             .encode("ascii")).hexdigest()
        assert vid == d["version_id"], d["card_id"]
        assert d["card_kind"] == body["kind"] and body["card_id"] == d["card_id"]


def test_the_run_ended_ok_at_the_recorded_cutoff() -> None:
    start, end = _lines()[0], _lines()[-1]
    assert end["status"] == "OK" and end["written"] == start["records"] == 942
    assert _t(start["cutoff"]) <= _t(start["started_db"]) <= _t(end["ended_db"])
    for d in _cards().values():
        assert d["read"]["cutoff"] == start["cutoff"]


def test_nothing_reads_an_outcome_a_ranking_or_a_holdout_session() -> None:
    for d in _cards().values():
        b = d["body"]
        assert b["research_only"] is True
        assert b["outcome"]["status"] == "PENDING"
        assert b["ranking"]["value"] is None and b["recommendation"]["value"] is None
        assert b["priced_in"]["value"] == "UNKNOWN"
        sessions = [b["catalyst"]["day0"], *(b["already_moved"].get("sessions") or [])]
        assert all(date.fromisoformat(s) > HOLDOUT_END for s in sessions if s), d["card_id"]


def test_the_card_holds_every_step_of_its_chain() -> None:
    card = _cards()[CARD]
    b = card["body"]
    assert b["kind"] == "CARD" and b["abstention"]["reasons"] == []
    assert b["mechanism"]["family"] == "D1-F1" and "2.02" in b["mechanism"]["items"]
    assert {k: s["state"] for k, s in _chain(card).items()} == dict.fromkeys(
        ("FILING_VISIBLE", "D1_FAMILY", "SECURITY_AT_D", "DAY0_MOVE_AT_D"), "CONFIRMED")
    assert b["mechanism"]["counterexamples"] == [] and b["mechanism"]["causal_claim"]["value"] is False
    assert len(b["instrument"]["ids"]) == 1 and b["instrument"]["basis"] == "IDENTITY_RUN_AT_D"
    assert not [i for i in b["invalidation"] if i["state"] == "TRIGGERED"]
    moved = b["already_moved"]
    assert moved["state"] == "READ" and moved["reproduced"] is True and moved["day0"] == card["day0"]
    assert [x["session"] for x in moved["bars"]] == moved["sessions"]


def test_the_card_was_recorded_before_its_outcome_window() -> None:
    card, end = _cards()[CARD], _lines()[-1]
    opens = CR.outcome_window_opens(card["day0"])
    assert CR._iso(opens) == card["outcome_window_opens"]
    assert _t(end["ended_db"]) < opens


def test_the_abstention_is_withheld_at_d_and_contradicts_nothing() -> None:
    a = _cards()[ABSTENTION]
    b = a["body"]
    assert b["kind"] == "ABSTENTION" and b["mechanism"]["family"] == "D1-F1"
    (reason,) = b["abstention"]["reasons"]
    assert (reason["reason"], reason["decision_reason"], reason["class"]) == (
        "NOT_READ_AT_D", "BELOW_FLOOR", "OUTSIDE_BELOW_FLOOR")
    chain = _chain(a)
    assert chain["FILING_VISIBLE"]["state"] == chain["D1_FAMILY"]["state"] == "CONFIRMED"
    assert chain["SECURITY_AT_D"]["state"] == "BROKEN" and chain["SECURITY_AT_D"]["because"] == ["NOT_READ_AT_D"]
    assert chain["DAY0_MOVE_AT_D"]["state"] == "PENDING"
    assert b["already_moved"]["state"] == "NOT_READ" and b["already_moved"]["value"] is None
    assert _invalidation(a, "the event was not read at D")["state"] == "TRIGGERED"
    assert b["mechanism"]["counterexamples"] == []


def test_the_contradicted_setup_names_the_amendment_on_both_sides() -> None:
    cards = _cards()
    c, amd = cards[CONTRADICTED], cards[AMENDMENT]
    b = c["body"]
    assert b["kind"] == "ABSTENTION" and b["mechanism"]["family"] == "D1-F2"
    chain = _chain(c)
    assert chain["FILING_VISIBLE"]["state"] == chain["D1_FAMILY"]["state"] == "CONFIRMED"
    (cx,) = b["mechanism"]["counterexamples"]
    assert (cx["kind"], cx["basis"], cx["ids"]) == (
        "AN_8K_A_MAY_AMEND_IT", "SAME_FILER_SAME_PERIOD", ["sec-8k:0001376139-26-000058"])
    amended = _invalidation(c, "the filing is an amendment, or an 8-K/A amends it")
    assert amended["state"] == "TRIGGERED" and amended["amended_by"] == cx["ids"]
    (by,) = [x for x in b["inferred_links"] if x["kind"] == "AMENDED_BY"]
    assert by["class"] == "INFERRED" and by["link_id"] in cx["rests_on"]
    (amends,) = [x for x in amd["body"]["inferred_links"] if x["kind"] == "AMENDS"]
    assert amends["ids"] == ["sec-8k:0001376139-26-000054"] and amends["basis"] == by["basis"]
    assert b["catalyst"]["event_time"]["value"] == amd["body"]["catalyst"]["event_time"]["value"]
    assert amd["body"]["kind"] == "ABSTENTION"
    assert {r["reason"] for r in amd["body"]["abstention"]["reasons"]} == {"NOT_AN_8K", "NOT_A_D1_FAMILY"}


def test_the_contradiction_was_known_only_after_the_setups_window_opened() -> None:
    """The 8-K/A was public after day 0's outcome window opened, so the setup's earlier versions could not hold it;
    the README says so, and this pins it."""
    cards = _cards()
    c, amd = cards[CONTRADICTED], cards[AMENDMENT]
    opens = CR.outcome_window_opens(c["day0"])
    (obs,) = amd["body"]["observations"]
    assert _t(obs["first_public"]) > opens
    (by,) = [x for x in c["body"]["inferred_links"] if x["kind"] == "AMENDED_BY"]
    assert _t(by["known_at"]) > opens


@pytest.mark.parametrize("card_id", [CARD, ABSTENTION, CONTRADICTED, AMENDMENT])
def test_every_observation_is_a_sec_receipt_known_by_the_cutoff(card_id: str) -> None:
    d = _cards()[card_id]
    cutoff = _t(d["read"]["cutoff"])
    for o in d["body"]["observations"]:
        assert o["kind"] == "SEC_8K" and o["url"].startswith("https://www.sec.gov/Archives/edgar/data/")
        assert _t(o["first_public"]) <= _t(o["retrieved"]) <= _t(o["stored"]) <= cutoff
        assert o["version_id"] in d["body"]["event"]["version_ids"]
    for x in d["body"]["inferred_links"]:
        assert _t(x["known_at"]) <= cutoff
