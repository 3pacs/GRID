"""Research cards and abstentions for D1 8-K events (GRID #1131, slices 1 and 2). Pure: envelope histories are built by
hand through ``analysis.d1_event_envelopes.history_from_read``; links come from real run records written by
``store.RunLog`` (the helpers of ``tests/test_d1_event_envelopes.py``)."""

from __future__ import annotations

import io
import json
import re
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import d1_event_envelopes as DE
from analysis import d1_forward_universe as FU
from analysis import d1_research_cards as RC
from analysis import d1_visibility as V
from analysis import evidence_envelope as E
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import universe_run as UR
from tests.test_d1_event_envelopes import (
    ACC1,
    ENDED,
    A,
    decide_run,
    decision,
    read,
    row,
)

ROOT = Path(__file__).resolve().parents[1]
PERMA = "US000000000001"
AT = ENDED + timedelta(minutes=1)


def links_for(tmp_path: Path, decisions: list[dict], at=AT) -> dict:
    decide_run(tmp_path, "r1", decisions)
    links, problems = DE.decision_links(tmp_path, at, [UR.PRODUCER_VERSION])
    assert problems == []
    return links


def hist(tmp_path: Path | None = None, *, rows=None, status=V.VISIBLE, dec: dict | None = None, at=AT,
         acc: str = ACC1) -> E.EventHistory:
    rows = rows if rows is not None else [row(acc)]
    links = ()
    if dec is not None:
        links = links_for(tmp_path, [dec], at).get(acc, ())
    return DE.history_from_read(read(rows, status, key=acc), at, links=links, listing=DE.LISTED_RECEIPT)


def reasons(rec: dict) -> list[str]:
    return [r["reason"] for r in rec["body"]["abstention"]["reasons"]]


# ------------------------------------------------------------------------------------------------ card vs abstention

def test_an_event_read_at_d_is_a_card_with_its_instrument_horizons_and_mechanism(tmp_path: Path) -> None:
    rec = RC.card_of(hist(tmp_path, dec=decision(ACC1, PERMA)), AT)
    b = rec["body"]
    assert rec["kind"] == b["kind"] == RC.CARD and reasons(rec) == []
    assert rec["card_id"] == f"d1-card:{ACC1}"
    assert b["instrument"]["ids"] == [f"tiingo-perma:{PERMA}"] and b["instrument"]["basis"] == "IDENTITY_RUN_AT_D"
    assert b["instrument"]["known_at"] == "2026-12-17T01:01:30.000000Z"  # canonical text
    assert [h["label"] for h in b["horizons"]] == ["+5", "+20"]
    assert b["mechanism"]["family"] == "D1-F1" and b["mechanism"]["items"] == ["2.02", "9.01"]
    assert b["catalyst"]["day0"] == "2026-12-16" and b["catalyst"]["basis"] == "EDGAR_ACCEPTANCE"
    assert len(b["observations"]) == 1 and b["observations"][0]["url"].startswith("https://www.sec.gov/")
    assert b["inferred_links"][0]["ids"] == [f"tiingo-perma:{PERMA}"]
    assert all(c["state"] == RC.NOT_CHECKED for c in b["competing_explanations"]) and b["competing_explanations"]
    assert {i["state"] for i in b["invalidation"]} <= {RC.NOT_TRIGGERED, RC.NOT_CHECKED}
    assert b["freshness"]["listing"] == DE.LISTED_RECEIPT


def test_a_card_is_research_only_with_no_outcome_price_or_ranking(tmp_path: Path) -> None:
    b = RC.card_of(hist(tmp_path, dec=decision(ACC1, PERMA)), AT)["body"]
    assert b["research_only"] is True
    assert b["recommendation"] == {"value": None, "basis": "RESEARCH_ONLY_NO_TRADE_RECOMMENDATION"}
    assert b["priced_in"]["value"] == "UNKNOWN"
    assert b["already_moved"] == {"value": None, "state": RC.NOT_READ, "basis": "NOT_READ"}  # no move read given
    assert b["price_invalidation"]["value"] is None and b["ranking"]["value"] is None
    assert b["outcome"]["status"] == "PENDING"
    text = json.dumps(b, default=str)
    assert "median_dollar_volume" not in text and "2.5e7" not in text and "25000000" not in text


@pytest.mark.parametrize("status", [V.NOT_VISIBLE, V.UNPROVEN, V.AMBIGUOUS, V.INCONSISTENT])
def test_a_filing_not_proven_visible_abstains_and_shows_no_content(tmp_path: Path, status) -> None:
    rec = RC.card_of(hist(tmp_path, status=status, dec=decision(ACC1, PERMA)), AT)
    assert rec["kind"] == RC.ABSTENTION and reasons(rec)[0] == RC.NO_VISIBLE_VERSION
    assert rec["body"]["observations"] == [] and "2.02" not in json.dumps(rec["body"]["observations"])


def test_a_missing_key_abstains() -> None:
    h = DE.history_from_read(RD.Read(ACC1, RD.MISSING), AT)
    rec = RC.card_of(h, AT)
    assert reasons(rec) == [RC.NO_VISIBLE_VERSION, RC.NOT_DECIDED_BY_CUTOFF]
    assert rec["body"]["instrument"]["basis"] == RC.NOT_DECIDED_BY_CUTOFF


def test_a_revised_filing_abstains_and_triggers_its_invalidation(tmp_path: Path) -> None:
    first = row(ACC1, row_id=10)
    second = row(ACC1, row_id=11, sic={"0000999001": "7372"}, stored=first["stored_at"] + timedelta(minutes=5),
                 retrieved=first["retrieved_at"] + timedelta(minutes=5))
    rec = RC.card_of(hist(tmp_path, rows=[first, second], dec=decision(ACC1, PERMA)), AT)
    assert reasons(rec) == [RC.REVISED_INPUT] and len(rec["body"]["observations"]) == 2
    assert rec["body"]["invalidation"][0]["state"] == RC.TRIGGERED


def test_an_amendment_abstains(tmp_path: Path) -> None:
    rec = RC.card_of(hist(tmp_path, rows=[row(ACC1, form="8-K/A")], dec=decision(ACC1, PERMA)), AT)
    assert reasons(rec) == [RC.NOT_AN_8K] and rec["body"]["invalidation"][1]["state"] == RC.TRIGGERED


def test_an_8k_outside_the_d1_families_abstains(tmp_path: Path) -> None:
    rec = RC.card_of(hist(tmp_path, rows=[row(ACC1, items=("5.02",))], dec=decision(ACC1, PERMA)), AT)
    assert reasons(rec) == [RC.NOT_A_D1_FAMILY]
    assert rec["body"]["abstention"]["reasons"][0]["items"] == ["5.02"]


def test_an_event_not_decided_by_the_cutoff_abstains() -> None:
    rec = RC.card_of(hist(), AT)
    assert reasons(rec) == [RC.NOT_DECIDED_BY_CUTOFF]
    assert {i["state"] for i in rec["body"]["invalidation"][2:]} == {RC.NOT_CHECKED}


def test_an_event_with_no_security_at_d_abstains_with_the_decision_s_reason(tmp_path: Path) -> None:
    rec = RC.card_of(hist(tmp_path, dec=decision(ACC1, None)), AT)
    (r,) = rec["body"]["abstention"]["reasons"]
    assert r == {"reason": RC.NO_SECURITY_AT_D, "class": "EXCLUDED", "decision_reason": "NO_SECURITY"}
    assert rec["body"]["invalidation"][2]["state"] == RC.TRIGGERED


@pytest.mark.parametrize("cls", [FU.OUTSIDE_BELOW_FLOOR, FU.NOT_ELIGIBLE, FU.EXCLUDED])
def test_a_linked_event_not_read_at_d_abstains(tmp_path: Path, cls) -> None:
    rec = RC.card_of(hist(tmp_path, dec=decision(ACC1, PERMA, **{"class": cls, "reason": "R"})), AT)
    (r,) = rec["body"]["abstention"]["reasons"]
    assert (r["reason"], r["class"], r["decision_reason"]) == (RC.NOT_READ_AT_D, cls, "R")
    assert rec["body"]["instrument"]["ids"] == [f"tiingo-perma:{PERMA}"]  # the link is still shown
    assert rec["body"]["invalidation"][3]["state"] == RC.TRIGGERED


def test_every_reason_that_applies_is_listed_in_order(tmp_path: Path) -> None:
    rec = RC.card_of(hist(tmp_path, rows=[row(ACC1, form="8-K/A", items=("5.02",))], dec=decision(ACC1, None)), AT)
    assert reasons(rec) == [RC.NOT_AN_8K, RC.NOT_A_D1_FAMILY, RC.NO_SECURITY_AT_D]
    assert [x for x in RC.REASONS if x in reasons(rec)] == reasons(rec)


def test_an_invalid_envelope_abstains() -> None:
    bad = DE.history_from_read(read([row(ACC1, retrieved=AT - timedelta(days=1))]), AT)  # retrieved before public
    assert bad.status == E.ENVELOPE_INVALID
    assert reasons(RC.card_of(bad, AT))[0] == RC.NO_VISIBLE_VERSION


def test_an_event_out_on_its_form_or_family_is_not_also_counted_as_undecided() -> None:
    # note 4 on #1746: the universe run decides only family 8-Ks, so these are never decided
    fam = RC.card_of(hist(rows=[row(ACC1, items=("5.02",))]), AT)
    form = RC.card_of(hist(rows=[row(ACC1, form="8-K/A")]), AT)
    assert reasons(fam) == [RC.NOT_A_D1_FAMILY] and reasons(form) == [RC.NOT_AN_8K]
    assert RC.summary([fam, form])["abstention_reasons"] == {RC.NOT_AN_8K: 1, RC.NOT_A_D1_FAMILY: 1}


def _again(x: E.Link, later: timedelta, **decision_over) -> E.Link:
    """The same link as a second run would make it: known ``later``, from another run, maybe saying otherwise."""
    body = json.loads(json.dumps(x.body, default=str))
    body["known_at"] = x.known_at + later
    body["effective"]["value"] = x.body["effective"]["value"]
    body["source"]["run_id"] = "r2"
    body["decision"].update(decision_over)
    return E.link(E.SECURITY, x.subject, body)


def test_of_two_agreeing_security_links_the_last_known_is_shown(tmp_path: Path) -> None:
    # note 2 on #1746: whatever order the links come in
    (x,) = links_for(tmp_path, [decision(ACC1, PERMA)])[ACC1]
    y = _again(x, timedelta(minutes=5))
    at = y.known_at
    for order in ((x, y), (y, x)):
        h = DE.history_from_read(read([row(ACC1)]), at, links=order)
        rec = RC.card_of(h, at)
        assert rec["kind"] == RC.CARD and rec["body"]["instrument"]["link_id"] == y.link_id


def test_security_links_that_disagree_abstain(tmp_path: Path) -> None:
    (x,) = links_for(tmp_path, [decision(ACC1, PERMA)])[ACC1]
    y = _again(x, timedelta(minutes=5), **{"class": FU.EXCLUDED, "reason": "R"})
    rec = RC.card_of(DE.history_from_read(read([row(ACC1)]), y.known_at, links=(x, y)), y.known_at)
    assert reasons(rec) == [RC.SECURITY_LINKS_DISAGREE, RC.NOT_READ_AT_D]
    assert rec["body"]["instrument"]["link_id"] == y.link_id


def test_a_card_refuses_a_version_stored_after_its_cutoff() -> None:
    # note 1 on #1746: a history read at a later cutoff, carded at an earlier one
    h = hist()
    stored = h.current.content["clocks"]["stored"]["value"]
    with pytest.raises(E.EnvelopeError, match="after the cutoff"):
        RC.card_of(h, stored - timedelta(microseconds=1))
    assert RC.card_of(h, stored)["kind"] == RC.ABSTENTION


def test_an_f2_card_names_its_items_and_mechanism(tmp_path: Path) -> None:
    rec = RC.card_of(hist(tmp_path, rows=[row(ACC1, items=("1.01",))], dec=decision(ACC1, PERMA, family="D1-F2")),
                     AT)
    assert rec["kind"] == RC.CARD and rec["body"]["mechanism"]["family"] == "D1-F2"
    assert rec["body"]["mechanism"]["statement"] == RC.MECHANISM["D1-F2"]


# ------------------------------------------------------------------------------------------------ ids and versions

def test_the_card_id_is_stable_and_the_version_follows_what_was_known(tmp_path: Path) -> None:
    before = RC.card_of(hist(), ENDED - timedelta(seconds=1))  # read before the decision log ended
    again = RC.card_of(hist(at=ENDED - timedelta(seconds=1)), ENDED - timedelta(seconds=1))
    after = RC.card_of(hist(tmp_path, dec=decision(ACC1, PERMA)), AT)
    later = RC.card_of(DE.history_from_read(read([row(ACC1)]), AT + timedelta(days=3),
                                            links=links_for(tmp_path / "x", [decision(ACC1, PERMA)])[ACC1],
                                            listing=DE.LISTED_RECEIPT), AT + timedelta(days=3))
    assert before["card_id"] == after["card_id"] == later["card_id"]
    assert before["kind"] == RC.ABSTENTION and after["kind"] == RC.CARD
    assert before["version_id"] == again["version_id"] != after["version_id"]
    assert after["version_id"] == later["version_id"]  # the same knowledge at a later cutoff: the same version
    assert after["read"]["cutoff"] != later["read"]["cutoff"]
    assert later["read"]["stored_to_cutoff_us"] > after["read"]["stored_to_cutoff_us"] > 0


def test_the_version_id_is_the_hash_of_the_canonical_body(tmp_path: Path) -> None:
    import hashlib

    rec = RC.card_of(hist(tmp_path, dec=decision(ACC1, PERMA)), AT)
    blob = json.dumps(rec["body"], sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    assert rec["version_id"] == hashlib.sha256(blob).hexdigest()
    assert "cutoff" not in rec["body"]


def test_latencies_are_integer_microseconds_along_the_clocks(tmp_path: Path) -> None:
    rec = RC.card_of(hist(tmp_path, dec=decision(ACC1, PERMA)), AT)
    lat = rec["body"]["freshness"]["latency_us"]
    r = row(ACC1)
    assert lat["first_public_to_retrieved"] == (r["retrieved_at"] - r["acceptance_utc"]) // timedelta(microseconds=1)
    assert lat["retrieved_to_stored"] == 1_000_000
    assert lat["stored_to_link"] == (ENDED - r["stored_at"]) // timedelta(microseconds=1)
    assert all(isinstance(v, int) for v in lat.values())


def test_a_card_refuses_a_link_or_version_known_after_its_cutoff(tmp_path: Path) -> None:
    h = hist(tmp_path, dec=decision(ACC1, PERMA))
    with pytest.raises(E.EnvelopeError, match="after the cutoff"):
        RC.card_of(h, ENDED - timedelta(seconds=1))
    with pytest.raises(RC.CardError, match="aware"):
        RC.card_of(h, AT.replace(tzinfo=None))


def test_a_history_of_another_source_is_refused() -> None:
    with pytest.raises(RC.CardError, match="not an 8-K event id"):
        RC.card_id("sec-form4:0000999001-26-000001")


# ------------------------------------------------------------------------------------------------ queue and command

def test_cards_are_one_per_event_in_id_order_and_the_summary_counts_them(tmp_path: Path) -> None:
    acc2 = "0000999001-26-000002"
    links = links_for(tmp_path, [decision(ACC1, PERMA), decision(acc2, None)])
    hs = [DE.history_from_read(read([row(acc2)], key=acc2), AT, links=links[acc2]),
          DE.history_from_read(read([row(ACC1)]), AT, links=links[ACC1])]
    recs = RC.cards(hs, AT)
    assert [r["card_id"] for r in recs] == [f"d1-card:{ACC1}", f"d1-card:{acc2}"]
    assert RC.summary(recs) == {"records": 2, "by_kind": {"ABSTENTION": 1, "CARD": 1},
                                "abstention_reasons": {RC.NO_SECURITY_AT_D: 1}, "cards_by_family": {"D1-F1": 1}}


def test_the_command_writes_a_run_line_then_one_record_per_event(monkeypatch, tmp_path: Path) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, PERMA)])
    got: dict = {}

    def fake(engine, lo, hi, at, accepted, links=None):
        got.update(at=at, links=links)
        return [DE.history_from_read(read([row_at()]), at, links=(links or {}).get(ACC1, ()))]

    monkeypatch.setattr(DE, "read_histories", fake)
    monkeypatch.setattr(RD, "read_bars", fake_bars({DAY_PREV: "100", DAY0: "105"}))
    out = io.StringIO()
    assert RC.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", AT.isoformat(), "--run-dir",
                    str(tmp_path)], engine=object(), accepted=[UR.PRODUCER_VERSION], out=out) == 0
    run, line = (json.loads(x) for x in out.getvalue().splitlines())
    rec = line["record"]
    assert run["kind"] == "run" and run["schema"] == RC.CARD_SCHEMA and run["links_read"] is True
    assert run["summary"]["by_kind"] == {"CARD": 1} and set(run["code"]["files_sha256"]) == set(RC.CODE)
    assert line["kind"] == "record" and rec["card_id"] == f"d1-card:{ACC1}" and rec["body"]["kind"] == RC.CARD
    assert rec["body"]["already_moved"]["value"] == "0.05" and rec["body"]["already_moved"]["state"] == RC.READ
    assert got["at"] == AT and set(got["links"]) == {ACC1}
    with pytest.raises(SystemExit):
        RC.main(["--from", "2026-12-16", "--to", "2026-12-16"], engine=object(), accepted=[], out=io.StringIO())
    with pytest.raises(SystemExit):
        RC.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", "2026-12-17T01:00:00"], engine=object(),
                accepted=[], out=io.StringIO())


def test_without_a_run_dir_every_event_abstains_as_not_decided(monkeypatch) -> None:
    from ingestion.d1_forward import store as ST

    def no_run_dir(settings=None):
        raise ST.D1StoreError("GRID_D1_RUN_DIR is not set")

    monkeypatch.setattr(ST, "run_dir", no_run_dir)
    monkeypatch.setattr(DE, "read_histories",
                        lambda engine, lo, hi, at, accepted, links=None: [DE.history_from_read(read([row()]), at)])
    out = io.StringIO()
    RC.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", AT.isoformat()], engine=object(), accepted=[],
            out=out)
    run, line = (json.loads(x) for x in out.getvalue().splitlines())
    assert run["link_problems"] == ["NO_RUN_DIR"] and line["record"]["kind"] == RC.ABSTENTION
    assert run["summary"]["abstention_reasons"] == {RC.NOT_DECIDED_BY_CUTOFF: 1}


# ------------------------------------------------------------------------------------------------ hard limits

def test_no_qualified_file_changes_and_the_module_reads_nothing_but_the_envelope() -> None:
    rec = QV.load()
    assert QV.mismatches(rec) == []
    named = {p for e in rec["entries"] for p in QV.files_of(e)}
    assert "analysis/d1_research_cards.py" not in named
    src = (ROOT / "analysis/d1_research_cards.py").read_text(encoding="utf-8")
    assert "d1_visibility" not in src and re.search(r"(?<![\w.])text\(", src) is None
    assert "INSERT" not in src.upper().replace("INSERTED", "")
    # slice 2 reads bars once, through the qualified reader, at each event's deadline D (never at the cutoff)
    assert src.count("read_bars(") == 1
    assert "RD.read_bars(engine, [perma], sessions[0], sessions[-1], sessions, d, accepted)" in src


# ------------------------------------------------------------------------------------------------ already moved (slice 2)

EARLY = A - timedelta(hours=2)  # 14:05 New York on 2026-12-16: day 0 is that day, D is 20:00 New York
DAY_PREV, DAY0 = date(2026, 12, 15), date(2026, 12, 16)
D = datetime(2026, 12, 17, 1, 0, tzinfo=UTC)


def row_at(acc: str = ACC1, accepted: datetime = EARLY, **kw) -> dict:
    r = row(acc, **kw)
    r["acceptance_utc"] = accepted
    r["row_sha256"] = V.row_sha256("d1_edgar_filings", r)
    return r


def bar(day: date, close: str, *, split: str = "1", div: str = "0") -> dict:
    return {"perma_ticker": PERMA, "session_date": day, "close": Decimal(close), "volume": Decimal(1000),
            "div_cash": Decimal(div), "split_factor": Decimal(split), "row_sha256": f"{day.day:02d}" * 32}


def bar_read(day: date, close: str | None, status: str = V.VISIBLE, **kw) -> RD.Read:
    if close is None:
        return RD.Read(f"{PERMA}|{day}", RD.MISSING)
    b = bar(day, close, **kw)
    return RD.Read(f"{PERMA}|{day}", status, (b,) if status == V.VISIBLE else (), (b,))


def fake_bars(closes: dict, calls: list | None = None):
    def read_bars(engine, ids, first, last, sessions, at, accepted):
        if calls is not None:
            calls.append({"ids": list(ids), "first": first, "last": last, "sessions": list(sessions), "at": at})
        return {PERMA: {d: bar_read(d, c) for d, c in closes.items()}}
    return read_bars


def linked(tmp_path: Path, **over) -> E.EventHistory:
    return hist(tmp_path, rows=[row_at()], dec=decision(ACC1, PERMA, **over))


def test_the_move_plan_is_the_identity_run_s() -> None:
    assert RC.move_plan(EARLY) == (DAY0, D, [DAY_PREV, DAY0])
    assert RC.move_plan(A) == (date(2026, 12, 17), D + timedelta(days=1), [DAY0, date(2026, 12, 17)])  # after close
    fri = datetime(2026, 12, 18, 23, 0, tzinfo=UTC)  # Friday evening: day 0 is Monday, P-1 is Friday
    assert RC.move_plan(fri)[2] == [date(2026, 12, 18), date(2026, 12, 21)]


@pytest.mark.parametrize("accepted", [datetime(2025, 6, 10, 15, 0, tzinfo=UTC),
                                      datetime(2026, 1, 2, 15, 0, tzinfo=UTC)])  # P-1 is 2025-12-31
def test_no_d1_holdout_session_is_ever_read(accepted) -> None:
    with pytest.raises(RC.CardError, match="holdout"):
        RC.move_plan(accepted)


@pytest.mark.parametrize("reads,value,state", [
    ({DAY_PREV: bar_read(DAY_PREV, "100"), DAY0: bar_read(DAY0, "105")}, "0.05", RC.READ),
    ({DAY_PREV: bar_read(DAY_PREV, "100"), DAY0: bar_read(DAY0, "52.5", split="2")}, "0.05", RC.READ),
    ({DAY_PREV: bar_read(DAY_PREV, "100"), DAY0: bar_read(DAY0, "100")}, "0E+1", "ZERO"),
    ({DAY_PREV: bar_read(DAY_PREV, "100"), DAY0: bar_read(DAY0, "105", V.NOT_VISIBLE)}, None, "BAR_LATE"),
    ({DAY_PREV: bar_read(DAY_PREV, "100"), DAY0: bar_read(DAY0, "105", V.UNPROVEN)}, None, "BAR_UNKNOWN"),
    ({DAY_PREV: bar_read(DAY_PREV, "100")}, None, "BAR_MISSING"),
    ({DAY_PREV: bar_read(DAY_PREV, "0"), DAY0: bar_read(DAY0, "105")}, None, "BAR_MISSING"),
])
def test_the_move_is_the_identity_run_s_rule(reads, value, state) -> None:
    m = RC.already_moved_of(DAY0, D, [DAY_PREV, DAY0], reads)
    assert m["state"] == state and m["reproduced"] is (state == RC.READ)
    if state == RC.READ:
        assert Decimal(m["value"]) == Decimal(value) and m["rounded"] == str(round(Decimal(m["value"]), 10))
    elif state == "ZERO":
        assert Decimal(m["value"]) == 0
    else:
        assert m["value"] is None
    assert m["read_at"] == D and [b["session"] for b in m["bars"]] == [DAY_PREV, DAY0]


def test_a_card_carries_the_move_and_its_bars(tmp_path: Path) -> None:
    m = RC.already_moved_of(DAY0, D, [DAY_PREV, DAY0], {DAY_PREV: bar_read(DAY_PREV, "100"),
                                                         DAY0: bar_read(DAY0, "105")})
    h = linked(tmp_path)
    rec = RC.card_of(h, AT, m)
    a = rec["body"]["already_moved"]
    assert rec["kind"] == RC.CARD and a["value"] == "0.05" and a["read_at"] == "2026-12-17T01:00:00.000000Z"
    assert [b["content_sha256"] for b in a["bars"]] == ["15" * 32, "16" * 32] and a["basis"] == RC.MOVE_BASIS
    assert rec["version_id"] != RC.card_of(h, AT)["version_id"]  # the move is knowledge: a new version
    assert rec["body"]["outcome"]["status"] == "PENDING" and rec["body"]["recommendation"]["value"] is None


@pytest.mark.parametrize("closes,state", [({DAY_PREV: "100", DAY0: "100"}, "ZERO"),
                                          ({DAY_PREV: "100", DAY0: None}, "BAR_MISSING")])
def test_a_move_that_does_not_reproduce_contradicts_the_decision(tmp_path: Path, closes, state) -> None:
    m = RC.already_moved_of(DAY0, D, [DAY_PREV, DAY0], {d: bar_read(d, c) for d, c in closes.items()})
    rec = RC.card_of(linked(tmp_path), AT, m)
    (r,) = rec["body"]["abstention"]["reasons"]
    assert rec["kind"] == RC.ABSTENTION and (r["reason"], r["state"]) == (RC.MOVE_NOT_REPRODUCED, state)


def test_a_day0_that_differs_from_the_decision_s_contradicts_it(tmp_path: Path) -> None:
    m = RC.already_moved_of(DAY0, D, [DAY_PREV, DAY0], {DAY_PREV: bar_read(DAY_PREV, "100"),
                                                         DAY0: bar_read(DAY0, "105")})
    rec = RC.card_of(linked(tmp_path, day0="2026-12-17"), AT, m)
    (r,) = rec["body"]["abstention"]["reasons"]
    assert (r["reason"], r["day0"], r["decision_day0"]) == (RC.MOVE_NOT_REPRODUCED, "2026-12-16", "2026-12-17")


def test_a_move_read_after_the_cutoff_is_refused(tmp_path: Path) -> None:
    m = RC.already_moved_of(DAY0, AT + timedelta(seconds=1), [DAY_PREV, DAY0], {})
    with pytest.raises(RC.CardError, match="after the cutoff"):
        RC.card_of(linked(tmp_path), AT, m)


def test_moves_are_read_at_d_only_for_would_be_cards(monkeypatch, tmp_path: Path) -> None:
    calls: list = []
    monkeypatch.setattr(RD, "read_bars", fake_bars({DAY_PREV: "100", DAY0: "105"}, calls))
    card_h = linked(tmp_path / "a")
    abst = hist(tmp_path / "b", rows=[row_at()], dec=decision(ACC1, None))
    later = AT + timedelta(days=3)
    got = RC.read_moves(object(), [card_h, abst], later, [UR.PRODUCER_VERSION])
    assert set(got) == {card_h.event_id} and len(calls) == 1
    assert calls[0] == {"ids": [PERMA], "first": DAY_PREV, "last": DAY0, "sessions": [DAY_PREV, DAY0], "at": D}
    assert got[card_h.event_id]["reproduced"] is True
    recs = RC.cards([card_h], later, got)
    assert recs[0]["kind"] == RC.CARD


def test_an_abstention_is_not_priced(tmp_path: Path) -> None:
    rec = RC.card_of(hist(tmp_path, dec=decision(ACC1, None)), AT)
    assert rec["body"]["already_moved"] == {"value": None, "state": RC.NOT_READ,
                                            "basis": "PRICED_ONLY_FOR_AN_EVENT_READ_AT_D"}


def test_a_deadline_after_the_cutoff_reads_nothing(monkeypatch, tmp_path: Path) -> None:
    calls: list = []
    monkeypatch.setattr(RD, "read_bars", fake_bars({}, calls))
    h = hist(tmp_path, dec=decision(ACC1, PERMA))  # accepted after the close: D is a day after AT
    got = RC.read_moves(object(), [h], AT, [UR.PRODUCER_VERSION])
    assert calls == [] and got[h.event_id]["state"] == "DEADLINE_AFTER_CUTOFF"
    assert RC.card_of(h, AT, got[h.event_id])["kind"] == RC.ABSTENTION
