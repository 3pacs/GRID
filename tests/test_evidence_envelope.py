"""The common evidence envelope (GRID #1130): version ids, the content rules, the version chain and the cutoff
guard. Pure: no database."""

from __future__ import annotations

import copy
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from analysis import evidence_envelope as E

A = datetime(2026, 12, 16, 16, 5, 30, tzinfo=UTC)
EID = "sec-8k:0000999001-26-000001"


def content(**over) -> dict:
    c = {
        "event_type": {"kind": "SEC_8K", "form": "8-K", "items": ["2.02"], "d1_family": "D1-F1"},
        "issuer_ids": {"ids": ["cik:0000999001"], "basis": "HEADER"},
        "security_ids": {"ids": [], "basis": "NOT_LINKED"},
        "counterparty_ids": {"ids": [], "basis": "NOT_EXTRACTED"},
        "source": {"url": "https://example.invalid/x", "body_sha256": "a" * 64, "content_sha256": "b" * 64,
                   "claim_span": {"document": "index-headers", "fields": ["ITEMS"]}},
        "clocks": {"event_time": {"value": None, "basis": "NOT_CAPTURED"},
                   "first_public": {"value": A, "basis": "EDGAR_ACCEPTANCE"},
                   "retrieved": {"value": A + timedelta(minutes=2), "basis": "DB_CLOCK"},
                   "stored": {"value": A + timedelta(minutes=2, seconds=1), "basis": "DB_TX_START"}},
        "relation": {"kind": E.ORIGINAL, "of": None, "basis": "FORM_8K"},
        "provenance": {"producer_version": "d1-edgar-collector-v1", "row_id": 1},
    }
    c.update(over)
    return c


def test_a_valid_version_has_no_problems_and_a_stable_content_id() -> None:
    c = content()
    assert E.problems(EID, c) == []
    assert E.version_sha256(EID, c) == E.version_sha256(EID, copy.deepcopy(c))
    # the same instant in another zone is the same canonical content
    c2 = copy.deepcopy(c)
    c2["clocks"]["first_public"]["value"] = A.astimezone(ZoneInfo("America/New_York"))
    assert E.version_sha256(EID, c2) == E.version_sha256(EID, c)


@pytest.mark.parametrize("path,value", [
    (("event_type", "items"), ["2.02", "9.01"]),
    (("source", "body_sha256"), "c" * 64),
    (("clocks", "retrieved", "value"), A + timedelta(minutes=1)),
    (("issuer_ids", "ids"), ["cik:0000999002"]),
])
def test_any_content_change_makes_a_new_version_id_but_not_a_new_event_id(path, value) -> None:
    c = content()
    d = copy.deepcopy(c)
    node = d
    for k in path[:-1]:
        node = node[k]
    node[path[-1]] = value
    assert E.version_sha256(EID, d) != E.version_sha256(EID, c)
    h = E.history(EID, [c, d], status="VISIBLE")
    assert {v.event_id for v in h.versions} == {EID}


def _bad(mut) -> list[str]:
    c = content()
    mut(c)
    return E.problems(EID, c)


@pytest.mark.parametrize("mut,needle", [
    (lambda c: c.pop("clocks"), "lacks"),
    (lambda c: c["issuer_ids"].update(ids=[]), "at least one issuer"),
    (lambda c: c["security_ids"].update(basis=""), "security_ids must be"),
    (lambda c: c["counterparty_ids"].update(ids=["0000999002"]), "<scheme>:<value>"),
    (lambda c: c["source"].update(body_sha256="xyz"), "sha256 hex"),
    (lambda c: c["source"].update(claim_span=None), "claim_span"),
    (lambda c: c["clocks"]["first_public"].update(value=None), "first_public needs"),
    (lambda c: c["clocks"]["retrieved"].update(value=datetime(2026, 12, 16, 16, 7)), "retrieved needs"),
    (lambda c: c["clocks"]["event_time"].update(basis=""), "event_time must be"),
    (lambda c: c["clocks"]["retrieved"].update(value=A - timedelta(seconds=1)), "retrieved before first public"),
    (lambda c: c["clocks"]["stored"].update(value=A + timedelta(minutes=1)), "stored before retrieved"),
    (lambda c: c["relation"].update(kind="MERGED"), "relation must be"),
    (lambda c: c["relation"].update(of="sec-8k:0000999001-26-000000"), "ORIGINAL relates to no"),
    (lambda c: c["provenance"].pop("producer_version"), "producer version"),
    (lambda c: c["event_type"].update(strength=1.5), "floats are not canonical"),
])
def test_a_version_that_breaks_a_rule_is_refused(mut, needle) -> None:
    bad = _bad(mut)
    assert any(needle in b for b in bad), bad
    c = content()
    mut(c)
    with pytest.raises(E.EnvelopeError):
        E.history(EID, [c], status="VISIBLE")


def test_an_event_id_names_its_source() -> None:
    assert any("event_id" in p for p in E.problems("0000999001-26-000001", content()))


def test_a_known_event_date_is_allowed_and_an_unknown_one_keeps_its_basis() -> None:
    c = content()
    c["clocks"]["event_time"] = {"value": date(2026, 12, 15), "basis": "PERIOD_OF_REPORT"}
    assert E.problems(EID, c) == []
    assert E.history(EID, [content()], status="VISIBLE").current.content["clocks"]["event_time"] == \
        {"value": None, "basis": "NOT_CAPTURED"}


def test_corrections_are_new_versions_chained_never_overwrites() -> None:
    first = content()
    second = content(attributes={"filer_sic": {"0000999001": "3571"}})
    third = content(relation={"kind": E.CANCELLATION, "of": None, "basis": "ISSUER_WITHDRAWAL"})
    h = E.history(EID, [first, second, first, third], status="VISIBLE")  # an identical re-observation is one
    assert [v.seq for v in h.versions] == [1, 2, 3]
    assert h.versions[0].supersedes is None
    assert [v.supersedes for v in h.versions[1:]] == [h.versions[0].version_id, h.versions[1].version_id]
    assert h.versions[0].content is first  # the first version is kept as it was
    assert h.revised and h.current.content["relation"]["kind"] == E.CANCELLATION
    earlier = E.history(EID, [first], status="VISIBLE")
    assert E.is_prefix(earlier, h) and not E.is_prefix(h, earlier)
    assert not E.is_prefix(E.history(EID, [second], status="VISIBLE"), h)


def test_the_cutoff_guard_refuses_a_clock_after_the_cutoff() -> None:
    c = content()
    stored = c["clocks"]["stored"]["value"]
    E.history(EID, [c], status="VISIBLE", cutoff=stored)  # at the cutoff is known
    with pytest.raises(E.EnvelopeError, match="after the cutoff"):
        E.history(EID, [c], status="VISIBLE", cutoff=stored - timedelta(microseconds=1))
    with pytest.raises(E.EnvelopeError, match="aware"):
        E.check_known_by(E.history(EID, [c], status="VISIBLE").current, datetime(2027, 1, 1))


def test_records_are_canonical_json_ready() -> None:
    import json

    h = E.history(EID, [content()], status="VISIBLE")
    rec = h.record()
    assert json.loads(json.dumps(rec)) == rec
    assert rec["versions"][0]["content"]["clocks"]["first_public"]["value"] == "2026-12-16T16:05:30.000000Z"
    assert rec["versions"][0]["schema"] == E.ENVELOPE_SCHEMA and rec["reason"] == ""
