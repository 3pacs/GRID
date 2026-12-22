"""``setup-candidate/1`` is validated fail-closed."""

from __future__ import annotations

import copy
import math

import pytest

from intelligence.setup_agents.candidate import (
    SCHEMA,
    candidate_id_for,
    canonical_body,
    parse,
    validate,
)


def _live() -> dict:
    return {
        "schema": SCHEMA,
        "lane": "live",
        "source_agent": "scanner",
        "decision_ts": "2026-12-22T19:46:00+00:00",
        "instrument": "SPY",
        "direction": "neutral",
        "horizon": "close",
        "thesis": "15:00 fly on an expiration Friday",
        "card_id": "fly_1500",
        "lever": None,
        "entry": {"structure": "fly", "center": 600},
        "invalidation": None,
        "cited_flags": ["F1"],
        "inputs": [{"source": "market_state", "as_of_ts": "2026-12-22T19:45:00Z",
                    "ref": "market_state_record:2026-12-22T19:45:00Z:sha256:ab12"}],
        "search_count": None,
    }


def _research() -> dict:
    rec = _live()
    rec.update({
        "lane": "research",
        "source_agent": "gemini",
        "card_id": None,
        "direction": "long",
        "invalidation": "index weight change is cancelled",
        "lever": {
            "forced_party": "index funds tracking the S&P 500",
            "forced_incentive": "tracking error at the effective close",
            "other_side": "event-driven desks that pre-positioned",
            "other_incentive": "paid the add premium for warehousing",
            "state_effect": "thin liquidity raises the impact of the close",
        },
        "search_count": {"family": "index-adds", "tried": 4},
    })
    return rec


@pytest.mark.unit
def test_valid_live_and_research_records_parse() -> None:
    for rec in (_live(), _research()):
        cand = parse(rec)
        assert cand.gate == {"verdict": "pending"}
        assert cand.candidate_id == candidate_id_for(canonical_body(rec))


@pytest.mark.unit
def test_input_known_after_the_decision_is_refused() -> None:
    rec = _live()
    rec["inputs"][0]["as_of_ts"] = "2026-12-22T19:47:00Z"
    assert any("after the decision" in e for e in validate(rec))


@pytest.mark.unit
def test_naive_timestamps_are_refused() -> None:
    rec = _live()
    rec["decision_ts"] = "2026-12-22T19:46:00"
    assert any("decision_ts" in e for e in validate(rec))


@pytest.mark.unit
def test_research_needs_a_full_lever_and_a_search_count() -> None:
    rec = _research()
    rec["lever"]["other_side"] = ""
    rec["search_count"] = None
    errors = validate(rec)
    assert any("lever.other_side" in e for e in errors)
    assert any("search_count" in e for e in errors)


@pytest.mark.unit
def test_live_needs_card_and_long_short_needs_invalidation() -> None:
    rec = _live()
    rec["card_id"] = None
    rec["direction"] = "long"
    errors = validate(rec)
    assert "a live candidate needs card_id" in errors
    assert "a long/short candidate needs invalidation (it becomes a paper trade)" in errors


@pytest.mark.unit
def test_nan_unknown_keys_and_bad_gate_are_refused() -> None:
    rec = _live()
    rec["entry"]["center"] = math.nan
    rec["extra"] = 1
    rec["gate"] = {"verdict": "maybe"}
    errors = validate(rec)
    assert any("NaN" in e for e in errors)
    assert any("unknown keys" in e for e in errors)
    assert any("gate.verdict" in e for e in errors)


@pytest.mark.unit
def test_gate_verdict_does_not_change_identity_but_body_does() -> None:
    a = parse(_live())
    gated = _live()
    gated["gate"] = {"verdict": "pass", "agent": "haiku"}
    assert parse(gated).candidate_id == a.candidate_id
    changed = _live()
    changed["instrument"] = "QQQ"
    assert parse(changed).candidate_id != a.candidate_id


@pytest.mark.unit
def test_a_wrong_claimed_id_is_refused() -> None:
    rec = _live()
    rec["candidate_id"] = "0" * 64
    assert "candidate_id does not match the record's body" in validate(rec)
    rec["candidate_id"] = parse(copy.deepcopy(_live())).candidate_id
    assert validate(rec) == []


@pytest.mark.unit
def test_parse_raises_with_every_problem() -> None:
    with pytest.raises(ValueError, match="lane must be"):
        parse({"schema": SCHEMA})


@pytest.mark.unit
def test_round_trip_without_cited_flags() -> None:
    rec = _live()
    del rec["cited_flags"]
    cand = parse(rec)
    assert validate(cand.to_dict()) == []
    assert parse(cand.to_dict()).candidate_id == cand.candidate_id


@pytest.mark.unit
def test_z_and_plus_zero_offsets_hash_alike() -> None:
    a = _live()
    b = _live()
    b["decision_ts"] = "2026-12-22T19:46:00Z"
    b["inputs"][0]["as_of_ts"] = "2026-12-22T19:45:00+00:00"
    assert parse(a).candidate_id == parse(b).candidate_id


@pytest.mark.unit
def test_inputs_need_an_exact_version_ref() -> None:
    rec = _live()
    del rec["inputs"][0]["ref"]
    assert any("inputs[0].ref" in e for e in validate(rec))


@pytest.mark.unit
def test_nested_unknown_keys_are_refused() -> None:
    rec = _research()
    rec["lever"]["vibe"] = "x"
    rec["search_count"]["extra"] = 1
    rec["inputs"][0]["note"] = "x"
    errors = validate(rec)
    assert any("lever has unknown keys" in e for e in errors)
    assert any("search_count" in e for e in errors)
    assert any("inputs[0] has unknown keys" in e for e in errors)


@pytest.mark.unit
def test_research_long_needs_invalidation() -> None:
    rec = _research()
    rec["invalidation"] = None
    assert any("needs invalidation" in e for e in validate(rec))


@pytest.mark.unit
def test_non_json_value_is_a_value_error() -> None:
    rec = _live()
    rec["entry"]["when"] = object()
    with pytest.raises(ValueError, match="not JSON"):
        parse(rec)


@pytest.mark.unit
def test_receipt_stamp_is_outside_identity_and_refuses_a_future_decision() -> None:
    plain = parse(_live())
    stamped = parse(_live(), received_ts="2026-12-22T19:46:05Z")
    assert stamped.candidate_id == plain.candidate_id
    assert stamped.received_ts == "2026-12-22T19:46:05+00:00"
    with pytest.raises(ValueError, match="after the system received"):
        parse(_live(), received_ts="2026-12-22T19:40:00Z")
    with pytest.raises(ValueError, match="already stamped"):
        parse(stamped.to_dict(), received_ts="2026-12-22T19:50:00Z")
