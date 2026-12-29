"""``GET /conviction/ticker`` says which way GRID leans separately from whether
it may ticket, and the split changes neither the decision nor its fields.

The gateway, ensemble and provenance report are the real ones, on the offline
composition of ``tests.test_1352_option_b_release_witness``.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

from api.conviction_split import lean_view, ticket_view
from api.routers import conviction as conviction_module
from intelligence import decision_gateway as dg
from tests import test_1352_option_b_release_witness as witness

# The witness's offline guard (no network) applies to these runs too.
_no_network = witness._no_network


def _get(ticker: str = "NVDA", **offline: Any) -> tuple[dict[str, Any], dg.DecisionResponse]:
    """The route's payload and the gateway decision it was built from."""
    seen: list[dg.DecisionResponse] = []

    def spy(*args: Any, **kwargs: Any) -> dg.DecisionResponse:
        seen.append(dg.should_i_trade(*args, **kwargs))
        return seen[-1]

    with witness._offline(**offline) as engine, patch.object(conviction_module, "should_i_trade", spy):
        res = witness._client(engine).get(
            f"/api/v1/conviction/ticker/{ticker}",
            params={"current_price": witness._PRICE, "vol_30d": witness._VOL},
        )
    assert res.status_code == 200, res.text
    return res.json(), seen[0]


@pytest.mark.parametrize("ticker,direction,support", [("NVDA", "up", 0.84), ("AMD", "down", -0.84)])
def test_fresh_directional_data_without_a_receipt_leans_partial_and_has_no_ticket(
    ticker: str, direction: str, support: float,
) -> None:
    body, _ = _get(ticker)
    lean = body["lean"]
    assert (lean["direction"], lean["status"]) == (direction, "partial")
    assert lean["raw_signed_support"] == pytest.approx(support)
    assert lean["models"] == {
        "up": 3 * (direction == "up"), "down": 3 * (direction == "down"), "neutral": 0, "total": 3,
    }
    assert lean["missing"] == {"checks": [], "layers": [], "receipts": ["credit"]}
    # Every viewer of this route already gets the numbers the lean is read from.
    assert body["prediction"]["strength"] == pytest.approx(abs(support))
    assert len(body["prediction"]["model_votes"]) == 3
    assert body["ticket_status"] == {
        "ticket_allowed": False,
        "reason": "No eligible evidence: 1 of 1 inputs have no signed receipt of what they "
                  "said when GRID read them.",
    }


def test_what_the_gateway_does_not_report_is_null_not_a_relabelled_number() -> None:
    body, _ = _get()
    lean = body["lean"]
    # The heuristic is right there in the payload; it is still not a base probability.
    assert body["provenance_report"]["confidence"] == pytest.approx(0.92)
    assert lean["base_probability"] is None
    assert lean["input_age_hours"] is None
    assert "not a probability" in lean["raw_signed_support_note"]


def test_a_low_confidence_vote_is_no_usable_direction_but_the_models_still_show() -> None:
    body, _ = _get(confidence=0.2)
    assert body["prediction"]["direction"] == "neutral"
    assert (body["lean"]["direction"], body["lean"]["status"]) == ("unknown", "unknown")
    assert body["lean"]["raw_signed_support"] == 0.0
    assert body["lean"]["models"]["up"] == 3
    assert body["ticket_status"] == {
        "ticket_allowed": False, "reason": "GRID has no usable direction for this ticker.",
    }


def test_no_model_heads_is_unknown_support_not_zero() -> None:
    with patch.object(witness, "_signal_rows", lambda *a, **k: []):
        body, _ = _get()
    assert (body["lean"]["direction"], body["lean"]["raw_signed_support"]) == ("unknown", None)
    assert body["lean"]["models"]["total"] == 0
    assert body["ticket_status"]["ticket_allowed"] is False


def test_a_failed_prediction_is_unknown_and_names_the_failed_checks() -> None:
    def boom(*_a: Any, **_k: Any) -> Any:
        raise RuntimeError("no database")

    with patch.object(witness.EnsemblePredictor, "predict", boom):
        body, _ = _get()
    lean = body["lean"]
    assert (lean["direction"], lean["raw_signed_support"]) == ("unknown", None)
    assert lean["missing"]["checks"] == [
        "counterfactual_stress", "prediction", "provenance", "red_team",
    ]
    assert lean["missing"]["layers"] is None and lean["missing"]["receipts"] is None
    assert body["ticket_status"] == {
        "ticket_allowed": False,
        "reason": "required check failed: prediction, provenance",
    }


def test_a_missing_optional_check_does_not_hide_the_lean() -> None:
    def boom(*_a: Any, **_k: Any) -> Any:
        raise RuntimeError("stress down")

    with patch("intelligence.counterfactual_stress.run_stress_test", boom):
        body, _ = _get()
    # The stress test is advisory: the verdict stays and says it was not stress-tested.
    assert body["unified_verdict"] == _get()[0]["unified_verdict"] == "low"
    assert any("not stress-tested" in reason for reason in body["verdict_reasons"])
    assert body["ticket_status"]["ticket_allowed"] is False
    assert (body["lean"]["direction"], body["lean"]["status"]) == ("up", "partial")
    assert body["lean"]["missing"]["checks"] == ["counterfactual_stress"]


def test_a_failed_required_check_blocks_the_ticket_and_does_not_hide_the_lean() -> None:
    def failed(*_a: Any, **_k: Any) -> Any:
        return None, None, "pattern_library failed: no history"

    # With receipts this call gets a ticket, so only the failed check can refuse it.
    assert _get(receipts=True)[0]["ticket_status"]["ticket_allowed"] is True
    with patch.object(dg, "_run_pattern_library", failed):
        body, decision = _get(receipts=True)
    assert body["unified_verdict"] == "no_trade"
    assert decision.trade_ticket is None
    assert body["ticket_status"] == {
        "ticket_allowed": False, "reason": "required check failed: pattern_library",
    }
    assert body["lean"]["direction"] == "up"
    assert body["lean"]["missing"]["checks"] == ["pattern_library"]


@pytest.mark.parametrize("offline", [
    {}, {"confidence": 0.2}, {"receipts": True}, {"receipts": True, "confidence": 0.92},
])
def test_the_split_allows_a_ticket_only_when_the_gateway_issued_one_and_adds_two_fields(
    offline: dict[str, Any],
) -> None:
    body, decision = _get(**offline)
    issued = offline == {"receipts": True}
    assert (decision.trade_ticket is not None) is issued
    assert body["ticket_status"]["ticket_allowed"] is issued
    assert (body["ticket_status"]["reason"] is None) is issued
    added = {"lean", "ticket_status", "narrative"}
    before = conviction_module._serialize_response(decision)
    assert {k: v for k, v in body.items() if k not in added} == before
    assert added.isdisjoint(before)


def _decision(**kw: Any) -> SimpleNamespace:
    base = dict(
        prediction=SimpleNamespace(direction="bullish", strength=0.4, model_count=1, model_votes=[]),
        provenance_report=SimpleNamespace(
            verdict="high", verdict_reason="high: ok", signal_evidence=[], layer_coverage={},
        ),
        trade_ticket=None, unified_verdict="high", verdict_reasons=["aligned"], stage_errors={},
    )
    return SimpleNamespace(**{**base, **kw})


@pytest.mark.parametrize("kw,reason", [
    ({"stage_errors": {"trade_ticket": "current_price missing or non-positive"}},
     "current_price missing or non-positive"),
    ({"ticket_not_attempted": dg.TICKET_NOT_ATTEMPTED_RANKING_ONLY}, dg.TICKET_NOT_ATTEMPTED_RANKING_ONLY),
    ({}, "The ticket generator returned no ticket."),
    ({"unified_verdict": "low", "verdict_reasons": ["stress fragile"],
      "stage_errors": {"trade_ticket": "verdict=low below ticket threshold"}}, "stress fragile"),
])
def test_every_refusal_has_a_reason(kw: dict[str, Any], reason: str) -> None:
    assert ticket_view(_decision(**kw)) == {"ticket_allowed": False, "reason": reason}


def test_a_layer_that_did_not_compute_is_missing_and_an_advisory_one_is_not() -> None:
    report = SimpleNamespace(
        signal_evidence=[],
        layer_coverage={"scenario": False, "money_flow": "advisory", "edge_signal": "not_applicable"},
    )
    lean = lean_view(_decision(provenance_report=report))
    assert lean["missing"]["layers"] == ["scenario"]
    assert lean["status"] == "partial"


@pytest.mark.parametrize("strength", [None, float("nan"), "0.4"])
def test_an_unreadable_strength_is_unknown_support(strength: Any) -> None:
    prediction = SimpleNamespace(direction="bearish", strength=strength, model_count=1, model_votes=[])
    lean = lean_view(_decision(prediction=prediction))
    assert (lean["direction"], lean["raw_signed_support"]) == ("down", None)
