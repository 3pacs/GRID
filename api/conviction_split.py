"""Which way GRID leans, and whether it may ticket, as two separate answers.

The decision gateway folds both into one verdict, so a refusal to trade hides
the direction. These pure functions read a finished ``DecisionResponse`` for
``GET /api/v1/conviction/ticker/{ticker}``. They decide nothing: a ticket is
allowed only when the gateway already returned one, and what the gateway does
not report is ``None`` here.
"""

from __future__ import annotations

import math
from typing import Any

from intelligence.signal_provenance import NO_ELIGIBLE_DIRECTIONAL_EVIDENCE

_LEAN = {"bullish": "up", "bearish": "down"}
_SIGN = {"up": 1.0, "down": -1.0, "unknown": 0.0}

RAW_SUPPORT_NOTE = (
    "Net weighted model vote before any adjustment, -1 (all down) to 1 (all up). "
    "A score, not a probability."
)
BASE_PROBABILITY_NOTE = "GRID has no calibrated probability for this call and horizon."
INPUT_AGE_NOTE = "The model votes do not carry the times of the signals behind them."


def _direction(prediction: Any) -> str:
    return _LEAN.get(str(getattr(prediction, "direction", "") or "").strip().lower(), "unknown")


def _without_receipt(rows: list[Any]) -> list[str]:
    return [str(ev.signal_source) for ev in rows if getattr(ev, "receipt", None) is None]


def lean_view(decision: Any) -> dict[str, Any]:
    """The direction of the ensemble's call and what is known about its support."""
    prediction = getattr(decision, "prediction", None)
    provenance = getattr(decision, "provenance_report", None)
    direction = _direction(prediction)

    total = getattr(prediction, "model_count", None)
    votes = [v for v in getattr(prediction, "model_votes", None) or [] if isinstance(v, dict)]
    sides = [str(v.get("direction") or "").strip().lower() for v in votes]

    strength = getattr(prediction, "strength", None)
    support = None
    # With no model heads the engine reports strength 0.0: nothing measured, not zero support.
    if total and isinstance(strength, (int, float)) and math.isfinite(strength):
        support = round(_SIGN[direction] * strength, 4) + 0.0

    coverage = getattr(provenance, "layer_coverage", None)
    evidence = getattr(provenance, "signal_evidence", None)
    missing = {
        "checks": sorted(k for k in getattr(decision, "stage_errors", None) or {} if k != "trade_ticket"),
        "layers": None if coverage is None else sorted(k for k, v in coverage.items() if v is False),
        "receipts": None if evidence is None else _without_receipt(evidence),
    }
    if direction == "unknown":
        status = "unknown"
    else:
        status = "partial" if any(missing.values()) else "no_known_gaps"

    return {
        "direction": direction,
        "status": status,
        "raw_signed_support": support,
        "raw_signed_support_note": RAW_SUPPORT_NOTE,
        # The engine returns its ten heaviest votes, so these can add up to less than the total.
        "models": {
            "up": sides.count("bullish"),
            "down": sides.count("bearish"),
            "neutral": sides.count("neutral"),
            "total": total,
        },
        "base_probability": None,
        "base_probability_note": BASE_PROBABILITY_NOTE,
        "input_age_hours": None,
        "input_age_note": INPUT_AGE_NOTE,
        "missing": missing,
    }


def ticket_view(decision: Any) -> dict[str, Any]:
    """Whether the gateway issued a ticket and, if not, why in one line."""
    allowed = getattr(decision, "trade_ticket", None) is not None
    return {"ticket_allowed": allowed, "reason": None if allowed else _refusal(decision)}


def _refusal(decision: Any) -> str:
    stage_errors = getattr(decision, "stage_errors", None) or {}
    provenance = getattr(decision, "provenance_report", None)
    refusal = getattr(decision, "ticket_not_attempted", None) or stage_errors.get("trade_ticket")

    cause = refusal or "The ticket generator returned no ticket."
    if provenance is None or getattr(decision, "unified_verdict", None) in ("no_trade", "low"):
        verdict_reasons = list(getattr(decision, "verdict_reasons", None) or [])
        # A provenance report that is itself low says why; otherwise the gateway's last reason does.
        if getattr(provenance, "verdict", None) in ("no_trade", "low"):
            verdict_reasons.append(getattr(provenance, "verdict_reason", ""))
        cause = next((r for r in reversed(verdict_reasons) if r), cause)

    if provenance is not None and _direction(getattr(decision, "prediction", None)) == "unknown":
        return "GRID has no usable direction for this ticker."
    if not cause.startswith(NO_ELIGIBLE_DIRECTIONAL_EVIDENCE):
        return cause
    rows = list(getattr(provenance, "signal_evidence", None) or [])
    unsigned = len(_without_receipt(rows))
    if unsigned:
        return (
            f"No eligible evidence: {unsigned} of {len(rows)} inputs have no signed "
            "receipt of what they said when GRID read them."
        )
    return "No eligible evidence: no calibrated input with a complete receipt backs this direction."
