"""
Decision gateway — the capstone "should I trade this?" wrapper.

Runs the full confidence stack for a single ticker in one call:

  1. oracle.engine.EnsemblePredictor.predict(ticker)     → EnsemblePrediction
  2. intelligence.llm_red_team.red_team_prediction(...)  → RedTeamReport
  3. intelligence.signal_provenance.build_provenance_report → TradeProvenanceReport
  4. intelligence.pattern_library.build_pattern_match_report → PatternMatchReport
  5. intelligence.counterfactual_stress.run_stress_test → StressTestReport
  6. trading.trade_ticket_generator.generate_ticket     → TradeTicket | None

Each stage is independently try/except-wrapped so a single broken
component yields a partial `DecisionResponse`, not a crash. The
response always carries a unified verdict string chosen by combining
all sub-verdicts via a deterministic "worst wins" rule.

Design notes
------------

- Every downstream module is imported locally inside the call so a
  broken import in one consumer can't break the gateway — it just
  degrades that stage's output to None with a reason string.
- The gateway is pure orchestration: NO calibration or scoring logic
  lives here. All formulas live in the sub-modules. This file is
  intentionally thin so it's easy to audit.
- The unified verdict rule is documented explicitly so operators can
  reason about it without reading each sub-module.

Unified verdict rule (deterministic)
------------------------------------

Inputs:
  provenance.verdict          ∈ {no_trade, low, medium, high}
  pattern.confidence_signal   ∈ [0.0, 1.0]
  stress.robustness_label     ∈ {robust, moderate, fragile}
  stress.robustness_score     ∈ [0.0, 1.0]
  red_team_risk               ∈ [0.0, 1.0]
  ticket_generated            ∈ {True, False}

Rule:
  - If provenance.verdict == 'no_trade' → 'no_trade'
  - No eligible directional evidence → provenance.verdict is LOW, and the
    ticket stage refuses as well (the evidence floor, Codex review
    6032024752, adopted by Anik on 2026-11-24). Eligible evidence needs a
    signed input from the same decision that agrees with the call, and the
    ticket stage needs a live report with an explicit, timezone-aware
    decision instant (Codex HOLD 6032982233); its refusal reason is
    recorded in stage_errors["trade_ticket"].
  - Missing/invalid counterfactual stress check → verdict unchanged, and the
    reasons say it was not stress-tested. A check that gave no answer is not
    evidence against the call (Anik, 2026-12-28; it was 'no_trade' before).
    The failure stays in stage_errors, and the ticket stage keeps every
    refusal of its own.
  - Invalid supplied pattern confidence → 'no_trade'; an explicitly absent
    pattern estimate is optional and never described as agreement.
  - Any other failed quantitative orchestration check blocks ticket
    generation.
  - LLM red team is advisory only: its report and epistemic_risk_score remain
    attached to DecisionResponse, with NO numeric conviction multiplier and
    NO veto (including when the LLM is offline). An LLM-derived layer may
    affect conviction only after it passes the same out-of-sample gate as
    quantitative layers.
  - If stress.robustness_label == 'fragile' AND stress.robustness_score < 0.5
      → downgrade one level (high→medium, medium→low, low→no_trade)
  - If pattern.confidence_signal > 0.0 AND pattern.confidence_signal < 0.3
      → downgrade one level (the historical base rate disagrees). The signal
      is the upper 95% bound of how often similar past days moved the call's
      way, at the call's horizon, so it is below 0.3 only when the history is
      against the call by more than chance; 0.0 means no estimate.
  - Otherwise: keep provenance.verdict

  Ticket availability has NO influence on verdict — it's a separate
  field reflecting whether the generator was willing to produce a
  concrete action. A verdict='high' with ticket=None is still a high-
  conviction signal, but it failed generator preconditions (e.g.
  missing current_price).

Ranking-only calls (GRID #1423)
-------------------------------

A caller with no point-in-time price (the universe ranker and its weekly
sweep) passes ``attempt_ticket=False``. The ticket stage is then not run
at all: ``trade_ticket`` is None, nothing is added to ``stage_errors``,
and ``ticket_not_attempted`` carries ``TICKET_NOT_ATTEMPTED_RANKING_ONLY``.
The verdict is computed exactly as for any other call.
"""

from __future__ import annotations

import dataclasses
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping

from loguru import logger as log
from sqlalchemy.engine import Engine

# ── Unified verdict helpers (pure, deterministic) ────────────────────────


_VERDICT_ORDER: tuple[str, ...] = ("no_trade", "low", "medium", "high")

# Why the ticket stage was not run on a call with ``attempt_ticket=False``
# (GRID #1423). A skip is not a stage error: the caller chose not to ticket.
TICKET_NOT_ATTEMPTED_RANKING_ONLY: str = (
    "ranking_only: the caller supplies no point-in-time price, so the ticket stage is not run"
)


def _downgrade_verdict(verdict: str) -> str:
    """Return the next-weaker verdict in the ordering."""
    try:
        idx = _VERDICT_ORDER.index(verdict)
    except ValueError:
        return "no_trade"
    return _VERDICT_ORDER[max(0, idx - 1)]


def combine_verdict(
    provenance_verdict: str,
    pattern_confidence: float | None,
    stress_label: str | None,
    stress_score: float | None,
    red_team_risk: float | None = None,
) -> tuple[str, list[str]]:
    """Apply the unified verdict rule. Returns (final_verdict, reasons)
    where reasons documents every downgrade applied.

    Pure function — easy to unit-test and reason about.
    ``red_team_risk`` is accepted for API compatibility and advisory display
    only; it never vetoes or scales the verdict.
    """
    reasons: list[str] = []
    verdict = provenance_verdict if provenance_verdict in _VERDICT_ORDER else "no_trade"

    if verdict == "no_trade":
        reasons.append("provenance verdict is no_trade")
        return "no_trade", reasons

    # Missing, malformed and nonfinite quantitative checks never count as agreement.
    def valid_probability(value: Any) -> bool:
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and 0.0 <= value <= 1.0 and math.isfinite(value))

    # LLM red team is advisory only — no numeric multiplier and no veto.
    # An LLM-derived layer may affect conviction only after it passes the
    # same out-of-sample gate as quantitative layers.
    _ = red_team_risk

    if pattern_confidence is not None and not valid_probability(pattern_confidence):
        return "no_trade", ["pattern confidence invalid"]

    if stress_label not in ("robust", "moderate", "fragile") or not valid_probability(stress_score):
        # No answer is not a bad answer, and not agreement either.
        reasons.append("counterfactual stress unavailable: verdict kept, not stress-tested")
    elif stress_label == "fragile" and stress_score < 0.5:
        new_verdict = _downgrade_verdict(verdict)
        reasons.append(
            f"counterfactual stress fragile (score={stress_score:.2f}) "
            f"→ downgrade {verdict} to {new_verdict}"
        )
        verdict = new_verdict

    if (
        pattern_confidence is not None
        and 0.0 < pattern_confidence < 0.3
    ):
        new_verdict = _downgrade_verdict(verdict)
        reasons.append(
            f"historical pattern library disagrees "
            f"(base_rate_confidence={pattern_confidence:.2f} < 0.3) "
            f"→ downgrade {verdict} to {new_verdict}"
        )
        verdict = new_verdict

    if not reasons:
        if pattern_confidence is None or pattern_confidence == 0.0:
            reasons.append("available checks retain provenance verdict; pattern evidence unavailable")
        else:
            reasons.append("all conviction layers align with provenance verdict")
    return verdict, reasons


#: Stages whose failure is recorded but never vetoes the verdict.
ADVISORY_STAGES: frozenset[str] = frozenset({"red_team", "counterfactual_stress"})
#: Stages that run after the verdict is decided; their errors never feed it.
POST_VERDICT_STAGES: frozenset[str] = frozenset({"trade_ticket"})


def required_stage_errors(stage_errors: Mapping[str, str]) -> dict[str, str]:
    """The stage errors that force ``no_trade``: every stage that is neither
    advisory nor run after the verdict. Shared with the replay
    (``intelligence.gateway_decision_record``), which re-derives the set from
    a record's stored ``stage_errors``."""
    return {
        k: v for k, v in stage_errors.items()
        if k not in ADVISORY_STAGES and k not in POST_VERDICT_STAGES
    }


def required_stage_error_reason(stages: Any) -> str:
    """The reason recorded when a required stage failed (verdict no_trade).
    Shared with the replay (``intelligence.gateway_decision_record``)."""
    return "required check failed: " + ", ".join(sorted(stages))


# ── Response dataclass ────────────────────────────────────────────────────


@dataclass(frozen=True)
class DecisionResponse:
    """Unified decision for a single ticker. Every sub-report is an
    optional-typed field so partial responses are valid."""

    ticker: str
    generated_at: str
    horizon_days: int

    prediction: Any | None              # oracle EnsemblePrediction
    red_team_report: Any | None         # intelligence.llm_red_team.RedTeamReport
    provenance_report: Any | None       # intelligence.signal_provenance.TradeProvenanceReport
    pattern_report: Any | None          # intelligence.pattern_library.PatternMatchReport
    stress_report: Any | None           # intelligence.counterfactual_stress.StressTestReport
    trade_ticket: Any | None            # trading.trade_ticket_generator.TradeTicket

    unified_verdict: str                # no_trade / low / medium / high
    verdict_reasons: list[str]
    stage_errors: dict[str, str] = field(default_factory=dict)
    # None when the ticket stage ran (its refusal, if any, is in
    # stage_errors["trade_ticket"]); otherwise why it was not run (#1423).
    ticket_not_attempted: str | None = None
    # The insert-only gateway_decision_records row for this decision
    # (GRID #1422), or why none was written.
    decision_record_id: int | None = None
    decision_record_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        def _ser(obj: Any) -> Any:
            if obj is None:
                return None
            to_dict = getattr(obj, "to_dict", None)
            if callable(to_dict):
                return to_dict()
            # Fallback: only pull known attrs
            return {k: getattr(obj, k, None) for k in dir(obj) if not k.startswith("_")}

        return {
            "ticker": self.ticker,
            "generated_at": self.generated_at,
            "horizon_days": self.horizon_days,
            "prediction": _ser(self.prediction),
            "red_team_report": _ser(self.red_team_report),
            "provenance_report": _ser(self.provenance_report),
            "pattern_report": _ser(self.pattern_report),
            "stress_report": _ser(self.stress_report),
            "trade_ticket": _ser(self.trade_ticket),
            "unified_verdict": self.unified_verdict,
            "verdict_reasons": list(self.verdict_reasons),
            "stage_errors": dict(self.stage_errors),
            "ticket_not_attempted": self.ticket_not_attempted,
            "decision_record_id": self.decision_record_id,
            "decision_record_error": self.decision_record_error,
        }


# ── Stage runners (each try/except-wrapped) ──────────────────────────────


def _run_prediction(engine: Engine, ticker: str, horizon_days: int) -> tuple[Any | None, str | None]:
    try:
        from oracle.engine import EnsemblePredictor
        predictor = EnsemblePredictor(engine)
        return predictor.predict(ticker.upper(), horizon=horizon_days), None
    except Exception as exc:  # noqa: BLE001
        err = f"oracle.predict failed: {exc}"
        log.debug("decision_gateway: {e}", e=err)
        return None, err


def _run_red_team(prediction: Any, *, llm_client: Any = None) -> tuple[Any | None, float | None, str | None]:
    if prediction is None:
        return None, None, "skipped — no prediction"
    try:
        from intelligence.llm_red_team import red_team_prediction

        signal_summaries: list[str] = []
        model_votes = getattr(prediction, "model_votes", []) or []
        for vote in model_votes:
            if isinstance(vote, dict):
                name = vote.get("model_name") or vote.get("source") or "unknown"
                weight = vote.get("weight") or vote.get("vote_weight") or 0.0
                signal_summaries.append(f"{name} weight={weight:.2f}")
        if not signal_summaries:
            signal_summaries.append(
                f"top={getattr(prediction, 'shapley_top_contributor', 'unknown')}"
            )

        report = red_team_prediction(
            ticker=getattr(prediction, "ticker", ""),
            direction=getattr(prediction, "direction", "") or "neutral",
            horizon_days=int(getattr(prediction, "horizon", 7) or 7),
            score=float(getattr(prediction, "confidence", 0.0) or 0.0),
            signal_summaries=signal_summaries,
            llm_client=llm_client,
            strict_scores=True,
        )
        # llm_red_team deliberately returns an empty zero-risk report on
        # outage/parse failure. Zero alone is not evidence of a completed check.
        counters = getattr(report, "counters", None)
        if not isinstance(counters, (tuple, list)) or not counters:
            return report, None, "red-team counterarguments unavailable"
        risk = getattr(report, "epistemic_risk_score", None)
        if (isinstance(risk, bool) or not isinstance(risk, (int, float))
                or not 0.0 <= risk <= 1.0 or not math.isfinite(risk)):
            return report, None, "red-team risk missing or invalid"
        return report, float(risk), None
    except Exception as exc:  # noqa: BLE001
        err = f"llm_red_team failed: {exc}"
        log.debug("decision_gateway: {e}", e=err)
        return None, None, err


def _run_provenance(
    engine: Engine,
    prediction: Any,
    red_team_risk: float | None,
) -> tuple[Any | None, str | None]:
    if prediction is None:
        return None, "skipped — no prediction"
    # Red team is advisory only, so provenance still runs when red_team_risk is None.
    try:
        from intelligence.signal_provenance import build_provenance_report
        return build_provenance_report(
            engine,
            prediction=prediction,
            red_team_epistemic_risk=red_team_risk,
        ), None
    except Exception as exc:  # noqa: BLE001
        err = f"signal_provenance failed: {exc}"
        log.debug("decision_gateway: {e}", e=err)
        return None, err


def _run_pattern_library(
    engine: Engine,
    ticker: str,
    *,
    direction: str | None = None,
    horizon_days: int = 7,
) -> tuple[Any | None, float | None, str | None]:
    try:
        from intelligence.pattern_library import build_pattern_match_report
        report = build_pattern_match_report(
            engine, ticker=ticker, direction=direction, horizon_days=horizon_days
        )
        confidence = getattr(report, "confidence_signal", None)
        if confidence is not None:
            if isinstance(confidence, bool) or not isinstance(confidence, (int, float)):
                raise ValueError("pattern confidence must be numeric, not boolean")
            confidence = float(confidence)
        return report, confidence, None
    except Exception as exc:  # noqa: BLE001
        err = f"pattern_library failed: {exc}"
        log.debug("decision_gateway: {e}", e=err)
        return None, None, err


def _run_stress_test(
    provenance_report: Any,
) -> tuple[Any | None, str | None, float | None, str | None]:
    if provenance_report is None:
        return None, None, None, "skipped — no provenance report"
    try:
        from intelligence.counterfactual_stress import run_stress_test
        report = run_stress_test(provenance_report)
        label = getattr(report, "robustness_label", None)
        score = getattr(report, "robustness_score", None)
        if score is not None:
            if isinstance(score, bool) or not isinstance(score, (int, float)):
                raise ValueError("stress score must be numeric, not boolean")
            score = float(score)
        return report, label, score, None
    except Exception as exc:  # noqa: BLE001
        err = f"counterfactual_stress failed: {exc}"
        log.debug("decision_gateway: {e}", e=err)
        return None, None, None, err


def _run_trade_ticket(
    provenance_report: Any,
    *,
    account_size_usd: float,
    current_price: float | None,
    vol_30d: float | None,
    instrument: str,
    unified_verdict: str,
) -> tuple[Any | None, str | None]:
    if provenance_report is None:
        return None, "skipped — no provenance report"
    if unified_verdict in ("no_trade", "low"):
        return None, f"verdict={unified_verdict} below ticket threshold"
    if current_price is None or current_price <= 0:
        return None, "current_price missing or non-positive"
    try:
        # The evidence floor (Codex review 6032024752; Anik, 2026-11-24), the
        # mandatory decision instant (Codex HOLD 6032982233) and issuance
        # freshness (Codex HOLD 6033471347): no ticket from a research
        # report, a bad, future or expired clock, or without eligible
        # directional evidence (a signed per-family receipt), in any band.
        from intelligence.signal_provenance import actionable_refusal_reason
        refusal = actionable_refusal_reason(provenance_report)
        if refusal is not None:
            return None, f"{refusal}; no ticket"
        from trading.trade_ticket_generator import generate_ticket
        ticket = generate_ticket(
            provenance_report,
            account_size_usd=float(account_size_usd),
            current_price=float(current_price),
            instrument=instrument,
            vol_30d=vol_30d,
        )
        return ticket, None
    except Exception as exc:  # noqa: BLE001
        err = f"trade_ticket_generator failed: {exc}"
        log.debug("decision_gateway: {e}", e=err)
        return None, err


# ── Main gateway ──────────────────────────────────────────────────────────


def should_i_trade(
    engine: Engine,
    ticker: str,
    *,
    account_size_usd: float,
    current_price: float | None = None,
    vol_30d: float | None = None,
    horizon_days: int = 7,
    instrument: str = "equity",
    llm_client: Any = None,
    attempt_ticket: bool = True,
    caller: str = "unspecified",
    price_source: str | None = None,
    record_decision: bool = True,
) -> DecisionResponse:
    """Run the full confidence stack for ``ticker`` and return a
    unified decision response.

    Any single stage failing degrades that stage to None but never
    raises — the operator always gets a response, even if partial.

    ``attempt_ticket=False`` (GRID #1423) is for ranking-only callers that
    have no point-in-time price: the ticket stage is not run and records
    no stage error; ``ticket_not_attempted`` says why. The verdict is the
    same either way.

    Every decision is recorded (GRID #1422) in the insert-only
    ``gateway_decision_records`` table: the prediction, the price and its
    ``price_source``, the values the verdict rule took, the provenance
    report with its scorecards and layers, and the outcome, labelled with
    ``caller``. ``decision_record_id`` is the row; a failed write never
    changes the decision and is reported in ``decision_record_error``.
    ``record_decision=False`` is for tests and offline studies only.
    """
    # When the call (and any caller-supplied price) arrived: the record's
    # ``called_at``. Not the decision clock (the prediction's ``as_of``).
    called_at = datetime.now(timezone.utc).isoformat()
    stage_errors: dict[str, str] = {}

    prediction, err = _run_prediction(engine, ticker, horizon_days)
    if err:
        stage_errors["prediction"] = err

    red_team_report, red_team_risk, err = _run_red_team(prediction, llm_client=llm_client)
    if err:
        stage_errors["red_team"] = err

    provenance_report, err = _run_provenance(engine, prediction, red_team_risk)
    if err:
        stage_errors["provenance"] = err

    pattern_report, pattern_confidence, err = _run_pattern_library(
        engine,
        ticker,
        direction=getattr(prediction, "direction", None),
        horizon_days=horizon_days,
    )
    if err:
        stage_errors["pattern_library"] = err

    stress_report, stress_label, stress_score, err = _run_stress_test(provenance_report)
    if err:
        stage_errors["counterfactual_stress"] = err

    # Provenance verdict is the base — default to no_trade if provenance failed
    base_verdict = getattr(provenance_report, "verdict", "no_trade") or "no_trade"
    unified_verdict, reasons = combine_verdict(
        base_verdict,
        pattern_confidence,
        stress_label,
        stress_score,
        red_team_risk,
    )

    # LLM red team is advisory only — an LLM outage is still recorded in
    # stage_errors for visibility, but never vetoes a quantitative verdict.
    # An LLM-derived layer may affect conviction only after it passes the
    # same out-of-sample gate as quantitative layers.
    required_errors = required_stage_errors(stage_errors)
    if required_errors:
        unified_verdict = "no_trade"
        reasons.append(required_stage_error_reason(required_errors))

    ticket: Any | None = None
    ticket_not_attempted: str | None = None
    if attempt_ticket:
        ticket, err = _run_trade_ticket(
            provenance_report,
            account_size_usd=account_size_usd,
            current_price=current_price,
            vol_30d=vol_30d,
            instrument=instrument,
            unified_verdict=unified_verdict,
        )
        if err:
            stage_errors["trade_ticket"] = err
    else:
        ticket_not_attempted = TICKET_NOT_ATTEMPTED_RANKING_ONLY

    response = DecisionResponse(
        ticker=ticker.upper(),
        # Wall clock when the response is assembled, after every stage ran.
        # Not the decision clock: that is the prediction's ``as_of``.
        generated_at=datetime.now(timezone.utc).isoformat(),
        horizon_days=horizon_days,
        prediction=prediction,
        red_team_report=red_team_report,
        provenance_report=provenance_report,
        pattern_report=pattern_report,
        stress_report=stress_report,
        trade_ticket=ticket,
        unified_verdict=unified_verdict,
        verdict_reasons=reasons,
        stage_errors=stage_errors,
        ticket_not_attempted=ticket_not_attempted,
    )
    if not record_decision:
        return response
    return _record(
        engine,
        response,
        caller=caller,
        called_at=called_at,
        instrument=instrument,
        account_size_usd=account_size_usd,
        vol_30d=vol_30d,
        current_price=current_price,
        price_source=price_source,
        red_team_risk=red_team_risk,
        pattern_confidence=pattern_confidence,
        stress_label=stress_label,
        stress_score=stress_score,
        required_errors=required_errors,
    )


def _record(engine: Engine, response: DecisionResponse, **inputs: Any) -> DecisionResponse:
    """Write the decision record (GRID #1422); never raises, never changes
    the decision."""
    try:
        from intelligence.gateway_decision_record import build_record, persist_decision_record

        record = build_record(response, **inputs)
        record_id, error = persist_decision_record(engine, record)
    except Exception as exc:  # noqa: BLE001
        # A builder crash is an application bug: log it in full, but put only
        # the exception type in the response (it reaches the API payload).
        record_id, error = None, f"decision record failed: {type(exc).__name__}"
        log.error("decision_gateway: decision record failed: {t}: {e}", t=type(exc).__name__, e=str(exc)[:300])
    return dataclasses.replace(
        response, decision_record_id=record_id, decision_record_error=error,
    )
