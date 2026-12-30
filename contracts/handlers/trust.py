"""Trust scorer handlers for dispatched contract events.

Wave A (SYNTH-19, SYNTH-22): closes the feedback loop from PredictionScored
and PostmortemCompleted contracts back into the trust scoring subsystem.

These handlers intentionally own no business logic: they construct a
``TrustScorer`` instance over the shared engine and delegate to methods on
that class. Heavy behaviour stays in ``intelligence/trust_scorer.py``.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

from loguru import logger as log

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine

    from contracts.schemas import (
        PostmortemCompleted,
        PredictionScored,
    )


#: A weak ``EdgeValidated`` lowers cross_lens trust once, in
#: ``contracts.handlers.edges.on_edge_validated`` (owner decision 2026-12-22).
#: This module had a second, identical handler on the same route, so one weak
#: edge cut trust twice (0.80 -> 0.45 instead of 0.60); it was removed.


def on_prediction_scored(
    evt: "PredictionScored", *, engine: "Engine"
) -> None:
    """Fan the prediction's ``signals_used`` into the trust scorer.

    The scorer re-evaluates every signal that fed the prediction so that
    downstream trust deltas pick up the verdict of this specific scoring
    pass, not only the once-per-day batch cycle.
    """
    from intelligence.trust_scorer import TrustScorer

    scorer = TrustScorer(engine)
    signals = list(getattr(evt, "signals_used", None) or [])
    scored = scorer.score_prediction_signals(
        prediction_id=evt.prediction_id,
        verdict=evt.verdict,
        signals=signals,
    )
    log.info(
        "trust.on_prediction_scored: prediction={pid} verdict={v} "
        "signals={n} scored={s}",
        pid=evt.prediction_id, v=evt.verdict, n=len(signals), s=scored,
    )


def on_postmortem_completed(
    evt: "PostmortemCompleted", *, engine: "Engine"
) -> None:
    """Lower trust in the signals that were wrong on a losing options trade, and only in those.

    Owner decision 2026-12-23. Wrong means graded wrong against the stock's own
    move (``evt.signal_grades``). The loss is not that proof, because an option
    can lose while the stock moves the predicted way, and a ``wrong:`` label is
    not either: #1895 put it on every signal that backed a loss, and those
    events can be delivered again. An event without grades changes nothing, and
    neither does a gain: whether winning trades raise trust is not decided.

    A missed oracle prediction is not a trade: its model is decayed in
    ``contracts.handlers.oracle_weights``.
    """
    grades = evt.signal_grades
    if grades is None or evt.verdict != "MISS" or evt.realized_pnl >= 0:
        log.debug(
            "trust.on_postmortem_completed: {pid} {v}: no graded losing trade, no trust change",
            pid=evt.prediction_id, v=evt.verdict,
        )
        return

    from intelligence.trust_scorer import TrustScorer

    lowered = TrustScorer(engine).lower_trust_after_losing_trade(
        prediction_id=evt.prediction_id,
        wrong_signals=grades.wrong,
        notes=(
            f"stock {grades.entry_price:g} ({grades.entry_at:%Y-%m-%d %H:%M%z}) -> "
            f"{grades.exit_price:g} ({grades.exit_session}); {evt.root_cause}"
        ),
    )
    log.info(
        "trust.on_postmortem_completed: {pid}: {w} wrong, {r} right, {n} lowered",
        pid=evt.prediction_id, w=len(grades.wrong), r=len(grades.right), n=lowered,
    )
