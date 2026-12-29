"""Trust scorer handlers for dispatched contract events.

Wave A (SYNTH-19, SYNTH-22): closes the feedback loop from PredictionScored
and PostmortemCompleted contracts back into the trust scoring subsystem.

These handlers intentionally own no business logic: they construct a
``TrustScorer`` instance over the shared engine and delegate to methods on
that class. Heavy behaviour stays in ``intelligence/trust_scorer.py``.
"""
from __future__ import annotations

from datetime import timezone
from typing import TYPE_CHECKING

from loguru import logger as log

from contracts.financial_signal_guard import is_financial_divergence_signal

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine

    from contracts.schemas import (
        PostmortemCompleted,
        PredictionScored,
        SignalFired,
    )


#: Threshold below which a SignalFired contract is treated as registration
#: only — we still write the row to the trust scorer's tracking table but
#: do not nudge ``SIGNAL_TRUST_DELTA``.
_TRUST_REGISTER_MIN_STRENGTH: float = 0.0  # always register

#: Mapping from contract ``signal_type`` to trust scorer's BUY/SELL idiom.
#: Anything else is registered as a generic event row (no direction).
_BUY_SIGNAL_TYPES: frozenset = frozenset({"BUY", "buy", "LONG", "long"})
_SELL_SIGNAL_TYPES: frozenset = frozenset({"SELL", "sell", "SHORT", "short"})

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


def on_signal_fired(
    evt: "SignalFired", *, engine: "Engine"
) -> None:
    """Register a fired signal into the trust scorer's signal_sources table.

    The §7.3 design names this as the third handler on ``SignalFired``
    (after ``oracle_signals`` and ``journal``). It delegates to
    ``trust_scorer.register_signal`` so the Bayesian beta posterior has a
    row to deposit outcomes against once the prediction is scored.

    ``signal_value`` is deliberately left ``None``. On ``register_signal``
    that argument is the *price at signal time* — ``score_pending_signals``
    reads it back as the entry price of the outcome return — so the
    scorer must fetch the point-in-time close itself. The signed strength
    travels in ``metadata["strength"]`` only.

    Best-effort: ``register_signal`` already swallows DB failures and
    returns ``None`` on unrecognised source types.
    """
    # Block delayed/replayed financial events before imports or side effects.
    # Producer suppression alone cannot stop already-created contracts.
    if is_financial_divergence_signal(evt):
        return

    from intelligence.trust_scorer import register_signal

    source = getattr(evt, "source", "") or ""
    signal_type_raw = getattr(evt, "signal_type", "") or ""
    ticker = getattr(evt, "ticker", None)
    strength = float(getattr(evt, "strength", 0.0) or 0.0)
    raw_row_ids = list(getattr(evt, "raw_row_ids", None) or [])

    if not source or not ticker:
        log.debug(
            "trust.on_signal_fired: missing source/ticker, skipping "
            "(src={s}, t={t})",
            s=source, t=ticker,
        )
        return

    # Normalise signal_type to BUY/SELL for register_signal which requires
    # a direction. If we cannot infer one, derive from sign of strength.
    if signal_type_raw in _BUY_SIGNAL_TYPES:
        direction = "BUY"
    elif signal_type_raw in _SELL_SIGNAL_TYPES:
        direction = "SELL"
    elif strength > 0:
        direction = "BUY"
    elif strength < 0:
        direction = "SELL"
    else:
        log.debug(
            "trust.on_signal_fired: cannot infer direction (sig_type={st}, "
            "strength=0.0), skipping",
            st=signal_type_raw,
        )
        return

    source_id = signal_type_raw or source
    metadata = {
        "contract_event_id": str(getattr(evt, "event_id", "")),
        "contract_signal_id": str(getattr(evt, "signal_id", "")),
        "raw_row_ids": raw_row_ids,
        "strength": strength,
    }

    # Date the row by when the signal fired, not by when this handler ran: a
    # delayed or replayed event must be priced and scored from its own time.
    # In UTC, because register_signal takes the calendar day off this value.
    fired_at = getattr(evt, "timestamp", None)
    if fired_at is not None:
        fired_at = (
            fired_at.replace(tzinfo=timezone.utc)
            if fired_at.tzinfo is None
            else fired_at.astimezone(timezone.utc)
        )

    # Never pass the strength as ``signal_value``: the scorer would price
    # the row off a 0-1 "close", so every BUY scored CORRECT and every SELL
    # WRONG whatever the market did. ``None`` makes register_signal fetch
    # the PIT close for ``signal_date``.
    try:
        row_id = register_signal(
            engine,
            source_type=source,
            source_id=source_id,
            ticker=ticker,
            signal_type=direction,
            signal_date=fired_at,
            signal_value=None,
            metadata=metadata,
        )
    except Exception as exc:
        log.warning(
            "trust.on_signal_fired({src}/{t}): {e}",
            src=source, t=ticker, e=str(exc),
        )
        return

    log.info(
        "trust.on_signal_fired: src={s} t={t} dir={d} strength={x:+.3f} "
        "row_id={r}",
        s=source, t=ticker, d=direction, x=strength, r=row_id,
    )

