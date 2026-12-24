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
from sqlalchemy import text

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

#: ``producer_module`` of a postmortem on an options trade
#: (``intelligence.postmortem.OPTIONS_RECOMMENDER_PRODUCER``).
_TRADE_PRODUCER = "trading.options_recommender"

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
    """Lower trust in the signals that were wrong on a losing trade.

    Only a losing options trade counts (owner decision 2026-12-23), and only a
    signal labelled ``wrong:``, meaning its direction was graded against the
    underlying's own move. A losing trade is not that proof: an option can lose
    while the underlying moves the predicted way. The trade postmortem carries
    no such grade today, so it labels signals ``backed_loss:`` and
    ``opposed_loss:`` and this lowers nothing until one is added.

    A missed oracle prediction is not a trade: its model is decayed in
    ``contracts.handlers.oracle_weights``, and thousands of models share the
    same few signals, so counting each miss would measure how often a signal
    is used, not how good it is.
    """
    if evt.verdict != "MISS" or evt.producer_module != _TRADE_PRODUCER:
        return
    if not evt.realized_pnl.is_finite() or evt.realized_pnl >= 0:
        return

    from intelligence.trust_scorer import TrustScorer

    lowered = TrustScorer(engine).lower_trust_after_losing_trade(
        prediction_id=evt.prediction_id,
        signals=list(evt.signals_used),
        root_cause=evt.root_cause,
    )
    log.info(
        "trust.on_postmortem_completed: losing trade={pid} ticker={t} signals_lowered={n}",
        pid=evt.prediction_id, t=evt.ticker, n=lowered,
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

