"""
GRID Intelligence — Flow Thesis Signal Adapter.

Translates analysis.flow_thesis output into one RegisteredSignal: the unified
market view. The state of every thesis behind it is listed in the signal's
metadata (``theses``), so the registry shows what the view is made of.

The single theses are not signals of their own. The unified view already is
their weighted sum, and it has no ticker, so an Oracle model subscribed to
``flow_thesis`` counts it on every ticker. A row per thesis would count the same
evidence again, some twenty times over.
Validity window: now -> now + 4 hours. Refresh: every 2 hours.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from loguru import logger as log
from sqlalchemy.engine import Engine

from intelligence.adapters.base import BaseAdapter
from intelligence.signal_registry import (
    Direction,
    RegisteredSignal,
    SignalType,
    make_signal_id,
)

_SOURCE_MODULE = "flow_thesis"
_VALID_HOURS = 4.0
_REFRESH_HOURS = 2.0


def _direction_to_value(direction: str) -> tuple[Direction, float]:
    mapping = {
        "bullish":  (Direction.BULLISH,  1.0),
        "bearish":  (Direction.BEARISH, -1.0),
        "neutral":  (Direction.NEUTRAL,  0.0),
    }
    return mapping.get(direction.lower() if direction else "neutral", (Direction.NEUTRAL, 0.0))


def _thesis_states(unified: dict[str, Any]) -> list[dict[str, Any]]:
    """The theses that had a reading, by the same rule the unified score uses.

    A thesis without a value (no data, too old, or a failed read) is left out:
    its "neutral" is a placeholder, not a view.
    """
    return [
        {
            "key": thesis.get("key"),
            "direction": thesis.get("direction"),
            "confidence": thesis.get("confidence"),
            "detail": thesis.get("detail"),
        }
        for thesis in unified.get("theses") or []
        if thesis.get("current_value") is not None
    ]


class FlowThesisAdapter(BaseAdapter):
    SOURCE_MODULE = _SOURCE_MODULE
    REFRESH_HOURS = _REFRESH_HOURS
    LOG_NAME = "FlowThesisAdapter"

    def _build_signals(self, engine: Engine, now: datetime) -> list[RegisteredSignal]:
        valid_until = now + timedelta(hours=_VALID_HOURS)
        signals: list[RegisteredSignal] = []

        try:
            from analysis.flow_thesis import generate_unified_thesis
            unified = generate_unified_thesis(engine)
        except Exception as exc:
            log.error("FlowThesisAdapter: generate_unified_thesis failed - {e}", e=exc)
            return []

        # Unified signal
        try:
            raw_dir = unified.get("overall_direction", "NEUTRAL").lower()
            direction_enum, _ = _direction_to_value(raw_dir)
            conviction = min(1.0, max(0.0, unified.get("conviction", 0) / 100.0))
            bull = float(unified.get("bullish_score", 0.0))
            bear = float(unified.get("bearish_score", 0.0))
            total = bull + bear
            numeric_value = (bull - bear) / total if total > 0 else 0.0
            signals.append(RegisteredSignal(
                signal_id=make_signal_id(_SOURCE_MODULE, "unified_thesis"),
                source_module=_SOURCE_MODULE,
                signal_type=SignalType.DIRECTIONAL,
                ticker=None,
                direction=direction_enum,
                value=round(numeric_value, 4),
                confidence=round(conviction, 4),
                valid_from=now,
                valid_until=valid_until,
                freshness_hours=_VALID_HOURS,
                metadata={
                    "bullish_score": bull,
                    "bearish_score": bear,
                    "active_theses": unified.get("active_theses", 0),
                    "theses": _thesis_states(unified),
                },
                provenance="flow_thesis:unified",
            ))
        except Exception as exc:
            log.warning("FlowThesisAdapter: failed unified signal - {e}", e=exc)

        return signals

    def extract_signals(self, engine: Engine) -> list[RegisteredSignal]:
        # Override BaseAdapter to preserve original "produced N signals" log text.
        from intelligence.adapters.base import now_utc
        try:
            signals = self._build_signals(engine, now_utc())
        except Exception as exc:
            log.error("FlowThesisAdapter: {e}", e=exc)
            return []
        log.info("FlowThesisAdapter: produced {n} signals", n=len(signals))
        return signals
