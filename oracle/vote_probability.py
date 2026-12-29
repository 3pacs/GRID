"""One mapping from a model head's vote to P(up), shared by every reader.

A head reports a direction and a confidence. The confidence is the weighted
mean of its signals' own confidence (``oracle.signal_aggregator``): how good
the evidence is, on a 0 to 1 scale. Opposing signals are included, and a signal
that takes no side counts as 0.5 (no edge), whatever its own confidence. It is
not a measured probability that the call is right, so a low value means
"little evidence", never "evidence for the other side".

Until 2026-12-28 three modules each read it as P(called side) without that
limit, so a bullish head at 0.2 became P(up) = 0.2, a strong bearish vote, and
a bearish head at 0.2 became P(up) = 0.8 (3pacs/agent-handoffs#9). The rule
here is the one ``EnsemblePredictor._damp_edge`` already follows: only the part
above 0.5 is an edge, and an edge can shrink to nothing but never change side.
"""

from __future__ import annotations

import math
from typing import Any

NO_EDGE: float = 0.5


def vote_p_up(direction: Any, confidence: Any) -> float:
    """P(up) in [0, 1] for one vote; never on the opposite side of its direction.

    Bullish gives ``max(0.5, c)`` and bearish ``1 - max(0.5, c)``, with ``c``
    capped at 1. A neutral or unknown direction, and a confidence that is
    missing, not a number or not finite, give 0.5 (no edge).
    """
    side = str(direction or "").strip().lower()
    if side not in ("bullish", "bearish"):
        return NO_EDGE
    try:
        c = float(confidence)
    except (TypeError, ValueError):
        return NO_EDGE
    if not math.isfinite(c):
        return NO_EDGE
    called = max(NO_EDGE, min(1.0, c))
    return called if side == "bullish" else 1.0 - called


__all__ = ["NO_EDGE", "vote_p_up"]
