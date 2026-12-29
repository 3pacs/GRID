"""How much one registry signal weighs in a vote, on one scale for every source.

A ``signal_registry`` row states a ``value`` in its source's own unit (a price,
an index level, dollars, a percentage) and, for most sources, a ``z_score``.
Only the z-score can be compared between sources. Until this module the two
readers that turn rows into a direction added up raw values:

* ``SignalAggregator`` always used ``value``, because a registry row has no
  ``strength`` field, so a feature quoted in thousands outvoted every other
  signal (stored vote strengths up to 5,526; 3pacs/GRID#1911);
* ``OracleEngine._gather_signals_from_registry`` used ``z_score or value``, so
  a row without a z-score voted in raw units. ``thesis_tracker`` publishes its
  conviction as a percentage with no z-score, so one market-wide thesis at 60 %
  counted as a 60-sigma signal on every ticker.

The rule here: the z-score when the row has one, including a measured 0.0;
otherwise the value, never counted as more than one ordinary signal (1.0).
That second half is a cap, not a unit conversion: it bounds what a wrong unit
can do, but a value below 1.0 still counts in whatever unit its source uses. It
is there so that sources which publish no z-score but a value already on a -1
to 1 scale (``flow_thesis``, ``ai_trader``, ``news_intel``) keep it. A row that
states its own ``strength`` is taken at its word if that is a finite number,
and casts no vote if it is not. ``confidence`` and the weights are applied by
the callers.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

#: The most a signal without a z-score can count for: one standard deviation.
MAX_UNSCALED_SIZE: float = 1.0


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def signed_vote_size(row: Mapping[str, Any]) -> float:
    """The row's vote size, with the sign its source gave it.

    0.0 (no vote) when the row states an unusable ``strength``, or neither a
    usable z-score nor a usable value. The row's ``direction`` decides the
    side; both readers take the size of this number.
    """
    if row.get("strength") is not None:
        return _finite(row["strength"]) or 0.0
    z = _finite(row.get("z_score"))
    if z is not None:
        return z
    value = _finite(row.get("value"))
    if value is None:
        return 0.0
    return max(-MAX_UNSCALED_SIZE, min(MAX_UNSCALED_SIZE, value))


__all__ = ["MAX_UNSCALED_SIZE", "signed_vote_size"]
