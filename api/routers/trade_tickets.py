"""Trade tickets derived from contagion predictions.

Exposes the output of ``trading.contagion_to_ticket`` so the frontend can
render LEVER / CONDITION / THESIS / INVALIDATION trade cards underneath the
contagion sankey.  Every ticket combines:

  - a specific contagion prediction (``prediction_id``)
  - the downstream victim (ticker)
  - dealer gamma magnets (walls / max_pain / flip)
  - Kelly-sized position from historical contagion backtest accuracy
  - an immutable journal row id (when available)

Routes
------
- ``GET /api/v1/trade-tickets/recent?since_hours=24``
- ``GET /api/v1/contagion/{prediction_id}/tickets``
"""

from __future__ import annotations

import math
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from loguru import logger as log

from api.auth import require_auth
from api.dependencies import get_db_engine
from trading.contagion_to_ticket import (
    IV_BASIS_DEFAULT,
    IV_BASIS_MEASURED,
    MAX_ABS_MARGIN_IMPACT,
    generate_tickets_for_prediction,
    generate_tickets_for_recent_predictions,
)
from trading.options_recommender import MAX_KELLY_PER_TICKET

router = APIRouter(tags=["trade-tickets"])


def _finite_in_range(value: Any, low: float, high: float) -> float | None:
    """``value`` as a float when it is a finite number inside [low, high], else None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    # Compare before converting: float(10**400) raises OverflowError, but an int compares exactly with
    # the float bounds, so an oversized integer is simply out of range.
    return float(value) if low <= value <= high else None


# Prices on a ticket: a finite number above 0 and below this, else None (#1583). The bound is far
# above any real price; it keeps a value such as 1e308 from reaching the page, where it renders as
# exponent text.
MAX_TICKET_PRICE = 1e9
_PRICE_FIELDS = ("strike", "entry_premium", "target_premium", "stop_premium",
                 "invalidation_price", "underlying_price")
_DEALER_LEVEL_FIELDS = ("gamma_wall", "max_pain", "flip_level", "put_wall", "call_wall")
# An implied vol is a fraction (0.30 = 30%); above 10 (1,000%) it is not a usable value.
MAX_TICKET_IV = 10.0
_IV_BASES = (IV_BASIS_MEASURED, IV_BASIS_DEFAULT)
# A price below one cent is not a tradable option or stock price: only bad data produces one (#1583).
# It is kept (not hidden) and flagged in ``data_issues``; the page shows it as "<$0.01" with a note.
SUB_CENT_PRICE = 0.01
SUB_CENT_ISSUE = "sub_cent_price"


def _finite_price(value: Any) -> float | None:
    """``value`` as a float when it is a finite number in (0, MAX_TICKET_PRICE], else None."""
    f = _finite_in_range(value, 0.0, MAX_TICKET_PRICE)
    return f if f is not None and f > 0 else None


def _validated_ticket(ticket: dict[str, Any]) -> dict[str, Any]:
    """A copy of ``ticket`` whose numeric fields are real values in range, or None (#959, #1583).

    The route returns plain dicts, so nothing bounded these fields: a NaN/Infinity value (not valid
    JSON, so the response would 500) or an out-of-range number reached the page as a number.

    * ``confidence`` outside [0, 1] or ``kelly_size`` outside [0, MAX_KELLY_PER_TICKET] (or not a
      finite number) becomes None, which the page shows as not reported. A measured 0 is kept.
    * Prices (``_PRICE_FIELDS`` and the dealer levels) must be finite and in (0, MAX_TICKET_PRICE];
      anything else, including 0, becomes None: a $0.00 strike, premium or level is not a price.
    * ``margin_impact_pct`` must be a finite number within +/-MAX_ABS_MARGIN_IMPACT (the producer's
      bound), ``dte`` whole days in [0, 36500].
    * A price in (0, SUB_CENT_PRICE) is kept and named in ``data_issues`` as
      ``"sub_cent_price:<field>"``: a data issue, flagged rather than hidden. ``data_issues`` is set
      only when there is one.
    * ``iv_atm`` must be finite and in (0, MAX_TICKET_IV]; ``iv_basis`` must be ``measured`` or
      ``default_0.30``. Anything else becomes None, which the page shows as an unknown IV basis.
    """
    cleaned = dict(ticket)
    # Only fields the ticket carries are checked; an absent key stays absent (the page reads it as
    # not reported), so the response shape does not change for tickets without them.
    if "confidence" in cleaned:
        cleaned["confidence"] = _finite_in_range(cleaned["confidence"], 0.0, 1.0)
    if "kelly_size" in cleaned:
        cleaned["kelly_size"] = _finite_in_range(cleaned["kelly_size"], 0.0, float(MAX_KELLY_PER_TICKET))
    for key in _PRICE_FIELDS:
        if key in cleaned:
            cleaned[key] = _finite_price(cleaned[key])
    if "margin_impact_pct" in cleaned:
        cleaned["margin_impact_pct"] = _finite_in_range(
            cleaned["margin_impact_pct"], -MAX_ABS_MARGIN_IMPACT, MAX_ABS_MARGIN_IMPACT)
    if "iv_atm" in cleaned:
        iv = _finite_in_range(cleaned["iv_atm"], 0.0, MAX_TICKET_IV)
        cleaned["iv_atm"] = iv if iv is not None and iv > 0 else None
    if "iv_basis" in cleaned:
        cleaned["iv_basis"] = cleaned["iv_basis"] if cleaned["iv_basis"] in _IV_BASES else None
    if "dte" in cleaned:
        dte = cleaned["dte"]
        cleaned["dte"] = dte if isinstance(dte, int) and not isinstance(dte, bool) and 0 <= dte <= 36500 else None
    ctx = cleaned.get("dealer_gamma_context")
    if isinstance(ctx, dict):
        ctx = dict(ctx)
        for key in _DEALER_LEVEL_FIELDS:
            if key in ctx:
                ctx[key] = _finite_price(ctx[key])
        cleaned["dealer_gamma_context"] = ctx
    issues = [f"{SUB_CENT_ISSUE}:{key}" for key in _PRICE_FIELDS
              if isinstance(cleaned.get(key), float) and cleaned[key] < SUB_CENT_PRICE]
    if issues:
        cleaned["data_issues"] = issues
    return cleaned


@router.get("/api/v1/trade-tickets/recent")
def recent_tickets(
    since_hours: int = Query(24, ge=1, le=720),
    limit: int | None = Query(None, ge=1, le=500),
    write_journal: bool = Query(False),
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Return every ticket generated from contagion predictions in the window.

    Journaling defaults to ``False`` on the HTTP path — we don't want every
    dashboard refresh to flood ``decision_journal``.  The background worker
    that polls this endpoint should pass ``write_journal=true`` explicitly.
    """
    engine = get_db_engine()
    try:
        tickets = generate_tickets_for_recent_predictions(
            engine,
            since_hours=since_hours,
            journal=write_journal,
            limit=limit,
        )
    except Exception as exc:
        log.warning("trade_tickets recent failed: {e}", e=str(exc))
        raise HTTPException(status_code=500, detail="trade ticket generation failed")

    tickets = [_validated_ticket(t) for t in tickets]
    return {
        "tickets": tickets,
        "count": len(tickets),
        "since_hours": since_hours,
        "limit": limit,
        "journaled": bool(write_journal),
    }


@router.get("/api/v1/contagion/{prediction_id}/tickets")
def tickets_for_prediction(
    prediction_id: int = Path(..., ge=1),
    write_journal: bool = Query(False),
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Return tickets for one specific contagion prediction."""
    engine = get_db_engine()
    try:
        tickets = generate_tickets_for_prediction(
            engine, prediction_id=prediction_id, journal=write_journal
        )
    except Exception as exc:
        log.warning(
            "trade_tickets for prediction {p} failed: {e}",
            p=prediction_id, e=str(exc),
        )
        raise HTTPException(status_code=500, detail="trade ticket generation failed")

    tickets = [_validated_ticket(t) for t in tickets]
    return {
        "prediction_id": prediction_id,
        "tickets": tickets,
        "count": len(tickets),
        "journaled": bool(write_journal),
    }
