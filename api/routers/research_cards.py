"""GRID API — D1 research cards, read-only (analysis/d1_card_screen.py; GRID #1131).

  GET /api/v1/research/cards            — each card's last recorded version, filtered and paginated
  GET /api/v1/research/cards/{card_id}  — one card in full, as recorded

Admin only. A card in full holds internal ids, file names and a price move worked out from licensed data, and nothing
yet says which of these another reader may see. Answers are ``no-store``, so none is kept and shown to another login.

A record that is missing, broken, unreadable or empty is a 200 with ``available: false`` and the reason
(docs/reference/AVAILABILITY_CONTRACT.md). Nothing here ranks or recommends.
"""
from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response

from analysis import d1_card_screen as CS
from analysis.d1_research_cards import REASONS
from api.auth import require_role
from config import settings

NO_STORE = {"Cache-Control": "no-store, private"}
require_admin = require_role("admin")


def _no_store(response: Response) -> None:
    response.headers.update(NO_STORE)


router = APIRouter(prefix="/api/v1/research/cards", tags=["research"],
                   dependencies=[Depends(require_admin), Depends(_no_store)])


def _state() -> dict[str, Any]:
    return CS.load(Path(settings.GRID_D1_RUN_DIR or CS.DEFAULT_RUN_DIR), datetime.now(UTC))


@router.get("")
def list_cards(
    kind: str | None = Query(default=None, max_length=20),
    family: str | None = Query(default=None, max_length=20),
    reason: str | None = Query(default=None, max_length=40),
    contradicted: bool = Query(default=False, description="only cards with a recorded counterexample"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0, le=100_000),
) -> dict[str, Any]:
    """The cards and abstentions on record, newest first. The order is not a ranking."""
    if kind and kind not in CS.KINDS:
        raise HTTPException(status_code=422, detail=f"kind must be one of {list(CS.KINDS)}")
    if reason and reason not in REASONS:
        raise HTTPException(status_code=422, detail=f"reason must be one of {list(REASONS)}")
    return CS.page(_state(), kind=kind, family=family, reason=reason, contradicted=contradicted, limit=limit,
                   offset=offset)


@router.get("/{card_id}")
def get_card(card_id: str) -> dict[str, Any]:
    """One card's evidence, mechanism chain, contradictions and versions."""
    if not CS.CARD_ID.fullmatch(card_id):
        raise HTTPException(status_code=422, detail="card_id must look like d1-card:0000000000-26-000000")
    state = _state()
    if not state["available"]:
        raise HTTPException(status_code=503, detail=state["reason"], headers=NO_STORE)
    try:
        got = CS.card(state, card_id)
    except (CS.RecordBroken, OSError) as exc:
        raise HTTPException(status_code=503, detail="the card record changed while it was read; try again",
                            headers=NO_STORE) from exc
    if got is None:
        raise HTTPException(status_code=404, detail="no such card in the part of the record shown here",
                            headers=NO_STORE)
    return got
