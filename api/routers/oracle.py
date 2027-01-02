"""Oracle prediction endpoints — predictions, scoreboard, latest cycle."""

from __future__ import annotations

from dataclasses import asdict
from datetime import date, datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import BaseModel
from sqlalchemy import text

from loguru import logger as log

from api.auth import require_auth, require_role, viewer_is_admin
from api.dependencies import get_db_engine
from intelligence.admin_confidence import read_admin_cells
from oracle.engine import EnsemblePredictor, OracleEngine
from oracle.entry_price_policy import (
    PNL_BASIS_SPOT_LOOKUP_FAILED,
    entry_price_pnl_basis,
    load_quote_reference,
    tracking_reference_return,
)
from oracle.forward_health import forward_health
from oracle.publish import publish_astrogrid_prediction
from oracle.scoreboard import build_oracle_scoreboard
from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS, include_schwab_rows, visible_sql
from utils.ttl_cache import TTLCache

router = APIRouter(prefix="/api/v1/oracle", tags=["oracle"])


def _unwrap_signals(value: Any) -> list[dict[str, Any]]:
    """Return the signal list from a signals JSONB column.

    Accepts both the legacy list shape and the enriched
    ``{"items": [...], "regime": ..., ...}`` dict shape written by
    ``oracle.prediction_context.enrich_signals_payload``.
    """
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        items = value.get("items")
        if isinstance(items, list):
            return items
    return []


class OraclePublishRequest(BaseModel):
    prediction_id: str
    question: str
    target_universe: str = "hybrid"
    target_symbols: list[str] = []
    horizon_label: str = "swing"
    call: str
    timing: str
    invalidation: str
    # No default: a publisher that does not state a confidence publishes
    # without one (docs/reference/CONFIDENCE_POLICY.md). The old 0.5 default
    # made every silent caller look like a stated 50% forecast.
    confidence: float | None = None
    weight_version: str = "astrogrid-v1"
    model_version: str = "astrogrid-oracle-v1"
    grid_summary: str | None = None
    mystical_summary: str | None = None
    oracle_prediction_id: str | None = None


# ── GET /predictions ───────────────────────────────────────────────────────

@router.get("/predictions")
def get_predictions(
    ticker: str | None = Query(None, description="Filter by ticker"),
    model: str | None = Query(None, description="Filter by model name"),
    status: str | None = Query(None, description="active / expired / scored / unscorable / other"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    cohort: str = Query("all", description="prospective / breadth / legacy / external / all"),
    _token: str = Depends(require_auth),
    include_schwab: bool = Depends(viewer_is_admin),
) -> dict:
    """Active predictions with confidence, direction, signal/anti-signal.

    Predictions the Oracle built from Schwab captures reach admin requests only
    (``store.options_provenance.VISIBLE_ORACLE_PREDICTIONS``).
    """
    engine = get_db_engine()
    request_at = datetime.now(timezone.utc)
    today = request_at.date()

    # Security: where_clauses is built exclusively from static string literals.
    # The user-supplied 'status' param is consumed only as a branch selector —
    # its value is never interpolated into SQL text.  ticker and model values
    # flow through :ticker / :model bind parameters, never into where_sql.
    where_clauses = []
    params: dict[str, Any] = {"lim": limit, "off": offset, "today": today}

    if ticker:
        where_clauses.append("ticker = :ticker")
        params["ticker"] = ticker
    if model:
        where_clauses.append("model_name = :model")
        params["model"] = model
    if cohort == "prospective":
        where_clauses.append("recording_policy = 'oracle_forward_v2'")
    elif cohort == "legacy":
        where_clauses.append("recording_policy IS NULL")
    elif cohort == "external":
        where_clauses.append("recording_policy = 'oracle_external_v2'")
    elif cohort == "breadth":
        where_clauses.append("recording_policy = 'oracle_breadth_v1'")
    if status == "active":
        where_clauses.append("verdict = 'pending' AND expiry > :today")
    elif status == "expired":
        where_clauses.append("verdict = 'pending' AND expiry <= :today")
    elif status == "scored":
        where_clauses.append("verdict IN ('hit', 'miss', 'partial')")
    elif status == "unscorable":
        where_clauses.append("verdict = 'no_data'")
    elif status == "other":
        where_clauses.append(
            "(verdict IS NULL OR verdict NOT IN ('pending', 'hit', 'miss', 'partial', 'no_data') "
            "OR (verdict = 'pending' AND expiry IS NULL))"
        )

    where_sql = " AND ".join(["dedup_keep = TRUE"] + where_clauses)

    with engine.connect() as conn:
        count_row = conn.execute(
            visible_sql("SELECT COUNT(*) FROM " + VISIBLE_ORACLE_PREDICTIONS
                        + " oracle_predictions WHERE " + where_sql, include_schwab),
            params,
        ).fetchone()
        total = count_row[0] if count_row else 0

        rows = conn.execute(
            visible_sql(
                "SELECT id, created_at, ticker, prediction_type, direction, "
                "target_price, entry_price, expiry, confidence, "
                "expected_move_pct, signal_strength, coherence, "
                "model_name, model_version, signals, anti_signals, "
                "flow_context, verdict, actual_price, actual_move_pct, "
                "pnl_pct, scored_at, score_notes, null_write_policy, recording_policy "
                "FROM " + VISIBLE_ORACLE_PREDICTIONS + " oracle_predictions WHERE " + where_sql + " "
                "ORDER BY created_at DESC LIMIT :lim OFFSET :off",
                include_schwab,
            ),
            params,
        ).fetchall()

    predictions = []
    quote_cache: dict[str, dict] = {}
    for r in rows:
        expiry_date = r[7]
        if isinstance(expiry_date, str):
            expiry_date = date.fromisoformat(expiry_date)
        days_left = (expiry_date - today).days if expiry_date else 0

        # Compute tracking P&L for active predictions.
        #
        # A NULL entry price (D-M32: no spot observed at publish time) is not
        # a zero entry price, and neither is divisible. Both are excluded, but
        # explicitly and *before* the division: `and r[6]` only escaped a
        # divide-by-zero because 0.0 happens to be falsy. Whenever the return
        # cannot be computed the client is told so by name in
        # `tracking_pnl_basis` rather than being handed a null it has to guess
        # about — and never a stand-in entry price or a 0% return.
        tracking_pnl = None
        tracking_pnl_basis = None
        tracking_quote = None
        flow_context = r[16] if isinstance(r[16], dict) else {}
        if isinstance(r[14], dict) and isinstance(r[14].get("actor_evidence"), dict):
            flow_context = {**flow_context, "actor_evidence": r[14]["actor_evidence"]}
        entry_receipt = flow_context.get("entry_price_basis")
        if entry_receipt is None and isinstance(r[14], dict):
            entry_receipt = r[14].get("entry_price_basis")
        if r[17] == "pending":
            entry_raw = r[6]
            tracking_pnl_basis = entry_price_pnl_basis(entry_raw)
            if tracking_pnl_basis is None:
                try:
                    with engine.connect() as conn2:
                        if r[2] not in quote_cache:
                            quote_cache[r[2]] = load_quote_reference(
                                conn2, r[2], as_of=request_at, include_schwab=include_schwab,
                            )
                        tracking_quote = quote_cache[r[2]]
                        tracking_pnl, tracking_pnl_basis = tracking_reference_return(
                            conn2, ticker=r[2], direction=r[4], entry_price=entry_raw,
                            entry_receipt=entry_receipt, decision_at=r[1], expiry=expiry_date,
                            current_receipt=tracking_quote, as_of=datetime.now(timezone.utc),
                        )
                except Exception:
                    log.warning("Oracle: qualified quote lookup failed for {t}", t=r[2])
                    tracking_pnl_basis = PNL_BASIS_SPOT_LOOKUP_FAILED

        predictions.append({
            "id": r[0],
            "created_at": r[1].isoformat() if r[1] else None,
            "ticker": r[2],
            "prediction_type": r[3],
            "direction": r[4],
            "target_price": r[5],
            "entry_price": r[6],
            "expiry": expiry_date.isoformat() if expiry_date else None,
            "confidence": r[8],
            "expected_move_pct": r[9],
            "signal_strength": r[10],
            "coherence": r[11],
            "model_name": r[12],
            "model_version": r[13],
            "signals": _unwrap_signals(r[14]),
            "anti_signals": r[15] if isinstance(r[15], list) else [],
            "flow_context": flow_context,
            "entry_price_basis": entry_receipt,
            "tracking_quote": tracking_quote,
            "recording_policy": r[24],
            "verdict": r[17],
            "actual_price": r[18],
            "actual_move_pct": r[19],
            "pnl_pct": r[20],
            "scored_at": r[21].isoformat() if r[21] else None,
            "score_notes": r[22],
            # Historical-NULL provenance boundary (oracle_pred_nullable_0918):
            # non-null here proves this row's entry_price/confidence NULL,
            # if either is NULL, is the honest-measurement policy's NULL,
            # without a reader having to re-derive that from migration
            # history. NULL means "predates the policy, or unknown."
            "null_write_policy": r[23],
            "days_left": days_left,
            "tracking_pnl": round(tracking_pnl, 2) if tracking_pnl is not None else None,
            "tracking_pnl_basis": tracking_pnl_basis,
        })

    return {
        "predictions": predictions,
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": (offset + limit) < total,
        "cohort": cohort if isinstance(cohort, str) else "all",
    }


# ── GET /scoreboard ────────────────────────────────────────────────────────

@router.get("/scoreboard")
def get_scoreboard(
    _token: str = Depends(require_auth),
    include_schwab: bool = Depends(viewer_is_admin),
) -> dict:
    """Model tournament: overall accuracy, by-model, by-ticker, calibration.

    Counts are the public cohort's for every viewer; model weights and Sharpe
    reach admin requests only (``oracle.scoreboard.MODEL_STATE_ADMIN_ONLY``).
    """
    engine = get_db_engine()
    return build_oracle_scoreboard(engine, include_schwab=include_schwab)


# ── GET /evidence ──────────────────────────────────────────────────────────

_evidence_cache: TTLCache = TTLCache(ttl=6 * 3600, max_size=1)


@router.get("/evidence")
def get_evidence(
    _token: str = Depends(require_auth),
) -> dict:
    """Per-model evidence on corrected outcomes, clustered by expiry date.

    Served from the ``oracle_evidence`` precompute job; until its first result
    the route builds it here (a few seconds) and caches it for 6 h.
    """
    from api.precompute_serving import read_precomputed
    from oracle.evidence import EVIDENCE_CLASS, EVIDENCE_COHORT, build_evidence, load_outcomes

    def current(payload: Any) -> bool:
        return (isinstance(payload, dict) and payload.get("evidence_class") == EVIDENCE_CLASS
                and payload.get("cohort") == EVIDENCE_COHORT)

    stored, meta = read_precomputed("oracle.evidence")
    # A pre-deployment snapshot can outlive its producing worker. Its old
    # financial-edge verdicts, or a cohort that still held Schwab-built
    # predictions, must pass through the current builder first.
    if current(stored):
        return {**stored, "precompute": meta}
    cached = _evidence_cache.get("evidence")
    if current(cached):
        return cached
    built = build_evidence(load_outcomes(get_db_engine()))
    _evidence_cache.set("evidence", built)
    return built


# ── GET /latest ────────────────────────────────────────────────────────────

@router.get("/latest")
def get_latest(
    _token: str = Depends(require_auth),
    include_schwab: bool = Depends(viewer_is_admin),
) -> dict:
    """Most recent prediction cycle results — headline predictions.

    Schwab-built predictions reach admin requests only (VISIBLE_ORACLE_PREDICTIONS).
    """
    engine = get_db_engine()

    with engine.connect() as conn:
        # Get the most recent cycle timestamp
        latest_ts = conn.execute(visible_sql("""
            SELECT created_at FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ oracle_predictions
            WHERE dedup_keep = TRUE
            ORDER BY created_at DESC LIMIT 1
        """, include_schwab)).fetchone()

        if not latest_ts:
            return {"cycle_time": None, "predictions": [], "streak": None, "recent_scored": []}

        cycle_time = latest_ts[0]

        # Headline predictions from latest cycle (same created_at within 5 min window)
        rows = conn.execute(visible_sql("""
            SELECT id, ticker, direction, target_price, entry_price,
                   expiry, confidence, expected_move_pct, model_name,
                   signal_strength, coherence, signals, anti_signals,
                   flow_context, created_at
            FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ oracle_predictions
            WHERE created_at >= :ct - INTERVAL '5 minutes'
              AND dedup_keep = TRUE
            -- A prediction with no stated confidence is unknown, not the
            -- most confident: NULLS LAST, never first. Postgres sorts NULLs
            -- FIRST under DESC, so without this an unscored row heads the
            -- headline list.
            ORDER BY confidence DESC NULLS LAST
            LIMIT 20
        """, include_schwab), {"ct": cycle_time}).fetchall()

        predictions = []
        for r in rows:
            predictions.append({
                "id": r[0], "ticker": r[1], "direction": r[2],
                "target_price": r[3], "entry_price": r[4],
                "expiry": r[5].isoformat() if r[5] else None,
                "confidence": r[6], "expected_move_pct": r[7],
                "model_name": r[8], "signal_strength": r[9],
                "coherence": r[10],
                "signals": _unwrap_signals(r[11]),
                "anti_signals": r[12] if isinstance(r[12], list) else [],
                "flow_context": r[13] if isinstance(r[13], dict) else {},
                "created_at": r[14].isoformat() if r[14] else None,
            })

        # Recent scored predictions for track record
        scored_rows = conn.execute(visible_sql("""
            SELECT id, ticker, direction, entry_price, actual_price,
                   confidence, verdict, pnl_pct, scored_at, score_notes,
                   model_name, expiry
            FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ oracle_predictions
            WHERE verdict IN ('hit', 'miss', 'partial')
              AND dedup_keep = TRUE
            ORDER BY scored_at DESC
            LIMIT 20
        """, include_schwab)).fetchall()

        recent_scored = []
        for s in scored_rows:
            recent_scored.append({
                "id": s[0], "ticker": s[1], "direction": s[2],
                "entry_price": s[3], "actual_price": s[4],
                "confidence": s[5], "verdict": s[6],
                "pnl_pct": s[7],
                "scored_at": s[8].isoformat() if s[8] else None,
                "score_notes": s[9], "model_name": s[10],
                "expiry": s[11].isoformat() if s[11] else None,
            })

        # Compute streak
        streak = _compute_streak(engine, include_schwab)

    return {
        "cycle_time": cycle_time.isoformat() if cycle_time else None,
        "predictions": predictions,
        "recent_scored": recent_scored,
        "streak": streak,
    }


_forward_health_cache: TTLCache = TTLCache(ttl=60, max_size=2)


@router.get("/forward-health")
def get_forward_health(
    _token: str = Depends(require_auth),
    include_schwab: bool = Depends(viewer_is_admin),
) -> dict:
    """Whether the forward pass produced a usable forecast this session, and if not, why.

    Read from the durable record (attempts and stored rows). An admin request
    reads every prediction and gets the operator notes; everyone else reads the
    public cohort (``oracle.forward_health``).
    """
    # One read a minute per cohort: the page asks on every visit.
    cohort = "all" if include_schwab_rows(include_schwab) else "public"
    cached = _forward_health_cache.get(cohort)
    if cached is not None:
        return cached
    engine = get_db_engine()
    with engine.connect() as conn:
        health = forward_health(conn, now=datetime.now(timezone.utc), include_schwab=include_schwab)
    _forward_health_cache.set(cohort, health)
    return health


@router.get("/predict-live/{ticker}")
def predict_live(
    ticker: str,
    horizon: int = Query(7, ge=1, le=365, description="Prediction horizon in days"),
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Run the live ensemble predictor and return the full confidence stack payload."""
    engine = get_db_engine()
    prediction = EnsemblePredictor(engine).predict(
        ticker.strip().upper(),
        as_of=datetime.now(timezone.utc),
        horizon=horizon,
    )
    payload = asdict(prediction)
    payload["as_of"] = prediction.as_of.isoformat() if prediction.as_of else None
    return payload


def _compute_streak(engine, include_schwab: Any = False) -> dict:
    """Compute current win/loss streak over the predictions this viewer may see."""
    with engine.connect() as conn:
        rows = conn.execute(visible_sql("""
            SELECT verdict FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ oracle_predictions
            WHERE verdict IN ('hit', 'miss', 'partial')
              AND dedup_keep = TRUE
            ORDER BY scored_at DESC
            LIMIT 50
        """, include_schwab)).fetchall()

    if not rows:
        return {"type": "none", "count": 0, "label": "No scored predictions"}

    verdicts = [r[0] for r in rows]

    # Count streak from most recent
    streak_type = "win" if verdicts[0] in ("hit", "partial") else "loss"
    count = 0
    for v in verdicts:
        is_win = v in ("hit", "partial")
        if (streak_type == "win" and is_win) or (streak_type == "loss" and not is_win):
            count += 1
        else:
            break

    if streak_type == "win":
        label = f"{count} win{'s' if count != 1 else ''} in a row"
    else:
        label = f"cold streak: {count} miss{'es' if count != 1 else ''}"

    return {"type": streak_type, "count": count, "label": label}


@router.post("/publish")
def publish_prediction(
    req: OraclePublishRequest,
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Explicit write contract for reduced comparable prediction records."""
    try:
        return publish_astrogrid_prediction(get_db_engine(), req.model_dump())
    except ValueError as exc:
        # Validation/business logic errors
        raise HTTPException(status_code=422, detail=f"Invalid prediction data: {exc}") from exc
    except Exception as exc:
        # Unexpected errors
        raise HTTPException(status_code=500, detail=f"Oracle publish failed: {exc}") from exc


# ── POST /evolve ──────────────────────────────────────────────────────

@router.post("/evolve")
def trigger_evolve(
    _token: str = Depends(require_role("admin")),
) -> dict[str, Any]:
    """Manually trigger scoring and weight evolution. Admin only.

    A maintenance write, and its response (per-model weight changes and hit
    rates, scoring summaries) is built from every scored row, the Oracle's
    private-use verdicts included (Codex review 6030272662).
    """
    engine = get_db_engine()
    try:
        oracle = OracleEngine(db_engine=engine)
        score_result = oracle.score_expired_predictions()
        evolve_result = oracle.evolve_weights()
        return {
            "status": "ok",
            "scoring": score_result,
            "evolution": evolve_result,
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Evolution failed: {exc}") from exc


# ── GET /admin-confidence ─────────────────────────────────────────────

@router.get("/admin-confidence")
def get_admin_confidence(
    response: Response,
    model: str | None = Query(None, min_length=1, max_length=200),
    limit: int = Query(200, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    _token: str = Depends(require_role("admin")),
) -> dict[str, Any]:
    """What the raw confidence has earned over every forecast, private-use included. Admin only.

    A measurement for the owner: no forecast, gate or stored confidence reads
    it (``intelligence/admin_confidence.py``). A cell below the minimum
    coverage is unavailable, with the reason, never a number.
    """
    response.headers["Cache-Control"] = "no-store, private"
    response.headers["X-GRID-Audience"] = "private"
    try:
        return read_admin_cells(get_db_engine(), model=model, limit=limit, offset=offset)
    except Exception as exc:
        log.warning("admin confidence cells unreadable: {e}", e=str(exc))
        raise HTTPException(
            status_code=503, detail="admin confidence cells are unreadable",
            headers={"Cache-Control": "no-store, private"},
        ) from exc


# ── GET /scorecard ────────────────────────────────────────────────────

@router.get("/scorecard")
def get_scorecard(
    _token: str = Depends(require_auth),
    include_schwab: bool = Depends(viewer_is_admin),
) -> dict[str, Any]:
    """Per-model performance stats: hits, misses, hit_rate, cumulative_pnl.

    An admin request reads the running counters in ``oracle_models``, which the
    scorer and weight evolution update from every scored row, the Oracle's
    Schwab-built (private-use) predictions included. Every other viewer gets
    the same fields built from the public cohort (``oracle.scoreboard``), with
    the model state (weight, Sharpe, last update) withheld, so a private
    verdict never moves what a contributor sees (Codex review 6029863205).
    """
    from oracle.scoreboard import _fetch_model_rows

    engine = get_db_engine()
    admin = include_schwab_rows(include_schwab)
    try:
        records: list[tuple[Any, ...]] = []
        rescored_by_model: dict[str, int] = {}
        if admin:
            with engine.connect() as conn:
                records = [tuple(r) for r in conn.execute(text(
                    "SELECT name, weight, predictions_made, hits, misses, partials, "
                    "cumulative_pnl, sharpe, last_updated "
                    "FROM oracle_models ORDER BY cumulative_pnl DESC"
                )).fetchall()]
        else:
            public = sorted(_fetch_model_rows(engine), key=lambda m: (-m["cumulative_pnl"], m["name"]))
            records = [(m["name"], None, m["predictions_made"], m["hits"], m["misses"], m["partials"],
                        m["cumulative_pnl"], None, None) for m in public]
            rescored_by_model = {m["name"]: m.get("rescored", 0) for m in public}

        models = []
        totals = {"predictions": 0, "hits": 0, "misses": 0, "partials": 0, "pnl": 0.0}

        for r in records:
            name, weight, total, hits, misses, partials, pnl, sharpe, updated = r
            hits, misses, partials = hits or 0, misses or 0, partials or 0
            scored = hits + misses + partials
            hit_rate = (hits + partials * 0.5) / scored if scored > 0 else 0.0

            models.append({
                "model": name,
                "weight": (round(float(weight), 4) if weight else 1.0) if admin else None,
                "predictions_made": total or 0,
                "hits": hits,
                "misses": misses,
                "partials": partials,
                "hit_rate": round(hit_rate, 4),
                "cumulative_pnl": round(float(pnl), 2) if pnl else 0.0,
                "sharpe": (round(float(sharpe), 3) if sharpe else 0.0) if admin else None,
                "last_updated": (updated.isoformat() if hasattr(updated, "isoformat") else updated)
                if admin else None,
                # Scored rows read on an allowlisted rescore (#1583); the admin counters read none.
                "rescored": 0 if admin else rescored_by_model.get(name, 0),
            })

            totals["predictions"] += total or 0
            totals["hits"] += hits
            totals["misses"] += misses
            totals["partials"] += partials
            totals["pnl"] += float(pnl) if pnl else 0.0

        scored_total = totals["hits"] + totals["misses"] + totals["partials"]
        totals["hit_rate"] = round(
            (totals["hits"] + totals["partials"] * 0.5) / scored_total, 4
        ) if scored_total > 0 else 0.0
        totals["pnl"] = round(totals["pnl"], 2)

        basis = ("oracle_models running counters (every scored row)" if admin
                 else "oracle_predictions dedup_keep, public cohort; allowlisted rescores read in place "
                      "of stored verdicts (#1583, see models[].rescored)")
        return {"models": models, "totals": totals, "basis": basis}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Scorecard query failed: {exc}") from exc


# ── GET /guard — hallucination guard verdicts from last cycle ─────────

@router.get("/guard")
def get_guard_verdicts(
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Return hallucination guard verdicts from the most recent oracle cycle.

    Includes per-prediction checks (stale signals, contradictions, coherence,
    mono-source, overconfidence, extreme claims) and aggregate summary.
    """
    engine = get_db_engine()
    try:
        oracle = OracleEngine(db_engine=engine)
        verdicts = getattr(oracle, "_last_guard_verdicts", [])

        from oracle.hallucination_guard import guard_summary

        summary = guard_summary(verdicts) if verdicts else {
            "total": 0, "passed": 0, "adjusted": 0,
            "flagged": 0, "rejected": 0, "avg_confidence_change": 0.0,
        }

        details = []
        for v in verdicts:
            details.append({
                "prediction_id": v.prediction_id,
                "original_confidence": round(v.original_confidence, 4),
                "adjusted_confidence": round(v.adjusted_confidence, 4),
                "action": v.action,
                "reasons": list(v.reasons),
                "checks": [
                    {
                        "check_name": c.check_name,
                        "passed": c.passed,
                        "severity": c.severity,
                        "message": c.message,
                        "adjustment": round(c.adjustment, 4),
                    }
                    for c in v.checks
                ],
            })

        return {"summary": summary, "verdicts": details}
    except ImportError:
        return {"summary": {"total": 0, "note": "hallucination guard not installed"}, "verdicts": []}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Guard query failed: {exc}") from exc
