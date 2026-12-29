"""
GRID — Contagion → Dealer Gamma → Options Trade Ticket bridge (adapter).

For every recent contagion prediction, for each ranked victim downstream,
this module:

  1. Pulls dealer gamma context (gamma wall, put wall, max pain, flip)
  2. Pulls options_daily_signals metadata (ATM IV, max_pain, spot)
  3. Builds a LEVER / CONDITION / THESIS / INVALIDATION trade ticket
  4. Kelly-sizes from historical contagion backtest accuracy
  5. Persists to the immutable decision journal

It is the "connect the dots" glue between:
  - ``intelligence.chain_contagion.simulate_contagion`` (who gets hit)
  - ``physics.dealer_gamma.DealerGammaEngine``         (where price magnets)
  - ``options_daily_signals``                          (IV / max_pain)
  - ``journal.log.DecisionJournal``                    (immutable audit)

SYNTH-13 merge (Wave 3): all pricing and sizing math (Kelly, strike
picker, expiry picker, premium estimator) now lives in
``trading.options_recommender`` as the single canonical source.  This
module is a thin adapter that:

  - re-exports the canonical helpers for backward compatibility
  - owns only contagion-specific data loading and ticket assembly
  - preserves the public entry points ``generate_tickets_for_prediction``
    and ``generate_tickets_for_recent_predictions`` so
    ``api.routers.trade_tickets`` and the frontend response shape are
    untouched.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine

# Canonical pricing / sizing helpers — single source of truth lives in
# options_recommender.py.  Re-exported below so existing callers and
# tests keep working without change.
from trading.options_recommender import (
    DTE_SCALE_BY_IMPACT,
    MAX_KELLY_PER_TICKET,
    MIN_DTE,
    compute_kelly_fraction,
    estimate_premium,
    pick_expiry,
    pick_strike,
)
from store.availability import measured_or_none
from store.options_age import options_window
from store.options_provenance import VISIBLE_DAILY_SIGNALS, visible_sql

# ── Contagion-specific tunables ────────────────────────────────────────────

MIN_ABS_MARGIN_IMPACT: float = 0.01
# A margin impact is a fraction (-0.023 = -2.3%). The expiry is |margin| x DTE_SCALE_BY_IMPACT (180)
# days out, so the bound is a horizon bound: at 1.0 (a 100% margin hit) a ticket is at most ~186 days
# out (180, snapped to a Friday), inside listed-option horizons. Measured read-only on 2026-12-11
# (#1583): the largest |margin_impact_pct| among all 2,496 stored contagion victims is 0.079 (227 at
# or above the 0.01 floor; 99.9th percentile 0.078), so 1.0 leaves ~12x headroom. The old bound of 10
# let a 9.9 margin pick an expiry ~1,780 days out; a huge finite value made pick_expiry overflow and
# the route return 500.
MAX_ABS_MARGIN_IMPACT: float = 1.0
# Dealer-context levels read as prices: finite, else None (an infinite call wall must not pick the
# strike, and a NaN level must not reach the journal's JSON).
_DEALER_LEVEL_KEYS = ("gamma_wall", "put_wall", "call_wall", "flip_level", "spot")
DEFAULT_CONFIDENCE_NO_HISTORY: float = 0.55

# Where a ticket's confidence and kelly size come from (#959). Only a measured backtest accuracy is a
# confidence; the no-history default is a sizing policy, never a measurement.
CONFIDENCE_BASIS_BACKTEST = "backtest_accuracy"
CONFIDENCE_BASIS_DEFAULT = "default_no_history"

# Premiums are priced from the ATM implied vol of the latest options_daily_signals row. When that
# IV is NULL the premium is priced at this default and the ticket still issues, flagged by
# ``iv_basis`` (owner's ruling on #1583, 2026-12-11: "flag the no-IV tickets instead of refusing
# them"). The default and the pricing are unchanged; only the label is new.
DEFAULT_IV_ATM: float = 0.30
IV_BASIS_MEASURED = "measured"
IV_BASIS_DEFAULT = "default_0.30"
JOURNAL_BASIS_UNKNOWN = "unknown"


def journal_ticket_basis(contradiction_flags: Any, key: str = "confidence_basis") -> str:
    """The basis of a journaled ticket's confidence (or kelly, with ``key="kelly_basis"``; or the IV its
    premiums were priced at, with ``key="iv_basis"``).

    Journal rows written before the basis keys existed have none: they count as ``"unknown"``, never as
    measured. Anything that is not a recognised basis string also reads as ``"unknown"``.
    """
    if isinstance(contradiction_flags, str):
        try:
            contradiction_flags = json.loads(contradiction_flags)
        except ValueError:
            return JOURNAL_BASIS_UNKNOWN
    if not isinstance(contradiction_flags, dict):
        return JOURNAL_BASIS_UNKNOWN
    basis = contradiction_flags.get(key)
    known = ((IV_BASIS_MEASURED, IV_BASIS_DEFAULT) if key == "iv_basis"
             else (CONFIDENCE_BASIS_BACKTEST, CONFIDENCE_BASIS_DEFAULT))
    return basis if basis in known else JOURNAL_BASIS_UNKNOWN
INVALIDATION_SHORT_UP_PCT: float = 0.02
INVALIDATION_LONG_DOWN_PCT: float = 0.02
FLOW_THESIS_TAG: str = "contagion_derived"


# ── Data loaders ───────────────────────────────────────────────────────────


@dataclass(frozen=True)
class ContagionRow:
    """Typed view of a ``contagion_predictions`` row."""

    id: int
    shock_node: str
    shock_type: str
    magnitude: float
    max_depth: int
    simulated_at: datetime
    summary: dict[str, Any]
    ranked_impact: list[dict[str, Any]]


def _as_json(value: Any) -> Any:
    """Coerce a JSONB column to python (psycopg2 returns dict; SA sometimes str)."""
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (ValueError, json.JSONDecodeError):
            return None
    return value


def _row_to_contagion(row: Any) -> ContagionRow:
    summary = _as_json(row[6]) or {}
    ranked = _as_json(row[7]) or []
    return ContagionRow(
        id=int(row[0]),
        shock_node=str(row[1]),
        shock_type=str(row[2]),
        magnitude=float(row[3]),
        max_depth=int(row[4]),
        simulated_at=row[5],
        summary=summary if isinstance(summary, dict) else {},
        ranked_impact=ranked if isinstance(ranked, list) else [],
    )


def _load_prediction(engine: Engine, prediction_id: int) -> ContagionRow | None:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT id, shock_node, shock_type, magnitude, max_depth,
                       simulated_at, summary, ranked_impact
                FROM contagion_predictions
                WHERE id = :id
                """
            ),
            {"id": int(prediction_id)},
        ).fetchone()
    return _row_to_contagion(row) if row is not None else None


def _load_recent_predictions(
    engine: Engine,
    since_hours: int,
    limit: int | None = None,
) -> list[ContagionRow]:
    params: dict[str, int] = {"h": int(since_hours)}
    limit_clause = ""
    if limit is not None:
        limit = int(limit)
        if limit > 0:
            params["limit"] = limit
            limit_clause = "LIMIT :limit"

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT id, shock_node, shock_type, magnitude, max_depth,
                       simulated_at, summary, ranked_impact
                FROM contagion_predictions
                WHERE simulated_at >= NOW() - (:h || ' hours')::INTERVAL
                ORDER BY simulated_at DESC
                """ + limit_clause + """
                """
            ),
            params,
        ).fetchall()
    return [_row_to_contagion(r) for r in rows]


def _load_options_signal(engine: Engine, ticker: str) -> dict[str, Any] | None:
    """Latest ``options_daily_signals`` row for a ticker, or None when it is too old to price a ticket."""
    window = options_window()
    with engine.connect() as conn:
        row = conn.execute(
            visible_sql(
                """
                SELECT ticker, signal_date, put_call_ratio, max_pain,
                       iv_skew, spot_price, iv_atm, near_expiry
                FROM """ + VISIBLE_DAILY_SIGNALS + """ ods
                WHERE LOWER(ticker) = LOWER(:t) AND signal_date BETWEEN :floor AND :as_of
                ORDER BY signal_date DESC
                LIMIT 1
                """
            ),
            {"t": ticker, **window},
        ).fetchone()
    if row is None:
        return None
    spot = measured_or_none(row[5])
    if spot is None or spot <= 0:
        return None
    return {
        "ticker": str(row[0]),
        "signal_date": row[1],
        "put_call_ratio": measured_or_none(row[2]),
        "max_pain": measured_or_none(row[3]),
        "iv_skew": measured_or_none(row[4]),
        "spot_price": spot,
        # None when the row has no IV: the ticket builder prices it at DEFAULT_IV_ATM and says so.
        # An IV that is stored but unusable (NaN) stays as it is, so the builder refuses it.
        "iv_atm": float(row[6]) if row[6] is not None else None,
        # A recent row can still name an expiry that has passed: that one is not tradable.
        "near_expiry": row[7] if row[7] is not None and row[7] >= window["as_of"] else None,
    }


def _load_dealer_gamma_context(
    engine: Engine, ticker: str
) -> dict[str, Any] | None:
    """Wrap ``DealerGammaEngine.compute_gex_profile`` and return magnets."""
    try:
        from physics.dealer_gamma import DealerGammaEngine

        eng = DealerGammaEngine(engine)
        profile = eng.compute_gex_profile(ticker)
    except Exception as exc:  # pragma: no cover — defensive
        log.debug("dealer_gamma failed for {t}: {e}", t=ticker, e=str(exc))
        return None

    if not profile or "error" in profile:
        return None
    return {
        "gamma_wall": profile.get("gamma_wall"),
        "put_wall": profile.get("put_wall"),
        "call_wall": profile.get("call_wall"),
        "flip_level": profile.get("gamma_flip"),
        "regime": profile.get("regime"),
        "spot": profile.get("spot"),
    }


# GEX-7: dealer_flow (crypto-first via Deribit/Paradex) is wired here even
# though the pipeline is still a scaffold. Once GEX-8 implements the real
# Deribit adapter this path lights up automatically — no contagion_to_ticket
# changes needed. Until then it returns None and we fall back to the equity
# dealer_gamma path. The split is by underlying: BTC/ETH/SOL → dealer_flow,
# everything else → dealer_gamma.

_CRYPTO_UNDERLYINGS: frozenset[str] = frozenset({"BTC", "ETH", "SOL"})


def _load_dealer_flow_context(ticker: str) -> dict[str, Any] | None:
    """Return crypto dealer-flow exposures for BTC/ETH/SOL via the GEX V2 pipeline.

    Calls ``physics.dealer_flow.pipeline.run`` with the appropriate venue and
    underlying. Returns ``None`` for non-crypto tickers so the caller can fall
    back to the equity ``_load_dealer_gamma_context`` path.

    The pipeline is a scaffold today — it returns ``{"status": "stub"}``. Once
    GEX-8 lands we get OptionExposure payloads with gamma_wall, vanna_wall,
    flip_level, etc. with no caller change.
    """
    upper = ticker.upper().split("-")[0].split("USDT")[0].split("USD")[0]
    if upper not in _CRYPTO_UNDERLYINGS:
        return None
    try:
        from physics.dealer_flow.pipeline import run as _run_dealer_flow

        result = _run_dealer_flow(venue="deribit", underlying=upper, max_dte_days=7)
    except Exception as exc:  # pragma: no cover — defensive
        log.debug("dealer_flow pipeline failed for {t}: {e}", t=ticker, e=str(exc))
        return None

    if not result or result.get("status") == "stub":
        # Scaffold response — surface nothing yet, but log so the upgrade
        # is visible the first cycle GEX-8 produces real data.
        log.debug(
            "dealer_flow returned scaffold for {t}; awaiting GEX-8",
            t=ticker,
        )
        return None
    # Once GEX-8 lands the result is an OptionExposure payload. Surface
    # the same magnet keys the equity path uses so the ticket schema is
    # identical regardless of venue.
    return {
        "gamma_wall": result.get("gamma_wall"),
        "vanna_wall": result.get("vanna_wall"),
        "charm_wall": result.get("charm_wall"),
        "flip_level": result.get("gamma_flip") or result.get("flip_level"),
        "put_wall": result.get("put_wall"),
        "call_wall": result.get("call_wall"),
        "regime": result.get("regime"),
        "venue": result.get("venue", "deribit"),
        "spot": result.get("spot"),
        "max_pain": result.get("max_pain"),
        "row_confidence": result.get("row_confidence"),
        "snapshot_confidence": result.get("snapshot_confidence"),
    }


def _load_dealer_context(engine: Engine, ticker: str) -> dict[str, Any] | None:
    """Unified dealer-context loader.

    Crypto underlyings (BTC/ETH/SOL) route to the dealer_flow pipeline (GEX V2);
    everything else uses the equity dealer_gamma engine. Result schema is the
    same set of magnet keys so downstream callers are venue-agnostic.
    """
    crypto = _load_dealer_flow_context(ticker)
    if crypto is not None:
        return crypto
    return _load_dealer_gamma_context(engine, ticker)


def _load_contagion_accuracy(
    engine: Engine, shock_type: str | None = None
) -> tuple[float, int]:
    """Return (accuracy, sample_size) from ``contagion_backtest_results``."""
    query = """
        SELECT AVG(b.accuracy_score), COUNT(*)
        FROM contagion_backtest_results b
    """
    params: dict[str, Any] = {}
    if shock_type:
        query += """
            JOIN contagion_predictions p ON p.id = b.prediction_id
            WHERE p.shock_type = :st AND b.accuracy_score IS NOT NULL
        """
        params["st"] = shock_type
    else:
        query += " WHERE b.accuracy_score IS NOT NULL"

    try:
        with engine.connect() as conn:
            row = conn.execute(text(query), params).fetchone()
    except Exception as exc:
        log.debug("contagion accuracy query failed: {e}", e=str(exc))
        return -1.0, 0

    if row is None or row[0] is None:
        return -1.0, 0
    return float(row[0]), int(row[1] or 0)


# ── Ticket assembly ───────────────────────────────────────────────────────


def _build_thesis(
    prediction: ContagionRow,
    victim: dict[str, Any],
    ticker: str,
    direction: str,
    invalidation_price: float,
    dte: int,
) -> str:
    """Construct the LEVER / CONDITION / THESIS / INVALIDATION string."""
    shock_type_h = prediction.shock_type.replace("_", " ")
    margin_pct = float(victim.get("margin_impact_pct", 0.0)) * 100.0
    path = victim.get("path") or []
    chain_descr = " → ".join(path) if path else f"{prediction.shock_node} → {ticker}"
    price_move_pct = abs(margin_pct) * 2.0
    magnitude = _finite_float(prediction.magnitude)
    magnitude_txt = "n/a" if magnitude is None else f"{magnitude * 100.0:.0f}%"

    return (
        f"LEVER: {prediction.shock_node} {shock_type_h} "
        f"(magnitude {magnitude_txt}, shock_node={prediction.shock_node}). "
        f"CONDITION: {ticker} exposed via supply chain "
        f"({chain_descr}). "
        f"THESIS: {margin_pct:+.1f}% margin hit translates to "
        f"~{-price_move_pct:+.1f}% price move over next {dte}d. "
        f"INVALIDATION: {direction} thesis dies if {ticker} "
        f"{'reclaims' if direction == 'short' else 'breaks'} "
        f"${invalidation_price:.2f}."
    )


def _finite_float(value: Any) -> float | None:
    """``value`` as a float when it is a finite number, else None (never a substituted 0)."""
    if value is None or isinstance(value, bool):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return f if math.isfinite(f) else None


def _finite_dealer_context(ctx: dict[str, Any] | None) -> dict[str, Any] | None:
    """A copy of ``ctx`` whose price levels are finite positive numbers or None."""
    if not isinstance(ctx, dict):
        return None
    out = dict(ctx)
    for key in _DEALER_LEVEL_KEYS:
        if key in out:
            f = _finite_float(out[key])
            out[key] = f if f is not None and f > 0 else None
    return out


def _build_single_ticket(
    engine: Engine,
    prediction: ContagionRow,
    victim: dict[str, Any],
    accuracy: float,
    accuracy_n: int,
) -> tuple[dict[str, Any] | None, str | None]:
    """Turn one ranked-impact entry into a trade ticket."""
    raw_id = str(victim.get("id") or "").strip()
    if not raw_id:
        return None, "victim missing id"
    ticker = raw_id.upper()

    # A margin that is not a finite number is refused, not read as a direction (#1583): NaN < 0 is
    # False, so it used to become a LONG ticket.
    margin = _finite_float(victim.get("margin_impact_pct"))
    if margin is None:
        return None, "margin_impact not a finite number"
    if abs(margin) > MAX_ABS_MARGIN_IMPACT:
        return None, f"margin_impact out of range ({margin:.4g})"
    if abs(margin) < MIN_ABS_MARGIN_IMPACT:
        return None, f"margin_impact too small ({margin:.4f})"

    signal = _load_options_signal(engine, ticker)
    if signal is None:
        return None, "no recent options_daily_signals data"

    # GEX-7: unified dealer-context loader — crypto goes through dealer_flow,
    # equity through dealer_gamma. Schema is identical so no downstream change.
    gamma_ctx = _finite_dealer_context(_load_dealer_context(engine, ticker))

    spot = _finite_float(signal.get("spot_price"))
    if spot is None or spot <= 0:
        return None, "spot price not a finite positive number"
    # A stored IV that is not a finite positive number (NaN, infinite, 0, negative) is refused: it
    # cannot price a premium. Before #1583 a stored 0 was silently priced at the 0.30 default. A
    # missing IV (NULL) is priced at DEFAULT_IV_ATM and the ticket says so in ``iv_basis``.
    raw_iv = signal.get("iv_atm")
    if raw_iv is None:
        iv_atm: float | None = DEFAULT_IV_ATM
        iv_basis = IV_BASIS_DEFAULT
    else:
        iv_atm = _finite_float(raw_iv)
        iv_basis = IV_BASIS_MEASURED
    if iv_atm is None or iv_atm <= 0:
        return None, "iv_atm not a finite positive number"
    max_pain = _finite_float(signal.get("max_pain"))

    direction = "short" if margin < 0 else "long"
    instrument = "put" if direction == "short" else "call"

    # Canonical pricing/sizing math — imported from options_recommender.
    strike = pick_strike(spot, direction, gamma_ctx, max_pain)
    expiry_iso, dte = pick_expiry(prediction.simulated_at, margin)
    entry_premium, target_premium, stop_premium = estimate_premium(
        spot, iv_atm, dte
    )
    # The pricing helpers return 0.0 for inputs they cannot price (a zero IV, say). A 0.0 strike or
    # premium is not a price, so the ticket is refused rather than stated at $0.00 (#1583).
    for name, value in (("strike", strike), ("entry_premium", entry_premium),
                        ("target_premium", target_premium), ("stop_premium", stop_premium)):
        f = _finite_float(value)
        if f is None or f <= 0:
            return None, f"{name} not a finite positive price"

    if direction == "short":
        invalidation_price = round(spot * (1 + INVALIDATION_SHORT_UP_PCT), 2)
    else:
        invalidation_price = round(spot * (1 - INVALIDATION_LONG_DOWN_PCT), 2)

    # Kelly sizing: fall back to a conservative sizing default when history is empty. Only a measured
    # backtest accuracy (a finite fraction in [0, 1] over at least one sample) is reported as the
    # ticket's confidence. With none, or a non-finite/out-of-range average (NaN, +/-Infinity), the
    # confidence is absent, not the sizing default and not a stated 0, and the ticket says so.
    measured = (
        accuracy_n > 0
        and isinstance(accuracy, (int, float))
        and math.isfinite(accuracy)
        and 0.0 <= accuracy <= 1.0
    )
    if measured:
        confidence: float | None = float(accuracy)
        sizing_confidence = confidence
        confidence_basis = CONFIDENCE_BASIS_BACKTEST
    else:
        confidence = None
        sizing_confidence = DEFAULT_CONFIDENCE_NO_HISTORY
        confidence_basis = CONFIDENCE_BASIS_DEFAULT
    kelly = compute_kelly_fraction(sizing_confidence)

    thesis = _build_thesis(
        prediction, victim, ticker, direction, invalidation_price, dte
    )

    ticket: dict[str, Any] = {
        "prediction_id": prediction.id,
        "ticker": ticker.lower(),
        "thesis": thesis,
        "direction": direction,
        "instrument": instrument,
        "strike": strike,
        "expiry": expiry_iso,
        "dte": dte,
        "entry_premium": entry_premium,
        "target_premium": target_premium,
        "stop_premium": stop_premium,
        "kelly_size": kelly,
        "invalidation_price": invalidation_price,
        "underlying_price": round(spot, 2),
        # The IV the premiums were priced at, and whether it was measured or the default.
        "iv_atm": round(iv_atm, 4),
        "iv_basis": iv_basis,
        "dealer_gamma_context": {
            "gamma_wall": gamma_ctx.get("gamma_wall") if gamma_ctx else None,
            "max_pain": max_pain,
            "flip_level": gamma_ctx.get("flip_level") if gamma_ctx else None,
            "put_wall": gamma_ctx.get("put_wall") if gamma_ctx else None,
            "call_wall": gamma_ctx.get("call_wall") if gamma_ctx else None,
            "regime": gamma_ctx.get("regime") if gamma_ctx else None,
        },
        "confidence": round(confidence, 4) if confidence is not None else None,
        "confidence_basis": confidence_basis,
        # kelly_size is the Kelly fraction of `confidence` when measured; otherwise the Kelly
        # fraction of DEFAULT_CONFIDENCE_NO_HISTORY, a sizing policy flagged by the same basis.
        "kelly_basis": confidence_basis,
        "margin_impact_pct": round(margin, 6),
        "shock_node": prediction.shock_node,
        "shock_type": prediction.shock_type,
        "flow_thesis": FLOW_THESIS_TAG,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    return ticket, None


# ── Journal writer ────────────────────────────────────────────────────────


def _get_default_model_version_id(engine: Engine) -> int | None:
    """Find the model_version_id to attach ticket journal entries to."""
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT id FROM model_registry
                    WHERE state = 'PRODUCTION'
                    ORDER BY id ASC
                    LIMIT 1
                    """
                )
            ).fetchone()
            if row:
                return int(row[0])
            row = conn.execute(
                text("SELECT id FROM model_registry ORDER BY id ASC LIMIT 1")
            ).fetchone()
            return int(row[0]) if row else None
    except Exception as exc:
        log.debug("model_registry lookup failed: {e}", e=str(exc))
        return None


def write_ticket_to_journal(
    engine: Engine,
    ticket: dict[str, Any],
    model_version_id: int | None = None,
) -> int | None:
    """Append a ticket to ``decision_journal``.

    The journal column ``state_confidence`` must be a number in [0, 1], so it keeps one; what it means is
    recorded next to it in ``contradiction_flags`` (the row's existing metadata): ``confidence_basis`` and
    ``kelly_basis`` are ``"backtest_accuracy"`` (a measured accuracy) or ``"default_no_history"`` (the
    sizing default, not a measurement). Rows written before these keys existed have neither: a reader
    must count a row with no basis as ``"unknown"`` (``journal_ticket_basis``), never as measured.

    Deliberate differences from the previous writer (``float(confidence or 0.5)`` clamped to [0, 1]),
    for the same ticket inputs:

    * a measured accuracy of exactly 0 journals ``(0.0, LOW)``; it used to journal ``(0.5, MEDIUM)``,
      because ``0 or 0.5`` replaced a measurement with a default;
    * an out-of-range accuracy such as 1.7 is not a measurement: it journals the sizing default
      ``(0.55, MEDIUM)`` with basis ``default_no_history``; it used to clamp to ``(1.0, HIGH)``;
    * a no-history ticket journals ``(0.55, MEDIUM)`` as before, now with basis ``default_no_history``,
      so it can be told apart from a measured 0.55.
    """
    try:
        from journal.log import DecisionJournal
    except Exception as exc:  # pragma: no cover — import guard
        log.warning("journal import failed: {e}", e=str(exc))
        return None

    mv_id = model_version_id or _get_default_model_version_id(engine)
    if mv_id is None:
        log.debug("journal skip: no model_version_id available")
        return None

    # The journal column needs a number: a ticket with no measured confidence is journaled at the
    # sizing default it was sized with, and its basis says so (see the docstring).
    stated = ticket.get("confidence")
    confidence = float(stated) if stated is not None else DEFAULT_CONFIDENCE_NO_HISTORY
    confidence = max(0.0, min(1.0, confidence))
    confidence_basis = ticket.get("confidence_basis") or JOURNAL_BASIS_UNKNOWN
    kelly_basis = ticket.get("kelly_basis") or JOURNAL_BASIS_UNKNOWN
    state_label = f"CONTAGION_{str(ticket.get('shock_type','')).upper()}"
    action = (
        f"{ticket['direction'].upper()} {ticket['instrument'].upper()} "
        f"{ticket['ticker'].upper()} {ticket['strike']} "
        f"exp {ticket['expiry']} kelly={ticket['kelly_size']}"
    )
    contradiction = {
        "flow_thesis": FLOW_THESIS_TAG,
        "prediction_id": ticket.get("prediction_id"),
        "shock_node": ticket.get("shock_node"),
        "shock_type": ticket.get("shock_type"),
        "margin_impact_pct": ticket.get("margin_impact_pct"),
        "dealer_gamma_context": ticket.get("dealer_gamma_context"),
        "confidence_basis": confidence_basis,
        "kelly_basis": kelly_basis,
        # Whether the premiums were priced on a measured IV or the default (#1583). Older rows have
        # no such key: read them as unknown, not measured.
        "iv_basis": ticket.get("iv_basis") or JOURNAL_BASIS_UNKNOWN,
        "iv_atm": ticket.get("iv_atm"),
    }

    try:
        journal = DecisionJournal(db_engine=engine)
        decision_id = journal.log_decision(
            model_version_id=mv_id,
            inferred_state=state_label,
            state_confidence=confidence,
            transition_probability=min(1.0, max(0.0, ticket.get("kelly_size", 0.0))),
            contradiction_flags=contradiction,
            grid_recommendation=action,
            baseline_recommendation="HOLD",
            action_taken=action,
            counterfactual=ticket.get("thesis", ""),
            operator_confidence=(
                "HIGH" if confidence >= 0.65
                else ("MEDIUM" if confidence >= 0.5 else "LOW")
            ),
        )
        return int(decision_id)
    except Exception as exc:
        log.warning(
            "journal write failed for ticket {p}/{t}: {e}",
            p=ticket.get("prediction_id"),
            t=ticket.get("ticker"),
            e=str(exc),
        )
        return None


# ── Public API ────────────────────────────────────────────────────────────


def generate_tickets_for_prediction(
    engine: Engine,
    prediction_id: int,
    journal: bool = True,
) -> list[dict[str, Any]]:
    """For each victim in a contagion prediction, emit a trade ticket."""
    prediction = _load_prediction(engine, prediction_id)
    if prediction is None:
        log.warning("contagion prediction {id} not found", id=prediction_id)
        return []

    accuracy, n = _load_contagion_accuracy(engine, prediction.shock_type)
    tickets: list[dict[str, Any]] = []
    skip_counts: dict[str, int] = {}

    for victim in prediction.ranked_impact:
        ticket, reason = _build_single_ticket(
            engine, prediction, victim, accuracy, n
        )
        if ticket is None:
            if reason:
                skip_counts[reason] = skip_counts.get(reason, 0) + 1
                log.debug("skip {t}: {r}", t=victim.get("id"), r=reason)
            continue
        if journal:
            jid = write_ticket_to_journal(engine, ticket)
            if jid is not None:
                ticket["journal_id"] = jid
        tickets.append(ticket)

    if skip_counts:
        log.info(
            "prediction {id}: {n} tickets, skips={s}",
            id=prediction_id,
            n=len(tickets),
            s=skip_counts,
        )
    return tickets


def generate_tickets_for_recent_predictions(
    engine: Engine,
    since_hours: int = 24,
    journal: bool = True,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """Scan ``contagion_predictions`` within the window and produce tickets."""
    rows = _load_recent_predictions(
        engine,
        since_hours=since_hours,
        limit=limit,
    )
    all_tickets: list[dict[str, Any]] = []
    for row in rows:
        all_tickets.extend(
            generate_tickets_for_prediction(engine, row.id, journal=journal)
        )
    log.info(
        "contagion→ticket scan: {n} tickets from {p} predictions in last {h}h",
        n=len(all_tickets),
        p=len(rows),
        h=since_hours,
    )
    return all_tickets


_PRODUCER_MODULE = "trading.contagion_to_ticket"


def finalize_ticket(
    engine: Engine,
    ticket_id: int | str,
    pnl: float,
    outcome: str,
    ticker: str,
    strategy: str = "contagion",
    signals_used: list[str] | None = None,
    duration_s: int = 0,
) -> None:
    """Mark a contagion ticket as closed and emit ``OptionsTradeOutcome``.

    The immutable decision journal forbids UPDATEs, so the "close" event
    is surfaced via the contracts layer rather than by mutating the
    original journal row. The handler on the other end
    (``contracts.handlers.trade_outcomes``) consumes this to nudge the
    contagion oracle model head's weight.

    Non-fatal: any emit failure is logged and swallowed.
    """
    try:
        from contracts.correlation import (
            get_current_correlation_id,
            new_correlation_id,
        )
        from contracts.emit import emit as _emit
        from contracts.schemas import OptionsTradeOutcome
    except Exception as exc:  # pragma: no cover — defensive import guard
        log.debug("contagion_to_ticket: contracts import failed: {e}", e=str(exc))
        return

    try:
        corr_id = get_current_correlation_id() or new_correlation_id()
    except Exception:
        return

    try:
        trade_id_int = int(ticket_id)
    except (TypeError, ValueError):
        # The OptionsTradeOutcome schema pins ``trade_id: int`` — use a
        # stable hash when the caller passes a string key.
        trade_id_int = abs(hash(str(ticket_id))) % (10**9)

    signal_mix: dict[str, float] = {}
    for tag in signals_used or []:
        if not tag:
            continue
        signal_mix[str(tag)] = signal_mix.get(str(tag), 0.0) + 1.0
    # Normalise so the mix sums to ~1 without being mathematically brittle
    total = sum(signal_mix.values())
    if total > 0:
        signal_mix = {k: v / total for k, v in signal_mix.items()}

    hit_levels = {
        "pnl_positive": bool(pnl > 0),
        "closed": True,
        outcome.upper(): True,
    }

    from decimal import Decimal

    try:
        pnl_decimal = Decimal(str(float(pnl)))
    except Exception:
        pnl_decimal = Decimal("0")

    try:
        _emit(
            OptionsTradeOutcome(
                producer_module=_PRODUCER_MODULE,
                correlation_id=corr_id,
                trade_id=trade_id_int,
                ticker=str(ticker).upper(),
                strategy=str(strategy),
                pnl=pnl_decimal,
                signal_mix=signal_mix,
                hit_levels=hit_levels,
                duration_s=int(duration_s),
            )
        )
    except Exception as exc:  # non-fatal per SYNTH-C contract
        log.debug(
            "contagion_to_ticket finalize emit failed for {i}: {e}",
            i=ticket_id, e=str(exc),
        )


__all__ = [
    "generate_tickets_for_prediction",
    "generate_tickets_for_recent_predictions",
    "write_ticket_to_journal",
    "finalize_ticket",
    # Re-exported canonical helpers for backward compatibility.
    "compute_kelly_fraction",
    "pick_strike",
    "pick_expiry",
    "estimate_premium",
    # Tunables used by callers / tests.
    "FLOW_THESIS_TAG",
    "MAX_KELLY_PER_TICKET",
    "MIN_ABS_MARGIN_IMPACT",
    "MIN_DTE",
    "DTE_SCALE_BY_IMPACT",
]
