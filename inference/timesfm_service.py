"""
GRID — TimesFM Forecasting Service.

Zero-shot time-series forecasting using Google's TimesFM 2.5 (200M params).
Runs on the local 3090 GPU.  Provides:
  - Batch forecasting of all resolved signals
  - Quantile bands (10th–90th percentile) for probabilistic scoring
  - Per-signal forecast caching with configurable TTL
  - Integration point for thesis_scorer (forward-looking signal inputs)

Architecture:
  resolved_series (DB) → extract → TimesFM → one stored edition (DB)
  thesis_scorer reads the latest edition for forward-looking model inputs.

A full run stores one edition: every forecast it made, the method, model and
context length behind them, and a reason for each feature it could not forecast,
in one transaction. Readers use one edition of INPUT_METHOD and nothing else, so
numbers from two methods, or from a run that failed halfway, never mix. The older
``signal_forecasts`` table is no longer written or read; its rows are history.
"""

from __future__ import annotations

import json
import time as _time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

import numpy as np
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from store.pit import PITStore

# ── Constants ─────────────────────────────────────────────────────────

MODEL_REPO = "google/timesfm-2.5-200m-pytorch"

# What an edition is made of. Changing the reading rule needs a new INPUT_METHOD.
INPUT_METHOD = "pit-latest-daily/1"  # one unretracted finite value per day
MODEL_VERSION = f"v2.5:{MODEL_REPO}"
DEFAULT_CONTEXT = 512       # days; the same as TIMESFM_CONTEXT_LENGTH, whose caller shares the model
DEFAULT_HORIZON = 30        # days ahead; the horizon the thesis scorer reports

DEFAULT_BATCH_SIZE = 32     # per-core batch size
MIN_SERIES_LENGTH = 64      # skip signals shorter than this
EXTRACT_BATCH_FEATURES = 50  # features per point-in-time read (bounds memory)
FORECAST_TTL_HOURS = 4      # a newer edition than this is not repeated
STALE_FORECAST_HOURS = 24   # an older edition is not used

# Process-scoped breaker for fatal CUDA-kernel mismatch ("no kernel image is
# available for execution on the device"). This means the installed PyTorch
# wheel was built for a different compute capability than the host GPU —
# every subsequent forecast will hit the same wall. Flip once, log a single
# actionable ERROR, then return empty silently for the rest of the process.
_CUDA_KERNEL_BREAKER: bool = False


# ── Forecast result (immutable) ──────────────────────────────────────

@dataclass(frozen=True)
class SignalForecast:
    """Immutable forecast output for one signal."""
    feature_id: int
    feature_name: str
    horizon: int
    point_forecast: tuple[float, ...]          # (horizon,)
    quantile_10: tuple[float, ...]             # pessimistic
    quantile_50: tuple[float, ...]             # median
    quantile_90: tuple[float, ...]             # optimistic
    last_observed: float                       # final input value
    last_obs_date: str                         # ISO date
    forecast_start_date: str                   # first forecast date
    direction: str                             # UP / DOWN / FLAT
    expected_move_pct: float                   # median endpoint vs last
    confidence_band_pct: float                 # (q90 - q10) / q50 width
    generated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


@dataclass(frozen=True)
class SignalInputs:
    """What one run read: the usable series, and why the others are missing."""
    signals: list[dict[str, Any]]
    withheld: dict[str, str]                   # feature name -> reason
    eligible: int
    nonfinite: int                             # NaN or infinite values left out
    as_of: date
    read_started_at: datetime
    read_finished_at: datetime
    read_batches: int


# ── Model loader (shared pool) ───────────────────────────────────────


def _load_model(
    context: int = DEFAULT_CONTEXT,
    horizon: int = DEFAULT_HORIZON,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> Any:
    """Return the shared TimesFM model, only if it is the one asked for.

    The pool (timeseries._model_pool) keeps whatever its first caller loaded, or
    a fallback model. Either would change the forecasts without a trace, so a
    different model or context length is refused.
    """
    from timeseries._model_pool import get_timesfm_model, loaded_context_length

    model, version = get_timesfm_model(
        context_len=context,
        horizon_len=horizon,
        batch_size=batch_size,
    )
    loaded = loaded_context_length()
    if version != MODEL_VERSION or loaded != context:
        raise RuntimeError(
            f"TimesFM pool holds {version} with context {loaded}; "
            f"signal forecasts need {MODEL_VERSION} with context {context}"
        )
    return model


# ── Data extraction ──────────────────────────────────────────────────

def _extract_signals(
    engine: Engine,
    feature_ids: list[int] | None = None,
    min_length: int = MIN_SERIES_LENGTH,
) -> SignalInputs:
    """Read one value per day for each signal, as GRID holds it now.

    Reads through ``PITStore.get_pit`` (LATEST_AS_OF, today in UTC), so each
    obs_date contributes exactly one observation: its newest stored version
    that is not retracted. ``resolved_series`` holds one row per pull of a
    day. Until 2026-12-30 this function returned all of them, retracted rows
    included, so TimesFM read every re-pull as one more day of history.

    NaN and infinite values are left out and counted. A series with fewer than
    ``min_length`` remaining days is withheld with its reason.

    This is a current read, not a historical replay. The batches run one after
    another on their own connections, so the result carries the first and last
    read times instead of claiming one instant.
    """
    started = datetime.now(timezone.utc)
    with engine.connect() as conn:
        if feature_ids is not None:
            features = conn.execute(text("""
                SELECT id, name, family FROM feature_registry
                WHERE id = ANY(:ids) ORDER BY id
            """), {"ids": feature_ids}).fetchall()
        else:
            features = conn.execute(text("""
                SELECT id, name, family FROM feature_registry
                WHERE model_eligible = true ORDER BY id
            """)).fetchall()

    pit = PITStore(engine)
    signals: list[dict[str, Any]] = []
    withheld: dict[str, str] = {}
    nonfinite = batches = 0
    for start in range(0, len(features), EXTRACT_BATCH_FEATURES):
        batch = features[start:start + EXTRACT_BATCH_FEATURES]
        frame = pit.get_pit([int(f[0]) for f in batch], started.date(), "LATEST_AS_OF")
        batches += 1
        finite = np.isfinite(frame["value"].astype(float))
        nonfinite += int((~finite).sum())
        frame = frame[finite].sort_values(["feature_id", "obs_date"])
        series = {int(fid): g for fid, g in frame.groupby("feature_id")}
        for fid, name, family in batch:
            rows = series.get(int(fid))
            days = 0 if rows is None else len(rows)
            if rows is None or days < min_length:
                withheld[name] = f"{days} usable days, {min_length} needed"
                continue
            signals.append({
                "feature_id": int(fid),
                "name": name,
                "family": family,
                "dates": rows["obs_date"].tolist(),
                "values": rows["value"].astype(float).tolist(),
            })

    log.info("Extracted {n} signals (≥{min} days) for forecasting; {w} withheld, {x} non-finite values left out",
             n=len(signals), min=min_length, w=len(withheld), x=nonfinite)
    return SignalInputs(
        signals=signals, withheld=withheld, eligible=len(features), nonfinite=nonfinite,
        as_of=started.date(), read_started_at=started,
        read_finished_at=datetime.now(timezone.utc), read_batches=batches,
    )


# ── Core forecasting ─────────────────────────────────────────────────

def forecast_signals(
    engine: Engine,
    feature_ids: list[int] | None = None,
    horizon: int = DEFAULT_HORIZON,
    context: int = DEFAULT_CONTEXT,
    force: bool = False,
) -> list[SignalForecast]:
    """Run TimesFM on extracted signals and return forecasts.

    Args:
        engine: SQLAlchemy engine.
        feature_ids: Specific features to forecast (None = all eligible).
        horizon: Forecast steps ahead.
        context: Input context window.
        force: Re-forecast even if a recent edition exists.

    Only a full run at the default horizon and context is stored, as one new
    edition. Any other call returns its forecasts and stores nothing, so it
    cannot change what the thesis scorer reads.

    Returns:
        List of SignalForecast objects.
    """
    global _CUDA_KERNEL_BREAKER
    if _CUDA_KERNEL_BREAKER:
        log.debug("TimesFM: CUDA kernel breaker tripped — skipping forecast")
        return []

    stored = feature_ids is None and horizon == DEFAULT_HORIZON and context == DEFAULT_CONTEXT
    if stored and not force and _has_fresh_edition(engine):
        log.info("The latest forecast edition is fresh — nothing to do")
        return []

    model = _load_model(context=context, horizon=horizon)
    inputs_read = _extract_signals(engine, feature_ids=feature_ids)
    signals = inputs_read.signals
    withheld = dict(inputs_read.withheld)

    if not signals:
        log.warning("No signals to forecast")
        if stored and inputs_read.eligible:
            _save_edition(engine, [], inputs_read, withheld)
        return []

    # Prepare batch input
    inputs = []
    for sig in signals:
        arr = np.array(sig["values"], dtype=np.float64)
        # Use last `context` values if series is longer
        if len(arr) > context:
            arr = arr[-context:]
        inputs.append(arr)

    log.info("Forecasting {n} signals, horizon={h}, context={c}",
             n=len(inputs), h=horizon, c=context)

    t0 = _time.time()
    try:
        point_fc, quantile_fc = model.forecast(horizon=horizon, inputs=inputs)
    except Exception as exc:
        err_str = str(exc)
        # Fatal CUDA kernel mismatch: PyTorch build incompatible with the
        # host GPU's compute capability. Every subsequent call will fail
        # identically — flip a process-wide breaker so we surface ONE
        # actionable line instead of burning ERROR rows every cycle.
        if (
            "no kernel image is available" in err_str
            or "cudaErrorNoKernelImageForDevice" in err_str
        ):
            if not _CUDA_KERNEL_BREAKER:
                _CUDA_KERNEL_BREAKER = True
                log.error(
                    "TimesFM: CUDA kernel mismatch — installed torch wheel "
                    "is not built for this GPU's compute capability. "
                    "Operator must reinstall torch with matching CUDA "
                    "arch (see inference/timesfm_service.py). Disabling "
                    "TimesFM for the rest of this process to avoid log "
                    "flood. Original: {e}",
                    e=err_str[:200],
                )
            return []
        log.error("TimesFM forecast failed: {e}", e=err_str)
        raise
    elapsed = _time.time() - t0
    log.info("TimesFM inference done in {t:.1f}s ({n} signals)",
             t=elapsed, n=len(inputs))

    # Build forecast objects
    forecasts: list[SignalForecast] = []
    for i, sig in enumerate(signals):
        point = point_fc[i]            # shape: (horizon,)
        quants = quantile_fc[i]        # shape: (horizon, 10) — [mean, q10..q90]

        q10 = quants[:, 1] if quants.ndim == 2 else point
        q50 = quants[:, 5] if quants.ndim == 2 else point
        q90 = quants[:, 9] if quants.ndim == 2 else point

        if not all(np.isfinite(a).all() for a in (point, q10, q50, q90)):
            withheld[sig["name"]] = "the model returned a non-finite forecast"
            continue

        last_val = sig["values"][-1]
        last_date = sig["dates"][-1]
        median_endpoint = float(q50[-1])

        # Direction and move
        if last_val != 0:
            move_pct = (median_endpoint - last_val) / abs(last_val) * 100
        else:
            move_pct = 0.0

        if move_pct > 1.0:
            direction = "UP"
        elif move_pct < -1.0:
            direction = "DOWN"
        else:
            direction = "FLAT"

        # Confidence band width at endpoint
        q10_end = float(q10[-1])
        q90_end = float(q90[-1])
        if abs(median_endpoint) > 1e-10:
            band_pct = (q90_end - q10_end) / abs(median_endpoint) * 100
        else:
            band_pct = 0.0

        fc = SignalForecast(
            feature_id=sig["feature_id"],
            feature_name=sig["name"],
            horizon=horizon,
            point_forecast=tuple(float(x) for x in point),
            quantile_10=tuple(float(x) for x in q10),
            quantile_50=tuple(float(x) for x in q50),
            quantile_90=tuple(float(x) for x in q90),
            last_observed=last_val,
            last_obs_date=str(last_date),
            forecast_start_date=str(last_date),
            direction=direction,
            expected_move_pct=round(move_pct, 2),
            confidence_band_pct=round(band_pct, 2),
        )
        forecasts.append(fc)

    if stored:
        _save_edition(engine, forecasts, inputs_read, withheld)

    return forecasts


# ── Persistence ──────────────────────────────────────────────────────

_EDITION_KEY = {
    "method": INPUT_METHOD, "model": MODEL_VERSION,
    "context": DEFAULT_CONTEXT, "horizon": DEFAULT_HORIZON,
}


def _current_edition(conn: Connection, max_age_hours: int) -> dict[str, Any] | None:
    """The current method's edition with the newest inputs, None when too old.

    Two runs can finish out of order, so editions rank and age by when they
    started reading, not by when they were stored. Times after now are refused.
    """
    row = conn.execute(text("""
        SELECT id, generated_at, input_as_of, read_started_at, read_finished_at,
               EXTRACT(EPOCH FROM NOW() - read_started_at) / 3600, withheld,
               eligible_features, forecast_features
        FROM signal_forecast_editions
        WHERE input_method = :method AND model_version = :model
          AND context_length = :context AND horizon = :horizon
          AND read_started_at > NOW() - make_interval(hours => :max_age)
          AND read_finished_at <= NOW() AND generated_at <= NOW()
        ORDER BY read_started_at DESC, id DESC LIMIT 1
    """), {**_EDITION_KEY, "max_age": max_age_hours}).fetchone()
    if row is None:
        return None
    return {
        "id": row[0], "generated_at": row[1], "input_as_of": row[2],
        "read_started_at": row[3], "read_finished_at": row[4],
        "age_hours": float(row[5]), "withheld": row[6],
        "eligible_features": row[7], "forecast_features": row[8],
    }


def _has_fresh_edition(engine: Engine) -> bool:
    with engine.connect() as conn:
        return _current_edition(conn, FORECAST_TTL_HOURS) is not None


def _save_edition(
    engine: Engine,
    forecasts: list[SignalForecast],
    inputs: SignalInputs,
    withheld: dict[str, str],
) -> int:
    """Store one run whole: the edition row and all its forecasts, or nothing."""
    with engine.begin() as conn:
        edition_id = conn.execute(text("""
            INSERT INTO signal_forecast_editions
                (input_method, model_version, context_length, horizon, input_as_of,
                 read_started_at, read_finished_at, read_batches,
                 eligible_features, forecast_features, nonfinite_inputs, withheld)
            VALUES
                (:method, :model, :context, :horizon, :as_of,
                 :started, :finished, :batches,
                 :eligible, :forecasted, :nonfinite, CAST(:withheld AS jsonb))
            RETURNING id
        """), {
            **_EDITION_KEY,
            "as_of": inputs.as_of,
            "started": inputs.read_started_at,
            "finished": inputs.read_finished_at,
            "batches": inputs.read_batches,
            "eligible": inputs.eligible,
            "forecasted": len(forecasts),
            "nonfinite": inputs.nonfinite,
            "withheld": json.dumps(withheld),
        }).scalar_one()
        if forecasts:
            conn.execute(text("""
                INSERT INTO signal_forecast_edition_values
                    (edition_id, feature_id, feature_name,
                     point_forecast, quantile_10, quantile_50, quantile_90,
                     last_observed, last_obs_date,
                     direction, expected_move_pct, confidence_band_pct)
                VALUES
                    (:edition, :fid, :fname,
                     :point, :q10, :q50, :q90,
                     :last_val, :last_date,
                     :direction, :move_pct, :band_pct)
            """), [{
                "edition": edition_id,
                "fid": fc.feature_id,
                "fname": fc.feature_name,
                "point": list(fc.point_forecast),
                "q10": list(fc.quantile_10),
                "q50": list(fc.quantile_50),
                "q90": list(fc.quantile_90),
                "last_val": fc.last_observed,
                "last_date": fc.last_obs_date,
                "direction": fc.direction,
                "move_pct": fc.expected_move_pct,
                "band_pct": fc.confidence_band_pct,
            } for fc in forecasts])

    log.info("Saved forecast edition {e}: {n} forecasts, {w} features withheld",
             e=edition_id, n=len(forecasts), w=len(withheld))
    return edition_id


# ── Query helpers (for thesis_scorer integration) ────────────────────

# Every reader below takes its rows from one edition of the current method and
# only for features that are still model-eligible.

def get_forecast(engine: Engine, feature_name: str) -> dict[str, Any] | None:
    """The current forecast for a named feature, or None when there is none."""
    with engine.connect() as conn:
        edition = _current_edition(conn, STALE_FORECAST_HOURS)
        if edition is None:
            return None
        row = conn.execute(text("""
            SELECT v.feature_id, v.feature_name,
                   v.point_forecast, v.quantile_10, v.quantile_50, v.quantile_90,
                   v.last_observed, v.last_obs_date,
                   v.direction, v.expected_move_pct, v.confidence_band_pct
            FROM signal_forecast_edition_values v
            JOIN feature_registry fr ON fr.id = v.feature_id
            WHERE v.edition_id = :edition AND v.feature_name = :name
              AND fr.model_eligible = true
        """), {"edition": edition["id"], "name": feature_name}).fetchone()

    if row is None:
        return None
    return {
        "feature_id": row[0],
        "feature_name": row[1],
        "horizon": DEFAULT_HORIZON,
        "point_forecast": row[2],
        "quantile_10": row[3],
        "quantile_50": row[4],
        "quantile_90": row[5],
        "last_observed": row[6],
        "last_obs_date": str(row[7]),
        "direction": row[8],
        "expected_move_pct": row[9],
        "confidence_band_pct": row[10],
        "edition_id": edition["id"],
        "age_hours": round(edition["age_hours"], 1),
    }


def get_forecasts_by_family(
    engine: Engine,
    family: str,
) -> list[dict[str, Any]]:
    """The current forecasts for a feature family (e.g., 'equity', 'macro')."""
    with engine.connect() as conn:
        edition = _current_edition(conn, STALE_FORECAST_HOURS)
        if edition is None:
            return []
        rows = conn.execute(text("""
            SELECT v.feature_name, v.direction, v.expected_move_pct, v.confidence_band_pct
            FROM signal_forecast_edition_values v
            JOIN feature_registry fr ON fr.id = v.feature_id
            WHERE v.edition_id = :edition AND fr.family = :family
              AND fr.model_eligible = true
            ORDER BY ABS(v.expected_move_pct) DESC
        """), {"edition": edition["id"], "family": family}).fetchall()

    return [
        {
            "feature_name": r[0],
            "direction": r[1],
            "expected_move_pct": r[2],
            "confidence_band_pct": r[3],
            "generated_at": str(edition["generated_at"]),
        }
        for r in rows
    ]


def get_forecast_summary(engine: Engine) -> dict[str, Any]:
    """Aggregate forecast statistics across all signals of one edition.

    Returns a summary useful for the thesis scorer:
    - How many signals are forecasted UP / DOWN / FLAT
    - Average expected move by family
    - Overall market direction from signal consensus
    - ``without_forecast``: each eligible feature that has none, and why
    - ``partial``: True when any eligible feature has none

    With no usable edition, ``total_forecasted`` is 0, the percentages are None
    and the consensus is UNKNOWN. The thesis scorer reports that as "no data".
    """
    with engine.connect() as conn:
        edition = _current_edition(conn, STALE_FORECAST_HOURS)
        rows = [] if edition is None else conn.execute(text("""
            SELECT fr.name, fr.family, v.direction, v.expected_move_pct, v.confidence_band_pct
            FROM feature_registry fr
            LEFT JOIN signal_forecast_edition_values v
              ON v.feature_id = fr.id AND v.edition_id = :edition
            WHERE fr.model_eligible = true
        """), {"edition": edition["id"]}).fetchall()

    votes = [r for r in rows if r[2] is not None]
    reasons = edition["withheld"] if edition else {}
    without = {r[0]: reasons.get(r[0], "not in the latest run") for r in rows if r[2] is None}

    direction_counts: dict[str, dict[str, Any]] = {}
    for direction in ("UP", "DOWN", "FLAT"):
        group = [r for r in votes if r[2] == direction]
        if group:
            direction_counts[direction] = {
                "count": len(group),
                "avg_move": round(sum(r[3] for r in group) / len(group), 2),
                "avg_band": round(sum(r[4] for r in group) / len(group), 2),
            }

    families: dict[str, dict[str, Any]] = {}
    for _name, family, direction, move, _band in votes:
        fam = families.setdefault(family, {"UP": 0, "DOWN": 0, "FLAT": 0, "net_move": 0.0})
        fam[direction] += 1
        fam["net_move"] += move
    for fam in families.values():
        fam["net_move"] = round(fam["net_move"] / (fam["UP"] + fam["DOWN"] + fam["FLAT"]), 2)

    total = len(votes)
    up_pct = down_pct = None
    consensus = "UNKNOWN"
    if total:
        up_pct = direction_counts.get("UP", {}).get("count", 0) / total * 100
        down_pct = direction_counts.get("DOWN", {}).get("count", 0) / total * 100
        consensus = "BULLISH" if up_pct > 60 else "BEARISH" if down_pct > 60 else "MIXED"

    return {
        "total_forecasted": total,
        "direction_counts": direction_counts,
        "consensus": consensus,
        "up_pct": None if up_pct is None else round(up_pct, 1),
        "down_pct": None if down_pct is None else round(down_pct, 1),
        "families": families,
        "eligible": len(rows),
        "without_forecast": without,
        "partial": bool(without),
        "edition": None if edition is None else {
            "id": edition["id"],
            **_EDITION_KEY,
            "eligible_features": edition["eligible_features"],
            "forecast_features": edition["forecast_features"],
            "withheld_features": len(edition["withheld"]),
            "age_hours": round(edition["age_hours"], 1),
            "input_as_of": edition["input_as_of"].isoformat(),
            "read_started_at": edition["read_started_at"].isoformat(),
            "read_finished_at": edition["read_finished_at"].isoformat(),
            "generated_at": edition["generated_at"].isoformat(),
        },
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
