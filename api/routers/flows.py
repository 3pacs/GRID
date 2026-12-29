"""Sector flow analysis API — serves the sector map with live data."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import threading
import time
from datetime import date, datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends
from loguru import logger as log
from sqlalchemy import text

from api.auth import require_auth
from store.availability import measured_or_none
from store.institutional_holdings import REPORTED_HOLDINGS
from store.options_age import RECENT_DAILY_SIGNALS, options_day_status, options_window
from store.options_provenance import visible_sql
from api.dependencies import get_db_engine
from utils.ttl_cache import TTLCache

router = APIRouter(prefix="/api/v1/flows", tags=["flows"])


def _today() -> date:
    """Host-local calendar day the flows reads use (``date.today()``, unchanged).

    One module-level seam: tests pin a day with
    ``monkeypatch.setattr(flows, "_today", lambda: day)`` instead of swapping
    ``datetime.date`` process-wide (review 2026-10-20, Judgement 4).
    """
    return date.today()


def _utc_today() -> date:
    """Today's UTC date: the ``as_of`` of the ETF flow read (one clock, owner decision Q4).

    A seam like ``_today``: tests pin it with ``monkeypatch.setattr``.
    """
    return datetime.now(timezone.utc).date()


def _read_etf_flow_5d(engine: Any, etf_ticker: str) -> tuple[float | None, str | None, str]:
    """The sector ETF's latest 5d value held today: (value, its session date, its unit).

    ``store.etf_flow_windows.read_etf_flow_span`` over one week (Q2: the
    latest 5d value, never a sum of overlapping 5d windows), on the New York
    session calendar and the UTC date (Q4). Unsigned dollar volume in USD.
    """
    from store.etf_flow_windows import UNITS, read_etf_flow_span, sessions_in_span

    as_of = _utc_today()
    if not etf_ticker:
        return None, None, UNITS["5d"]
    with engine.connect() as conn:
        span = read_etf_flow_span(conn, as_of=as_of, sessions=sessions_in_span(as_of, 7), tickers=[etf_ticker])
    held = span.latest.get(etf_ticker)
    if held is None:
        return None, None, span.unit
    return held.value, held.obs_date.isoformat(), span.unit


def _recent_options_map(engine: Any, as_of: date | None = None) -> dict[str, dict[str, Any]]:
    """Each ticker's newest options day on or before ``as_of``, if recent, with that day as ``as_of``.

    Cached for every viewer, so never a Schwab day.
    """
    with engine.connect() as conn:
        rows = conn.execute(visible_sql(
            "SELECT ticker, put_call_ratio, iv_atm, max_pain, spot_price, total_oi, signal_date "
            "FROM " + RECENT_DAILY_SIGNALS + " ods"
        ), options_window(as_of)).fetchall()
    return {
        r[0]: {"pcr": measured_or_none(r[1]), "iv": measured_or_none(r[2]), "max_pain": measured_or_none(r[3]),
               "spot": measured_or_none(r[4]), "oi": r[5], "as_of": str(r[6])}
        for r in rows
    }


def _current_options(options: dict[str, Any] | None) -> dict[str, Any] | None:
    """``options`` while its day is still current, else None (also for a copy saved without a day)."""
    return options if options and options_day_status(options.get("as_of")) == "ok" else None


def _without_old_options(payload: dict[str, Any]) -> dict[str, Any]:
    """A cached sector payload with the options readings that aged out since it was built removed.

    Takes the sector list and one sector's detail. The cached object is shared, so it is copied, not changed.
    """
    def current(group: dict[str, Any]) -> dict[str, Any]:
        out = dict(group)
        if group.get("etf_options"):
            out["etf_options"] = _current_options(group["etf_options"])
        if group.get("actors"):
            out["actors"] = [
                {**a, "options": None, **({"options_signal": None} if "options_signal" in a else {})}
                if a.get("options") and _current_options(a["options"]) is None else a
                for a in group["actors"]
            ]
        return out

    fresh = current(payload)
    for key in ("sectors", "subsectors"):
        if payload.get(key):
            fresh[key] = {name: current(group) for name, group in payload[key].items()}
    return fresh


# Tables each provenance-carrying endpoint actually reads (see
# docs/flows_provenance_contract.md). Provenance describes materialization
# state of these tables, not the truth of the values served.
_PROV_SECTORS = ("options_daily_signals",)
_PROV_SECTOR_DETAIL = (
    "insider_trades", "congressional_trades", "dark_pool_weekly", "etf_flows",
    "options_daily_signals",
)
_PROV_SANKEY = ("capital_flow_snapshots", "options_daily_signals")
_PROV_MONEY_MAP = ("signal_sources", "options_daily_signals")
_PROV_COMPANY = ("signal_sources",)
_PROV_JUNCTION_POINTS = ("junction_point_readings",)


def _provenance(tables: tuple[str, ...]) -> dict[str, Any]:
    """Read-only provenance envelope; never raises (see store.materialization_provenance)."""
    from store.materialization_provenance import endpoint_provenance

    try:
        return endpoint_provenance(get_db_engine(), tables)
    except Exception as exc:  # noqa: BLE001 - the envelope must not break the endpoint
        log.warning("Flows: provenance unavailable: {e}", e=str(exc))
        return {
            **{t: {"table": t, "unavailable": True, "reason": f"error:{type(exc).__name__}"} for t in tables},
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }


def _with_provenance(payload: dict[str, Any], tables: tuple[str, ...]) -> dict[str, Any]:
    """Shallow copy of ``payload`` plus ``provenance``; cached payloads stay untouched."""
    out = dict(payload)
    out["provenance"] = _provenance(tables)
    return out


_SECTOR_CACHE_TTL: float = 300.0  # 5 minutes — "fresh" window
_sector_cache: TTLCache = TTLCache(ttl=_SECTOR_CACHE_TTL, max_size=5)

# Stale-while-revalidate tier: holds the last successfully computed payload
# well past the fresh TTL so a request never blocks on the full computation
# (measured 40s cold / 20ms warm — AGENTS.md 2026-05-30). ``_sector_warm_loop``
# keeps both tiers populated from a background thread; the request path only
# ever reads from cache and never runs the computation inline.
_SECTOR_STALE_TTL: float = 21600.0  # 6 hours
_sector_stale_cache: TTLCache = TTLCache(ttl=_SECTOR_STALE_TTL, max_size=5)
_SECTOR_CACHE_KEY = "sectors"

# Persists the last good payload to analytical_snapshots (store/snapshots.py)
# so a freshly restarted process can seed the stale tier immediately instead
# of serving {"unavailable": True} until the warm loop's first cycle
# finishes (~70s cold — see AGENTS.md 2026-09-11 deploy-restart timeline).
_SECTOR_SNAPSHOT_CATEGORY = "sector_flows"

# Warm cycles run every ~240s, so persisting unconditionally would add ~360
# rows/day forever (#454 review). Bound growth two ways: skip the write
# entirely when the sector data hasn't changed (see `_hash_sectors_payload`),
# and cap the table at this many rows per category as a backstop via
# AnalyticalSnapshotStore's retention parameter.
_SECTOR_SNAPSHOT_RETENTION = 50
_last_persisted_sectors_hash: str | None = None

_sector_warm_lock = threading.Lock()
_sector_warm_thread_started = False

# The sector detail's z-scores and latest values come from one live feature snapshot plus a 504-day feature
# matrix for EVERY model-eligible feature. They do not depend on the sector, yet every
# /sectors/{name}/detail request rebuilt them inline, so the first view of a sector page could run past
# Cloudflare's ~100 s limit (observed 2026-11-27: a 524, no completed detail request in the journal for
# 72 h). Same pattern as the sector list: a background warm computes them, the request path only reads the
# fresh tier, then the stale tier, and never computes them inline.
_FEATURE_MAPS_TTL: float = 300.0
_FEATURE_MAPS_STALE_TTL: float = 21600.0
_FEATURE_MAPS_KEY = "feature_maps"
_feature_maps_cache: TTLCache = TTLCache(ttl=_FEATURE_MAPS_TTL, max_size=1)
_feature_maps_stale_cache: TTLCache = TTLCache(ttl=_FEATURE_MAPS_STALE_TTL, max_size=1)

# Narrative LLM calls are expensive (1-5s). Cache per-sector for 1 hour so
# sector-dive requests don't pay the ollama round-trip on every pageview.
_SECTOR_NARRATIVE_TTL: float = 3600.0
_sector_narrative_cache: TTLCache = TTLCache(ttl=_SECTOR_NARRATIVE_TTL, max_size=32)

# The rest of the sector detail (price, options and activity reads, the
# connection graph, the narrative's model call) still ran inside the request
# after the feature maps moved out, and still passed Cloudflare's ~100 s limit
# (2026-11-27: two HTTP 524s on Technology). The request now only reads the last
# computed copy and says how old it is; a background thread computes the next
# one, at most one per sector at a time.
_SECTOR_DETAIL_TTL: float = 300.0  # older than this, the next request starts a refresh
_SECTOR_DETAIL_STALE_TTL: float = 21600.0  # older than this, a copy is not served at all
_SECTOR_DETAIL_RETRY_SECONDS: float = 30.0  # after a failed or incomplete computation
# sector -> {"payload", "complete", "at" (epoch seconds), "fresh_for" (seconds), "features_at" (epoch seconds
# the copy's z-scores were computed, None when it has none)}. A copy lives no longer than its z-scores may.
_sector_detail_copies: TTLCache = TTLCache(ttl=_SECTOR_DETAIL_STALE_TTL, max_size=32)
# sector -> True while a failed computation is too recent to try again
_sector_detail_failed: TTLCache = TTLCache(ttl=_SECTOR_DETAIL_RETRY_SECONDS, max_size=32)
_sector_detail_lock = threading.Lock()
_sector_detail_running: set[str] = set()


def _compute_sectors_payload() -> dict[str, Any]:
    """Build the full sector map with live z-scores for each actor's features.

    This is the expensive path (~40s cold per AGENTS.md 2026-05-30, driven
    mostly by the batched price/z-score DB work below). It must never be
    called directly from the request handler — only from the background
    warm loop — so a cold cache can never block a request.
    """
    from analysis.sector_map import SECTOR_MAP, get_actor_influence

    engine = get_db_engine()

    # Collect only features referenced by the sector map
    needed_features: set[str] = set()
    for sn in SECTOR_MAP:
        for actor in get_actor_influence(sn):
            needed_features.update(actor.get("features", []))

    # Get all z-scores from the signal snapshot
    z_map: dict[str, float] = {}
    val_map: dict[str, float] = {}
    try:
        from api.dependencies import get_pit_store
        from datetime import timedelta

        pit = get_pit_store()

        with engine.connect() as conn:
            feat_rows = conn.execute(text(
                "SELECT id, name FROM feature_registry WHERE model_eligible = TRUE"
            )).fetchall()
        name_to_id = {r[1]: r[0] for r in feat_rows}

        # Only fetch features the sector map actually uses
        feature_ids = [name_to_id[n] for n in needed_features if n in name_to_id]

        if feature_ids:
            today = _today()
            hist = pit.get_feature_matrix(
                feature_ids=feature_ids,
                start_date=today - timedelta(days=504),
                end_date=today, as_of_date=today,
                vintage_policy="LATEST_AS_OF",
            )
            if hist is not None and len(hist) > 20:
                means = hist.mean()
                stds = hist.std().replace(0, 1)
                last = hist.ffill().iloc[-1]
                id_to_name = {r[0]: r[1] for r in feat_rows}
                for col in hist.columns:
                    name = id_to_name.get(col)
                    if name:
                        z = (last[col] - means[col]) / stds[col]
                        if not math.isnan(z):
                            z_map[name] = round(float(z), 3)
                            val_map[name] = float(last[col])
    except Exception as exc:
        log.warning("Flow z-score computation failed: {e}", e=str(exc))

    # Get options data
    opts_map: dict[str, dict] = {}
    try:
        opts_map = _recent_options_map(engine)
    except Exception as exc:
        log.debug("Flows: options data query failed: {e}", e=str(exc))

    # ── Batch-fetch latest prices + 30d changes from raw_series ──
    # Collect all tickers from sector map
    all_tickers: set[str] = set()
    for sn, sd in SECTOR_MAP.items():
        # Include the sector ETF itself
        etf = sd.get("etf")
        if etf:
            all_tickers.add(etf)
        for sub in sd.get("subsectors", {}).values():
            for a in sub.get("actors", []):
                t = a.get("ticker")
                if t:
                    all_tickers.add(t)

    price_map: dict[str, float] = {}
    change_30d_map: dict[str, float] = {}
    try:
        from datetime import timedelta
        today = _today()
        d30 = today - timedelta(days=30)
        # Bound the "latest price" scan too — without this, DISTINCT ON
        # over series_id IN (...) has to sort the *entire* history of every
        # matching series. 180 days is generous slack for even slow-updating
        # sources while keeping the query index-friendly.
        lookback = today - timedelta(days=180)

        if all_tickers:
            # Two possible series_id spellings per ticker (plain equities vs
            # the "-USD" crypto/fx style). One batched round trip covers all
            # tickers x both spellings instead of the previous per-ticker,
            # per-spelling loop (up to 4 sequential queries x N tickers,
            # which is what made this endpoint 40s on a cold DB connection
            # pool — see AGENTS.md 2026-05-30).
            series_ids: list[str] = []
            sid_to_ticker: dict[str, str] = {}
            for t in sorted(all_tickers):
                for sid in (f"YF:{t}:close", f"YF:{t}-USD:close"):
                    series_ids.append(sid)
                    sid_to_ticker[sid] = t

            placeholders = ", ".join(f":s{i}" for i in range(len(series_ids)))
            params = {f"s{i}": s for i, s in enumerate(series_ids)}
            params["d30"] = d30
            params["lookback"] = lookback

            with engine.connect() as conn:
                # Use MEDIAN-like approach: get the most common value for latest date
                # to avoid volume/adj_close contamination in the :close series
                latest_rows = conn.execute(text(
                    "SELECT DISTINCT ON (series_id) series_id, value "
                    "FROM raw_series "
                    "WHERE series_id IN (" + placeholders + ") "
                    "AND pull_status = 'SUCCESS' AND value > 0.01 AND value < 999999 "
                    "AND obs_date >= :lookback "
                    "ORDER BY series_id, obs_date DESC, pull_timestamp DESC"
                ), params).fetchall()
                latest_by_sid = {r[0]: float(r[1]) for r in latest_rows}

                prev_rows = conn.execute(text(
                    "SELECT DISTINCT ON (series_id) series_id, value "
                    "FROM raw_series "
                    "WHERE series_id IN (" + placeholders + ") "
                    "AND pull_status = 'SUCCESS' AND value > 0.01 AND value < 999999 "
                    "AND obs_date >= :lookback AND obs_date <= :d30 "
                    "ORDER BY series_id, obs_date DESC, pull_timestamp DESC"
                ), params).fetchall()
                prev_by_sid = {r[0]: float(r[1]) for r in prev_rows}

            for ticker in all_tickers:
                # Prefer YF:TICKER:close, then YF:TICKER-USD:close
                for sid in (f"YF:{ticker}:close", f"YF:{ticker}-USD:close"):
                    if sid in latest_by_sid:
                        price_map[ticker] = latest_by_sid[sid]
                        prev = prev_by_sid.get(sid)
                        if prev:
                            change_30d_map[ticker] = round(
                                (price_map[ticker] - prev) / prev, 5)
                        break
    except Exception as exc:
        log.warning("Batch price fetch failed: {e}", e=str(exc))

    # ETF 30d change for relative performance
    etf_change_map: dict[str, float] = {}
    for sn, sd in SECTOR_MAP.items():
        etf = sd.get("etf", "")
        if etf:
            etf_change_map[sn] = change_30d_map.get(etf, 0)

    # Build response with live data attached
    sectors = {}
    for sector_name, sector in SECTOR_MAP.items():
        actors = get_actor_influence(sector_name)
        etf_chg = etf_change_map.get(sector_name)

        # Attach live data to each actor
        for actor in actors:
            actor_z = []
            for feat in actor["features"]:
                z = z_map.get(feat)
                v = val_map.get(feat)
                if z is not None:
                    actor_z.append({"feature": feat, "z": z, "value": v})
            actor["live"] = actor_z
            actor["avg_z"] = round(sum(d["z"] for d in actor_z) / len(actor_z), 3) if actor_z else None

            # Attach price data
            ticker = actor.get("ticker")
            if ticker:
                actor["latest_price"] = price_map.get(ticker)
                actor["pct_30d"] = change_30d_map.get(ticker)
                if actor["pct_30d"] is not None and etf_chg is not None:
                    actor["rel_perf_vs_etf"] = round(actor["pct_30d"] - etf_chg, 5)

            # Attach options if ticker matches
            if ticker and ticker in opts_map:
                actor["options"] = opts_map[ticker]

            # For concept actors (no ticker), surface feature value as metric
            if not ticker and actor.get("type") in ("macro", "indicator", "concept"):
                for feat in actor.get("features", []):
                    v = val_map.get(feat)
                    if v is not None:
                        actor["metric_value"] = round(float(v), 4)
                        break

        # Compute sector-level stress
        weighted_z = []
        for a in actors:
            if a["avg_z"] is not None:
                weighted_z.append(a["avg_z"] * a["influence"])

        etf_ticker = sector.get("etf", "")
        sectors[sector_name] = {
            "etf": etf_ticker,
            "etf_price": price_map.get(etf_ticker),
            "etf_change_30d": change_30d_map.get(etf_ticker),
            "etf_z": z_map.get(etf_ticker.lower()),
            "etf_options": opts_map.get(etf_ticker),
            "actors": actors,
            "sector_stress": round(sum(weighted_z) / sum(a["influence"] for a in actors if a["avg_z"] is not None), 3) if weighted_z else None,
            "subsectors": list(sector.get("subsectors", {}).keys()),
        }

    return {
        "sectors": sectors,
        # Survives every cache tier (fresh, stale, persisted snapshot) since
        # it's baked into the payload dict itself — `get_sectors` never needs
        # to special-case it.
        "computed_at": datetime.now(timezone.utc).isoformat(),
    }


_SECTOR_WARM_RETRY_SECONDS = 30.0


def _hash_sectors_payload(payload: dict[str, Any]) -> str:
    """Stable hash of the sector data only.

    Excludes ``computed_at`` (which always differs run-to-run) so an
    unchanged sector map doesn't churn a new row into analytical_snapshots
    every warm cycle.
    """
    sectors_json = json.dumps(payload.get("sectors", {}), sort_keys=True, default=str)
    return hashlib.sha256(sectors_json.encode("utf-8")).hexdigest()


def _persist_sectors_snapshot(payload: dict[str, Any]) -> None:
    """Persist a successfully computed payload for cold-start recovery.

    Only writes a new row when the sector data actually changed since the
    last persisted snapshot — see `_hash_sectors_payload`. Retention on
    `AnalyticalSnapshotStore` caps the table as a backstop even if the data
    keeps changing every cycle. The hash is only recorded after a successful
    insert, so a failed persist is retried on the next cycle even when the
    data is unchanged.

    Best-effort only: a persistence failure must never fail the warm cycle
    or block a request — the process just falls back to the in-memory
    tiers, same as before this existed.
    """
    global _last_persisted_sectors_hash
    try:
        payload_hash = _hash_sectors_payload(payload)
        if payload_hash == _last_persisted_sectors_hash:
            log.debug("Sector flow snapshot unchanged — skipping persist")
            return

        from store.snapshots import AnalyticalSnapshotStore

        store = AnalyticalSnapshotStore(
            db_engine=get_db_engine(),
            retention_per_category=_SECTOR_SNAPSHOT_RETENTION,
        )
        snap_id = store.save_snapshot(category=_SECTOR_SNAPSHOT_CATEGORY, payload=payload)
        if snap_id is None:
            log.warning("Sector flow snapshot persist returned no id — will retry next cycle")
            return
        _last_persisted_sectors_hash = payload_hash
    except Exception as exc:
        log.warning("Sector flow snapshot persist failed (non-fatal): {e}", e=str(exc))


def _load_persisted_sectors_snapshot() -> None:
    """Seed the stale tier from the last persisted snapshot, age-gated.

    Runs once, before the warm loop's first compute, so a process that was
    just restarted (deploy, crash, manual bounce) can serve the last known
    payload immediately instead of the empty ``{"unavailable": True}``
    placeholder for the ~70s it takes to compute fresh. Failures (table not
    there yet, DB unreachable, no snapshot ever saved) are non-fatal — the
    process just waits on the warm loop's first cycle like before.

    A snapshot older than `_SECTOR_STALE_TTL` (or one with no `computed_at`
    to judge age from) is never seeded — a days-old sector map must never be
    served as merely "stale" with no indication of how old it really is.
    Otherwise the seeded payload gets a `snapshot_age_s` field so the card
    can say how old the data is.
    """
    try:
        from store.snapshots import AnalyticalSnapshotStore

        store = AnalyticalSnapshotStore(db_engine=get_db_engine())
        rows = store.get_latest(_SECTOR_SNAPSHOT_CATEGORY, n=1)
        if not rows or not rows[0].get("payload"):
            return

        payload = rows[0]["payload"]
        computed_at = payload.get("computed_at")
        if not computed_at:
            log.info("Sector flow snapshot has no computed_at — skipping seed")
            return

        try:
            computed_dt = datetime.fromisoformat(computed_at)
        except ValueError:
            log.info(
                "Sector flow snapshot computed_at is unparseable ({v!r}) — skipping seed",
                v=computed_at,
            )
            return
        if computed_dt.tzinfo is None:
            computed_dt = computed_dt.replace(tzinfo=timezone.utc)

        age_s = (datetime.now(timezone.utc) - computed_dt).total_seconds()
        if age_s >= _SECTOR_STALE_TTL:
            log.info(
                "Sector flow snapshot too old to seed ({age:.0f}s > {ttl:.0f}s TTL) — skipping",
                age=age_s, ttl=_SECTOR_STALE_TTL,
            )
            return

        payload = {**payload, "snapshot_age_s": round(age_s, 1)}
        # Only what is left of its lifetime: a full TTL from now would serve a
        # snapshot up to twice as old as the stale tier allows.
        _sector_stale_cache.set(
            _SECTOR_CACHE_KEY, payload, ttl=min(_SECTOR_STALE_TTL, _SECTOR_STALE_TTL - age_s),
        )
        log.info(
            "Sector flow cache seeded from persisted snapshot ({n} sectors, {age:.0f}s old)",
            n=len(payload.get("sectors", {})), age=age_s,
        )
    except Exception as exc:
        log.warning("Sector flow snapshot load failed (non-fatal): {e}", e=str(exc))


def _sector_warm_cycle() -> float:
    """Run one warm cycle: compute and populate both cache tiers.

    Returns the number of seconds to sleep before the next cycle — short on
    failure (quick retry after a transient DB blip), comfortably inside the
    fresh TTL on success (so steady traffic never sees a fresh-cache miss).
    Split out from `_sector_warm_loop` so it can be exercised directly by
    tests without needing to run (or break out of) an infinite loop.
    """
    try:
        result = _compute_sectors_payload()
        _sector_cache.set(_SECTOR_CACHE_KEY, result)
        _sector_stale_cache.set(_SECTOR_CACHE_KEY, result)
        _persist_sectors_snapshot(result)
        log.info(
            "Sector flow cache warmed ({n} sectors)",
            n=len(result.get("sectors", {})),
        )
        return max(_SECTOR_CACHE_TTL - 60.0, _SECTOR_WARM_RETRY_SECONDS)
    except Exception as exc:
        log.warning("Sector flow cache warm failed: {e}", e=str(exc))
        return _SECTOR_WARM_RETRY_SECONDS


def _sector_warm_loop() -> None:
    """Background loop that keeps the sector cache warm for the process lifetime."""
    while True:
        time.sleep(_sector_warm_cycle())


def _feature_maps_warm_cycle() -> float:
    """One feature-maps warm; returns the seconds to sleep before the next one.

    A loop of its own, not a step of the sector-list warm: the list warm failing must not stop the maps, and a
    long maps computation must not delay the next list cycle (a shared loop made a 70 s list + 70 s maps cycle
    refill every 380 s against a 300 s fresh TTL). The next start is scheduled relative to THIS start: the sleep is
    the fresh window minus a margin minus the time the warm took, never below the retry interval, so the
    start-to-start period stays inside the fresh TTL. A failed warm retries after the short interval.
    """
    started = time.monotonic()
    if not _warm_feature_maps():
        return _SECTOR_WARM_RETRY_SECONDS
    elapsed = time.monotonic() - started
    return max(_FEATURE_MAPS_TTL - 60.0 - elapsed, _SECTOR_WARM_RETRY_SECONDS)


def _feature_maps_warm_loop() -> None:
    """Background loop that keeps the sector-independent feature maps warm for the process lifetime."""
    while True:
        time.sleep(_feature_maps_warm_cycle())


def _ensure_sector_warm_thread() -> None:
    """Start the background warm loop once, lazily, on first request.

    Not started at module import time — import can happen in contexts
    (tests, tooling) that shouldn't trigger DB traffic or long-lived
    threads as a side effect. This is the fallback path for a process
    whose startup hook (``start_sector_flow_warm_thread``) didn't run or
    failed; the one-time guard below means the persisted-snapshot load and
    thread start still happen exactly once either way.
    """
    global _sector_warm_thread_started
    with _sector_warm_lock:
        if _sector_warm_thread_started:
            return
        _sector_warm_thread_started = True
    _load_persisted_sectors_snapshot()
    threading.Thread(
        target=_sector_warm_loop, daemon=True, name="sector-flow-warm",
    ).start()
    threading.Thread(
        target=_feature_maps_warm_loop, daemon=True, name="sector-feature-maps-warm",
    ).start()


def start_sector_flow_warm_thread() -> None:
    """Startup hook: seed the stale tier and start the warm loop eagerly.

    Called from the API's deferred-startup path (``api/main.py``) so a
    freshly restarted process has the persisted payload available and the
    warm loop already running before the first user request arrives,
    instead of relying on that first request to lazily trigger both.
    """
    _ensure_sector_warm_thread()


@router.get("/sectors")
def get_sectors(_token: str = Depends(require_auth)) -> dict[str, Any]:
    """Return the full sector map with live z-scores for each actor's features.

    Never computes inline: a fresh cache hit returns immediately, a stale
    hit returns the last good payload immediately (stale-while-revalidate —
    the background warm loop keeps refreshing it), and a true cold process
    (nothing computed yet) returns an explicit empty/unavailable payload
    instead of blocking the request for the ~40s cold compute.
    """
    _ensure_sector_warm_thread()

    cached = _sector_cache.get(_SECTOR_CACHE_KEY)
    if cached is not None:
        return _with_provenance(cached, _PROV_SECTORS)

    stale = _sector_stale_cache.get(_SECTOR_CACHE_KEY)
    if stale is not None:
        return _with_provenance(_without_old_options(stale), _PROV_SECTORS)

    return _with_provenance({"sectors": {}, "stale": True, "unavailable": True}, _PROV_SECTORS)


def _read_congressional_activity(engine: Any, tickers: list[str], today: Any) -> list[dict]:
    """Recent congressional trades for ``tickers``, never future-dated.

    ``congressional_trades.disclosure_date`` can lie in the future (a 2026-10-19
    read showed rows dated 2026-11-22..26). A trade that has not been disclosed
    yet must not be listed as recent: the query is bounded to
    ``disclosure_date <= CURRENT_DATE`` (the same clock the provenance envelope
    uses) and any future row is dropped again here. How many exist is reported
    by ``provenance.congressional_trades.future_dated_rows``, not by this list.
    """
    from datetime import timedelta

    if not tickers:
        return []
    placeholders = ", ".join(f":t{i}" for i in range(len(tickers)))
    params = {f"t{i}": t for i, t in enumerate(tickers)}
    params["d60"] = today - timedelta(days=60)
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT ticker, disclosure_date, representative, transaction_type, amount "
            "FROM congressional_trades "
            "WHERE ticker IN (" + placeholders + ") AND disclosure_date >= :d60 "
            "AND disclosure_date <= CURRENT_DATE "
            "ORDER BY disclosure_date DESC LIMIT 20"
        ), params).fetchall()
    return [
        {"ticker": r[0], "date": str(r[1]) if r[1] else None,
         "representative": r[2], "type": r[3], "amount": r[4]}
        for r in rows
        if not (r[1] is not None and hasattr(r[1], "toordinal") and r[1] > today)
    ]


def _read_dark_pool_signal(
    engine: Any, tickers: list[str], today: Any,
) -> tuple[str | None, str | None, str | None]:
    """``(signal, as_of, reason)`` from the sector's newest dark-pool week.

    A directional signal is only returned from real short-volume data in a week
    no older than the table's staleness threshold. Otherwise ``signal`` is
    ``None`` (rendered as "--", never as "neutral") and ``reason`` says why:
    ``no_rows`` | ``stale`` | ``no_short_volume``. ``short_volume`` NULL is *not*
    zero: the old code summed it as 0, so a week with total volume and no short
    volume gave ratio 0 and "accumulation" (2026-10-19, rows dated 2026-03-09).
    """
    from store.materialization_provenance import WEEKLY_STALE_AFTER_DAYS

    if not tickers:
        return None, None, "no_rows"
    placeholders = ", ".join(f":t{i}" for i in range(len(tickers)))
    params = {f"t{i}": t for i, t in enumerate(tickers)}
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT ticker, short_volume, total_volume, report_date "
            "FROM dark_pool_weekly "
            "WHERE ticker IN (" + placeholders + ") "
            "AND report_date = (SELECT MAX(report_date) FROM dark_pool_weekly "
            "WHERE ticker IN (" + placeholders + ") AND report_date <= CURRENT_DATE)"
        ), params).fetchall()
    if not rows:
        return None, None, "no_rows"
    report_date = rows[0][3]
    as_of = report_date.isoformat() if hasattr(report_date, "isoformat") else (
        str(report_date) if report_date is not None else None)
    if hasattr(report_date, "toordinal") and (today - report_date).days > WEEKLY_STALE_AFTER_DAYS:
        return None, as_of, "stale"
    usable = [r for r in rows if r[1] is not None and r[2] is not None and float(r[2]) > 0]
    if not usable:
        return None, as_of, "no_short_volume"
    total_short = sum(float(r[1]) for r in usable)
    total_vol = sum(float(r[2]) for r in usable)
    ratio = total_short / total_vol
    signal = (
        "accumulation" if ratio < 0.40
        else "distribution" if ratio > 0.55
        else "neutral"
    )
    return signal, as_of, None


def _compute_feature_maps(engine) -> tuple[dict[str, float], dict[str, Any]]:
    """Per-feature z-score (vs the trailing 504 days) and latest value for every model-eligible feature.

    Sector independent. Raises on any failure so a failure is never cached as "no features".
    """
    from datetime import timedelta

    from api.dependencies import get_pit_store
    from inference.live import LiveInference

    today = _today()
    lookback_504 = today - timedelta(days=504)
    z_map: dict[str, float] = {}
    val_map: dict[str, Any] = {}
    pit = get_pit_store()
    li = LiveInference(engine, pit)
    df = li.get_feature_snapshot()
    if not df.empty:
        with engine.connect() as conn:
            feat_rows = conn.execute(text(
                "SELECT id, name FROM feature_registry WHERE model_eligible = TRUE"
            )).fetchall()
        name_to_id = {r[1]: r[0] for r in feat_rows}
        records = df.to_dict("records")
        feature_ids = [name_to_id[r["name"]] for r in records if r["name"] in name_to_id]
        if feature_ids:
            hist = pit.get_feature_matrix(
                feature_ids=feature_ids,
                start_date=lookback_504,
                end_date=today, as_of_date=today,
                vintage_policy="LATEST_AS_OF",
            )
            if hist is not None and len(hist) > 20:
                means = hist.mean()
                stds = hist.std().replace(0, 1)
                last = hist.ffill().iloc[-1]
                id_to_name = {r[0]: r[1] for r in feat_rows}
                for col in hist.columns:
                    name = id_to_name.get(col)
                    if name:
                        z = (last[col] - means[col]) / stds[col]
                        if not math.isnan(z):
                            z_map[name] = round(float(z), 3)
        for r in records:
            val_map[r["name"]] = r.get("value")
    return z_map, val_map


def _warm_feature_maps() -> bool:
    """Compute the sector-independent feature maps and fill both cache tiers. Never raises."""
    started = time.monotonic()
    try:
        z_map, val_map = _compute_feature_maps(get_db_engine())
    except Exception as exc:
        log.warning("Sector feature maps warm failed: {e}", e=str(exc))
        return False
    entry = {"z": z_map, "v": val_map, "at": time.time()}
    _feature_maps_cache.set(_FEATURE_MAPS_KEY, entry)
    _feature_maps_stale_cache.set(_FEATURE_MAPS_KEY, entry)
    log.info(
        "Sector feature maps warmed ({z} z-scores, {v} values) in {s:.1f}s",
        z=len(z_map), v=len(val_map), s=time.monotonic() - started,
    )
    return True


def _feature_maps_for_request() -> tuple[dict[str, float], dict[str, Any], dict[str, Any]]:
    """(z_map, val_map, state) read from cache only; the request path never computes them.

    state["state"] is "fresh", "stale" (with age_seconds) or "unavailable" (not warmed yet, or every warm
    failed): then both maps are empty and the page shows its own "--", which is true, instead of the request
    running for minutes.
    """
    _ensure_sector_warm_thread()
    fresh = _feature_maps_cache.get(_FEATURE_MAPS_KEY)
    if fresh is not None:
        return fresh["z"], fresh["v"], {"state": "fresh", "age_seconds": round(time.time() - fresh["at"])}
    stale = _feature_maps_stale_cache.get(_FEATURE_MAPS_KEY)
    if stale is not None:
        return stale["z"], stale["v"], {"state": "stale", "age_seconds": round(time.time() - stale["at"])}
    return {}, {}, {"state": "unavailable", "age_seconds": None}


def _build_sector_detail(sector_name: str) -> tuple[dict[str, Any], bool]:
    """(payload, complete): the subsector breakdown with per-actor price data and options.

    Slow (database reads plus the connection graph), so only the background
    refresh calls it, never a request. Everything but the narrative, which needs
    a model call and is added by ``_refresh_sector_detail``. ``complete`` is
    False when neither price read worked, or the feature maps are not warmed yet:
    such a copy is retried soon and never replaces a complete one.
    """
    from datetime import timedelta

    from analysis.sector_map import SECTOR_MAP

    sector = SECTOR_MAP[sector_name]
    engine = get_db_engine()
    today = _today()
    lookback_30 = today - timedelta(days=30)

    # ── Gather feature z-scores and values (cache only; see _feature_maps_for_request) ──
    _phase_started = time.monotonic()
    z_map, val_map, feature_snapshot = _feature_maps_for_request()
    _phases = {"features": time.monotonic() - _phase_started}
    _t0 = _phase_started

    # ── Options data ────────────────────────────────────────────
    opts_map: dict[str, dict] = {}
    try:
        opts_map = _recent_options_map(engine)
    except Exception as exc:
        log.debug("Flows: sector detail options query failed: {e}", e=str(exc))

    # ── 30-day price changes for relative performance ───────────
    price_read_ok = False
    price_changes: dict[str, float] = {}
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT fr.name,
                    (SELECT rs2.value FROM resolved_series rs2
                     WHERE rs2.feature_id = fr.id
                     ORDER BY rs2.obs_date DESC LIMIT 1) as latest,
                    (SELECT rs3.value FROM resolved_series rs3
                     WHERE rs3.feature_id = fr.id
                       AND rs3.obs_date <= :d30
                     ORDER BY rs3.obs_date DESC LIMIT 1) as prev
                FROM feature_registry fr
                WHERE fr.name LIKE '%\\_full' ESCAPE '\\'
                  AND EXISTS (
                      SELECT 1 FROM resolved_series rs4
                      WHERE rs4.feature_id = fr.id
                        AND rs4.obs_date >= :recent
                  )
            """), {"d30": lookback_30, "recent": today - timedelta(days=7)}).fetchall()
            for r in rows:
                if r[1] and r[2] and float(r[2]) != 0:
                    pct = (float(r[1]) - float(r[2])) / float(r[2])
                    price_changes[r[0]] = round(pct, 5)
        price_read_ok = True
    except Exception as exc:
        log.warning("Price change query failed: {e}", e=str(exc))

    # ETF 30d change (use lowercase etf name + _full or etf ticker in yfinance format)
    etf_ticker = sector.get("etf", "")
    etf_key = etf_ticker.lower()
    etf_change = price_changes.get(f"{etf_key}_full") or price_changes.get(etf_key)

    # ── Batched raw_series price+30d lookup (authoritative fallback) ─
    # Builds {ticker: {"latest": float, "pct_30d": float}} in ONE query for the
    # ETF plus SPY (benchmark) plus every actor ticker in the sector. Kills the
    # per-actor N+1 and ensures ETFs (which are not in resolved_series as *_full
    # features) still get a 30d change used for relative_strength_1m.
    raw_price_map: dict[str, dict] = {}
    all_tickers: list[str] = []
    if etf_ticker:
        all_tickers.append(etf_ticker)
    all_tickers.append("SPY")
    for sub in sector.get("subsectors", {}).values():
        for a in sub.get("actors", []):
            if a.get("ticker"):
                all_tickers.append(a["ticker"])
    all_tickers = list(dict.fromkeys(all_tickers))  # dedupe, preserve order

    if all_tickers:
        series_ids = [f"YF:{t}:close" for t in all_tickers]
        series_to_ticker = {f"YF:{t}:close": t for t in all_tickers}
        placeholders = ", ".join(f":s{i}" for i in range(len(series_ids)))
        params = {f"s{i}": s for i, s in enumerate(series_ids)}
        params["d30"] = lookback_30
        try:
            with engine.connect() as conn:
                # Latest close per series
                latest_rows = conn.execute(text(
                    "SELECT DISTINCT ON (series_id) series_id, value "
                    "FROM raw_series "
                    "WHERE series_id IN (" + placeholders + ") "
                    "AND pull_status = 'SUCCESS' AND value > 0 AND value < 500000 "
                    "ORDER BY series_id, obs_date DESC, pull_timestamp DESC"
                ), params).fetchall()
                latest_by_sid = {r[0]: float(r[1]) for r in latest_rows}

                # Close on/before 30d ago per series
                prev_rows = conn.execute(text(
                    "SELECT DISTINCT ON (series_id) series_id, value "
                    "FROM raw_series "
                    "WHERE series_id IN (" + placeholders + ") "
                    "AND pull_status = 'SUCCESS' AND value > 0 AND value < 500000 "
                    "AND obs_date <= :d30 "
                    "ORDER BY series_id, obs_date DESC, pull_timestamp DESC"
                ), params).fetchall()
                prev_by_sid = {r[0]: float(r[1]) for r in prev_rows}

                for sid, latest in latest_by_sid.items():
                    prev = prev_by_sid.get(sid)
                    pct = round((latest - prev) / prev, 5) if prev and prev != 0 else None
                    raw_price_map[series_to_ticker[sid]] = {"latest": latest, "pct_30d": pct}
            price_read_ok = True
        except Exception as exc:
            log.warning("raw_series batched price lookup failed: {e}", e=str(exc))

    # ETF change: prefer resolved_series, fall back to raw_series
    if etf_change is None and etf_ticker in raw_price_map:
        etf_change = raw_price_map[etf_ticker].get("pct_30d")

    # ── Build subsector detail ──────────────────────────────────
    subsectors = {}
    for sub_name, sub in sector.get("subsectors", {}).items():
        sub_weight = sub.get("weight", 1.0)
        actor_details = []

        for actor in sub.get("actors", []):
            ticker = actor.get("ticker")
            influence = round(sub_weight * actor["weight"], 4)

            # Z-scores from features
            actor_z = []
            for feat in actor.get("features", []):
                z = z_map.get(feat)
                v = val_map.get(feat)
                if z is not None:
                    actor_z.append({"feature": feat, "z": z, "value": v})
            avg_z = round(sum(d["z"] for d in actor_z) / len(actor_z), 3) if actor_z else None

            # Price data: resolved_series first (cleaner), raw_series fallback
            # from the batched raw_price_map (no per-actor DB roundtrips).
            latest_price = None
            pct_30d = None
            rel_perf = None
            if ticker:
                tk = ticker.lower().replace("-", "_")
                full_key = f"{tk}_full"
                latest_price = val_map.get(full_key) or val_map.get(tk)
                pct_30d = price_changes.get(full_key)

                raw = raw_price_map.get(ticker)
                if raw:
                    if latest_price is None:
                        latest_price = raw.get("latest")
                    if pct_30d is None:
                        pct_30d = raw.get("pct_30d")

                if pct_30d is not None and etf_change is not None:
                    rel_perf = round(pct_30d - etf_change, 5)

            # Options
            opts = opts_map.get(ticker) if ticker else None

            # For concept actors (no ticker), surface feature value as metric
            metric_value = None
            if not ticker and actor.get("type") in ("macro", "indicator", "concept"):
                for feat in actor.get("features", []):
                    v = val_map.get(feat)
                    if v is not None:
                        metric_value = round(float(v), 4)
                        break

            actor_details.append({
                "name": actor["name"],
                "ticker": ticker,
                "type": actor["type"],
                "weight": actor["weight"],
                "influence": influence,
                "description": actor.get("description", ""),
                "avg_z": avg_z,
                "live": actor_z,
                "latest_price": latest_price,
                "pct_30d": round(pct_30d, 5) if pct_30d is not None else None,
                "rel_perf_vs_etf": rel_perf,
                "options": opts,
                "metric_value": metric_value,
            })

        # Sort actors within subsector by relative performance (outperformers first)
        actor_details.sort(
            key=lambda a: (a["rel_perf_vs_etf"] if a["rel_perf_vs_etf"] is not None else -999),
            reverse=True,
        )

        subsectors[sub_name] = {
            "weight": sub_weight,
            "actors": actor_details,
        }

    # ── SPY benchmark for relative strength ──────────────────────
    spy_change = price_changes.get("spy_full")

    # ── ETF spot price ─────────────────────────────────────────
    etf_price = (
        val_map.get(f"{etf_key}_full")
        or val_map.get(etf_key)
        or (raw_price_map.get(etf_ticker) or {}).get("latest")
        or (opts_map.get(etf_ticker) or {}).get("spot")
    )

    # ── Sector metrics: insider + congressional + dark pool ────
    sector_tickers = [t for t in all_tickers if t != etf_ticker]

    insider_activity: list[dict] = []
    congressional_activity: list[dict] = []
    # None, never "neutral", when there is no usable dark-pool reading.
    dark_pool_signal: str | None = None
    dark_pool_as_of: str | None = None
    dark_pool_reason: str | None = "no_rows"
    etf_flow_5d: float | None = None
    etf_flow_5d_date: str | None = None
    etf_flow_5d_unit: str | None = None

    # Each query runs independently so one missing table doesn't kill the rest
    if sector_tickers:
        placeholders = ", ".join(f":t{i}" for i in range(len(sector_tickers)))
        ticker_params = {f"t{i}": t for i, t in enumerate(sector_tickers)}

        try:
            with engine.connect() as conn:
                params = {**ticker_params, "d30": lookback_30}
                ins_rows = conn.execute(text(
                    "SELECT ticker, trade_date, insider_name, trade_type, shares, value "
                    "FROM insider_trades "
                    "WHERE ticker IN (" + placeholders + ") AND trade_date >= :d30 "
                    "ORDER BY value DESC NULLS LAST LIMIT 20"
                ), params).fetchall()
                for r in ins_rows:
                    insider_activity.append({
                        "ticker": r[0], "date": str(r[1]) if r[1] else None,
                        "name": r[2], "type": r[3],
                        "shares": r[4], "value": float(r[5]) if r[5] else None,
                    })
        except Exception as exc:
            log.warning("insider_trades query failed (non-fatal): {e}", e=str(exc))

        try:
            congressional_activity = _read_congressional_activity(engine, sector_tickers, today)
        except Exception as exc:
            log.warning("congressional_trades query failed (non-fatal): {e}", e=str(exc))

        try:
            dark_pool_signal, dark_pool_as_of, dark_pool_reason = _read_dark_pool_signal(
                engine, sector_tickers, today)
        except Exception as exc:
            dark_pool_reason = "error"
            log.warning("dark_pool_weekly query failed (non-fatal): {e}", e=str(exc))

    try:
        etf_flow_5d, etf_flow_5d_date, etf_flow_5d_unit = _read_etf_flow_5d(engine, etf_ticker)
    except Exception as exc:
        log.warning("ETF flow read failed (non-fatal): {e}", e=str(exc))

    # SPY fallback for relative strength: resolved_series → raw_series batch
    if spy_change is None and "SPY" in raw_price_map:
        spy_change = raw_price_map["SPY"].get("pct_30d")

    relative_strength_1m = None
    if etf_change is not None and spy_change is not None:
        relative_strength_1m = round(etf_change - spy_change, 5)

    # ── Intelligence: lever pullers + convergence ───────────────
    lever_pullers: list[dict] = []
    convergence: list[dict] = []

    try:
        from intelligence.lever_pullers import get_lever_pullers
        all_lps = get_lever_pullers(engine)
        # Filter to those whose tickers overlap with this sector
        ticker_set = set(sector_tickers)
        for lp in all_lps:
            if lp.get("ticker") in ticker_set or lp.get("sector") == sector_name:
                lever_pullers.append(lp)
        lever_pullers = lever_pullers[:10]
    except Exception as exc:
        log.debug("Flows: lever pullers fetch failed: {e}", e=str(exc))

    try:
        from intelligence.trust_scorer import TrustScorer
        ts = TrustScorer(engine)
        conv_all = ts.get_convergence_alerts()
        ticker_set = set(sector_tickers)
        for c in conv_all:
            if c.get("ticker") in ticker_set:
                convergence.append(c)
        convergence = convergence[:10]
    except Exception as exc:
        log.debug("Flows: convergence signals fetch failed: {e}", e=str(exc))

    _phases["gather"] = time.monotonic() - _t0 - _phases["features"]

    # ── Attach per-actor insider/options signals to subsectors ──
    insider_tickers_buy = {r["ticker"] for r in insider_activity if r.get("type") in ("P", "Purchase", "Buy")}
    insider_tickers_sell = {r["ticker"] for r in insider_activity if r.get("type") in ("S", "Sale", "Sell")}
    for _sub_name, sub_data in subsectors.items():
        for actor in sub_data["actors"]:
            tk = actor.get("ticker")
            # Insider signal
            if tk in insider_tickers_buy:
                actor["insider_signal"] = "buy"
            elif tk in insider_tickers_sell:
                actor["insider_signal"] = "sell"
            else:
                actor["insider_signal"] = None
            # Options signal
            opts_d = actor.get("options")
            if opts_d and opts_d.get("pcr") is not None:
                pcr = opts_d["pcr"]
                actor["options_signal"] = (
                    "call_heavy" if pcr < 0.7
                    else "put_heavy" if pcr > 1.3
                    else "balanced"
                )
            else:
                actor["options_signal"] = None

    _conn_started = time.monotonic()
    # ── Build connection graph for the frontend "connect the dots" view ─
    try:
        connections = _build_sector_connections(
            engine, sector_name, sector_tickers, sector.get("subsectors", {})
        )
    except Exception as exc:
        log.warning("Sector connections build failed: {e}", e=str(exc))
        connections = {"nodes": [], "edges": [], "clusters": [], "lineage": []}

    _phases["connections"] = time.monotonic() - _conn_started
    log.info(
        "Sector detail {s}: {t:.1f}s total ({parts}); feature maps {f}",
        s=sector_name, t=time.monotonic() - _t0,
        parts=", ".join(f"{k}={v:.1f}s" for k, v in _phases.items()),
        f=feature_snapshot["state"],
    )

    payload = {
        "sector": sector_name,
        "etf": etf_ticker,
        "price": etf_price,
        "change_1m": etf_change,
        "subsectors": subsectors,
        "etf_options": opts_map.get(etf_ticker),
        "sector_metrics": {
            "relative_strength_1m": relative_strength_1m,
            "etf_flow_5d": etf_flow_5d,
            "etf_flow_5d_date": etf_flow_5d_date,
            "etf_flow_5d_unit": etf_flow_5d_unit,
            "dark_pool_signal": dark_pool_signal,
            "dark_pool_as_of": dark_pool_as_of,
            "dark_pool_reason": dark_pool_reason,
            "congressional_activity": congressional_activity,
            "insider_activity": insider_activity,
        },
        "intelligence": {
            "lever_pullers": lever_pullers,
            "convergence": convergence,
            "narrative": "",
            "narrative_state": "pending",
        },
        "connections": connections,
        # Where the z-scores came from: "fresh", "stale" (with age) or "unavailable" (warming).
        "feature_snapshot": feature_snapshot,
    }
    return payload, price_read_ok and feature_snapshot["state"] != "unavailable"


def _generate_sector_narrative(payload: dict[str, Any]) -> str:
    """The sector's 2-3 sentence narrative: a model call that can take minutes. Raises on failure."""
    from ollama.client import get_client

    def pct(value: float | None) -> str:
        # An unmeasured change is not a 0.0% change; the model would write about it as one.
        return "not measured" if value is None else f"{value * 100:+.1f}%"

    dark_pool_signal = payload["sector_metrics"]["dark_pool_signal"]
    sector_summary_parts = []
    for sub_name_k, sub_data in payload["subsectors"].items():
        top = sub_data["actors"][:3]
        names = ", ".join(f"{a['ticker'] or a['name']} ({pct(a.get('pct_30d'))})" for a in top)
        sector_summary_parts.append(f"{sub_name_k}: {names}")
    prompt = (
        f"In 2-3 sentences, summarize the investment narrative for the {payload['sector']} sector. "
        f"Subsector breakdown: {'; '.join(sector_summary_parts)}. "
        f"ETF {payload['etf']} 30d change: {pct(payload['change_1m'])}. "
        f"Dark pool signal: {dark_pool_signal or 'unavailable'}."
    )
    resp = get_client().generate(prompt=prompt, temperature=0.3)
    if isinstance(resp, dict):
        return (resp.get("response") or resp.get("text") or "")[:500]
    if isinstance(resp, str):
        return resp[:500]
    return ""


def _with_narrative(payload: dict[str, Any], narrative: str) -> dict[str, Any]:
    """Copy of ``payload`` with the finished narrative; the copy being served is never mutated."""
    return {**payload, "intelligence": {
        **payload["intelligence"],
        "narrative": narrative,
        "narrative_state": "ready" if narrative else "unavailable",
    }}


def _publish_sector_detail(sector_name: str, entry: dict[str, Any]) -> None:
    """Store a copy for what is left of its own lifetime, or of its z-scores' if that ends sooner."""
    now = time.time()
    left = _SECTOR_DETAIL_STALE_TTL - (now - entry["at"])
    if entry["features_at"] is not None:
        left = min(left, _FEATURE_MAPS_STALE_TTL - (now - entry["features_at"]))
    _sector_detail_copies.set(sector_name, entry, ttl=max(left, 1.0))


def _refresh_sector_detail(sector_name: str) -> None:
    """Compute one sector's detail and publish it for requests to read. Never raises.

    The figures are published as soon as they are ready, before the model call,
    so a slow or dead model never holds them back.
    """
    try:
        started = time.time()  # the build reads the feature maps first, so their age is as of now
        payload, complete = _build_sector_detail(sector_name)
        features_age = payload["feature_snapshot"]["age_seconds"]
        previous = _sector_detail_copies.get(sector_name)
        if not complete and previous is not None and previous["complete"]:
            log.warning("Sector detail {s}: incomplete refresh, keeping the previous copy", s=sector_name)
            _sector_detail_failed.set(sector_name, True)
            return
        narrative = _sector_narrative_cache.get(sector_name)
        if narrative is not None:
            payload = _with_narrative(payload, narrative)
        entry = {
            "payload": payload,
            "complete": complete,
            "at": time.time(),
            "fresh_for": _SECTOR_DETAIL_TTL if complete else _SECTOR_DETAIL_RETRY_SECONDS,
            "features_at": None if features_age is None else started - features_age,
        }
        _publish_sector_detail(sector_name, entry)
        if narrative is not None or not complete:  # no story from half the figures
            return
        try:
            narrative = _generate_sector_narrative(payload)
        except Exception as exc:
            log.warning("Flows: LLM narrative generation failed for {s}: {e}", s=sector_name, e=str(exc))
            narrative = ""
        _sector_narrative_cache.set(sector_name, narrative)
        # Same figures, same age: only the narrative is new.
        _publish_sector_detail(sector_name, {**entry, "payload": _with_narrative(payload, narrative)})
    except Exception as exc:
        log.warning("Sector detail refresh failed for {s}: {e}", s=sector_name, e=str(exc))
        _sector_detail_failed.set(sector_name, True)
    finally:
        with _sector_detail_lock:
            _sector_detail_running.discard(sector_name)


def _start_sector_detail_refresh(sector_name: str) -> bool:
    """Start a background refresh unless one is running or just failed; True while one is running."""
    with _sector_detail_lock:
        if sector_name in _sector_detail_running:
            return True
        if _sector_detail_failed.get(sector_name) is not None:
            return False
        _sector_detail_running.add(sector_name)
    try:
        threading.Thread(
            target=_refresh_sector_detail, args=(sector_name,), daemon=True, name="sector-detail-refresh",
        ).start()
    except RuntimeError as exc:  # no thread available: free the slot so a later request can try
        log.warning("Sector detail refresh could not start for {s}: {e}", s=sector_name, e=str(exc))
        with _sector_detail_lock:
            _sector_detail_running.discard(sector_name)
        return False
    return True


def _empty_sector_detail(sector_name: str, etf: str, state: str) -> dict[str, Any]:
    """The detail shape with nothing measured: every figure null, no list that would count as 0."""
    return {
        "sector": sector_name,
        "etf": etf,
        "price": None,
        "change_1m": None,
        "subsectors": {},
        "etf_options": None,
        "sector_metrics": {
            "relative_strength_1m": None,
            "etf_flow_5d": None,
            "etf_flow_5d_date": None,
            "etf_flow_5d_unit": None,
            "dark_pool_signal": None,
            "dark_pool_as_of": None,
            "dark_pool_reason": None,
            "congressional_activity": None,
            "insider_activity": None,
        },
        "intelligence": {"lever_pullers": [], "convergence": [], "narrative": "", "narrative_state": "pending"},
        "connections": {"nodes": [], "edges": [], "clusters": [], "lineage": []},
        "feature_snapshot": None,
        "available": False,
        "status": "unavailable",  # the PWA's client never caches an answer with this status
        "reason": (
            "still being computed" if state == "computing" else "the last computation failed"
        ),
        "detail_snapshot": {"state": state, "age_seconds": None, "computed_at": None},
    }


@router.get("/sectors/{sector_name}/detail")
def get_sector_detail(
    sector_name: str,
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Return detailed subsector breakdown with per-actor price data and options.

    Never computes inline. ``detail_snapshot.state`` says what this is:
    ``fresh``; ``stale`` (the last copy, with its age, while a new one is
    computed); ``computing`` (no copy yet, ask again in a few seconds);
    ``failed`` (no copy and the last attempt failed). The last two carry
    ``status: "unavailable"`` with a ``reason``, and no figures.
    """
    from analysis.sector_map import SECTOR_MAP

    sector = SECTOR_MAP.get(sector_name)
    if not sector:
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail=f"Sector '{sector_name}' not found")

    entry = _sector_detail_copies.get(sector_name)
    if entry is None:
        state = "computing" if _start_sector_detail_refresh(sector_name) else "failed"
        return _with_provenance(
            _empty_sector_detail(sector_name, sector.get("etf", ""), state), _PROV_SECTOR_DETAIL)

    payload = _without_old_options(entry["payload"])
    age = max(0.0, time.time() - entry["at"])
    fresh = age < entry["fresh_for"]
    if not fresh:
        _start_sector_detail_refresh(sector_name)
    # The z-scores have their own age, and have kept ageing since the copy was made: judge them by it now.
    features = payload["feature_snapshot"]
    if entry["features_at"] is not None:
        features_age = max(0.0, time.time() - entry["features_at"])
        features = {
            **features,
            "state": "fresh" if features_age < _FEATURE_MAPS_TTL else "stale",
            "age_seconds": round(features_age),
        }
    return _with_provenance({
        **payload,
        "feature_snapshot": features,
        "detail_snapshot": {
            "state": "fresh" if fresh else "stale",
            "age_seconds": round(age),
            "computed_at": datetime.fromtimestamp(entry["at"], timezone.utc).isoformat(),
        },
    }, _PROV_SECTOR_DETAIL)


@router.get("/sector/{sector_name}")
def get_sector_dive(
    sector_name: str,
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Alias for sector detail — used by the SectorDive frontend view."""
    return get_sector_detail(sector_name, _token)


# ═══════════════════════════════════════════════════════════════════════
# Sector connection graph — "connect all the dots" payload
# ═══════════════════════════════════════════════════════════════════════

_SECTOR_CONNECTIONS_TTL: float = 600.0  # 10 minutes
_sector_connections_cache: TTLCache = TTLCache(ttl=_SECTOR_CONNECTIONS_TTL, max_size=16)


# Static power/control maps. V1 is hardcoded because these relationships
# don't move daily and auditability matters more than dynamism.

# Activist / dynasty / family-office → holdings mapping.
# Edges type="activist_holder" or "private_control".
_ACTIVIST_HOLDERS: dict[str, dict[str, Any]] = {
    "trian": {
        "label": "Trian Fund Management (Nelson Peltz)",
        "type": "family_office",
        "targets": ["PG", "MDLZ", "UL", "SJM", "HSY"],
        "evidence": "Held 1.5% PG 2022-2024, long-time MDLZ/UL activist",
        "kind": "activist_holder",
    },
    "berkshire": {
        "label": "Berkshire Hathaway (Warren Buffett)",
        "type": "family_office",
        "targets": ["KO", "KHC", "KR"],
        "evidence": "KO since 1988, KHC 26% stake, KR top-10 position",
        "kind": "activist_holder",
    },
    "3g_capital": {
        "label": "3G Capital",
        "type": "family_office",
        "targets": ["KHC", "BUD"],
        "evidence": "3G+Buffett created KHC 2015, BUD controlling stake",
        "kind": "activist_holder",
    },
    "hershey_trust": {
        "label": "Hershey Trust",
        "type": "family_office",
        "targets": ["HSY"],
        "evidence": "Controls 80% voting power of HSY",
        "kind": "private_control",
    },
    "jab_holding": {
        "label": "JAB Holding (Reimann family)",
        "type": "family_office",
        "targets": ["KDP", "JDEP", "DNUT"],
        "evidence": "JAB took KDP public 2018, owns Panera/Krispy Kreme/Pret",
        "kind": "private_control",
    },
    "mars_inc": {
        "label": "Mars Incorporated (Mars family)",
        "type": "family_office",
        "targets": ["K"],
        "evidence": "Mars acquisition of Kellanova pending, $35.9B deal",
        "kind": "private_control",
    },
    "ferrero": {
        "label": "Ferrero Group (Ferrero family)",
        "type": "family_office",
        "targets": ["POST"],
        "evidence": "Ferrero bought Post cereal brands 2018",
        "kind": "private_control",
    },
}

# Supply chain dependencies: ticker → list of commodity/input slugs
# Edges type="supply_chain" from ticker → commodity node.
_SUPPLY_CHAIN: dict[str, list[str]] = {
    "MDLZ": ["cocoa", "sugar", "wheat"],
    "HSY": ["cocoa", "sugar", "dairy"],
    "KO": ["sugar", "aluminum"],
    "PEP": ["sugar", "corn", "aluminum"],
    "KDP": ["coffee", "sugar"],
    "SBUX": ["coffee", "dairy"],
    "GIS": ["wheat", "corn", "dairy"],
    "K": ["corn", "wheat", "sugar"],
    "CPB": ["wheat", "tomato"],
    "SJM": ["coffee", "peanut", "sugar"],
    "MKC": ["pepper", "vanilla"],
    "TSN": ["corn", "soy"],
    "HRL": ["pork", "turkey"],
    "ADM": ["corn", "soy", "wheat"],
    "BG": ["soy", "palm_oil"],
    "KHC": ["tomato", "dairy", "wheat"],
    "STZ": ["barley", "aluminum"],
    "BUD": ["barley", "aluminum"],
    "TAP": ["barley", "aluminum"],
    "LW": ["potato"],
    "CAG": ["wheat", "corn"],
    "CALM": ["corn"],
}

# Regulator → ticker exposure (regulatory threat edges)
_REGULATOR_THREATS: dict[str, dict[str, Any]] = {
    "fda": {
        "label": "FDA",
        "targets": ["HAIN", "BYND", "HSY", "MDLZ", "KHC", "CAG"],
        "evidence": "Heavy metals in chocolate, infant formula oversight, recalls",
    },
    "usda": {
        "label": "USDA",
        "targets": ["TSN", "HRL", "PPC", "CALM", "ADM", "BG"],
        "evidence": "Meat inspection, avian flu response, crop reports",
    },
    "ftc": {
        "label": "FTC",
        "targets": ["KHC", "K", "CPB", "TSN"],
        "evidence": "M&A antitrust (Mars-Kellanova, Tyson price-fixing)",
    },
    "epa": {
        "label": "EPA",
        "targets": ["PG", "CLX", "CL", "KMB", "CHD"],
        "evidence": "Packaging/microplastics, PFAS, chemical safety",
    },
    "doj": {
        "label": "DOJ Antitrust",
        "targets": ["TSN", "PPC", "BUD", "STZ"],
        "evidence": "Poultry price-fixing suits, beer distribution consent decrees",
    },
}

# GLP-1 demand destruction: Novo Nordisk / Eli Lilly → snack/alcohol/soft-drink
_GLP1_PRESSURE: dict[str, dict[str, Any]] = {
    "nvo": {
        "label": "Novo Nordisk (Ozempic/Wegovy)",
        "type": "company",
        "targets": ["MDLZ", "HSY", "K", "KO", "PEP", "BUD", "STZ", "SJM", "CPB"],
        "evidence": "Morgan Stanley: GLP-1 users cut snack/alcohol intake 6%+ (2024)",
    },
    "lly": {
        "label": "Eli Lilly (Zepbound/Mounjaro)",
        "type": "company",
        "targets": ["MDLZ", "HSY", "K", "KO", "PEP", "BUD", "STZ", "SJM", "CPB"],
        "evidence": "Morgan Stanley 6% volume-destruction scenario by 2030",
    },
}

# Hardcoded macro → sector → ticker lineage stories (the payoff)
_LINEAGE_CHAINS: dict[str, list[dict[str, Any]]] = {
    "Consumer Staples": [
        {
            "path": ["fed_rate_cut", "snap_benefit_expansion", "DG", "WMT"],
            "label": "Fed cut → SNAP benefit expansion → DG same-store sales → WMT low-income wallet share",
        },
        {
            "path": ["usd_strength", "em_consumer_drag", "KO", "PG"],
            "label": "USD strength → EM consumer FX drag → KO/PG translated revenue hit",
        },
        {
            "path": ["cocoa_futures_up", "hsy_margin_hit", "private_label_gain", "HSY"],
            "label": "Cocoa futures up 2x → HSY margin compression → private-label chocolate share gain",
        },
        {
            "path": ["glp1_adoption", "snack_volume_drop", "MDLZ", "HSY"],
            "label": "GLP-1 adoption wave → snack/confection volume drop → MDLZ + HSY top-line pressure",
        },
        {
            "path": ["avian_flu", "egg_shortage", "CALM", "GIS"],
            "label": "Avian flu cull → egg supply shortage → CALM pricing windfall → GIS cereal input cost",
        },
    ],
}


def _slug(name: str) -> str:
    """Lowercase, underscore-separated slug for actor IDs."""
    import re
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


def _table_exists(conn: Any, table_name: str) -> bool:
    """Check if a table exists via to_regclass — safe no-op if not."""
    try:
        row = conn.execute(
            text("SELECT to_regclass(:n)").bindparams(n=table_name)
        ).fetchone()
        return bool(row and row[0])
    except Exception:
        return False


def _build_sector_connections(
    engine: Any,
    sector_name: str,
    sector_tickers: list[str],
    subsectors: dict[str, Any],
) -> dict[str, Any]:
    """Build the connection graph for a sector.

    Returns a payload with nodes (companies + concept actors), edges
    (multi-type relationships from holdings, co-trading, supply chain,
    regulators, activists, lineage), clusters, and hardcoded lineage chains.

    All DB queries are parameterized, wrapped in try/except, and
    gracefully degrade if tables are missing.
    """
    from datetime import timedelta

    cache_key = f"{sector_name}"
    cached = _sector_connections_cache.get(cache_key)
    if cached is not None:
        return cached

    today = _today()

    ticker_set = set(sector_tickers)

    # ── Build nodes ────────────────────────────────────────────
    nodes: list[dict[str, Any]] = []
    node_ids: set[str] = set()

    def add_node(node: dict[str, Any]) -> None:
        nid = node["id"]
        if nid not in node_ids:
            node_ids.add(nid)
            nodes.append(node)

    # Company nodes — every ticker in sector, sized by sector_weight
    ticker_to_actor: dict[str, dict[str, Any]] = {}
    for sub_name, sub in subsectors.items():
        sub_weight = sub.get("weight", 0.1)
        for actor in sub.get("actors", []) if isinstance(sub, dict) else []:
            tk = actor.get("ticker")
            if not tk:
                continue
            ticker_to_actor[tk] = actor
            size = round(sub_weight * actor.get("weight", 0.1) * 1000, 2)
            add_node({
                "id": tk,
                "label": actor.get("name", tk),
                "type": "company",
                "size": max(size, 20),
                "sector_weight": round(sub_weight * actor.get("weight", 0.1), 4),
                "subsector": sub_name,
            })

    # Concept actor nodes from the sector_map
    concept_types = {"person", "family_office", "regulator", "commodity", "macro", "event", "trade_org"}
    for sub_name, sub in subsectors.items():
        if not isinstance(sub, dict):
            continue
        for actor in sub.get("actors", []):
            if actor.get("type") in concept_types and not actor.get("ticker"):
                slug = _slug(actor.get("name", ""))
                if not slug:
                    continue
                add_node({
                    "id": slug,
                    "label": actor.get("name", slug),
                    "type": actor.get("type", "concept"),
                    "size": 40,
                    "description": actor.get("description", ""),
                })

    # Static activist / family-office nodes
    for slug, info in _ACTIVIST_HOLDERS.items():
        if any(t in ticker_set for t in info["targets"]):
            add_node({
                "id": slug,
                "label": info["label"],
                "type": info["type"],
                "size": 60,
            })

    # Regulator nodes
    for slug, info in _REGULATOR_THREATS.items():
        if any(t in ticker_set for t in info["targets"]):
            add_node({
                "id": slug,
                "label": info["label"],
                "type": "regulator",
                "size": 55,
            })

    # Commodity nodes for supply chain
    commodity_needed: set[str] = set()
    for tk, inputs in _SUPPLY_CHAIN.items():
        if tk in ticker_set:
            commodity_needed.update(inputs)
    for c in commodity_needed:
        add_node({
            "id": f"commodity_{c}",
            "label": c.replace("_", " ").title(),
            "type": "commodity",
            "size": 35,
        })

    # GLP-1 pressure nodes
    for slug, info in _GLP1_PRESSURE.items():
        if any(t in ticker_set for t in info["targets"]):
            add_node({
                "id": slug,
                "label": info["label"],
                "type": "company",
                "size": 50,
            })

    # ── Build edges ───────────────────────────────────────────
    edges: list[dict[str, Any]] = []

    def add_edge(source: str, target: str, etype: str, strength: float,
                 evidence: str, confidence: str = "derived") -> None:
        if source in node_ids and target in node_ids and source != target:
            edges.append({
                "source": source,
                "target": target,
                "type": etype,
                "strength": round(strength, 3),
                "evidence": evidence,
                "confidence": confidence,
            })

    # Static edges: activist/private holders → targets
    for slug, info in _ACTIVIST_HOLDERS.items():
        for tk in info["targets"]:
            if tk in ticker_set:
                add_edge(slug, tk, info["kind"], 0.8, info["evidence"], "confirmed")

    # Supply chain edges
    for tk, inputs in _SUPPLY_CHAIN.items():
        if tk in ticker_set:
            for c in inputs:
                add_edge(f"commodity_{c}", tk, "supply_chain", 0.6,
                         f"{c} is a primary input cost for {tk}", "confirmed")

    # Regulator threat edges
    for slug, info in _REGULATOR_THREATS.items():
        for tk in info["targets"]:
            if tk in ticker_set:
                add_edge(slug, tk, "regulatory_threat", 0.5, info["evidence"], "confirmed")

    # GLP-1 demand destruction edges
    for slug, info in _GLP1_PRESSURE.items():
        for tk in info["targets"]:
            if tk in ticker_set:
                add_edge(slug, tk, "demand_destruction", 0.55, info["evidence"], "estimated")

    # ── Dynamic DB-driven edges ───────────────────────────────
    if not sector_tickers:
        payload = {"nodes": nodes, "edges": edges, "clusters": [],
                   "lineage": _LINEAGE_CHAINS.get(sector_name, [])}
        _sector_connections_cache.set(cache_key, payload)
        return payload

    placeholders = ", ".join(f":t{i}" for i in range(len(sector_tickers)))
    ticker_params = {f"t{i}": t for i, t in enumerate(sector_tickers)}
    lookback_60 = today - timedelta(days=60)
    lookback_14 = today - timedelta(days=14)

    # 1) Common 13F holders → edges between tickers that share top holders
    try:
        with engine.connect() as conn:
            if _table_exists(conn, "institutional_holdings"):
                rows = conn.execute(
                    text(
                        "SELECT ticker, holder_name, shares_held "
                        "FROM " + REPORTED_HOLDINGS + " "
                        "WHERE ticker IN (" + placeholders + ") "
                        "AND report_date = (SELECT MAX(report_date) FROM " + REPORTED_HOLDINGS + " "
                        "                   WHERE ticker IN (" + placeholders + "))"
                    ),
                    ticker_params,
                ).fetchall()
                holder_to_tickers: dict[str, set[str]] = {}
                for r in rows:
                    holder_to_tickers.setdefault(r[1], set()).add(r[0])
                pair_shared: dict[tuple[str, str], int] = {}
                for holder, tks in holder_to_tickers.items():
                    tk_list = sorted(tks)
                    for i in range(len(tk_list)):
                        for j in range(i + 1, len(tk_list)):
                            pair_shared[(tk_list[i], tk_list[j])] = (
                                pair_shared.get((tk_list[i], tk_list[j]), 0) + 1
                            )
                max_shared = max(pair_shared.values()) if pair_shared else 1
                # Rank by shared-holder count; cap at top 50 edges to keep the
                # graph legible and avoid being swamped by index-fund overlaps.
                ranked_pairs = sorted(
                    [(pair, count) for pair, count in pair_shared.items() if count >= 2],
                    key=lambda x: x[1],
                    reverse=True,
                )[:50]
                for (a, b), count in ranked_pairs:
                    add_edge(
                        a, b, "common_13f_holder",
                        count / max_shared,
                        f"{count} shared top institutional holders",
                        "confirmed",
                    )
    except Exception as exc:
        log.warning("connections: institutional_holdings failed: {e}", e=str(exc))

    # 2) Co-insider buy clusters (tickers with buys within 7d of each other)
    try:
        with engine.connect() as conn:
            if _table_exists(conn, "insider_trades"):
                params = {**ticker_params, "d60": lookback_60}
                rows = conn.execute(
                    text(
                        "SELECT ticker, trade_date, trade_type FROM insider_trades "
                        "WHERE ticker IN (" + placeholders + ") "
                        "AND trade_date >= :d60 "
                        "AND trade_type IN ('P','Purchase','Buy')"
                    ),
                    params,
                ).fetchall()
                ticker_dates: dict[str, list[Any]] = {}
                for r in rows:
                    if r[1]:
                        ticker_dates.setdefault(r[0], []).append(r[1])
                tk_list = sorted(ticker_dates.keys())
                for i in range(len(tk_list)):
                    for j in range(i + 1, len(tk_list)):
                        overlap = 0
                        for d1 in ticker_dates[tk_list[i]]:
                            for d2 in ticker_dates[tk_list[j]]:
                                if abs((d1 - d2).days) <= 7:
                                    overlap += 1
                                    break
                        if overlap >= 1:
                            add_edge(
                                tk_list[i], tk_list[j], "co_insider_activity",
                                min(overlap / 5.0, 1.0),
                                f"{overlap} overlapping insider buys within 7 days",
                                "derived",
                            )
    except Exception as exc:
        log.warning("connections: insider_trades failed: {e}", e=str(exc))

    # 3) Co-congressional trades within 14 days
    try:
        with engine.connect() as conn:
            if _table_exists(conn, "congressional_trades"):
                params = {**ticker_params, "d60": lookback_60}
                rows = conn.execute(
                    text(
                        "SELECT ticker, disclosure_date FROM congressional_trades "
                        "WHERE ticker IN (" + placeholders + ") "
                        "AND disclosure_date >= :d60 AND disclosure_date <= CURRENT_DATE"
                    ),
                    params,
                ).fetchall()
                ticker_dates2: dict[str, list[Any]] = {}
                for r in rows:
                    if r[1]:
                        ticker_dates2.setdefault(r[0], []).append(r[1])
                tk_list = sorted(ticker_dates2.keys())
                for i in range(len(tk_list)):
                    for j in range(i + 1, len(tk_list)):
                        overlap = 0
                        for d1 in ticker_dates2[tk_list[i]]:
                            for d2 in ticker_dates2[tk_list[j]]:
                                if abs((d1 - d2).days) <= 14:
                                    overlap += 1
                                    break
                        if overlap >= 1:
                            add_edge(
                                tk_list[i], tk_list[j], "co_congress_trade",
                                min(overlap / 4.0, 1.0),
                                f"{overlap} overlapping congressional trades within 14 days",
                                "derived",
                            )
    except Exception as exc:
        log.warning("connections: congressional_trades failed: {e}", e=str(exc))

    # 4) Dark-pool co-accumulation
    try:
        with engine.connect() as conn:
            if _table_exists(conn, "dark_pool_weekly"):
                params = {**ticker_params, "d14": lookback_14}
                rows = conn.execute(
                    text(
                        "SELECT ticker, SUM(short_volume) AS sv, SUM(total_volume) AS tv "
                        "FROM dark_pool_weekly "
                        "WHERE ticker IN (" + placeholders + ") "
                        "AND report_date >= :d14 AND short_volume IS NOT NULL "
                        "GROUP BY ticker"
                    ),
                    params,
                ).fetchall()
                accumulators: list[str] = []
                for r in rows:
                    tv = float(r[2] or 0)
                    sv = float(r[1] or 0)
                    if tv > 0 and sv / tv < 0.40:
                        accumulators.append(r[0])
                for i in range(len(accumulators)):
                    for j in range(i + 1, len(accumulators)):
                        add_edge(
                            accumulators[i], accumulators[j],
                            "co_dark_pool_accumulation", 0.5,
                            "Both showing dark-pool accumulation (short/total < 40%)",
                            "derived",
                        )
    except Exception as exc:
        log.warning("connections: dark_pool_weekly failed: {e}", e=str(exc))

    # 5) Lever pullers → ticker (reuse existing function)
    try:
        from intelligence.lever_pullers import get_lever_pullers
        all_lps = get_lever_pullers(engine)
        for lp in all_lps:
            tk = lp.get("ticker")
            if tk in ticker_set:
                slug = _slug(lp.get("name") or lp.get("actor") or "")
                if slug:
                    add_node({
                        "id": slug,
                        "label": lp.get("name") or lp.get("actor") or slug,
                        "type": "lever_puller",
                        "size": 45,
                    })
                    add_edge(slug, tk, "lever_puller", 0.7,
                             lp.get("reason", "Identified lever puller"), "derived")
    except Exception as exc:
        log.debug("connections: lever_pullers skipped: {e}", e=str(exc))

    # 6) Convergence signals (+ sec_filing / chokepoint_crossing annotations)
    try:
        from intelligence.trust_scorer import TrustScorer
        ts = TrustScorer(engine)
        for c in ts.get_convergence_alerts():
            tk = c.get("ticker")
            if tk not in ticker_set:
                continue
            slug = f"convergence_{tk}"
            add_node({
                "id": slug,
                "label": f"Convergence: {tk}",
                "type": "event",
                "size": 40,
            })
            # Convergence edge — includes new signal_type booleans so the
            # frontend can paint a badge when SEC filings or chokepoint
            # crossings back the convergence event.
            signal_types = [s.get("source_type") for s in c.get("sources", [])]
            if c.get("has_sec_filing"):
                signal_types.append("sec_filing")
            if c.get("has_chokepoint_crossing"):
                signal_types.append("chokepoint_crossing")
            evidence = c.get("description") or (
                f"Multi-source convergence ({', '.join(sorted(set(signal_types)))})"
            )
            conv_edge = {
                "source": slug,
                "target": tk,
                "type": "convergence",
                "strength": round(0.65, 3),
                "evidence": evidence,
                "confidence": "derived",
                "signal_types": sorted(set(signal_types)),
                "has_sec_filing": bool(c.get("has_sec_filing")),
                "has_chokepoint_crossing": bool(c.get("has_chokepoint_crossing")),
            }
            if slug in node_ids and tk in node_ids and slug != tk:
                edges.append(conv_edge)

        # 6b) SEC filings + chokepoint crossings as standalone signal edges
        for tk in sector_tickers:
            try:
                sec_signals = ts._score_sec_filing(tk)
            except Exception:
                sec_signals = []
            for s in sec_signals[:3]:
                slug = f"sec_filing_{tk}"
                add_node({
                    "id": slug,
                    "label": f"SEC {s.get('source_id', '10-K')}: {tk}",
                    "type": "sec_filing",
                    "size": 32,
                })
                add_edge(
                    slug, tk, "sec_filing",
                    0.9,
                    f"{s.get('source_id', 'SEC filing')} "
                    f"{s.get('signal_date', '')} (confirmed)",
                    "confirmed",
                )
                break  # one badge per ticker is enough

            try:
                choke_signals = ts._score_chokepoint_crossing(tk)
            except Exception:
                choke_signals = []
            for s in choke_signals[:3]:
                slug = f"chokepoint_{tk}"
                meta = s.get("metadata", {}) or {}
                add_node({
                    "id": slug,
                    "label": f"Chokepoint: {meta.get('input_type', 'supply')}",
                    "type": "chokepoint_crossing",
                    "size": 32,
                })
                add_edge(
                    slug, tk, "chokepoint_crossing",
                    0.6,
                    f"Chokepoint score "
                    f"{meta.get('chokepoint_score', 0):.2f} on "
                    f"{meta.get('input_type', 'input')}",
                    s.get("confidence", "derived"),
                )
                break
    except Exception as exc:
        log.debug("connections: convergence skipped: {e}", e=str(exc))

    # ── Clusters (from co-activity edges) ─────────────────────
    clusters: list[dict[str, Any]] = []
    insider_cluster = sorted({
        e["source"] for e in edges if e["type"] == "co_insider_activity"
    } | {
        e["target"] for e in edges if e["type"] == "co_insider_activity"
    })
    if insider_cluster:
        clusters.append({
            "name": f"Insider buy cluster ({sector_name})",
            "tickers": insider_cluster[:15],
            "signal": "co-insider accumulation",
        })
    dp_cluster = sorted({
        e["source"] for e in edges if e["type"] == "co_dark_pool_accumulation"
    } | {
        e["target"] for e in edges if e["type"] == "co_dark_pool_accumulation"
    })
    if dp_cluster:
        clusters.append({
            "name": f"Dark-pool accumulation cluster ({sector_name})",
            "tickers": dp_cluster[:15],
            "signal": "institutional stealth buying",
        })

    payload = {
        "nodes": nodes,
        "edges": edges,
        "clusters": clusters,
        "lineage": _LINEAGE_CHAINS.get(sector_name, []),
    }
    _sector_connections_cache.set(cache_key, payload)
    return payload


_SANKEY_CACHE_TTL: float = 300.0  # 5 minutes
_sankey_cache: TTLCache = TTLCache(ttl=_SANKEY_CACHE_TTL, max_size=5)


@router.get("/sankey")
def get_sankey_data(
    as_of: str | None = None,
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Return capital flow data formatted for Sankey visualization.

    Nodes: sectors, subsectors, actors (3 levels).
    Links: weighted by relative performance vs SPY (positive = inflow, negative = outflow).
    Includes historical snapshots for time scrubbing.
    """
    cache_key = as_of or "today"
    cached = _sankey_cache.get(cache_key)
    if cached is not None:
        return _with_provenance(cached, _PROV_SANKEY)

    from datetime import date, timedelta
    from analysis.sector_map import SECTOR_MAP

    engine = get_db_engine()
    today = date.fromisoformat(as_of) if as_of else _today()

    # Build nodes and links from sector map + live data
    nodes = []
    links = []
    node_idx = {}

    def get_node_id(name, level):
        key = f"{level}:{name}"
        if key not in node_idx:
            node_idx[key] = len(nodes)
            nodes.append({"id": node_idx[key], "name": name, "level": level})
        return node_idx[key]

    # Source node (market)
    market_id = get_node_id("Market", "root")

    # Get price changes for relative performance
    price_changes: dict[str, float] = {}
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT fr.name,
                    (SELECT rs2.value FROM resolved_series rs2
                     WHERE rs2.feature_id = fr.id
                     ORDER BY rs2.obs_date DESC LIMIT 1) as latest,
                    (SELECT rs3.value FROM resolved_series rs3
                     WHERE rs3.feature_id = fr.id
                       AND rs3.obs_date <= :d30
                     ORDER BY rs3.obs_date DESC LIMIT 1) as prev
                FROM feature_registry fr
                WHERE fr.name LIKE '%\\_full' ESCAPE '\\'
                  AND fr.family IN ('equity', 'crypto', 'commodity', 'rates', 'credit')
                  AND EXISTS (
                      SELECT 1 FROM resolved_series rs4
                      WHERE rs4.feature_id = fr.id AND rs4.obs_date >= :recent
                  )
            """), {"d30": today - timedelta(days=30), "recent": today - timedelta(days=7)}).fetchall()
            for r in rows:
                if r[1] and r[2] and float(r[2]) != 0:
                    price_changes[r[0]] = round((float(r[1]) - float(r[2])) / float(r[2]), 5)
    except Exception as exc:
        log.debug("Flows: price changes query failed: {e}", e=str(exc))

    # SPY benchmark
    spy_change = price_changes.get("spy_full", 0)

    # Build Sankey from sector map
    for sector_name, sector in SECTOR_MAP.items():
        etf = sector.get("etf", "")
        etf_key = f"{etf.lower()}_full"
        sector_perf = price_changes.get(etf_key, 0) - spy_change

        sector_id = get_node_id(sector_name, "sector")

        # Market → Sector link (weighted by absolute flow)
        flow_value = max(0.1, abs(sector_perf) * 1000)
        links.append({
            "source": market_id if sector_perf >= 0 else sector_id,
            "target": sector_id if sector_perf >= 0 else market_id,
            "value": round(flow_value, 2),
            "flow_pct": round(sector_perf * 100, 2),
            "direction": "inflow" if sector_perf >= 0 else "outflow",
            "label": f"{sector_name}: {'+'if sector_perf>=0 else ''}{sector_perf*100:.1f}% vs SPY",
        })

        # Sector → Subsectors
        for sub_name, sub in sector.get("subsectors", {}).items():
            sub_id = get_node_id(f"{sector_name}/{sub_name}", "subsector")
            sub_weight = sub.get("weight", 0.5)

            # Subsector inherits sector flow, weighted
            sub_flow = flow_value * sub_weight
            links.append({
                "source": sector_id,
                "target": sub_id,
                "value": round(sub_flow, 2),
                "flow_pct": round(sector_perf * 100 * sub_weight, 2),
                "direction": "inflow" if sector_perf >= 0 else "outflow",
            })

            # Subsector → Actors
            for actor in sub.get("actors", []):
                ticker = actor.get("ticker")
                if not ticker:
                    continue
                actor_id = get_node_id(ticker, "actor")
                tk_key = f"{ticker.lower().replace('-','_')}_full"
                actor_perf = price_changes.get(tk_key, 0) - spy_change
                actor_flow = max(0.05, abs(actor_perf) * 1000) * actor.get("weight", 0.1)

                links.append({
                    "source": sub_id,
                    "target": actor_id,
                    "value": round(actor_flow, 2),
                    "flow_pct": round(actor_perf * 100, 2),
                    "direction": "inflow" if actor_perf >= 0 else "outflow",
                    "ticker": ticker,
                    "actor_name": actor.get("name"),
                })

    # Get historical snapshots for time slider
    snapshots = []
    try:
        with engine.connect() as conn:
            snap_rows = conn.execute(text(
                "SELECT snapshot_date, relative_strength, narrative "
                "FROM capital_flow_snapshots "
                "ORDER BY snapshot_date DESC LIMIT 30"
            )).fetchall()
            for r in snap_rows:
                snapshots.append({
                    "date": str(r[0]),
                    "relative_strength": r[1] if isinstance(r[1], dict) else {},
                    "narrative": (r[2] or "")[:200],
                })
    except Exception as exc:
        log.debug("Flows: sector analytical snapshots query failed: {e}", e=str(exc))

    # ── Actionable setups: tickers at thematic intersections ──
    setups = []
    opts_map: dict[str, dict] = {}
    try:
        opts_map = _recent_options_map(engine, today)
    except Exception as exc:
        log.debug("Flows: options map query failed: {e}", e=str(exc))

    # Score each actor by thematic relevance
    for sector_name, sector in SECTOR_MAP.items():
        for sub_name, sub in sector.get("subsectors", {}).items():
            for actor in sub.get("actors", []):
                ticker = actor.get("ticker")
                if not ticker:
                    continue
                tk_key = f"{ticker.lower().replace('-','_')}_full"
                perf = price_changes.get(tk_key, 0) - spy_change
                opts_data = opts_map.get(ticker)
                themes = []

                # Thematic tagging
                desc = (actor.get("description", "") + " " + sub_name + " " + sector_name).lower()
                if any(k in desc for k in ["defense", "military", "government", "dod"]):
                    themes.append("Defense Spending")
                if any(k in desc for k in ["ai", "semiconductor", "chip", "compute", "gpu"]):
                    themes.append("AI / Compute")
                if any(k in desc for k in ["energy", "oil", "gas", "lng"]):
                    themes.append("Energy Security")
                if any(k in desc for k in ["healthcare", "pharma", "biotech"]):
                    themes.append("Healthcare")
                if any(k in desc for k in ["fintech", "payment", "bank"]):
                    themes.append("Financials")
                if any(k in desc for k in ["cloud", "software", "saas"]):
                    themes.append("Cloud / Software")

                if not themes:
                    continue

                # Build setup with actionable info
                setup = {
                    "ticker": ticker,
                    "name": actor.get("name"),
                    "sector": sector_name,
                    "subsector": sub_name,
                    "themes": themes,
                    "perf_vs_spy": round(perf * 100, 2),
                    "influence": round(sub.get("weight", 0) * actor.get("weight", 0), 4),
                }

                # Options insight
                if opts_data:
                    setup["options"] = opts_data
                    pcr = opts_data.get("pcr", 1.0)
                    iv = opts_data.get("iv")

                    # Generate action
                    if perf < -0.03 and pcr < 0.8 and iv and iv < 0.4:
                        setup["action"] = "Potential entry — pullback with bullish options flow and cheap IV"
                        setup["action_type"] = "BUY"
                    elif perf > 0.05 and pcr > 1.2:
                        setup["action"] = "Caution — outperforming but heavy put buying signals hedging"
                        setup["action_type"] = "WATCH"
                    elif perf < -0.05 and pcr > 1.3:
                        setup["action"] = "Bearish setup — underperforming with put accumulation"
                        setup["action_type"] = "AVOID"
                    elif iv and iv < 0.25:
                        setup["action"] = f"IV cheap ({iv*100:.0f}%) — options are historically inexpensive"
                        setup["action_type"] = "OPTIONS"
                    elif len(themes) >= 2:
                        setup["action"] = f"Multi-theme exposure ({', '.join(themes[:2])}) — monitor for catalyst"
                        setup["action_type"] = "WATCH"

                if "action" in setup:
                    setups.append(setup)

    # ── Physics scoring: wire dealer gamma, momentum, news energy ──
    _apply_physics_scores(engine, today, setups)

    # Sort by physics composite (highest force first), fallback to theme count + perf
    setups.sort(
        key=lambda s: (
            s.get("physics", {}).get("composite", 0),
            len(s["themes"]),
            abs(s.get("perf_vs_spy", 0)),
        ),
        reverse=True,
    )

    # Market posture
    inflow_count = sum(
        1
        for link in links
        if link.get("direction") == "inflow" and link.get("source") == market_id
    )
    outflow_count = sum(
        1
        for link in links
        if link.get("direction") == "outflow" and link.get("source") != market_id
    )
    posture = "RISK-ON" if inflow_count > outflow_count * 1.5 else "RISK-OFF" if outflow_count > inflow_count * 1.5 else "MIXED"

    result = {
        "nodes": nodes,
        "links": links,
        "setups": setups[:15],
        "posture": posture,
        "snapshots": snapshots,
        "as_of": today.isoformat(),
        "spy_30d": round(spy_change * 100, 2),
        "node_count": len(nodes),
        "link_count": len(links),
    }

    _sankey_cache.set(cache_key, result)
    return _with_provenance(result, _PROV_SANKEY)


def _apply_physics_scores(engine, today, setups: list) -> None:
    """Enrich setups with dealer gamma, momentum, and news energy physics scores.

    Mutates each setup dict in place, adding a ``physics`` sub-dict.  Any
    component that fails (missing data, DB error) is silently skipped so the
    setup still shows with whatever physics data is available.
    """
    from api.dependencies import get_pit_store

    # -- 1) Dealer Gamma (per-ticker) ------------------------------------
    gex_by_ticker: dict[str, dict] = {}
    try:
        from physics.dealer_gamma import DealerGammaEngine
        dge = DealerGammaEngine(engine)
        tickers = {s["ticker"] for s in setups if s.get("ticker")}
        for ticker in tickers:
            try:
                result = dge.compute_gex_profile(ticker, today)
                if "error" not in result:
                    gex_by_ticker[ticker] = result
            except Exception as exc:
                log.debug("Flows: GEX profile failed for {t}: {e}", t=ticker, e=str(exc))
    except Exception as exc:
        log.debug("Dealer gamma engine unavailable: {e}", e=str(exc))

    # -- 2) News Momentum (market-wide) ----------------------------------
    momentum_result = None
    try:
        from physics.momentum import NewsMomentumAnalyzer
        pit = get_pit_store()
        nma = NewsMomentumAnalyzer(engine, pit)
        momentum_result = nma.analyze(today)
        if not momentum_result.available:
            momentum_result = None
    except Exception as exc:
        log.debug("News momentum unavailable: {e}", e=str(exc))

    # -- 3) News Energy (market-wide) ------------------------------------
    news_energy_result = None
    try:
        from physics.news_energy import NewsEnergyEngine
        pit = get_pit_store()
        nee = NewsEnergyEngine(engine, pit)
        news_energy_result = nee.analyze(today)
        if not news_energy_result.get("energy_by_source"):
            news_energy_result = None
    except Exception as exc:
        log.debug("News energy engine unavailable: {e}", e=str(exc))

    # -- 4) Score each setup ---------------------------------------------
    for setup in setups:
        ticker = setup.get("ticker")
        physics: dict = {}
        composite_parts: list[float] = []

        # GEX ---------------------------------------------------------------
        gex_data = gex_by_ticker.get(ticker) if ticker else None
        if gex_data:
            gex_norm = gex_data.get("gex_normalized", 0)
            regime = gex_data.get("regime", "NEUTRAL")
            physics["gex"] = round(gex_norm, 4)
            physics["gex_regime"] = regime
            if regime == "SHORT_GAMMA":
                physics["gex_interpretation"] = (
                    "Dealers short gamma \u2014 moves will be amplified"
                )
            elif regime == "LONG_GAMMA":
                physics["gex_interpretation"] = (
                    "Dealers long gamma \u2014 moves will be dampened"
                )
            else:
                physics["gex_interpretation"] = (
                    "Neutral gamma \u2014 no strong dealer hedging bias"
                )
            # Map to 0..1 score: short gamma = high force
            gex_score = min(1.0, max(0.0, (-gex_norm + 1) / 2))
            composite_parts.append(gex_score * 0.4)  # 40 % weight

        # Momentum -----------------------------------------------------------
        if momentum_result:
            trend = momentum_result.sentiment_trend
            direction = momentum_result.momentum_direction
            energy_state = momentum_result.energy_state

            physics["momentum_trend"] = trend
            physics["momentum_direction"] = direction
            physics["momentum_energy"] = energy_state

            interp_parts = []
            if direction == "accelerating":
                interp_parts.append("Accelerating")
            elif direction == "decelerating":
                interp_parts.append("Decelerating")
            else:
                interp_parts.append("Stable")

            if trend == "rising":
                interp_parts.append("uptrend")
            elif trend == "falling":
                interp_parts.append("downtrend")
            else:
                interp_parts.append("trend")

            interp_parts.append(
                "\u2014 momentum confirms direction"
                if direction == "accelerating"
                else "\u2014 momentum fading"
                if direction == "decelerating"
                else "\u2014 momentum neutral"
            )
            physics["momentum_interpretation"] = " ".join(interp_parts)

            # Score: accelerating + high energy = strongest
            mom_score = (
                (0.5 if direction == "accelerating" else 0.2 if direction == "decelerating" else 0.0)
                + (0.5 if energy_state == "high" else 0.25 if energy_state == "medium" else 0.0)
            )
            composite_parts.append(mom_score * 0.3)  # 30 % weight

        # News Energy --------------------------------------------------------
        if news_energy_result:
            total_energy = news_energy_result.get("total_news_energy", 0)
            coherence = news_energy_result.get("coherence", {}).get("coherence", 0)
            regime_eq = news_energy_result.get("regime_signal", {}).get("equilibrium", True)

            physics["news_energy"] = round(total_energy, 4)
            physics["news_coherence"] = round(coherence, 3)
            physics["news_regime_equilibrium"] = regime_eq

            if total_energy > 10:
                physics["news_interpretation"] = (
                    "Elevated news energy \u2014 catalyst-driven move likely"
                )
            elif total_energy > 3:
                physics["news_interpretation"] = (
                    "Building news energy \u2014 watch for continuation"
                )
            else:
                physics["news_interpretation"] = (
                    "Low news energy \u2014 intelligence streams quiet"
                )

            # Score: high energy + high coherence = high force
            energy_score = min(1.0, total_energy / 10.0) * 0.6 + min(1.0, coherence) * 0.4
            composite_parts.append(energy_score * 0.3)  # 30 % weight

        # Composite ----------------------------------------------------------
        composite = sum(composite_parts) if composite_parts else 0.0
        physics["composite"] = round(composite, 4)

        if composite > 0.6:
            physics["force_label"] = "HIGH FORCE"
        elif composite > 0.3:
            physics["force_label"] = "MODERATE"
        else:
            physics["force_label"] = "LOW FORCE"

        # -- Enhance action text with physics context -----------------------
        gex_regime = physics.get("gex_regime")
        mom_dir = physics.get("momentum_direction")
        news_e = physics.get("news_energy", 0)
        old_action = setup.get("action", "")

        if gex_regime == "SHORT_GAMMA" and mom_dir == "accelerating":
            setup["action"] = (
                f"High-force setup \u2014 dealers amplifying, momentum confirming. "
                f"{old_action}"
            )
        elif news_e and news_e > 5:
            setup["action"] = (
                f"Catalyst-driven \u2014 elevated news energy, watch for continuation. "
                f"{old_action}"
            )
        elif composite > 0.5:
            setup["action"] = (
                f"Physics confirm ({physics['force_label'].lower()}). {old_action}"
            )

        setup["physics"] = physics


@router.get("/gaps")
def get_gaps(_token: str = Depends(require_auth)) -> dict[str, Any]:
    """Return data gap analysis across the sector map."""
    from analysis.research_agent import analyze_gaps
    engine = get_db_engine()
    return analyze_gaps(engine)


@router.post("/research")
def run_research(_token: str = Depends(require_auth)) -> dict[str, Any]:
    """Run a full research sweep — gaps, hypotheses, LLM actor analysis."""
    from analysis.research_agent import run_full_research
    engine = get_db_engine()
    return run_full_research(engine)


@router.post("/fill-gaps")
def fill_gaps(_token: str = Depends(require_auth)) -> dict[str, Any]:
    """Fill missing stock data from the sector map."""
    from analysis.research_agent import fill_missing_stocks
    engine = get_db_engine()
    return fill_missing_stocks(engine)


@router.post("/test-hypotheses")
def test_hypotheses(_token: str = Depends(require_auth)) -> dict[str, Any]:
    """Run backtesting on all CANDIDATE hypotheses.

    Tests lead/lag relationships using lagged cross-correlation
    and updates hypothesis states to PASSED/FAILED/TESTING.
    """
    from analysis.hypothesis_tester import run_all_tests
    engine = get_db_engine()
    return run_all_tests(engine)


# ── Global Money Flow Map ─────────────────────────────────────────────

_MONEY_MAP_TTL: float = 900.0  # 15 minutes
_money_map_cache: TTLCache = TTLCache(ttl=_MONEY_MAP_TTL, max_size=1)


@router.get("/money-map")
def get_money_map(_token: str = Depends(require_auth)) -> dict[str, Any]:
    """Return the full global money flow map.

    Aggregates Fed balance sheet, banking credit, market prices, sector
    rotation, options positioning, dark pool signals, insider/congressional
    trades, and trust scorer convergence into a single hierarchical structure.

    Cached for 15 minutes. Synchronous database work runs in FastAPI's worker
    pool so a slow build cannot block the main request event loop.
    """
    # Background job ``money_map`` (intelligence/api_precompute.py) keeps a
    # stored copy; the live build below only runs before its first result.
    from api.precompute_serving import read_precomputed

    stored, meta = read_precomputed("flows.money_map")
    if stored is not None:
        stored["precompute"] = meta
        return _with_provenance(stored, _PROV_MONEY_MAP)

    cached = _money_map_cache.get("money_map")
    if cached is not None:
        log.debug("Money map cache hit")
        return _with_provenance(cached, _PROV_MONEY_MAP)

    from analysis.money_flow import build_flow_map
    engine = get_db_engine()
    result = build_flow_map(engine)

    _money_map_cache.set("money_map", result)

    return _with_provenance(result, _PROV_MONEY_MAP)


# ── Company drill-down endpoint ───────────────────────────────────────


@router.get("/company/{ticker}")
def get_company_drill(
    ticker: str,
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Drill into a company: power players, actions, and connections.

    Returns actors (insiders, congressional holders, fund managers),
    their recent actions, dollar amounts, and trust scores.
    """
    from analysis.money_flow import get_company_drill as _get_company_drill

    # Plain ``def``: FastAPI runs this in the threadpool, so both the drill
    # query and the blocking provenance probes stay off the event loop.
    engine = get_db_engine()
    result = _get_company_drill(engine, ticker)
    if not isinstance(result, dict):
        return result
    return _with_provenance(result, _PROV_COMPANY)


# ── Aggregated dollar flow endpoint ─────────────────────────────────────

_AGG_FLOW_TTL: float = 300.0  # 5 minutes
_agg_flow_cache: TTLCache = TTLCache(ttl=_AGG_FLOW_TTL, max_size=20)


@router.get("/aggregated")
async def get_aggregated_flows(
    sector: str | None = None,
    period: str = "weekly",
    days: int = 30,
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Return aggregated dollar flows across all sectors and actor tiers.

    Answers questions like "how much money moved into tech this week?"
    with real USD amounts from normalized signal sources.

    Query Parameters:
        sector: Optional sector name to include time series data for.
        period: 'daily' or 'weekly' for time series buckets (default 'weekly').
        days: Lookback window in days (default 30).

    Returns:
        Dict with by_sector, by_actor_tier, rotation_matrix, and optionally
        time_series (when sector is specified).
    """
    import asyncio

    cache_key = f"{sector}:{period}:{days}"

    cached = _agg_flow_cache.get(cache_key)
    if cached is not None:
        log.debug("Aggregated flow cache hit")
        return cached

    def _compute():
        from analysis.flow_aggregator import get_full_aggregation
        return get_full_aggregation(get_db_engine(), sector=sector, period=period, days=days)

    result = await asyncio.to_thread(_compute)
    _agg_flow_cache.set(cache_key, result)

    return result


@router.get("/momentum/{ticker}")
def get_flow_momentum(
    ticker: str,
    days: int = 30,
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Return dollar flow momentum for a specific ticker.

    Compares 5-day average net flow against 20-day average to detect
    smart money accumulation or distribution.

    Path Parameters:
        ticker: Stock ticker symbol.

    Query Parameters:
        days: Lookback window in days (default 30).
    """
    from analysis.flow_aggregator import compute_flow_momentum

    engine = get_db_engine()
    return compute_flow_momentum(engine, ticker, days=days)


# ---------------------------------------------------------------------------
# Expanded capital flows: 8-layer junction point flow map
# ---------------------------------------------------------------------------

_FLOW_MAP_CACHE_TTL: float = 300.0  # 5 minutes
_flow_map_cache: TTLCache = TTLCache(ttl=_FLOW_MAP_CACHE_TTL, max_size=5)


def _get_flow_map(engine, as_of=None):
    from datetime import date
    from analysis.money_flow_engine import build_flow_map

    cache_key = str(as_of) if as_of else "today"
    cached = _flow_map_cache.get(cache_key)
    if cached is not None:
        log.debug("Flow map cache hit for key={}", cache_key)
        return cached
    log.info("Flow map cache miss for key={}, building flow map...", cache_key)
    flow_map = build_flow_map(engine, as_of=as_of)
    _flow_map_cache.set(cache_key, flow_map)
    return flow_map


@router.get("/flow-map-v2")
async def get_flow_map_v2(_token: str = Depends(require_auth)) -> dict:
    """8-layer junction point flow map with edges."""
    engine = get_db_engine()
    # Blocking build (DB reads + TTLCache); never run it on the event loop.
    flow_map = await asyncio.to_thread(_get_flow_map, engine)
    return flow_map.to_dict()


@router.get("/junction-points")
def get_junction_points(_token: str = Depends(require_auth)) -> dict:
    """All junction points across 8 layers with current values."""
    engine = get_db_engine()
    flow_map = _get_flow_map(engine)

    # Fetch latest updated_at per junction point from DB
    jp_timestamps: dict[str, str] = {}
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT series_key, MAX(created_at) "
                "FROM junction_point_readings "
                "GROUP BY series_key"
            )).fetchall()
            jp_timestamps = {
                row[0]: row[1].isoformat() if row[1] else None
                for row in rows
            }
    except Exception:
        pass

    junction_points = []
    layer_summaries = []

    for layer in flow_map.layers:
        for node in layer.nodes:
            junction_points.append({
                "id": node.id,
                "layer": layer.id,
                "label": node.label,
                "value": node.value,
                "change_1w": node.change_1w,
                "change_1m": node.change_1m,
                "confidence": node.confidence,
                "stress_z": node.z_score,
                "trend": _infer_trend(node),
                "updated_at": jp_timestamps.get(node.id),
                "source": node.source,
            })

        layer_summaries.append({
            "id": layer.id,
            "label": layer.label,
            "order": layer.order,
            "aggregate_value": layer.total_value_usd,
            "aggregate_change_1m": layer.net_flow_1m,
            "dominant_confidence": layer.confidence,
            "stress_z": layer.stress_score,
            "regime": layer.regime,
            "node_count": len(layer.nodes),
        })

    return {
        "junction_points": junction_points,
        "layer_summaries": layer_summaries,
        "total_layers": len(flow_map.layers),
        "total_junction_points": len(junction_points),
        "provenance": _provenance(_PROV_JUNCTION_POINTS),
    }


def _infer_trend(node) -> str:
    """Infer trend string from node changes."""
    if node.change_1m is None:
        return "unknown"
    if node.change_1w is not None and node.change_1m != 0:
        # Compare weekly rate to monthly rate
        weekly_rate = node.change_1w / max(abs(node.change_1m), 1)
        if weekly_rate > 0.4:
            return "accelerating"
        elif weekly_rate < -0.1:
            return "decelerating"
    if node.change_1m > 0:
        return "expanding"
    elif node.change_1m < 0:
        return "contracting"
    return "stable"


@router.get("/layers")
async def get_flow_layers(_token: str = Depends(require_auth)) -> dict:
    """Summary of all 8 junction point layers."""
    engine = get_db_engine()
    # Blocking build (DB reads + TTLCache); never run it on the event loop.
    flow_map = await asyncio.to_thread(_get_flow_map, engine)
    return {
        "layers": [layer.to_dict() for layer in flow_map.layers],
        "edges": [edge.to_dict() for edge in flow_map.edges],
        "global_liquidity_total": flow_map.global_liquidity_total,
        "global_liquidity_change_1m": flow_map.global_liquidity_change_1m,
        "global_policy_score": flow_map.global_policy_score,
    }


@router.get("/layers/{layer_id}")
async def get_flow_layer_detail(layer_id: str, _token: str = Depends(require_auth)) -> dict:
    """Detailed view of a single junction point layer."""
    engine = get_db_engine()
    # Blocking build (DB reads + TTLCache); never run it on the event loop.
    flow_map = await asyncio.to_thread(_get_flow_map, engine)

    layer = next(
        (flow_layer for flow_layer in flow_map.layers if flow_layer.id == layer_id),
        None,
    )
    if layer is None:
        return {
            "error": f"Layer '{layer_id}' not found",
            "available": [flow_layer.id for flow_layer in flow_map.layers],
        }

    # Get edges involving this layer
    layer_edges = [
        e.to_dict() for e in flow_map.edges
        if e.source_layer == layer_id or e.target_layer == layer_id
    ]

    return {
        "layer": layer.to_dict(),
        "edges": layer_edges,
        "inbound_edges": [e for e in layer_edges if e["target_layer"] == layer_id],
        "outbound_edges": [e for e in layer_edges if e["source_layer"] == layer_id],
    }


@router.get("/waterfall")
async def get_flow_waterfall(
    source: str = "fed_balance_sheet",
    _token: str = Depends(require_auth),
) -> dict:
    """Trace money from a source node through all layers."""
    engine = get_db_engine()
    # Blocking build (DB reads + TTLCache); never run it on the event loop.
    flow_map = await asyncio.to_thread(_get_flow_map, engine)

    # Find starting node
    start_node = None
    start_layer = None
    for layer in flow_map.layers:
        for node in layer.nodes:
            if node.id == source:
                start_node = node
                start_layer = layer
                break
        if start_node:
            break

    if start_node is None:
        all_nodes = [
            node.id
            for flow_layer in flow_map.layers
            for node in flow_layer.nodes
        ]
        return {"error": f"Node '{source}' not found", "available_nodes": all_nodes}

    starting_value = start_node.value or 0
    chain = [{
        "layer": start_layer.id,
        "node": start_node.id,
        "label": start_node.label,
        "value": starting_value,
        "attenuation": 0.0,
        "confidence": start_node.confidence,
    }]

    # Follow outbound edges layer by layer
    visited_layers = {start_layer.id}
    current_value = starting_value

    # Sort layers by order
    sorted_layers = sorted(
        flow_map.layers,
        key=lambda flow_layer: flow_layer.order,
    )

    for layer in sorted_layers:
        if layer.id in visited_layers:
            continue

        # Find edges from any visited layer to this layer
        relevant_edges = [
            e for e in flow_map.edges
            if e.source_layer in visited_layers and e.target_layer == layer.id
        ]

        if not relevant_edges:
            continue

        # Sum flow into this layer
        total_flow = sum(e.value_usd for e in relevant_edges)
        if total_flow <= 0 and current_value > 0:
            # Estimate attenuation
            total_flow = current_value * 0.3  # default 30% pass-through

        attenuation = 1.0 - (total_flow / current_value) if current_value > 0 else 1.0
        attenuation = max(0.0, min(1.0, attenuation))

        # Pick the node with highest edge flow
        best_edge = max(relevant_edges, key=lambda e: e.value_usd) if relevant_edges else None
        target_node_id = best_edge.target_node if best_edge else layer.nodes[0].id if layer.nodes else layer.id
        target_label = target_node_id
        for n in layer.nodes:
            if n.id == target_node_id:
                target_label = n.label
                break

        # Best confidence from edges
        edge_conf = best_edge.confidence if best_edge else "estimated"

        chain.append({
            "layer": layer.id,
            "node": target_node_id,
            "label": target_label,
            "value": round(total_flow, 2),
            "attenuation": round(attenuation, 3),
            "confidence": edge_conf,
        })

        visited_layers.add(layer.id)
        current_value = total_flow

    return {
        "source": source,
        "starting_value": starting_value,
        "chain": chain,
    }


@router.get("/orthogonality")
async def get_flow_orthogonality(_token: str = Depends(require_auth)) -> dict:
    """PCA decomposition and correlation matrix of junction point flows."""
    import numpy as np

    engine = get_db_engine()
    # Blocking build (DB reads + TTLCache); never run it on the event loop.
    flow_map = await asyncio.to_thread(_get_flow_map, engine)

    # Collect nodes with numeric values for PCA
    nodes_with_data = []
    for layer in flow_map.layers:
        for node in layer.nodes:
            if node.value is not None and node.change_1m is not None:
                nodes_with_data.append(node)

    if len(nodes_with_data) < 3:
        return {
            "components": [],
            "explained_variance": [],
            "correlation_matrix": {},
            "warning": "Insufficient data for PCA (need 3+ nodes with values)",
        }

    # Build feature matrix: [change_1m, z_score, value_normalized]
    labels = [n.id for n in nodes_with_data]
    values = np.array([n.value for n in nodes_with_data], dtype=float)
    changes = np.array([n.change_1m or 0 for n in nodes_with_data], dtype=float)
    zscores = np.array([n.z_score or 0 for n in nodes_with_data], dtype=float)

    # Normalize values to [0,1] range for comparability
    val_range = values.max() - values.min()
    if val_range > 0:
        values_norm = (values - values.min()) / val_range
    else:
        values_norm = np.zeros_like(values)

    # Feature matrix: each row is a junction point, columns are features
    X = np.column_stack([values_norm, changes / (np.abs(changes).max() or 1), zscores])

    # Center the data
    X_centered = X - X.mean(axis=0)

    # SVD-based PCA (no sklearn dependency needed)
    try:
        U, S, Vt = np.linalg.svd(X_centered, full_matrices=False)
        total_var = (S ** 2).sum()
        explained = [(s ** 2) / total_var for s in S] if total_var > 0 else [0.0] * len(S)

        # Project onto first 2 components
        pc1 = X_centered @ Vt[0]
        pc2 = X_centered @ Vt[1] if len(Vt) > 1 else np.zeros(len(labels))
    except Exception:
        pc1 = np.zeros(len(labels))
        pc2 = np.zeros(len(labels))
        explained = [0.0]

    # Simple K-means clustering (k=3)
    clusters = _simple_kmeans(np.column_stack([pc1, pc2]), k=min(3, len(labels)))

    components = []
    for i, label in enumerate(labels):
        node = nodes_with_data[i]
        components.append({
            "id": label,
            "label": node.label,
            "layer": node.layer,
            "pc1": round(float(pc1[i]), 4),
            "pc2": round(float(pc2[i]), 4),
            "cluster": int(clusters[i]),
            "value": node.value,
            "change_1m": node.change_1m,
        })

    # Correlation matrix (between junction point changes)
    correlation_matrix = {}
    for i in range(len(labels)):
        for j in range(i + 1, len(labels)):
            key = f"{labels[i]}|{labels[j]}"
            # Simple correlation proxy from z-score similarity
            corr = 1.0 - abs(zscores[i] - zscores[j]) / (abs(zscores[i]) + abs(zscores[j]) + 1e-9)
            correlation_matrix[key] = round(float(corr), 3)

    return {
        "components": components,
        "explained_variance": [round(float(e), 4) for e in explained],
        "correlation_matrix": correlation_matrix,
    }


def _simple_kmeans(data, k=3, max_iter=50):
    """Minimal K-means without sklearn."""
    import numpy as np

    n = len(data)
    if n <= k:
        return list(range(n))

    # Initialize with evenly spaced points
    indices = np.linspace(0, n - 1, k, dtype=int)
    centroids = data[indices].copy()
    labels = np.zeros(n, dtype=int)

    for _ in range(max_iter):
        # Assign
        for i in range(n):
            dists = [np.sum((data[i] - c) ** 2) for c in centroids]
            labels[i] = int(np.argmin(dists))
        # Update centroids
        new_centroids = []
        for c in range(k):
            mask = labels == c
            if mask.any():
                new_centroids.append(data[mask].mean(axis=0))
            else:
                new_centroids.append(centroids[c])
        new_centroids = np.array(new_centroids)
        if np.allclose(centroids, new_centroids):
            break
        centroids = new_centroids

    return labels.tolist()


# ══════════════════════════════════════════════════════════════════
# Image Generation Endpoints
# ══════════════════════════════════════════════════════════════════

@router.post("/generate-image/custom")
def generate_custom_image(
    prompt: str,
    style: str = "dark",
    model_tier: str = "fast",
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Generate a custom AI image from a user prompt.

    Paid call (Imagen) — POST only, gated behind GRID_ALLOW_PAID_LLM.
    Registered ahead of ``/generate-image/{image_type}`` so this literal
    path is matched first (Starlette matches routes in registration order).
    """
    from fastapi import HTTPException

    from intelligence.image_gen import generate_custom

    try:
        result = generate_custom(prompt=prompt, style=style, model_tier=model_tier)
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc

    return {
        "type": "custom",
        "image": result.to_dict(),
    }


@router.post("/generate-image/{image_type}")
def generate_flow_image(
    image_type: str,
    style: str = "dark",
    model_tier: str = "fast",
    _token: str = Depends(require_auth),
) -> dict[str, Any]:
    """Generate an AI image from live flow data.

    Image types: flow_infographic, sector_heatmap, junction_dashboard,
    market_briefing, daily_pack.

    Styles: dark, light, cnbc, minimal.
    Model tiers: fast, standard, ultra.

    Paid call (Imagen) — POST only (never a GET, which would spend money
    on every page load / prefetch), gated behind GRID_ALLOW_PAID_LLM.
    """
    from fastapi import HTTPException

    from intelligence.image_gen import (
        generate_flow_infographic,
        generate_sector_heatmap,
        generate_junction_dashboard,
        generate_market_briefing_image,
        generate_daily_briefing_pack,
    )

    engine = get_db_engine()

    generators = {
        "flow_infographic": generate_flow_infographic,
        "sector_heatmap": generate_sector_heatmap,
        "junction_dashboard": generate_junction_dashboard,
        "market_briefing": generate_market_briefing_image,
    }

    if image_type == "daily_pack":
        try:
            results = generate_daily_briefing_pack(engine, style=style)
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        return {
            "type": "daily_pack",
            "images": [r.to_dict() for r in results],
            "count": len(results),
        }

    gen_func = generators.get(image_type)
    if gen_func is None:
        return {
            "error": f"Unknown image type: {image_type}",
            "available": list(generators.keys()) + ["daily_pack"],
        }

    try:
        result = gen_func(engine, style=style, model_tier=model_tier)
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc

    return {
        "type": image_type,
        "image": result.to_dict(),
    }


# ── CDS / Credit Risk ─────────────────────────────────────────────────

@router.get("/cds")
def get_cds_dashboard(_token: str = Depends(require_auth)) -> dict:
    """CDS-equivalent credit risk dashboard from FRED OAS + ETF spreads."""
    from intelligence.cds_tracker import build_cds_dashboard, cds_to_dict

    engine = get_db_engine()
    dashboard = build_cds_dashboard(engine)
    return cds_to_dict(dashboard)


@router.get("/cds/history/{series_key}")
def get_cds_history(
    series_key: str,
    days: int = 365,
    _token: str = Depends(require_auth),
) -> dict:
    """Historical spread data for a CDS proxy series."""
    from intelligence.cds_tracker import CDS_SERIES, _get_spread_history

    if series_key not in CDS_SERIES:
        return {"error": f"Unknown series: {series_key}", "available": list(CDS_SERIES.keys())}

    cfg = CDS_SERIES[series_key]
    history = _get_spread_history(get_db_engine(), cfg["id"], _today(), lookback_days=days)

    return {
        "series_key": series_key,
        "label": cfg["label"],
        "description": cfg["desc"],
        "normal_range": cfg["normal_range"],
        "stress_threshold": cfg["stress_threshold"],
        "data": [{"date": d.isoformat(), "value": v} for d, v in history],
        "count": len(history),
    }


# -- Audio Briefing Endpoints -----------------------------------------------


@router.get("/briefing")
def get_briefing(
    _token: str = Depends(require_auth),
) -> dict:
    """Return the latest saved audio briefing. Read-only.

    Never generates: script writing (LLM) and text-to-speech run only on
    ``POST /briefing``. When no briefing has been saved, returns
    ``status: "not_generated"`` with ``briefing: null`` instead of making one.
    """
    from intelligence.audio_briefing import get_latest_briefing

    latest = get_latest_briefing()
    if latest is None:
        return {
            "status": "not_generated",
            "briefing": None,
            "message": "No audio briefing has been generated yet.",
        }
    return {"status": "SUCCESS", "briefing": latest.to_dict()}


@router.post("/briefing")
async def generate_briefing(
    audio: bool = True,
    _token: str = Depends(require_auth),
) -> dict:
    """Generate a daily intelligence briefing (text + optional audio).

    Explicit write: calls the script LLM and, when ``audio`` is true (the
    default), text-to-speech, saving the MP3 and its JSON sidecar.

    Generation is blocking I/O (local LLM call, then a Kokoro TTS request of
    ~20-60s on CPU), so it runs in a worker thread: grid-api is a single
    uvicorn process and calling it inline would freeze every other request.

    Returns:
        Script text, audio path, flow/credit/thesis summaries.
    """
    import asyncio

    from intelligence.audio_briefing import (
        generate_briefing_audio,
        generate_briefing_script,
    )

    engine = get_db_engine()

    try:
        generate = generate_briefing_audio if audio else generate_briefing_script
        result = await asyncio.to_thread(generate, engine)
    except Exception as exc:
        log.error("Briefing generation failed: {e}", e=str(exc))
        return {"error": str(exc), "status": "FAILED"}

    return {
        "status": "SUCCESS",
        "briefing": result.to_dict(),
    }


@router.get("/briefing/audio")
def get_briefing_audio(_token: str = Depends(require_auth)):
    """Stream the latest briefing audio file.

    Returns the most recent MP3 briefing as a streaming response.
    If no briefing exists, returns a 404-style JSON error.
    """
    from pathlib import Path

    from fastapi.responses import FileResponse

    from intelligence.audio_briefing import get_latest_briefing

    latest = get_latest_briefing()

    if latest is None or latest.audio_path is None:
        return {"error": "No briefing audio found. Generate one via POST /briefing first."}

    audio_path = Path(latest.audio_path)
    if not audio_path.exists():
        return {"error": "Audio file missing from disk.", "path": str(audio_path)}

    return FileResponse(
        path=str(audio_path),
        media_type="audio/mpeg",
        filename=audio_path.name,
    )


@router.get("/briefing/list")
def list_briefings(_token: str = Depends(require_auth)) -> dict:
    """List all saved audio briefings, newest first.

    Returns filename, date, size, and whether a script transcript exists.
    """
    from intelligence.audio_briefing import list_all_briefings

    return {"briefings": list_all_briefings()}


@router.get("/briefing/audio/{filename}")
def get_briefing_audio_by_name(
    filename: str,
    _token: str = Depends(require_auth),
):
    """Stream a specific briefing audio file by filename."""
    from pathlib import Path

    from fastapi.responses import FileResponse

    from intelligence.audio_briefing import get_briefing_by_filename

    briefing = get_briefing_by_filename(filename)
    if briefing is None or briefing.audio_path is None:
        return {"error": f"Briefing '{filename}' not found."}

    audio_path = Path(briefing.audio_path)
    if not audio_path.exists():
        return {"error": "Audio file missing from disk."}

    return FileResponse(
        path=str(audio_path),
        media_type="audio/mpeg",
        filename=audio_path.name,
    )


@router.get("/briefing/detail/{filename}")
def get_briefing_detail(
    filename: str,
    _token: str = Depends(require_auth),
) -> dict:
    """Get full briefing metadata (script, summaries) for a specific recording."""
    from intelligence.audio_briefing import get_briefing_by_filename

    briefing = get_briefing_by_filename(filename)
    if briefing is None:
        return {"error": f"Briefing '{filename}' not found."}

    return {"status": "SUCCESS", "briefing": briefing.to_dict()}
