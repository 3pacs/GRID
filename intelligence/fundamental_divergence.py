"""Fundamental-vs-price divergence detector.

For every ticker with enough capital_flows history + raw_series price
history, build a sector-relative fundamental score and a sector-relative
price score, then flag the ones where the two disagree.

Pure-function, deterministic computation. No LLM, no external APIs —
every input is a parameterized SQL query against ``griddb``.

Scoring
-------
Fundamental score (0..100), weighted average of three sector-relative
signals:

    0.40  revenue_3y_cagr percentile      — growth
    0.30  gross_margin_trend              — expansion vs contraction
          (+100 expanding, 50 stable, 0 contracting)
    0.30  shareholder_yield percentile    — capital return discipline

Price score (0..100): 3y stock CAGR percentile within sector. Uses the
``YF:{TICKER}:close`` series id convention in ``raw_series``.

Divergence
----------
    divergence = fundamental_score − price_score

        > +30   → long_candidate   (fundamentals strong, price lagging)
        < −30   → short_candidate  (fundamentals weak, price ripping)
        else    → aligned

Each row is upserted into ``fundamental_divergence`` keyed on
``(ticker, as_of)``. The runner script reschedules daily from
``scripts/hermes_operator.py``.

Thresholds
----------
All numeric thresholds live in module-level constants so tests can
assert against them and future tuning stays explicit.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

from loguru import logger as log
from sqlalchemy import text

from store.financial_generation import (
    DIVERGENCE_LIST,
    get_financial_generation,
    ListBuildSuperseded,
    scope_id,
    start_list_build,
    verified_financial_actors,
)
from sqlalchemy.engine import Engine

class FinancialGenerationRetry(RuntimeError):
    """Financial sources changed or could not be verified; retry this job."""


class DivergenceWriteError(RuntimeError):
    """A sector could not be written. Its earlier build is still in place."""


class DivergenceInputLoadError(RuntimeError):
    """A batched input read failed; publishing without it would be wrong."""


def _verified_generation(conn: Any, actor_ids: list[str]) -> str:
    try:
        return get_financial_generation(conn, actor_ids)
    except Exception as exc:
        raise FinancialGenerationRetry("Financial source generation unavailable") from exc


def _require_generation(conn: Any, expected: str, actor_ids: list[str]) -> None:
    if _verified_generation(conn, actor_ids) != expected:
        raise FinancialGenerationRetry("Financial sources changed during computation or publication")


# ── Tunable constants ──────────────────────────────────────────────

MIN_PERIODS: int = 4               # capital_flows annual rows required
MIN_PRICE_OBS: int = 500           # raw_series YF close rows required
PRICE_LOOKBACK_DAYS: int = 365 * 3 # 3y window for price CAGR
LONG_THRESHOLD: float = 30.0
SHORT_THRESHOLD: float = -30.0

# Fundamental score weights (must sum to 1.0)
W_REVENUE_CAGR: float = 0.40
W_MARGIN_TREND: float = 0.30
W_SHAREHOLDER_YIELD: float = 0.30

# Gross-margin trend points (on 0..100 scale, mapped from trichotomy)
MARGIN_POINTS = {"expanding": 100.0, "flat": 50.0, "stable": 50.0, "contracting": 0.0}

# Minimum sector population required for a meaningful percentile rank.
# Below this we fall back to a neutral 50 for the percentile dimensions.
MIN_SECTOR_POPULATION: int = 3


# ── Helpers ────────────────────────────────────────────────────────

def _safe_div(num: float | None, den: float | None) -> float | None:
    if num is None or den is None:
        return None
    try:
        d = float(den)
        return None if d == 0.0 else float(num) / d
    except (TypeError, ValueError):
        return None


def _table_exists(conn: Any, name: str) -> bool:
    try:
        row = conn.execute(
            text("SELECT to_regclass(:n)").bindparams(n=name)
        ).fetchone()
        return bool(row and row[0])
    except Exception:
        return False


def _percentile_rank(value: float, population: list[float]) -> float:
    """Return value's percentile within population on a 0..100 scale.

    Uses the standard ``rank / (n - 1)`` definition — minimum maps to
    0, maximum to 100, single-element populations return 50 (neutral).
    """
    if value is None:
        return 50.0
    pop = [float(x) for x in population if x is not None]
    if len(pop) < MIN_SECTOR_POPULATION:
        return 50.0
    pop_sorted = sorted(pop)
    # Count strictly-below + half of ties (tie-broken-midrank) for stability.
    below = sum(1 for v in pop_sorted if v < value)
    ties = sum(1 for v in pop_sorted if v == value)
    rank = below + 0.5 * ties
    n = len(pop_sorted)
    if n <= 1:
        return 50.0
    return round(100.0 * rank / n, 2)


# ── Ticker universe from SECTOR_MAP ────────────────────────────────

@dataclass(frozen=True)
class SectorTicker:
    ticker: str
    sector: str


def _load_universe() -> list[SectorTicker]:
    """Flatten ``SECTOR_MAP`` into ``[(ticker, sector)]`` pairs."""
    try:
        from analysis.sector_map import SECTOR_MAP
    except Exception as exc:
        log.warning("fundamental_divergence: sector_map import failed: {e}", e=str(exc))
        return []

    out: list[SectorTicker] = []
    seen: set[str] = set()
    for sector_name, sector in SECTOR_MAP.items():
        if not isinstance(sector, dict):
            continue
        for sub in (sector.get("subsectors") or {}).values():
            if not isinstance(sub, dict):
                continue
            for actor in sub.get("actors") or []:
                tk = (actor.get("ticker") or "").strip().upper()
                if not tk or tk in seen:
                    continue
                seen.add(tk)
                out.append(SectorTicker(ticker=tk, sector=sector_name))
    return out


def _sector_members() -> dict[str, list[str]]:
    """Tickers per sector, each ticker in one sector only. This is the
    population a row is ranked against, so it is also the row's scope."""
    out: dict[str, list[str]] = {}
    for st in _load_universe():
        out.setdefault(st.sector, []).append(st.ticker)
    return out


# ── Fundamental metric extraction ──────────────────────────────────

def _load_ticker_fundamentals(conn: Any, ticker: str) -> dict[str, Any] | None:
    """Return ``{revenue_cagr, margin_trend, shareholder_yield, periods}``
    or ``None`` if the ticker has fewer than ``MIN_PERIODS`` annual rows.

    Queries ``capital_flows`` applying the same SEC-over-seed dedup the
    API read path uses (``api/routers/capital_flow.py::_DEDUP_SQL``).

    The base table carries multiple ``source_filing`` variants for the
    same logical (actor, fiscal_period, flow_type, counterparty) — a SEC
    10-K row AND a seed row, where seed used *total* revenue and SEC uses
    *net sales*. Naively ``SUM``-ing across them double-counts and is
    exactly what made WMT show a -16.6% and JPM a -10.8% 3y revenue CAGR.
    So we first pick ONE row per natural key (SEC 10-* > 20-* > 8-* >
    other > seed, then confidence, then most-recent ``as_of``), THEN sum
    over counterparties within each (fiscal_period, flow_type).
    """
    if not _table_exists(conn, "public.capital_flows"):
        return None

    variants = list({ticker, ticker.upper(), ticker.lower()})
    rows = conn.execute(
        text(
            """
            WITH ranked AS (
                SELECT
                    fiscal_period,
                    flow_type,
                    amount_usd,
                    ROW_NUMBER() OVER (
                        PARTITION BY actor_id, fiscal_period, period_type,
                                     flow_type, direction,
                                     COALESCE(NULLIF(counterparty_id, ''), '__none__')
                        ORDER BY
                            -- Prefer SEC filings, then other regulatory,
                            -- then seed/other. Mirrors capital_flow._DEDUP_SQL.
                            CASE
                                WHEN source_filing LIKE '10-%' THEN 1
                                WHEN source_filing LIKE '20-%' THEN 2
                                WHEN source_filing LIKE '8-%'  THEN 3
                                WHEN source_filing LIKE 'seed%' THEN 5
                                ELSE 4
                            END,
                            CASE confidence
                                WHEN 'confirmed' THEN 1
                                WHEN 'derived'   THEN 2
                                WHEN 'estimated' THEN 3
                                WHEN 'rumored'   THEN 4
                                WHEN 'inferred'  THEN 5
                                ELSE 6
                            END,
                            as_of DESC NULLS LAST
                    ) AS rk
                FROM capital_flows_current
                WHERE actor_id = ANY(:ids)
                  AND period_type = 'annual'
                  AND flow_type IN (
                    'revenue', 'cogs', 'dividends', 'buybacks'
                  )
            )
            SELECT fiscal_period, flow_type, SUM(amount_usd) AS amt
            FROM ranked
            WHERE rk = 1
            GROUP BY fiscal_period, flow_type
            ORDER BY fiscal_period DESC
            """
        ).bindparams(ids=variants)
    ).fetchall()
    if not rows:
        return None

    by_period: dict[Any, dict[str, float]] = {}
    for fp, ft, amt in rows:
        if amt is not None:
            by_period.setdefault(fp, {})[ft] = float(amt)

    return _fundamentals_from_period_map(by_period)


# ── Batched metric extraction (fable-daily-intel-sql-tasks, 2026-09-20) ─
#
# compute_divergence used to call _load_ticker_fundamentals and
# _load_ticker_price_cagr ONCE PER TICKER in the universe (~1,500
# tickers after dedup — SECTOR_MAP has 3,533 actors / 262 subsectors).
# Each call is 1 (fundamentals) to 3 (price: count/latest/prior) small,
# fast, well-indexed queries — no single statement was ever slow enough
# to trip Postgres's statement_timeout (no QueryCanceled was ever
# logged for this task). The cost was pure round-trip/parse/plan
# overhead multiplied by ~4,500-6,000 sequential queries on ONE
# connection, which summed to the ~120-124s DB-checkout holds evidenced
# in production (see docs/handoffs/2026-09-20/fable-daily-intel-sql-
# tasks.md) — an N+1 query pattern, not a slow query or lock
# contention.
#
# The functions below replace the per-ticker loop with ONE batched
# query per metric (fundamentals, price-count, price-latest,
# price-prior) covering the WHOLE universe, using the same SEC-over-
# seed dedup ranking as _load_ticker_fundamentals (kept below, byte-
# identical, for tests/test_fundamental_divergence_sec_priority.py's
# drift guard and any manual/debug per-ticker use) and the same
# count/latest/prior logic as _load_ticker_price_cagr (also kept).
# raw_series already carries idx_raw_series_series_obs(series_id,
# obs_date DESC) — see schema.sql — so the batched DISTINCT ON queries
# are index-backed with no migration needed; capital_flows' annual
# rows (~162k) are cheap to sequential-scan once per call (vs. once
# per ticker).
#
# Trade-off disclosed: batching loses the per-ticker isolation the old
# code had (a malformed row for one ticker no longer just costs that
# ticker — a batch query failure costs the whole universe for that
# metric this cycle). Both batch loaders keep the same fail-soft shape
# as the per-ticker code (log + return empty/None on failure) at the
# coarser, whole-universe granularity.


def _load_batch_fundamentals(
    conn: Any, tickers: list[str],
) -> dict[str, dict[str, Any] | None]:
    """Batched equivalent of calling ``_load_ticker_fundamentals`` once
    per ticker. Returns ``{ticker: fundamentals_dict_or_None}`` for every
    ticker in ``tickers`` (``None`` where fewer than ``MIN_PERIODS``
    annual rows exist). ``tickers`` must already be upper-cased (true of
    every ``SectorTicker.ticker`` — see ``_load_universe``), so
    ``UPPER(actor_id)`` is a safe, direct join key back to the input.
    """
    out: dict[str, dict[str, Any] | None] = {t: None for t in tickers}
    if not tickers or not _table_exists(conn, "public.capital_flows"):
        return out

    rows = conn.execute(
        text(
            """
            WITH ranked AS (
                SELECT
                    UPPER(actor_id) AS ticker_key,
                    fiscal_period,
                    flow_type,
                    amount_usd,
                    ROW_NUMBER() OVER (
                        PARTITION BY actor_id, fiscal_period, period_type,
                                     flow_type, direction,
                                     COALESCE(NULLIF(counterparty_id, ''), '__none__')
                        ORDER BY
                            CASE
                                WHEN source_filing LIKE '10-%' THEN 1
                                WHEN source_filing LIKE '20-%' THEN 2
                                WHEN source_filing LIKE '8-%'  THEN 3
                                WHEN source_filing LIKE 'seed%' THEN 5
                                ELSE 4
                            END,
                            CASE confidence
                                WHEN 'confirmed' THEN 1
                                WHEN 'derived'   THEN 2
                                WHEN 'estimated' THEN 3
                                WHEN 'rumored'   THEN 4
                                WHEN 'inferred'  THEN 5
                                ELSE 6
                            END,
                            as_of DESC NULLS LAST
                    ) AS rk
                FROM capital_flows_current
                WHERE UPPER(actor_id) = ANY(:tickers)
                  AND period_type = 'annual'
                  AND flow_type IN (
                    'revenue', 'cogs', 'dividends', 'buybacks'
                  )
            )
            SELECT ticker_key, fiscal_period, flow_type, SUM(amount_usd) AS amt
            FROM ranked
            WHERE rk = 1
            GROUP BY ticker_key, fiscal_period, flow_type
            ORDER BY ticker_key, fiscal_period DESC
            """
        ).bindparams(tickers=list(tickers))
    ).fetchall()

    by_ticker_period: dict[str, dict[Any, dict[str, float]]] = {}
    for tk, fp, ft, amt in rows:
        if amt is not None:
            by_ticker_period.setdefault(tk, {}).setdefault(fp, {})[ft] = float(amt)

    for tk, by_period in by_ticker_period.items():
        out[tk] = _fundamentals_from_period_map(by_period)
    return out


def _fundamentals_from_period_map(
    by_period: dict[Any, dict[str, float]],
) -> dict[str, Any] | None:
    """Shared CAGR/margin-trend/shareholder-yield derivation, factored out
    of ``_load_ticker_fundamentals`` so the single-ticker and batched
    loaders compute identical results from identical ``{period:
    {flow_type: amount}}`` maps."""
    periods = sorted(by_period.keys(), reverse=True)
    if len(periods) < MIN_PERIODS:
        return None

    rev_latest = by_period[periods[0]].get("revenue")
    rev_3y = by_period[periods[3]].get("revenue")
    cagr: float | None = None
    if rev_latest is not None and rev_3y is not None and rev_3y > 0:
        try:
            cagr = (rev_latest / rev_3y) ** (1.0 / 3.0) - 1.0
        except (ValueError, ZeroDivisionError):
            cagr = None

    margins: list[float | None] = []
    for p in periods[:4]:
        rev = by_period[p].get("revenue")
        cogs = by_period[p].get("cogs")
        margins.append(
            _safe_div(rev - cogs, rev)
            if rev is not None and cogs is not None else None
        )
    margin_trend: str | None = None
    if len(margins) >= 2 and margins[0] is not None and margins[-1] is not None:
        delta = margins[0] - margins[-1]
        if delta > 0.005:
            margin_trend = "expanding"
        elif delta < -0.005:
            margin_trend = "contracting"
        else:
            margin_trend = "flat"

    sy_window: list[float] = []
    for p in periods[:4]:
        rev = by_period[p].get("revenue")
        if rev is None or rev <= 0:
            continue
        div = by_period[p].get("dividends")
        buy = by_period[p].get("buybacks")
        if div is None or buy is None:
            continue
        sy = _safe_div(div + buy, rev)
        if sy is not None:
            sy_window.append(sy)
    shareholder_yield = (
        sum(sy_window) / len(sy_window) if sy_window else None
    )

    return {
        "revenue_cagr": cagr,
        "margin_trend": margin_trend,
        "shareholder_yield": shareholder_yield,
        "periods": len(periods),
    }


def _load_batch_price_cagrs(
    conn: Any, tickers: list[str], as_of: date,
) -> dict[str, float | None]:
    """Batched equivalent of calling ``_load_ticker_price_cagr`` once per
    ticker. Returns ``{ticker: cagr_or_None}`` for every ticker."""
    out: dict[str, float | None] = {t: None for t in tickers}
    if not tickers or not _table_exists(conn, "public.raw_series"):
        return out

    series_ids = [f"YF:{t.upper()}:close" for t in tickers]
    sid_to_ticker = {sid: t for sid, t in zip(series_ids, tickers)}

    # SUCCESS-only, matching the per-ticker reads' intent: a raw_series row
    # with pull_status = 'FAILED' (value=0, obs_date=today) or 'PARTIAL'
    # must never count toward MIN_PRICE_OBS or be picked as the latest/prior
    # close (see .claude/rules/data-integrity.md and store/observations.py).
    #
    # Every read below is ONE bounded index probe per series (a LATERAL join
    # over the series ids), never a scan of a series' whole history.
    # raw_series keeps every vintage of every close: a Yahoo close series now
    # holds ~440k SUCCESS rows (~45-65 vintages per old obs_date), so the
    # earlier ``COUNT(*) ... GROUP BY series_id`` and ``DISTINCT ON
    # (series_id) ... ORDER BY obs_date DESC`` over ``series_id = ANY(...)``
    # read every vintage of every series (planner estimate: 78M and 240M
    # index entries for the ~1,100-ticker universe) and ran past the 120 s
    # statement_timeout every night from 2026-11-22. The probes below read
    # <= MIN_PRICE_OBS entries (count) or one obs_date's vintages (latest
    # and prior) per series.
    #
    # The count is capped at MIN_PRICE_OBS: eligibility only asks "are there
    # at least MIN_PRICE_OBS rows", and the cap returns the same answer as the
    # uncapped count for that question (rows, not distinct days, as before).
    count_rows = conn.execute(
        text(
            """
            SELECT s.sid AS series_id, (
                SELECT COUNT(*) FROM (
                    SELECT 1
                    FROM raw_series r
                    WHERE r.series_id = s.sid
                      AND r.pull_status = 'SUCCESS'
                      AND r.value IS NOT NULL
                    LIMIT :min_obs
                ) capped
            ) AS n
            FROM unnest(CAST(:sids AS text[])) AS s(sid)
            """
        ).bindparams(sids=series_ids, min_obs=MIN_PRICE_OBS)
    ).fetchall()
    eligible_sids = [
        sid for sid, n in count_rows if int(n or 0) >= MIN_PRICE_OBS
    ]
    if not eligible_sids:
        return out

    def _latest_by_sid(d: date) -> dict[str, tuple[float, Any]]:
        # Per series, ORDER BY obs_date DESC, pull_timestamp DESC LIMIT 1
        # picks the latest vintage of the latest accepted obs_date -- the
        # same SUCCESS + latest-pull_timestamp tiebreak store/observations.py
        # uses, and the same row the former DISTINCT ON picked.
        result = conn.execute(
            text(
                """
                SELECT s.sid AS series_id, r.value, r.obs_date
                FROM unnest(CAST(:sids AS text[])) AS s(sid)
                CROSS JOIN LATERAL (
                    SELECT value, obs_date
                    FROM raw_series
                    WHERE series_id = s.sid
                      AND obs_date <= :d
                      AND value IS NOT NULL
                      AND pull_status = 'SUCCESS'
                    ORDER BY obs_date DESC, pull_timestamp DESC
                    LIMIT 1
                ) r
                """
            ).bindparams(sids=eligible_sids, d=d)
        ).fetchall()
        return {sid: (val, obs) for sid, val, obs in result}

    latest = _latest_by_sid(as_of)
    target_prior = as_of - timedelta(days=PRICE_LOOKBACK_DAYS)
    prior = _latest_by_sid(target_prior)

    for sid in eligible_sids:
        ticker = sid_to_ticker.get(sid)
        if ticker is None:
            continue
        latest_row = latest.get(sid)
        prior_row = prior.get(sid)
        if latest_row is None or prior_row is None:
            continue
        try:
            latest_val = float(latest_row[0])
            prior_val = float(prior_row[0])
        except (TypeError, ValueError):
            continue
        if prior_val <= 0:
            continue
        try:
            out[ticker] = (latest_val / prior_val) ** (1.0 / 3.0) - 1.0
        except (ValueError, ZeroDivisionError):
            continue
    return out


# ── Price metric extraction ────────────────────────────────────────

def _load_ticker_price_cagr(
    conn: Any, ticker: str, as_of: date
) -> float | None:
    """Return 3y price CAGR for ``ticker`` or ``None`` if insufficient
    history. Requires at least ``MIN_PRICE_OBS`` rows to qualify.

    The series id convention is ``YF:{TICKER}:close`` (upper case),
    mirroring ``intelligence.contagion_backtest``.
    """
    if not _table_exists(conn, "public.raw_series"):
        return None

    series_id = f"YF:{ticker.upper()}:close"
    count_row = conn.execute(
        text(
            """
            SELECT COUNT(*) FROM raw_series
            WHERE series_id = :sid AND pull_status = 'SUCCESS' AND value IS NOT NULL
            """
        ).bindparams(sid=series_id)
    ).fetchone()
    if count_row is None or int(count_row[0] or 0) < MIN_PRICE_OBS:
        return None

    # Latest close at/before as_of. ``pull_timestamp DESC`` as a second
    # ORDER BY key (fable-daily-intel-sql-tasks, 2026-09-20 follow-up) is
    # required for a deterministic "latest pull wins" pick when two
    # SUCCESS rows share the same obs_date (a competing-vintages
    # correction) — without it, Postgres is free to return either row for
    # a tied obs_date and this legacy per-ticker function silently
    # disagreed with the batched loader's deterministic
    # ``DISTINCT ON (series_id) ... ORDER BY series_id, obs_date DESC,
    # pull_timestamp DESC`` (see _load_batch_price_cagrs above). Restated
    # to match store/observations.py's SUCCESS + latest-pull_timestamp
    # policy (.claude/rules/data-integrity.md).
    latest_row = conn.execute(
        text(
            """
            SELECT value, obs_date
            FROM raw_series
            WHERE series_id = :sid
              AND pull_status = 'SUCCESS'
              AND obs_date <= :d
              AND value IS NOT NULL
            ORDER BY obs_date DESC, pull_timestamp DESC
            LIMIT 1
            """
        ).bindparams(sid=series_id, d=as_of)
    ).fetchone()
    if latest_row is None or latest_row[0] is None:
        return None

    target_prior = as_of - timedelta(days=PRICE_LOOKBACK_DAYS)
    prior_row = conn.execute(
        text(
            """
            SELECT value, obs_date
            FROM raw_series
            WHERE series_id = :sid
              AND pull_status = 'SUCCESS'
              AND obs_date <= :d
              AND value IS NOT NULL
            ORDER BY obs_date DESC, pull_timestamp DESC
            LIMIT 1
            """
        ).bindparams(sid=series_id, d=target_prior)
    ).fetchone()
    if prior_row is None or prior_row[0] is None:
        return None

    try:
        latest = float(latest_row[0])
        prior = float(prior_row[0])
    except (TypeError, ValueError):
        return None
    if prior <= 0:
        return None
    try:
        return (latest / prior) ** (1.0 / 3.0) - 1.0
    except (ValueError, ZeroDivisionError):
        return None


# ── Core scoring ──────────────────────────────────────────────────

def _build_fundamental_score(
    ticker_fund: dict[str, Any],
    sector_cagrs: list[float],
    sector_yields: list[float],
) -> float | None:
    """Compose the 0..100 fundamental score from per-ticker metrics
    and the sector-wide distributions used for percentile ranks.
    """
    cagr = ticker_fund.get("revenue_cagr")
    trend = ticker_fund.get("margin_trend")
    sy = ticker_fund.get("shareholder_yield")
    if cagr is None or trend not in MARGIN_POINTS or sy is None:
        return None
    cagr_pct = _percentile_rank(cagr, sector_cagrs)
    margin_pts = MARGIN_POINTS[trend]
    sy_pct = _percentile_rank(sy, sector_yields)

    score = (
        W_REVENUE_CAGR * cagr_pct
        + W_MARGIN_TREND * margin_pts
        + W_SHAREHOLDER_YIELD * sy_pct
    )
    return round(max(0.0, min(100.0, score)), 2)


def _build_price_score(
    ticker_cagr: float | None, sector_cagrs: list[float]
) -> float:
    """Return the 3y price CAGR percentile (0..100) within the sector.

    Missing price history maps to neutral 50.
    """
    if ticker_cagr is None:
        return 50.0
    return _percentile_rank(ticker_cagr, sector_cagrs)


def _classify(divergence: float) -> str:
    if divergence > LONG_THRESHOLD:
        return "long_candidate"
    if divergence < SHORT_THRESHOLD:
        return "short_candidate"
    return "aligned"


def _narrative(
    ticker: str,
    sector: str,
    fundamental_score: float,
    price_score: float,
    divergence: float,
    classification: str,
    fund: dict[str, Any],
) -> str:
    """Deterministic template — no LLM."""
    cagr = fund.get("revenue_cagr")
    trend = fund.get("margin_trend") or "unavailable"
    sy = fund.get("shareholder_yield")
    cagr_str = f"{cagr * 100:.1f}% 3y CAGR" if cagr is not None else "n/a CAGR"
    sy_str = f"{sy * 100:.1f}% yield" if sy is not None else "n/a yield"

    verdict = {
        "long_candidate": (
            "LONG candidate — fundamentals outrun price. Possibly mispriced cheap."
        ),
        "short_candidate": (
            "SHORT candidate — price outruns fundamentals. Possibly mispriced expensive."
        ),
        "aligned": "Aligned — price tracks fundamentals.",
    }[classification]
    return (
        f"{ticker} ({sector}) fundamental={fundamental_score:.0f} "
        f"vs price={price_score:.0f} → div={divergence:+.0f}. "
        f"{cagr_str}, margins {trend}, {sy_str}. {verdict}"
    )


# ── Public API ────────────────────────────────────────────────────

def compute_divergence(
    engine: Engine,
    as_of: date | None = None,
    *,
    sectors: list[str] | None = None,
    run: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Compute one divergence row per eligible ticker.

    ``sectors`` limits the work to those sectors. A ticker is scored only when
    its company has a verified SEC snapshot; its sector's generation vouches for
    nothing else.

    ``run``, when given, receives ``generations`` (sector to generation, for
    every sector that finished) and ``changed`` (sectors whose SEC data moved
    while they were computed; their rows are left out). Without ``run`` a moved
    sector raises.

    Returns the in-memory list of result dicts WITHOUT writing to the
    database. Use ``snapshot_all`` to also upsert into
    ``fundamental_divergence``. Source-generation failures raise
    ``FinancialGenerationRetry`` rather than masquerading as an empty universe.
    """
    as_of = as_of or date.today()
    universe = _load_universe()
    if sectors is not None:
        universe = [s for s in universe if s.sector in set(sectors)]
    if not universe:
        log.warning("fundamental_divergence: empty universe")
        return []

    # Group by sector for population-based percentile ranks.
    by_sector: dict[str, list[SectorTicker]] = {}
    for s in universe:
        by_sector.setdefault(s.sector, []).append(s)

    out: list[dict[str, Any]] = []

    with engine.connect() as conn:
        members_of = {name: [m.ticker for m in members] for name, members in by_sector.items()}
        generations = {
            name: _verified_generation(conn, tickers) for name, tickers in members_of.items()
        }
        # Preload fundamentals + price cagr for the WHOLE universe in a
        # handful of batched queries (fable-daily-intel-sql-tasks,
        # 2026-09-20) rather than 1-4 queries PER TICKER — see the
        # "Batched metric extraction" comment above _load_batch_fundamentals
        # for why: the per-ticker loop was an N+1 pattern (~4,500-6,000
        # sequential round trips for ~1,500 tickers), not a slow
        # statement, and that round-trip overhead summed to the observed
        # ~120s DB-checkout holds.
        #
        # A failed batch is NOT fail-soft any more (2026-11-28): the failed
        # statement leaves this Postgres transaction aborted, so carrying on
        # only surfaced later as "Financial source generation unavailable"
        # from the generation re-read, which hid the real cause (a price load
        # that hit statement_timeout every night). And had the transaction
        # survived, an all-None price cache would have been published as a
        # neutral price score of 50 for every ticker, i.e. false
        # long/short divergences. Raise the cause instead.
        all_tickers = [st.ticker for st in universe]
        try:
            verified = verified_financial_actors(conn, all_tickers)
            fund_cache = _load_batch_fundamentals(
                conn, [t for t in all_tickers if t in verified],
            )
        except Exception as exc:
            log.warning(
                "fundamental_divergence: batched fundamentals load failed: {e}",
                e=str(exc),
            )
            raise DivergenceInputLoadError(
                f"batched fundamentals load failed: {type(exc).__name__}"
            ) from exc
        try:
            price_cache = _load_batch_price_cagrs(conn, all_tickers, as_of)
        except Exception as exc:
            log.warning(
                "fundamental_divergence: batched price load failed: {e}",
                e=str(exc),
            )
            raise DivergenceInputLoadError(
                f"batched price load failed: {type(exc).__name__}"
            ) from exc

        for sector_name, members in by_sector.items():
            # Sector-relative distributions (drop None for cleaner percentiles).
            sector_cagrs: list[float] = []
            sector_yields: list[float] = []
            sector_price_cagrs: list[float] = []
            for st in members:
                fund = fund_cache.get(st.ticker)
                if fund:
                    if fund.get("revenue_cagr") is not None:
                        sector_cagrs.append(float(fund["revenue_cagr"]))
                    if fund.get("shareholder_yield") is not None:
                        sector_yields.append(float(fund["shareholder_yield"]))
                pc = price_cache.get(st.ticker)
                if pc is not None:
                    sector_price_cagrs.append(float(pc))

            for st in members:
                fund = fund_cache.get(st.ticker)
                if fund is None:
                    continue  # skip tickers without enough fundamentals
                # Require *some* price signal — if missing, fall through
                # with neutral 50 for the price score so the row still gets
                # written (most benign outcome = aligned).
                fundamental_score = _build_fundamental_score(
                    fund, sector_cagrs, sector_yields
                )
                if fundamental_score is None:
                    continue  # unavailable components cannot support a trading verdict
                price_score = _build_price_score(
                    price_cache.get(st.ticker), sector_price_cagrs
                )
                divergence = round(fundamental_score - price_score, 2)
                classification = _classify(divergence)
                narrative = _narrative(
                    st.ticker, sector_name,
                    fundamental_score, price_score, divergence,
                    classification, fund,
                )
                out.append({
                    "ticker": st.ticker,
                    "as_of": as_of,
                    "sector": sector_name,
                    "fundamental_score": fundamental_score,
                    "price_score": price_score,
                    "divergence": divergence,
                    "classification": classification,
                    "narrative": narrative,
                    "sec_generation": generations[sector_name],
                    "sec_scope_id": scope_id(members_of[sector_name]),
                })

        changed: list[str] = []
        for sector_name, tickers in members_of.items():
            try:
                _require_generation(conn, generations[sector_name], tickers)
            except FinancialGenerationRetry:
                if run is None:
                    raise
                changed.append(sector_name)
        if changed:
            out = [r for r in out if r["sector"] not in changed]
        if run is not None:
            run["changed"] = changed
            run["generations"] = {k: v for k, v in generations.items() if k not in changed}

    log.info(
        "fundamental_divergence: scored {n} tickers across {s} sectors",
        n=len(out), s=len(by_sector),
    )
    return out


# ── Batched snapshot write (fable-daily-intel-sql-tasks, 2026-09-20) ─
#
# snapshot_all used to issue ONE INSERT ... ON CONFLICT statement PER
# TICKER inside a single engine.begin() transaction — another N+1
# pattern, this time on the write side. At representative scale
# (1,268 real SECTOR_MAP tickers) the coordinator's scale harness
# measured divergence_snapshot_all at 153.79s over a ~32.5ms-RTT SSH
# tunnel (budget < 60s): ~1,268 sequential per-ticker upserts × several
# ms of parse/plan/round-trip each. Same diagnosis as the read-side
# fix above — round-trip overhead multiplied by ticker count, not a
# slow statement.
#
# Replaced with ONE multi-row INSERT ... VALUES (...), (...) ...
# ON CONFLICT (ticker, as_of) DO UPDATE per chunk of
# _DIVERGENCE_UPSERT_CHUNK_SIZE rows, still inside a single
# engine.begin() transaction. All row values are bound parameters
# (never interpolated into the SQL string) — only the *number* of
# VALUES tuples/placeholders varies with chunk size, so this stays a
# parameterized statement per security.md's SQL-safety rule.
#
# A failed chunk rolls back its whole sector: a sector is served complete or
# from its earlier build, never in part (GRID #1990).

_DIVERGENCE_UPSERT_CHUNK_SIZE: int = 500

_DIVERGENCE_UPSERT_COLUMNS: tuple[str, ...] = (
    "ticker", "as_of", "sector", "fundamental_score",
    "price_score", "divergence", "classification", "narrative", "sec_generation",
    "sec_scope_id", "sec_build_id", "computed_at",
)


def _chunked(items: list[Any], size: int) -> list[list[Any]]:
    """Split ``items`` into consecutive chunks of at most ``size``."""
    return [items[i:i + size] for i in range(0, len(items), size)]


def _build_divergence_upsert_sql(n_rows: int) -> str:
    """Multi-row ``INSERT ... ON CONFLICT DO UPDATE`` covering ``n_rows``
    rows in a single statement, with per-row bound-parameter names
    ``ticker0``/``as_of0``/... through ``ticker{n_rows-1}``/... .
    """
    values_sql = ", ".join(
        "(:ticker{i}, :as_of{i}, :sector{i}, :fundamental_score{i}, "
        ":price_score{i}, :divergence{i}, :classification{i}, "
        ":narrative{i}, :sec_generation{i}, :sec_scope_id{i}, CAST(:sec_build_id{i} AS BIGINT), :computed_at{i})".format(i=i)
        for i in range(n_rows)
    )
    return (
        "INSERT INTO fundamental_divergence "
        "(ticker, as_of, sector, fundamental_score, price_score, "
        "divergence, classification, narrative, sec_generation, sec_scope_id, sec_build_id, computed_at) "
        "SELECT * FROM (VALUES " + values_sql + ") AS candidate "
        "(ticker, as_of, sector, fundamental_score, price_score, divergence, classification, narrative, sec_generation, sec_scope_id, sec_build_id, computed_at) "
        "WHERE candidate.sec_generation = (SELECT g.generation FROM sec_financial_scope_generation g "
        "WHERE g.scope_id = candidate.sec_scope_id) "
        "ON CONFLICT (ticker, as_of) DO UPDATE SET "
        "sector = EXCLUDED.sector, "
        "fundamental_score = EXCLUDED.fundamental_score, "
        "price_score = EXCLUDED.price_score, "
        "divergence = EXCLUDED.divergence, "
        "classification = EXCLUDED.classification, "
        "narrative = EXCLUDED.narrative, "
        "sec_generation = EXCLUDED.sec_generation, "
        "sec_scope_id = EXCLUDED.sec_scope_id, "
        "sec_build_id = EXCLUDED.sec_build_id, "
        "computed_at = EXCLUDED.computed_at"
    )


def _upsert_divergence_chunk(conn: Any, chunk: list[dict[str, Any]]) -> int:
    """Execute ONE multi-row upsert statement for ``chunk``. Raises on
    failure — caller decides fail-soft handling."""
    params: dict[str, Any] = {}
    for i, r in enumerate(chunk):
        for col in _DIVERGENCE_UPSERT_COLUMNS:
            params[f"{col}{i}"] = r[col]
    sql = _build_divergence_upsert_sql(len(chunk))
    return conn.execute(text(sql).bindparams(**params)).rowcount


def snapshot_all(
    engine: Engine, as_of: date | None = None, *, sectors: list[str] | None = None,
    should_continue: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Compute + upsert divergence rows into ``fundamental_divergence``.

    Each sector is one transaction: its build record and all of its rows, or
    nothing. The other sectors are kept when one can't be finished. Then the
    job raises at the end, so it stays due: ``DivergenceWriteError`` when a
    write failed, ``FinancialGenerationRetry`` when only the SEC data moved.

    ``should_continue`` is asked before each sector's write. On False the run
    stops and returns ``aborted_stale``; sectors already written stay.

    Returns a summary dict with per-classification counts. Safe to run
    daily from the hermes scheduler; ``sectors`` limits a rebuild.
    """
    as_of = as_of or date.today()
    computed_at = datetime.now(timezone.utc)
    run: dict[str, Any] = {}
    rows = [r for r in compute_divergence(engine, as_of=as_of, sectors=sectors, run=run)
            if isinstance(r.get("sec_generation"), str) and len(r["sec_generation"]) == 32]
    counts = {"long_candidate": 0, "short_candidate": 0, "aligned": 0}
    written = 0

    rows_of: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        rows_of.setdefault(r["sector"], []).append(r)
        counts[r["classification"]] = counts.get(r["classification"], 0) + 1
    generations: dict[str, str] = dict(run.get("generations") or {})
    for sector_name, members in rows_of.items():
        expected = generations.setdefault(sector_name, members[0]["sec_generation"])
        if any(r["sec_generation"] != expected for r in members):
            raise FinancialGenerationRetry("Divergence candidates contain mixed financial generations")
    retry = {name: "SEC data changed during computation" for name in run.get("changed") or []}

    if not generations and not retry:
        return {
            "as_of": as_of.isoformat(),
            "rows": 0,
            "written": 0,
            "counts": counts,
        }

    with engine.connect() as conn:
        if not _table_exists(conn, "public.fundamental_divergence"):
            log.warning(
                "fundamental_divergence: table missing, run migration 0033"
            )
            return {
                "as_of": as_of.isoformat(),
                "rows": len(rows),
                "written": 0,
                "counts": counts,
                "error": "table_missing",
            }

    # Do not emit SignalFired contracts from these results. The signal
    # handlers and their persisted derivatives do not enforce financial
    # generations, so even a currently qualified row could become a stale
    # trading signal after the next SEC head change. Keep this path closed
    # until downstream generation-aware reads and invalidation exist.
    members_of = _sector_members()
    failed: dict[str, str] = {}
    superseded = 0
    aborted_stale = False
    for sector_name, sec_generation in generations.items():
        if should_continue is not None and not should_continue():
            aborted_stale = True
            break
        actors = members_of.get(sector_name, [])
        sector_rows = rows_of.get(sector_name, [])
        try:
            with engine.begin() as conn:
                _require_generation(conn, sec_generation, actors)
                build_id, _sid = start_list_build(
                    conn, DIVERGENCE_LIST, sector_name, actors, sec_generation,
                    as_of=as_of, computed_at=computed_at, rows_served=len(sector_rows))
                for r in sector_rows:
                    r["sec_build_id"], r["computed_at"] = build_id, computed_at
                # ONE multi-row statement per chunk covers the whole write phase —
                # no per-ticker SQL. See "Batched snapshot write" comment above.
                for chunk in _chunked(sector_rows, _DIVERGENCE_UPSERT_CHUNK_SIZE):
                    if _upsert_divergence_chunk(conn, chunk) != len(chunk):
                        raise FinancialGenerationRetry(
                            "Divergence write rejected stale financial generation")
                _require_generation(conn, sec_generation, actors)
            written += len(sector_rows)
            # A head can advance after the INSERT's snapshot but before commit.
            # Current views hide that output; the job must also remain retryable.
            with engine.connect() as conn:
                _require_generation(conn, sec_generation, actors)
        except ListBuildSuperseded as exc:
            if exc.same_sources:
                superseded += 1
            else:
                retry[sector_name] = str(exc)
        except FinancialGenerationRetry as exc:
            retry[sector_name] = str(exc)
        except Exception as exc:
            failed[sector_name] = f"{type(exc).__name__}: {exc}"
            log.warning("fundamental_divergence: {s} not written, its earlier build stays: {e}",
                        s=sector_name, e=str(exc))

    if (retry or failed) and not aborted_stale:
        unfinished = {**retry, **failed}
        raise (DivergenceWriteError if failed else FinancialGenerationRetry)(
            f"Divergence unfinished for {len(unfinished)} sector(s), {written} rows kept: "
            + "; ".join(f"{name}: {why}" for name, why in sorted(unfinished.items())))

    summary = {
        "as_of": as_of.isoformat(),
        "rows": len(rows),
        "written": written,
        "superseded_sectors": superseded,
        "aborted_stale": aborted_stale,
        "counts": counts,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    log.info(
        "fundamental_divergence: wrote {w}/{n} rows; long={l} short={s} aligned={a}",
        w=written, n=len(rows),
        l=counts.get("long_candidate", 0),
        s=counts.get("short_candidate", 0),
        a=counts.get("aligned", 0),
    )
    return summary


# ── SYNTH-26 emit helper ───────────────────────────────────────────

def _emit_divergence_signal(r: dict[str, Any]) -> None:
    """Compatibility no-op until signal consumers enforce SEC generations.

    Suppress direct callers as well as ``snapshot_all``. Binding the source
    row alone does not invalidate emitted ``signal_sources``, registry, or
    provisional journal records when SEC heads change. Existing evidence is
    left unchanged; historical-signal invalidation remains a rollout gate.
    """
    return None
