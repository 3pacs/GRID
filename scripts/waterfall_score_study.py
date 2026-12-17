#!/usr/bin/env python3
"""Waterfall score forward check: does the forced-flow score say anything about SPY's next sessions?

Protocol (written before any outcome): docs/research/waterfall-score-forward-check-v1-protocol.md.
Read-only. It changes nothing in ``intelligence/forced_flow_monitor.py``; it calls the monitor's own
``scan_thresholds`` and ``calendar_window`` and the gamma engine's own profile maths.

Two steps, so the session counts exist before any forward price is read::

    python scripts/waterfall_score_study.py inventory --state state.json --out inventory.json \
        [--squeezemetrics-csv DIX.csv]
    python scripts/waterfall_score_study.py outcomes --state state.json --out results.json \
        [--squeezemetrics-csv DIX.csv]

``inventory`` rebuilds the conditions for every session and reads entry closes only. ``outcomes`` refuses a
state file whose hash it was not given by ``inventory``.

Arm A: the monitor's four conditions from GRID's non-Schwab SPY chains (2026-03-26 on).
Arm B: SqueezeMetrics dealer gamma below zero as the short-gamma condition, with the monitor's calendar
(2011-05-03..2022-12-30). A stand-in for two of the four conditions, not the monitor.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sys
from bisect import bisect_left
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

SCHEMA = "waterfall-score-forward-check/1"
HORIZONS: tuple[int, ...] = (1, 3, 5)
BLOCK = 10
RESAMPLES = 10_000
SEED = 20261217
MIN_SESSIONS = 20
MIN_EPISODES = 5
DECISION_UTC = time(6, 0)
ARM_A_FIRST_DECISION = date(2026, 3, 26)
ARM_B_FIRST_DECISION = date(2011, 5, 3)
ARM_B_LAST_DECISION = date(2022, 12, 30)
POWER_DELTA_PP = 0.5
POWER_Z = 2.8          # 1.96 + 0.84: 80 % power at two-sided 5 %
SPOT_MAX_AGE_DAYS = 4  # the engine's own bound on the close it takes as spot
CONDITIONS: tuple[str, ...] = (
    "gamma_flip_proximity", "short_gamma_regime", "put_wall_proximity", "high_impact_catalyst_within_5d",
)
COMPOUND = "compound_regime_catalyst"
HIGH_IMPACT = frozenset({"QUARTERLY_OPEX", "JHEQX_ROLL", "FOMC", "AUTOCALL_OBS"})
ET = ZoneInfo("America/New_York")


# ── Pure pieces (tested in tests/test_waterfall_score_study.py) ──────────


def decision_instant(day: date) -> datetime:
    """06:00 UTC on the session: when Hermes opens the briefing window."""
    return datetime.combine(day, DECISION_UTC, UTC)


def pick_chain(
    engine_day: date | None, legacy_day: date | None,
) -> tuple[date, str] | None:
    """The later of the two candidate chain days; the registry path wins a tie."""
    cands: list[tuple[date, int, str]] = []
    if engine_day is not None:
        cands.append((engine_day, 1, "engine"))
    if legacy_day is not None:
        cands.append((legacy_day, 0, "legacy_reconstruction"))
    if not cands:
        return None
    day, _, path = max(cands)
    return day, path


def sessions_behind(days: Sequence[date], chain_day: date, decision_day: date) -> int:
    """Sessions between the chain's day and the session before ``decision_day`` (0 = fresh).

    A chain dated the decision day itself (captured before 06:00 UTC) is fresh too.
    """
    prev = bisect_left(days, decision_day) - 1
    at = bisect_left(days, chain_day)
    return max(0, prev - at)


def episodes(mask: np.ndarray) -> int:
    """Runs of consecutive True values."""
    m = np.asarray(mask, dtype=bool)
    if m.size == 0:
        return 0
    return int(m[0]) + int(np.sum(m[1:] & ~m[:-1]))


def forward_outcomes(
    cross: np.ndarray, low_ratio: np.ndarray, entry: int, horizons: Sequence[int] = HORIZONS,
) -> dict[int, tuple[float, float]] | None:
    """Forward return and worst intraday drawdown from the close at index ``entry``.

    ``cross`` is a close series comparable across days (adjusted close, or an index close);
    ``low_ratio`` is each day's low over its own close. Returns ``{h: (return, drawdown)}`` as fractions,
    drawdown never above 0, or ``None`` when any needed price is missing.
    """
    last = entry + max(horizons)
    if entry < 0 or last >= len(cross):
        return None
    base = cross[entry]
    window_c = cross[entry + 1:last + 1]
    window_l = low_ratio[entry + 1:last + 1]
    if not (math.isfinite(base) and base > 0 and np.all(np.isfinite(window_c)) and np.all(np.isfinite(window_l))):
        return None
    lows = window_c * window_l / base - 1.0
    return {h: (float(window_c[h - 1] / base - 1.0), float(min(0.0, lows[:h].min()))) for h in horizons}


def block_indices(n: int, block: int, rows: int, rng: np.random.Generator) -> np.ndarray:
    """``rows`` circular moving-block resamples of ``range(n)``."""
    k = math.ceil(n / block)
    starts = rng.integers(0, n, size=(rows, k))
    return ((starts[:, :, None] + np.arange(block)[None, None, :]) % n).reshape(rows, k * block)[:, :n]


def _masked_mean(y: np.ndarray, mask: np.ndarray, idx: np.ndarray) -> np.ndarray:
    m = mask[idx]
    cnt = m.sum(axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(cnt > 0, (y[idx] * m).sum(axis=1) / cnt, np.nan)


def diff_stat(y: np.ndarray, on: np.ndarray, off: np.ndarray) -> Callable[[np.ndarray], np.ndarray]:
    """Mean of ``y`` where ``on`` minus mean where ``off``, per resample row."""
    return lambda idx: _masked_mean(y, on, idx) - _masked_mean(y, off, idx)


def interaction_stat(
    y: np.ndarray, both: np.ndarray, a_only: np.ndarray, b_only: np.ndarray, neither: np.ndarray,
) -> Callable[[np.ndarray], np.ndarray]:
    return lambda idx: (_masked_mean(y, both, idx) - _masked_mean(y, a_only, idx)
                        - _masked_mean(y, b_only, idx) + _masked_mean(y, neither, idx))


def slope_stat(y: np.ndarray, x: np.ndarray) -> Callable[[np.ndarray], np.ndarray]:
    """OLS slope of ``y`` on ``x`` per resample row."""
    def stat(idx: np.ndarray) -> np.ndarray:
        xs, ys = x[idx], y[idx]
        xc = xs - xs.mean(axis=1, keepdims=True)
        var = (xc * xc).sum(axis=1)
        with np.errstate(invalid="ignore", divide="ignore"):
            return np.where(var > 0, (xc * (ys - ys.mean(axis=1, keepdims=True))).sum(axis=1) / var, np.nan)
    return stat


def bootstrap(
    stat: Callable[[np.ndarray], np.ndarray], n: int, *, block: int = BLOCK, resamples: int = RESAMPLES,
    seed: int = SEED, chunk: int = 500,
) -> dict[str, float | int | None]:
    """Point value, 95 % percentile interval and standard error of ``stat`` under the block bootstrap."""
    point = float(stat(np.arange(n)[None, :])[0])
    rng = np.random.default_rng(seed)
    out: list[np.ndarray] = []
    done = 0
    while done < resamples:
        rows = min(chunk, resamples - done)
        out.append(stat(block_indices(n, block, rows, rng)))
        done += rows
    draws = np.concatenate(out)
    ok = draws[np.isfinite(draws)]
    if ok.size < resamples * 0.9 or not math.isfinite(point):
        return {"value": point if math.isfinite(point) else None, "lo": None, "hi": None, "se": None,
                "dropped": int(resamples - ok.size)}
    lo, hi = np.percentile(ok, [2.5, 97.5])
    return {"value": point, "lo": float(lo), "hi": float(hi), "se": float(ok.std(ddof=1)),
            "dropped": int(resamples - ok.size)}


def contrast(y: np.ndarray, on: np.ndarray, off: np.ndarray, *, with_interval: bool = True) -> dict[str, Any]:
    """One comparison cell: means, counts, episodes, and the interval when the cell is large enough."""
    on = np.asarray(on, dtype=bool)
    off = np.asarray(off, dtype=bool)
    n_on, n_off = int(on.sum()), int(off.sum())
    cell: dict[str, Any] = {
        "n_on": n_on, "n_off": n_off, "episodes_on": episodes(on), "episodes_off": episodes(off),
        "mean_on": float(y[on].mean()) if n_on else None,
        "mean_off": float(y[off].mean()) if n_off else None,
        "baseline": float(y.mean()) if y.size else None,
    }
    big = (min(n_on, n_off) >= MIN_SESSIONS and min(cell["episodes_on"], cell["episodes_off"]) >= MIN_EPISODES)
    if n_on and n_off:
        cell["diff"] = cell["mean_on"] - cell["mean_off"]
    if with_interval and big:
        b = bootstrap(diff_stat(y, on, off), y.size)
        cell.update(lo=b["lo"], hi=b["hi"], se=b["se"], dropped=b["dropped"])
        if b["se"]:
            cell["detectable"] = POWER_Z * b["se"]
            cell["sessions_for_half_point"] = int(math.ceil(y.size * (POWER_Z * b["se"] / POWER_DELTA_PP) ** 2))
    else:
        cell["interval"] = "too few sessions or episodes" if not big else "not computed"
    return cell


class FileSessions:
    """A session calendar made of a file's own dates, in the shape ``calendar_window`` reads."""

    version = "dates-of-the-squeezemetrics-file"

    class _Session:
        def __init__(self, day: date) -> None:
            self.closes = datetime.combine(day, time(16, 0), ET)

    def __init__(self, days: Sequence[date]) -> None:
        self.days: tuple[date, ...] = tuple(sorted(days))
        self._set = frozenset(self.days)
        self.start, self.end = self.days[0], self.days[-1]

    def covers(self, day: date) -> bool:
        return self.start <= day <= self.end

    def for_date(self, day: date) -> Any:
        return self._Session(day) if day in self._set else None


def tripped_names(regime: Any, events: list[Any]) -> dict[str, bool]:
    """The monitor's own checks by name (four conditions and the compound setup)."""
    from intelligence.forced_flow_monitor import scan_thresholds

    return {t.name: bool(t.tripped) for t in scan_thresholds(regime, events)}


def catalyst_within(events: list[Any], sessions: int) -> bool:
    return any(e.kind in HIGH_IMPACT and e.trading_days_out <= sessions for e in events)


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ── Reads (all read-only) ────────────────────────────────────────────────


def _engine() -> Any:
    """A small engine of its own whose every transaction is read-only (the shared one sets its own options)."""
    from sqlalchemy import create_engine, text

    from config import settings

    engine = create_engine(
        settings.DB_URL, pool_size=2, max_overflow=0, pool_pre_ping=True,
        connect_args={"options": "-c default_transaction_read_only=on -c statement_timeout=600000"})
    with engine.connect() as conn:
        mode = conn.execute(text("SHOW default_transaction_read_only")).scalar()
    if str(mode).lower() != "on":
        raise SystemExit("refusing to run: the connection is not read-only")
    return engine


def _chain_days(conn: Any) -> dict[date, tuple[int, datetime, datetime]]:
    """Snapshot days of non-Schwab SPY chains with their row count and creation clocks."""
    from store.options_provenance import VISIBLE_SNAPSHOTS, visible_sql

    rows = conn.execute(visible_sql(
        "SELECT s.snap_date, COUNT(*), MIN(s.created_at), MAX(s.created_at) FROM " + VISIBLE_SNAPSHOTS
        + " s WHERE s.ticker = :t GROUP BY s.snap_date", False), {"t": "SPY"}).fetchall()
    return {r[0]: (int(r[1]), r[2], r[3]) for r in rows}


def _legacy_chain(conn: Any, snap_day: date, cutoff: datetime) -> Any:
    """The day's rows as a chain frame in the engine's shape (no capture provenance)."""
    import pandas as pd

    from store.options_provenance import VISIBLE_SNAPSHOTS, visible_sql

    rows = conn.execute(visible_sql(
        "SELECT s.strike, s.opt_type, s.open_interest, s.implied_vol, s.expiry, s.created_at FROM "
        + VISIBLE_SNAPSHOTS + " s WHERE s.ticker = :t AND s.snap_date = :d AND s.created_at <= :cutoff",
        False), {"t": "SPY", "d": snap_day, "cutoff": cutoff}).fetchall()
    latest: dict[tuple, tuple] = {}
    for strike, opt_type, oi, iv, expiry, created in rows:
        key = (expiry, strike, opt_type)
        if key not in latest or created > latest[key][5]:
            latest[key] = (strike, opt_type, oi, iv, expiry, created)
    kept = [r for r in latest.values()
            if r[2] is not None and r[3] is not None and r[2] > 0 and r[3] > 0 and (r[4] - snap_day).days > 0
            and math.isfinite(float(r[0])) and math.isfinite(float(r[2])) and math.isfinite(float(r[3]))]
    if not kept:
        return pd.DataFrame()
    df = pd.DataFrame(kept, columns=["strike", "opt_type", "open_interest", "implied_volatility", "expiry",
                                     "created_at"])
    df["dte"] = [(e - snap_day).days for e in df["expiry"]]
    for col in ("strike", "open_interest", "implied_volatility"):
        df[col] = df[col].astype(float)
    created = [r[5] for r in latest.values()]
    df.attrs.update(
        snap_date=snap_day, batch_id="legacy-rows", capture_ordinal=0,
        capture_started_at=min(created), capture_completed_at=max(created),
        provider_regular_market_at_min=min(created), provider_regular_market_at_max=max(created),
        created_at_min=min(created), created_at_max=max(created))
    return df


def _receipt(price: float, obs_day: date, known: datetime) -> dict[str, Any]:
    return {"price": float(price), "obs_date": obs_day, "available_at": known, "receipt_created_at": known,
            "release_date": obs_day, "vintage_date": obs_day, "receipt_id": None}


def _close_before(closes: dict[date, Any], cut: datetime, *, on_or_before: date | None = None,
                  ) -> tuple[dict[str, Any], bool] | None:
    """The latest completed close dated before ``cut``'s UTC day (or exactly ``on_or_before``).

    Returns the receipt-shaped spot and whether the value had to come from a vintage pulled after ``cut``.
    """
    cut_day = cut.astimezone(UTC).date()
    if on_or_before is not None:
        days = [on_or_before] if on_or_before in closes else []
    else:
        days = [d for d in closes if d < cut_day and (cut_day - d).days <= SPOT_MAX_AGE_DAYS]
    if not days:
        return None
    day = max(days)
    obs = closes[day].known_at(cut)
    backfilled = obs is None
    if backfilled:
        obs = closes[day].first
    return _receipt(obs.value, day, obs.pull_timestamp), backfilled


def _profile(db_engine: Any, chain: Any, receipt: dict[str, Any]) -> dict[str, Any]:
    """The engine's own profile maths on a chain and spot chosen here."""
    from physics.dealer_gamma import DealerGammaEngine

    class _Replay(DealerGammaEngine):
        def _load_chain(self, ticker: str, snap_date: date, **_: Any) -> Any:
            return chain

        def _get_spot_receipt(self, ticker: str, chain_completed_at: Any) -> dict | None:
            return receipt

    return _Replay(db_engine).compute_gex_profile("SPY", chain.attrs["snap_date"])


def _conditions(profile: dict[str, Any], decision_day: date, calendar: Any = None) -> dict[str, Any]:
    from intelligence.forced_flow_monitor import GammaRegimeSnapshot, calendar_window

    snap = GammaRegimeSnapshot(
        regime=profile["regime"], spot=float(profile["spot"]), gamma_flip=profile.get("gamma_flip"),
        put_wall=profile.get("put_wall"), call_wall=profile.get("call_wall"),
        aggregate_gex=float(profile.get("gex_aggregate") or 0.0), snapshot_date=str(profile.get("snap_date")))
    events = calendar_window(decision_day, sessions=calendar).events
    names = tripped_names(snap, events)
    return {
        "regime": snap.regime, "spot": snap.spot, "gamma_flip": snap.gamma_flip, "put_wall": snap.put_wall,
        "gex_normalized": profile.get("gex_normalized"),
        "conditions": {c: names[c] for c in CONDITIONS}, "compound": names[COMPOUND],
        "score": sum(names[c] for c in CONDITIONS),
    }


def build_arm_a(db_engine: Any, last_decision: date) -> list[dict[str, Any]]:
    """One row per session from 2026-03-26: the replayed conditions, or why there is no reading."""
    from evaluation.prices import us_listed_close_boundary
    from ingestion.market_calendar import is_market_open, last_trading_day
    from intelligence.forced_flow_monitor import xnys_calendar
    from physics.dealer_gamma import DealerGammaEngine
    from store.observations import read_completed_closes

    days = xnys_calendar().days
    eng = DealerGammaEngine(db_engine)
    rows: list[dict[str, Any]] = []
    with db_engine.connect() as conn:
        chain_days = _chain_days(conn)
        closes = read_completed_closes(
            conn, "YF:SPY:close", start=ARM_A_FIRST_DECISION - timedelta(days=20), end=last_decision,
            boundary=us_listed_close_boundary, source=("yfinance", "TIINGO"))
        for i in range(bisect_left(days, ARM_A_FIRST_DECISION), len(days)):
            day = days[i]
            if day > last_decision:
                break
            cutoff = decision_instant(day)
            row: dict[str, Any] = {"day": day.isoformat()}
            selected = eng.latest_completed_capture_batch("SPY", last_trading_day(day), cutoff)
            legacy = max((d for d, (_, _, last) in chain_days.items()
                          if d <= day and last <= cutoff and is_market_open(d)), default=None)
            pick = pick_chain(selected[0] if selected else None, legacy)
            if pick is None:
                rows.append({**row, "reading": False, "reason": "no_chain"})
                continue
            chain_day, path = pick
            behind = sessions_behind(days, chain_day, day)
            row.update(path=path, chain_day=chain_day.isoformat(), sessions_behind=behind)
            if behind > 0:
                rows.append({**row, "reading": False, "reason": "stale_chain"})
                continue
            if path == "engine":
                chain = eng._load_chain("SPY", chain_day, capture_batch_id=selected[1], cutoff=cutoff)
            else:
                chain = _legacy_chain(conn, chain_day, cutoff)
            if chain.empty:
                rows.append({**row, "reading": False, "reason": "chain_refused"})
                continue
            completed = chain.attrs["capture_completed_at"]
            row["chain_completed_at"] = completed.isoformat()
            row["chain_rows"] = len(chain)
            if path == "engine":
                receipt = eng._get_spot_receipt("SPY", completed)
                backfilled = False
            else:
                got = _close_before(closes, completed)
                receipt, backfilled = got if got else (None, False)
            if receipt is None:
                rows.append({**row, "reading": False, "reason": "no_spot"})
                continue
            try:
                profile = _profile(db_engine, chain, receipt)
                if profile.get("error") or not profile.get("regime"):
                    raise ValueError(profile.get("error") or "no regime")
                row.update(_conditions(profile, day))
            except Exception as exc:  # the monitor would report UNKNOWN: no reading
                rows.append({**row, "reading": False, "reason": f"profile_refused: {exc}"[:120]})
                continue
            row.update(reading=True, spot_obs_date=receipt["obs_date"].isoformat(), spot_backfilled=backfilled)
            # Sensitivity fixed in the protocol: spot = the close of the session before the decision day.
            alt = _close_before(closes, cutoff, on_or_before=days[i - 1])
            if alt is not None:
                try:
                    alt_profile = _profile(db_engine, chain, alt[0])
                    if not alt_profile.get("error") and alt_profile.get("regime"):
                        row["alt"] = {**_conditions(alt_profile, day), "spot_backfilled": alt[1]}
                except Exception as exc:  # recorded: the sensitivity has no reading for this session
                    row["alt_refused"] = str(exc)[:120]
            rows.append(row)
    return rows


def read_squeezemetrics(path: Path) -> tuple[list[date], np.ndarray, np.ndarray]:
    days: list[date] = []
    price: list[float] = []
    gex: list[float] = []
    with path.open(newline="") as fh:
        for rec in csv.DictReader(fh):
            days.append(date.fromisoformat(rec["date"]))
            price.append(float(rec["price"]))
            gex.append(float(rec["gex"]))
    if days != sorted(set(days)):
        raise SystemExit("the SqueezeMetrics file's dates are not strictly increasing")
    return days, np.array(price), np.array(gex)


def build_arm_b(path: Path) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """One row per session 2011-05-03..2022-12-30: short gamma by sign, the monitor's calendar checks."""
    from intelligence.forced_flow_monitor import (
        GammaRegimeSnapshot,
        calendar_window,
        xnys_calendar,
    )

    days, price, gex = read_squeezemetrics(path)
    pinned = xnys_calendar()
    overlap = [d for d in days if pinned.covers(d)]
    lo, hi = bisect_left(pinned.days, overlap[0]), bisect_left(pinned.days, overlap[-1])
    if tuple(overlap) != tuple(pinned.days[lo:hi + 1]):
        raise SystemExit("the file's dates differ from the pinned XNYS manifest on the days both cover")
    cal = FileSessions(days)
    rows: list[dict[str, Any]] = []
    for i in range(1, len(days)):
        day = days[i]
        if not ARM_B_FIRST_DECISION <= day <= ARM_B_LAST_DECISION:
            continue
        short = bool(gex[i - 1] < 0)
        snap = GammaRegimeSnapshot(
            regime="SHORT_GAMMA" if short else "LONG_GAMMA", spot=float(price[i - 1]), gamma_flip=None,
            put_wall=None, call_wall=None, aggregate_gex=float(gex[i - 1]), snapshot_date=days[i - 1].isoformat())
        events = calendar_window(day, sessions=cal).events
        names = tripped_names(snap, events)
        rows.append({
            "day": day.isoformat(), "entry_index": i - 1, "short_gamma": short,
            "catalyst_5": names["high_impact_catalyst_within_5d"], "catalyst_3": catalyst_within(events, 3),
            "compound": names[COMPOUND],
        })
    meta = {"file_sha256": sha256_file(path), "file_first": days[0].isoformat(), "file_last": days[-1].isoformat(),
            "file_rows": len(days), "manifest_overlap_sessions": len(overlap)}
    return rows, meta


def proxy_agreement(arm_a: list[dict[str, Any]], path: Path) -> dict[str, Any]:
    """On sessions both exist: does the sign of SqueezeMetrics gamma match the monitor's regime?"""
    days, _, gex = read_squeezemetrics(path)
    at = {d: i for i, d in enumerate(days)}
    both = agree = sq_short = mon_short = neutral = 0
    for row in arm_a:
        day = date.fromisoformat(row["day"])
        i = at.get(day)
        if not row.get("reading") or i is None or i == 0:
            continue
        if row["regime"] == "NEUTRAL":
            neutral += 1
            continue
        both += 1
        s, m = bool(gex[i - 1] < 0), row["regime"] == "SHORT_GAMMA"
        sq_short += s
        mon_short += m
        agree += s == m
    return {"sessions_compared": both, "monitor_neutral_left_out": neutral, "agree": agree,
            "squeezemetrics_short": sq_short, "monitor_short": mon_short}


def _daily(conn: Any, series: str, source: str, start: date, end: date) -> dict[date, Any]:
    from store.observations import read_window

    return {o.obs_date: o for o in read_window(conn, series, source=source, start=start, as_of=end)}


def _spy_low_ratio(conn: Any, start: date, end: date, need: Sequence[date]) -> tuple[dict[date, float], str]:
    """Each day's SPY low over its own close, from the one source that covers the most needed days."""
    best: tuple[int, str, dict[date, float]] = (-1, "", {})
    for source in ("TIINGO", "yfinance", "KAGGLE_BULK"):
        low = _daily(conn, "YF:SPY:low", source, start, end)
        close = _daily(conn, "YF:SPY:close", source, start, end)
        ratio = {d: low[d].value / close[d].value for d in low
                 if d in close and close[d].value > 0 and 0 < low[d].value <= close[d].value * 1.0001}
        cover = sum(1 for d in need if d in ratio)
        if cover > best[0]:
            best = (cover, source, ratio)
    return best[2], best[1]


# ── Outcome tables ───────────────────────────────────────────────────────


def _outcome_matrix(days: Sequence[date], cross: np.ndarray, low_ratio: np.ndarray,
                    entries: Sequence[int]) -> tuple[np.ndarray, dict[str, np.ndarray]]:
    """Which rows have every outcome, and ``{name: values in percentage points}`` for those rows."""
    keep = np.zeros(len(entries), dtype=bool)
    cols: dict[str, list[float]] = {f"{k}_{h}": [] for h in HORIZONS for k in ("ret", "dd", "abs")}
    for j, e in enumerate(entries):
        out = forward_outcomes(cross, low_ratio, e)
        if out is None:
            continue
        keep[j] = True
        for h, (ret, dd) in out.items():
            cols[f"ret_{h}"].append(100 * ret)
            cols[f"dd_{h}"].append(100 * dd)
            cols[f"abs_{h}"].append(100 * abs(ret))
    return keep, {k: np.array(v) for k, v in cols.items()}


def _table(y: dict[str, np.ndarray], on: np.ndarray, off: np.ndarray, *, interval: bool = True) -> dict[str, Any]:
    return {name: contrast(vals, on, off, with_interval=interval) for name, vals in y.items()}


def _halves(y: dict[str, np.ndarray], on: np.ndarray, off: np.ndarray) -> dict[str, Any]:
    n = len(on)
    first = np.arange(n) < n // 2
    out: dict[str, Any] = {}
    for label, part in (("first_half", first), ("second_half", ~first)):
        out[label] = {name: contrast(vals[part], on[part], off[part], with_interval=False)
                      for name, vals in y.items() if name.endswith("_5")}
    return out


def arm_a_results(rows: list[dict[str, Any]], prices: dict[str, Any], key: str | None = None) -> dict[str, Any]:
    """Tables for Arm A. ``key='alt'`` uses the sensitivity conditions."""
    days: list[date] = prices["days"]
    at = {d: i for i, d in enumerate(days)}
    scored = []
    for r in rows:
        src = r.get(key) if key else r
        if not r.get("reading") or not src:
            continue
        i = at.get(date.fromisoformat(r["day"]))
        if i is None or i == 0:
            continue
        scored.append((i - 1, src))
    keep, y = _outcome_matrix(days, prices["cross"], prices["low_ratio"], [e for e, _ in scored])
    kept = [s for (_, s), k in zip(scored, keep) if k]
    score = np.array([s["score"] for s in kept], dtype=float)
    compound = np.array([s["compound"] for s in kept], dtype=bool)
    res: dict[str, Any] = {
        "sessions_scored": len(scored), "sessions_with_outcomes": len(kept),
        "score_counts": {str(k): int((score == k).sum()) for k in range(5)},
        "compound_on": int(compound.sum()),
        "alert_on_vs_off": _table(y, score >= 2, score <= 1),
        "compound_on_vs_off": _table(y, compound, ~compound),
        "alert_halves": _halves(y, score >= 2, score <= 1),
        "compound_halves": _halves(y, compound, ~compound),
        "buckets_vs_0_1": {str(k): _table(y, score == k, score <= 1) for k in (2, 3, 4)},
        "slope_per_point": {name: bootstrap(slope_stat(vals, score), vals.size) for name, vals in y.items()}
        if len(kept) >= MIN_SESSIONS and np.ptp(score) > 0 else {},
        "single_conditions": {
            c: _table(y, np.array([s["conditions"][c] for s in kept], dtype=bool),
                      ~np.array([s["conditions"][c] for s in kept], dtype=bool)) for c in CONDITIONS},
        "regime_counts": {g: sum(1 for s in kept if s["regime"] == g)
                          for g in ("SHORT_GAMMA", "NEUTRAL", "LONG_GAMMA")},
        "baseline": {name: {"mean": float(v.mean()), "sd": float(v.std(ddof=1))} for name, v in y.items()}
        if kept else {},
    }
    return res


def arm_b_results(rows: list[dict[str, Any]], price: np.ndarray, low_ratio: np.ndarray,
                  days: Sequence[date]) -> dict[str, Any]:
    keep, y = _outcome_matrix(days, price, low_ratio, [r["entry_index"] for r in rows])
    kept = [r for r, k in zip(rows, keep) if k]
    short = np.array([r["short_gamma"] for r in kept], dtype=bool)
    cat5 = np.array([r["catalyst_5"] for r in kept], dtype=bool)
    cat3 = np.array([r["catalyst_3"] for r in kept], dtype=bool)
    comp = np.array([r["compound"] for r in kept], dtype=bool)
    year = np.array([int(r["day"][:4]) for r in kept])
    not2020 = year != 2020

    def sub(mask: np.ndarray, interval: bool) -> dict[str, Any]:
        return {name: contrast(vals[mask], comp[mask], ~comp[mask], with_interval=interval)
                for name, vals in y.items() if name.endswith("_5")}

    cells = {"short_and_catalyst3": short & cat3, "short_only": short & ~cat3,
             "catalyst3_only": ~short & cat3, "neither": ~short & ~cat3}
    res: dict[str, Any] = {
        "sessions": len(rows), "sessions_with_outcomes": len(kept),
        "short_gamma_sessions": int(short.sum()), "short_gamma_episodes": episodes(short),
        "catalyst_5_sessions": int(cat5.sum()), "compound_sessions": int(comp.sum()),
        "compound_episodes": episodes(comp),
        "compound_on_vs_off": _table(y, comp, ~comp),
        "short_gamma_on_vs_off": _table(y, short, ~short),
        "catalyst_5_on_vs_off": _table(y, cat5, ~cat5),
        "compound_halves": _halves(y, comp, ~comp),
        "short_gamma_halves": _halves(y, short, ~short),
        "compound_without_2020": sub(not2020, True),
        "short_gamma_without_2020": {name: contrast(vals[not2020], short[not2020], ~short[not2020])
                                     for name, vals in y.items() if name.endswith("_5")},
        "compound_by_year": {str(yr): sub(year == yr, False) for yr in sorted(set(year.tolist()))},
        "interaction_cells": {label: {name: {"n": int(m.sum()), "episodes": episodes(m),
                                             "mean": float(vals[m].mean()) if m.any() else None}
                                      for name, vals in y.items()} for label, m in cells.items()},
        "interaction": {name: bootstrap(interaction_stat(vals, *cells.values()), vals.size)
                        for name, vals in y.items()},
        "baseline": {name: {"mean": float(v.mean()), "sd": float(v.std(ddof=1))} for name, v in y.items()},
    }
    return res


# ── Commands ─────────────────────────────────────────────────────────────


def _summary_a(rows: list[dict[str, Any]]) -> dict[str, Any]:
    reading = [r for r in rows if r.get("reading")]
    reasons: dict[str, int] = {}
    for r in rows:
        if not r.get("reading"):
            key = str(r.get("reason", "")).split(":")[0]
            reasons[key] = reasons.get(key, 0) + 1
    return {
        "sessions": len(rows), "first": rows[0]["day"] if rows else None, "last": rows[-1]["day"] if rows else None,
        "with_reading": len(reading), "no_reading": reasons,
        "by_path": {p: sum(1 for r in reading if r["path"] == p) for p in ("engine", "legacy_reconstruction")},
        "spot_backfilled": sum(1 for r in reading if r.get("spot_backfilled")),
        "score_counts": {str(k): sum(1 for r in reading if r["score"] == k) for k in range(5)},
        "compound_on": sum(1 for r in reading if r["compound"]),
        "regime_counts": {g: sum(1 for r in reading if r["regime"] == g)
                          for g in ("SHORT_GAMMA", "NEUTRAL", "LONG_GAMMA")},
        "condition_counts": {c: sum(1 for r in reading if r["conditions"][c]) for c in CONDITIONS},
        "with_sensitivity": sum(1 for r in reading if r.get("alt")),
    }


def cmd_inventory(args: argparse.Namespace) -> int:
    engine = _engine()
    last = date.fromisoformat(args.last_decision)
    arm_a = build_arm_a(engine, last)
    state: dict[str, Any] = {"schema": SCHEMA, "built_at": datetime.now(UTC).isoformat(),
                             "last_decision": last.isoformat(), "arm_a": arm_a}
    inventory: dict[str, Any] = {"schema": SCHEMA, "step": "inventory", "built_at": state["built_at"],
                                 "arm_a": _summary_a(arm_a)}
    if args.squeezemetrics_csv:
        path = Path(args.squeezemetrics_csv)
        arm_b, meta = build_arm_b(path)
        state["arm_b"] = arm_b
        short = [r["short_gamma"] for r in arm_b]
        inventory["arm_b"] = {
            **meta, "sessions": len(arm_b), "first": arm_b[0]["day"], "last": arm_b[-1]["day"],
            "short_gamma_sessions": sum(short), "short_gamma_episodes": episodes(np.array(short)),
            "catalyst_5_sessions": sum(r["catalyst_5"] for r in arm_b),
            "compound_sessions": sum(r["compound"] for r in arm_b),
            "compound_episodes": episodes(np.array([r["compound"] for r in arm_b])),
        }
        inventory["proxy_agreement"] = proxy_agreement(arm_a, path)
    state_path = Path(args.state)
    state_path.write_text(json.dumps(state, sort_keys=True))
    inventory["state_sha256"] = sha256_file(state_path)
    Path(args.out).write_text(json.dumps(inventory, indent=2, sort_keys=True) + "\n")
    sys.stdout.write(json.dumps(inventory, indent=2, sort_keys=True) + "\n")
    return 0


def cmd_outcomes(args: argparse.Namespace) -> int:
    state_path = Path(args.state)
    if sha256_file(state_path) != args.state_sha256:
        raise SystemExit("the state file is not the one the inventory step wrote")
    state = json.loads(state_path.read_text())
    engine = _engine()
    from intelligence.forced_flow_monitor import xnys_calendar

    days = [d for d in xnys_calendar().days if date(2026, 3, 1) <= d <= date.fromisoformat(args.prices_through)]
    results: dict[str, Any] = {"schema": SCHEMA, "step": "outcomes", "state_sha256": args.state_sha256,
                               "run_at": datetime.now(UTC).isoformat(),
                               "settings": {"block": BLOCK, "resamples": RESAMPLES, "seed": SEED,
                                            "horizons": list(HORIZONS)}}
    with engine.connect() as conn:
        adj = _daily(conn, "YF:SPY:adj_close", "TIINGO", days[0], days[-1])
        low = _daily(conn, "YF:SPY:low", "TIINGO", days[0], days[-1])
        close = _daily(conn, "YF:SPY:close", "TIINGO", days[0], days[-1])
        cross = np.array([adj[d].value if d in adj else np.nan for d in days])
        ratio = np.array([low[d].value / close[d].value if d in low and d in close else np.nan for d in days])
        pulls = [adj[d].pull_timestamp for d in days if d in adj]
        results["arm_a_prices"] = {
            "source": "TIINGO", "sessions": len(days), "missing": int(np.isnan(cross).sum() + np.isnan(ratio).sum()),
            "adjusted_close_oldest_pull": min(pulls).isoformat() if pulls else None,
        }
        prices = {"days": days, "cross": cross, "low_ratio": ratio}
        results["arm_a"] = arm_a_results(state["arm_a"], prices)
        results["arm_a_sensitivity_spot_prior_close"] = arm_a_results(state["arm_a"], prices, key="alt")
        if state.get("arm_b") and args.squeezemetrics_csv:
            b_days, price, _ = read_squeezemetrics(Path(args.squeezemetrics_csv))
            need = [d for d in b_days if ARM_B_FIRST_DECISION <= d <= ARM_B_LAST_DECISION + timedelta(days=14)]
            ratio_b, source = _spy_low_ratio(conn, need[0], need[-1], need)
            lr = np.array([ratio_b.get(d, np.nan) for d in b_days])
            results["arm_b_prices"] = {"low_over_close_source": source,
                                       "needed": len(need), "covered": sum(1 for d in need if d in ratio_b)}
            results["arm_b"] = arm_b_results(state["arm_b"], price, lr, b_days)
    Path(args.out).write_text(json.dumps(results, indent=2, sort_keys=True) + "\n")
    sys.stdout.write(f"wrote {args.out}\n")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    inv = sub.add_parser("inventory", help="rebuild the conditions and count sessions; reads no forward price")
    inv.add_argument("--state", required=True)
    inv.add_argument("--out", required=True)
    inv.add_argument("--last-decision", required=True, help="last session to score (its 5-session outcome must exist)")
    inv.add_argument("--squeezemetrics-csv")
    inv.set_defaults(fn=cmd_inventory)
    out = sub.add_parser("outcomes", help="join forward prices to the frozen conditions")
    out.add_argument("--state", required=True)
    out.add_argument("--state-sha256", required=True)
    out.add_argument("--out", required=True)
    out.add_argument("--prices-through", required=True)
    out.add_argument("--squeezemetrics-csv")
    out.set_defaults(fn=cmd_outcomes)
    args = parser.parse_args(argv)
    return int(args.fn(args))


if __name__ == "__main__":
    raise SystemExit(main())
