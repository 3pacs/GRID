#!/usr/bin/env python3
"""Do past winners keep winning? Read-only; rules in docs/research/winner-persistence-v1-protocol.md.

    python scripts/winner_persistence.py --json-out /tmp/winner-persistence.json

Opens the database with ``default_transaction_read_only=on`` and prints aggregates only.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import defaultdict
from collections.abc import Iterable, Sequence
from datetime import date
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import numpy as np

PICK_LAST_EXIT = date(2026, 11, 5)
CHECK_FIRST_ENTRY = date(2026, 11, 6)
MIN_PICK_DAYS = 20
MIN_CHECK_DAYS = 8
MIN_GROUP_TICKERS = 5
COST_PCT = 0.10
ALPHA = 0.05
T_BAR = 1.645
BANDS = ((0.0, 0.5, "below 0.50"), (0.5, 0.55, "0.50-0.55"), (0.55, 0.8500001, "0.55-0.85"), (0.8500001, 1.01, "above 0.85"))

SIGNALS_SQL = """
    SELECT DISTINCT ON (o.signal_source_id)
           o.source_type, {feed_id} AS feed_id, o.ticker, o.direction,
           o.entry_price_date, o.exit_price_date, o.raw_return, o.evaluation_version
      FROM signal_source_outcomes o
      JOIN signal_sources s ON s.id = o.signal_source_id
     WHERE o.evaluation_version IN ('sig-eval-5-split-basis', 'sig-eval-4-sessions')
       AND o.direction IN ('BUY', 'SELL') AND o.outcome <> 'INELIGIBLE'
       AND o.raw_return IS NOT NULL AND o.entry_price_date IS NOT NULL AND o.exit_price_date IS NOT NULL
       AND s.created_at < ((o.entry_price_date + TIME '16:00') AT TIME ZONE 'America/New_York')
     ORDER BY o.signal_source_id, o.evaluation_version DESC
"""

ORACLE_SQL = """
    SELECT p.ticker, p.direction, p.expiry,
           CAST((p.created_at AT TIME ZONE 'UTC') AS DATE) AS cdate, p.confidence, {verdict} AS verdict
      FROM {source}
     WHERE {verdict} IN ('hit', 'partial', 'miss') AND p.dedup_keep AND p.confidence IS NOT NULL
       AND p.direction IN {directions} AND p.id NOT LIKE 'astrogrid:%'
       AND p.created_at < ((p.expiry + TIME '16:00') AT TIME ZONE 'America/New_York') {extra}
"""


def nw_t(values: Sequence[float], lag: int) -> tuple[float, float]:
    """Mean and Newey-West t of a day-ordered series; t is 0 when it cannot be formed."""
    x = np.asarray(values, dtype=float)
    n = len(x)
    if n < 2:
        return (float(x.mean()) if n else 0.0), 0.0
    e = x - x.mean()
    lag = max(0, min(int(lag), n // 3))
    var = float(e @ e) / n
    for k in range(1, lag + 1):
        var += 2.0 * (1.0 - k / (lag + 1)) * float(e[k:] @ e[:-k]) / n
    var *= n / (n - 1)
    return float(x.mean()), (float(x.mean()) / math.sqrt(var / n) if var > 1e-18 else 0.0)


def upper_p(t: float) -> float:
    return 0.5 * math.erfc(t / math.sqrt(2.0))


def bh(pvals: Sequence[float]) -> list[float]:
    m, out, best = len(pvals), [1.0] * len(pvals), 1.0
    for rank, i in reversed(list(enumerate(sorted(range(m), key=lambda j: pvals[j]), 1))):
        best = min(best, pvals[i] * m / rank)
        out[i] = best
    return out


def rank_corr(a: Sequence[float], b: Sequence[float]) -> float:
    def ranks(v: Sequence[float]) -> np.ndarray:
        arr = np.asarray(v, dtype=float)
        _, inv, cnt = np.unique(arr, return_inverse=True, return_counts=True)
        return (np.cumsum(cnt) - (cnt - 1) / 2.0)[inv]

    if len(a) < 3:
        return float("nan")
    ra, rb = ranks(a), ranks(b)
    if ra.std() == 0 or rb.std() == 0:
        return float("nan")
    return float(np.corrcoef(ra, rb)[0, 1])


def unit_name(source_type: str, feed_id: str, ticker: str) -> str:
    return f"{source_type} | {ticker}" if source_type == "options_flow" else f"{source_type} / {feed_id}"


def daily_units(rows: Iterable[Sequence[Any]]) -> dict[str, dict[date, tuple[float, date]]]:
    """unit -> entry day -> (mean drift-free signed return %, last exit day)."""
    rows = [r for r in rows if math.isfinite(float(r[6]))]
    group: dict[tuple[date, date], dict[str, float]] = defaultdict(dict)
    for _, _, ticker, _, entry, exit_, ret, *_ in rows:
        group[(entry, exit_)][ticker] = float(ret)
    peer = {k: float(np.mean(list(v.values()))) for k, v in group.items() if len(v) >= MIN_GROUP_TICKERS}
    per_stock: dict[tuple[str, date, str], list[float]] = defaultdict(list)
    exits: dict[tuple[str, date], date] = {}
    for src, feed, ticker, side, entry, exit_, ret, *_ in rows:
        if (entry, exit_) not in peer:
            continue
        unit = unit_name(src, feed, ticker)
        sign = 1.0 if side == "BUY" else -1.0
        per_stock[(unit, entry, ticker)].append(sign * (float(ret) - peer[(entry, exit_)]))
        exits[(unit, entry)] = max(exit_, exits.get((unit, entry), exit_))
    per_day: dict[str, dict[date, list[float]]] = defaultdict(lambda: defaultdict(list))
    for (unit, entry, _), vals in per_stock.items():
        per_day[unit][entry].append(float(np.mean(vals)))
    return {u: {d: (float(np.mean(v)), exits[(u, d)]) for d, v in days.items()} for u, days in per_day.items()}


def overlap_lag(days: Sequence[tuple[date, date]]) -> int:
    """Median count of later entry days that fall inside one holding period."""
    entries = [d for d, _ in days]
    return int(np.median([sum(1 for e in entries if d < e < x) for d, x in days])) if days else 0


def group_check(units: Sequence[str], check: dict[str, dict[date, tuple[float, date]]]) -> dict[str, Any]:
    by_day: dict[date, list[float]] = defaultdict(list)
    exits: dict[date, date] = {}
    for u in units:
        for d, (v, x) in check.get(u, {}).items():
            by_day[d].append(v)
            exits[d] = max(x, exits.get(d, x))
    days = sorted(by_day)
    series = [float(np.mean(by_day[d])) for d in days]
    lag = overlap_lag([(d, exits[d]) for d in days])
    gross, t = nw_t(series, lag)
    net, t_net = nw_t([v - COST_PCT for v in series], lag)
    seen = [u for u in units if check.get(u)]
    verdict = "PASS" if days and t_net > T_BAR else ("FAIL" if len(days) >= 20 else "TOO_FEW_DAYS")
    return {"units": len(units), "units_seen_in_check": len(seen), "check_days": len(days), "lag": lag,
            "gross_mean_pct": gross, "gross_t": t, "net_mean_pct": net, "net_t": t_net,
            "units_positive": sum(np.mean([v for v, _ in check[u].values()]) > 0 for u in seen), "verdict": verdict}


def signals_part(rows: Sequence[Sequence[Any]]) -> dict[str, Any]:
    pick = daily_units(r for r in rows if r[5] <= PICK_LAST_EXIT)
    check = daily_units(r for r in rows if r[4] >= CHECK_FIRST_ENTRY)
    stats = {}
    for unit, days in pick.items():
        if len(days) < MIN_PICK_DAYS:
            continue
        ordered = sorted(days)
        mean, t = nw_t([days[d][0] for d in ordered], overlap_lag([(d, days[d][1]) for d in ordered]))
        stats[unit] = (mean, t, len(days))
    names = sorted(stats)
    adjusted = dict(zip(names, bh([upper_p(stats[u][1]) for u in names])))
    picked = [u for u in names if adjusted[u] < ALPHA]
    best = sorted(names, key=lambda u: -stats[u][1])
    tenth = best[: max(1, len(best) // 10)] if best else []
    both = [u for u in names if len(check.get(u, {})) >= MIN_CHECK_DAYS]

    def line(u: str) -> dict[str, Any]:
        vals = [v for v, _ in check.get(u, {}).values()]
        return {"unit": u, "pick_mean_pct": stats[u][0], "pick_t": stats[u][1], "pick_days": stats[u][2],
                "bh_p": adjusted[u], "check_days": len(vals), "check_mean_pct": float(np.mean(vals)) if vals else None}

    return {"rows": len(rows), "versions": _count(r[7] for r in rows),
            "check_rows": sum(r[4] >= CHECK_FIRST_ENTRY for r in rows),
            "last_entry": max((r[4] for r in rows), default=None),
            "eligible_units": len(names), "picked": group_check(picked, check), "best_tenth": group_check(tenth, check),
            "all_eligible": group_check(names, check),
            "rank_correlation": rank_corr([stats[u][1] for u in both],
                                          [np.mean([v for v, _ in check[u].values()]) for u in both]),
            "rank_correlation_units": len(both), "top": [line(u) for u in best[:15]]}


def _count(items: Iterable[Any]) -> dict[str, int]:
    out: dict[str, int] = defaultdict(int)
    for i in items:
        out[str(i)] += 1
    return dict(out)


def oracle_part(rows: Sequence[Sequence[Any]], long_sides: Iterable[str]) -> dict[str, Any]:
    longs = set(long_sides)
    calls = [(tk, side in longs, exp, cd, float(c), verdict != "miss") for tk, side, exp, cd, c, verdict in rows]
    ups: dict[tuple[date, date], dict[str, bool]] = defaultdict(dict)
    for tk, is_long, exp, cd, _, right in calls:
        ups[(cd, exp)][tk] = right == is_long
    base = {k: float(np.mean(list(v.values()))) for k, v in ups.items()}
    cell: dict[tuple[str, date, str, date, bool], list[tuple[float, float]]] = defaultdict(list)
    ranked: dict[date, dict[tuple[str, date, bool], list[tuple[float, bool]]]] = defaultdict(lambda: defaultdict(list))
    for tk, is_long, exp, cd, conf, right in calls:
        chance = base[(cd, exp)] if is_long else 1.0 - base[(cd, exp)]
        band = next((b for lo, hi, b in BANDS if lo <= conf < hi), None)
        if band is None:
            continue
        cell[(band, cd, tk, exp, is_long)].append((float(right), chance))
        ranked[cd][(tk, exp, is_long)].append((conf, right))
    out: dict[str, Any] = {"rows": len(calls), "created_days": len(ranked), "bands": {}}
    for _, _, band in BANDS:
        by_day: dict[date, list[tuple[float, float]]] = defaultdict(list)
        n = 0
        for (b, cd, *_), vals in cell.items():
            if b == band:
                by_day[cd].append((float(np.mean([v[0] for v in vals])), float(np.mean([v[1] for v in vals]))))
                n += 1
        if not n:
            continue
        flat = [v for vals in by_day.values() for v in vals]
        hit, chance = (float(np.mean([v[i] for v in flat])) for i in (0, 1))
        skill = hit - chance
        d = len(by_day)
        se = math.sqrt(d / (d - 1) * sum(sum(r - c - skill for r, c in v) ** 2 for v in by_day.values())) / n if d > 1 else None
        out["bands"][band] = {"distinct_calls": n, "days": d, "direction_right": hit, "same_side_base_rate": chance,
                              "skill": skill, "skill_se": se}
    ics = []
    for cd in sorted(ranked):
        pts = [(np.mean([c for c, _ in v]), np.mean([r for _, r in v])) for v in ranked[cd].values()]
        if len(pts) >= 10:
            ic = rank_corr([p[0] for p in pts], [p[1] for p in pts])
            if math.isfinite(ic):
                ics.append(ic)
    mean, t = nw_t(ics, 5)
    out["confidence_rank"] = {"days": len(ics), "mean_correlation": mean, "t": t, "identifies_winners": t > T_BAR}
    return out


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db-url", default=None)
    ap.add_argument("--timeout-s", type=int, default=600)
    ap.add_argument("--json-out", type=Path)
    args = ap.parse_args(argv)

    from sqlalchemy import text

    from evaluation.edge_report import GRADEABLE_DIRECTION_SQL, LONG_DIRECTION_SQL
    from ingestion.altdata.quiverquant_identity import feed_source_id_sql
    from oracle.calibration import RESCORE_SCORING_VERSION
    from scripts.edge_report import read_only_engine
    from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS

    engine = read_only_engine(args.db_url, args.timeout_s)
    longs = [s.strip().strip("'") for s in LONG_DIRECTION_SQL.strip("() ").split(",")]
    visible = VISIBLE_ORACLE_PREDICTIONS
    with engine.connect() as conn:
        signals = [tuple(r) for r in conn.execute(text(SIGNALS_SQL.replace("{feed_id}", feed_source_id_sql("s.source_id"))))]
        fill = lambda source, verdict, extra: (ORACLE_SQL.replace("{source}", source).replace("{verdict}", verdict)
                                               .replace("{directions}", GRADEABLE_DIRECTION_SQL).replace("{extra}", extra))
        close = "AND p.scored_at >= ((p.expiry + TIME '16:00') AT TIME ZONE 'America/New_York')"
        official = [tuple(r) for r in conn.execute(text(fill(f"{visible} p", "p.verdict", close)))]
        rescored = [tuple(r) for r in conn.execute(
            text(fill(f"oracle_prediction_rescores r JOIN {visible} p ON p.id = r.prediction_id", "r.verdict",
                      "AND r.scoring_version = :v AND r.official = FALSE")), {"v": RESCORE_SCORING_VERSION})]
        curve = conn.execute(text(
            "SELECT COUNT(*), COUNT(DISTINCT model_name), MIN(last_updated), MAX(last_updated),"
            " SUM(CASE WHEN n_predictions < 30 THEN 1 ELSE 0 END), SUM(n_predictions)"
            " FROM confidence_reliability_curves")).one()
        conn.rollback()
    result = {"signals": signals_part(signals), "oracle_official": oracle_part(official, longs),
              "oracle_rescored_hindsight": oracle_part(rescored, longs),
              "calibration_table": dict(zip(("rows", "models", "oldest_update", "newest_update", "cells_under_30", "calls"), curve))}
    body = json.dumps(result, indent=1, default=str)
    if args.json_out:
        args.json_out.write_text(body, encoding="utf-8")
    print(body)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
