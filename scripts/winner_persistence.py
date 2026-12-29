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
MIN_OTHER_TICKERS = 10
RETURN_TOLERANCE_PCT = 0.01
COST_PCT = 0.10
ALPHA = 0.05
T_BAR = 1.645
BANDS = ((0.0, 0.5, "below 0.50"), (0.5, 0.55, "0.50-0.55"), (0.55, 0.8500001, "0.55-0.85"), (0.8500001, 1.01, "above 0.85"))

SIGNALS_SQL = """
    SELECT DISTINCT ON (o.signal_source_id)
           o.source_type, s.source_id, o.ticker, o.direction,
           o.entry_price_date, o.exit_price_date, o.raw_return, o.evaluation_version
      FROM signal_source_outcomes o
      JOIN signal_sources s ON s.id = o.signal_source_id
     WHERE o.evaluation_version IN ('sig-eval-5-split-basis', 'sig-eval-4-sessions')
       AND o.direction IN ('BUY', 'SELL') AND o.outcome <> 'INELIGIBLE'
       AND o.raw_return IS NOT NULL AND o.entry_price_date IS NOT NULL AND o.exit_price_date IS NOT NULL
       AND s.created_at < ((o.entry_price_date + TIME '16:00') AT TIME ZONE 'America/New_York')
     ORDER BY o.signal_source_id, o.evaluation_version DESC
"""


def oracle_queries() -> tuple[str, str]:
    """The official and the rescored rows. Built from repository constants; values are bound."""
    from evaluation.edge_report import GRADEABLE_DIRECTION_SQL
    from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS

    kept = """
       AND p.dedup_keep AND p.confidence IS NOT NULL AND p.id NOT LIKE 'astrogrid:%'
       AND p.created_at < ((p.expiry + TIME '16:00') AT TIME ZONE 'America/New_York')
       AND p.direction IN """ + GRADEABLE_DIRECTION_SQL
    official = """
    SELECT p.ticker, p.direction, p.expiry, CAST((p.created_at AT TIME ZONE 'UTC') AS DATE) AS cdate,
           p.confidence, p.verdict, p.actual_move_pct
      FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ p
     WHERE p.verdict IN ('hit', 'partial', 'miss')
       AND p.scored_at >= ((p.expiry + TIME '16:00') AT TIME ZONE 'America/New_York')
    """ + kept
    rescored = """
    SELECT p.ticker, p.direction, p.expiry, CAST((p.created_at AT TIME ZONE 'UTC') AS DATE) AS cdate,
           p.confidence, r.verdict, r.actual_move_pct
      FROM oracle_prediction_rescores r JOIN """ + VISIBLE_ORACLE_PREDICTIONS + """ p ON p.id = r.prediction_id
     WHERE r.verdict IN ('hit', 'partial', 'miss') AND r.scoring_version = :v AND r.official = FALSE
    """ + kept
    return official, rescored


def mean_of(values: Iterable[float]) -> float:
    """A mean that does not depend on the order of its values."""
    v = list(values)
    return math.fsum(v) / len(v)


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


def pair_returns(rows: Iterable[Sequence[Any]]) -> tuple[dict[tuple[str, date, date], float], dict[str, int]]:
    """One return per (ticker, entry, exit), whatever the row order, with the coverage counts.

    The newest evaluation version of a pair speaks for it. When that version itself holds returns
    more than RETURN_TOLERANCE_PCT apart, no return is trusted and the pair is left out.
    """
    seen: dict[tuple[str, date, date], dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for _, _, ticker, _, entry, exit_, ret, version in rows:
        if math.isfinite(float(ret)):
            seen[(ticker, entry, exit_)][str(version)].append(float(ret))
    out: dict[tuple[str, date, date], float] = {}
    mixed = conflicting = 0
    for key, versions in seen.items():
        mixed += len(versions) > 1
        newest = sorted(versions[max(versions)])
        if newest[-1] - newest[0] > RETURN_TOLERANCE_PCT:
            conflicting += 1
            continue
        out[key] = newest[len(newest) // 2]
    return out, {"pairs": len(seen), "pairs_with_two_versions": mixed, "pairs_conflicting_excluded": conflicting}


def daily_units(rows: Iterable[Sequence[Any]]) -> dict[str, dict[date, tuple[float, date]]]:
    """unit -> entry day -> (mean drift-free signed return %, last exit day)."""
    rows = list(rows)
    returns, _ = pair_returns(rows)
    group: dict[tuple[date, date], list[float]] = defaultdict(list)
    for (_, entry, exit_), ret in returns.items():
        group[(entry, exit_)].append(ret)
    peer = {k: mean_of(v) for k, v in group.items() if len(v) >= MIN_GROUP_TICKERS}
    per_stock: dict[tuple[str, date, str], list[float]] = defaultdict(list)
    exits: dict[tuple[str, date], date] = {}
    for src, feed, ticker, side, entry, exit_, *_ in rows:
        ret = returns.get((ticker, entry, exit_))
        if ret is None or (entry, exit_) not in peer:
            continue
        unit = unit_name(src, feed, ticker)
        sign = 1.0 if side == "BUY" else -1.0
        per_stock[(unit, entry, ticker)].append(sign * (ret - peer[(entry, exit_)]))
        exits[(unit, entry)] = max(exit_, exits.get((unit, entry), exit_))
    per_day: dict[str, dict[date, list[float]]] = defaultdict(lambda: defaultdict(list))
    for (unit, entry, _), vals in per_stock.items():
        per_day[unit][entry].append(mean_of(vals))
    return {u: {d: (mean_of(v), exits[(u, d)]) for d, v in days.items()} for u, days in per_day.items()}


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
    series = [mean_of(by_day[d]) for d in days]
    lag = overlap_lag([(d, exits[d]) for d in days])
    gross, t = nw_t(series, lag)
    net, t_net = nw_t([v - COST_PCT for v in series], lag)
    seen = [u for u in units if check.get(u)]
    if len(days) < 2:  # nothing measured, or no spread to measure it by: never a zero
        t = t_net = None
    if not days:
        gross = net = None
    verdict = "PASS" if t_net is not None and t_net > T_BAR else ("FAIL" if len(days) >= 20 else "TOO_FEW_DAYS")
    return {"units": len(units), "units_seen_in_check": len(seen), "units_without_a_signal": len(units) - len(seen),
            "check_days": len(days), "lag": lag,
            "gross_mean_pct": gross, "gross_t": t, "net_mean_pct": net, "net_t": t_net,
            "units_positive": sum(mean_of(v for v, _ in check[u].values()) > 0 for u in seen), "verdict": verdict}


def signals_part(rows: Sequence[Sequence[Any]]) -> dict[str, Any]:
    pick_rows = [r for r in rows if r[5] <= PICK_LAST_EXIT]
    check_rows = [r for r in rows if r[4] >= CHECK_FIRST_ENTRY]
    pick, check = daily_units(pick_rows), daily_units(check_rows)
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
                "bh_p": adjusted[u], "check_days": len(vals), "check_mean_pct": mean_of(vals) if vals else None}

    corr = rank_corr([stats[u][1] for u in both], [mean_of(v for v, _ in check[u].values()) for u in both])
    return {"rows": len(rows), "versions": _count(r[7] for r in rows),
            "check_rows": len(check_rows),
            "return_pairs": {"pick": pair_returns(pick_rows)[1], "check": pair_returns(check_rows)[1]},
            "last_entry": max((r[4] for r in rows), default=None),
            "eligible_units": len(names), "picked": group_check(picked, check), "best_tenth": group_check(tenth, check),
            "all_eligible": group_check(names, check),
            "rank_correlation": corr if math.isfinite(corr) else None,
            "rank_correlation_units": len(both), "top": [line(u) for u in best[:15]]}


def _count(items: Iterable[Any]) -> dict[str, int]:
    out: dict[str, int] = defaultdict(int)
    for i in items:
        out[str(i)] += 1
    return dict(out)


def market_sides(moves: Iterable[tuple[str, date, date, float | None]]) -> tuple[dict[tuple[date, date], dict[str, bool]], dict[str, int]]:
    """(created day, expiry) -> ticker -> did its price rise, read from the graded move itself.

    A verdict can't say this: a miss is what a flat stock gives a long and a short alike. Tickers with
    no recorded move, no change, or calls that disagree on the sign are left out and counted.
    """
    seen: dict[tuple[date, date, str], set[int | None]] = defaultdict(set)
    for ticker, expiry, created, move in moves:
        known = move is not None and math.isfinite(float(move))
        seen[(created, expiry, ticker)].add(int(np.sign(float(move))) if known else None)
    sides: dict[tuple[date, date], dict[str, bool]] = defaultdict(dict)
    counts = {"directional": 0, "no_change": 0, "contradictory": 0, "unknown": 0}
    for (created, expiry, ticker), signs in seen.items():
        known = signs - {None}
        if not known:
            counts["unknown"] += 1
        elif len(known) > 1:
            counts["contradictory"] += 1
        elif known == {0}:
            counts["no_change"] += 1
        else:
            counts["directional"] += 1
            sides[(created, expiry)][ticker] = known == {1}
    return sides, counts


def oracle_part(rows: Sequence[Sequence[Any]], long_sides: Iterable[str], leave_one_out: bool = False) -> dict[str, Any]:
    """Bands and rank correlation. ``leave_one_out`` drops the call's own ticker from its base rate."""
    longs = set(long_sides)
    calls = [(tk, side in longs, exp, cd, float(c), verdict != "miss") for tk, side, exp, cd, c, verdict, _ in rows]
    sides, coverage = market_sides((tk, exp, cd, move) for tk, _, exp, cd, _, _, move in rows)
    ups = {k: sum(v.values()) for k, v in sides.items()}
    cell: dict[tuple[str, date, str, date, bool], list[tuple[float, float]]] = defaultdict(list)
    ranked: dict[date, dict[tuple[str, date, bool], list[tuple[float, bool]]]] = defaultdict(lambda: defaultdict(list))
    unbased = 0
    for tk, is_long, exp, cd, conf, right in calls:
        band = next((b for lo, hi, b in BANDS if lo <= conf < hi), None)
        if band is None:
            continue
        ranked[cd][(tk, exp, is_long)].append((conf, right))
        peers = sides.get((cd, exp), {})
        up, n_peers = ups.get((cd, exp), 0), len(peers)
        if leave_one_out and tk in peers:
            up, n_peers = up - peers[tk], n_peers - 1
        if tk not in peers or n_peers < (MIN_OTHER_TICKERS if leave_one_out else 1):
            unbased += 1
            continue
        rate = up / n_peers
        cell[(band, cd, tk, exp, is_long)].append((float(right), rate if is_long else 1.0 - rate))
    out: dict[str, Any] = {"rows": len(calls), "created_days": len(ranked), "tickers_in_base_rate": coverage,
                           "rows_without_a_base_rate": unbased, "bands": {}}
    for _, _, band in BANDS:
        by_day: dict[date, list[tuple[float, float]]] = defaultdict(list)
        n = 0
        for (b, cd, *_), vals in cell.items():
            if b == band:
                by_day[cd].append((mean_of(v[0] for v in vals), mean_of(v[1] for v in vals)))
                n += 1
        if not n:
            continue
        flat = [v for vals in by_day.values() for v in vals]
        hit, chance = (mean_of(v[i] for v in flat) for i in (0, 1))
        skill = hit - chance
        d = len(by_day)
        se = math.sqrt(d / (d - 1) * math.fsum(math.fsum(r - c - skill for r, c in v) ** 2 for v in by_day.values())) / n if d > 1 else None
        out["bands"][band] = {"distinct_calls": n, "days": d, "direction_right": hit, "same_side_base_rate": chance,
                              "skill": skill, "skill_se": se}
    ics = []
    for cd in sorted(ranked):
        pts = [(mean_of(c for c, _ in v), mean_of(r for _, r in v)) for _, v in sorted(ranked[cd].items())]
        if len(pts) >= 10:
            ic = rank_corr([p[0] for p in pts], [p[1] for p in pts])
            if math.isfinite(ic):
                ics.append(ic)
    mean, t = nw_t(ics, 5)
    out["confidence_rank"] = {"days": len(ics), "mean_correlation": mean if ics else None,
                              "t": t if len(ics) > 1 else None, "identifies_winners": len(ics) > 1 and t > T_BAR}
    return out


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db-url", default=None)
    ap.add_argument("--timeout-s", type=int, default=600)
    ap.add_argument("--json-out", type=Path)
    args = ap.parse_args(argv)

    from sqlalchemy import text

    from evaluation.edge_report import LONG_DIRECTION_SQL
    from ingestion.altdata.quiverquant_identity import feed_source_id
    from oracle.calibration import RESCORE_SCORING_VERSION
    from scripts.edge_report import read_only_engine

    engine = read_only_engine(args.db_url, args.timeout_s)
    longs = [s.strip().strip("'") for s in LONG_DIRECTION_SQL.strip("() ").split(",")]
    official_sql, rescored_sql = oracle_queries()
    with engine.connect() as conn:
        signals = [(r[0], feed_source_id(r[1]), *r[2:]) for r in conn.execute(text(SIGNALS_SQL))]
        official = [tuple(r) for r in conn.execute(text(official_sql))]
        rescored = [tuple(r) for r in conn.execute(text(rescored_sql), {"v": RESCORE_SCORING_VERSION})]
        curve = conn.execute(text(
            "SELECT COUNT(*), COUNT(DISTINCT model_name), MIN(last_updated), MAX(last_updated),"
            " SUM(CASE WHEN n_predictions < 30 THEN 1 ELSE 0 END), SUM(n_predictions)"
            " FROM confidence_reliability_curves")).one()
        conn.rollback()
    result = {"signals": signals_part(signals), "oracle_official": oracle_part(official, longs),
              "oracle_rescored_hindsight": oracle_part(rescored, longs),
              "oracle_official_other_tickers_only": oracle_part(official, longs, leave_one_out=True),
              "calibration_table": dict(zip(("rows", "models", "oldest_update", "newest_update", "cells_under_30", "calls"), curve))}
    body = json.dumps(result, indent=1, default=str, allow_nan=False)
    if args.json_out:
        args.json_out.write_text(body, encoding="utf-8")
    print(body)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
