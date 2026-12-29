#!/usr/bin/env python3
"""What would switching the nightly confidence correction off do? Read-only.

    python scripts/correction_off_impact.py --json-out /tmp/correction-off.json

``intelligence.confidence_calibration.calibrate_confidence`` learns from confidences it already adjusted.
This compares leaving it on with switching it off, for the guard and both Brier scorecards. Rules, the
rebuild and the decision bars: docs/research/correction-off-impact-v1.md. Opens the database with
``default_transaction_read_only=on`` and prints aggregates only.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import numpy as np

from features import regime_conditional_brier as regime_card
from features.per_signal_brier import (
    MIN_CALIBRATED_SAMPLES,
    MIN_EFFECTIVE_WEIGHT_SUM,
    _canonical_horizon,
    compute_conviction_weight,
)
from intelligence.confidence_calibration import (
    MIN_PREDICTIONS_PER_BUCKET,
    MIN_PREDICTIONS_TOTAL,
    _bucket_for,
)
from oracle import hallucination_guard as guard
from oracle.calibration import compute_calibration
from scripts import bootstrap_per_signal_brier as flat_card
from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS

# GRID PR 1350 (merged at this instant) replaced strength/5 with the bounded formula.
FORMULA_CHANGE = datetime(2026, 11, 22, 10, 21, 48, tzinfo=timezone.utc)
SAME = 0.02
MIN_REBUILD_MATCH = 0.80
MAX_BRIER_COST = 0.01
MAX_ZEROED_RISE = 0.05
MIN_DAYS = 8
VERDICTS = ("hit", "partial", "miss")
CUTS = (0.5, 0.65, 0.7, 0.8)

COLUMNS = (
    "id", "ticker", "direction", "created_at", "expiry", "confidence", "verdict", "model_name", "signals",
    "signal_contributions", "scored_at", "signal_strength", "coherence", "expected_move_pct",
    "anti_signals", "model_weights",
)


def rows_sql() -> str:
    """Every kept public row of the last year. Private-use rows are never read."""
    return """
    SELECT p.id, p.ticker, p.direction, p.created_at, p.expiry, p.confidence, p.verdict, p.model_name,
           p.signals, NULL::text AS signal_contributions, p.scored_at, p.signal_strength, p.coherence,
           p.expected_move_pct, p.anti_signals, p.model_weights
      FROM """ + VISIBLE_ORACLE_PREDICTIONS + """ p
     WHERE p.dedup_keep AND p.confidence IS NOT NULL AND p.created_at >= NOW() - INTERVAL '365 days'
     ORDER BY p.created_at, p.id
    """


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def _items(value: Any) -> list[dict[str, Any]]:
    value = _json(value)
    if isinstance(value, dict):
        value = value.get("items")
    return [v for v in value or [] if isinstance(v, dict)]


def rebuild_raw(row: dict[str, Any]) -> float | None:
    """The value the engine passed to the curve, or None when the row can't give it.

    The journal multiplier is not stored and is taken as 1. A row with a convergence signal is refused,
    because its boost is not stored either.
    """
    weights = _json(row["model_weights"])
    weight = weights.get(row["model_name"]) if isinstance(weights, dict) else None
    if (weight is None or row["signal_strength"] is None or row["coherence"] is None
            or row["direction"] not in ("CALL", "PUT", "LONG", "SHORT")
            or str(row["id"]).startswith("astrogrid:")
            or any(s.get("family") == "convergence" for s in _items(row["signals"]))
            or row["model_name"] == "timeseries_enhanced"):  # built by the forecaster, from its interval
        return None
    strength, coherence, weight = float(row["signal_strength"]), float(row["coherence"]), float(weight)
    if not all(map(math.isfinite, (strength, coherence, weight))):
        return None
    if row["created_at"] < FORMULA_CHANGE:
        return max(0.05, min(1.0, strength * coherence * weight / 5.0))
    return max(0.5, min(0.95, (0.5 + 0.45 * math.tanh(strength / 3.0)) * coherence * weight))


class Curve:
    """The nightly table, rebuilt in memory from (model, stated confidence, strict hit)."""

    def __init__(self, seen: Iterable[tuple[str, float, bool]]) -> None:
        self.cells: dict[str, dict[float, list[int]]] = defaultdict(lambda: defaultdict(lambda: [0, 0]))
        for model, confidence, hit in seen:
            cell = self.cells[model][_bucket_for(confidence)[0]]
            cell[0] += 1
            cell[1] += int(hit)

    def __call__(self, model: str, raw: float) -> tuple[float, bool]:
        """(confidence, whether the curve changed it), by ``calibrate_confidence``'s rule."""
        cells = self.cells.get(model, {})
        cell = cells.get(_bucket_for(raw)[0])
        if sum(c[0] for c in cells.values()) < MIN_PREDICTIONS_TOTAL or not cell or cell[0] < MIN_PREDICTIONS_PER_BUCKET:
            return raw, False
        return cell[1] / cell[0], True


class _Rows:
    """Enough of an engine for ``compute_calibration`` to grade rows held in memory."""

    def __init__(self, rows: list[tuple[float, str]]) -> None:
        self.rows = rows

    def connect(self) -> _Rows:
        return self

    def __enter__(self) -> _Rows:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, *_: Any) -> _Rows:
        return self

    def fetchall(self) -> list[tuple[float, str]]:
        return self.rows


def as_prediction(row: dict[str, Any], confidence: float) -> SimpleNamespace:
    signals = [SimpleNamespace(family=s.get("family"), freshness_hours=s.get("freshness_hours"),
                               provenance=s.get("provenance") or {}) for s in _items(row["signals"])]
    anti = [SimpleNamespace(severity=float(a.get("severity") or 0.0)) for a in _items(row["anti_signals"])]
    return SimpleNamespace(
        signals=signals, anti_signals=anti, confidence=confidence, model_name=row["model_name"],
        signal_strength=float(row["signal_strength"] or 0.0), coherence=float(row["coherence"] or 0.0),
        expected_move_pct=float(row["expected_move_pct"] or 0.0),
    )


def guarded(row: dict[str, Any], stated: float, report: Any, stats: dict[str, dict[str, int]]) -> dict[str, Any]:
    """The live guard on one forecast stated at ``stated``."""
    stated = round(max(0.05, min(0.95, stated)), 4)
    checks = guard._run_checks(as_prediction(row, stated), report, stats)
    final = max(guard._CONFIDENCE_FLOOR, stated * math.prod(c.adjustment for c in checks))
    return {
        "stated": stated, "final": final, "action": guard._determine_action(checks, stated, final),
        "failed": [c.check_name for c in checks if not c.passed],
    }


def walk(rows: Sequence[dict[str, Any]], correct: bool) -> dict[str, dict[str, Any]]:
    """Each rebuildable row's guarded confidence, learning day by day from what had been graded by then.

    With ``correct`` the curve learns from this walk's own output, as the live job does.
    """
    graded = sorted((r for r in rows if r["verdict"] in VERDICTS and r["scored_at"]), key=lambda r: r["scored_at"])
    by_day: dict[date, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_day[r["created_at"].astimezone(timezone.utc).date()].append(r)
    out: dict[str, dict[str, Any]] = {}
    for day in sorted(by_day):
        known = [r for r in graded if r["scored_at"].astimezone(timezone.utc).date() < day and r["id"] in out]
        curve = Curve((r["model_name"], out[r["id"]]["final"], r["verdict"] == "hit") for r in known if r["model_name"])
        report = compute_calibration(_Rows([(out[r["id"]]["final"], r["verdict"]) for r in known]))
        stats: dict[str, dict[str, int]] = defaultdict(lambda: {"hits": 0, "misses": 0, "partials": 0})
        for r in known:
            stats[r["model_name"]][{"hit": "hits", "miss": "misses", "partial": "partials"}[r["verdict"]]] += 1
        for r in by_day[day]:
            if r["raw"] is None:
                out[r["id"]] = {"final": float(r["confidence"]), "corrected": False, "failed": [], "action": "kept"}
                continue
            stated, corrected = curve(r["model_name"], r["raw"]) if correct else (r["raw"], False)
            out[r["id"]] = {**guarded(r, stated, report, stats), "corrected": corrected}
    return out


def outcome(verdict: str) -> float:
    return {"hit": 1.0, "partial": 0.5, "miss": 0.0}[verdict]


def scorecards(rows: Sequence[dict[str, Any]], conf: Callable[[dict[str, Any]], float], lookup: dict[str, list[str]]) -> dict[str, dict[Any, dict[str, float]]]:
    """Both scorecards from these confidences, with the live attribution, horizons and floors."""
    sums: dict[str, dict[Any, list[float]]] = {"flat": defaultdict(lambda: [0, 0.0, 0.0]),
                                                 "regime": defaultdict(lambda: [0, 0.0, 0.0])}
    for r in rows:
        error = (max(0.0, min(1.0, conf(r))) - outcome(r["verdict"])) ** 2
        blob = _json(r["signals"])
        blob = blob if isinstance(blob, dict) else {}
        flat = flat_card.extract_signal_contributions(r, oracle_models_lookup=lookup)
        by_regime = regime_card._coerce_contributions(blob.get("signal_contributions")) or {"oracle_aggregate": 1.0}
        regime = regime_card._canonical_regime(blob.get("regime"))
        flat_h = _canonical_horizon(flat_card._coerce_horizon_days(r))
        regime_h = _canonical_horizon(regime_card._coerce_horizon_days(r["created_at"], r["expiry"]))
        for name, parts, key in (("flat", flat, (flat_h,)), ("regime", by_regime, (regime_h, regime))):
            for source, w in parts.items():
                if math.isfinite(float(w)) and float(w) > 0:
                    cell = sums[name][(source, *key)]
                    cell[0] += 1
                    cell[1] += float(w)
                    cell[2] += float(w) * error
    return {
        name: {k: {"n": n, "brier": e / w, "weight": compute_conviction_weight(e / w, n)}
               for k, (n, w, e) in cells.items() if n >= MIN_CALIBRATED_SAMPLES and w + 1e-12 >= MIN_EFFECTIVE_WEIGHT_SUM}
        for name, cells in sums.items()
    }


def card_summary(cells: dict[Any, dict[str, float]]) -> dict[str, Any]:
    weights = [c["weight"] for c in cells.values()]
    if not weights:
        return {"sources": 0, "zeroed_share": None}
    return {
        "sources": len(weights), "zeroed": sum(w == 0 for w in weights), "zeroed_share": sum(w == 0 for w in weights) / len(weights),
        "above_1": sum(w > 1 for w in weights), "mean_weight": float(np.mean(weights)),
        "median_brier": float(np.median([c["brier"] for c in cells.values()])),
    }


def day_clustered(rows: Sequence[dict[str, Any]], diff: Sequence[float]) -> dict[str, Any]:
    """Mean difference with an error clustered by created day."""
    days = [r["created_at"].astimezone(timezone.utc).date() for r in rows]
    n, groups = len(diff), len(set(days))
    if groups < MIN_DAYS:
        return {"n": n, "days": groups, "mean": float(np.mean(diff)) if n else None, "se": None, "upper95": None}
    mean = float(np.mean(diff))
    totals: dict[date, float] = defaultdict(float)
    for d, x in zip(days, diff):
        totals[d] += x - mean
    se = math.sqrt(sum(t * t for t in totals.values()) * groups / (groups - 1)) / n
    return {"n": n, "days": groups, "mean": mean, "se": se, "upper95": mean + 1.645 * se}


def spread(values: Sequence[float]) -> dict[str, Any]:
    if not values:
        return {"n": 0}
    v = np.asarray(values, dtype=float)
    return {"n": len(v), "mean": float(v.mean()), "quartiles": [float(q) for q in np.quantile(v, (0.25, 0.5, 0.75))],
            **{f"above_{c}": int((v > c).sum()) for c in CUTS}}


def reliability(rows: Sequence[dict[str, Any]], conf: Callable[[dict[str, Any]], float]) -> list[dict[str, Any]]:
    cells: dict[float, list[tuple[float, float]]] = defaultdict(list)
    for r in rows:
        cells[_bucket_for(conf(r))[0]].append((conf(r), float(r["verdict"] == "hit")))
    return [{"from": k, "n": len(v), "stated": float(np.mean([a for a, _ in v])), "strict_hit": float(np.mean([b for _, b in v]))}
            for k, v in sorted(cells.items())]


def fairly_graded(row: dict[str, Any]) -> bool:
    from zoneinfo import ZoneInfo

    close = datetime(row["expiry"].year, row["expiry"].month, row["expiry"].day, 16, tzinfo=ZoneInfo("America/New_York"))
    return bool(row["scored_at"] and row["created_at"] < close <= row["scored_at"])


def guard_table(verdicts: Sequence[dict[str, Any]]) -> dict[str, Any]:
    return {
        "actions": dict(Counter(v["action"] for v in verdicts)),
        "failed_checks": dict(Counter(name for v in verdicts for name in v["failed"])),
        "stated": spread([v["stated"] for v in verdicts]), "final": spread([v["final"] for v in verdicts]),
    }


def measure(rows: Sequence[dict[str, Any]], live_curve: Curve, report: Any, stats: dict[str, dict[str, int]],
            lookup: dict[str, list[str]]) -> dict[str, Any]:
    rows = [{**r, "raw": rebuild_raw(r)} for r in rows]
    on, off = walk(rows, True), walk(rows, False)
    result: dict[str, Any] = {"rows": len(rows)}

    match: dict[str, Any] = {}
    for era, keep in (("before_1350", lambda r: r["created_at"] < FORMULA_CHANGE), ("after_1350", lambda r: r["created_at"] >= FORMULA_CHANGE)):
        era_rows = [r for r in rows if keep(r)]
        built = [r for r in era_rows if r["raw"] is not None]
        cold = [r for r in built if not on[r["id"]]["corrected"]]

        def same(part: Sequence[dict[str, Any]]) -> float | None:
            return sum(abs(on[r["id"]]["final"] - float(r["confidence"])) <= SAME for r in part) / len(part) if part else None
        match[era] = {"rows": len(era_rows), "rebuilt": len(built), "uncorrected": len(cold),
                      "uncorrected_match": same(cold), "all_match": same(built)}
    result["rebuild"] = match

    # What the two settings would say about forecasts built by today's formula, with today's table.
    recent = [r for r in rows if r["created_at"] >= FORMULA_CHANGE]
    built = [r for r in recent if r["raw"] is not None]
    with_curve = [live_curve(r["model_name"], r["raw"]) for r in built]
    result["guard_today"] = {
        "rows": len(recent), "rebuilt": len(built), "days": len({r["created_at"].date() for r in built}),
        "corrected_by_table": sum(c for _, c in with_curve), "raw_at_floor": sum(r["raw"] <= 0.5 for r in built),
        "on": guard_table([guarded(r, c, report, stats) for r, (c, _) in zip(built, with_curve)]),
        "off": guard_table([guarded(r, r["raw"], report, stats) for r in built]),
    }

    graded = [r for r in rows if r["verdict"] in VERDICTS and r["direction"] in ("CALL", "PUT", "LONG", "SHORT")]
    arms: dict[str, Callable[[dict[str, Any]], float]] = {
        "recorded": lambda r: float(r["confidence"]), "on": lambda r: on[r["id"]]["final"], "off": lambda r: off[r["id"]]["final"],
    }
    brier: dict[str, Any] = {}
    for name, keep in (("all", lambda r: True), ("fairly_graded", fairly_graded),
                       ("fairly_graded_after_1350", lambda r: fairly_graded(r) and r["created_at"] >= FORMULA_CHANGE)):
        part = [r for r in graded if r["raw"] is not None and keep(r)]
        cell: dict[str, Any] = {"n": len(part)}
        if part:
            cell["verdicts"] = dict(Counter(r["verdict"] for r in part))
            for arm, conf in arms.items():
                cell[arm] = {"brier": float(np.mean([(conf(r) - outcome(r["verdict"])) ** 2 for r in part])),
                             "brier_strict": float(np.mean([(conf(r) - float(r["verdict"] == "hit")) ** 2 for r in part])),
                             "confidence": spread([conf(r) for r in part]), "reliability": reliability(part, conf)}
            for base in ("recorded", "on"):
                cell[f"off_minus_{base}"] = day_clustered(part, [
                    (off[r["id"]]["final"] - outcome(r["verdict"])) ** 2 - (arms[base](r) - outcome(r["verdict"])) ** 2 for r in part])
        brier[name] = cell
    result["brier"] = brier

    scored = [r for r in rows if r["verdict"] in VERDICTS]
    built_cards = {arm: scorecards(scored, conf, lookup) for arm, conf in arms.items()}
    cards: dict[str, Any] = {}
    for card in ("flat", "regime"):
        cards[card] = {arm: card_summary(built_cards[arm][card]) for arm in arms}
        before, after = built_cards["on"][card], built_cards["off"][card]
        shared = before.keys() & after.keys()
        cards[card]["off_against_on"] = {
            "newly_zeroed": sum(before[k]["weight"] > 0 and after[k]["weight"] == 0 for k in shared),
            "no_longer_zeroed": sum(before[k]["weight"] == 0 and after[k]["weight"] > 0 for k in shared),
        }
    result["scorecards"] = cards
    result["decision"] = decide(result)
    return result


def decide(result: dict[str, Any]) -> dict[str, Any]:
    """The bars of the protocol. A bar that can't be measured is not passed."""
    built = [m for m in result["rebuild"].values() if m["rebuilt"]]
    today, watch = result["guard_today"], ("confidence_calibration", "convergence_required")
    fired = {arm: sum(today[arm]["failed_checks"].get(w, 0) for w in watch) for arm in ("on", "off")}
    costs = [result["brier"]["fairly_graded"].get(f"off_minus_{b}", {}).get("upper95") for b in ("recorded", "on")]
    zeroed = [(c["on"]["zeroed_share"], c["off"]["zeroed_share"]) for c in result["scorecards"].values()]
    bars = {
        "rebuild_is_reliable": bool(built) and all((m["uncorrected_match"] or 0.0) >= MIN_REBUILD_MATCH for m in built),
        "guard_checks_fire_as_often": today["rebuilt"] > 0 and fired["off"] >= fired["on"],
        "brier_not_worse": all(c is not None and c < MAX_BRIER_COST for c in costs),
        "scorecards_not_zeroed": all(a is not None and b is not None and b - a <= MAX_ZEROED_RISE for a, b in zeroed),
    }
    return {"bars": bars, "fired_on": fired["on"], "fired_off": fired["off"], "supports_switching_off": all(bars.values())}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db-url", default=None)
    parser.add_argument("--timeout-s", type=int, default=600)
    parser.add_argument("--json-out", type=Path, required=True)
    args = parser.parse_args(argv)
    from sqlalchemy import text

    from scripts.edge_report import read_only_engine

    engine = read_only_engine(args.db_url, args.timeout_s)
    with engine.connect() as conn:
        rows = [dict(zip(COLUMNS, r)) for r in conn.execute(text(rows_sql())).fetchall()]
        curve = Curve(())
        for model, lower, n, hits in conn.execute(text(
                "SELECT model_name, bucket_lower, n_predictions, n_hits FROM confidence_reliability_curves")):
            curve.cells[model][float(lower)] = [int(n), int(hits)]
        stats = {name: {"hits": h or 0, "misses": m or 0, "partials": p or 0} for name, h, m, p in conn.execute(text(
            "SELECT name, hits, misses, partials FROM oracle_models"))}
    report = compute_calibration(engine)
    result = measure(rows, curve, report, stats, flat_card._load_oracle_models_lookup(engine))
    result["live_report"] = {"label": report.label, "ece": report.calibration_error, "n": report.total_predictions}
    result["run_at"] = datetime.now(timezone.utc).isoformat()
    payload = json.dumps(result, indent=1, sort_keys=True, default=str)
    args.json_out.write_text(payload + "\n")
    print(payload)
    return 0


if __name__ == "__main__":
    sys.exit(main())
