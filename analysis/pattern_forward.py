"""Forward test of the past-patterns check: do similar days say more than ordinary ones?

    python -m analysis.pattern_forward status                  # counts, never a score
    python -m analysis.pattern_forward verdict --out FILE      # once, after the last registered week

Rules and pass bar: ``docs/research/past-patterns-forward-1-protocol.md``; the
numbers they fix are in ``docs/research/past-patterns-forward-1.json``.

The forecasts are already saved. Every gateway decision of the weekly sweep
stores its pattern report in the insert-only ``gateway_decision_records``, with
the share of similar days (``base_rates``) and of ordinary days
(``ordinary_rates``) after which the ticker rose. This module picks the
registered weeks from those rows and, once all of them have ended, compares the
two shares with what happened. It reads the database and writes only ``--out``.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import mean, stdev
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

REGISTRATION = Path(__file__).resolve().parents[1] / "docs/research/past-patterns-forward-1.json"
_NEW_YORK = ZoneInfo("America/New_York")


class NotDue(RuntimeError):
    """The registration does not allow a verdict now."""


@dataclass(frozen=True)
class Forecast:
    """One ticker's two saved forecasts of a rise, made on ``day``."""

    ticker: str
    day: date
    record_id: int
    similar: float
    ordinary: float


def load_registration(path: Path = REGISTRATION) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _share(rates: Any, horizon: int, least: int) -> float | None:
    """The share of past days followed by a rise, or None without enough days."""
    rate = rates.get(str(horizon)) if isinstance(rates, Mapping) else None
    if not isinstance(rate, Mapping):
        return None
    share, days = rate.get("win_pct"), rate.get("n_analogs")
    if isinstance(share, bool) or not isinstance(share, (int, float)) or not 0.0 <= share <= 1.0:
        return None
    if isinstance(days, bool) or not isinstance(days, int) or days < least:
        return None
    return float(share)


def forecast_of(row: Mapping[str, Any], reg: Mapping[str, Any]) -> Forecast | None:
    """The forecast in one stored decision, or None when it is not part of the test."""
    report = row["report"]
    if not isinstance(report, Mapping):
        return None
    if (report.get("trial"), report.get("rule_sha256")) != (reg["trial"], reg["rule_sha256"]):
        return None
    day = date.fromisoformat(report["query_date"])
    # Saved on the day it was made: the database's own clock says so.
    if row["recorded_at"].astimezone(_NEW_YORK).date() != day or day < date.fromisoformat(reg["not_before"]):
        return None
    if (report.get("query_state") or {}).get("coverage") != 1.0:
        return None
    similar = _share(report.get("base_rates"), reg["horizon_days"], reg["min_similar_days"])
    ordinary = _share(report.get("ordinary_rates"), reg["horizon_days"], reg["min_ordinary_days"])
    if similar is None or ordinary is None:
        return None
    return Forecast(row["ticker"], day, row["id"], similar, ordinary)


def registered_weeks(rows: list[Mapping[str, Any]], reg: Mapping[str, Any]) -> list[list[Forecast]]:
    """The first registered weeks that have enough names, chosen from saved forecasts alone.

    A week is an ISO week and counts by its first day with enough names. A
    ticker counts once, with its first forecast that day.
    """
    by_day: dict[date, dict[str, Forecast]] = {}
    for row in sorted(rows, key=lambda r: r["id"]):
        forecast = forecast_of(row, reg)
        if forecast is not None:
            by_day.setdefault(forecast.day, {}).setdefault(forecast.ticker, forecast)
    weeks: dict[tuple[int, int], list[Forecast]] = {}
    for day in sorted(by_day):
        if len(by_day[day]) >= reg["min_names"]:
            weeks.setdefault(day.isocalendar()[:2], list(by_day[day].values()))
    return list(weeks.values())[: reg["weeks"]]


def due_on(weeks: list[list[Forecast]], reg: Mapping[str, Any]) -> date | None:
    """First day a verdict may be written, or None while weeks are missing."""
    if len(weeks) < reg["weeks"]:
        return None
    return weeks[-1][0].day + timedelta(days=reg["wait_days"])


def score(weeks: list[list[Forecast]], rose: Mapping[int, bool], reg: Mapping[str, Any]) -> dict[str, Any]:
    """Compare the two saved forecasts with what happened. ``rose`` is by record id.

    One number per week, the mean over its names of (ordinary error - similar
    error), squared errors; names of one week share the same similar days, so
    the week is the unit. Refuses when a week lacks outcomes, without a score.
    """
    gains: list[float] = []
    for week in weeks:
        scored = [f for f in week if f.record_id in rose]
        if len(scored) < reg["min_names"]:
            raise NotDue(f"week of {week[0].day}: {len(scored)} of {len(week)} outcomes are stored")
        gains.append(mean(
            (f.ordinary - rose[f.record_id]) ** 2 - (f.similar - rose[f.record_id]) ** 2 for f in scored))
    spread = stdev(gains)
    t = mean(gains) / (spread / math.sqrt(len(gains))) if spread > 0 else 0.0
    return {
        "trial": reg["trial"],
        "weeks": [{"day": w[0].day.isoformat(), "names": len(w),
                   "scored": sum(f.record_id in rose for f in w), "gain": g} for w, g in zip(weeks, gains)],
        "mean_gain": mean(gains),
        "t": t,
        "t_needed": reg["t_needed"],
        "passed": t >= reg["t_needed"],
    }


def read_rows(engine: Engine, reg: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The weekly sweep's stored decisions that carry this trial."""
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT id, ticker, recorded_at, record->'pattern'->'report' AS report "
            "FROM gateway_decision_records "
            "WHERE caller = :caller AND record->'pattern'->'report'->>'trial' = :trial ORDER BY id"
        ), {"caller": reg["caller"], "trial": reg["trial"]})
        return [dict(row._mapping) for row in rows]


def read_outcomes(engine: Engine, weeks: list[list[Forecast]], reg: Mapping[str, Any],
                  now: datetime) -> dict[int, bool]:
    """Whether each ticker rose past the threshold, by record id; an unread one is absent.

    From the last session before the forecast's day to the first close at or
    after the horizon, the same window the check measures on past days.
    """
    from ingestion.market_calendar import trading_days_between
    from intelligence.pattern_library import (
        DEFAULT_OUTCOME_THRESHOLD_PCT,
        PriceHistoryUnavailable,
        read_forward_returns,
    )

    horizon = reg["horizon_days"]
    by_ticker: dict[str, list[tuple[int, date]]] = {}
    for f in (f for week in weeks for f in week):
        base = trading_days_between(f.day - timedelta(days=10), f.day - timedelta(days=1))[-1]
        by_ticker.setdefault(f.ticker, []).append((f.record_id, base))
    out: dict[int, bool] = {}
    for ticker, wanted in by_ticker.items():
        try:
            windows = read_forward_returns(
                engine, ticker, [base for _, base in wanted], (horizon,), as_of_ts=now)
        except PriceHistoryUnavailable:
            continue
        for record_id, base in wanted:
            window = windows[base].get(horizon)
            if window is not None:
                out[record_id] = window.return_pct > DEFAULT_OUTCOME_THRESHOLD_PCT
    return out


def status(weeks: list[list[Forecast]], reg: Mapping[str, Any]) -> str:
    due = due_on(weeks, reg)
    return f"{reg['trial']}: {len(weeks)} of {reg['weeks']} weeks saved; " + (
        f"verdict from {due}" if due else "no verdict date yet")


def write_verdict(engine: Engine, out: Path, reg: Mapping[str, Any], now: datetime,
                  outcomes: Callable[..., dict[int, bool]] = read_outcomes) -> dict[str, Any]:
    """Score the registered weeks once and save the result to ``out``."""
    weeks = registered_weeks(read_rows(engine, reg), reg)
    due = due_on(weeks, reg)
    if due is None or now.astimezone(_NEW_YORK).date() < due:
        raise NotDue(status(weeks, reg))
    if out.exists():
        raise NotDue(f"{out} exists: the verdict is written once")
    result = {**score(weeks, outcomes(engine, weeks, reg, now), reg), "scored_at": now.isoformat()}
    with out.open("x", encoding="utf-8") as fh:
        json.dump(result, fh, indent=1)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    sub.add_parser("verdict").add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    from db import get_engine

    reg, engine = load_registration(), get_engine()
    if args.command == "status":
        print(status(registered_weeks(read_rows(engine, reg), reg), reg))
        return 0
    try:
        result = write_verdict(engine, args.out, reg, datetime.now(timezone.utc))
    except NotDue as exc:
        print(f"no verdict: {exc}")
        return 1
    print(json.dumps({k: v for k, v in result.items() if k != "weeks"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
