"""Forward test of the past-patterns check: do similar days say more than ordinary ones?

    python -m analysis.pattern_forward status                       # counts, never a score
    python -m analysis.pattern_forward verdict --owner-word LINK    # once, after the registered instant

Rules and pass bar: ``docs/research/past-patterns-forward-1-protocol.md``; the
numbers they fix are in ``docs/research/past-patterns-forward-1.json``.

The forecasts are already saved. The Sunday sweep stores one row in
``universe_ranking_history`` with the id of every decision it made, and each
decision keeps its pattern report in the insert-only
``gateway_decision_records``: the share of similar days (``base_rates``) and of
ordinary days (``ordinary_rates``) after which the ticker rose.

``verdict`` fixes the cohort from those rows and writes it, with its digest, to
an exclusive claim file before it reads any outcome. The claim is the one look:
while it exists nothing is scored again, also when the run was interrupted. The
database is read, never written.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from statistics import mean
from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine

REPO = Path(__file__).resolve().parents[1]
REGISTRATION = REPO / "docs/research/past-patterns-forward-1.json"


class Refused(RuntimeError):
    """A step the registration does not allow."""


@dataclass(frozen=True)
class Forecast:
    """One ticker's two saved forecasts of a rise."""

    ticker: str
    record_id: int
    record_sha256: str
    similar: float
    ordinary: float


@dataclass(frozen=True)
class Week:
    """One registered Sunday: its sweep and the forecasts that count."""

    day: date
    run_id: int | None = None
    names_in_run: int = 0
    forecasts: tuple[Forecast, ...] = ()
    left_out: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "day": self.day.isoformat(), "run_id": self.run_id, "names_in_run": self.names_in_run,
            "left_out": self.left_out,
            "forecasts": [[f.record_id, f.record_sha256] for f in self.forecasts],
        }


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data.replace(b"\r\n", b"\n")).hexdigest()


def load_registration(path: Path = REGISTRATION) -> dict[str, Any]:
    """The registration, refused when a file it pins is not the pinned one."""
    reg = json.loads(path.read_text(encoding="utf-8"))
    for name, want in reg["pinned"].items():
        if _sha256((REPO / name).read_bytes()) != want:
            raise Refused(f"{name} is not the registered file")
    return reg


def registered_days(reg: Mapping[str, Any]) -> list[date]:
    first = date.fromisoformat(reg["first_sunday"])
    return [first + timedelta(weeks=i) for i in range(reg["weeks"])]


# ── The cohort, from saved rows alone ─────────────────────────────────────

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


def sweep_opens(day: date, reg: Mapping[str, Any]) -> datetime:
    return datetime.combine(day, time(reg["sweep_from_utc_hour"]), timezone.utc)


def forecast_of(ticker: str, day: date, row: Mapping[str, Any] | None, stored_at: datetime,
                reg: Mapping[str, Any]) -> Forecast | str:
    """The forecast in one decision of ``day``'s sweep, or why it has none.

    ``stored_at`` is when the sweep's own row was stored. Both times are the
    database's clock.
    """
    if row is None:
        return "decision not stored"
    if row["ticker"] != ticker or row["caller"] != reg["caller"]:
        return "not the sweep's decision"
    if not sweep_opens(day, reg) <= row["recorded_at"] <= stored_at:
        return "not saved during the sweep"
    report = row["report"]
    if not isinstance(report, Mapping):
        return "no pattern report"
    if (report.get("trial"), report.get("rule_sha256")) != (reg["trial"], reg["rule_sha256"]):
        return "another version of the check"
    if report.get("query_date") != day.isoformat():
        return "made for another day"
    if (report.get("query_state") or {}).get("coverage") != 1.0:
        return "a market input was missing"
    similar = _share(report.get("base_rates"), reg["horizon_days"], reg["min_similar_days"])
    ordinary = _share(report.get("ordinary_rates"), reg["horizon_days"], reg["min_ordinary_days"])
    if similar is None or ordinary is None:
        return "too few past prices"
    return Forecast(ticker, row["id"], row["record_sha256"], similar, ordinary)


def week_of(day: date, run: Mapping[str, Any] | None, decisions: Mapping[int, Mapping[str, Any]],
            reg: Mapping[str, Any]) -> Week:
    """``day``'s week from its first stored sweep and the decisions that sweep names."""
    if run is None:
        return Week(day)
    ids = {str(t).strip().upper(): i for t, i in (run["decision_ids"] or {}).items()}
    found = [forecast_of(t, day, decisions.get(ids[t]), run["stored_at"], reg) for t in sorted(ids)]
    return Week(
        day, run["id"], len(ids), tuple(f for f in found if isinstance(f, Forecast)),
        dict(Counter(f for f in found if isinstance(f, str))),
    )


def read_cohort(engine: Engine, reg: Mapping[str, Any], until: datetime | None = None) -> list[Week]:
    """Every registered week, a missed one included, from one snapshot. Reads no price.

    A week's sweep is the scheduled job's own row (``trigger``), stored in the
    registered hours; a ranking stored by anything else never takes its place.
    """
    weeks: list[Week] = []
    with engine.connect() as conn:
        conn.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        for day in registered_days(reg):
            opens = sweep_opens(day, reg)
            if until is not None and opens > until:
                break
            run = conn.execute(text(
                "SELECT id, stored_at, decision_ids FROM ("
                "SELECT id, CAST(verdict_counts->>'stored_at' AS TIMESTAMPTZ) AS stored_at, "
                "verdict_counts->'decision_record_ids' AS decision_ids FROM universe_ranking_history "
                "WHERE horizon_days = :horizon AND verdict_counts->>'trigger' = :trigger) AS sweeps "
                "WHERE stored_at >= :opens AND stored_at < :closes ORDER BY id LIMIT 1"
            ), {"horizon": reg["sweep_horizon_days"], "trigger": reg["trigger"], "opens": opens,
                "closes": opens + timedelta(hours=reg["sweep_hours"])}).mappings().first()
            ids = [i for i in ((run or {}).get("decision_ids") or {}).values() if i is not None]
            rows = conn.execute(text(
                "SELECT id, ticker, caller, recorded_at, record_sha256, record->'pattern'->'report' AS report "
                "FROM gateway_decision_records WHERE id IN :ids"
            ).bindparams(bindparam("ids", expanding=True)), {"ids": ids}).mappings().all() if ids else []
            weeks.append(week_of(day, run, {r["id"]: r for r in rows}, reg))
    return weeks


def has_enough_names(week: Week, reg: Mapping[str, Any]) -> bool:
    return len(week.forecasts) >= reg["min_names"]


def cohort_digest(weeks: list[Week]) -> str:
    return _sha256(json.dumps([w.to_dict() for w in weeks], sort_keys=True).encode())


# ── The score ─────────────────────────────────────────────────────────────

def t_values(gains: Mapping[int, float], lag: int) -> tuple[float, float]:
    """Student's t of the mean, and Newey-West's with ``lag`` weeks of memory.

    ``gains`` is by calendar week (0 is the first registered Sunday), so two
    weeks around a lost one are two weeks apart. A lost week has no value: it
    is in neither the mean nor any product. Every term, at every lag, is
    divided by the counted weeks minus one, not by its own number of pairs;
    with the falling weights that keeps the variance from going negative.
    """
    n, centre = len(gains), mean(gains.values())
    off = {week: g - centre for week, g in gains.items()}
    plain = sum(o * o for o in off.values()) / (n - 1)
    robust = plain + 2 * sum(
        (1 - k / (lag + 1)) * sum(off[w] * off[w - k] for w in off if w - k in off) / (n - 1)
        for k in range(1, lag + 1)
    )
    return tuple(centre / math.sqrt(v / n) if v > 1e-18 else 0.0 for v in (plain, robust))


def score(weeks: list[Week], rose: Mapping[int, bool], reg: Mapping[str, Any]) -> dict[str, Any]:
    """Compare the two saved forecasts with what happened. ``rose`` is by record id.

    One number per week, the mean over its names of (ordinary error - similar
    error), squared errors: names of one week share the same similar days, so
    the week is the unit. A week counts with enough names and enough of their
    outcomes; the others are listed, never replaced.
    """
    table: list[dict[str, Any]] = []
    gains: dict[int, float] = {}
    for week in weeks:
        scored = [f for f in week.forecasts if f.record_id in rose]
        problem = (
            "no sweep" if week.run_id is None
            else "too few forecasts" if not has_enough_names(week, reg)
            else "too few outcomes" if len(scored) < max(
                reg["min_names"], reg["min_scored_share"] * len(week.forecasts))
            else None
        )
        entry = {"day": week.day.isoformat(), "names_in_run": week.names_in_run, "left_out": week.left_out,
                 "forecasts": len(week.forecasts), "without_outcome": len(week.forecasts) - len(scored),
                 "not_counted": problem}
        if problem is None:
            entry["gain"] = gains[(week.day - weeks[0].day).days // 7] = mean(
                (f.ordinary - rose[f.record_id]) ** 2 - (f.similar - rose[f.record_id]) ** 2 for f in scored)
        table.append(entry)
    result: dict[str, Any] = {"trial": reg["trial"], "weeks_counted": len(gains), "weeks": table}
    if len(gains) < reg["weeks"] - reg["max_lost_weeks"]:
        return {**result, "decision": "INSUFFICIENT"}
    plain, robust = t_values(gains, reg["hac_lag_weeks"])
    passed = min(plain, robust) >= reg["t_needed"]
    return {**result, "mean_gain": mean(gains.values()), "t": plain, "t_newey_west": robust,
            "t_needed": reg["t_needed"], "decision": "PASS" if passed else "NO_PASS"}


def base_session(day: date) -> date:
    """The last session before ``day``, where its outcome window starts."""
    from ingestion.market_calendar import trading_days_between

    return trading_days_between(day - timedelta(days=10), day - timedelta(days=1))[-1]


def read_outcomes(engine: Engine, weeks: list[Week], reg: Mapping[str, Any]) -> dict[int, bool]:
    """Whether each ticker rose past the threshold, by record id; an unread one is absent.

    From the last session before the forecast's day to the first close at or
    after the horizon, the window the check measures on past days, with the
    prices GRID held at the registered instant, however late this runs.
    """
    from intelligence.pattern_library import (
        DEFAULT_OUTCOME_THRESHOLD_PCT,
        PriceHistoryUnavailable,
        read_forward_returns,
    )

    horizon, known_at = reg["horizon_days"], datetime.fromisoformat(reg["verdict_at"])
    by_ticker: dict[str, list[tuple[int, date]]] = {}
    for week in weeks:
        base = base_session(week.day)
        for f in week.forecasts:
            by_ticker.setdefault(f.ticker, []).append((f.record_id, base))
    out: dict[int, bool] = {}
    for ticker, wanted in by_ticker.items():
        try:
            windows = read_forward_returns(
                engine, ticker, [base for _, base in wanted], (horizon,), as_of_ts=known_at)
        except PriceHistoryUnavailable:
            continue
        for record_id, base in wanted:
            window = windows[base].get(horizon)
            if window is not None:
                out[record_id] = window.return_pct > DEFAULT_OUTCOME_THRESHOLD_PCT
    return out


# ── The one look ──────────────────────────────────────────────────────────

def _write_once(path: Path, body: Mapping[str, Any]) -> None:
    """Create ``path`` durably, or refuse when it exists."""
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        raise Refused(f"{path} exists: the one look is spent") from None
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(body, fh, indent=1)
        fh.flush()
        os.fsync(fh.fileno())
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def write_verdict(
    engine: Engine | None, reg: Mapping[str, Any], now: datetime, owner_word: str,
    *,
    cohort: Callable[..., list[Week]] = read_cohort,
    outcomes: Callable[..., dict[int, bool]] = read_outcomes,
) -> dict[str, Any]:
    """Claim the look, then score the registered weeks once.

    The claim goes first. Without enough weeks the decision is INSUFFICIENT and
    no outcome is read.
    """
    if not owner_word.strip():
        raise Refused("the owner's word for this look is needed")
    if now < datetime.fromisoformat(reg["verdict_at"]):
        raise Refused(f"no verdict before {reg['verdict_at']}")
    from intelligence.pattern_library import rule_sha256

    if rule_sha256() != reg["rule_sha256"]:
        raise Refused("the check or its readers are not the registered ones: run the last commit that has them")
    log_dir = Path(reg["log_dir"])
    log_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    if (log_dir / "claim.json").exists():
        raise Refused(f"{log_dir / 'claim.json'} exists: the one look is spent")
    weeks = cohort(engine, reg)
    claim = {"trial": reg["trial"], "claimed_at": now.isoformat(), "owner_word": owner_word,
             "cohort_sha256": cohort_digest(weeks),
             "base_sessions": [base_session(w.day).isoformat() for w in weeks], "weeks": [w.to_dict() for w in weeks]}
    _write_once(log_dir / "claim.json", claim)
    possible = sum(has_enough_names(w, reg) for w in weeks)
    rose = outcomes(engine, weeks, reg) if possible >= reg["weeks"] - reg["max_lost_weeks"] else {}
    result = {**score(weeks, rose, reg), "cohort_sha256": claim["cohort_sha256"], "scored_at": now.isoformat()}
    _write_once(log_dir / "verdict.json", result)
    return result


def status(weeks: list[Week], reg: Mapping[str, Any]) -> str:
    lines = [f"{reg['trial']}: {len(weeks)} of {reg['weeks']} Sundays reached, "
             f"{sum(has_enough_names(w, reg) for w in weeks)} with enough forecasts; verdict from {reg['verdict_at']}"]
    lines += [f"  {w.day}: run {w.run_id}, {len(w.forecasts)} of {w.names_in_run} names, left out {w.left_out}"
              for w in weeks]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    sub.add_parser("verdict").add_argument("--owner-word", required=True, help="link to the owner's go for this look")
    args = parser.parse_args(argv)
    from db import get_engine

    now = datetime.now(timezone.utc)
    try:
        reg = load_registration()
        if args.command == "status":
            print(status(read_cohort(get_engine(), reg, until=now), reg))
            return 0
        result = write_verdict(get_engine(), reg, now, args.owner_word)
    except Refused as exc:
        print(f"refused: {exc}")
        return 1
    print(json.dumps({k: v for k, v in result.items() if k != "weeks"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
