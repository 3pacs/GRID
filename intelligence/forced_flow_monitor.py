"""
GRID Intelligence — Forced Flow Monitor (Waterfall Early Warning System).

Implements the discipline documented in docs/playbooks/opex_waterfall.md.
Every morning Hermes runs this and emits a briefing answering five questions:

    1. REGIME:    Is the dealer long-gamma (rubber band) or short-gamma
                  (slingshot) at current spot? Where is the flip?
    2. CALENDAR:  What forced-flow dates land in the next 10 trading days?
                  (Quarterly OPEX, monthly OPEX, JHEQX roll, FOMC, autocall
                  observation dates.)
    3. THRESHOLDS: How close is spot to (a) the gamma flip, (b) the put
                  wall, (c) the call wall? Is realized vol > implied?
    4. WATERFALL RISK SCORE: count of independent forced-flow conditions
                  currently tripped (0-5). Score >= 2 fires a waterfall
                  warning into alerts/waterfall_watch.py.
    5. POSTURE:   Recommended standing discipline for the day in
                  LEVER / CONDITION / INVALIDATION format.

The module is deliberately thin — it reads existing dealer_gamma output
and decorates it with the calendar + threshold logic. It does NOT recompute
GEX (that lives in physics/dealer_gamma.py).

Designed to be called by hermes_operator.run_intelligence_tasks once a day;
Hermes runs it at 06:00-06:40 UTC (01:00-02:40 New York time), and the
window's reference day is the New York date.

Calendar sources (D0 gap G12):

* Sessions, holidays and early closes come from the pinned XNYS Session
  manifests (``ingestion.market_calendar.SessionManifest`` over
  ``analysis.factory_session_calendar.PRESCREEN_PINS + PINS``, the parts the
  market-state record stitches). "Trading days" are manifest Sessions, never
  weekday arithmetic. Outside the manifests' Coverage the answer is unknown
  and the calendar refuses (owner's decision 2026-12-02, "Keep refusing").
* FOMC statement days come from ``config/econ_release_dates.json`` (built by
  ``scripts/build_econ_release_dates.py`` from the Federal Reserve's own FOMC
  calendar pages: statement day = last day of a scheduled meeting). A window
  that reaches past the last listed statement day refuses rather than report
  "no FOMC". The runway test in ``tests/test_session_manifest.py`` fails 90
  days before either source runs out.
* The FOMC file lists the schedule as it happened (cancelled meetings
  dropped, unscheduled ones never listed), so a historical replay sees the
  realized schedule, not the one known on the day.
"""

from __future__ import annotations

import hashlib
import json
from bisect import bisect_left, bisect_right
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine


# ── Constants ────────────────────────────────────────────────────────────


GAMMA_FLIP_PROXIMITY_PCT = 1.5      # spot within X% of flip = threshold tripped
WALL_PROXIMITY_PCT = 2.0            # spot within X% of put/call wall
REALIZED_IMPLIED_PREMIUM_PCT = 20.0  # realized > implied by this much = short-gamma confirm
OPEX_WEEK_LOOKAHEAD_DAYS = 10       # how far out to scan the calendar, in XNYS Sessions
WATERFALL_ALERT_THRESHOLD = 2       # >= N tripped conditions triggers alert


ET = ZoneInfo("America/New_York")
REGULAR_CLOSE_ET = time(16, 0)

#: FOMC statement days, from the Fed's calendar pages (see the module docstring).
FOMC_SOURCE = Path(__file__).resolve().parents[1] / "config" / "econ_release_dates.json"


class CalendarCoverageError(ValueError):
    """The window reaches outside what a calendar source covers: the answer is unknown, never "none"."""


@dataclass(frozen=True)
class FomcSchedule:
    """Scheduled FOMC statement days and the date range the source answers for."""

    days: tuple[date, ...]
    covers_from: date
    covers_through: date            # the last listed statement day
    source: str
    sha256: str
    generated_at: str | None = None

    def between(self, start: date, end: date) -> list[date]:
        """Statement days in [start, end]; raises CalendarCoverageError past the source's coverage."""
        if start < self.covers_from or end > self.covers_through:
            raise CalendarCoverageError(
                f"FOMC schedule covers {self.covers_from}..{self.covers_through}, window is {start}..{end}; "
                "regenerate config/econ_release_dates.json (scripts/build_econ_release_dates.py)"
            )
        return [d for d in self.days if start <= d <= end]

    def provenance(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "sha256": self.sha256,
            "generated_at": self.generated_at,
            "covers_from": self.covers_from.isoformat(),
            "covers_through": self.covers_through.isoformat(),
        }


def load_fomc_schedule(path: Path = FOMC_SOURCE) -> FomcSchedule:
    """Read the FOMC statement days from the generated release-dates file. Raises when it lists none."""
    raw = path.read_bytes()
    doc = json.loads(raw)
    days = tuple(sorted(date.fromisoformat(x) for x in (doc.get("events") or {}).get("fomc") or []))
    if not days:
        raise CalendarCoverageError(f"{path.name} lists no FOMC statement days")
    start = doc.get("start")
    return FomcSchedule(
        days=days,
        covers_from=date.fromisoformat(start) if start else days[0],
        covers_through=days[-1],
        source="config/econ_release_dates.json",
        sha256=hashlib.sha256(raw).hexdigest(),
        generated_at=doc.get("generated_at"),
    )


@lru_cache(maxsize=1)
def xnys_calendar() -> Any:
    """The pinned XNYS Session manifest (PRESCREEN_PINS + PINS), loaded once; every part passes its pin."""
    from analysis.factory_session_calendar import PINS, PRESCREEN_PINS
    from ingestion.market_calendar import SessionManifest

    return SessionManifest(tuple(PRESCREEN_PINS) + tuple(PINS), overlap=True)


# ── Data Classes ─────────────────────────────────────────────────────────


@dataclass(frozen=True)
class GammaRegimeSnapshot:
    """Current dealer positioning regime and proximity levels."""

    regime: str                     # LONG_GAMMA / SHORT_GAMMA / UNKNOWN
    spot: float
    gamma_flip: float | None
    put_wall: float | None
    call_wall: float | None
    aggregate_gex: float
    snapshot_date: str

    def flip_distance_pct(self) -> float | None:
        if self.gamma_flip is None or self.spot <= 0:
            return None
        return abs(self.spot - self.gamma_flip) / self.spot * 100.0


@dataclass(frozen=True)
class CalendarEvent:
    """A known forced-flow date within the lookahead window."""

    event_date: date
    kind: str                       # QUARTERLY_OPEX / MONTHLY_OPEX / JHEQX_ROLL /
                                    # FOMC / AUTOCALL_OBS
    label: str
    trading_days_out: int           # XNYS Sessions after the reference day, up to and including this one
    close_et: str = "16:00"         # the Session's close in New York time; "13:00" on an early close

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_date": self.event_date.isoformat(),
            "kind": self.kind,
            "label": self.label,
            "trading_days_out": self.trading_days_out,
            "close_et": self.close_et,
        }


@dataclass(frozen=True)
class CalendarWindow:
    """The forced-flow calendar for the Sessions after ``ref_date`` through ``horizon``."""

    ref_date: date
    horizon: date
    events: list[CalendarEvent]
    early_closes: list[dict[str, str]]
    provenance: dict[str, Any]


@dataclass(frozen=True)
class ForcedFlowThreshold:
    """A single forced-flow threshold check."""

    name: str
    description: str
    current_value: float | None
    threshold_value: float
    tripped: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class MorningBriefing:
    """The full morning briefing artifact, persisted and optionally emailed."""

    generated_at: str
    regime: GammaRegimeSnapshot
    upcoming_events: list[CalendarEvent]
    thresholds: list[ForcedFlowThreshold]
    waterfall_risk_score: int
    posture: dict[str, str]         # LEVER / CONDITION / THESIS / INVALIDATION
    early_closes: list[dict[str, str]] = field(default_factory=list)
    calendar: dict[str, Any] = field(default_factory=dict)   # which calendars the window was counted on

    def to_dict(self) -> dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "regime": asdict(self.regime),
            "upcoming_events": [e.to_dict() for e in self.upcoming_events],
            "early_closes": self.early_closes,
            "calendar": self.calendar,
            "thresholds": [t.to_dict() for t in self.thresholds],
            "waterfall_risk_score": self.waterfall_risk_score,
            "posture": self.posture,
        }


# ── Table Setup ──────────────────────────────────────────────────────────


def _ensure_tables(engine: Engine) -> None:
    """Create forced_flow_briefings table if it does not exist."""
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS forced_flow_briefings (
                id SERIAL PRIMARY KEY,
                generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                regime TEXT NOT NULL,
                spot DOUBLE PRECISION,
                gamma_flip DOUBLE PRECISION,
                waterfall_risk_score INTEGER NOT NULL,
                tripped_conditions TEXT[],
                upcoming_events JSONB,
                posture JSONB,
                full_briefing JSONB NOT NULL
            )
        """))
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_forced_flow_briefings_generated_at
            ON forced_flow_briefings (generated_at DESC)
        """))


# ── Calendar Computation ─────────────────────────────────────────────────


def _third_friday(year: int, month: int) -> date:
    """Return the 3rd Friday of the given month (monthly OPEX convention)."""
    first = date(year, month, 1)
    # weekday(): Mon=0, Fri=4
    first_friday_offset = (4 - first.weekday()) % 7
    first_friday = first + timedelta(days=first_friday_offset)
    return first_friday + timedelta(days=14)


def _month_end(year: int, month: int) -> date:
    nxt = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    return nxt - timedelta(days=1)


def _months(start: date, end: date) -> list[tuple[int, int]]:
    out, y, m = [], start.year, start.month
    while (y, m) <= (end.year, end.month):
        out.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def _opex_session(days: tuple[date, ...], year: int, month: int) -> date | None:
    """The listed-options expiration Session: the third Friday, or the last Session before it when that
    Friday is not a Session (Good Friday 2025-04-18, Juneteenth 2026-06-19 and 2027-06-18). Same rule as
    ``analysis.module_factory.opex_days``."""
    third = _third_friday(year, month)
    i = bisect_right(days, third)
    if i and days[i - 1].year == year and days[i - 1].month == month:
        return days[i - 1]
    return None


def _last_session(days: tuple[date, ...], year: int, month: int) -> date | None:
    """The month's last Session (JHEQX / buffer-ETF quarterly roll day)."""
    i = bisect_right(days, _month_end(year, month))
    if i and days[i - 1].year == year and days[i - 1].month == month:
        return days[i - 1]
    return None


def _close_et(session: Any) -> time:
    return session.closes.astimezone(ET).time()


def calendar_window(
    ref_date: date | None = None,
    lookahead_days: int = OPEX_WEEK_LOOKAHEAD_DAYS,
    *,
    sessions: Any | None = None,
    fomc: FomcSchedule | None = None,
) -> CalendarWindow:
    """Forced-flow dates from ``ref_date`` through the ``lookahead_days``-th XNYS Session after it.

    Includes monthly and quarterly OPEX (third Friday, or the Session before it when that Friday is closed),
    autocall observation clusters (on quarterly OPEX), the JHEQX roll (last Session of Mar/Jun/Sep/Dec) and
    FOMC statement days, each with its Session count from ``ref_date`` and its close. Early closes in the
    window are listed separately: they shorten the day the close-of-day flows have to clear in.

    Raises CalendarCoverageError when the window (through the end of the horizon's month, so a month's OPEX
    and last Session are known) leaves the XNYS manifests' Coverage or the FOMC schedule's.
    """
    cal = sessions if sessions is not None else xnys_calendar()
    fomc = fomc if fomc is not None else load_fomc_schedule()
    if ref_date is None:
        ref_date = datetime.now(ET).date()
    if type(lookahead_days) is not int or lookahead_days < 1:
        raise ValueError("lookahead_days must be a positive whole number of Sessions")
    if not cal.covers(ref_date):
        raise CalendarCoverageError(
            f"{ref_date} is outside the pinned XNYS calendar ({cal.start}..{cal.end}); pin the next manifest"
        )

    days: tuple[date, ...] = cal.days
    first_after = bisect_right(days, ref_date)
    if first_after + lookahead_days > len(days):
        raise CalendarCoverageError(
            f"the {lookahead_days} Sessions after {ref_date} run past the pinned XNYS calendar (ends {cal.end})"
        )
    horizon = days[first_after + lookahead_days - 1]
    if not cal.covers(_month_end(horizon.year, horizon.month)):
        raise CalendarCoverageError(
            f"the pinned XNYS calendar ends {cal.end}, before the end of {horizon:%Y-%m}; pin the next manifest"
        )

    def session_event(day: date, kind: str, label: str) -> CalendarEvent:
        session = cal.for_date(day)
        if session is None:
            raise CalendarCoverageError(f"{kind} date {day} is not an XNYS Session")
        close = _close_et(session)
        if close != REGULAR_CLOSE_ET:
            label = f"{label}, early close {close:%H:%M} ET"
        return CalendarEvent(
            event_date=day,
            kind=kind,
            label=label,
            trading_days_out=bisect_right(days, day) - first_after,
            close_et=f"{close:%H:%M}",
        )

    events: list[CalendarEvent] = []
    for year, month in _months(ref_date, horizon):
        opex = _opex_session(days, year, month)
        if opex is not None and ref_date <= opex <= horizon:
            quarterly = month in (3, 6, 9, 12)
            name = "Quarterly OPEX" if quarterly else "Monthly OPEX"
            events.append(session_event(
                opex, "QUARTERLY_OPEX" if quarterly else "MONTHLY_OPEX", f"{name} ({opex:%b %Y})",
            ))
            if quarterly:
                events.append(session_event(
                    opex, "AUTOCALL_OBS", "Autocall quarterly observation cluster (SX5E/KOSPI/NKY)",
                ))
        if month in (3, 6, 9, 12):
            roll = _last_session(days, year, month)
            if roll is not None and ref_date <= roll <= horizon:
                events.append(session_event(roll, "JHEQX_ROLL", "JHEQX + buffer ETF quarterly collar roll"))

    for day in fomc.between(ref_date, horizon):
        events.append(session_event(day, "FOMC", "FOMC statement"))

    events.sort(key=lambda e: (e.event_date, e.kind))
    early = []
    for day in days[bisect_left(days, ref_date):first_after + lookahead_days]:   # Sessions in [ref, horizon]
        close = _close_et(cal.for_date(day))
        if close != REGULAR_CLOSE_ET:
            early.append({"date": day.isoformat(), "close_et": f"{close:%H:%M}"})
    return CalendarWindow(
        ref_date=ref_date,
        horizon=horizon,
        events=events,
        early_closes=early,
        provenance={
            "trading_days": "XNYS Sessions from the pinned manifests",
            "xnys": cal.version,
            "xnys_covers": [cal.start.isoformat(), cal.end.isoformat()],
            "fomc": fomc.provenance(),
            "ref_date": ref_date.isoformat(),
            "horizon": horizon.isoformat(),
            "lookahead_sessions": lookahead_days,
        },
    )


def upcoming_calendar_events(
    ref_date: date | None = None,
    lookahead_days: int = OPEX_WEEK_LOOKAHEAD_DAYS,
    *,
    sessions: Any | None = None,
    fomc: FomcSchedule | None = None,
) -> list[CalendarEvent]:
    """The window's forced-flow events, sorted by date (see :func:`calendar_window`)."""
    return calendar_window(ref_date, lookahead_days, sessions=sessions, fomc=fomc).events


# ── Regime + Threshold Checks ────────────────────────────────────────────


def check_gamma_regime(engine: Engine) -> GammaRegimeSnapshot:
    """Read current dealer positioning from physics/dealer_gamma."""
    try:
        from physics.dealer_gamma import DealerGammaEngine
    except Exception as exc:
        log.warning("dealer_gamma import failed: {e}", e=str(exc))
        return GammaRegimeSnapshot(
            regime="UNKNOWN", spot=0.0, gamma_flip=None,
            put_wall=None, call_wall=None, aggregate_gex=0.0,
            snapshot_date=datetime.now(timezone.utc).date().isoformat(),
        )

    # The latest *completed* SPY capture, not today's UTC date: Hermes runs
    # this at 06:00-06:40 UTC and the day's first capture completes ~14:40
    # UTC, so the date-default read found no chain on every run and every
    # briefing since 2026-09-25 was UNKNOWN (37 of 46 in 120 days); four of
    # the five waterfall conditions need the regime, so no alert could fire.
    # SPY is the only ticker with a verified spot receipt, and the market
    # proxy the briefing reports.
    try:
        dge = DealerGammaEngine(db_engine=engine)
        spy = dge.compute_latest_completed_gex_profile("SPY")
    except Exception as exc:
        log.warning("compute_latest_completed_gex_profile failed: {e}", e=str(exc))
        spy = {"error": str(exc)}

    if "error" in spy or not spy.get("spot") or not spy.get("regime"):
        return GammaRegimeSnapshot(
            regime="UNKNOWN", spot=0.0, gamma_flip=None,
            put_wall=None, call_wall=None, aggregate_gex=0.0,
            snapshot_date=datetime.now(timezone.utc).date().isoformat(),
        )

    return GammaRegimeSnapshot(
        regime=spy["regime"],
        spot=float(spy["spot"]),
        gamma_flip=spy.get("gamma_flip"),
        put_wall=spy.get("put_wall"),
        call_wall=spy.get("call_wall"),
        aggregate_gex=float(spy.get("gex_aggregate") or 0.0),
        snapshot_date=spy.get("chain_snap_date") or spy.get("snap_date")
        or datetime.now(timezone.utc).date().isoformat(),
    )


def scan_thresholds(
    regime: GammaRegimeSnapshot,
    events: list[CalendarEvent],
) -> list[ForcedFlowThreshold]:
    """Evaluate the five forced-flow threshold conditions.

    The conditions are chosen so that >= 2 simultaneously tripped indicates
    meaningful tail risk of a short-gamma cascade ("waterfall").
    """
    thresholds: list[ForcedFlowThreshold] = []

    # 1. Gamma flip proximity — spot near the transition between regimes
    flip_dist = regime.flip_distance_pct()
    thresholds.append(ForcedFlowThreshold(
        name="gamma_flip_proximity",
        description=(
            f"SPY spot within {GAMMA_FLIP_PROXIMITY_PCT}% of gamma flip "
            f"level (regime boundary)"
        ),
        current_value=flip_dist,
        threshold_value=GAMMA_FLIP_PROXIMITY_PCT,
        tripped=(flip_dist is not None and flip_dist <= GAMMA_FLIP_PROXIMITY_PCT),
    ))

    # 2. Short-gamma regime active (regardless of flip proximity)
    thresholds.append(ForcedFlowThreshold(
        name="short_gamma_regime",
        description="Dealers currently in short-gamma (slingshot) mode",
        current_value=regime.aggregate_gex,
        threshold_value=0.0,
        tripped=(regime.regime == "SHORT_GAMMA"),
    ))

    # 3. Put wall breach proximity — requires spot strictly below the wall.
    put_wall_dist = None
    if regime.put_wall and regime.spot > 0:
        put_wall_dist = abs(regime.spot - regime.put_wall) / regime.spot * 100.0
    thresholds.append(ForcedFlowThreshold(
        name="put_wall_proximity",
        description=(
            f"Spot strictly below SPY put wall AND absolute distance <= {WALL_PROXIMITY_PCT}% "
            f"of spot (spot={regime.spot!r}, put_wall={regime.put_wall!r}); "
            "proximity alone does not trip this check"
        ),
        current_value=put_wall_dist,
        threshold_value=WALL_PROXIMITY_PCT,
        tripped=(put_wall_dist is not None and put_wall_dist <= WALL_PROXIMITY_PCT
                 and regime.put_wall is not None and regime.spot < regime.put_wall),
    ))

    # 4. Quarterly catalyst in window (OPEX, JHEQX, FOMC, autocall obs)
    high_impact_kinds = {"QUARTERLY_OPEX", "JHEQX_ROLL", "FOMC", "AUTOCALL_OBS"}
    nearest_high = next(
        (e for e in events if e.kind in high_impact_kinds and e.trading_days_out <= 5),
        None,
    )
    thresholds.append(ForcedFlowThreshold(
        name="high_impact_catalyst_within_5d",
        description="Quarterly OPEX / JHEQX roll / FOMC / autocall obs within 5 trading days",
        current_value=float(nearest_high.trading_days_out) if nearest_high else None,
        threshold_value=5.0,
        tripped=nearest_high is not None,
    ))

    # 5. Short-gamma regime AND catalyst in window (compounded risk)
    compound_risk = (
        regime.regime == "SHORT_GAMMA"
        and nearest_high is not None
        and nearest_high.trading_days_out <= 3
    )
    thresholds.append(ForcedFlowThreshold(
        name="compound_regime_catalyst",
        description="Short-gamma regime AND high-impact catalyst within 3 trading days",
        current_value=1.0 if compound_risk else 0.0,
        threshold_value=1.0,
        tripped=compound_risk,
    ))

    return thresholds


def build_posture(
    regime: GammaRegimeSnapshot,
    events: list[CalendarEvent],
    thresholds: list[ForcedFlowThreshold],
) -> dict[str, str]:
    """Generate LEVER / CONDITION / THESIS / INVALIDATION per the GRID SOP."""
    tripped = [t for t in thresholds if t.tripped]
    nearest = events[0] if events else None

    if regime.regime == "SHORT_GAMMA":
        lever = (
            "Dealers short gamma at current spot — forced to sell weakness "
            "and buy strength. Slingshot regime."
        )
        thesis = "Trade the trend, not the fade. Moves accelerate; pinning trades are unsafe."
        condition = (
            f"{nearest.label} in {nearest.trading_days_out} trading days"
            if nearest else "No high-impact catalyst in lookahead window"
        )
        invalidation = (
            "Two consecutive SPY closes with recomputed modeled GEX positive "
            "at the reference spot; crossing the nearest gamma flip alone "
            "does not establish the direction of the regime change"
        )
    elif regime.regime == "LONG_GAMMA":
        lever = (
            "Dealers long gamma — suppressing realized vol. Rubber band regime; "
            "pinning forces dominate."
        )
        thesis = (
            "Pinning trades are in season but size for the slingshot. Own cheap "
            "tail hedges. Exit all pinning trades before high-impact catalysts."
        )
        condition = (
            f"{nearest.label} in {nearest.trading_days_out} trading days — "
            f"pinning force dissolves at close of that day"
            if nearest else "Quiet calendar; structural pinning dominant"
        )
        invalidation = (
            "Two consecutive SPY closes with recomputed modeled GEX negative "
            "at the reference spot, or a separately verified volatility "
            "invalidation; crossing the nearest flip alone is insufficient"
        )
    else:
        lever = "Regime unknown — dealer_gamma data unavailable or stale."
        thesis = "Reduce size until regime can be determined."
        condition = "N/A"
        invalidation = "N/A"

    if any(t.name == "compound_regime_catalyst" and t.tripped for t in thresholds):
        thesis = (
            "WATERFALL ALERT: compound short-gamma + catalyst setup. "
            "No new short vol. Carry tail hedges. " + thesis
        )

    return {
        "lever": lever,
        "condition": condition,
        "thesis": thesis,
        "invalidation": invalidation,
        "tripped_count": str(len(tripped)),
    }


# ── Public Entry Points ──────────────────────────────────────────────────


def build_morning_briefing(engine: Engine) -> MorningBriefing:
    """Orchestrate the full morning briefing."""
    regime = check_gamma_regime(engine)
    window = calendar_window()
    events = window.events
    thresholds = scan_thresholds(regime, events)
    score = sum(1 for t in thresholds if t.tripped)
    posture = build_posture(regime, events, thresholds)

    return MorningBriefing(
        generated_at=datetime.now(timezone.utc).isoformat(),
        regime=regime,
        upcoming_events=events,
        thresholds=thresholds,
        waterfall_risk_score=score,
        posture=posture,
        early_closes=window.early_closes,
        calendar=window.provenance,
    )


def persist_briefing(engine: Engine, briefing: MorningBriefing) -> int:
    """Store the briefing in forced_flow_briefings and return its row id."""
    _ensure_tables(engine)
    tripped_names = [t.name for t in briefing.thresholds if t.tripped]
    payload = briefing.to_dict()

    with engine.begin() as conn:
        row = conn.execute(
            text("""
                INSERT INTO forced_flow_briefings (
                    generated_at, regime, spot, gamma_flip,
                    waterfall_risk_score, tripped_conditions,
                    upcoming_events, posture, full_briefing
                ) VALUES (
                    :generated_at, :regime, :spot, :gamma_flip,
                    :risk, :tripped,
                    CAST(:events AS JSONB), CAST(:posture AS JSONB),
                    CAST(:full AS JSONB)
                )
                RETURNING id
            """),
            {
                "generated_at": briefing.generated_at,
                "regime": briefing.regime.regime,
                "spot": briefing.regime.spot or None,
                "gamma_flip": briefing.regime.gamma_flip,
                "risk": briefing.waterfall_risk_score,
                "tripped": tripped_names,
                "events": json.dumps([e.to_dict() for e in briefing.upcoming_events]),
                "posture": json.dumps(briefing.posture),
                "full": json.dumps(payload),
            },
        ).fetchone()
    return int(row[0]) if row else 0


def run_forced_flow_cycle(engine: Engine) -> dict[str, Any]:
    """Hermes entry point: build briefing, persist, and fire alert if needed.

    Returns a compact dict suitable for Hermes task_status logging.
    """
    try:
        briefing = build_morning_briefing(engine)
    except Exception as exc:
        log.warning("Forced flow briefing failed: {e}", e=str(exc))
        return {"status": "failed", "error": str(exc)}

    try:
        row_id = persist_briefing(engine, briefing)
    except Exception as exc:
        log.warning("persist_briefing failed: {e}", e=str(exc))
        row_id = 0

    # Fire waterfall alert if enough conditions tripped
    if briefing.waterfall_risk_score >= WATERFALL_ALERT_THRESHOLD:
        try:
            from alerts.waterfall_watch import send_waterfall_alert
            send_waterfall_alert(briefing)
        except Exception as exc:
            log.warning("waterfall_watch alert failed: {e}", e=str(exc))

    log.info(
        "Forced flow briefing: regime={r} score={s} events={e}",
        r=briefing.regime.regime,
        s=briefing.waterfall_risk_score,
        e=len(briefing.upcoming_events),
    )

    return {
        "status": "ok",
        "briefing_id": row_id,
        "regime": briefing.regime.regime,
        "waterfall_risk_score": briefing.waterfall_risk_score,
        "tripped_conditions": [t.name for t in briefing.thresholds if t.tripped],
        "upcoming_event_count": len(briefing.upcoming_events),
    }
