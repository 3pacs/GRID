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
    4. WATERFALL RISK SCORE: count of the four independent forced-flow
                  conditions currently tripped (0-4). The fifth check,
                  short gamma with a catalyst within 3 Sessions, combines
                  two of them: it is reported as the compound setup and is
                  not counted. A score >= 2 opens an alert episode in
                  alerts/waterfall_watch.py (see "When an e-mail is sent").
    5. POSTURE:   Recommended standing discipline for the day in
                  LEVER / CONDITION / INVALIDATION format.

The module is deliberately thin — it reads existing dealer_gamma output
and decorates it with the calendar + threshold logic. It does NOT recompute
GEX (that lives in physics/dealer_gamma.py).

Designed to be called by hermes_operator.run_intelligence_tasks once a day;
Hermes runs it at 06:00-06:40 UTC (01:00-02:40 New York time), and the
window's reference day is the New York date.

When an e-mail is sent (2026-12-17). Until then every run with a score of
2 or more sent one: every day from 2026-12-02 to 12-17, and three on a day
Hermes restarted three times in the run window. Now the briefing is compared
with the briefings already stored in ``forced_flow_briefings``:

* a score of 2 or more with no open episode sends an alert;
* inside an episode another alert goes out only when it got worse than the
  last one sent: more conditions tripped, the compound setup newly on, or
  the regime newly SHORT_GAMMA;
* the first usable briefing back under 2 sends one "cleared" e-mail and
  ends the episode;
* a briefing with an unknown regime, or built on an options chain that
  misses a completed Session, sends nothing and neither opens nor ends an
  episode: it is not evidence either way.

The state is read from the table, so a restart cannot resend. The briefing
is stored before anything is sent, with the e-mail marked "pending", in one
transaction that one run at a time may hold (:func:`reserve_briefing`): two
overlapping runs cannot both see "nothing sent yet". After the send the row
is marked with what the mail relay answered. A row left "pending" (the
process died, or the mark could not be written) or "uncertain" (the
connection broke while the message was going out) counts as sent and is not
sent again; nothing reconciles it with the relay afterwards. Only "not_sent"
(the relay refused, or mail is off: nothing went out) is tried again by the
next run. If the table cannot be read or written, nothing is sent.

Options chain. The briefing goes only to the owner (the e-mail to the
owner's alert mailbox; nothing else reads ``forced_flow_briefings``), so it
reads Schwab captures too (``store.options_provenance.owner_only_reads_schwab``,
owner decision 2026-12-17). Its numbers leave this module in those two places
only. Hermes stores what ``run_forced_flow_cycle`` returns in
``analytical_snapshots``, which ``/hermes-status`` and the snapshots routes
serve, so for a private-use briefing that return value and the log line carry
no regime, score, condition or reason (:func:`hermes_cycle_summary`). Without them it had one Yahoo chain a day, taken
seven minutes after the open, and an older one on days that capture missed.
The spot the profile is computed at is the close before the chain's capture
(``physics/dealer_gamma``), so with a closing chain it is one Session behind
the chain; the briefing carries its date.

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
WATERFALL_ALERT_THRESHOLD = 2       # >= N of the independent conditions tripped opens an alert episode
#: Short gamma AND a catalyst within 3 Sessions: a combination of two other checks, reported, never counted.
COMPOUND_CONDITION = "compound_regime_catalyst"
#: Completed Sessions the options chain may miss before the briefing stops alerting on it.
CHAIN_MAX_SESSIONS_BEHIND = 0
# pg_advisory_xact_lock key (signed 63-bit): one run at a time decides and reserves an alert.
ALERT_LOCK_KEY = int.from_bytes(hashlib.sha256(b"forced_flow_briefings.alert").digest()[:8], "big") & 0x7FFFFFFFFFFFFFFF
# What a row's alert record says of its e-mail. Everything but these two counts as sent.
DELIVERY_NONE = "none"              # no e-mail was due
DELIVERY_NOT_SENT = "not_sent"      # the relay refused it, or mail is off: nothing went out
DELIVERY_BY_OUTCOME = {"sent": "sent", "failed": DELIVERY_NOT_SENT}   # anything else: "uncertain"
#: Stored briefings read back to decide whether an e-mail is due (about two months of daily runs).
ALERT_HISTORY_ROWS = 60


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
    chain_completed_at: str | None = None   # when the options capture behind the profile completed (UTC)
    spot_obs_date: str | None = None        # the day of the close the profile was computed at
    schwab_private: bool = False            # read with Schwab captures admitted: owner's private use only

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
    chain: dict[str, Any] = field(default_factory=dict)      # the options chain's day, capture time and age
    alert: dict[str, Any] = field(default_factory=dict)      # what was e-mailed from this briefing, and why

    @property
    def compound_setup(self) -> bool:
        return any(t.name == COMPOUND_CONDITION and t.tripped for t in self.thresholds)

    def to_dict(self) -> dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "regime": asdict(self.regime),
            "upcoming_events": [e.to_dict() for e in self.upcoming_events],
            "early_closes": self.early_closes,
            "calendar": self.calendar,
            "chain": self.chain,
            "alert": self.alert,
            "thresholds": [t.to_dict() for t in self.thresholds],
            "waterfall_risk_score": self.waterfall_risk_score,
            "posture": self.posture,
        }


# ── Table Setup ──────────────────────────────────────────────────────────


def _create_tables(conn: Any) -> None:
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


def _ensure_tables(engine: Engine) -> None:
    """Create forced_flow_briefings table if it does not exist."""
    with engine.begin() as conn:
        _create_tables(conn)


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
        from store.options_provenance import owner_only_reads_schwab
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
    #
    # Schwab captures are admitted: this briefing reaches only the owner (see
    # the module docstring). Every number it stores is then private-use, and
    # the snapshot says so.
    include_schwab = owner_only_reads_schwab()
    try:
        dge = DealerGammaEngine(db_engine=engine, include_schwab=include_schwab)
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
        chain_completed_at=spy.get("chain_capture_completed_at"),
        spot_obs_date=spy.get("spot_obs_date"),
        schwab_private=include_schwab,
    )


def chain_sessions_behind(
    snapshot_date: str | date | None,
    now: datetime | None = None,
    *,
    sessions: Any | None = None,
) -> int | None:
    """Completed XNYS Sessions the options chain does not cover.

    Counts the Sessions after the chain's day that had closed by ``now``. 0 means the chain is from the
    latest completed Session (or from a Session still open). None when the chain's day is not a date or
    either day is outside the pinned calendar: the age is unknown, which is not the same as fresh.
    """
    cal = sessions if sessions is not None else xnys_calendar()
    now = now if now is not None else datetime.now(timezone.utc)
    try:
        snap = snapshot_date if isinstance(snapshot_date, date) else date.fromisoformat(str(snapshot_date)[:10])
    except ValueError:
        return None
    if not cal.covers(snap) or not cal.covers(now.astimezone(ET).date()):
        return None
    behind = 0
    for day in cal.days[bisect_right(cal.days, snap):]:
        if cal.for_date(day).closes > now:
            break
        behind += 1
    return behind


def scan_thresholds(
    regime: GammaRegimeSnapshot,
    events: list[CalendarEvent],
) -> list[ForcedFlowThreshold]:
    """Evaluate the four forced-flow conditions and the compound setup.

    Four conditions are independent readings and make the score. The fifth
    (``COMPOUND_CONDITION``) is true exactly when two of them are, with a
    tighter window, so counting it would count them twice. Nothing here has
    been measured against what the market did next: the score is a count of
    conditions, not a probability.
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
        name=COMPOUND_CONDITION,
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
    tripped = [t for t in thresholds if t.tripped and t.name != COMPOUND_CONDITION]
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

    if any(t.name == COMPOUND_CONDITION and t.tripped for t in thresholds):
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


# ── When an e-mail is due ────────────────────────────────────────────────


def risk_score(thresholds: list[ForcedFlowThreshold]) -> int:
    """Independent conditions tripped: every tripped check but the compound setup."""
    return sum(1 for t in thresholds if t.tripped and t.name != COMPOUND_CONDITION)


@dataclass(frozen=True)
class AlertState:
    """What one briefing said, reduced to what decides an e-mail."""

    day: date                       # New York date of the run
    regime: str
    tripped: frozenset[str]         # independent conditions tripped
    compound: bool
    usable: bool                    # regime known and the chain fresh: evidence about the market
    sent: str | None = None         # "alert" / "cleared" when that e-mail went out from this briefing
    unsent: str | None = None       # "alert" / "cleared" when it was due and the relay refused it
    hold: str | None = None         # why an unusable briefing is not evidence

    @property
    def score(self) -> int:
        return len(self.tripped)


@dataclass(frozen=True)
class AlertDecision:
    kind: str | None                # "alert" / "cleared" / None (no e-mail)
    reason: str


def alert_state(briefing: MorningBriefing) -> AlertState:
    """The state of a briefing just built."""
    tripped = frozenset(t.name for t in briefing.thresholds if t.tripped and t.name != COMPOUND_CONDITION)
    hold = None
    if briefing.regime.regime == "UNKNOWN":
        hold = "regime unknown: no usable options chain or spot"
    else:
        behind = briefing.chain.get("sessions_behind") if briefing.chain else None
        if behind is None:
            hold = f"options chain of {briefing.regime.snapshot_date}: age unknown"
        elif behind > CHAIN_MAX_SESSIONS_BEHIND:
            hold = (f"options chain of {briefing.regime.snapshot_date} misses {behind} completed "
                    f"Session{'s' if behind != 1 else ''}")
    try:
        day = datetime.fromisoformat(briefing.generated_at).astimezone(ET).date()
    except ValueError:
        day = datetime.now(ET).date()
    return AlertState(day=day, regime=briefing.regime.regime, tripped=tripped,
                      compound=briefing.compound_setup, usable=hold is None, hold=hold)


def _stored_alert_state(row: Any) -> AlertState:
    """The state of a stored briefing.

    Rows written before 2026-12-17 carry no ``alert`` record. Under the rule
    of that time every one with a stored score of 2 or more (the compound
    check counted) was e-mailed, and an UNKNOWN regime was the only unusable
    reading.
    """
    generated_at, regime, stored_score, tripped_names, alert = row
    names = frozenset(tripped_names or ())
    if isinstance(alert, str):
        alert = json.loads(alert)
    if isinstance(alert, dict):
        usable = alert.get("usable") is True
        if "delivery" in alert:
            # "pending", "uncertain", "sent" or anything unrecognised: not sent again.
            emailed = alert["delivery"] not in (DELIVERY_NONE, DELIVERY_NOT_SENT)
        else:
            emailed = alert.get("sent") is True
        sent = alert.get("decision") if emailed else None
        unsent = alert.get("decision") if alert.get("delivery") == DELIVERY_NOT_SENT else None
    else:
        usable = regime != "UNKNOWN"
        sent = "alert" if usable and (stored_score or 0) >= WATERFALL_ALERT_THRESHOLD else None
        unsent = None
    kinds = ("alert", "cleared")
    return AlertState(day=generated_at.astimezone(ET).date(), regime=regime,
                      tripped=names - {COMPOUND_CONDITION}, compound=COMPOUND_CONDITION in names,
                      usable=usable, sent=sent if sent in kinds else None,
                      unsent=unsent if unsent in kinds else None)


def _read_alert_history(conn: Any, limit: int = ALERT_HISTORY_ROWS) -> list[AlertState]:
    rows = conn.execute(
        text("""
            SELECT generated_at, regime, waterfall_risk_score, tripped_conditions,
                   full_briefing->'alert' AS alert
            FROM forced_flow_briefings
            ORDER BY generated_at DESC, id DESC
            LIMIT :limit
        """),
        {"limit": limit},
    ).fetchall()
    return [_stored_alert_state(row) for row in rows]


def load_alert_history(engine: Engine, limit: int = ALERT_HISTORY_ROWS) -> list[AlertState]:
    """The stored briefings' states, newest first. Read-only: an absent table is an empty history."""
    with engine.connect() as conn:
        if conn.execute(text("SELECT to_regclass('forced_flow_briefings')")).scalar() is None:
            return []
        return _read_alert_history(conn, limit)


def decide_alert(
    current: AlertState,
    history: list[AlertState],
    threshold: int = WATERFALL_ALERT_THRESHOLD,
) -> AlertDecision:
    """Whether this briefing is e-mailed, given the stored briefings before it (newest first).

    An episode is open when the newest evidence before this briefing is an
    alert that was sent: walking back over usable briefings, an alert sent
    comes before any briefing under the threshold or any "cleared" sent.
    Unusable briefings are skipped: they say nothing about the market. So is
    a briefing whose e-mail the relay refused: the owner was told nothing, so
    the episode is where the briefing before it left it, and the e-mail is due
    again (a refused "cleared" would otherwise end the episode unannounced).
    """
    if not current.usable:
        return AlertDecision(None, f"held: {current.hold or 'briefing not usable'}")

    last_alert: AlertState | None = None
    for prior in history:
        if not prior.usable or prior.unsent:
            continue
        if prior.sent == "alert":
            last_alert = prior
            break
        if prior.sent == "cleared" or prior.score < threshold:
            break

    if current.score < threshold:
        if last_alert is None:
            return AlertDecision(None, f"{current.score} conditions tripped, under the alert threshold of {threshold}")
        return AlertDecision("cleared", f"back under {threshold} conditions; the last alert was sent "
                                        f"{last_alert.day.isoformat()} with {last_alert.score}")

    if last_alert is None:
        return AlertDecision("alert", f"new: {current.score} conditions tripped")
    added = sorted(current.tripped - last_alert.tripped)
    if current.score > last_alert.score:
        return AlertDecision("alert", f"worse than the alert of {last_alert.day.isoformat()}: "
                                      f"{last_alert.score} -> {current.score} conditions (new: {', '.join(added)})")
    if current.compound and not last_alert.compound:
        return AlertDecision("alert", f"worse than the alert of {last_alert.day.isoformat()}: "
                                      "short gamma with a catalyst within 3 Sessions")
    if current.regime == "SHORT_GAMMA" and last_alert.regime != "SHORT_GAMMA":
        return AlertDecision("alert", f"worse than the alert of {last_alert.day.isoformat()}: "
                                      f"regime {last_alert.regime} -> SHORT_GAMMA")
    return AlertDecision(None, f"no worse than the alert sent {last_alert.day.isoformat()}")


# ── Public Entry Points ──────────────────────────────────────────────────


def build_morning_briefing(engine: Engine) -> MorningBriefing:
    """Orchestrate the full morning briefing."""
    regime = check_gamma_regime(engine)
    window = calendar_window()
    events = window.events
    thresholds = scan_thresholds(regime, events)
    score = risk_score(thresholds)
    posture = build_posture(regime, events, thresholds)
    now = datetime.now(timezone.utc)
    chain: dict[str, Any] = {}
    if regime.regime != "UNKNOWN":
        chain = {
            "snapshot_date": regime.snapshot_date,
            "capture_completed_at": regime.chain_completed_at,
            "sessions_behind": chain_sessions_behind(regime.snapshot_date, now),
            "max_sessions_behind": CHAIN_MAX_SESSIONS_BEHIND,
            "spot_obs_date": regime.spot_obs_date,
            "schwab_private": regime.schwab_private,
        }

    return MorningBriefing(
        generated_at=now.isoformat(),
        regime=regime,
        upcoming_events=events,
        thresholds=thresholds,
        waterfall_risk_score=score,
        posture=posture,
        early_closes=window.early_closes,
        calendar=window.provenance,
        chain=chain,
    )


def _insert_briefing(conn: Any, briefing: MorningBriefing) -> int:
    tripped_names = [t.name for t in briefing.thresholds if t.tripped]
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
            "full": json.dumps(briefing.to_dict()),
        },
    ).fetchone()
    return int(row[0]) if row else 0


def persist_briefing(engine: Engine, briefing: MorningBriefing) -> int:
    """Store the briefing in forced_flow_briefings and return its row id."""
    _ensure_tables(engine)
    with engine.begin() as conn:
        return _insert_briefing(conn, briefing)


def reserve_briefing(
    engine: Engine,
    briefing: MorningBriefing,
    state: AlertState,
    threshold: int = WATERFALL_ALERT_THRESHOLD,
) -> tuple[int, AlertDecision]:
    """Decide the e-mail and store the briefing before anything is sent.

    One transaction under an advisory lock, so one run at a time reads the
    stored briefings, decides, and writes its own row. A due e-mail is
    written as ``delivery: "pending"``: the row is its reservation, and the
    next reader counts it as sent whatever happens to this process
    afterwards. Raises when the history cannot be read or the row cannot be
    written; the caller then sends nothing.
    """
    with engine.begin() as conn:
        conn.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": ALERT_LOCK_KEY})
        _create_tables(conn)                 # under the lock: two first runs cannot race the CREATE
        decision = decide_alert(state, _read_alert_history(conn), threshold)
        briefing.alert = {
            "decision": decision.kind,
            "reason": decision.reason,
            "usable": state.usable,
            "history_read": True,
            "sent": False,
            "delivery": "pending" if decision.kind else DELIVERY_NONE,
        }
        row_id = _insert_briefing(conn, briefing)
        if row_id <= 0:
            raise RuntimeError("forced_flow_briefings returned no row id")
    return row_id, decision


def record_delivery(engine: Engine, row_id: int, outcome: str) -> str:
    """Mark a reserved row with what the mail relay answered; returns the stored value.

    ``outcome`` is ``alerts.email``'s: "sent", "failed" (nothing went out) or
    "uncertain". Anything unrecognised is stored as "uncertain".
    """
    delivery = DELIVERY_BY_OUTCOME.get(outcome, "uncertain")
    with engine.begin() as conn:
        updated = conn.execute(
            text("""
                UPDATE forced_flow_briefings
                SET full_briefing = jsonb_set(
                        jsonb_set(full_briefing, '{alert,delivery}', to_jsonb(CAST(:delivery AS TEXT))),
                        '{alert,sent}', to_jsonb(CAST(:sent AS BOOLEAN)))
                WHERE id = :id
            """),
            {"delivery": delivery, "sent": delivery == "sent", "id": row_id},
        ).rowcount
    if updated != 1:
        raise RuntimeError(f"forced_flow_briefings row {row_id}: {updated} rows marked")
    return delivery


def hermes_cycle_summary(result: dict[str, Any]) -> dict[str, Any]:
    """What of a cycle's result Hermes may keep.

    Hermes saves the value its tasks return in ``analytical_snapshots``
    (``scripts/hermes_fixers.save_cycle_snapshot``), and API routes serve
    that table. A briefing built with Schwab captures admitted is private
    use, so its regime, score, tripped conditions and e-mail reason stay in
    ``forced_flow_briefings`` and the owner's e-mail: the summary keeps the
    row id, the calendar count (no market data) and whether an e-mail went
    out. Fail closed: the full result passes only when the briefing is marked
    not private (``schwab_private`` is exactly ``False``).
    """
    if result.get("status") != "ok" or result.get("schwab_private") is False:
        return result
    return {
        "status": "ok",
        "briefing_id": result.get("briefing_id"),
        "upcoming_event_count": result.get("upcoming_event_count"),
        "email_sent": (result.get("alert") or {}).get("sent") is True,
        "private_use": "schwab",
        "detail": "forced_flow_briefings (owner only)",
    }


def run_forced_flow_cycle(engine: Engine) -> dict[str, Any]:
    """Hermes entry point: one cycle, reduced to what Hermes may store (:func:`hermes_cycle_summary`)."""
    return hermes_cycle_summary(forced_flow_cycle(engine))


def forced_flow_cycle(engine: Engine) -> dict[str, Any]:
    """Build the briefing, store it, and e-mail it when that is due.

    The e-mail decision reads the stored briefings (:func:`decide_alert`), and
    the briefing is stored before the send (:func:`reserve_briefing`), so a
    second run on the same day, an overlapping run, or a run after a restart
    does not resend. When the briefing cannot be stored nothing is sent.

    Returns the full result, private-use values included. It must not be
    stored or served as it is; Hermes calls :func:`run_forced_flow_cycle`.
    """
    try:
        briefing = build_morning_briefing(engine)
    except Exception as exc:
        log.warning("Forced flow briefing failed: {e}", e=str(exc))
        return {"status": "failed", "error": str(exc)}

    state = alert_state(briefing)
    if state.hold:
        # The hold names the chain's day and how many Sessions it misses: no market value.
        log.warning("Forced flow briefing not alerting: {h}", h=state.hold)

    try:
        row_id, decision = reserve_briefing(engine, briefing, state)
    except Exception as exc:
        # The exception's text can quote the row being written; its class cannot.
        log.warning("Forced flow briefing not stored, no e-mail: {e}", e=type(exc).__name__)
        return {"status": "failed", "error": f"briefing not stored, no e-mail ({type(exc).__name__})"}

    if decision.kind:
        outcome = "failed"                       # nothing went out unless the sender says otherwise
        try:
            from alerts.waterfall_watch import deliver_waterfall_alert
            outcome = deliver_waterfall_alert(briefing)
        except Exception as exc:
            outcome = "uncertain"
            log.warning("waterfall_watch delivery raised: {e}", e=type(exc).__name__)
        delivery = DELIVERY_BY_OUTCOME.get(outcome, "uncertain")
        briefing.alert["delivery"], briefing.alert["sent"] = delivery, delivery == "sent"
        if delivery == "uncertain":
            log.warning("Forced flow briefing {i}: e-mail outcome unknown; it is not sent again", i=row_id)
        try:
            record_delivery(engine, row_id, outcome)
        except Exception as exc:
            log.warning("Forced flow briefing {i}: delivery '{d}' not recorded, the row stays 'pending' "
                        "and is not sent again ({e})", i=row_id, d=delivery, e=type(exc).__name__)

    private = briefing.regime.schwab_private is not False
    if private:
        # The log is not the owner-only store: a private-use briefing's numbers stay in the table and the e-mail.
        log.info(
            "Forced flow briefing stored: id={i} events={e} email={k} (private use; see forced_flow_briefings)",
            i=row_id,
            e=len(briefing.upcoming_events),
            k=("sent" if briefing.alert["sent"] else "none"),
        )
    else:
        log.info(
            "Forced flow briefing: regime={r} score={s} events={e} email={k} ({why})",
            r=briefing.regime.regime,
            s=briefing.waterfall_risk_score,
            e=len(briefing.upcoming_events),
            k=(decision.kind if briefing.alert["sent"] else "none"),
            why=decision.reason,
        )

    return {
        "status": "ok",
        "briefing_id": row_id,
        "regime": briefing.regime.regime,
        "waterfall_risk_score": briefing.waterfall_risk_score,
        "tripped_conditions": [t.name for t in briefing.thresholds if t.tripped],
        "upcoming_event_count": len(briefing.upcoming_events),
        "alert": dict(briefing.alert),
        "schwab_private": private,
    }
