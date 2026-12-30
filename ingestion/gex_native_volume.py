"""SPY native one-minute volume for the GEX page, from Schwab ``/pricehistory``.

The GEX page withholds VWAP, relative volume and volume spikes because its
Yahoo one-minute series carries cumulative-sized "minutes" (15-25M shares in
one bar against a ~100k norm), and the median replacement it used is an
estimate, not trades. gex-watch's private reader
(``grid_native_volume.read_private_snapshot``, gex repo, hardened 2026-11-11
in 897741a) accepts an exact ``grid.native-volume.snapshot.v1`` file and
nothing else. This module produces that file's payload from Schwab's own
one-minute bars; the field set, fixed basis strings and clock rules below are
the reader's.

Payload (``grid.native-volume.v1``), regular session only, completed bars only:

* ``cumulative_shares``: sum of today's completed exchange regular-session bar volumes.
  A bar counts as completed once ``RECEIPT_GUARD_S`` seconds past its end at
  receipt (the reader requires ``latest_receipt_at >= end + 5``).
* ``bar_vwap_estimate``: sum(HLC3 x volume) / sum(volume) over those bars, never
  exact trade VWAP (``exact_trade_vwap`` False). Bars only: the price of the
  trades Schwab's bars carry. From 2026-11-19 the weights were the quote
  counter's rises instead; see "Bars only" below for why that is proposed to end.
* ``rvol``: ``cumulative_shares / baseline_median_shares`` exactly, where the
  baseline is the median cumulative through the same minute of the previous
  ``BASELINE_SESSIONS`` expected exchange sessions in the same response (from
  minute 211, those that ran that long: "Early close in the baseline").
  A missing session is never replaced by an older observed date.
* ``as_of`` = ``served_at`` = the envelope's ``generated_at``; the receipt and
  event ages are derived from those strings, as the reader checks them.

Scope gate, ours, kept out of the payload (whose field set is fixed). Schwab's
quote ``totalVolume`` is an independent day counter, and the bars do NOT sum to
it: they carry a stable ~81-88% of it (2026-11-10: 12 sessions, 6,156
regular-hours ToS RTD readings, median gap 12.6-19.2% per session; live
2026-11-11 regular hours: 16.6-17.0%). ``cross_source_reconciled`` is
therefore False, and the payload is ``ready`` only when the gap is inside
``SCOPE_GAP_MIN``..``SCOPE_GAP_MAX``: bars at or above the counter mean
phantom or duplicated minutes (Yahoo's failure), far below it missing minutes.
The gap is returned beside the payload for the operator log. Outside the
regular session, without a full baseline, with no completed bar, or with bars
older than the reader's 120 s limit, the status is not ``ready`` either.
Validation and coverage come first: the response must be SPY's with no
duplicate minute, and every regular minute 09:30..last completed must be present
today and in each of the exact prior ten sessions (else ``failed`` /
``coverage_failed``; the scope gate cannot see a single missing or doubled
minute). The pinned offline XNYS manifest defines sessions, holidays, DST and
early closes. Unknown calendar coverage fails closed. Signals never read this
(``signal_confirmation`` False).

Early close in the baseline (2026-12-29; the owner's decision of 2026-12-16 that
the panel must not go blank for this). A 13:00 close has no minutes after 210, so
from minute 211 it cannot be compared, and until this change the panel went
unavailable every afternoon for the ten sessions after one. From minute 211 on,
such a session is now left out and the next older session on the calendar takes
its place, until there are ten that ran long enough. The calendar decides this,
never the data: a session that should have bars and has none still refuses
(``missing_baseline_session``), and nothing is rescaled. The payload then says
``RVOL_BASIS_SKIPPED`` instead of ``RVOL_BASIS``, because the ten are no longer
the exact prior ten. Up to minute 210, and with no early close among the prior
ten, nothing changes. A reader that does not know that string refuses the
payload, which is what the page showed before.

Since the open (2026-11-19). The quote counter starts before the bars do:
Schwab's extended-hours bars begin at 07:00 ET, while the counter at 09:31
matched Polygon's whole tape from 04:00 (16-17 Nov, within 4 %), and on
2026-11-18 it held ~1.4 M shares more than that tape (cause not established).
Over the small total at the open those shares pushed the whole-day gap to 0.30
(17 Nov) and 0.57 (18 Nov: 28 minutes ``bars_missing_volume``). So the runner
samples the quote once on its last run before the bell, and the gate judges the
volume since that sample against the regular bars:
``(quote - pre_open_quote - regular bars) / (quote - pre_open_quote)`` in
``SCOPE_GAP_MIN_SINCE_OPEN``..``SCOPE_GAP_MAX``. The floor is 0: with no
pre-07:00 shares in it, the gap at the open is Schwab's opening-bar shortfall
(about 5-10 %), and bars above the counter (Yahoo's failure) still fail. Without
a usable pre-open sample (missed run, older than ``PRE_OPEN_MAX_AGE_S``, or a
counter that did not rise) the whole-day gate above applies, unchanged. The
whole-day figure stays ``relative_difference`` (the operator log's ``diff=``);
the since-open one is ``since_open_difference`` and ``gate_basis`` says which
judged.

Bars only (proposed 2026-12-16; the owner's decision the same day). On 12
sessions (2026-11-12..25, 12-14, 12-15) Polygon's regular-session minute
aggregates show 15-67 minutes a day whose own VWAP is outside that minute's
high-low range, 2 to 25 dollars from the market. Those minutes hold 11-43 % of
the day's shares; that is all shares in those minutes, not the isolated
off-market prints. Such prints count toward volume and cannot set a high or low
(Massive documents the rule with a 1.35 M-share SPY qualified contingent
trade). Polygon's regular-session shares were within 1 % of the quote counter
on 12-14 and 12-15, and 23 of the 25 minutes where the counter jumped past the
bars had the shares in Polygon's volume. That the trades Schwab's bars omit are
exactly the ineligible ones is not proved.
Weighting the bars by the counter's rise therefore put shares that traded away
from the market onto the minute's market price. Against a bars-only VWAP the
quote-weighted figure sat 0.08-0.21 off at its worst on lighter days and
0.42-0.78 off on heavy ones (11-19, 11-20, 12-14, 12-15); before 11-19 the two
agreed within 0.02. The 2026-11-13..17 measurement that led to the weighting
compared against Polygon HLC3 weighted by Polygon volume, which has the same
construction. An all-trades VWAP (Polygon ``vw`` weighted by volume) is no
yardstick either: it ended those days 0.07 to 2.66 from the bars-only figure.
So the estimate is proposed to be the bars' own again. This changes the price
basis only: it restores no bar, moves no call off its present source and
completes no validation of the share counts. The runner still keeps the quote samples:
the scope gate's pre-open base needs one, and the rest are evidence. Not
established: that Schwab's bars are exactly the trades eligible to set high
and low (an ordinary minute's bar is about 87 % of Polygon's volume; consistent,
not proof). That needs trades with their sale conditions.

Typical minute (2026-12-16; the owner: the panel must not shut off for this).
Since the shares outside the bars are trades the bars leave out on purpose, a
cumulative gap above ``SCOPE_GAP_MAX`` says how many such trades there were,
not that the bars are short. It took the afternoons of 2026-11-20 and
2026-12-15 off the page (the since-open gap reached 0.30) while every minute
was present. What a short feed looks like is different: the ordinary minute's
bar falls behind the counter. So above ``SCOPE_GAP_MAX`` the gate asks that
instead, over the latest ``MINUTE_GAP_WINDOW_BLOCKS`` blocks (a block is the
bars that became complete between two quote samples; its gap is
(counter's rise - block's bar volume) / counter's rise):

* the median block gap is inside ``SCOPE_GAP_MIN_SINCE_OPEN``..``SCOPE_GAP_MAX``
  (a few jumps do not move a median; bars short in most minutes do), and
* at most ``MINUTE_GAP_MAX_SHARE_ABOVE`` of the judged blocks are above
  ``MINUTE_GAP_BLOCK_MAX`` (a third of the minutes mostly absent is refused even
  when the other minutes reconcile).

The window is the latest blocks by position; a block that cannot be judged (no
earlier sample, or a counter that did not rise) stays in it and is not judged,
so a stale good hour cannot stand in for the latest one. With fewer than
``MINUTE_GAP_MIN_BLOCKS`` judged blocks the old answer stands
(``bars_missing_volume``). There is no second cumulative bound: the owner's
instruction is that the size of the excluded trades alone must not shut the
panel. At or below ``SCOPE_GAP_MAX`` nothing changes, and the floor (bars at or
above the counter) is untouched. The result is in ``info`` (``minute_gate``),
never in the payload.

Partial (review, 2026-12-16). A pass above ``SCOPE_GAP_MAX`` is not ``ready``.
The payload then has status ``PARTIAL_STATUS`` and reason ``PARTIAL_REASON``
with the same figures: bar shares, the bars-only estimate and bars-against-bars
relative volume. ``ready`` keeps its old meaning (the cumulative gap inside the
band), so nothing that trusts ``ready`` sees a wider set of minutes. A reader
takes the pair only if it names it; the gex reader before its own partial
change projects it as unavailable, which is what the page showed before. The
figures are a partial count for a labelled private display, never a
consolidated volume and never a signal input.

Measured before the numbers were set (so they are not blind): on the runner's
own minute log for 2026-12-14..16 the trailing-60 median never passed 0.18 and
at most 20 % of an hour's blocks were above 0.50 (32 % were above 0.30, which is
why the second rule does not use 0.30). Against Polygon's minute volume on nine
sessions (2026-11-17..25, 12-14, 12-15) the median never passed 0.16.

What this cannot do (review, 2026-12-16): the counter and the bars alone cannot
tell trades the bars leave out from volume a short feed lost in the same
minutes. A shortfall confined to under a third of an hour's minutes passes, and
``cumulative_shares`` and ``rvol`` would then read low. Only an independent
consolidated minute count settles that; none is wired in.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from datetime import date, datetime, timezone
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

from ingestion.market_calendar import LIVE_XNYS, MANIFEST_ROOT, MarketSession, SessionManifest

SCHEMA = "grid.native-volume.v1"
ENVELOPE_SCHEMA = "grid.native-volume.snapshot.v1"
SYMBOL = "SPY"
SOURCE = "schwab_pricehistory"
CALENDAR_PATH = MANIFEST_ROOT / LIVE_XNYS[0]     # the live Session manifest (ingestion.market_calendar)
CALENDAR_SHA256 = LIVE_XNYS[1]
CALENDAR_VERSION = (f"manifest:{CALENDAR_SHA256}:exchange_calendars:4.11.2:pandas:2.3.3:"
                    "numpy:2.5.4:tzdata:2026.6:XNYS:2026-01-01:2027-12-31")
# Must match gex-watch grid_native_volume (VWAP_BASIS, RVOL_BASIS, INTEGRITY_SCOPE,
# and this producer's entry in its accepted producer set).
PRODUCER = "GRID Schwab pricehistory snapshot"
VWAP_BASIS = "Volume-weighted HLC3 of native one-minute OHLCV; not trade VWAP"
# In use from 2026-11-19 until the proposed bars-only change is rolled out; the reader accepts both strings.
VWAP_BASIS_QUOTE_WEIGHTED = ("HLC3 of native one-minute bars weighted by Schwab quote totalVolume increments "
                             "(bar volume where no earlier sample); not trade VWAP")
RVOL_BASIS = "Cumulative shares / median same-elapsed shares of exact prior ten sessions"
RVOL_BASIS_SKIPPED = ("Cumulative shares / median same-elapsed shares of the latest ten prior sessions that ran this long "
                      "(early closes left out)")
INTEGRITY_SCOPE = "content integrity only; trust requires verified local producer and owner-only custody"
BASELINE_SESSIONS = 10
HISTORY_CALENDAR_DAYS = 21          # >= 10 prior sessions plus holidays and left-out early closes
SCOPE_GAP_MIN = 0.05                # (quote totalVolume - bars) / totalVolume, see the module docstring
SCOPE_GAP_MAX = 0.30
SCOPE_GAP_MIN_SINCE_OPEN = 0.0      # since the bell there are no pre-07:00 shares in the counter, see "Since the open"
MINUTE_GAP_WINDOW_BLOCKS = 60       # above SCOPE_GAP_MAX the per-block gap is judged at its median over this many latest blocks
# Above SCOPE_GAP_MAX with the minute test passed: the same figures under their own status and reason, never "ready".
# A reader that does not know this pair must refuse it (gex-watch grid_native_volume before the partial change does).
PARTIAL_STATUS = "partial"
PARTIAL_REASON = "cumulative_gap_above_scope_band"
MINUTE_GAP_BLOCK_MAX = 0.50         # a block above this is mostly absent from the bars
MINUTE_GAP_MAX_SHARE_ABOVE = 1 / 3  # at most this share of the judged blocks may be above MINUTE_GAP_BLOCK_MAX
MINUTE_GAP_MIN_BLOCKS = 20          # fewer judged blocks cannot excuse a gap (the first twenty minutes, or sparse samples)
PRE_OPEN_WINDOW_S = 90              # the runner's last run before the bell (timer at :08 -> 09:29:08) samples the quote
PRE_OPEN_MAX_AGE_S = 120            # a pre-open sample counts only if taken this close before the bell
BAR_SECONDS = 60
RECEIPT_GUARD_S = 5                 # reader: latest_receipt_at >= end_of_completed_window + 5
MAX_AGE_S = 120                     # reader: receipt and event ages within 120 s of as_of
ET = ZoneInfo("America/New_York")


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def _micro(ts: float) -> float:
    """Round to the microsecond, so ages computed here equal the reader's from the ISO strings."""
    return datetime.fromisoformat(_iso(ts)).timestamp()


def _bars(body: Mapping[str, Any]) -> list[tuple[float, float, float, float, int]]:
    """(start_ts, high, low, close, volume) for well-formed candles, oldest first."""
    out = []
    for c in (body or {}).get("candles") or []:
        if not isinstance(c, Mapping):
            continue
        try:
            t = float(c["datetime"]) / 1000.0
            h, lo, cl = float(c["high"]), float(c["low"]), float(c["close"])
            v = c["volume"]
        except (KeyError, TypeError, ValueError):
            continue
        if type(v) is not int or v < 0 or not all(math.isfinite(x) for x in (t, h, lo, cl)):
            continue
        out.append((t, h, lo, cl, v))
    out.sort()
    return out


def _calendar() -> SessionManifest:
    # Revalidate each invocation; a missing/corrupt/replaced file must not leave
    # a previously cached schedule usable. The digest is pinned in source.
    calendar = SessionManifest(((CALENDAR_PATH.name, CALENDAR_SHA256),), CALENDAR_PATH.parent)
    if calendar.parts[0].version != CALENDAR_VERSION:
        raise ValueError("calendar provenance mismatch")
    return calendar


def calendar_window(now: float) -> tuple[SessionManifest, MarketSession | None, tuple[MarketSession, ...]]:
    """Current open session + exact ten prior sessions, or closed/unknown.

    None current means known closed. Unknown coverage or insufficient preceding
    calendar history raises; neither may fall back to weekdays or observed bars.
    The runner calls this before making any provider request.
    """
    calendar = _calendar()
    current = calendar.for_date(_session(now))
    if current is None or not current.opens.timestamp() <= now < current.closes.timestamp():
        return calendar, None, ()
    return calendar, current, calendar.prior_sessions(current.key, BASELINE_SESSIONS)


def comparable_sessions(calendar: SessionManifest, current: MarketSession, minutes: int) -> tuple[MarketSession, ...]:
    """The latest ``BASELINE_SESSIONS`` sessions before ``current`` scheduled for at least ``minutes`` minutes, oldest first.

    Chosen by the calendar alone. Raises when it does not reach back far enough. Pure."""
    count = BASELINE_SESSIONS
    while True:
        prior = calendar.prior_sessions(current.key, count)
        fits = tuple(s for s in prior if (s.closes - s.opens).total_seconds() >= minutes * BAR_SECONDS)
        if len(fits) >= BASELINE_SESSIONS:
            return fits[-BASELINE_SESSIONS:]
        count += BASELINE_SESSIONS - len(fits)


def pre_open_session(now: float) -> MarketSession | None:
    """Today's session when its bell is at most ``PRE_OPEN_WINDOW_S`` away (the runner's pre-open quote sample).

    Raises like ``calendar_window`` on an unverified calendar; the runner then makes no call."""
    session = _calendar().for_date(_session(now))
    if session is None or not 0 < session.opens.timestamp() - now <= PRE_OPEN_WINDOW_S:
        return None
    return session


def pre_open_quote(samples: list[tuple[float, int]], session: MarketSession) -> tuple[float, int] | None:
    """The scope gate's since-open base: the latest valid (receipt time, quote totalVolume) sample taken in
    [bell - ``PRE_OPEN_MAX_AGE_S``, bell), or None. Pure."""
    opens = session.opens.timestamp()
    pre = sorted(s for s in samples if type(s[1]) is int and s[1] > 0 and opens - PRE_OPEN_MAX_AGE_S <= s[0] < opens)
    return pre[-1] if pre else None


def block_gaps(bars: list[tuple[float, float, float, float, int]], samples: list[tuple[float, int]],
               session: MarketSession) -> list[float | None]:
    """Per block, oldest first: (counter's rise since the previous sample - the block's bar volume) / that rise,
    or None for a block that cannot be judged.

    ``bars``: today's completed regular bars. ``samples``: today's (receipt time, quote totalVolume) pairs, this run's
    included. A bar belongs to the first sample taken at least ``RECEIPT_GUARD_S`` after its end (the run in which it
    first counted as complete); the bars of one sample are a block. The base of the first block is the pre-open
    sample; in-session samples taken before the first bar can be complete are not used (the 09:30 run's counter
    already holds the opening cross, which belongs to the 09:30 bar). A block with no earlier sample, or whose
    counter did not rise, is None. Bars no sample has reached join no block. An ordinary block sits near the scope gap, a block holding trades the bars leave out is near
    1, and a block whose bars exceed the rise is negative. Pure."""
    opens = session.opens.timestamp()
    valid = sorted(s for s in samples if type(s[1]) is int and s[1] > 0)
    pre = pre_open_quote(valid, session)
    used = ([pre] if pre else []) + [s for s in valid if s[0] >= opens + BAR_SECONDS + RECEIPT_GUARD_S]
    blocks: list[list] = []                     # [sample index or None, the block's bar volume]
    j = 0
    for b in bars:
        done = b[0] + BAR_SECONDS + RECEIPT_GUARD_S
        while j < len(used) and used[j][0] < done:
            j += 1
        key = j if j < len(used) else None
        if not blocks or blocks[-1][0] != key:
            blocks.append([key, 0])
        blocks[-1][1] += b[4]
    out: list[float | None] = []
    for key, vol in blocks:
        if key is None:
            continue
        rise = used[key][1] - used[key - 1][1] if key >= 1 else 0
        out.append((rise - vol) / rise if rise > 0 else None)
    return out


def minute_gate(gaps: list[float | None]) -> dict[str, Any]:
    """Whether the ordinary minute still reconciles when the cumulative gap is above ``SCOPE_GAP_MAX`` (module
    docstring, "Typical minute"). ``gaps``: ``block_gaps``. The window is the latest ``MINUTE_GAP_WINDOW_BLOCKS``
    entries by position; the None ones are not judged. Passes when at least ``MINUTE_GAP_MIN_BLOCKS`` were judged,
    their median is inside ``SCOPE_GAP_MIN_SINCE_OPEN``..``SCOPE_GAP_MAX``, and at most
    ``MINUTE_GAP_MAX_SHARE_ABOVE`` of them are above ``MINUTE_GAP_BLOCK_MAX``. Pure."""
    judged = [g for g in gaps[-MINUTE_GAP_WINDOW_BLOCKS:] if g is not None]
    mid = float(median(judged)) if judged else None
    above = sum(1 for g in judged if g > MINUTE_GAP_BLOCK_MAX)
    passed = (len(judged) >= MINUTE_GAP_MIN_BLOCKS and SCOPE_GAP_MIN_SINCE_OPEN <= mid <= SCOPE_GAP_MAX
              and above <= MINUTE_GAP_MAX_SHARE_ABOVE * len(judged))
    return {"passed": passed, "block_gap_median": None if mid is None else round(mid, 6), "blocks_judged": len(judged),
            "blocks_above_block_max": above, "window_blocks": MINUTE_GAP_WINDOW_BLOCKS,
            "min_blocks": MINUTE_GAP_MIN_BLOCKS}


def _session(ts: float) -> date:
    return datetime.fromtimestamp(ts, ET).date()


def _minute_of_session(ts: float, session: MarketSession) -> int:
    return int((ts - session.opens.timestamp()) // BAR_SECONDS)


def _payload(now: float, status: str, reason: str | None, **fields: Any) -> dict[str, Any]:
    """The reader's exact field set; unknown values are None outside ``ready``."""
    base = {k: None for k in (
        "end_of_completed_window", "latest_receipt_at", "receipt_age_seconds", "event_age_seconds",
        "completed_minutes", "cumulative_shares", "bar_vwap_estimate", "rvol", "baseline_median_shares")}
    stamp = _iso(now)
    base.update(
        schema=SCHEMA, symbol=SYMBOL, source=SOURCE, price_basis="provider_unspecified",
        as_of=stamp, served_at=stamp, session=_session(now).isoformat(), calendar_version=CALENDAR_VERSION,
        status=status, reason=reason, baseline_sessions=[], baseline_errors={}, source_revisions=[],
        exact_trade_vwap=False, signal_confirmation=False, cross_source_reconciled=False, live=False,
        historical_request=False, vwap_basis=VWAP_BASIS, rvol_basis=RVOL_BASIS)
    base.update(fields)
    return base


def compute(history: Mapping[str, Any], quote_total_volume: int | None, *, now: float,
            receipt_at: float, quote_samples: list[tuple[float, int]] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Schwab body + quote + verified local calendar -> (payload, info).

    ``quote_samples``: today's earlier (receipt time, quote totalVolume) pairs kept by the runner; only the
    pre-open one is used (the scope gate's since-open base). ``info`` carries the scope-gap reconciliation and
    the bars consulted (for the envelope's provenance); none of it is part of the payload.
    """
    now, receipt_at = _micro(now), _micro(receipt_at)
    bars = _bars(history)
    info: dict[str, Any] = {"bars": bars, "reconciliation": None}
    today = _session(now)
    try:
        calendar, current, expected = calendar_window(now)
    except (OSError, ValueError):
        return _payload(now, "unavailable", "calendar_unavailable"), info
    if current is None:
        return _payload(now, "closed", "outside_regular_session"), info
    # Validation: the response is SPY's, and no minute appears twice (a duplicate
    # would be counted twice; the scope gate cannot see one extra minute).
    if str((history or {}).get("symbol") or "").strip().upper() != SYMBOL:
        return _payload(now, "failed", "wrong_symbol"), info
    if len({b[0] for b in bars}) != len(bars):
        return _payload(now, "failed", "duplicate_minute"), info
    completed = [b for b in bars if b[0] + BAR_SECONDS + RECEIPT_GUARD_S <= receipt_at]
    today_all = [b for b in completed if _session(b[0]) == today]
    today_reg = [b for b in today_all
                 if current.opens.timestamp() <= b[0] < current.closes.timestamp()]
    if not today_reg:
        return _payload(now, "unavailable", "no_completed_regular_bar"), info
    end = today_reg[-1][0] + BAR_SECONDS
    through = _minute_of_session(today_reg[-1][0], current)
    # Coverage: every regular minute 09:30..last completed is present today, and
    # in each of the ten baseline sessions. A missing minute undercounts (or
    # skews the baseline) without moving the scope gap out of its band.
    if [b[0] for b in today_reg] != [current.opens.timestamp() + BAR_SECONDS * m for m in range(through + 1)]:
        return _payload(now, "coverage_failed", "missing_current_minute"), info
    cum = sum(b[4] for b in today_reg)
    if cum <= 0:
        return _payload(now, "unavailable", "zero_volume"), info
    vwap = sum((b[1] + b[2] + b[3]) / 3.0 * b[4] for b in today_reg) / cum       # bars only, see "Bars only"
    if not math.isfinite(vwap):                 # each bar is finite, their weighted sum need not be: nothing is ready
        return _payload(now, "unavailable", "zero_volume"), info
    pre_open = pre_open_quote(list(quote_samples or []), current)

    # Calendar-selected sessions, never the newest ten nonempty data dates.
    # An early close that did not run this long is left out and the next older
    # scheduled session is used ("Early close in the baseline"). No scaling.
    try:
        baseline = comparable_sessions(calendar, current, through + 1)
    except ValueError:
        short = {_session(s.opens.timestamp()).isoformat(): "early_close_insufficient_elapsed_minutes" for s in expected
                 if (s.closes - s.opens).total_seconds() < (through + 1) * BAR_SECONDS}
        return _payload(now, "unavailable", "incomparable_baseline_session", baseline_errors=short), info
    rvol_basis = RVOL_BASIS if baseline == tuple(expected) else RVOL_BASIS_SKIPPED
    expected = baseline
    sessions = [_session(s.opens.timestamp()) for s in expected]
    by_day = dict(zip(sessions, expected))
    minutes: dict[date, list[float]] = {}
    prior: dict[date, int] = {}
    for b in bars:
        d = _session(b[0])
        session = by_day.get(d)
        if session is None or not session.opens.timestamp() <= b[0] < session.closes.timestamp():
            continue
        minutes.setdefault(d, [])
        m = _minute_of_session(b[0], session)
        if m <= through:
            minutes[d].append(b[0])
            prior[d] = prior.get(d, 0) + b[4]
    missing = {d.isoformat(): "missing_baseline_session" for d in sessions if d not in minutes}
    if missing:
        return _payload(now, "coverage_failed", "missing_baseline_session", baseline_errors=missing), info
    gaps = {d.isoformat(): "missing_baseline_minute" for d, s in by_day.items()
            if minutes[d] != [s.opens.timestamp() + BAR_SECONDS * m for m in range(through + 1)]}
    if gaps:
        return _payload(now, "coverage_failed", "missing_baseline_minute", baseline_errors=gaps), info
    fields = {
        "end_of_completed_window": _iso(end), "latest_receipt_at": _iso(receipt_at),
        "receipt_age_seconds": now - receipt_at, "event_age_seconds": now - end,
        "completed_minutes": len(today_reg), "cumulative_shares": cum, "rvol_basis": rvol_basis,
        "bar_vwap_estimate": round(vwap, 4), "baseline_sessions": [s.isoformat() for s in sessions],
        "source_revisions": [f"{today.isoformat()}:{_minute_of_session(b[0], current)}" for b in today_reg],
    }
    base = float(median(prior[s] for s in sessions))
    if base <= 0:
        return _payload(now, "unavailable", "zero_baseline", **fields), info
    fields.update(baseline_median_shares=base, rvol=cum / base)
    if now - end > MAX_AGE_S or now - receipt_at > MAX_AGE_S:
        return _payload(now, "unavailable", "bars_older_than_reader_limit", **fields), info

    day_bars = sum(b[4] for b in today_all)
    recon = {"quote_total_volume": quote_total_volume, "bars_total_volume": day_bars,
             "scope_gap_band": [SCOPE_GAP_MIN, SCOPE_GAP_MAX], "relative_difference": None,
             "gate_basis": "whole_day", "pre_open_quote_total_volume": None, "since_open_difference": None,
             "minute_gate": None}
    info["reconciliation"] = recon
    if type(quote_total_volume) is not int or quote_total_volume <= 0:
        return _payload(now, "unreconciled", "quote_total_volume_unavailable", **fields), info
    gap = (quote_total_volume - day_bars) / quote_total_volume
    recon["relative_difference"] = round(gap, 6)
    low = SCOPE_GAP_MIN
    if pre_open is not None and quote_total_volume - pre_open[1] > 0:
        since = quote_total_volume - pre_open[1]
        gap = (since - cum) / since
        low = SCOPE_GAP_MIN_SINCE_OPEN
        recon.update(gate_basis="since_open", pre_open_quote_total_volume=pre_open[1],
                     since_open_difference=round(gap, 6), scope_gap_band=[low, SCOPE_GAP_MAX])
    if gap < low:
        return _payload(now, "unreconciled", "bars_at_or_above_quote_total", **fields), info
    if gap > SCOPE_GAP_MAX:
        # Many trades the bars leave out, or bars short in the ordinary minute? ("Typical minute")
        samples = list(quote_samples or []) + [(receipt_at, quote_total_volume)]
        recon["minute_gate"] = minute_gate(block_gaps(today_reg, samples, current))
        if not recon["minute_gate"]["passed"]:
            return _payload(now, "unreconciled", "bars_missing_volume", **fields), info
        # Never ``ready``: a count this far under the counter is partial, whatever the minutes say ("Partial").
        return _payload(now, PARTIAL_STATUS, PARTIAL_REASON, **fields), info
    return _payload(now, "ready", None, **fields), info


def provenance(bars: list[tuple[float, float, float, float, int]]) -> dict[str, Any]:
    """The bars this snapshot consulted: count and a canonical sha256."""
    canonical = json.dumps([[b[0], b[1], b[2], b[3], b[4]] for b in bars], separators=(",", ":"))
    return {"producer": PRODUCER, "retained_rows_consulted": len(bars),
            "retained_rows_sha256": hashlib.sha256(canonical.encode()).hexdigest(),
            "integrity_scope": INTEGRITY_SCOPE}


def envelope(payload: Mapping[str, Any], prov: Mapping[str, Any]) -> dict[str, Any]:
    """The file gex-watch reads; ``generated_at`` is the payload's ``as_of``."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return {"schema": ENVELOPE_SCHEMA, "generated_at": payload["as_of"], "payload": dict(payload),
            "payload_sha256": hashlib.sha256(canonical.encode()).hexdigest(), "provenance": dict(prov)}


def history_params(now: float) -> dict[str, Any]:
    """Query for Schwab /pricehistory: explicit range so 10 prior sessions fit."""
    end = int(now * 1000)
    start = int((now - HISTORY_CALENDAR_DAYS * 86400) * 1000)
    return {"frequencyType": "minute", "frequency": 1, "startDate": start, "endDate": end,
            "needExtendedHoursData": "true"}
