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
* ``bar_vwap_estimate``: the bars' HLC3, weighted by Schwab's quote ``totalVolume``
  increments, never exact trade VWAP (``exact_trade_vwap`` False). The bars carry
  only ~81-88 % of the day's volume and miss it unevenly (about two-thirds of the
  last half hour, in lumps), so bar volume under-weights late minutes: measured
  2026-11-13..17, the bar-weighted figure sat up to $0.28 from Polygon's
  consolidated VWAP, all of it from weights and none from prices. Each run the
  runner keeps the quote's day counter; the bars that first became complete in a
  run form a block whose weight is the counter's rise since the previous run and
  whose price is the bars' own volume-weighted HLC3. On 2026-11-17 that matched
  Polygon within $0.004 at every checkpoint. A block with no earlier sample (the
  day's first, or after a gap with a falling or missing counter) is weighted by
  its bar volume instead (``WEIGHTING`` in the module).
* ``rvol``: ``cumulative_shares / baseline_median_shares`` exactly, where the
  baseline is the median cumulative through the same minute of the previous
  ``BASELINE_SESSIONS`` expected exchange sessions in the same response.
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
early closes. Unknown calendar coverage fails closed. An early-close baseline
that cannot supply the current elapsed window is unavailable, never rescaled
or replaced. Signals never read this (``signal_confirmation`` False).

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
judged. The same sample is the base of the first block's VWAP weight, and
in-session samples taken before the first bar can complete (the 09:30 run's,
which already contains the opening cross) are not used for weighting.

Lumps (2026-12-16). On 2026-12-15 the gate said ``bars_missing_volume`` from
14:10 ET to the close while every minute was present (coverage held). The
runner's own log for 12-14..16 shows why: in the median minute the bars carry
about 85 % of the counter's rise, as in November, but in 9-14 single minutes a
day the counter rises 0.5-2.5 M shares while the bars add almost none (large
prints the bars do not carry). Those minutes alone were 9-19 % of the day, and
the cumulative gap ended at 0.27-0.35. A cumulative gap cannot tell a few
such minutes from a feed that is short in every minute. So when the gap is
above ``SCOPE_GAP_MAX`` the gate asks a second question before it refuses: is
the per-block gap, (counter rise - block's bar volume) / counter rise over the
blocks ``quote_weighted_vwap`` already forms, still inside the same band at
its median over the last ``LUMP_WINDOW_BLOCKS`` blocks? Isolated lumps do not
move a median; bars short in most minutes do (on 12-14..16 the trailing
60-block median never passed 0.19). It is ``ready`` then, provided the
cumulative gap is not above ``SCOPE_GAP_LUMP_MAX`` (bars at least 60 % of the
counter, the share the burn-in asks of them against Polygon) and at least
``LUMP_MIN_BLOCKS`` blocks could be judged. This does admit minutes the gate
refused before: a cumulative gap of 0.30-0.40 with ordinary minutes in band.
Nothing changes at or below ``SCOPE_GAP_MAX`` and the floor is untouched. The
result is in ``info`` (``lump_gate``), never in the payload. Not established:
what the prints are (no tape with sale conditions was read), and how close the
VWAP stays to a consolidated tape while such a block is weighted at its
minute's bar price; the 12-15 afternoon was never ready, so nothing recorded it.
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
VWAP_BASIS = ("HLC3 of native one-minute bars weighted by Schwab quote totalVolume increments "
              "(bar volume where no earlier sample); not trade VWAP")
VWAP_BASIS_V1 = "Volume-weighted HLC3 of native one-minute OHLCV; not trade VWAP"   # before 2026-11-19
RVOL_BASIS = "Cumulative shares / median same-elapsed shares of exact prior ten sessions"
INTEGRITY_SCOPE = "content integrity only; trust requires verified local producer and owner-only custody"
BASELINE_SESSIONS = 10
HISTORY_CALENDAR_DAYS = 21          # >= 10 prior sessions plus holidays
SCOPE_GAP_MIN = 0.05                # (quote totalVolume - bars) / totalVolume, see the module docstring
SCOPE_GAP_MAX = 0.30
SCOPE_GAP_MIN_SINCE_OPEN = 0.0      # since the bell there are no pre-07:00 shares in the counter, see "Since the open"
SCOPE_GAP_LUMP_MAX = 0.40           # above SCOPE_GAP_MAX only isolated lumps may explain the gap, and never past this, see "Lumps"
LUMP_WINDOW_BLOCKS = 60             # the per-block gap is judged at its median over this many latest blocks
LUMP_MIN_BLOCKS = 30                # fewer judged blocks than this cannot excuse a gap (the first half hour, or sparse samples)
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


def pre_open_session(now: float) -> MarketSession | None:
    """Today's session when its bell is at most ``PRE_OPEN_WINDOW_S`` away (the runner's pre-open quote sample).

    Raises like ``calendar_window`` on an unverified calendar; the runner then makes no call."""
    session = _calendar().for_date(_session(now))
    if session is None or not 0 < session.opens.timestamp() - now <= PRE_OPEN_WINDOW_S:
        return None
    return session


def split_samples(samples: list[tuple[float, int]], session: MarketSession) -> tuple[tuple[float, int] | None, list[tuple[float, int]]]:
    """(the pre-open sample or None, the samples the VWAP weighting uses).

    The pre-open sample is the latest valid one in [bell - ``PRE_OPEN_MAX_AGE_S``, bell). Weighting uses it plus the
    in-session samples taken once the first bar can be complete; earlier in-session ones would split the opening
    minute (the 09:30 run's counter already holds the opening cross, which belongs to the 09:30 bar)."""
    opens = session.opens.timestamp()
    valid = sorted(s for s in samples if type(s[1]) is int and s[1] > 0)
    pre = [s for s in valid if opens - PRE_OPEN_MAX_AGE_S <= s[0] < opens]
    first = opens + BAR_SECONDS + RECEIPT_GUARD_S
    pre_sample = pre[-1] if pre else None
    return pre_sample, ([pre_sample] if pre_sample else []) + [s for s in valid if s[0] >= first]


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


def _blocks(bars: list[tuple[float, float, float, float, int]], samples: list[tuple[float, int]]) -> tuple[list[tuple[float, int]], list[list]]:
    """(the valid samples oldest first, [[sample index or None, its bars], ...]).

    A bar belongs to the first sample taken at least ``RECEIPT_GUARD_S`` after its end: the run in which it first
    counted as complete. Bars no sample has reached yet share the key None. Pure."""
    blocks: list[list] = []
    j = 0
    samples = sorted(s for s in samples if type(s[1]) is int and s[1] > 0)
    for b in bars:
        done = b[0] + BAR_SECONDS + RECEIPT_GUARD_S
        while j < len(samples) and samples[j][0] < done:
            j += 1
        key = j if j < len(samples) else None
        if not blocks or blocks[-1][0] != key:
            blocks.append([key, []])
        blocks[-1][1].append(b)
    return samples, blocks


def block_gaps(bars: list[tuple[float, float, float, float, int]], samples: list[tuple[float, int]]) -> list[float]:
    """Per block, oldest first: (counter rise since the previous sample - the block's bar volume) / that rise.

    Only blocks with an earlier sample and a risen counter are judged (the ones ``quote_weighted_vwap`` weights
    by the counter). A lump the bars do not carry is one block near 1; ordinary blocks sit near the scope gap;
    a block whose bars exceed the rise is negative. Pure."""
    samples, blocks = _blocks(bars, samples)
    out: list[float] = []
    for key, bs in blocks:
        if key is None or key < 1:
            continue
        rise = samples[key][1] - samples[key - 1][1]
        if rise > 0:
            out.append((rise - sum(x[4] for x in bs)) / rise)
    return out


def lump_gate(gap: float, low: float, gaps: list[float]) -> dict[str, Any]:
    """Whether a cumulative ``gap`` above ``SCOPE_GAP_MAX`` is explained by isolated lumps (module docstring, "Lumps").

    ``gaps``: ``block_gaps`` of today's regular bars. Passes only when the cumulative gap is at most
    ``SCOPE_GAP_LUMP_MAX``, at least ``LUMP_MIN_BLOCKS`` blocks were judged, and the median of the last
    ``LUMP_WINDOW_BLOCKS`` of them is inside ``low``..``SCOPE_GAP_MAX``. Pure."""
    window = gaps[-LUMP_WINDOW_BLOCKS:]
    mid = float(median(window)) if window else None
    passed = (gap <= SCOPE_GAP_LUMP_MAX and len(window) >= LUMP_MIN_BLOCKS
              and mid is not None and low <= mid <= SCOPE_GAP_MAX)
    return {"passed": passed, "block_gap_median": None if mid is None else round(mid, 6), "blocks_judged": len(window),
            "window_blocks": LUMP_WINDOW_BLOCKS, "min_blocks": LUMP_MIN_BLOCKS, "cumulative_gap_max": SCOPE_GAP_LUMP_MAX}


def quote_weighted_vwap(bars: list[tuple[float, float, float, float, int]], samples: list[tuple[float, int]]) -> tuple[float, dict[str, int]]:
    """VWAP of ``bars`` (today's completed regular bars) with each block of bars weighted by the quote counter's rise.

    ``samples``: (receipt time, quote totalVolume) of today's runs, oldest first, the current run last. A bar
    belongs to the first sample taken at least ``RECEIPT_GUARD_S`` after its end (the run in which it first
    counted as complete). A block's price is its bars' volume-weighted HLC3; its weight is the counter's rise
    since the previous sample, or its bar volume when there is no earlier sample or the counter did not rise.
    Pure."""
    samples, blocks = _blocks(bars, samples)
    num = den = 0.0
    used = {"quote_weighted_blocks": 0, "bar_weighted_blocks": 0}
    for key, bs in blocks:
        vol = sum(x[4] for x in bs)
        price = (sum((x[1] + x[2] + x[3]) / 3.0 * x[4] for x in bs) / vol) if vol > 0 else sum((x[1] + x[2] + x[3]) / 3.0 for x in bs) / len(bs)
        rise = samples[key][1] - samples[key - 1][1] if key is not None and key >= 1 else None
        if rise is not None and rise > 0:
            w = float(rise)
            used["quote_weighted_blocks"] += 1
        else:
            w = float(vol)
            used["bar_weighted_blocks"] += 1
        num += price * w
        den += w
    return (num / den if den > 0 else float("nan")), used


def compute(history: Mapping[str, Any], quote_total_volume: int | None, *, now: float,
            receipt_at: float, quote_samples: list[tuple[float, int]] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Schwab body + quote + verified local calendar -> (payload, info).

    ``quote_samples``: today's earlier (receipt time, quote totalVolume) pairs kept by the runner; this run's quote
    is added to them. ``info`` carries the scope-gap reconciliation, the VWAP weighting used and the bars consulted
    (for the envelope's provenance); none of it is part of the payload.
    """
    now, receipt_at = _micro(now), _micro(receipt_at)
    bars = _bars(history)
    info: dict[str, Any] = {"bars": bars, "reconciliation": None}
    today = _session(now)
    try:
        _, current, expected = calendar_window(now)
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
    # in each of the exact prior ten sessions. A missing minute undercounts (or
    # skews the baseline) without moving the scope gap out of its band.
    if [b[0] for b in today_reg] != [current.opens.timestamp() + BAR_SECONDS * m for m in range(through + 1)]:
        return _payload(now, "coverage_failed", "missing_current_minute"), info
    cum = sum(b[4] for b in today_reg)
    if cum <= 0:
        return _payload(now, "unavailable", "zero_volume"), info
    samples = list(quote_samples or [])
    if type(quote_total_volume) is int and quote_total_volume > 0:
        samples.append((receipt_at, quote_total_volume))
    pre_open, weighting_samples = split_samples(samples, current)
    vwap, weighting = quote_weighted_vwap(today_reg, weighting_samples)
    info["vwap_weighting"] = weighting
    if not math.isfinite(vwap):
        return _payload(now, "unavailable", "zero_volume"), info

    # Calendar-selected sessions, never the newest ten nonempty data dates.
    # An early close is comparable only while every exact prior session can
    # supply the same elapsed minute count. No scaling or older substitute.
    sessions = [_session(s.opens.timestamp()) for s in expected]
    short = {d.isoformat(): "early_close_insufficient_elapsed_minutes"
             for d, s in zip(sessions, expected)
             if (s.closes - s.opens).total_seconds() < (through + 1) * BAR_SECONDS}
    if short:
        return _payload(now, "unavailable", "incomparable_baseline_session", baseline_errors=short), info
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
        "completed_minutes": len(today_reg), "cumulative_shares": cum,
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
             "lump_gate": None}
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
        # A few minutes of large prints the bars do not carry, or bars short in most minutes? ("Lumps")
        recon["lump_gate"] = lump_gate(gap, low, block_gaps(today_reg, weighting_samples))
        if not recon["lump_gate"]["passed"]:
            return _payload(now, "unreconciled", "bars_missing_volume", **fields), info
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
