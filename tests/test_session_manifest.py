"""The live Session manifest (ingestion.market_calendar.SessionManifest) and the rule calendar beside it.

* Stitching: contiguous parts, an agreeing overlap, and the refusals (gap, disagreement, pin).
* Agreement: inside every pinned XNYS manifest's Coverage, the rule calendar (``is_market_open``,
  ``market_close_time``) names the same Sessions, the same 09:30 opens and the same closes, Early closes
  included. The manifests are the truth inside Coverage; this says the rules would not answer differently.
* Runway: every live caller answers each of the next 90 days, its lookback included, so the next manifest is
  pinned in time and early enough; a synthetic rollover shows a successor without overlap is caught.
* Same answers as before: each live caller's session list over its real range equals the one it gave at
  origin/main 7927871d, before loading and stitching moved here (digests below).
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from ingestion.market_calendar import (
    LIVE_XNYS,
    MANIFEST_ROOT,
    SCHEMA,
    SessionManifest,
    canonical,
    is_market_open,
    market_close_time,
)

ET = ZoneInfo("America/New_York")
RUNWAY_DAYS = 90
VERSION = "exchange_calendars:4.11.2:pandas:2.3.3:numpy:2.4.0:tzdata:2025.2:XNYS:2026-01-01:2027-12-31"


# ── stitching ────────────────────────────────────────────────────────────────


def _session(day: str, close: str = "21:00") -> dict:
    return {"key": f"XNYS:{day}:RTH", "opens": f"{day}T14:30:00+00:00", "closes": f"{day}T{close}:00+00:00"}


def _part(tmp_path: Path, name: str, start: str, end: str, days: list[str], close: dict | None = None):
    close = close or {}
    doc = {"schema": SCHEMA, "exchange": "XNYS", "session_type": "RTH", "timezone": "America/New_York",
           "start": start, "end": end, "calendar_version": VERSION,
           "sessions": [_session(d, close.get(d, "21:00")) for d in days]}
    raw = canonical(doc)
    path = tmp_path / name
    path.write_bytes(raw)
    path.chmod(0o600)
    return name, hashlib.sha256(raw).hexdigest()


def test_contiguous_parts_stitch_into_one_manifest(tmp_path):
    a = _part(tmp_path, "a.json", "2026-11-23", "2026-11-27", ["2026-11-23", "2026-11-24", "2026-11-25",
                                                                  "2026-11-27"], {"2026-11-27": "18:00"})
    b = _part(tmp_path, "b.json", "2026-11-28", "2026-12-02", ["2026-11-30", "2026-12-01", "2026-12-02"])
    m = SessionManifest((a, b), tmp_path)
    assert (m.start, m.end) == (date(2026, 11, 23), date(2026, 12, 2))
    assert m.days == (date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 27),
                      date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2))
    assert m.version == f"pinned XNYS: {a[1]},{b[1]}"
    assert m.for_date(date(2026, 11, 26)) is None                       # inside Coverage: definitely closed
    assert m.for_date(date(2026, 11, 27)).closes.astimezone(ET).time() == time(13, 0)   # an Early close
    with pytest.raises(ValueError, match="outside verified bounds"):
        m.for_date(date(2026, 12, 3))                                   # outside Coverage: unknown
    assert [s.key for s in m.prior_sessions("XNYS:2026-12-01:RTH", 3)] == [
        "XNYS:2026-11-25:RTH", "XNYS:2026-11-27:RTH", "XNYS:2026-11-30:RTH"]   # across the seam
    with pytest.raises(ValueError, match="insufficient manifest history"):
        m.prior_sessions("XNYS:2026-11-24:RTH", 2)


def test_a_gap_between_parts_is_refused(tmp_path):
    a = _part(tmp_path, "a.json", "2026-11-23", "2026-11-25", ["2026-11-23"])
    b = _part(tmp_path, "b.json", "2026-11-27", "2026-11-30", ["2026-11-30"])
    with pytest.raises(ValueError, match="contiguous date coverage"):
        SessionManifest((a, b), tmp_path)
    with pytest.raises(ValueError, match="XNYS calendar gap between 2026-11-25 and 2026-11-27"):
        SessionManifest((a, b), tmp_path, overlap=True)


def test_an_overlap_is_accepted_only_where_asked_and_only_when_the_parts_agree(tmp_path):
    a = _part(tmp_path, "a.json", "2026-11-23", "2026-11-27", ["2026-11-23", "2026-11-27"], {"2026-11-27": "18:00"})
    b = _part(tmp_path, "b.json", "2026-11-26", "2026-11-30", ["2026-11-27", "2026-11-30"], {"2026-11-27": "18:00"})
    with pytest.raises(ValueError, match="contiguous date coverage"):
        SessionManifest((a, b), tmp_path)
    m = SessionManifest((a, b), tmp_path, overlap=True)
    assert m.days == (date(2026, 11, 23), date(2026, 11, 27), date(2026, 11, 30))
    late = _part(tmp_path, "c.json", "2026-11-26", "2026-11-30", ["2026-11-27", "2026-11-30"])   # 16:00 close
    with pytest.raises(ValueError, match="disagree between 2026-11-26 and 2026-11-27"):
        SessionManifest((a, late), tmp_path, overlap=True)
    missing = _part(tmp_path, "d.json", "2026-11-26", "2026-11-30", ["2026-11-30"])
    with pytest.raises(ValueError, match="disagree"):
        SessionManifest((a, missing), tmp_path, overlap=True)


def test_every_part_passes_its_pin(tmp_path):
    a = _part(tmp_path, "a.json", "2026-11-23", "2026-11-25", ["2026-11-23"])
    with pytest.raises(ValueError, match="hash mismatch"):
        SessionManifest((("a.json", "0" * 64),), tmp_path)
    with pytest.raises(ValueError, match="at least one"):
        SessionManifest((), tmp_path)
    (tmp_path / "a.json").chmod(0o664)
    with pytest.raises(ValueError, match="non-group/world-writable"):
        SessionManifest((a,), tmp_path)


# ── agreement: rule calendar vs every pinned XNYS manifest ───────────────────

XNYS_MANIFESTS = sorted(p for p in MANIFEST_ROOT.glob("*.json")
                        if json.loads(p.read_bytes()).get("schema") == SCHEMA)


def test_the_pinned_xnys_manifests_are_all_checked():
    names = {p.name for p in XNYS_MANIFESTS}
    assert LIVE_XNYS[0] in names
    assert len(names) == 7, names       # a new pinned manifest joins the agreement check automatically


@pytest.mark.parametrize("path", XNYS_MANIFESTS, ids=lambda p: p.name)
def test_rule_calendar_agrees_with_the_manifest_on_sessions_opens_closes_and_early_closes(path):
    doc = json.loads(path.read_bytes())
    pinned = {r["key"].split(":")[1]: r for r in doc["sessions"]}
    day, end = date.fromisoformat(doc["start"]), date.fromisoformat(doc["end"])
    differences, early_manifest, early_rules = [], set(), set()
    while day <= end:
        row = pinned.get(day.isoformat())
        if (row is not None) != is_market_open(day):
            differences.append((day.isoformat(), "session"))
        elif row is not None:
            opens = datetime.fromisoformat(row["opens"]).astimezone(ET)
            closes = datetime.fromisoformat(row["closes"]).astimezone(ET)
            if opens.time() != time(9, 30):
                differences.append((day.isoformat(), "open"))
            if closes.time() != market_close_time(day):
                differences.append((day.isoformat(), "close", closes.time().isoformat()))
            if closes.time() == time(13, 0):
                early_manifest.add(day)
            if market_close_time(day) == time(13, 0):
                early_rules.add(day)
        day += timedelta(days=1)
    assert differences == []
    assert early_manifest == early_rules
    if (end - date.fromisoformat(doc["start"])).days > 300:
        assert early_manifest            # a year of Sessions always holds an Early close


# ── runway: every live caller answers the next 90 days, lookback included ────
#
# Coverage ending 90 days out is not enough. The native-volume job needs the ten Sessions before today and
# the Desk's receipts walk back to the last closed Session, and both read one pinned part (``LIVE_XNYS``).
# A successor that starts on the day it takes over would leave the first days without their history. So
# the guard runs the real callers on every day from today to today + 90 and fails on the first refusal.

#: Native volume and the receipts read the single live part; the other two stitch several.
SINGLE_PART = ("gex_native_volume", "desk_source_receipts")


def _checks() -> dict:
    """One check per live caller: the caller's own code, asked what it asks on a working day."""
    import ingestion.gex_native_volume as gnv
    import intelligence.desk_source_receipts as dsr
    import intelligence.regime.market_state as ms
    from analysis.factory_session_calendar import PINS, FactoryCalendar

    def native_volume(day: date) -> None:
        s = gnv._calendar().for_date(day)
        noon = datetime.combine(day, time(12), ET).timestamp()
        _, current, prior = gnv.calendar_window(s.opens.timestamp() + 60 if s else noon)
        assert (current, len(prior)) == ((s, gnv.BASELINE_SESSIONS) if s else (None, 0))

    def receipts(day: date) -> None:
        dsr.latest_closed_session(datetime.combine(day, time(8), ET))     # before the bell: walks back

    def market_state(day: date) -> None:
        ms.sessions_after(day - timedelta(days=1), day)

    factory = FactoryCalendar(pins=PINS)

    def factory_live(day: date) -> None:
        if factory.for_day(day.isoformat()) is not None:
            factory.previous_day(day.isoformat())

    import intelligence.forced_flow_monitor as ffm

    fomc = ffm.load_fomc_schedule()

    def forced_flow(day: date) -> None:      # its 10-Session window, and the FOMC table through it (G12)
        ffm.calendar_window(day, fomc=fomc)

    return {"gex_native_volume": native_volume, "desk_source_receipts": receipts,
            "market_state.xnys_sessions": market_state, "FactoryCalendar(pins=PINS)": factory_live,
            "forced_flow_monitor.calendar_window": forced_flow}


def _window_problems(today: date, checks: dict, days: int = RUNWAY_DAYS) -> dict[str, str]:
    """The first day each caller refuses in [today, today + days], with its error."""
    problems = {}
    for name, check in checks.items():
        for offset in range(days + 1):
            day = today + timedelta(days=offset)
            try:
                check(day)
            except Exception as exc:  # noqa: BLE001 — any refusal is the finding
                problems[name] = f"{day}: {type(exc).__name__}: {exc}"
                break
    return problems


def test_every_live_caller_answers_the_next_90_days_with_its_lookback():
    today = datetime.now(timezone.utc).date()
    problems = _window_problems(today, _checks())
    assert not problems, (
        f"a live caller refuses a day within {RUNWAY_DAYS} days: {problems}. Pin the next Session manifest "
        "(scripts/build_factory_calendar_manifest.py) before Coverage runs out: add a part to "
        "analysis/factory_session_calendar.PINS, and re-point ingestion.market_calendar.LIVE_XNYS to a "
        "manifest whose Coverage starts early enough for today's lookback (in practice one that overlaps "
        "the current manifest), then update gex_native_volume.CALENDAR_VERSION. A forced_flow_monitor refusal "
        "naming the FOMC schedule needs config/econ_release_dates.json regenerated "
        "(scripts/build_econ_release_dates.py) once the Fed lists the next year's meetings.")


# A synthetic rollover through the two single-part callers. The manifests come from the rule calendar,
# which agrees with every pinned manifest (above); only their Coverage differs.
SYNTHETIC_VERSION = "exchange_calendars:4.11.2:pandas:2.3.3:numpy:2.4.0:tzdata:2025.2:XNYS:2027-01-01:2028-12-31"


def _synthetic(tmp_path: Path, start: date, end: date) -> tuple[str, str]:
    rows, day = [], start
    while day <= end:
        if is_market_open(day):
            opens = datetime.combine(day, time(9, 30), ET).astimezone(timezone.utc)
            closes = datetime.combine(day, market_close_time(day), ET).astimezone(timezone.utc)
            rows.append({"key": f"XNYS:{day}:RTH", "opens": opens.isoformat(), "closes": closes.isoformat()})
        day += timedelta(days=1)
    doc = {"schema": SCHEMA, "exchange": "XNYS", "session_type": "RTH", "timezone": "America/New_York",
           "start": start.isoformat(), "end": end.isoformat(), "calendar_version": SYNTHETIC_VERSION,
           "sessions": rows}
    raw = canonical(doc)
    name = f"xnys-rth-{start:%Y%m%d}-{end:%Y%m%d}.json"
    (tmp_path / name).write_bytes(raw)
    (tmp_path / name).chmod(0o600)
    return name, hashlib.sha256(raw).hexdigest()


@pytest.fixture
def pin_live(tmp_path, monkeypatch):
    """Re-point the live pin the way a rollover would: the path, the sha and native volume's version."""
    import ingestion.gex_native_volume as gnv
    import intelligence.desk_source_receipts as dsr

    def pin(start: date, end: date) -> None:
        name, sha = _synthetic(tmp_path, start, end)
        for module in (gnv, dsr):
            monkeypatch.setattr(module, "CALENDAR_PATH", tmp_path / name)
            monkeypatch.setattr(module, "CALENDAR_SHA256", sha)
        monkeypatch.setattr(gnv, "CALENDAR_VERSION", f"manifest:{sha}:{SYNTHETIC_VERSION}")
        dsr._calendar.cache_clear()

    yield pin
    dsr._calendar.cache_clear()


def test_a_successor_that_starts_on_its_first_day_is_caught_before_and_at_cutover(pin_live):
    import ingestion.gex_native_volume as gnv
    import intelligence.desk_source_receipts as dsr

    checks = {name: check for name, check in _checks().items() if name in SINGLE_PART}
    october, cutover = date(2027, 10, 15), date(2028, 1, 3)        # 2028-01-03: the first Session of 2028
    assert is_market_open(cutover) and not any(is_market_open(date(2028, 1, d)) for d in (1, 2))

    pin_live(date(2027, 7, 1), date(2027, 12, 31))                 # the current manifest, in October
    assert set(_window_problems(october, checks)) == set(SINGLE_PART)

    pin_live(date(2028, 1, 1), date(2028, 12, 31))                 # a successor with no overlap
    assert gnv._calendar().end >= october + timedelta(days=RUNWAY_DAYS)   # an end-date check would pass
    assert set(_window_problems(october, checks)) == set(SINGLE_PART)
    assert set(_window_problems(cutover, checks)) == set(SINGLE_PART)
    first = gnv._calendar().for_date(cutover)
    with pytest.raises(ValueError, match="insufficient manifest history"):
        gnv.calendar_window(first.opens.timestamp() + 60)
    with pytest.raises(dsr.ReceiptError, match="cannot be checked"):
        dsr.latest_closed_session(datetime.combine(cutover, time(8), ET))


def test_a_successor_that_overlaps_the_current_manifest_carries_every_caller_across(pin_live):
    import ingestion.gex_native_volume as gnv
    import intelligence.desk_source_receipts as dsr

    checks = {name: check for name, check in _checks().items() if name in SINGLE_PART}
    october, cutover = date(2027, 10, 15), date(2028, 1, 3)
    pin_live(date(2027, 10, 1), date(2028, 12, 31))
    assert _window_problems(october, checks) == {}
    assert _window_problems(cutover, checks) == {}
    first = gnv._calendar().for_date(cutover)
    _, current, prior = gnv.calendar_window(first.opens.timestamp() + 60)
    assert current == first and len(prior) == gnv.BASELINE_SESSIONS
    assert prior[-1].key < "XNYS:2028-01-01:RTH" <= current.key            # the history is 2027's
    last_2027 = max(d for d in (date(2027, 12, 31) - timedelta(days=i) for i in range(7)) if is_market_open(d))
    assert dsr.latest_closed_session(datetime.combine(cutover, time(8), ET)) == last_2027


def test_every_live_caller_refuses_the_first_session_past_its_coverage():
    """Owner's decision 2026-12-02 ("Keep refusing"): past Coverage the answer is unknown, never the rules'."""
    import ingestion.gex_native_volume as gnv
    import intelligence.desk_source_receipts as dsr
    import intelligence.regime.market_state as ms
    from analysis.factory_session_calendar import PINS, FactoryCalendar

    def past(end: date) -> date:
        day = end + timedelta(days=1)
        while not is_market_open(day):                # a day the rule calendar calls a Session
            day += timedelta(days=1)
        return day

    day = past(gnv._calendar().end)
    noon = datetime.combine(day, time(12), ET).timestamp()
    with pytest.raises(ValueError, match="outside verified bounds"):
        gnv.calendar_window(noon)
    day = past(dsr._calendar().end)
    with pytest.raises(dsr.ReceiptError, match="cannot be checked"):
        dsr.session_cutoff(day)
    end = ms.xnys_sessions()[1]
    with pytest.raises(ValueError, match="outside the pinned XNYS calendar"):
        ms.sessions_after(end - timedelta(days=1), past(end))
    factory = FactoryCalendar(pins=PINS)
    with pytest.raises(ValueError, match="outside qualified calendar"):
        factory.for_day(past(factory.parts[-1].end).isoformat())
    import intelligence.forced_flow_monitor as ffm
    end = ffm.xnys_calendar().end
    with pytest.raises(ValueError, match="outside the pinned XNYS calendar"):
        ffm.calendar_window(past(end))


# ── same answers as before the move ──────────────────────────────────────────


def _digest(rows: list) -> str:
    return hashlib.sha256(json.dumps(rows, separators=(",", ":"), default=str).encode()).hexdigest()


def _caller_digests() -> dict[str, str]:
    import ingestion.gex_native_volume as gnv
    import intelligence.desk_source_receipts as dsr
    import intelligence.regime.market_state as ms
    from analysis.factory_session_calendar import PINS, RESEARCH_PINS, FactoryCalendar

    out = {}
    for label, pins in (("factory_live", PINS), ("factory_research", RESEARCH_PINS)):
        cal = FactoryCalendar(pins=pins)
        rows = [(s.key, s.opens.isoformat(), s.closes.isoformat(), s.calendar_version) for s in cal.sessions]
        previous = [(s.key, cal.previous_day(s.key.split(":")[1])) for s in cal.sessions[1:]]
        out[label] = _digest([cal.version, rows, previous])
    ms._xnys_cache = None
    start, end, days, version = ms.xnys_sessions()
    out["market_state"] = _digest([str(start), str(end), [str(d) for d in days], version])
    cal = gnv._calendar()
    rows, day = [], cal.start
    while day <= cal.end:
        s = cal.for_date(day)
        if s is not None:
            try:
                prior = [p.key for p in cal.prior_sessions(s.key, gnv.BASELINE_SESSIONS)]
            except ValueError as exc:
                prior = str(exc)
            rows.append((s.key, s.opens.isoformat(), s.closes.isoformat(), s.calendar_version, prior))
        day += timedelta(days=1)
    out["gex_native_volume"] = _digest(rows)
    rows, day = [], date(2026, 10, 1)
    while day <= date(2027, 12, 31):
        rows.append((str(day), dsr.session_cutoff(day).isoformat() if dsr._is_session(day) else None))
        day += timedelta(days=1)
    out["desk_source_receipts"] = _digest([dsr.CALENDAR_SHA256, rows])
    return out


#: Computed with ``_caller_digests`` on a checkout of origin/main 7927871d (before this module existed).
BEFORE = {
    "factory_live": "fba873436930f83d45c3a841de55af9246a6e160a401923d19adfbfd01de7d05",
    "factory_research": "230d47a09d7dade39efe89c159a80102888813ace0fe930fbfe9a86ea6e851fe",
    "market_state": "6ba420d3de620b77952f1ff7c85a0e159a104491264d65ed52271c53c268fca6",
    "gex_native_volume": "cb48225055c6a110ce99568cf34d2412a5f58d79135910aa652b0389d584d048",
    "desk_source_receipts": "ba2dbcc88b1cedb9f4fb3236a376daea0d4e4421e00e4eaaf2fcb95ffa6b9c34",
}


def test_every_live_caller_gives_the_same_sessions_as_before_the_move():
    assert _caller_digests() == BEFORE
