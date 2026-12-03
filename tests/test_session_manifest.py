"""The live Session manifest (ingestion.market_calendar.SessionManifest) and the rule calendar beside it.

* Stitching: contiguous parts, an agreeing overlap, and the refusals (gap, disagreement, pin).
* Agreement: inside every pinned XNYS manifest's Coverage, the rule calendar (``is_market_open``,
  ``market_close_time``) names the same Sessions, the same 09:30 opens and the same closes, Early closes
  included. The manifests are the truth inside Coverage; this says the rules would not answer differently.
* Runway: every live caller's Coverage ends at least 90 days ahead, so the next manifest is pinned in time.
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


# ── runway: the live Coverage must reach 90 days ahead ───────────────────────


def _live_coverage_ends() -> dict[str, date]:
    import ingestion.gex_native_volume as gnv
    import intelligence.desk_source_receipts as dsr
    import intelligence.regime.market_state as ms
    from analysis.factory_session_calendar import PINS, FactoryCalendar

    return {
        "market_state.xnys_sessions": ms.xnys_sessions()[1],
        "FactoryCalendar(pins=PINS)": FactoryCalendar(pins=PINS).parts[-1].end,
        "gex_native_volume": gnv._calendar().end,
        "desk_source_receipts": dsr._calendar().end,
    }


def test_live_coverage_reaches_at_least_90_days_ahead():
    today = datetime.now(timezone.utc).date()
    short = {name: end.isoformat() for name, end in _live_coverage_ends().items()
             if end < today + timedelta(days=RUNWAY_DAYS)}
    assert not short, (
        f"live XNYS Session manifest Coverage ends within {RUNWAY_DAYS} days: {short}. Pin the next manifest "
        "(scripts/build_factory_calendar_manifest.py; add a part to analysis/factory_session_calendar.PINS and "
        "re-point ingestion.market_calendar.LIVE_XNYS) before Coverage runs out.")


def test_every_live_caller_refuses_a_date_past_coverage():
    """Owner's decision 2026-12-02 ("Keep refusing"): past Coverage the answer is unknown, never the rules'."""
    import ingestion.gex_native_volume as gnv
    import intelligence.desk_source_receipts as dsr
    import intelligence.regime.market_state as ms
    from analysis.factory_session_calendar import PINS, FactoryCalendar

    past = date(2028, 1, 3)                     # a Monday the rule calendar calls a Session
    assert is_market_open(past)
    noon = datetime(2028, 1, 3, 17, tzinfo=timezone.utc).timestamp()
    with pytest.raises(ValueError, match="outside verified bounds"):
        gnv.calendar_window(noon)
    with pytest.raises(dsr.ReceiptError, match="cannot be checked"):
        dsr.session_cutoff(past)
    with pytest.raises(ValueError, match="outside the pinned XNYS calendar"):
        ms.sessions_after(date(2027, 12, 30), past)
    with pytest.raises(ValueError, match="outside qualified calendar"):
        FactoryCalendar(pins=PINS).for_day(past.isoformat())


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
