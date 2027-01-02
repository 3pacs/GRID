"""ingestion.gex_native_volume: the snapshot gex-watch's hardened private reader
(gex repo ``grid_native_volume``, 897741a) accepts, built from Schwab one-minute
bars, ``ready`` only inside the measured bar-scope gap. No network: synthetic
candles. ``READER_FIELDS`` and the basis strings mirror the reader; the gex repo
tests the reader against this producer's output.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import stat
from datetime import date, datetime, timedelta

import pytest

from ingestion import gex_native_volume as nv

ET = nv.ET
TODAY = date(2026, 11, 10)   # a Tuesday
PRIOR = [TODAY - timedelta(days=d) for d in range(1, 20) if (TODAY - timedelta(days=d)).weekday() < 5][:12]
READER_FIELDS = frozenset((
    "schema", "symbol", "source", "price_basis", "as_of", "session", "calendar_version",
    "end_of_completed_window", "latest_receipt_at", "receipt_age_seconds", "event_age_seconds",
    "completed_minutes", "status", "reason", "cumulative_shares", "bar_vwap_estimate", "rvol",
    "baseline_sessions", "baseline_errors", "exact_trade_vwap", "signal_confirmation",
    "cross_source_reconciled", "live", "vwap_basis", "rvol_basis", "source_revisions",
    "baseline_median_shares", "served_at", "historical_request"))


def _ts(d: date, hh: int, mm: int, ss: int = 0) -> float:
    return datetime(d.year, d.month, d.day, hh, mm, ss, tzinfo=ET).timestamp()


def _candle(ts: float, v: int, px: float = 750.0) -> dict:
    return {"datetime": int(ts * 1000), "open": px, "high": px + 0.3, "low": px - 0.3, "close": px + 0.1,
            "volume": v}


def _day(d: date, minutes: int, v: int = 100_000, pre: int = 0) -> list[dict]:
    out = [_candle(_ts(d, 8, m), pre) for m in range(30) if pre]
    out += [_candle(_ts(d, 9, 30) + 60 * i, v) for i in range(minutes)]
    return out


def _history(today_minutes: int = 60, prior_v: int = 100_000, today_v: int = 150_000, pre: int = 0) -> dict:
    candles = []
    for d in sorted(PRIOR):
        candles += _day(d, 390, prior_v)
    candles += _day(TODAY, today_minutes, today_v, pre)
    return {"symbol": "SPY", "candles": candles}


RECEIPT = _ts(TODAY, 10, 30, 7)     # 10:30:07 ET: bars 09:30..10:29 completed (>= 5 s past their end)
NOW = RECEIPT + 1.5                  # snapshot generated after the receipt


def _quote(bars_total: int, gap: float = 0.13) -> int:
    """A day counter ``gap`` above the bars, as Schwab's is (~13%)."""
    return round(bars_total / (1 - gap))


def _run(hist=None, quote=None, now=NOW, receipt=RECEIPT):
    hist = _history() if hist is None else hist
    return nv.compute(hist, _quote(60 * 150_000) if quote is None else quote, now=now, receipt_at=receipt)


def test_ready_payload_is_exactly_the_readers_contract():
    p, _ = _run()
    assert set(p) == READER_FIELDS
    assert (p["schema"], p["symbol"], p["source"], p["price_basis"], p["status"], p["reason"]) == (
        "grid.native-volume.v1", "SPY", "schwab_pricehistory", "provider_unspecified", "ready", None)
    for k in ("historical_request", "signal_confirmation", "exact_trade_vwap", "cross_source_reconciled", "live"):
        assert p[k] is False, k
    assert p["baseline_errors"] == {}
    assert p["vwap_basis"] == "Volume-weighted HLC3 of native one-minute OHLCV; not trade VWAP"
    assert p["rvol_basis"] == "Cumulative shares / median same-elapsed shares of exact prior ten sessions"
    assert p["cumulative_shares"] == 60 * 150_000 and type(p["cumulative_shares"]) is int
    assert p["completed_minutes"] == 60 and len(p["source_revisions"]) == 60
    assert p["rvol"] == p["cumulative_shares"] / p["baseline_median_shares"]   # exact, as the reader checks
    assert math.isclose(p["rvol"], 1.5)
    assert math.isclose(p["bar_vwap_estimate"], 750.0 + 0.1 / 3, abs_tol=1e-3)
    assert len(p["baseline_sessions"]) == 10 == len(set(p["baseline_sessions"]))
    assert p["session"] == TODAY.isoformat() and p["session"] not in p["baseline_sessions"]


def test_clocks_follow_the_readers_rules():
    p, _ = _run()
    t = {k: datetime.fromisoformat(p[k]).timestamp()
         for k in ("as_of", "served_at", "latest_receipt_at", "end_of_completed_window")}
    assert t["as_of"] == t["served_at"]
    assert t["end_of_completed_window"] % 60 == 0 and t["end_of_completed_window"] == _ts(TODAY, 10, 30)
    assert t["latest_receipt_at"] >= t["end_of_completed_window"] + 5
    assert math.isclose(p["receipt_age_seconds"], t["as_of"] - t["latest_receipt_at"], abs_tol=1e-6)
    assert math.isclose(p["event_age_seconds"], t["as_of"] - t["end_of_completed_window"], abs_tol=1e-6)


def test_a_bar_counts_only_five_seconds_after_it_ends():
    early = _ts(TODAY, 10, 30, 3)      # the 10:29 bar ended 3 s ago: not yet completed
    p, _ = _run(receipt=early, now=early + 1)
    assert p["completed_minutes"] == 59


def test_bars_older_than_the_reader_allows_are_not_ready():
    p, _ = _run(now=RECEIPT + 200)
    assert (p["status"], p["reason"]) == ("unavailable", "bars_older_than_reader_limit")


@pytest.mark.parametrize(("gap", "reason"), [
    (0.0, "bars_at_or_above_quote_total"),     # bars equal the counter: not Schwab's bar scope
    (-0.5, "bars_at_or_above_quote_total"),    # phantom / cumulative-sized minutes (Yahoo's failure)
    (0.45, "bars_missing_volume"),             # minutes missing
])
def test_bars_outside_the_scope_band_are_unreconciled(gap, reason):
    p, info = _run(quote=_quote(60 * 150_000, gap))
    assert (p["status"], p["reason"]) == ("unreconciled", reason)
    assert set(p) == READER_FIELDS and "reconciliation" not in p
    assert math.isclose(info["reconciliation"]["relative_difference"], gap, abs_tol=1e-5)


@pytest.mark.parametrize("gap", [0.06, 0.13, 0.19, 0.29])
def test_the_measured_scope_gaps_are_ready(gap):
    assert _run(quote=_quote(60 * 150_000, gap))[0]["status"] == "ready"


def test_missing_quote_counter_is_unreconciled_not_ready():
    assert nv.compute(_history(), None, now=NOW, receipt_at=RECEIPT)[0]["status"] == "unreconciled"


def test_extended_hours_bars_count_toward_the_gate_only():
    p, info = _run(hist=_history(pre=10_000), quote=_quote(60 * 150_000 + 30 * 10_000))
    assert p["status"] == "ready" and p["cumulative_shares"] == 60 * 150_000
    assert info["reconciliation"]["bars_total_volume"] == 60 * 150_000 + 30 * 10_000


def test_outside_the_regular_session_is_closed():
    t = _ts(TODAY, 16, 30)
    p, _ = nv.compute(_history(), 1, now=t, receipt_at=t)
    assert (p["status"], p["reason"]) == ("closed", "outside_regular_session") and set(p) == READER_FIELDS


def test_too_few_baseline_sessions_is_not_ready():
    hist = {"symbol": "SPY", "candles": [c for c in _history()["candles"]
                                         if datetime.fromtimestamp(c["datetime"] / 1000, ET).date() >= PRIOR[4]]}
    assert _run(hist=hist)[0]["reason"] == "missing_baseline_session"


def test_malformed_candles_are_dropped_not_trusted():
    hist = _history()
    hist["candles"] += [{"datetime": "x"}, {"datetime": int(RECEIPT * 1000) - 600_000, "high": 1, "low": 1,
                                            "close": 1, "volume": -5}, "junk"]
    assert _run(hist=hist)[0]["status"] == "ready"


def test_envelope_matches_the_readers_canonical_form():
    p, info = _run()
    env = nv.envelope(p, nv.provenance(info["bars"]))
    assert set(env) == {"schema", "generated_at", "payload", "payload_sha256", "provenance"}
    assert env["schema"] == "grid.native-volume.snapshot.v1" and env["generated_at"] == p["as_of"]
    canonical = json.dumps(env["payload"], sort_keys=True, separators=(",", ":"), allow_nan=False)
    assert env["payload_sha256"] == hashlib.sha256(canonical.encode()).hexdigest()
    prov = env["provenance"]
    assert set(prov) == {"producer", "retained_rows_consulted", "retained_rows_sha256", "integrity_scope"}
    assert prov["producer"] == "GRID Schwab pricehistory snapshot"
    assert prov["retained_rows_consulted"] == len(info["bars"]) and len(prov["retained_rows_sha256"]) == 64
    assert prov["integrity_scope"] == ("content integrity only; trust requires verified local producer "
                                       "and owner-only custody")


def test_history_params_cover_ten_prior_sessions():
    q = nv.history_params(NOW)
    assert q["frequencyType"] == "minute" and q["frequency"] == 1
    assert (q["endDate"] - q["startDate"]) / 86_400_000 >= 14
    # every pinned session, at its last minute: the oldest baseline session is inside the requested range
    cal = nv._calendar()
    for s in cal.sessions[15:]:
        oldest = nv.comparable_sessions(cal, s, int((s.closes - s.opens).total_seconds() / 60))[0]
        assert (s.closes - oldest.opens).total_seconds() < nv.HISTORY_CALENDAR_DAYS * 86400, s.key


def test_snapshot_file_is_private_and_single_linked(tmp_path):
    import scripts.gex_native_volume_snapshot as snap

    d = tmp_path / "nv"
    d.mkdir(mode=0o700)
    os.chmod(d, 0o700)
    p, info = _run()
    snap.write_private(d / "snapshot.json", nv.envelope(p, nv.provenance(info["bars"])))
    st = (d / "snapshot.json").stat()
    assert stat.S_IMODE(st.st_mode) == 0o600 and st.st_nlink == 1
    assert json.loads((d / "snapshot.json").read_text())["payload"]["status"] == "ready"
    os.chmod(d, 0o755)
    with pytest.raises(SystemExit):
        snap.write_private(d / "snapshot.json", {})


# ── validation and coverage (single-producer kit, 2026-11-11) ───────────────


def test_a_response_for_another_symbol_is_refused():
    hist = _history()
    hist["symbol"] = "QQQ"
    p, _ = _run(hist=hist)
    assert (p["status"], p["reason"]) == ("failed", "wrong_symbol")


def test_a_duplicate_minute_is_refused_not_double_counted():
    hist = _history()
    hist["candles"].append(dict(hist["candles"][-1]))
    p, _ = _run(hist=hist)
    assert (p["status"], p["reason"]) == ("failed", "duplicate_minute")


def test_a_missing_minute_today_fails_coverage():
    hist = _history()
    gap = int(_ts(TODAY, 10, 0) * 1000)
    hist["candles"] = [c for c in hist["candles"] if c["datetime"] != gap]
    p, _ = _run(hist=hist)
    assert (p["status"], p["reason"]) == ("coverage_failed", "missing_current_minute")


def test_a_missing_minute_in_a_baseline_session_fails_coverage():
    hist = _history()
    gap = int(_ts(PRIOR[0], 9, 45) * 1000)     # the most recent prior session
    hist["candles"] = [c for c in hist["candles"] if c["datetime"] != gap]
    p, _ = _run(hist=hist)
    assert (p["status"], p["reason"]) == ("coverage_failed", "missing_baseline_minute")


def test_a_baseline_gap_after_the_current_minute_does_not_matter():
    hist = _history()
    late = int(_ts(PRIOR[0], 15, 0) * 1000)    # 15:00 is after 10:29, the last completed minute
    hist["candles"] = [c for c in hist["candles"] if c["datetime"] != late]
    assert _run(hist=hist)[0]["status"] == "ready"


def test_an_incomplete_baseline_session_is_not_replaced_by_an_older_one():
    hist = _history()
    newest = PRIOR[0]
    hist["candles"] = [c for c in hist["candles"]
                       if not (datetime.fromtimestamp(c["datetime"] / 1000, ET).date() == newest
                               and datetime.fromtimestamp(c["datetime"] / 1000, ET).hour == 10)]
    p, _ = _run(hist=hist)
    assert p["status"] == "coverage_failed" and p["baseline_sessions"] == []


# Exact exchange-session coverage (source-only calendar correction).
def test_an_entire_missing_expected_session_is_not_replaced_by_older_data():
    hist = _history()
    missing = PRIOR[0]
    hist["candles"] = [c for c in hist["candles"]
                       if datetime.fromtimestamp(c["datetime"] / 1000, ET).date() != missing]
    observed = {datetime.fromtimestamp(c["datetime"] / 1000, ET).date()
                for c in hist["candles"]} - {TODAY}
    assert len(observed) == 11  # Enough older dates hid the gap before this fix.
    p, _ = _run(hist=hist)
    assert (p["status"], p["reason"]) == ("coverage_failed", "missing_baseline_session")
    assert p["rvol"] is None and p["baseline_median_shares"] is None


@pytest.mark.parametrize("day", [date(2026, 11, 14), date(2026, 11, 26), date(2026, 12, 25)])
def test_weekends_and_exchange_holidays_are_closed(day):
    now = _ts(day, 10, 30)
    p, _ = _run(now=now, receipt=now)
    assert (p["status"], p["reason"]) == ("closed", "outside_regular_session")


@pytest.mark.parametrize("day", [date(2026, 9, 30), date(2028, 1, 3)])
def test_dates_outside_the_pinned_calendar_fail_closed(day):
    now = _ts(day, 10, 30)
    p, _ = _run(now=now, receipt=now)
    assert (p["status"], p["reason"]) == ("unavailable", "calendar_unavailable")


def test_early_close_boundary_is_closed():
    now = _ts(date(2026, 11, 27), 13, 0)
    p, _ = _run(now=now, receipt=now)
    assert (p["status"], p["reason"]) == ("closed", "outside_regular_session")


def _scheduled_history(day: date, count: int) -> dict:
    """Synthetic OHLCV only; days and their bounds come from the pinned schedule."""
    cal = nv._calendar()
    current = cal.for_date(day)
    assert current is not None
    prior = cal.prior_sessions(current.key, 12)
    candles = []
    for session in prior:
        candles += _day(nv._session(session.opens.timestamp()),
                        int((session.closes - session.opens).total_seconds() / 60))
    candles += _day(day, count, 150_000)
    return {"symbol": "SPY", "candles": candles}


def test_pinned_calendar_identity_and_dst_boundaries():
    cal = nv._calendar()
    assert cal.parts[0].version == nv.CALENDAR_VERSION
    assert hashlib.sha256(nv.CALENDAR_PATH.read_bytes()).hexdigest() == nv.CALENDAR_SHA256
    assert cal.for_date(date(2026, 10, 30)).opens.hour == 13
    assert cal.for_date(date(2026, 11, 2)).opens.hour == 14
    assert cal.for_date(date(2027, 3, 12)).opens.hour == 14
    assert cal.for_date(date(2027, 3, 15)).opens.hour == 13
    # New Year's Day 2028 is Saturday: XNYS remains open on 2027-12-31.
    assert cal.for_date(date(2027, 12, 31)) is not None
    p, _ = _run()
    assert p["calendar_version"] == nv.CALENDAR_VERSION
    assert p["baseline_sessions"] == [
        "2026-10-27", "2026-10-28", "2026-10-29", "2026-10-30", "2026-11-02",
        "2026-11-03", "2026-11-04", "2026-11-05", "2026-11-06", "2026-11-09"]


@pytest.mark.parametrize("day", [date(2026, 11, 27), date(2026, 12, 24)])
def test_shortened_current_session_uses_real_open_close(day):
    now = _ts(day, 12, 59, 7)
    p, _ = _run(hist=_scheduled_history(day, 209), quote=_quote(209 * 150_000), now=now, receipt=now)
    assert p["status"] == "ready" and p["completed_minutes"] == 209
    assert "2026-11-26" not in p["baseline_sessions"]
    p, _ = _run(now=_ts(day, 13, 0), receipt=_ts(day, 13, 0))
    assert p["status"] == "closed"


@pytest.mark.parametrize("minutes,left_out", [(60, False), (210, False), (211, True), (389, True)])
def test_short_prior_session_is_left_out_only_once_it_cannot_be_compared(minutes, left_out):
    day = date(2026, 11, 30)
    now = _ts(day, 9, 30) + minutes * 60 + 7
    history = _scheduled_history(day, minutes)
    # Even bogus provider bars after the prior close cannot make it comparable.
    history["candles"] += [_candle(_ts(date(2026, 11, 27), 13, 0), 100_000)]
    p, _ = _run(hist=history, quote=_quote(minutes * 150_000), now=now, receipt=now)
    full = ["2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19",
            "2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25"]
    assert (p["status"], p["reason"], p["baseline_errors"]) == ("ready", None, {})
    assert math.isclose(p["rvol"], 1.5) and p["completed_minutes"] == minutes
    assert p["baseline_sessions"] == (["2026-11-12"] + full if left_out else full + ["2026-11-27"])
    assert p["rvol_basis"] == (nv.RVOL_BASIS_SKIPPED if left_out else nv.RVOL_BASIS)


def test_the_replacement_session_is_the_calendars_and_must_have_its_bars():
    day = date(2026, 11, 30)
    now = _ts(day, 13, 1, 7)
    history = _scheduled_history(day, 211)
    kept = [c for c in history["candles"] if datetime.fromtimestamp(c["datetime"] / 1000, ET).date() != date(2026, 11, 12)]
    p, _ = _run(hist=dict(history, candles=kept), quote=_quote(211 * 150_000), now=now, receipt=now)
    assert (p["status"], p["reason"]) == ("coverage_failed", "missing_baseline_session")
    assert p["baseline_errors"] == {"2026-11-12": "missing_baseline_session"}, "no older observed day stands in"
    gone = _ts(date(2026, 11, 12), 12, 0)
    p, _ = _run(hist=dict(history, candles=[c for c in history["candles"] if c["datetime"] / 1000 != gone]),
                quote=_quote(211 * 150_000), now=now, receipt=now)
    assert (p["reason"], p["rvol"]) == ("missing_baseline_minute", None)


def test_christmas_eve_afternoons_from_2026_12_28_to_2027_01_11():
    cal = nv._calendar()
    left_out = [s.key[5:15] for s in cal.sessions[15:] if "2026-12-14" <= s.key[5:15] < "2027-02-01"
                and (s.closes - s.opens).total_seconds() == 390 * 60
                and nv.comparable_sessions(cal, s, 211) != cal.prior_sessions(s.key, 10)]
    assert (left_out[0], left_out[-1], len(left_out)) == ("2026-12-28", "2027-01-11", 10)


def test_too_little_calendar_behind_an_early_close_stays_unavailable(monkeypatch):
    def none(*_):
        raise ValueError("insufficient manifest history")
    monkeypatch.setattr(nv, "comparable_sessions", none)
    day = date(2026, 11, 30)
    now = _ts(day, 13, 1, 7)
    p, _ = _run(hist=_scheduled_history(day, 211), quote=_quote(211 * 150_000), now=now, receipt=now)
    assert (p["status"], p["reason"], p["rvol"]) == ("unavailable", "incomparable_baseline_session", None)
    assert p["baseline_errors"] == {"2026-11-27": "early_close_insufficient_elapsed_minutes"}


def test_missing_expected_session_after_holiday_is_not_substituted():
    day, missing = date(2026, 11, 30), date(2026, 11, 25)
    history = _scheduled_history(day, 60)
    history["candles"] = [c for c in history["candles"]
                          if datetime.fromtimestamp(c["datetime"] / 1000, ET).date() != missing]
    now = _ts(day, 10, 30, 7)
    p, _ = _run(hist=history, now=now, receipt=now)
    assert p["reason"] == "missing_baseline_session"
    assert p["baseline_errors"] == {missing.isoformat(): "missing_baseline_session"}


def test_calendar_start_with_insufficient_expected_history_is_unavailable():
    now = _ts(date(2026, 10, 2), 10, 30)
    p, _ = _run(now=now, receipt=now)
    assert (p["status"], p["reason"]) == ("unavailable", "calendar_unavailable")


@pytest.mark.parametrize("fault", ["missing", "corrupt", "writable", "symlink"])
def test_untrusted_or_unavailable_manifest_cannot_fall_back(tmp_path, monkeypatch, fault):
    manifest = tmp_path / "calendar.json"
    if fault != "missing":
        manifest.write_bytes(nv.CALENDAR_PATH.read_bytes() + (b" " if fault == "corrupt" else b""))
        manifest.chmod(0o666 if fault == "writable" else 0o644)
    if fault == "symlink":
        link = tmp_path / "link"
        link.symlink_to(manifest)
        manifest = link
    monkeypatch.setattr(nv, "CALENDAR_PATH", manifest)
    p, _ = _run()
    assert (p["status"], p["reason"]) == ("unavailable", "calendar_unavailable")
    assert set(p) == READER_FIELDS and p["rvol"] is None


def test_a_calendar_file_corrupted_after_success_is_not_cached(tmp_path, monkeypatch):
    manifest = tmp_path / "calendar.json"
    manifest.write_bytes(nv.CALENDAR_PATH.read_bytes())
    manifest.chmod(0o644)
    monkeypatch.setattr(nv, "CALENDAR_PATH", manifest)
    assert _run()[0]["status"] == "ready"
    manifest.write_bytes(b"{}")
    assert _run()[0]["reason"] == "calendar_unavailable"


@pytest.mark.parametrize("day,hour,reason", [
    (date(2026, 11, 14), 11, "outside_regular_session"),
    (date(2026, 11, 26), 11, "outside_regular_session"),
    (date(2026, 11, 27), 13, "outside_regular_session"),
    (date(2028, 1, 3), 11, "calendar_unavailable"),
    (date(2026, 10, 2), 11, "calendar_unavailable"),
])
def test_runner_calls_no_provider_and_writes_nothing_when_calendar_withholds(monkeypatch, day, hour, reason):
    import scripts.gex_native_volume_snapshot as snap

    def refuse(*args, **kwargs):
        pytest.fail("Provider call or snapshot write happened outside verified session coverage")

    class RefusingClient:
        quotes = price_history = refuse

    now = _ts(day, hour, 0)
    monkeypatch.setattr(snap.time, "time", lambda: now)
    monkeypatch.setattr(snap, "write_private", refuse)
    env, _ = snap.run_once(RefusingClient(), nv.CALENDAR_PATH.parent / "must-not-write.json")
    assert env["payload"]["reason"] == reason


def test_runner_calendar_failure_never_contacts_provider(tmp_path, monkeypatch):
    import scripts.gex_native_volume_snapshot as snap

    class RefusingClient:
        def __getattr__(self, name):
            pytest.fail("Provider called without a verified calendar")

    monkeypatch.setattr(nv, "CALENDAR_PATH", tmp_path / "missing")
    monkeypatch.setattr(snap.time, "time", lambda: NOW)
    env, _ = snap.run_once(RefusingClient(), None)
    assert env["payload"]["reason"] == "calendar_unavailable"


@pytest.mark.parametrize("day", [TODAY, PRIOR[0]])
def test_shifted_second_bars_do_not_satisfy_exact_minute_coverage(day):
    history = _history()
    stamp = int(_ts(day, 9, 45) * 1000)
    for candle in history["candles"]:
        if candle["datetime"] == stamp:
            candle["datetime"] += 1000
    p, _ = _run(hist=history)
    assert p["status"] == "coverage_failed" and p["rvol"] is None


@pytest.mark.parametrize("scenario", ["ready", "missing_session", "short_baseline"])
def test_optional_sibling_gex_reader_compatibility(tmp_path, scenario):
    """Exact deployed-reader integration when an operator supplies its source path."""
    import importlib.util
    from pathlib import Path
    from scripts.gex_native_volume_snapshot import write_private

    reader_path = os.environ.get("GEX_NATIVE_READER")
    if not reader_path:
        pytest.skip("Set GEX_NATIVE_READER to the sibling GEX grid_native_volume.py")
    assert Path(reader_path).is_absolute() and Path(reader_path).is_file()
    spec = importlib.util.spec_from_file_location("gex_native_reader_contract", reader_path)
    reader = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(reader)
    now, receipt = NOW, RECEIPT
    history, quote = _history(), _quote(60 * 150_000)
    if scenario == "missing_session":
        history["candles"] = [c for c in history["candles"]
                              if datetime.fromtimestamp(c["datetime"] / 1000, ET).date() != PRIOR[0]]
    elif scenario == "short_baseline":
        day = date(2026, 11, 30)
        now = receipt = _ts(day, 13, 1, 7)
        history, quote = _scheduled_history(day, 211), _quote(211 * 150_000)
    p, info = nv.compute(history, quote, now=now, receipt_at=receipt)
    directory = tmp_path / "snapshot"
    directory.mkdir(mode=0o700)
    path = directory / "snapshot.json"
    write_private(path, nv.envelope(p, nv.provenance(info["bars"])))
    projected = reader.read_private_snapshot(str(path), now)
    if scenario == "ready" or scenario == "short_baseline" and p["rvol_basis"] in getattr(reader, "RVOL_BASES", ()):
        assert p["calendar_version"] == nv.CALENDAR_VERSION
        assert projected["status"] == "ready", projected
        assert projected["rvol"] == p["rvol"]
    else:
        assert projected["status"] == "unavailable", projected
    assert projected["signal_confirmation"] is False
    assert projected["exact_trade_vwap"] is False


def test_baseline_with_only_later_bars_reports_a_minute_gap():
    history = _history()
    missing = PRIOR[0]
    history["candles"] = [c for c in history["candles"] if
                          not (_ts(missing, 9, 30) <= c["datetime"] / 1000 < _ts(missing, 10, 30))]
    p, _ = _run(hist=history)
    assert (p["status"], p["reason"]) == ("coverage_failed", "missing_baseline_minute")


def test_manifest_symlink_cycle_is_unavailable(tmp_path, monkeypatch):
    path = tmp_path / "cycle"
    path.symlink_to(path)
    monkeypatch.setattr(nv, "CALENDAR_PATH", path)
    assert _run()[0]["reason"] == "calendar_unavailable"


def test_runner_open_session_still_uses_one_quote_and_one_history_call(monkeypatch):
    from types import SimpleNamespace
    import scripts.gex_native_volume_snapshot as snap

    calls = []

    class FakeClient:
        def quotes(self, symbol):
            calls.append(("quotes", symbol))
            return {symbol: SimpleNamespace(total_volume=_quote(60 * 150_000))}

        def price_history(self, symbol, **params):
            calls.append(("history", symbol, params))
            return _history()

    monkeypatch.setattr(snap.time, "time", lambda: NOW)
    env, _ = snap.run_once(FakeClient(), None)
    assert env["payload"]["status"] == "ready"
    assert calls == [("quotes", "SPY"), ("history", "SPY", nv.history_params(NOW))]



# ---------------------------------------------------------------- bars-only VWAP (2026-12-16; quote weighting 11-19..12-16)

def test_the_vwap_is_the_bars_own_whatever_the_quote_counter_did():
    # one minute where the counter jumps 2 M shares the bars never show: the estimate must not move
    hist = _history()
    for i, c in enumerate(c for c in hist["candles"] if c["datetime"] >= int(_ts(TODAY, 9, 30) * 1000)):
        c.update(high=700.3 + i, low=699.7 + i, close=700.1 + i)            # HLC3 = 700 + i + 1/30, 150 000 shares each
    want = 700.0 + 1 / 30 + sum(range(60)) / 60
    quiet = [(_ts(TODAY, 9, 30) + 60 * (i + 1) + 7, 1_000_000 + 176_000 * i) for i in range(59)]
    lumpy = [(t, q + (2_000_000 if i >= 40 else 0)) for i, (t, q) in enumerate(quiet)]
    day, since = _quote(60 * 150_000), _since_open_quote(0.13)      # a counter the gate accepts on either basis
    for samples, quote in (([], day), (quiet, day), (lumpy, day), ([PRE_OPEN] + lumpy, since)):
        pl, info = nv.compute(hist, quote, now=NOW, receipt_at=RECEIPT, quote_samples=samples)
        assert pl["status"] == "ready" and set(pl) == READER_FIELDS
        assert pl["bar_vwap_estimate"] == round(want, 4) and "vwap_weighting" not in info


def test_the_basis_string_is_the_readers_bars_only_one():
    pl, _ = _run()
    assert pl["vwap_basis"] == nv.VWAP_BASIS == "Volume-weighted HLC3 of native one-minute OHLCV; not trade VWAP"
    assert nv.VWAP_BASIS_QUOTE_WEIGHTED != nv.VWAP_BASIS and pl["exact_trade_vwap"] is False


def test_the_runner_keeps_todays_samples_privately_and_reads_them_back(tmp_path, monkeypatch):
    import scripts.gex_native_volume_snapshot as snap
    d = tmp_path / "snap"
    d.mkdir(mode=0o700)
    out = d / "snapshot.json"
    clock = {"t": RECEIPT}

    class Quote:
        def __init__(self, v):
            self.total_volume = v

    class Client:
        n = 0

        def quotes(self, sym):
            Client.n += 1
            return {sym: Quote(_quote(60 * 150_000) + Client.n * 1000)}

        def price_history(self, sym, **kw):
            return _history()

    monkeypatch.setattr(snap.time, "time", lambda: clock["t"])
    snap.run_once(Client(), out)
    clock["t"] += 60
    env, info = snap.run_once(Client(), out)
    path = d / f"quote-samples-{TODAY.isoformat()}.jsonl"
    lines = [json.loads(x) for x in path.read_text().splitlines()]
    assert len(lines) == 2 and lines[1]["q"] - lines[0]["q"] == 1000 and stat.S_IMODE(path.stat().st_mode) == 0o600
    memory = []
    snap.run_once(Client(), None, memory)
    assert len(memory) == 1


# ---------------------------------------------------------------- scope gate since the open (2026-11-19)

PRE_OPEN = (_ts(TODAY, 9, 29, 9), 5_000_000)     # the 09:29:08 run's reading: a large pre-open lump, as on 18 Nov
CUM = 60 * 150_000


def _since_open_quote(gap: float, pre: int = PRE_OPEN[1]) -> int:
    return pre + round(CUM / (1 - gap))


def test_a_pre_open_lump_fails_the_whole_day_gate_without_a_pre_open_sample():
    p, info = nv.compute(_history(), _since_open_quote(0.15), now=NOW, receipt_at=RECEIPT)
    assert (p["status"], p["reason"]) == ("unreconciled", "bars_missing_volume")
    assert info["reconciliation"]["gate_basis"] == "whole_day" and info["reconciliation"]["relative_difference"] > 0.30


def test_the_pre_open_sample_judges_the_volume_since_the_open():
    q = _since_open_quote(0.15)
    p, info = nv.compute(_history(), q, now=NOW, receipt_at=RECEIPT, quote_samples=[PRE_OPEN])
    r = info["reconciliation"]
    assert p["status"] == "ready" and set(p) == READER_FIELDS
    assert r["gate_basis"] == "since_open" and r["scope_gap_band"] == [0.0, 0.30]
    assert math.isclose(r["since_open_difference"], 0.15, abs_tol=1e-5)
    assert math.isclose(r["relative_difference"], (q - CUM) / q, abs_tol=1e-5)    # the log's diff= stays whole-day
    assert r["pre_open_quote_total_volume"] == PRE_OPEN[1]


@pytest.mark.parametrize(("gap", "status", "reason"), [
    (0.02, "ready", None),                                 # Schwab's opening-bar shortfall is small: floor 0
    (0.0, "ready", None),
    (-0.05, "unreconciled", "bars_at_or_above_quote_total"),   # bars above the counter still fail (Yahoo)
    (0.45, "unreconciled", "bars_missing_volume"),
])
def test_the_since_open_band(gap, status, reason):
    p, _ = nv.compute(_history(), _since_open_quote(gap), now=NOW, receipt_at=RECEIPT, quote_samples=[PRE_OPEN])
    assert (p["status"], p["reason"]) == (status, reason)


@pytest.mark.parametrize("sample", [
    (_ts(TODAY, 9, 27, 0), 5_000_000),          # older than PRE_OPEN_MAX_AGE_S
    (_ts(TODAY, 9, 30, 10), 5_000_000),         # the 09:30 run: in session, not pre-open
    (_ts(TODAY, 9, 29, 9), 99_000_000),         # counter above the current one: did not rise
])
def test_an_unusable_pre_open_sample_leaves_the_whole_day_gate(sample):
    q = _quote(CUM, 0.13)
    p, info = nv.compute(_history(), q, now=NOW, receipt_at=RECEIPT, quote_samples=[sample])
    assert p["status"] == "ready" and info["reconciliation"]["gate_basis"] == "whole_day"


def test_pre_open_quote_is_the_latest_valid_sample_in_the_window_before_the_bell():
    session = nv.calendar_window(NOW)[1]
    samples = [(_ts(TODAY, 9, 20, 9), 1), (_ts(TODAY, 9, 28, 30), 4_900_000), PRE_OPEN, (_ts(TODAY, 9, 29, 40), 0),
               (_ts(TODAY, 9, 30, 10), 5_600_000), (_ts(TODAY, 9, 31, 7), 6_000_000)]
    assert nv.pre_open_quote(samples, session) == PRE_OPEN
    assert nv.pre_open_quote([s for s in samples if s[0] >= _ts(TODAY, 9, 30)], session) is None
    assert nv.pre_open_quote([(_ts(TODAY, 9, 27, 59), 5_000_000)], session) is None      # older than PRE_OPEN_MAX_AGE_S


@pytest.mark.parametrize(("hh", "mm", "ss", "expected"), [
    (9, 29, 8, True), (9, 28, 31, True), (9, 28, 29, False), (9, 25, 8, False), (9, 30, 0, False)])
def test_pre_open_session_is_only_the_last_run_before_the_bell(hh, mm, ss, expected):
    assert (nv.pre_open_session(_ts(TODAY, hh, mm, ss)) is not None) is expected


def test_no_pre_open_sample_on_a_closed_day():
    assert nv.pre_open_session(_ts(date(2026, 11, 26), 9, 29, 8)) is None      # Thanksgiving


def test_the_pre_open_run_makes_one_quote_call_and_writes_only_the_sample(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import scripts.gex_native_volume_snapshot as snap

    calls = []

    class Client:
        def quotes(self, symbol):
            calls.append("quotes")
            return {symbol: SimpleNamespace(total_volume=5_000_000)}

        def price_history(self, symbol, **kw):
            pytest.fail("no bars before the bell")

    d = tmp_path / "snap"
    d.mkdir(mode=0o700)
    out = d / "snapshot.json"
    t = _ts(TODAY, 9, 29, 8)
    monkeypatch.setattr(snap.time, "time", lambda: t)
    env, info = snap.run_once(Client(), out)
    assert calls == ["quotes"] and env["payload"]["status"] == "closed" and info["pre_open_sample"] is True
    assert not out.exists()
    path = d / f"quote-samples-{TODAY.isoformat()}.jsonl"
    assert [json.loads(x)["q"] for x in path.read_text().splitlines()] == [5_000_000]
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    calls.clear()
    monkeypatch.setattr(snap.time, "time", lambda: _ts(TODAY, 9, 20, 8))     # an earlier pre-open run: no call
    assert snap.run_once(Client(), out)[1]["pre_open_sample"] is False and calls == []


def test_ready_log_lines_keep_the_form_the_burn_in_jobs_parse(monkeypatch, capsys):
    import re
    import sys
    from types import ModuleType, SimpleNamespace

    import scripts.gex_native_volume_snapshot as snap

    class Client:
        def quotes(self, symbol):
            return {symbol: SimpleNamespace(total_volume=_quote(CUM))}

        def price_history(self, symbol, **kw):
            return _history()

    fake = ModuleType("ingestion.schwab_market")     # the real one loads GRID config (needs the service .env)
    fake.SchwabError, fake.SchwabMarketClient = RuntimeError, Client
    monkeypatch.setitem(sys.modules, "ingestion.schwab_market", fake)
    monkeypatch.setattr(snap.time, "time", lambda: NOW)
    assert snap.main(["--dry-run"]) == 0
    line = capsys.readouterr().out.strip()
    assert re.match(r"^(\S+) ready - bars=(\d+) quote=(\d+) diff=([0-9.]+)$", line), line


# ---------------------------------------------------------------- the typical minute above the scope band (2026-12-16)
# Synthetic sessions shaped like the recorded ones: ordinary minutes where the bars carry about 85 % of the counter's
# rise, and a few minutes where the counter jumps by trades the bars leave out. No provider data.

def _gate_run(block_gap, jumps=None, *, minutes: int = 60, pre_open: bool = True, before_open: int = PRE_OPEN[1]):
    """compute() on ``minutes`` bars of 150 000 shares with one quote sample per minute.

    ``block_gap(i)``: minute i's gap between the counter's rise and its bar. ``jumps``: {minute: extra shares the
    counter gains in that minute and the bars never show}. ``before_open``: the counter at the bell."""
    jumps = jumps or {}
    receipt = _ts(TODAY, 9, 30) + 60 * minutes + 7
    counter, samples = before_open, ([PRE_OPEN] if pre_open else [])
    for i in range(minutes):
        counter += round(150_000 / (1 - block_gap(i))) + jumps.get(i, 0)
        if i < minutes - 1:                                   # the last minute's sample is this run's own quote
            samples.append((_ts(TODAY, 9, 30) + 60 * (i + 1) + 7, counter))
    p, info = nv.compute(_history(today_minutes=minutes), counter, now=receipt + 1.5, receipt_at=receipt,
                         quote_samples=samples)
    return p, info["reconciliation"]


def test_block_gaps_are_the_counters_rise_the_bars_do_not_show():
    session = nv.calendar_window(NOW)[1]
    bars = [(_ts(TODAY, 9, 30 + i), 700.3, 699.7, 700.1, v) for i, v in enumerate((100, 300, 100))]
    samples = [(_ts(TODAY, 9, 30, 10), 4_900), (_ts(TODAY, 9, 31, 7), 5_000), (_ts(TODAY, 9, 32, 7), 5_400),
               (_ts(TODAY, 9, 33, 7), 6_400)]
    assert nv.block_gaps(bars, samples, session) == [None, 0.25, 0.9]     # no base for the first block: not judged
    pre = (_ts(TODAY, 9, 29, 9), 4_000)
    assert nv.block_gaps(bars, [pre] + samples, session) == [0.9, 0.25, 0.9]     # the 09:30:10 sample is not used
    flat = samples[:3] + [(samples[3][0], 5_300)]                     # a counter that did not rise is not judged
    assert nv.block_gaps(bars, flat, session) == [None, 0.25, None]
    assert nv.block_gaps(bars, samples[:2], session) == [None]        # bars no sample has reached join no block
    assert nv.block_gaps(bars, [], session) == []


def test_trades_the_bars_leave_out_do_not_shut_a_reconciling_session():
    # 2026-12-15 in small: three minutes take the since-open gap to 0.35 while every other minute sits at 0.15
    p, r = _gate_run(lambda i: 0.15, {26: 1_100_000, 27: 1_100_000, 40: 1_100_000})
    assert 0.34 < r["since_open_difference"] < 0.36 and r["gate_basis"] == "since_open"
    assert (p["status"], p["reason"]) == ("partial", "cumulative_gap_above_scope_band") and set(p) == READER_FIELDS
    assert p["signal_confirmation"] is False and p["cross_source_reconciled"] is False
    assert p["rvol"] == p["cumulative_shares"] / p["baseline_median_shares"] and p["bar_vwap_estimate"] > 0
    assert r["minute_gate"]["passed"] is True and r["minute_gate"]["blocks_judged"] == 60
    assert math.isclose(r["minute_gate"]["block_gap_median"], 0.15, abs_tol=1e-4)
    assert p["cumulative_shares"] == 60 * 150_000              # the payload still counts only what the bars carry


def test_no_size_of_excluded_trades_shuts_it_while_the_ordinary_minute_reconciles():
    p, r = _gate_run(lambda i: 0.15, {20: 4_000_000, 30: 4_000_000, 40: 4_000_000})
    assert r["since_open_difference"] > 0.55 and p["status"] == "partial" and r["minute_gate"]["passed"] is True


def test_bars_short_in_every_minute_still_fail():
    p, r = _gate_run(lambda i: 0.35)                           # the same cumulative gap, spread over all minutes
    assert (p["status"], p["reason"]) == ("unreconciled", "bars_missing_volume")
    assert r["minute_gate"]["passed"] is False and math.isclose(r["minute_gate"]["block_gap_median"], 0.35, abs_tol=1e-4)


def test_bars_short_in_most_minutes_still_fail():
    p, r = _gate_run(lambda i: 0.50 if i % 2 == 0 or i == 59 else 0.15)     # 31 of 60 minutes at half volume
    assert r["since_open_difference"] > nv.SCOPE_GAP_MAX
    assert (p["status"], p["reason"]) == ("unreconciled", "bars_missing_volume")
    assert r["minute_gate"]["block_gap_median"] > nv.SCOPE_GAP_MAX


def test_jumps_do_not_excuse_bars_above_the_counter_in_ordinary_minutes():
    p, r = _gate_run(lambda i: -0.05, {10: 2_400_000, 30: 2_400_000})      # Yahoo-like minutes plus two jumps
    assert r["since_open_difference"] > nv.SCOPE_GAP_MAX
    assert (p["status"], p["reason"]) == ("unreconciled", "bars_missing_volume")
    assert r["minute_gate"]["block_gap_median"] < 0


def test_too_few_judged_blocks_cannot_excuse_a_gap():
    # only the pre-open sample and this run's quote: one block, nothing to take a median over
    p, info = nv.compute(_history(), _since_open_quote(0.35), now=NOW, receipt_at=RECEIPT, quote_samples=[PRE_OPEN])
    r = info["reconciliation"]
    assert (p["status"], p["reason"]) == ("unreconciled", "bars_missing_volume")
    assert r["minute_gate"]["passed"] is False and r["minute_gate"]["blocks_judged"] == 1
    p, r = _gate_run(lambda i: 0.15, {5: 900_000, 6: 900_000}, minutes=nv.MINUTE_GAP_MIN_BLOCKS - 1)
    assert r["since_open_difference"] > nv.SCOPE_GAP_MAX and p["status"] == "unreconciled"
    p, r = _gate_run(lambda i: 0.15, {5: 900_000, 6: 900_000}, minutes=nv.MINUTE_GAP_MIN_BLOCKS)
    assert r["since_open_difference"] > nv.SCOPE_GAP_MAX and p["status"] == "partial"


def test_the_median_is_over_the_latest_blocks_not_the_session():
    # a clean first 70 minutes do not excuse a latest hour that is short in every minute
    p, r = _gate_run(lambda i: 0.10 if i < 70 else 0.45, minutes=140)
    assert r["since_open_difference"] > nv.SCOPE_GAP_MAX
    assert (p["status"], p["reason"]) == ("unreconciled", "bars_missing_volume")
    assert r["minute_gate"]["blocks_judged"] == nv.MINUTE_GAP_WINDOW_BLOCKS and r["minute_gate"]["block_gap_median"] > 0.44


def test_the_minute_test_also_runs_on_the_whole_day_basis():
    # no usable pre-open sample: the counter's 500 000 pre-market shares stay in the gap, and the floor is 0.05
    p, r = _gate_run(lambda i: 0.15, {26: 1_100_000, 27: 1_100_000, 40: 1_100_000}, pre_open=False, before_open=500_000)
    assert r["gate_basis"] == "whole_day" and r["relative_difference"] > nv.SCOPE_GAP_MAX
    assert p["status"] == "partial" and r["minute_gate"]["passed"] is True and r["minute_gate"]["blocks_judged"] == 59


def test_inside_the_band_the_minute_test_is_not_consulted():
    p, r = _gate_run(lambda i: 0.15, {26: 600_000})
    assert p["status"] == "ready" and r["since_open_difference"] <= nv.SCOPE_GAP_MAX and r["minute_gate"] is None
    _, info = nv.compute(_history(), _since_open_quote(-0.05), now=NOW, receipt_at=RECEIPT, quote_samples=[PRE_OPEN])
    assert info["reconciliation"]["minute_gate"] is None      # the floor is not the minute test's business


def test_a_minute_gate_pass_is_logged_as_partial_with_its_own_line(monkeypatch, capsys):
    import re
    import sys
    from types import ModuleType

    import scripts.gex_native_volume_snapshot as snap

    def run_once(client, out, memory=None):
        receipt = _ts(TODAY, 10, 30, 7)
        counter, samples = PRE_OPEN[1], [PRE_OPEN]
        for i in range(60):
            counter += round(150_000 / 0.85) + (1_100_000 if i in (26, 27, 40) else 0)
            samples.append((_ts(TODAY, 9, 30) + 60 * (i + 1) + 7, counter))
        payload, info = nv.compute(_history(), counter, now=receipt + 1.5, receipt_at=receipt, quote_samples=samples[:-1])
        return nv.envelope(payload, nv.provenance(info["bars"])), info

    fake = ModuleType("ingestion.schwab_market")
    fake.SchwabError, fake.SchwabMarketClient = RuntimeError, object
    monkeypatch.setitem(sys.modules, "ingestion.schwab_market", fake)
    monkeypatch.setattr(snap, "run_once", run_once)
    assert snap.main(["--dry-run"]) == 0
    io = capsys.readouterr()
    assert re.match(r"^(\S+) partial cumulative_gap_above_scope_band bars=(\d+) quote=(\d+) diff=([0-9.]+) since_open=0\.3\d+$", io.out.strip()), io.out
    assert re.match(r"^\S+ minute_gate passed basis=since_open gap=0\.3\d+ block_median=0\.15\d* blocks=60 above=3$", io.err.strip()), io.err


def test_a_nonfinite_weighted_sum_of_finite_bars_is_never_ready():
    # every bar passes the parser's finite check; their volume-weighted sum overflows to infinity
    h = _history()
    for c in h["candles"]:
        if c["datetime"] >= _ts(TODAY, 9, 30) * 1000:
            c["open"] = c["high"] = c["low"] = c["close"] = 1.5e308
    p, info = nv.compute(h, _since_open_quote(0.13), now=NOW, receipt_at=RECEIPT, quote_samples=[PRE_OPEN])
    assert (p["status"], p["reason"]) == ("unavailable", "zero_volume")
    assert p.get("bar_vwap_estimate") is None and p.get("rvol") is None and p.get("cumulative_shares") is None


def test_a_third_of_blocks_mostly_missing_is_refused_though_the_median_reconciles():
    # Review counterexample (Codex, 2026-12-16): 31 ordinary blocks and 29 where the bars show 5 % of the rise.
    # The median is 0.15; the two-thirds rule is what refuses it.
    p, r = _gate_run(lambda i: 0.95 if i % 2 == 1 and i < 58 else 0.15)
    g = r["minute_gate"]
    assert math.isclose(g["block_gap_median"], 0.15, abs_tol=1e-4) and g["blocks_above_block_max"] == 29
    assert g["passed"] is False and (p["status"], p["reason"]) == ("unreconciled", "bars_missing_volume")


def test_a_fifth_of_blocks_holding_excluded_trades_still_passes():
    # the recorded worst hour had 20 % of its blocks above 0.50 (2026-12-15)
    p, r = _gate_run(lambda i: 0.15, {i: 400_000 for i in range(3, 60, 5)})
    g = r["minute_gate"]
    assert g["blocks_above_block_max"] == 12 and g["passed"] is True and p["status"] == "partial"


def test_blocks_that_cannot_be_judged_do_not_stretch_the_window_back():
    # 70 clean minutes, then an hour in which the counter stands still for 45 minutes and is short in the rest:
    # the window is the latest 60 blocks by position, so the clean first hour cannot stand in for it
    session = nv.calendar_window(NOW)[1]
    bars = [(_ts(TODAY, 9, 30) + 60 * i, 700.3, 699.7, 700.1, 100) for i in range(130)]
    counter, samples = 1_000, [(_ts(TODAY, 9, 29, 9), 1_000)]
    for i in range(130):
        counter += 118 if i < 70 else (0 if i < 115 else 250)
        samples.append((_ts(TODAY, 9, 30) + 60 * (i + 1) + 7, counter))
    gaps = nv.block_gaps(bars, samples, session)
    assert len(gaps) == 130 and gaps[70:115] == [None] * 45
    g = nv.minute_gate(gaps)
    assert g["blocks_judged"] == 15 and g["passed"] is False


def test_ready_still_means_the_gap_is_inside_the_band():
    # every status the producer can give, over a spread of jump sizes and ordinary gaps: above the cap, never ready
    for jump in (0, 700_000, 1_100_000, 4_000_000):
        for gap in (0.15, 0.35, -0.05):
            p, r = _gate_run(lambda i: gap, {26: jump, 27: jump, 40: jump} if jump else None)
            above = (r["since_open_difference"] if r["gate_basis"] == "since_open" else r["relative_difference"]) > nv.SCOPE_GAP_MAX
            if above:
                assert (p["status"], p["reason"]) in (("partial", "cumulative_gap_above_scope_band"),
                                                      ("unreconciled", "bars_missing_volume")), (jump, gap, p["status"])
            else:
                assert p["status"] in ("ready", "unreconciled") and r["minute_gate"] is None, (jump, gap, p["status"])


def test_a_reader_that_does_not_name_partial_refuses_it(tmp_path):
    """The sibling gex reader, whichever version: a partial payload is partial to a reader that names it and
    unavailable to one that does not. It is never projected as ready."""
    import importlib.util
    from scripts.gex_native_volume_snapshot import write_private

    reader_path = os.environ.get("GEX_NATIVE_READER")
    if not reader_path:
        pytest.skip("Set GEX_NATIVE_READER to the sibling GEX grid_native_volume.py")
    spec = importlib.util.spec_from_file_location("gex_native_reader_partial", reader_path)
    reader = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(reader)
    receipt = _ts(TODAY, 10, 30, 7)
    counter, samples = PRE_OPEN[1], [PRE_OPEN]
    for i in range(60):
        counter += round(150_000 / 0.85) + (1_100_000 if i in (26, 27, 40) else 0)
        samples.append((_ts(TODAY, 9, 30) + 60 * (i + 1) + 7, counter))
    p, info = nv.compute(_history(), counter, now=receipt + 1.5, receipt_at=receipt, quote_samples=samples[:-1])
    assert p["status"] == "partial"
    directory = tmp_path / "snapshot"
    directory.mkdir(mode=0o700)
    path = directory / "snapshot.json"
    write_private(path, nv.envelope(p, nv.provenance(info["bars"])))
    projected = reader.read_private_snapshot(str(path), receipt + 1.5)
    knows = "partial" in getattr(reader, "STATUSES", ())
    assert projected["status"] == ("partial" if knows else "unavailable"), projected
    assert projected["signal_confirmation"] is False and projected["exact_trade_vwap"] is False
    if not knows:
        assert projected.get("rvol") is None and projected.get("bar_vwap_estimate") is None
