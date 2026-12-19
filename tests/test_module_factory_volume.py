"""Module factory: the volume class (consolidated SPY share counts from one frozen side file).

Seam: saved per-session payloads + the pinned calendar -> ``factory_volume.build_snapshot`` -> a run file naming
the snapshot's sha256 -> factory ledger and report. Plus what the class promises: a refused or incomplete session
is visible and never read; a value is the session's shares over the median of the 20 eligible sessions before it
and nothing later moves it; not known is None, never zero; every time names its own offset, whatever the machine's
time zone; a payload without a retrieval time is refused; a first-received time counts only from the bar's end and
only before the decision; a wrong or missing file is refused before the declaration; a pinned run reads its own
copy.
"""

import hashlib
import json
import os
import shutil
import sqlite3
import statistics
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

import numpy as np
import pytest

from analysis import factory_volume as fv
from analysis import ledger_steered_exploration as lse
from analysis import module_factory as mf
from analysis import module_factory_queue as Q
from tests.test_module_factory_macro import file_ledger, staged_bars, write_run_file, xnys_days

NY = mf.NY
FIRST, LAST = "2023-05-15", "2023-08-31"
HALF = "2023-07-03"  # closes 13:00 ET


def sessions(first=FIRST, last=LAST):
    return {s.key.split(":")[1]: s for s in mf.FactoryCalendar().sessions if first <= s.key.split(":")[1] <= last}


def z(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def bars_for(s, shares=1000, drop=(), seen_after=None):
    """One bar per minute of the session. ``shares``: a number or ``f(hm) -> int``; ``drop``: minutes left out;
    ``seen_after``: seconds after a bar's own minute starts at which it was first received (a live-style stub)."""
    out = []
    for k in range(int((s.closes - s.opens).total_seconds() // 60)):
        t = s.opens + timedelta(minutes=k)
        hm = t.astimezone(NY).strftime("%H:%M")
        if hm in drop:
            continue
        v = shares(hm) if callable(shares) else shares
        bar = {"t": z(t), "o": 400.0, "h": 400.5, "l": 399.5, "c": 400.1, "v": v, "vw": 400.05, "n": 50}
        if seen_after is not None:
            after = seen_after(hm) if callable(seen_after) else seen_after
            bar["first_seen"] = (t + timedelta(seconds=after)).astimezone(timezone.utc).isoformat()
        out.append(bar)
    return out


def write_payload(raw, day, s, bars, *, feed="sip", token=None, fetched="2026-12-18T09:00:00+00:00", request=None):
    request = request or urlencode({"feed": feed, "timeframe": "1Min", "adjustment": "raw", "start": z(s.opens),
                                    "end": z(s.closes - timedelta(seconds=1)), "limit": 1000})
    raw.mkdir(parents=True, exist_ok=True)
    (raw / f"{day}.json").write_text(json.dumps({
        "request": request, "fetched_at": fetched, "pages": 1,
        "payload": {"bars": bars, "next_page_token": token, "symbol": "SPY"}}))


def write_raw(raw, cal, shares=lambda day, hm: 1000, **kw):
    for day, s in cal.items():
        write_payload(raw, day, s, bars_for(s, lambda hm, d=day: shares(d, hm), **kw))


def snapshot(tmp_path, raw, name="volume.db", first=FIRST, last=LAST):
    out = tmp_path / name
    return out, fv.build_snapshot(raw, out, first=first, last=last)


def expected(cal, shares, day, t="15:00", lag=1, skip=()):
    """The feature worked out the long way: this day's shares over the median of the 20 eligible days before."""
    last = (datetime.fromisoformat(f"2000-01-01T{t}") - timedelta(minutes=lag)).strftime("%H:%M")

    def total(d):
        s = cal[d]
        if d in skip or s.closes.astimezone(NY).strftime("%H:%M") <= t:
            return None
        minutes = [(s.opens + timedelta(minutes=k)).astimezone(NY).strftime("%H:%M") for k in range(390)]
        return float(sum(shares(d, m) for m in minutes if m <= last))

    now = total(day)
    earlier = [x for d in sorted(cal) if d < day and (x := total(d)) is not None][-fv.BASELINE_SESSIONS:]
    return None if now is None or len(earlier) < fv.BASELINE_SESSIONS else now / statistics.median(earlier)


# --- the builder: what it keeps, what it refuses, visibly ---------------------------------------------------------


def test_the_builder_keeps_provenance_and_shows_every_session_it_cannot_use(tmp_path):
    cal, raw = sessions(), tmp_path / "raw"
    days = [d for d in sorted(cal) if d != HALF]
    gap, dup, outside, unsaved, zero, iex, paged, late_gap = days[5:13]
    for day, s in cal.items():
        if day == unsaved:
            continue
        bars = bars_for(s, drop=("09:52", "09:53", "09:54", "09:55") if day == gap else ("15:30",) if day == late_gap else ())
        if day == dup:
            bars.insert(7, dict(bars[7]))
        if day == outside:
            bars.append({**bars[-1], "t": z(s.closes)})
        if day == zero:
            bars[40]["v"] = 0
        write_payload(raw, day, s, bars, feed="iex" if day == iex else "sip", token="more" if day == paged else None)
    path, meta = snapshot(tmp_path, raw)

    refused = {dup: "duplicate_minutes", outside: "bar_outside_session", unsaved: "not_pulled",
               zero: "non_positive_shares", iex: "wrong_request", paged: "pages_left"}
    assert meta["schema"] == "factory-volume/1" and meta["sessions"] == len(cal)
    assert meta["sessions_by_status"] == {"ok": len(cal) - 6, **{v: 1 for v in refused.values()}}
    assert meta["sessions_with_absent_minutes"] == {gap: ["09:52", "09:53", "09:54", "09:55"], late_gap: ["15:30"]}
    assert meta["calendar"] == mf.FactoryCalendar().version and meta["request_terms"]["feed"] == "sip"
    assert meta["retrieved"] == {"first": "2026-12-18T09:00:00+00:00", "last": "2026-12-18T09:00:00+00:00"}
    assert meta["minutes_with_first_seen"] == 0 and "development history only" in meta["vintage"]

    con = sqlite3.connect(path)
    rows = {r[0]: r for r in con.execute("select * from sessions")}
    kept = dict(con.execute("select day, count(*) from minutes group by day"))
    con.close()
    for day, s in cal.items():
        _, opens, closes, o_hm, c_hm, want, status, sha, fetched, request, start, end, n, missing = rows[day]
        assert (opens, closes, o_hm) == (z(s.opens), z(s.closes), "09:30") and status == refused.get(day, "ok")
        assert want == (210 if day == HALF else 390) and c_hm == ("13:00" if day == HALF else "16:00")
        if day == unsaved:
            assert sha is None and request is None and day not in kept
            continue
        assert sha == hashlib.sha256((raw / f"{day}.json").read_bytes()).hexdigest() and fetched
        assert (start, end) == (z(s.opens), z(s.closes - timedelta(seconds=1))) and "adjustment=raw" in request
        assert (day in kept) == (status == "ok")                         # a refused session keeps no minute at all
    assert kept[gap] == 386 and kept[late_gap] == 389 and kept[HALF] == 210

    inputs = fv.VolumeInputs(fv.VolumeSnapshot(path), calendar_version=meta["calendar"])
    assert inputs.shares(gap, "15:00", 1) == "missing_minutes" and inputs.shares(gap, "15:00", 2) == "missing_minutes"
    assert inputs.shares(late_gap, "15:00", 1) == 330_000.0             # the absent minute is after the last one read
    assert inputs.shares(HALF, "15:00", 1) == "closed_by_cutoff" and inputs.shares(HALF, "13:00", 1) == "closed_by_cutoff"
    assert inputs.shares(HALF, "12:00", 1) == 150_000.0                  # still open at noon
    assert inputs.shares("2023-09-01", "15:00", 1) == "not_in_snapshot"
    for day in refused:
        assert inputs.shares(day, "15:00", 1) == "session_refused"
    for day in cal:
        got = inputs.features_at(day, "15:00", ("CVRDAY", "CVRDAY_LAG1"))
        if day in refused or day in (gap, HALF):
            assert got == {"CVRDAY": None, "CVRDAY_LAG1": None}          # not known is None, never zero
    cov = inputs.coverage()
    assert cov["sessions_refused_by_reason"] == {v: 2 for v in refused.values()}      # once per feature
    c = cov["features"]["CVRDAY"]
    assert (c["session_refused"], c["missing_minutes"], c["closed_by_cutoff"], c["history"]) == (6, 1, 1, 20)
    assert c["decisions"] == len(cal) == sum(c[k] for k in fv.COUNTS if k != "decisions")
    assert c["value"] == len(cal) - 28 and cov["baseline_sessions"] == 20

    counted = fv.eligibility(fv.VolumeSnapshot(path))
    assert counted["overlap"] == {"both": len(cal) - 28, "CVRDAY_only": 0, "CVRDAY_LAG1_only": 0, "neither": 28}
    assert counted["features"]["CVRDAY"]["with_baseline"] == len(cal) - 28
    assert counted["features"]["CVRDAY_LAG1"]["no_value_by_reason"] == {
        "history": 20, "closed_by_cutoff": 1, "missing_minutes": 1, "session_refused": 6}
    assert fv.main(["counts", "--snapshot", str(path)]) == 0

    with pytest.raises(fv.VolumeDataError, match="another session calendar"):
        fv.VolumeInputs(fv.VolumeSnapshot(path), calendar_version="some other calendar")
    with pytest.raises(fv.VolumeDataError, match="holdout refused"):
        fv.build_snapshot(raw, tmp_path / "early.db", first="2022-11-11", last=LAST)
    (raw / "2023-07-04.json").write_text("{}")                           # not a session of the window
    with pytest.raises(fv.VolumeDataError, match="not sessions"):
        fv.build_snapshot(raw, tmp_path / "stray.db", first=FIRST, last=LAST)
    changed = tmp_path / "changed.db"
    shutil.copyfile(path, changed)
    con = sqlite3.connect(changed)
    con.execute("update minutes set shares = shares + 1 where day = ? and hm = '10:00'", (days[0],))
    con.commit()
    con.close()
    with pytest.raises(fv.VolumeDataError, match="content_sha256"):
        fv.VolumeSnapshot(changed)


# --- the value: this session over the 20 eligible ones before it; nothing later moves it ---------------------------


def shares_of(cal, seed=3):
    """Shares per (day, minute): a level per day, a busy last minute before 15:00 on some days."""
    rng = np.random.default_rng(seed)
    level = {d: int(800 + 600 * rng.random()) for d in sorted(cal)}
    busy = {d for d in sorted(cal) if rng.random() < 0.3}
    return lambda day, hm: level[day] * (9 if hm == "14:59" and day in busy else 1)


def test_a_value_is_the_days_shares_over_the_20_eligible_days_before_and_nothing_later_changes_it(tmp_path):
    cal = sessions()
    shares, days = shares_of(cal), sorted(cal)
    gap = days[30]
    write_raw(tmp_path / "raw", cal, shares)
    s = cal[gap]
    write_payload(tmp_path / "raw", gap, s, bars_for(s, lambda hm: shares(gap, hm), drop=("11:11",)))
    path, _ = snapshot(tmp_path, tmp_path / "raw")
    inputs = fv.VolumeInputs(fv.VolumeSnapshot(path))
    got = {d: inputs.features_at(d, "15:00", ("CVRDAY", "CVRDAY_LAG1")) for d in days}
    seen = 0
    for d in days:
        for f, lag in fv.FEATURES.items():
            want = expected(cal, shares, d, lag=lag, skip=(gap,))
            assert (got[d][f] is None) == (want is None) and (want is None or got[d][f] == pytest.approx(want, rel=1e-12))
            seen += want is not None
    assert seen > 60 and got[gap] == {"CVRDAY": None, "CVRDAY_LAG1": None}
    assert all(v is None for v in got[days[19]].values()) and got[days[20]]["CVRDAY"] is not None   # 20 earlier days
    assert any(abs(got[d]["CVRDAY"] - got[d]["CVRDAY_LAG1"]) > 0.01 for d in days if got[d]["CVRDAY"] is not None)
    assert got[HALF] == {"CVRDAY": None, "CVRDAY_LAG1": None}
    at_noon = fv.VolumeInputs(fv.VolumeSnapshot(path)).features_at(HALF, "12:00", ("CVRDAY",))["CVRDAY"]
    assert at_noon == pytest.approx(expected(cal, shares, HALF, t="12:00"), rel=1e-12) and at_noon > 0

    # every bar at or after 15:00 on the day, the day's own shares, and every later day: none of it reaches back
    day = days[45]
    later = tmp_path / "later"
    for d, sess in cal.items():
        if d == gap:
            write_payload(later, d, sess, bars_for(sess, lambda hm: shares(gap, hm), drop=("11:11",)))
        elif d < day:
            write_payload(later, d, sess, bars_for(sess, lambda hm, d=d: shares(d, hm)))
        elif d == day:
            write_payload(later, d, sess, bars_for(sess, lambda hm: shares(day, hm) * (1 if hm < "15:00" else 77)))
        else:
            write_payload(later, d, sess, bars_for(sess, 5))
    path2, _ = snapshot(tmp_path, later, "later.db")
    again = fv.VolumeInputs(fv.VolumeSnapshot(path2))
    for d in days:
        if d <= day:
            assert again.features_at(d, "15:00", ("CVRDAY", "CVRDAY_LAG1")) == got[d]
    doubled = tmp_path / "doubled"
    for d, sess in cal.items():
        write_payload(doubled, d, sess, bars_for(sess, lambda hm, d=d: shares(d, hm) * (2 if d == day else 1),
                                                 drop=("11:11",) if d == gap else ()))
    path3, _ = snapshot(tmp_path, doubled, "doubled.db")
    twice = fv.VolumeInputs(fv.VolumeSnapshot(path3)).features_at(day, "15:00", ("CVRDAY",))["CVRDAY"]
    assert twice == pytest.approx(2 * got[day]["CVRDAY"], rel=1e-12)     # the day is not in its own baseline


def test_a_first_received_time_counts_from_the_bars_end_and_only_before_the_decision(tmp_path):
    """A live-style capture: every bar is first received a millisecond after its minute ends, so the bar stamped
    14:59 arrives at 15:00:00.001 and the bar stamped 14:58 at 14:59:00.001. At 15:00 the feature through 14:59
    is not known and the one through 14:58 is. A receipt before the bar's own minute ended is not a receipt of
    the finished bar: an invalid witness, a different thing from a late one and from a missing minute."""
    cal = sessions(FIRST, "2023-06-30")
    days = sorted(cal)
    early_59, exact, early_58, plain = days[24], days[25], days[26], days[27]

    def seen(day):
        if day == early_59:                                              # 14:59 "received" at 14:59:59
            return lambda hm: 59 if hm == "14:59" else 60.001
        if day == exact:                                                 # 14:59 received at 15:00:00 exactly
            return lambda hm: 60 if hm == "14:59" else 60.001
        if day == early_58:                                              # 14:58 "received" at 14:58:59.999
            return lambda hm: 59.999 if hm == "14:58" else 60.001
        return 60.001

    for day, s in cal.items():
        write_payload(tmp_path / "raw", day, s, bars_for(s, 1000, seen_after=seen(day)))
    path, meta = snapshot(tmp_path, tmp_path / "raw", last="2023-06-30")
    assert meta["minutes_with_first_seen"] == meta["minutes"] > 0 and meta["sessions_by_status"] == {"ok": len(days)}
    inputs = fv.VolumeInputs(fv.VolumeSnapshot(path))
    got = {d: inputs.features_at(d, "15:00", ("CVRDAY", "CVRDAY_LAG1")) for d in days}

    assert all(got[d]["CVRDAY"] is None for d in days)                   # the 14:59 bar was never in hand at 15:00
    assert inputs.shares(early_59, "15:00", 1) == "first_seen_before_bar_end"        # 14:59:59: invalid
    assert inputs.shares(exact, "15:00", 1) == "first_seen_after_cutoff"             # 15:00:00: at T is not before T
    assert inputs.shares(plain, "15:00", 1) == "first_seen_after_cutoff"             # 15:00:00.001: unavailable
    c = inputs.counts["CVRDAY"]
    assert (c["first_seen_before_bar_end"], c["first_seen_after_cutoff"]) == (2, len(days) - 2)
    assert (c["missing_minutes"], c["value"], c["history"], c["session_refused"]) == (0, 0, 0, 0)

    assert inputs.shares(plain, "15:00", 2) == 329_000.0                 # 14:58 received 14:59:00.001: in hand
    assert got[plain]["CVRDAY_LAG1"] == pytest.approx(1.0) and got[exact]["CVRDAY_LAG1"] == pytest.approx(1.0)
    assert got[early_59]["CVRDAY_LAG1"] == pytest.approx(1.0)            # its 14:59 bar is not read through 14:58
    assert inputs.shares(early_58, "15:00", 2) == "first_seen_before_bar_end" and got[early_58]["CVRDAY_LAG1"] is None
    c = inputs.counts["CVRDAY_LAG1"]
    assert (c["first_seen_before_bar_end"], c["first_seen_after_cutoff"], c["missing_minutes"]) == (1, 0, 0)
    assert (c["history"], c["value"]) == (20, len(days) - 21)

    # a minute later the 14:59 bar has arrived; the invalid witness stays invalid; the 15:00 bar is the late one
    assert inputs.shares(plain, "15:01", 2) == 330_000.0 and inputs.shares(exact, "15:01", 2) == 330_000.0
    assert inputs.shares(early_59, "15:01", 2) == "first_seen_before_bar_end"
    assert inputs.shares(plain, "15:01", 1) == "first_seen_after_cutoff"
    assert "first_seen_before_bar_end" in fv.COUNTS and "before its minute's end" in inputs.coverage()["pit"]["not_known"]


def test_every_time_names_its_offset_and_a_payload_without_provenance_is_refused(tmp_path, monkeypatch):
    cal = sessions(FIRST, "2023-05-26")
    days = sorted(cal)
    good = days[0]

    def naive(moment):                                                   # the same instant, written without an offset
        return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    def build(name):
        raw = tmp_path / name
        want = {}
        for i, (day, s) in enumerate(cal.items()):
            bars, kw = bars_for(s), {}
            terms = {"feed": "sip", "timeframe": "1Min", "adjustment": "raw", "start": z(s.opens),
                     "end": z(s.closes - timedelta(seconds=1)), "limit": 1000}
            if i == 1:                                                   # bar times without an offset
                bars = [{**b, "t": b["t"][:-1]} for b in bars]
                want[day] = "bad_timestamp"
            elif i == 2:                                                 # the request's window without an offset
                kw["request"] = urlencode({**terms, "start": naive(s.opens), "end": naive(s.closes - timedelta(seconds=1))})
                want[day] = "wrong_request"
            elif i == 3:                                                 # no retrieval time
                kw["fetched"] = None
                want[day] = "bad_provenance"
            elif i == 4:                                                 # a retrieval time without an offset
                kw["fetched"] = "2026-12-18T09:00:00"
                want[day] = "bad_provenance"
            elif i == 5:                                                 # not a time
                kw["fetched"] = "yesterday"
                want[day] = "bad_provenance"
            elif i == 6:                                                 # retrieved while the session was open
                kw["fetched"] = z(s.closes - timedelta(minutes=30))
                want[day] = "bad_provenance"
            elif i == 7:                                                 # the feed named twice, two answers
                kw["request"] = urlencode(terms) + "&feed=iex"
                want[day] = "wrong_request"
            elif i == 8:                                                 # the other order: the first is not chosen
                kw["request"] = "feed=iex&" + urlencode(terms)
                want[day] = "wrong_request"
            elif i == 9:                                                 # a first-received time on some bars only
                bars[10]["first_seen"] = "2023-06-01T00:00:00+00:00"
                want[day] = "bad_provenance"
            else:
                want[day] = "ok"
            write_payload(raw, day, s, bars, **kw)
        return raw, want

    original = os.environ.get("TZ")
    digests = set()
    try:
        for zone in ("UTC", "America/New_York", "Asia/Tokyo"):
            monkeypatch.setenv("TZ", zone)
            time.tzset()
            raw, want = build(f"raw-{zone.replace('/', '-')}")
            path, meta = snapshot(tmp_path, raw, f"{zone.replace('/', '-')}.db", last="2023-05-26")
            con = sqlite3.connect(path)
            status = dict(con.execute("select day, status from sessions"))
            kept = dict(con.execute("select day, count(*) from minutes group by day"))
            con.close()
            assert status == want and len(want) == 10 and set(kept) == {good}      # a refused session keeps no minute
            assert meta["sessions_by_status"] == {"bad_provenance": 5, "bad_timestamp": 1, "ok": 1, "wrong_request": 3}
            assert meta["retrieved"] == {"first": "2026-12-18T09:00:00+00:00", "last": "2026-12-18T09:00:00+00:00"}
            inputs = fv.VolumeInputs(fv.VolumeSnapshot(path))
            assert inputs.shares(good, "15:00", 1) == 330_000.0
            for day in days[1:]:
                assert inputs.features_at(day, "15:00", ("CVRDAY",)) == {"CVRDAY": None}
            assert inputs.refused == {"bad_provenance": 5, "bad_timestamp": 1, "wrong_request": 3}   # the loss shows
            assert inputs.counts["CVRDAY"]["session_refused"] == 9
            digests.add(meta["content_sha256"])
    finally:
        monkeypatch.undo()
        if original is None:
            os.environ.pop("TZ", None)
        time.tzset()
    assert len(digests) == 1                                             # the machine's time zone changes nothing

    s = cal[good]
    for stamp, ok in (("2026-12-18T09:00:00.619291+00:00", True), ("2026-12-18T09:00:00.61929Z", True),
                      ("2026-12-18T04:00:00.1234567-05:00", True), ("2026-12-18T09:00:00.5", False), (17, False)):
        doc = json.dumps({"request": urlencode({"feed": "sip", "timeframe": "1Min", "adjustment": "raw",
                                                "start": z(s.opens), "end": z(s.closes - timedelta(seconds=1))}),
                          "fetched_at": stamp, "payload": {"bars": bars_for(s), "next_page_token": None, "symbol": "SPY"}})
        assert fv.read_payload(doc.encode(), s.opens, s.closes)["status"] == ("ok" if ok else "bad_provenance"), stamp
    bad = bars_for(s)
    bad[3]["first_seen"] = "2023-05-15T13:34:00.001"                     # a receipt time without an offset
    doc = json.dumps({"request": urlencode({"feed": "sip", "timeframe": "1Min", "adjustment": "raw", "start": z(s.opens),
                                            "end": z(s.closes - timedelta(seconds=1))}),
                      "fetched_at": "2026-12-18T09:00:00Z", "payload": {"bars": bad, "next_page_token": None, "symbol": "SPY"}})
    assert fv.read_payload(doc.encode(), s.opens, s.closes)["status"] == "bad_timestamp"

    # a snapshot whose readable session lost its retrieval time is refused by the reader too
    path = tmp_path / "UTC.db"
    stripped = tmp_path / "stripped.db"
    shutil.copyfile(path, stripped)
    con = sqlite3.connect(stripped)
    con.execute("update sessions set fetched_at = '2026-12-18T09:00:00' where day = ?", (good,))
    rows = con.execute("select * from sessions order by day").fetchall()
    con.execute("update meta set value = ? where key = 'content_sha256'",
                (json.dumps(fv.content_digest(rows, con.execute("select * from minutes order by day, hm").fetchall())),))
    con.commit()
    con.close()
    with pytest.raises(fv.VolumeDataError, match="retrieval or receipt time"):
        fv.VolumeSnapshot(stripped)


# --- the run: declared, ranked, ledgered; a wrong or missing file is refused first --------------------------------


def volume_fixture(tmp_path, first="2023-01-03", last="2023-12-29", hot=0.25, seed=7):
    """Staged SPY bars that drift up over 14:00..14:59 on the days whose volume since the open runs three times
    the usual, and the payloads that say so."""
    days = xnys_days(first, last)
    cal = sessions(first, last)
    rng = np.random.default_rng(seed)
    busy = {d for d in days if rng.random() < hot}
    data = staged_bars(tmp_path, days, drift_days=sorted(busy), plant=2.0)
    write_raw(tmp_path / "raw", cal, lambda day, hm: 3000 if day in busy else 1000)
    path, meta = snapshot(tmp_path, tmp_path / "raw", first=first, last=last)
    return days, data, path, meta


def body_for(days, snap, **over):
    return {"run_id": "factory-volume-test", "first_session": days[0], "last_session": days[-1],
            "decision_times": ["13:30", "14:00"], "horizons": ["30m", "60m"], "features": ["CVRDAY"],
            "z_thresholds": [1.0], "class_shares": {"volume": 1.0}, "perms": 299, "seed": 5, "z_history": 20,
            "volume_sha256": mf.sha256_file(snap) if snap.exists() else "0" * 64, **over}


def test_a_volume_run_ranks_and_ledgers(tmp_path):
    days, data, snap, meta = volume_fixture(tmp_path)
    body = body_for(days, snap)
    lp, ap = file_ledger(tmp_path)
    rep = mf.run(write_run_file(tmp_path, body), data, lse.Ledger(lp, anchor=ap), tmp_path / "out",
                 volume_snapshot=snap)
    spec = mf.RunFile.from_dict(body)
    assert rep["trial_count"] == 4 * 4 == spec.trial_count() and spec.symbols() == ("SPY",)
    top = rep["ranking"][0]
    assert top["family"] == "SPY|change|14:00+60m" and top["feature"] == "CVRDAY|z>=1|long" and top["selected"]
    assert top["class"] == "volume" and rep["classes"]["volume"]["modules"] == 16
    spec_text = rep["feature_specs"]["CVRDAY"]
    assert spec_text["measurement"].startswith("measurement-unqualified") and "T-1" in spec_text["definition"]
    assert "not a contemporaneous witness" in spec_text["timing"] and spec_text["live_source"].startswith("none yet")
    vol = rep["coverage"]["volume"]
    assert vol["snapshot"]["content_sha256"] == meta["content_sha256"] and vol["snapshot"]["schema"] == "factory-volume/1"
    c = vol["features"]["CVRDAY"]
    assert c["decisions"] == sum(c[k] for k in fv.COUNTS if k != "decisions") and c["value"] > 400
    md = (tmp_path / "out" / "report.md").read_text()
    assert "Volume class: snapshot factory-volume/1" in md and "| volume feature | decisions |" in md
    summary = lse.summarize(lse.Ledger(lp, anchor=ap))
    assert (summary["runs_declared"], summary["runs_recorded"], summary["run_open"]) == (1, 1, None)
    declared = lse.Ledger(lp, anchor=ap).of_kind(lse.FACTORY_DECLARED)[0]
    assert declared["run_file"]["volume_sha256"] == mf.sha256_file(snap)


def test_a_wrong_or_missing_volume_file_is_refused_before_the_declaration(tmp_path, monkeypatch):
    days, data, snap, _ = volume_fixture(tmp_path, last="2023-04-28")
    other = tmp_path / "other.db"
    con = sqlite3.connect(other)                                         # some other file: not the pinned bytes
    con.execute("create table meta (key text primary key, value text not null)")
    con.commit()
    con.close()
    body = body_for(days, snap)
    stage = mf.check_data(data)[1]
    lp, ap = file_ledger(tmp_path)
    before = (lp.read_bytes(), ap.read_bytes())
    rf = write_run_file(tmp_path, body)
    for pinned in (None, stage):
        for wrong in (other, tmp_path / "no-such-file.db"):
            with pytest.raises(mf.RunFileError, match="volume_sha256"):
                mf.run(rf, data, lse.Ledger(lp, anchor=ap), tmp_path / "out", volume_snapshot=wrong,
                       expected_manifest_sha256=pinned)
        with pytest.raises(mf.RunFileError, match="passed with, and only with"):
            mf.run(rf, data, lse.Ledger(lp, anchor=ap), tmp_path / "out", expected_manifest_sha256=pinned)
    with pytest.raises(mf.RunFileError, match="passed with, and only with"):          # a file nobody asked for
        mf.run(write_run_file(tmp_path, {**body, "run_id": "no-volume", "features": ["F1"], "class_shares": None,
                                         "volume_sha256": None}),
               data, lse.Ledger(lp, anchor=ap), tmp_path / "out", volume_snapshot=snap)
    assert (lp.read_bytes(), ap.read_bytes()) == before and not (tmp_path / "out").exists()   # nothing was declared
    assert not list(tmp_path.glob(".out.stage-*"))

    # a pinned run reads its own checked copy of the file and nothing else
    seen = []
    real = fv.VolumeSnapshot
    monkeypatch.setattr(fv, "VolumeSnapshot", lambda path: (seen.append(path), real(path))[1])
    mf.run(rf, data, lse.Ledger(lp, anchor=ap), tmp_path / "out", volume_snapshot=snap, expected_manifest_sha256=stage)
    assert len(seen) == 1 and seen[0] != snap and seen[0].name == "volume" and ".out.stage-" in seen[0].parent.name
    assert not list(tmp_path.glob(".out.stage-*"))
    summary = lse.summarize(lse.Ledger(lp, anchor=ap))
    assert (summary["runs_declared"], summary["runs_recorded"], summary["runs_abandoned"]) == (1, 1, 0)


def test_run_file_guards_and_the_queue_for_the_volume_class(tmp_path):
    days = xnys_days("2023-01-03", "2023-02-28")
    snap = tmp_path / "x.db"
    snap.write_bytes(b"x")
    ok = body_for(days, snap, features=["CVRDAY", "CVRDAY_LAG1"])
    spec = mf.RunFile.from_dict(ok)
    assert spec.class_counts() == {"volume": 32} and spec.volume_sha256 and spec.macro_sha256 is None
    assert "CVRDAY_LAG1|z<=1|short" in spec.modules() and mf.module_class("CVRDAY_LAG1|z>=1|long") == "volume"
    for over in ({"volume_sha256": None}, {"volume_sha256": "ab"}, {"volume_sha256": "G" * 64},
                 {"features": ["F1"], "class_shares": None}):
        with pytest.raises(mf.RunFileError, match="volume_sha256"):
            mf.RunFile.from_dict({**ok, **over})
    assert set(mf.VOLUME_SPECS) == set(fv.FEATURES) and "volume" in mf.CLASSES
    assert not set(mf.VOLUME_SPECS) & (set(mf.SPECS) | set(mf.TAPE_SPECS) | set(mf.MACRO_SPECS) | set(mf.OPTIONS_SPECS))
    for f, s in mf.VOLUME_SPECS.items():                                 # no name the module grammar could misread
        assert not set("|&") & set(f) and not f.endswith("_shift30") and s["symbols"] == ()
        assert "unqualified" in mf.REGISTRY[f]["measurement"]            # the real queue's test keeps such an entry out

    # the queue hands the file to the entry that names it, and to no other
    q = {"schema": Q.SCHEMA, "batch": {"max_queued_entries": 1, "max_queued_modules": 64},
         "defaults": {"first_session": days[0], "last_session": days[-1], "decision_times": ["14:00"],
                      "horizons": ["60m"], "z_thresholds": [1.0]},
         "entries": [{"id": "volume-idea", "version": 1, "status": "queued", "idea": "an idea", "source": "a test",
                      "differs_from": "nothing earlier", "overlaps": [], "features": ["CVRDAY"],
                      "volume_sha256": "a" * 64}]}
    parsed = Q.parse_queue(json.dumps(q))
    assert Q.run_file(parsed, parsed["entries"][0])["volume_sha256"] == "a" * 64
    calls = {}
    real = mf.run

    def fake(rf, data_dir, ledger, out, **kw):
        calls.update(kw)
        return {"run_id": "x"}

    lp, ap = file_ledger(tmp_path)
    try:
        mf.run = fake
        with pytest.raises(Q.QueueError, match="frozen side input"):
            Q.run_entry(parsed, parsed["entries"][0], tmp_path, lse.Ledger(lp, anchor=ap), tmp_path / "runs")
        assert not calls
        Q.run_entry(parsed, parsed["entries"][0], tmp_path, lse.Ledger(lp, anchor=ap), tmp_path / "runs",
                    volume_snapshot=snap, macro_snapshot=snap)
    finally:
        mf.run = real
    assert calls["volume_snapshot"] == snap and calls["macro_snapshot"] is None and calls["oi_archive"] is None
    script = (Q.ROOT / "scripts" / "module_factory_queue_nightly.sh").read_text()
    assert '[[ -n "${FACTORY_VOLUME:-}" ]] && args+=(--volume "${FACTORY_VOLUME}")' in script
