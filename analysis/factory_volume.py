"""Module factory: the consolidated-volume adapter (SPY 1-minute share counts, development history).

The staged research bars carry one venue's volume, a drifting fraction of the consolidated tape, so the tape class
waits on a qualified volume history. This adapter is that history's reader. Its input is one frozen, hash-pinned
side file (``volume_sha256`` in the run file, ``--volume FILE`` on the run command), built offline by
:func:`build_snapshot` from saved per-session payloads of a provider's historical consolidated 1-minute bars
(one JSON file per session day) and the pinned factory calendar. Nothing here fetches anything.

What a snapshot keeps, per calendar session: when the payload was retrieved, the sha256 of its bytes, the request
as sent (feed, bar size, adjustment, start, end), the session's open and close, the number of minutes the session
has, the exact minutes that are absent, and for every bar its share count. The bar's volume-weighted price and
trade count are kept beside it for validation only; no feature reads them. The staged bars' own volume is never
read here and never mixed in.

Nothing is filled. A payload that does not match its request, has pages left, repeats a minute, is out of order,
holds a bar outside its session, or holds a bar without a positive whole share count is recorded with that reason
and none of its minutes are kept: the session can never be read. So is a payload without a retrieval time taken
after the session's close (``bad_provenance``), and one with a bar time that cannot be read (``bad_timestamp``).
Every time in a payload must carry its own UTC offset: a time without one is refused, never read in the time zone
of the machine. A request that names a field twice is refused. A session no payload was saved for is recorded as
such. An absent minute stays absent.

The features (fixed here, never in a run file). At a decision time T on session D:

* ``CVRDAY``: shares from the session's open through the bar stamped T-1, divided by the median of the same
  quantity over the :data:`BASELINE_SESSIONS` eligible sessions before D, each read at the same clock.
* ``CVRDAY_LAG1``: the same through the bar stamped T-2 (14:58 for a 15:00 decision).

A session is eligible at T when it is still open at T and holds every minute from its open through the last minute
the feature reads. A session that closed by T, a session with an absent minute in that span, and a refused session
are not eligible; the reason is counted. A feature with fewer than :data:`BASELINE_SESSIONS` eligible earlier
sessions is not known. Not known is ``None``, never zero, and a module does not fire on it. The baseline holds
earlier sessions only, and only minutes at or before the feature's last minute are ever read, so a later bar of
the same day, or any later day, cannot change a value.

Compared with the tape class's ``VRDAY`` (same form: shares since the open over the median of earlier sessions at
the same clock): the shares are the consolidated tape's, not one venue's; the baseline is the snapshot's eligible
sessions before D, whichever sessions the run itself reached, where ``VRDAY`` keeps the sessions the run reached;
and the baseline length is fixed at :data:`BASELINE_SESSIONS` where ``VRDAY`` reads ``tape_history``.

Timing: development history only.

* The snapshot is the provider's finalized series as it was served on the retrieval date. It includes whatever late
  reports and corrections the provider applied after each session. What a caller would have received during the
  session is not recorded.
* A minute bar is complete only after its minute ends, and a provider's stream sends it later still: the bar
  stamped 14:59 is first sent just after 15:00:00 and may be sent again, corrected, some seconds later. So
  ``CVRDAY`` at 15:00 is not something a trader could have held at 15:00:00. ``CVRDAY_LAG1`` reads through 14:58, a
  bar first sent just after 14:59:00; it is the conservative form. It is still the finalized bar, so it is not a
  witness either.
* Before any claim about what was known at exactly T, a live recorder would have to store, for every minute, the
  time each version of the bar was first received (to the second) and every later version with its own time. The
  value at T is then the sum, over the minutes read, of the last version received strictly before T, and it is
  compared with the finalized series minute by minute. Later versions are not modelled here: one row per minute.
* A payload may carry a first-received time per bar (``first_seen``), on every bar or on none. Without it the
  payload is finalized development data and the bars are read as they are. With it, a bar counts for a decision
  at T only when it was received at or after its own minute's end and strictly before T. A receipt before the
  minute ended cannot be a receipt of the finished bar: the witness is invalid and the feature is not known
  (``first_seen_before_bar_end``). A receipt at or after T is not available at T
  (``first_seen_after_cutoff``). Neither is counted as a missing minute.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import statistics
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qs
from zoneinfo import ZoneInfo

from analysis.factory_session_calendar import FactoryCalendar

DEV_FIRST = "2022-11-14"
NY = ZoneInfo("America/New_York")
SNAPSHOT_SCHEMA = "factory-volume/1"
SYMBOL = "SPY"
BASELINE_SESSIONS = 20
# feature: how many minutes before T its last bar is stamped
FEATURES = {"CVRDAY": 1, "CVRDAY_LAG1": 2}
# what the saved request must say: the consolidated feed, 1-minute bars, no adjustment
REQUEST_TERMS = {"feed": "sip", "timeframe": "1Min", "adjustment": "raw"}
UNITS = "shares per 1-minute bar as the provider reports them: consolidated tape, unadjusted, regular session"
REFUSALS = ("not_pulled", "wrong_request", "bad_provenance", "pages_left", "bad_timestamp",
            "unordered_or_off_minute", "duplicate_minutes", "bar_outside_session", "non_positive_shares")
COUNTS = ("decisions", "value", "history", "closed_by_cutoff", "missing_minutes", "first_seen_before_bar_end",
          "first_seen_after_cutoff", "session_refused", "not_in_snapshot")


class VolumeDataError(ValueError):
    """A payload folder or a snapshot the adapter refuses."""


_FRACTION = re.compile(r"(?<=:\d\d)\.(\d+)")


def _utc(stamp: str) -> datetime:
    """An ISO time that names its own offset, in UTC. A time without an offset is refused: it is never read in
    the machine's time zone. Fractions of a second are cut to microseconds (older Pythons read 3 or 6 digits only)."""
    if not isinstance(stamp, str):
        raise ValueError("a time is a string")
    stamp = _FRACTION.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), stamp.replace("Z", "+00:00"))
    dt = datetime.fromisoformat(stamp)
    if dt.utcoffset() is None:
        raise ValueError("offset required")
    return dt.astimezone(timezone.utc)


def _z(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _zf(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _hm(moment: datetime) -> str:
    return moment.astimezone(NY).strftime("%H:%M")


def _connect(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{Path(path)}?mode=ro", uri=True)


def content_digest(sessions: list[tuple], minutes: list[tuple]) -> str:
    """sha256 over every session row and every minute row the snapshot holds (canonical order)."""
    h = hashlib.sha256()
    for row in sorted(sessions):
        h.update(("s|" + "|".join("" if v is None else str(v) for v in row) + "\n").encode())
    for row in sorted(minutes):
        h.update(("m|" + "|".join("" if v is None else repr(v) for v in row) + "\n").encode())
    return h.hexdigest()


def read_payload(raw: bytes, opens: datetime, closes: datetime) -> dict:
    """One saved payload against its session: its status (``ok`` or one of :data:`REFUSALS`), the request it
    names, and, when ``ok``, its minutes ``[(hm, shares, vwap, trades, first_seen_utc)]`` and the absent ones."""
    out = {"status": "wrong_request", "request": None, "fetched_at": None, "start": None, "end": None,
           "bars": None, "minutes": [], "missing": None}
    try:
        doc = json.loads(raw)
        request, payload = doc["request"], doc["payload"]
        bars = payload["bars"] or []
        out.update(request=request, fetched_at=doc.get("fetched_at"), bars=len(bars))
        if not isinstance(request, str):
            return out
        asked = parse_qs(request, keep_blank_values=True)
        if any(len(v) != 1 for v in asked.values()):
            return out  # a field named twice: which value was sent is not ours to choose
        asked = {k: v[0] for k, v in asked.items()}
        out.update(start=asked.get("start"), end=asked.get("end"))
        if payload.get("symbol") != SYMBOL or any(asked.get(k) != v for k, v in REQUEST_TERMS.items()):
            return out
        if _utc(asked["start"]) != opens or not closes - timedelta(minutes=1) < _utc(asked["end"]) <= closes:
            return out  # the request was not for this whole session
    except (KeyError, TypeError, ValueError, AttributeError):
        return out
    try:
        if _utc(doc.get("fetched_at")) < closes:
            return {**out, "status": "bad_provenance"}  # retrieved before the session closed: not its final bars
    except ValueError:
        return {**out, "status": "bad_provenance"}  # no retrieval time, or one without an offset
    if payload.get("next_page_token"):
        return {**out, "status": "pages_left"}
    try:
        stamps = [_utc(b["t"]) for b in bars]
        seen = [None if b.get("first_seen") is None else _utc(b["first_seen"]) for b in bars]
    except (KeyError, TypeError, ValueError, AttributeError):
        return {**out, "status": "bad_timestamp"}
    if any(s is None for s in seen) and any(s is not None for s in seen):
        return {**out, "status": "bad_provenance"}  # a first-received time on some bars only
    if any(t.second or t.microsecond for t in stamps) or any(a > b for a, b in zip(stamps, stamps[1:])):
        return {**out, "status": "unordered_or_off_minute"}
    if len(set(stamps)) != len(stamps):
        return {**out, "status": "duplicate_minutes"}
    if any(not opens <= t < closes for t in stamps):
        return {**out, "status": "bar_outside_session"}
    if any(type(b.get("v")) is not int or b["v"] <= 0 for b in bars):
        return {**out, "status": "non_positive_shares"}
    have = {_hm(t) for t in stamps}
    expected = [_hm(opens + timedelta(minutes=k)) for k in range(int((closes - opens).total_seconds() // 60))]
    try:
        minutes = [(_hm(t), b["v"], None if b.get("vw") is None else float(b["vw"]),
                    None if b.get("n") is None else int(b["n"]), None if s is None else _zf(s))
                   for t, b, s in zip(stamps, bars, seen)]
    except (TypeError, ValueError):
        return out
    return {**out, "status": "ok", "minutes": minutes, "missing": [m for m in expected if m not in have]}


def build_snapshot(raw_dir: Path, out: Path, first: str = DEV_FIRST, last: str = "2026-11-10",
                   calendar: FactoryCalendar | None = None) -> dict:
    """Write the frozen volume snapshot (sqlite, ``factory-volume/1``) and return its meta. ``raw_dir`` holds one
    ``<session day>.json`` payload per session; every calendar session from ``first`` to ``last`` gets a row,
    with or without a payload. Refuses anything before dev."""
    if first < DEV_FIRST:
        raise VolumeDataError(f"first {first} is before dev ({DEV_FIRST}): holdout refused")
    if "holdout" in str(raw_dir).lower():
        raise VolumeDataError(f"holdout path refused: {raw_dir}")
    calendar = calendar or FactoryCalendar()
    calendar.validate_window(first, last)
    days = {s.key.split(":")[1]: s for s in calendar.sessions if first <= s.key.split(":")[1] <= last}
    stray = sorted(p.name for p in Path(raw_dir).glob("*.json") if p.stem not in days)
    if stray:
        raise VolumeDataError(f"payloads that are not sessions of {first}..{last}: {stray[:5]}")
    sessions, minutes, raw_set, fetched = [], [], hashlib.sha256(), []
    for day, s in sorted(days.items()):
        path = Path(raw_dir) / f"{day}.json"
        if not path.is_file():
            got, sha = {"status": "not_pulled", "request": None, "fetched_at": None, "start": None, "end": None,
                        "bars": None, "minutes": [], "missing": None}, None
        else:
            raw = path.read_bytes()
            got, sha = read_payload(raw, s.opens, s.closes), hashlib.sha256(raw).hexdigest()
            raw_set.update(f"{day}|{sha}\n".encode())
            if got["status"] == "ok":  # an accepted payload has a retrieval time that names its offset
                fetched.append((_utc(got["fetched_at"]), got["fetched_at"]))
        sessions.append((day, _z(s.opens), _z(s.closes), _hm(s.opens), _hm(s.closes),
                         int((s.closes - s.opens).total_seconds() // 60), got["status"], sha, got["fetched_at"],
                         got["request"], got["start"], got["end"], got["bars"],
                         None if got["missing"] is None else json.dumps(got["missing"])))
        minutes += [(day, *m) for m in got["minutes"]]
    by_status: dict[str, int] = {}
    for row in sessions:
        by_status[row[6]] = by_status.get(row[6], 0) + 1
    meta = {
        "schema": SNAPSHOT_SCHEMA,
        "content_sha256": content_digest(sessions, minutes),
        "symbol": SYMBOL,
        "window": {"first": first, "last": last},
        "calendar": calendar.version,
        "timezone": "America/New_York for every minute label (hm); session open and close also kept in UTC",
        "request_terms": REQUEST_TERMS,
        "units": UNITS,
        "raw_set_sha256": raw_set.hexdigest(),
        "retrieved": {"first": min(fetched, default=(None, None))[1], "last": max(fetched, default=(None, None))[1]},
        "sessions": len(sessions),
        "sessions_by_status": dict(sorted(by_status.items())),
        "sessions_with_absent_minutes": {r[0]: json.loads(r[13]) for r in sessions if r[13] not in (None, "[]")},
        "minutes": len(minutes),
        "minutes_with_first_seen": sum(m[5] is not None for m in minutes),
        "first_seen": "absent on every bar of a session: finalized development data. Present: the bar counts at T "
                      "only if received at or after its minute's end and strictly before T",
        "vintage": "the provider's finalized series as served at the retrieval times; development history only",
    }
    con = sqlite3.connect(out)
    try:
        con.execute("create table meta (key text primary key, value text not null)")
        con.execute("create table sessions (day text primary key, opens_utc text, closes_utc text, opens_hm text, "
                    "closes_hm text, expected_minutes integer, status text, raw_sha256 text, fetched_at text, "
                    "request text, requested_start text, requested_end text, bars integer, missing_minutes text)")
        con.execute("create table minutes (day text, hm text, shares integer, vwap real, trades integer, "
                    "first_seen_utc text, primary key (day, hm))")
        con.executemany("insert into sessions values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", sessions)
        con.executemany("insert into minutes values (?, ?, ?, ?, ?, ?)", sorted(minutes))
        con.executemany("insert into meta values (?, ?)", [(k, json.dumps(v, sort_keys=True)) for k, v in meta.items()])
        con.commit()
    finally:
        con.close()
    return meta


class VolumeSnapshot:
    """A frozen ``factory-volume/1`` snapshot, read once, read-only. Refuses any date before dev."""

    def __init__(self, path: Path):
        self.path = Path(path)
        con = _connect(self.path)
        try:
            self.meta = {k: json.loads(v) for k, v in con.execute("select key, value from meta")}
            sessions = con.execute("select * from sessions order by day").fetchall()
            minutes = con.execute("select * from minutes order by day, hm").fetchall()
        finally:
            con.close()
        if self.meta.get("schema") != SNAPSHOT_SCHEMA:
            raise VolumeDataError(f"{self.path} is not a {SNAPSHOT_SCHEMA} snapshot")
        early = min((r[0] for r in sessions), default=None)
        if early is None or early < DEV_FIRST:
            raise VolumeDataError(f"{self.path} holds dates before dev ({early}): holdout refused")
        if content_digest(sessions, minutes) != self.meta.get("content_sha256"):
            raise VolumeDataError(f"{self.path}: rows do not match the snapshot's content_sha256")
        self.days = [r[0] for r in sessions]
        self.sessions = {r[0]: {"opens_hm": r[3], "closes_hm": r[4], "status": r[6]} for r in sessions}
        self.minutes: dict[str, dict[str, tuple[int, datetime | None]]] = {}
        try:
            for r in sessions:
                if r[6] == "ok" and _utc(r[8]) < _utc(r[2]):
                    raise ValueError("retrieved before the session's close")
            for day, hm, shares, _vwap, _trades, first_seen in minutes:
                self.minutes.setdefault(day, {})[hm] = (shares, None if first_seen is None else _utc(first_seen))
        except ValueError as e:
            raise VolumeDataError(f"{self.path}: a readable session without a usable retrieval or receipt time "
                                  f"({e})") from None


def _clock(hm: str) -> int:
    return int(hm[:2]) * 60 + int(hm[3:])


def _minute(hm: str, shift: int = 0) -> str:
    total = _clock(hm) + shift
    return f"{total // 60:02d}:{total % 60:02d}"


class VolumeInputs:
    """The volume class's inputs for :func:`analysis.module_factory.build_rows`. Keeps coverage counts per
    feature. ``calendar_version``: the run's pinned calendar; a snapshot built on another one is refused."""

    def __init__(self, snapshot: VolumeSnapshot, calendar_version: str | None = None):
        if calendar_version is not None and snapshot.meta.get("calendar") != calendar_version:
            raise VolumeDataError("the volume snapshot was built on another session calendar than the run's")
        self.snapshot = snapshot
        self.counts = {f: dict.fromkeys(COUNTS, 0) for f in FEATURES}
        self.refused: dict[str, int] = {}
        self.first_value: dict[str, str] = {}
        self._cache: dict[tuple[str, int], list] = {}

    def shares(self, day: str, t: str, lag: int) -> float | str:
        """Shares from the open through the bar stamped ``t`` - ``lag`` minutes on ``day``, or the reason there
        is no such number. Reads no minute after that bar."""
        session = self.snapshot.sessions.get(day)
        if session is None:
            return "not_in_snapshot"
        if session["status"] != "ok":
            return "session_refused"
        if session["closes_hm"] <= t:
            return "closed_by_cutoff"
        held = self.snapshot.minutes.get(day, {})
        span = [_minute(session["opens_hm"], k) for k in range(_clock(t) - lag - _clock(session["opens_hm"]) + 1)]
        if not span or any(m not in held for m in span):
            return "missing_minutes"
        # A first-received time, where the payload has one: the bar was in hand at T only if it was received
        # at or after its own minute's end (an earlier receipt is not a receipt of the finished bar) and before T.
        ends = {m: datetime.fromisoformat(f"{day}T{m}").replace(tzinfo=NY) + timedelta(minutes=1) for m in span}
        if any(held[m][1] is not None and held[m][1] < ends[m] for m in span):
            return "first_seen_before_bar_end"
        decided = datetime.fromisoformat(f"{day}T{t}").replace(tzinfo=NY)
        if any(held[m][1] is not None and held[m][1] >= decided for m in span):
            return "first_seen_after_cutoff"
        return float(sum(held[m][0] for m in span))

    def _series(self, t: str, lag: int) -> list:
        """``[(day, shares or None)]`` over the snapshot's sessions at one clock (computed once)."""
        if (t, lag) not in self._cache:
            self._cache[(t, lag)] = [(d, x if not isinstance(x := self.shares(d, t, lag), str) else None)
                                     for d in self.snapshot.days]
        return self._cache[(t, lag)]

    def features_at(self, day: str, t: str, wanted: tuple[str, ...]) -> dict:
        """Every wanted volume feature for a decision at ``t`` on session ``day``. None when not known."""
        out = {}
        for f in wanted:
            lag, c = FEATURES[f], self.counts[f]
            c["decisions"] += 1
            now = self.shares(day, t, lag)
            if isinstance(now, str):
                c[now] += 1
                if now == "session_refused":
                    why = self.snapshot.sessions[day]["status"]
                    self.refused[why] = self.refused.get(why, 0) + 1
                out[f] = None
                continue
            earlier = [x for d, x in self._series(t, lag) if d < day and x is not None][-BASELINE_SESSIONS:]
            if len(earlier) < BASELINE_SESSIONS:
                c["history"] += 1
                out[f] = None
                continue
            c["value"] += 1
            self.first_value.setdefault(f, day)
            out[f] = now / statistics.median(earlier)
        return out

    def coverage(self) -> dict:
        meta = self.snapshot.meta
        return {
            "snapshot": {k: meta.get(k) for k in ("schema", "content_sha256", "window", "calendar", "units",
                                                  "request_terms", "raw_set_sha256", "retrieved", "sessions",
                                                  "sessions_by_status", "sessions_with_absent_minutes", "minutes",
                                                  "minutes_with_first_seen", "first_seen", "vintage")},
            "baseline_sessions": BASELINE_SESSIONS,
            "pit": {
                "span": "the session's open through the bar stamped T-1 (CVRDAY) or T-2 (CVRDAY_LAG1); no later "
                        "minute is read",
                "baseline": f"median over the {BASELINE_SESSIONS} eligible sessions before the day, same clock",
                "not_known": "a session closed by T, an absent minute in the span, a refused or unsaved session, "
                             "a bar whose first-received time is before its minute's end or at or after T, or too "
                             "few earlier sessions: None, never zero",
                "vintage": meta.get("vintage"),
            },
            "sessions_refused_by_reason": dict(sorted(self.refused.items())),
            "features": {f: {**c, "first_value": self.first_value.get(f)} for f, c in self.counts.items()
                         if c["decisions"]},
        }


def eligibility(snapshot: VolumeSnapshot, t: str = "15:00") -> dict:
    """Counts only, for a manifest candidate: per feature, the sessions with a share count at ``t`` and the
    sessions that also have the baseline, with every reason a session has none; and how the features overlap."""
    out, known = {}, {}
    for f, lag in FEATURES.items():
        inputs = VolumeInputs(snapshot)
        known[f] = [d for d in snapshot.days if inputs.features_at(d, t, (f,))[f] is not None]
        c = inputs.counts[f]
        out[f] = {"decision_time": t, "last_bar": _minute(t, -lag), "sessions": c["decisions"],
                  "with_share_count": c["value"] + c["history"], "with_baseline": c["value"],
                  "first_with_baseline": known[f][0] if known[f] else None,
                  "last_with_baseline": known[f][-1] if known[f] else None,
                  "no_value_by_reason": {k: c[k] for k in COUNTS[2:] if c[k]},
                  "sessions_refused_by_reason": dict(sorted(inputs.refused.items()))}
    a, b = (set(known[f]) for f in FEATURES)
    first, second = FEATURES
    return {"features": out, "overlap": {"both": len(a & b), f"{first}_only": len(a - b), f"{second}_only": len(b - a),
                                         "neither": len(snapshot.days) - len(a | b)}}


def main(argv=None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="consolidated-volume snapshot for the module factory (offline)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("snapshot", help="build the frozen snapshot from saved per-session payloads")
    b.add_argument("--raw", required=True, type=Path)
    b.add_argument("--out", required=True, type=Path)
    b.add_argument("--first", default=DEV_FIRST)
    b.add_argument("--last", default="2026-11-10")
    c = sub.add_parser("counts", help="eligibility counts of a snapshot (no returns are read)")
    c.add_argument("--snapshot", required=True, type=Path)
    c.add_argument("--time", default="15:00")
    a = ap.parse_args(argv)
    try:
        if a.cmd == "counts":
            snap = VolumeSnapshot(a.snapshot)
            print(json.dumps({"ok": True, "sha256": hashlib.sha256(a.snapshot.read_bytes()).hexdigest(),
                              "content_sha256": snap.meta["content_sha256"], "calendar": snap.meta["calendar"],
                              "raw_set_sha256": snap.meta["raw_set_sha256"], **eligibility(snap, a.time)},
                             indent=1))
            return 0
        meta = build_snapshot(a.raw, a.out, first=a.first, last=a.last)
    except (VolumeDataError, OSError, sqlite3.Error) as e:
        print(json.dumps({"ok": False, "refused": str(e)}))
        return 2
    print(json.dumps({"ok": True, "out": str(a.out), "sha256": hashlib.sha256(Path(a.out).read_bytes()).hexdigest(),
                      **{k: meta[k] for k in ("schema", "content_sha256", "raw_set_sha256", "retrieved", "sessions",
                                              "sessions_by_status", "sessions_with_absent_minutes", "minutes")}},
                     indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
