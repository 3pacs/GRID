"""market-state/8 ``breadth`` (#1311): the share of S&P 500 members above their 50-session average, in the record.

Fixture: the SQLite ``raw_series`` of ``tests/test_market_state.py`` plus TIINGO ``YF:<T>:adj_close`` rows for a
made-up 21-name index, and a member file written for the test. Every price is made up; nothing reads a real one.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import text

from features import true_breadth as TB
from intelligence.regime import market_state as M
from tests.test_market_state import AS_OF, BACKFILL, CAL, _ins, _seed
from tests.test_market_state import engine  # noqa: F401  (fixture)

TIINGO = 4
MEMBERS = [f"M{i:02d}" for i in range(20)] + ["BRK.B"]
LEFT, JOINED, CHANGE_DAY = "M19", "NEW", date(2025, 5, 1)
SESSIONS = [d for d in M.xnys_sessions()[2] if d <= AS_OF][-200:]      # 2024-08-22 .. 2025-06-10
MEMORIAL_DAY = date(2025, 5, 26)                                       # a weekday the exchange was closed


def _price(i: int, k: int) -> float:
    """Member ``i``'s close on session ``k``: its own slow wave, so the share above the average moves day to day."""
    return 100.0 + 10.0 * math.sin(k / (6.0 + i) + i) + 0.01 * k


def _member_file(tmp_path: Path, **over: object) -> Path:
    doc = {"version": "sp500-membership/1", "base_date": "2024-01-02", "base_members": MEMBERS,
           "changes": [{"date": CHANGE_DAY.isoformat(), "add": [JOINED], "remove": [LEFT]}],
           "covers_to": CHANGE_DAY.isoformat(), "checked_through": "2025-06-10", **over}
    path = tmp_path / "members.json"
    path.write_text(json.dumps(doc))
    return path


def _seed_members(engine, *, skip: dict[str, set[date]] | None = None, ts: datetime = BACKFILL) -> None:  # noqa: F811
    with engine.begin() as c:
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'TIINGO')"), {"i": TIINGO})
    rows = []
    for i, m in enumerate(MEMBERS + [JOINED]):
        for k, d in enumerate(SESSIONS):
            if skip and d in skip.get(m, set()):
                continue
            rows.append({"s": M.member_series_id(m), "src": TIINGO, "d": d, "ts": ts, "v": _price(i, k)})
    _ins(engine, rows)


def _expected_share(day: date, skip: dict[str, set[date]] | None = None) -> tuple[float, int]:
    """(share above the 50-session average, members observed) on ``day``, computed here from the made-up prices."""
    k = SESSIONS.index(day)
    names = [m for m in MEMBERS if m != LEFT] + [JOINED] if day >= CHANGE_DAY else MEMBERS
    order = MEMBERS + [JOINED]
    above = seen = 0
    for m in names:
        window = SESSIONS[k - 49:k + 1]
        if skip and any(d in skip.get(m, set()) for d in window):
            continue
        closes = [_price(order.index(m), SESSIONS.index(d)) for d in window]
        seen += 1
        above += closes[-1] > sum(closes) / 50.0
    return above / seen, seen


# ── features/true_breadth.py: the sessions argument ──────────────────────────

def _days(n: int) -> list[date]:
    return SESSIONS[:n]


def test_a_carried_holiday_row_is_dropped_so_the_average_covers_fifty_sessions() -> None:
    closes = [1.0] + [100.0] * 48 + [99.0]
    # Fifty sessions ending just after a closed day (a weekend or a holiday), where a vendor could carry a bar.
    k = next(j for j in range(len(SESSIONS) - 1, 50, -1) if SESSIONS[j] - SESSIONS[j - 1] > timedelta(days=1))
    days = SESSIONS[k - 49:k + 1]
    extra = days[-1] - timedelta(days=1)                    # the closed day before the last session
    assert extra not in SESSIONS
    frame = pd.DataFrame({"AAA": closes}, index=days)
    carried = pd.concat([frame, pd.DataFrame({"AAA": [100.0]}, index=[extra])]).sort_index()
    members = lambda d: ["AAA"]  # noqa: E731

    as_supplied = TB.compute_true_breadth_panel(carried, members_on=members)
    assert len(as_supplied) == 51 and as_supplied["pct_above_50ma"].iloc[-1] == 0.0      # last 50 rows average 99.98
    on_sessions = TB.compute_true_breadth_panel(carried, members_on=members, sessions=days)
    assert list(on_sessions.index) == days and on_sessions["pct_above_50ma"].iloc[-1] == 1.0   # 50 sessions average 98
    assert TB.compute_true_breadth_panel(frame, members_on=members, sessions=days).equals(on_sessions)


def test_a_session_without_a_close_leaves_that_member_unobserved_and_the_floor_is_counted_on_members() -> None:
    days = _days(60)
    names = [f"T{i:03d}" for i in range(503)]
    data = np.tile(np.linspace(100.0, 110.0, len(days))[:, None], (1, len(names)))
    full = pd.DataFrame(data, index=days, columns=names)
    members = lambda d: names  # noqa: E731

    def last(missing: int) -> pd.Series:
        frame = full.copy()
        frame.iloc[30, :missing] = np.nan                   # these members have no close on one open session
        gapped = frame.drop(index=days[5])                  # and the panel has no row at all for another session
        out = TB.compute_true_breadth_panel(gapped, members_on=members, sessions=days)
        assert list(out.index) == days and out.loc[days[5], "observed_ret1"] == 0
        return out.iloc[-1]

    # Session 5 is missing for everyone, so no 50-session average exists before row 55; by the last row the only gap
    # left in the window is the one at session 30.
    ok = last(25)
    assert ok["observed_50ma"] == 478 and ok["coverage_50ma"] == pytest.approx(478 / 503)
    assert ok["pct_above_50ma"] == 1.0
    low = last(26)
    assert low["observed_50ma"] == 477 and math.isnan(low["pct_above_50ma"])
    assert "coverage 0.948 below 0.95" in low["reason"]


def test_sessions_must_be_distinct_dates() -> None:
    frame = pd.DataFrame({"AAA": [1.0, 2.0]}, index=_days(2))
    members = lambda d: ["AAA"]  # noqa: E731
    with pytest.raises(ValueError, match="datetime.date values"):
        TB.compute_true_breadth_panel(frame, members_on=members, sessions=[datetime(2025, 1, 2)])  # noqa: DTZ001
    with pytest.raises(ValueError, match="datetime.date values"):
        TB.compute_true_breadth_panel(frame, members_on=members, sessions=["2025-01-02"])
    with pytest.raises(ValueError, match="repeated date"):
        TB.compute_true_breadth_panel(frame, members_on=members, sessions=_days(2) + _days(1))
    with pytest.raises(ValueError, match="collection of datetime.date"):
        TB.compute_true_breadth_panel(frame, members_on=members, sessions="2025-01-02")
    assert TB.compute_true_breadth_panel(frame, members_on=members, sessions=[]).empty
    unsorted = TB.compute_true_breadth_panel(frame, members_on=members, sessions=list(reversed(_days(2))))
    assert list(unsorted.index) == _days(2)


# ── the record ──────────────────────────────────────────────────────────────

def test_member_series_ids_use_the_stored_spelling() -> None:
    assert M.member_series_id("BRK.B") == "YF:BRK-B:adj_close" and M.member_series_id(" aapl ") == "YF:AAPL:adj_close"


def test_the_record_reports_breadth_with_one_receipt_for_the_panel(engine, tmp_path) -> None:  # noqa: F811
    _seed(engine)
    _seed_members(engine)
    path = _member_file(tmp_path)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL, membership_path=path).to_dict()
    assert st["rule"] == "market-state/8" and "breadth" not in st["pending"]
    b = st["variables"]["breadth"]
    # Backfilled rows are known the next business day, so the newest breadth on Tuesday 06-10 is Monday's.
    newest = SESSIONS[-2]
    share, seen = _expected_share(newest)
    assert b["status"] == "ok" and b["group"] == "breadth" and b["obs_date"] == newest.isoformat()
    assert seen == 21 and b["value"] == pytest.approx(share, abs=1e-6) and 0.0 <= b["value"] <= 1.0
    assert b["freshness"]["status"] == "fresh" and b["n"] >= 120

    r = st["source_lineage"]["member_panel"]
    assert r["schema"] == "market-state-member-panel/1" and r["status"] == "read" and r["pit_qualified"] is False
    assert r["source_filter"] == "TIINGO" and "as_of_ts" not in r
    assert r["members_read"] == 22 and r["members_with_rows"] == 22           # the 21, plus the one that left
    assert r["rows"] == 22 * 199 and r["known_at_basis_counts"] == {"modeled_lag": 22 * 199}
    assert r["sessions"] == len([d for d in M.xnys_sessions()[2] if AS_OF - timedelta(days=480) <= d <= AS_OF])
    assert r["last_session"] == AS_OF.isoformat() and r["calendar"] == st["freshness_calendar"]
    assert r["off_session_rows_dropped"] == {"rows": 0, "newest_dates": []}
    assert r["membership"]["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert r["membership"]["view"] == "current" and "newest state" in r["membership"]["limitation"]
    assert r["membership"]["checked_through"] == "2025-06-10"
    # The session of the record itself: its closes are not known yet, so breadth there is unknown and says why.
    assert r["latest_session"]["session"] == AS_OF.isoformat() and r["latest_session"]["members"] == 21
    assert r["latest_session"]["status"] == "unknown" and "coverage 0.000" in r["latest_session"]["reason"]
    assert r["reported_session"]["session"] == newest.isoformat() and r["reported_session"]["observed_50ma"] == 21
    assert r["reported_session"]["pct_above_50ma"] == b["value"]
    assert r["basis_breaks"]["sessions_removed"] == [] and r["basis_breaks"]["rule"] == "basis-break/1"
    assert r["basis_breaks"]["unverified_jumps"] == []
    assert any("member list" in p for p in st["source_lineage"]["unqualified_read_paths"])
    json.dumps(st, allow_nan=False)


def test_each_day_counts_the_members_of_that_day(engine, tmp_path) -> None:  # noqa: F811
    # The joiner has closes only from ten sessions before it joined, so it has no 50-session average at first.
    k = SESSIONS.index(CHANGE_DAY)
    skip = {JOINED: set(SESSIONS[:k - 10])}
    _seed_members(engine, skip=skip)
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_member_file(tmp_path))
    panel = reads.breadth_panel()
    before, after = SESSIONS[k - 1], CHANGE_DAY
    share, seen = _expected_share(before, skip)
    # The day before the change the 21 are the original names, all observed: the joiner's short history is no gap.
    assert panel.loc[before, "members"] == 21 and panel.loc[before, "observed_50ma"] == seen == 21
    assert panel.loc[before, "pct_above_50ma"] == pytest.approx(share)
    # From the change on the joiner is a member and is not yet observed; the name that left is not counted.
    share, seen = _expected_share(after, skip)
    assert panel.loc[after, "members"] == 21 and panel.loc[after, "observed_50ma"] == seen == 20
    assert panel.loc[after, "pct_above_50ma"] == pytest.approx(share)
    assert panel.loc[SESSIONS[-2], "observed_50ma"] == 20          # still short of 50 sessions at the end
    hist = M._breadth(reads)
    assert hist.index[0] == SESSIONS[49] and hist.index[-1] == SESSIONS[-2] and len(hist) == 199 - 49


def test_a_stored_row_on_a_closed_day_is_dropped_and_counted(engine, tmp_path) -> None:  # noqa: F811
    _seed_members(engine)
    path = _member_file(tmp_path)
    clean = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=path)
    want = M._breadth(clean)
    assert MEMORIAL_DAY not in SESSIONS and MEMORIAL_DAY.weekday() == 0
    _ins(engine, [{"s": M.member_series_id(m), "src": TIINGO, "d": MEMORIAL_DAY, "ts": BACKFILL, "v": 1.0}
                  for m in MEMBERS])
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=path)
    got = M._breadth(reads)
    assert got.equals(want) and MEMORIAL_DAY not in reads.breadth_panel().index
    assert reads.member_lineage["off_session_rows_dropped"] == {"rows": 21, "newest_dates": ["2025-05-26"]}
    assert reads.member_lineage["selected_rows_sha256"] == clean.member_lineage["selected_rows_sha256"]


def test_members_missing_a_session_lower_coverage_and_below_the_floor_the_day_is_unknown(engine, tmp_path) -> None:  # noqa: F811
    gap = SESSIONS[-20]
    _seed_members(engine, skip={"M00": {gap}, "M01": {gap}})          # 19 of 21 observed: 90.5 %, below 95 %
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_member_file(tmp_path))
    panel, hist = reads.breadth_panel(), M._breadth(reads)
    assert panel.loc[gap, "observed_50ma"] == 19 and math.isnan(panel.loc[gap, "pct_above_50ma"])
    assert hist.index[-1] == SESSIONS[-21]                            # nothing known from the gap on: 50 sessions needed
    assert reads.member_lineage["rows"] == 22 * 199 - 2


def test_one_member_missing_a_session_stays_above_the_floor(engine, tmp_path) -> None:  # noqa: F811
    gap = SESSIONS[-20]
    skip = {"M00": {gap}}
    _seed_members(engine, skip=skip)                                  # 20 of 21 observed: 95.2 %
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_member_file(tmp_path))
    share, seen = _expected_share(SESSIONS[-2], skip)
    assert seen == 20 and M._breadth(reads).iloc[-1] == pytest.approx(share)


# ── share basis (basis-break/1) ──────────────────────────────────────────────

def test_basis_breaks_finds_recorded_splits_and_jumps() -> None:
    d = SESSIONS[:6]
    flat = dict(zip(d, [100.0, 101.0, 102.0, 51.0, 52.0, 53.0]))
    assert M.basis_breaks(flat, []) == {d[3]: "price_jump"}                       # 51/102 = 0.5
    assert M.basis_breaks(flat, [d[3]]) == {d[3]: "recorded_split"}               # the record outranks the jump
    small = dict(zip(d, [100.0, 101.0, 96.0, 97.0, 98.0, 99.0]))
    assert M.basis_breaks(small, []) == {}                                        # a 5 % step is not a jump
    assert M.basis_breaks(small, [d[2]]) == {d[2]: "recorded_split"}              # but a recorded split is a break
    # A split dated a day with no close breaks at the next close; one before the first close breaks nothing.
    gap = {d[0]: 100.0, d[1]: 101.0, d[4]: 50.0}
    assert M.basis_breaks(gap, [d[2]]) == {d[4]: "recorded_split"}
    assert M.basis_breaks(flat, [d[0]]) == {d[3]: "price_jump"}
    assert M.basis_breaks(flat, [d[5] + timedelta(days=30)]) == {d[3]: "price_jump"}
    assert M.basis_breaks(dict(zip(d, [100.0, 69.9, 69.9, 97.9, 98.0, 98.0])), []) == {d[1]: "price_jump",
                                                                                      d[3]: "price_jump"}
    assert M.basis_breaks(dict(zip(d, [100.0, 70.0, 98.0, 98.0, 98.0, 98.0])), []) == {}   # the bounds themselves pass
    assert M.basis_breaks({}, [d[0]]) == {} and M.basis_breaks({d[0]: 1.0}, [d[0]]) == {}
    # A split recorded one session off from where the stored closes change basis is one event, not a split and a jump.
    assert M.basis_breaks(flat, [d[2]]) == {d[2]: "recorded_split"}
    assert M.basis_breaks(flat, [d[4]]) == {d[4]: "recorded_split"}
    assert M.basis_breaks(flat, [d[5]]) == {d[5]: "recorded_split", d[3]: "price_jump"}


def _seed_rising(engine, split_member: str | None, *, split_at: int, factor: float = 0.5,  # noqa: F811
                 record_split: bool = False) -> None:
    """Twenty members all rising 0.1 % a session; one's stored closes halve from ``split_at`` on (a 2-for-1 split
    whose earlier rows were stored before it, as the Tiingo writer stores them)."""
    with engine.begin() as c:
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'TIINGO')"), {"i": TIINGO})
    rows = []
    for m in MEMBERS[:20]:
        for k, d in enumerate(SESSIONS):
            v = 100.0 * 1.001 ** k
            rows.append({"s": M.member_series_id(m), "src": TIINGO, "d": d, "ts": BACKFILL,
                         "v": v * factor if m == split_member and k >= split_at else v})
    if record_split:
        rows.append({"s": f"YF:{split_member}:split_factor", "src": TIINGO, "d": SESSIONS[split_at],
                     "ts": datetime(2025, 6, 1, 12, 0), "v": 1.0 / factor})
    _ins(engine, rows)


def _rising_file(tmp_path: Path) -> Path:
    return _member_file(tmp_path, base_members=MEMBERS[:20], changes=[], covers_to="2024-01-02")


def test_a_recorded_split_inside_the_window_leaves_that_member_unobserved_not_below_its_average(engine, tmp_path):  # noqa: F811
    split_at = len(SESSIONS) - 11                                     # ten sessions before the newest known close
    _seed_rising(engine, "M07", split_at=split_at, record_split=True)
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_rising_file(tmp_path))
    panel = reads.breadth_panel()
    newest = SESSIONS[-2]
    # Every member is rising, so every observed member is above its average. Without the rule the split member's
    # halved close sits below an average of mostly pre-split prices and the share reads 0.95.
    assert panel.loc[newest, "pct_above_50ma"] == 1.0 and panel.loc[newest, "observed_50ma"] == 19
    assert panel.loc[SESSIONS[split_at - 1], "observed_50ma"] == 20
    assert panel.loc[SESSIONS[split_at], "observed_50ma"] == 19
    b = reads.member_lineage["basis_breaks"]
    assert b["rule"] == "basis-break/1"
    assert b["sessions_removed"] == [["M07", SESSIONS[split_at].isoformat(), "recorded_split"]]
    assert b["recorded_split"] == 1 and b["price_jump"] == 0 and b["unverified_jumps"] == []
    assert b["reported_session_with_jumps_also_removed"] is None and b["window_with_jumps_also_removed"] is None
    assert b["jump_bounds"] == [0.7, 1.4] and "Dividends are not re-based" in b["limitation"]
    assert reads.member_lineage["rows"] == 20 * 199                   # the removed close was read, and is in the hash
    assert reads.member_lineage["reported_session"]["session"] == newest.isoformat()
    assert reads.member_lineage["reported_session"]["observed_50ma"] == 19


def test_a_class_share_split_is_read_under_the_stored_dash_spelling(engine, tmp_path) -> None:  # noqa: F811
    """The member file says ``BRK.B``; its closes and its split are stored as ``YF:BRK-B:...``."""
    split_at = len(SESSIONS) - 11
    _seed_rising(engine, None, split_at=split_at)
    rows = [{"s": "YF:BRK-B:adj_close", "src": TIINGO, "d": d, "ts": BACKFILL,
             "v": 100.0 * 1.001 ** k * (0.5 if k >= split_at else 1.0)} for k, d in enumerate(SESSIONS)]
    rows.append({"s": "YF:BRK-B:split_factor", "src": TIINGO, "d": SESSIONS[split_at],
                 "ts": datetime(2025, 6, 1, 12, 0), "v": 2.0})
    # A split filed under the dotted spelling is another series and must not be what the record reads.
    rows.append({"s": "YF:BRK.B:split_factor", "src": TIINGO, "d": SESSIONS[split_at - 20],
                 "ts": datetime(2025, 6, 1, 12, 0), "v": 2.0})
    _ins(engine, rows)
    path = _member_file(tmp_path, base_members=MEMBERS[:20] + ["BRK.B"], changes=[], covers_to="2024-01-02")
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=path)
    panel = reads.breadth_panel()
    assert reads.member_lineage["basis_breaks"]["sessions_removed"] == [
        ["BRK.B", SESSIONS[split_at].isoformat(), "recorded_split"]]
    assert panel.loc[SESSIONS[split_at - 1], "observed_50ma"] == 21
    assert panel.loc[SESSIONS[-2], "observed_50ma"] == 20 and panel.loc[SESSIONS[-2], "pct_above_50ma"] == 1.0


def test_closes_that_change_basis_a_session_before_the_recorded_split_are_misread_for_that_session(engine, tmp_path):  # noqa: F811
    """The documented limit of basis-break/1, pinned: the early session is kept, read low, and not listed."""
    split_at = len(SESSIONS) - 11
    _seed_rising(engine, "M07", split_at=split_at)                    # the stored closes halve from split_at on
    _ins(engine, [{"s": "YF:M07:split_factor", "src": TIINGO, "d": SESSIONS[split_at + 1],
                   "ts": datetime(2025, 6, 1, 12, 0), "v": 2.0}])     # but the split is recorded a session later
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_rising_file(tmp_path))
    panel = reads.breadth_panel()
    early = SESSIONS[split_at]
    assert panel.loc[early, "observed_50ma"] == 20 and panel.loc[early, "pct_above_50ma"] == 0.95
    b = reads.member_lineage["basis_breaks"]
    assert b["sessions_removed"] == [["M07", SESSIONS[split_at + 1].isoformat(), "recorded_split"]]
    assert b["unverified_jumps"] == []
    # One session only: from the recorded date on the member is unobserved, as for any recorded split.
    assert panel.loc[SESSIONS[split_at + 1], "observed_50ma"] == 19
    assert panel.loc[SESSIONS[-2], "pct_above_50ma"] == 1.0 and panel.loc[SESSIONS[-2], "observed_50ma"] == 19


def test_a_jump_with_no_recorded_split_is_kept_and_reported_with_the_other_estimate(engine, tmp_path):  # noqa: F811
    """An unrecorded 2-for-1 and a real halving look the same in the closes, so the member stays in the series and
    the receipt shows what breadth would be without it."""
    split_at = len(SESSIONS) - 11
    _seed_rising(engine, "M07", split_at=split_at)
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_rising_file(tmp_path))
    panel = reads.breadth_panel()
    newest = SESSIONS[-2]
    assert panel.loc[newest, "observed_50ma"] == 20 and panel.loc[newest, "pct_above_50ma"] == 0.95
    b = reads.member_lineage["basis_breaks"]
    assert b["sessions_removed"] == [] and b["recorded_split"] == 0 and b["price_jump"] == 1
    assert b["unverified_jumps"] == [["M07", SESSIONS[split_at].isoformat(), 0.5005]]
    other = b["reported_session_with_jumps_also_removed"]
    assert other["session"] == newest.isoformat() and other["observed_50ma"] == 19 and other["pct_above_50ma"] == 1.0
    assert reads.member_lineage["reported_session"]["pct_above_50ma"] == 0.95
    # The jump is ten sessions back, so the two estimates differ on those ten sessions and on none before them.
    window = b["window_with_jumps_also_removed"]
    with_value = int(panel["pct_above_50ma"].notna().sum())
    assert window == {"sessions_with_value": with_value, "sessions_compared": with_value,
                      "sessions_without_other_value": 0, "sessions_differing": 10,
                      "first_differing_session": SESSIONS[split_at].isoformat(),
                      "last_differing_session": newest.isoformat(), "largest_abs_difference": 0.05,
                      "largest_difference_session": SESSIONS[split_at].isoformat()}


def test_an_older_jump_moves_the_baseline_and_the_receipt_says_by_how_much(engine, tmp_path):  # noqa: F811
    """A jump 70 sessions back no longer touches the reported session (50 sessions on one basis have followed), but
    48 sessions of the series the value is standardized against were read with it: the halved close sits below its
    average until only one close on the old basis is left in the 50."""
    split_at = len(SESSIONS) - 70
    _seed_rising(engine, "M07", split_at=split_at)
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_rising_file(tmp_path))
    panel = reads.breadth_panel()
    newest = SESSIONS[-2]
    assert panel.loc[newest, "pct_above_50ma"] == 1.0 and panel.loc[SESSIONS[split_at], "pct_above_50ma"] == 0.95
    b = reads.member_lineage["basis_breaks"]
    assert b["reported_session_with_jumps_also_removed"]["pct_above_50ma"] == 1.0      # the same as the record
    window = b["window_with_jumps_also_removed"]
    assert panel.loc[SESSIONS[split_at + 47], "pct_above_50ma"] == 0.95
    assert panel.loc[SESSIONS[split_at + 48], "pct_above_50ma"] == 1.0
    assert window["sessions_differing"] == 48 and window["largest_abs_difference"] == 0.05
    assert window["first_differing_session"] == SESSIONS[split_at].isoformat()
    assert window["last_differing_session"] == SESSIONS[split_at + 47].isoformat()
    assert window["sessions_without_other_value"] == 0
    assert window["sessions_compared"] == window["sessions_with_value"] == int(panel["pct_above_50ma"].notna().sum())


def test_the_estimate_difference_stops_at_the_given_session_and_counts_values_not_members() -> None:
    d = SESSIONS[:5]
    mine = pd.DataFrame({"pct_above_50ma": [None, 0.5, 0.5, 0.9, 0.2]}, index=d)
    other = pd.DataFrame({"pct_above_50ma": [0.1, 0.5, None, 0.95, 0.9]}, index=d)
    # d[0] has no recorded value, d[1] is equal (whatever the member counts), d[2] has no other value, d[3] differs;
    # d[4] differs most but is after the cut.
    assert M._estimate_difference(mine, other, d[3]) == {
        "sessions_with_value": 3, "sessions_compared": 2, "sessions_without_other_value": 1,
        "sessions_differing": 1, "first_differing_session": d[3].isoformat(),
        "last_differing_session": d[3].isoformat(), "largest_abs_difference": 0.05,
        "largest_difference_session": d[3].isoformat()}
    assert M._estimate_difference(mine, other, d[4])["largest_abs_difference"] == 0.7
    empty = M._estimate_difference(mine.iloc[:1], other, d[4])
    assert empty["sessions_with_value"] == 0 and empty["largest_abs_difference"] == 0.0


def test_two_real_crashes_do_not_erase_a_twenty_name_panel(engine, tmp_path):  # noqa: F811
    with engine.begin() as c:
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'TIINGO')"), {"i": TIINGO})
    crash_at = len(SESSIONS) - 11
    _ins(engine, [{"s": M.member_series_id(m), "src": TIINGO, "d": d, "ts": BACKFILL,
                   "v": 100.0 * 1.001 ** k * (0.69 if m in ("M03", "M07") and k >= crash_at else 1.0)}
                  for m in MEMBERS[:20] for k, d in enumerate(SESSIONS)])
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_rising_file(tmp_path))
    panel = reads.breadth_panel()
    newest = SESSIONS[-2]
    # Both fell 31 % and are below their averages: that is what breadth should say, with all twenty observed.
    assert panel.loc[newest, "observed_50ma"] == 20 and panel.loc[newest, "pct_above_50ma"] == 0.9
    b = reads.member_lineage["basis_breaks"]
    assert [j[0] for j in b["unverified_jumps"]] == ["M03", "M07"] and b["sessions_removed"] == []
    other = b["reported_session_with_jumps_also_removed"]                 # 18 of 20 is below the floor: no value
    assert other["observed_50ma"] == 18 and other["pct_above_50ma"] is None
    # The other estimate has no value on the ten sessions since the falls, so they are counted, not compared.
    window = b["window_with_jumps_also_removed"]
    assert window["sessions_without_other_value"] == 10 and window["sessions_differing"] == 0
    assert window["sessions_compared"] == window["sessions_with_value"] - 10
    assert window["largest_abs_difference"] == 0.0 and window["largest_difference_session"] is None
    assert window["first_differing_session"] is None and window["last_differing_session"] is None


def test_the_member_is_observed_again_after_fifty_sessions_on_one_basis(engine, tmp_path) -> None:  # noqa: F811
    split_at = len(SESSIONS) - 70
    _seed_rising(engine, "M07", split_at=split_at, record_split=True)
    panel = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_rising_file(tmp_path)).breadth_panel()
    assert panel.loc[SESSIONS[split_at + 49], "observed_50ma"] == 19
    assert panel.loc[SESSIONS[split_at + 50], "observed_50ma"] == 20
    assert panel.loc[SESSIONS[split_at + 50], "pct_above_50ma"] == 1.0


def test_a_member_file_replaced_during_the_read_changes_nothing(engine, tmp_path, monkeypatch) -> None:  # noqa: F811
    """The file is hashed and parsed once; a builder replacing it mid-read cannot move the members under the hash."""
    _seed_members(engine)
    path = _member_file(tmp_path)
    original = path.read_bytes()
    steady = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=path)
    want = steady.breadth_panel()

    real, swapped = M.read_window_known_at, []

    def read_and_swap(conn, sid, **kw):
        if not swapped:                                               # during the first member read
            _member_file(tmp_path, base_members=[m for m in MEMBERS if m != "M00"] + ["ZZZ"], changes=[],
                         covers_to="2024-01-02", checked_through="2025-01-31")
            swapped.append(sid)
        return real(conn, sid, **kw)

    monkeypatch.setattr(M, "read_window_known_at", read_and_swap)
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=path)
    got = reads.breadth_panel()
    assert swapped and path.read_bytes() != original
    pd.testing.assert_frame_equal(got, want)
    r = reads.member_lineage
    assert r["membership"]["sha256"] == hashlib.sha256(original).hexdigest()
    assert r["membership"]["checked_through"] == "2025-06-10" and r["members_read"] == 22
    assert r["selected_rows_sha256"] == steady.member_lineage["selected_rows_sha256"]


def test_a_small_recorded_split_is_a_break(engine, tmp_path) -> None:  # noqa: F811
    split_at = len(SESSIONS) - 11
    _seed_rising(engine, "M07", split_at=split_at, factor=0.95, record_split=True)
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_rising_file(tmp_path))
    assert reads.breadth_panel().loc[SESSIONS[-2], "observed_50ma"] == 19
    assert reads.member_lineage["basis_breaks"]["recorded_split"] == 1


def test_a_split_recorded_after_the_cutoff_is_not_used(engine, tmp_path) -> None:  # noqa: F811
    split_at = len(SESSIONS) - 11
    with engine.begin() as c:
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'TIINGO')"), {"i": TIINGO})
    held = datetime(2025, 6, 10, 1, 0)
    rows = [{"s": M.member_series_id(m), "src": TIINGO, "d": d, "ts": held,
             "v": 100.0 * 1.001 ** k * (0.95 if m == "M07" and k >= split_at else 1.0)}
            for m in MEMBERS[:20] for k, d in enumerate(SESSIONS)]
    rows.append({"s": "YF:M07:split_factor", "src": TIINGO, "d": SESSIONS[split_at],
                 "ts": datetime(2025, 6, 10, 21, 0), "v": 1.0 / 0.95})      # recorded an hour after the cutoff
    _ins(engine, rows)
    cutoff = datetime(2025, 6, 10, 20, 0, tzinfo=timezone.utc)
    path = _rising_file(tmp_path)
    cut = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, known_by=cutoff, membership_path=path)
    cut.breadth_panel()
    assert cut.member_lineage["basis_breaks"]["sessions_removed"] == []
    later = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=path)       # the end-of-day read has it
    later.breadth_panel()
    assert later.member_lineage["basis_breaks"]["recorded_split"] == 1


def test_a_database_error_while_reading_closes_is_not_reported_as_a_member_file_problem(engine, tmp_path, monkeypatch):  # noqa: F811
    _seed(engine)
    _seed_members(engine)

    def boom(*a, **k):
        raise RuntimeError("connection lost")

    monkeypatch.setattr(M, "read_splits", boom)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL, membership_path=_member_file(tmp_path)).to_dict()
    assert st["variables"]["breadth"]["status"] == "unavailable"
    assert st["variables"]["breadth"]["reason"] == "error: RuntimeError"
    r = st["source_lineage"]["member_panel"]
    assert r["status"] == "member_closes_unreadable" and r["membership"]["view"] == "current"


def test_only_tiingo_rows_are_read_and_the_receipt_hash_is_over_exactly_the_rows_used(engine, tmp_path) -> None:  # noqa: F811
    from tests.test_market_state import YF

    with engine.begin() as c:
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'TIINGO')"), {"i": TIINGO})
    days = SESSIONS[-4:-1]
    pulled = datetime(2025, 6, 1, 12, 0)
    _ins(engine, [{"s": M.member_series_id("M00"), "src": TIINGO, "d": d, "ts": pulled, "v": 10.0 + k}
                  for k, d in enumerate(days)])
    _ins(engine, [{"s": M.member_series_id("M00"), "src": YF, "d": d, "ts": pulled, "v": 999.0} for d in days])
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, membership_path=_member_file(tmp_path))
    reads.breadth_panel()
    r = reads.member_lineage
    assert r["rows"] == 3 and r["members_with_rows"] == 1 and r["known_at_basis_counts"] == {"pulled": 3}
    lines = b"".join(json.dumps(["YF:M00:adj_close", d.isoformat(), 10.0 + k, "TIINGO", pulled.isoformat(),
                                 max(d, pulled.date()).isoformat(), "pulled"], separators=(",", ":")).encode() + b"\n"
                     for k, d in enumerate(days))
    assert r["selected_rows_sha256"] == hashlib.sha256(lines).hexdigest()


def test_a_close_pulled_after_as_of_never_changes_the_record(engine, tmp_path) -> None:  # noqa: F811
    _seed(engine)
    _seed_members(engine)
    path = _member_file(tmp_path)
    before = M.compute_market_state(engine, AS_OF, calendar=CAL, membership_path=path).to_dict()
    late = datetime(2026, 4, 1, 12, 0)
    _ins(engine, [{"s": M.member_series_id(m), "src": TIINGO, "d": d, "ts": late, "v": 1.0}
                  for m in MEMBERS for d in (SESSIONS[-2], AS_OF)])
    after = M.compute_market_state(engine, AS_OF, calendar=CAL, membership_path=path).to_dict()
    assert json.dumps(before, sort_keys=True) == json.dumps(after, sort_keys=True)


def test_under_a_cutoff_only_closes_pulled_by_then_count(engine, tmp_path) -> None:  # noqa: F811
    cutoff = datetime(2025, 6, 10, 20, 0, tzinfo=timezone.utc)
    held = datetime(2025, 6, 10, 1, 0)                                # pulled before the cutoff
    _seed_members(engine, ts=held)
    _ins(engine, [{"s": M.member_series_id(m), "src": TIINGO, "d": SESSIONS[-2], "ts": datetime(2025, 6, 10, 21, 0),
                   "v": 1.0} for m in MEMBERS])                       # a re-pull an hour after the cutoff
    path = _member_file(tmp_path)
    reads = M._Reads(engine, AS_OF, M.LOOKBACK_DAYS, known_by=cutoff, membership_path=path)
    hist = M._breadth(reads)
    # Every session's close was held by the cutoff, the record's own day included; the later re-pull is not read.
    share, _ = _expected_share(AS_OF)
    assert hist.index[-1] == AS_OF and hist.iloc[-1] == pytest.approx(share)
    assert reads.member_lineage["as_of_ts"] == cutoff.isoformat()
    assert reads.member_lineage["known_at_basis_counts"] == {"pulled": 22 * 200}
    # Rows first pulled after the cutoff are not known at it, whatever their dates.
    assert "sp500_membership" in M.CUTOFF_READS


def test_rows_first_pulled_after_the_cutoff_leave_breadth_unavailable(engine, tmp_path) -> None:  # noqa: F811
    _seed(engine)
    _seed_members(engine)                                             # every row pulled in 2026
    cutoff = datetime(2025, 6, 10, 20, 0, tzinfo=timezone.utc)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL, known_by=cutoff,
                                membership_path=_member_file(tmp_path)).to_dict()
    assert st["variables"]["breadth"]["status"] == "unavailable"
    assert st["source_lineage"]["member_panel"]["rows"] == 0


def test_past_the_member_files_last_known_day_breadth_goes_stale(engine, tmp_path) -> None:  # noqa: F811
    _seed(engine)
    _seed_members(engine)
    last_known = SESSIONS[-6]
    path = _member_file(tmp_path, checked_through=last_known.isoformat())
    st = M.compute_market_state(engine, AS_OF, calendar=CAL, membership_path=path).to_dict()
    b = st["variables"]["breadth"]
    assert b["obs_date"] == last_known.isoformat() and b["status"] == "stale"
    assert b["freshness"]["age"] == 5 and b["freshness"]["limit"] == 2
    latest = st["source_lineage"]["member_panel"]["latest_session"]
    assert latest["members"] == 0 and latest["reason"] == f"after membership checked_through {last_known.isoformat()}"


def test_too_little_history_reports_the_value_without_a_baseline(engine, tmp_path) -> None:  # noqa: F811
    _seed(engine)
    with engine.begin() as c:
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, 'TIINGO')"), {"i": TIINGO})
    short = SESSIONS[-120:]
    _ins(engine, [{"s": M.member_series_id(m), "src": TIINGO, "d": d, "ts": BACKFILL, "v": _price(i, SESSIONS.index(d))}
                  for i, m in enumerate(MEMBERS + [JOINED]) for d in short])
    st = M.compute_market_state(engine, AS_OF, calendar=CAL, membership_path=_member_file(tmp_path)).to_dict()
    b = st["variables"]["breadth"]
    assert b["status"] == "no_baseline" and b["n"] == 119 - 49 - 1 and "baseline needs 120" in b["reason"]


def test_an_unreadable_member_file_leaves_breadth_unavailable_and_the_record_builds(engine, tmp_path) -> None:  # noqa: F811
    _seed(engine)
    _seed_members(engine)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL, membership_path=tmp_path / "absent.json").to_dict()
    assert st["variables"]["breadth"] == {
        "group": "breadth", "unit": st["variables"]["breadth"]["unit"], "cadence": "daily_fast",
        "note": st["variables"]["breadth"]["note"], "status": "unavailable", "reason": "error: FileNotFoundError"}
    assert st["source_lineage"]["member_panel"]["status"] == "unreadable"
    assert st["variables"]["vix"]["status"] == "ok"


def test_no_member_closes_stored_means_unavailable(engine, tmp_path) -> None:  # noqa: F811
    _seed(engine)
    st = M.compute_market_state(engine, AS_OF, calendar=CAL, membership_path=_member_file(tmp_path)).to_dict()
    assert st["variables"]["breadth"]["status"] == "unavailable"
    r = st["source_lineage"]["member_panel"]
    assert r["status"] == "read" and r["rows"] == 0 and r["members_with_rows"] == 0


def test_breadth_is_a_variable_with_a_max_age_and_no_longer_pending() -> None:
    assert "breadth" in M.VAR_NAMES and "breadth" not in M.PENDING
    assert M.MAX_AGE["breadth"].unit == "sessions" and M.MAX_AGE["breadth"].limit == 2
    assert M.BREADTH_LOOKBACK_DAYS >= (252 + M.BREADTH_MA_SESSIONS) * 365 / 252 + 20
