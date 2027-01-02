"""Tests for scripts/waterfall_score_study.py: the pure pieces of the waterfall score forward check.

No database: chain selection, staleness, outcomes, the block bootstrap and the calendar adapter are checked
on made-up numbers. The script's reads go through the Schwab filter and ``store/observations.py``; the two
repository guards (``test_options_raw_read_guard.py``, ``test_raw_series_read_guard.py``) cover that.
"""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import waterfall_score_study as study

DAYS = [date(2026, 6, 1) + timedelta(days=i) for i in range(12) if (date(2026, 6, 1) + timedelta(days=i)).weekday() < 5]


def test_decision_instant_is_0600_utc() -> None:
    assert study.decision_instant(date(2026, 6, 2)) == datetime(2026, 6, 2, 6, 0, tzinfo=UTC)


def test_pick_chain_takes_the_later_day_and_registry_wins_a_tie() -> None:
    a, b = date(2026, 6, 1), date(2026, 6, 2)
    assert study.pick_chain(None, None) is None
    assert study.pick_chain(a, None) == (a, "engine")
    assert study.pick_chain(None, b) == (b, "legacy_reconstruction")
    assert study.pick_chain(a, b) == (b, "legacy_reconstruction")
    assert study.pick_chain(b, b) == (b, "engine")


def test_sessions_behind_counts_sessions_not_calendar_days() -> None:
    monday = date(2026, 6, 8)
    assert study.sessions_behind(DAYS, date(2026, 6, 5), monday) == 0      # Friday's chain on Monday: fresh
    assert study.sessions_behind(DAYS, date(2026, 6, 4), monday) == 1      # Thursday's chain: one behind
    assert study.sessions_behind(DAYS, monday, monday) == 0                # captured before 06:00 UTC that day


def test_episodes_counts_runs() -> None:
    assert study.episodes(np.array([], dtype=bool)) == 0
    assert study.episodes(np.array([1, 1, 0, 1, 0, 0, 1, 1], dtype=bool)) == 3


def test_forward_outcomes_return_and_drawdown() -> None:
    cross = np.array([100.0, 101.0, 99.0, 102.0, 103.0, 104.0])
    low_ratio = np.array([1.0, 0.99, 0.97, 1.0, 1.0, 0.5])
    out = study.forward_outcomes(cross, low_ratio, 0)
    assert out is not None
    assert out[1] == pytest.approx((0.01, -0.0001))               # low 99.99 against the entry close
    assert out[3] == pytest.approx((0.02, 99.0 * 0.97 / 100 - 1))  # the day-2 low is the worst
    assert out[5][1] == pytest.approx(104.0 * 0.5 / 100 - 1)
    # A rising path never shows a positive "drawdown".
    up = study.forward_outcomes(np.array([100.0, 110, 120, 130, 140, 150]), np.ones(6), 0)
    assert up is not None and all(dd == 0.0 for _, dd in up.values())


def test_forward_outcomes_refuses_missing_or_short_data() -> None:
    cross = np.array([100.0, 101.0, np.nan, 102.0, 103.0, 104.0])
    assert study.forward_outcomes(cross, np.ones(6), 0) is None
    assert study.forward_outcomes(np.ones(4), np.ones(4), 0) is None      # no fifth session yet


def test_block_indices_are_whole_circular_blocks() -> None:
    idx = study.block_indices(23, 10, 4, np.random.default_rng(1))
    assert idx.shape == (4, 23) and idx.min() >= 0 and idx.max() < 23
    step = (idx[:, 1:10] - idx[:, :9]) % 23
    assert np.all(step == 1)


def test_bootstrap_finds_a_planted_difference_and_not_an_absent_one() -> None:
    rng = np.random.default_rng(7)
    n = 400
    on = (np.arange(n) // 20) % 2 == 0          # 10 episodes of 20 sessions
    noise = rng.normal(0, 1, n)
    planted = study.contrast(noise + 1.0 * on, on, ~on)
    assert planted["lo"] > 0 and planted["diff"] == pytest.approx(1.0, abs=0.4)
    assert planted["detectable"] == pytest.approx(study.POWER_Z * planted["se"])
    absent = study.contrast(noise, on, ~on)
    assert absent["lo"] < 0 < absent["hi"]
    again = study.contrast(noise, on, ~on)
    assert (again["lo"], again["hi"]) == (absent["lo"], absent["hi"])     # seeded


def test_small_cells_get_no_interval() -> None:
    y = np.arange(60, dtype=float)
    on = np.zeros(60, dtype=bool)
    on[:25] = True                                # one episode only
    cell = study.contrast(y, on, ~on)
    assert "lo" not in cell and cell["interval"].startswith("too few")
    assert cell["n_on"] == 25 and cell["episodes_on"] == 1


def test_slope_and_interaction_statistics() -> None:
    x = np.tile(np.arange(5, dtype=float), 40)
    y = 2.0 * x + 1.0
    assert study.bootstrap(study.slope_stat(y, x), y.size, resamples=200)["value"] == pytest.approx(2.0)
    a = np.tile(np.array([1, 1, 0, 0], dtype=bool), 50)
    b = np.tile(np.array([1, 0, 1, 0], dtype=bool), 50)
    y2 = 1.0 * a + 2.0 * b + 3.0 * (a & b)
    stat = study.interaction_stat(y2, a & b, a & ~b, ~a & b, ~a & ~b)
    assert stat(np.arange(200)[None, :])[0] == pytest.approx(3.0)


def test_file_sessions_drive_the_monitors_calendar() -> None:
    from intelligence.forced_flow_monitor import FomcSchedule, calendar_window

    days = [d for d in (date(2015, 3, 2) + timedelta(days=i) for i in range(70)) if d.weekday() < 5]
    cal = study.FileSessions(days)
    fomc = FomcSchedule(days=(date(2015, 3, 18),), covers_from=date(2015, 1, 1), covers_through=date(2015, 12, 31),
                        source="test", sha256="0" * 64)
    events = calendar_window(date(2015, 3, 16), sessions=cal, fomc=fomc).events
    kinds = {(e.kind, e.event_date, e.trading_days_out) for e in events}
    assert ("FOMC", date(2015, 3, 18), 2) in kinds
    assert ("QUARTERLY_OPEX", date(2015, 3, 20), 4) in kinds
    assert ("JHEQX_ROLL", date(2015, 3, 31), 10) not in kinds     # the roll is 11 sessions out
    assert study.catalyst_within(events, 3) and study.catalyst_within(events, 5)
    assert not study.catalyst_within([e for e in events if e.kind == "QUARTERLY_OPEX"], 3)


def test_tripped_names_are_the_monitors_own_checks() -> None:
    from intelligence.forced_flow_monitor import CalendarEvent, GammaRegimeSnapshot

    snap = GammaRegimeSnapshot(regime="SHORT_GAMMA", spot=100.0, gamma_flip=101.0, put_wall=101.5, call_wall=110.0,
                               aggregate_gex=-1.0, snapshot_date="2026-06-01")
    event = CalendarEvent(event_date=date(2026, 6, 3), kind="FOMC", label="FOMC statement", trading_days_out=2)
    names = study.tripped_names(snap, [event])
    assert set(study.CONDITIONS) | {study.COMPOUND} == set(names)
    assert all(names.values())
    quiet = study.tripped_names(
        GammaRegimeSnapshot(regime="LONG_GAMMA", spot=100.0, gamma_flip=90.0, put_wall=95.0, call_wall=110.0,
                            aggregate_gex=1.0, snapshot_date="2026-06-01"), [])
    assert not any(quiet.values())
