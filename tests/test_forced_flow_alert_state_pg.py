"""The waterfall e-mail decision on real PostgreSQL: what the monitor stores is what it reads back.

``load_alert_history`` reads ``full_briefing->'alert'`` (JSONB) and ``tripped_conditions`` (TEXT[]) from
``forced_flow_briefings``; the unit tests in ``tests/test_forced_flow_alert_state.py`` stand in for both. Here
the monitor's own DDL, its reservation (``reserve_briefing``: advisory lock, history read and insert in one
transaction), its delivery mark and its history read run in a throwaway schema, including rows of the
pre-2026-12-17 shape (no ``alert`` record) and two runs at once.
"""

from __future__ import annotations

import json
import os
import threading
from datetime import date, datetime, timezone
from unittest.mock import patch
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url

import intelligence.forced_flow_monitor as ffm
from intelligence.forced_flow_monitor import (
    COMPOUND_CONDITION,
    CalendarEvent,
    GammaRegimeSnapshot,
    MorningBriefing,
    risk_score,
    scan_thresholds,
)

UTC = timezone.utc
# Set by the dedicated CI step (.github/workflows/test.yml, "Forced-flow alert PostgreSQL contract") so a
# missing database fails that step instead of skipping every test in it.
REQUIRE_ENV = "REQUIRE_FORCED_FLOW_ALERT_PG"
OPEX = CalendarEvent(date(2026, 12, 18), "QUARTERLY_OPEX", "Quarterly OPEX (Dec 2026)", 1)


@pytest.fixture()
def pg():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        if os.environ.get(REQUIRE_ENV) == "1":
            pytest.fail(f"GRID_TEST_DB_URL is not set ({REQUIRE_ENV}=1)")
        pytest.skip("GRID_TEST_DB_URL is required for disposable PostgreSQL proof")
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("forced-flow alert PG test requires a local disposable test database")
    schema = "ffm_alert_" + uuid4().hex[:12]
    admin = create_engine(url)
    with admin.begin() as conn:
        conn.execute(text("CREATE SCHEMA " + schema))  # generated identifier, not input
    engine = create_engine(url, connect_args={"options": "-csearch_path=" + schema})
    yield engine
    engine.dispose()
    with admin.begin() as conn:
        conn.execute(text("DROP SCHEMA " + schema + " CASCADE"))
    admin.dispose()


def _briefing(generated_at: str, *, put_wall: float = 700.0, behind: int = 0, regime: str = "SHORT_GAMMA",
              events: list[CalendarEvent] | None = None) -> MorningBriefing:
    events = [OPEX] if events is None else events
    regime = GammaRegimeSnapshot(
        regime=regime, spot=688.57, gamma_flip=713.73, put_wall=put_wall, call_wall=700.0,
        aggregate_gex=-1_042_085_190.0, snapshot_date="2026-12-16",
        chain_completed_at="2026-12-16T20:54:18+00:00", spot_obs_date="2026-12-15", schwab_private=True)
    thresholds = scan_thresholds(regime, events)
    return MorningBriefing(
        generated_at=generated_at, regime=regime, upcoming_events=events, thresholds=thresholds,
        waterfall_risk_score=risk_score(thresholds),
        posture={"lever": "l", "condition": "c", "thesis": "t", "invalidation": "i"},
        chain={"snapshot_date": regime.snapshot_date, "sessions_behind": behind, "schwab_private": True},
    )


def _legacy_row(engine, generated_at: datetime, regime: str, score: int, names: list[str]) -> None:
    """A row as the monitor wrote it before 2026-12-17: the compound check counted, no alert record."""
    ffm._ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO forced_flow_briefings (generated_at, regime, waterfall_risk_score, "
                 "tripped_conditions, full_briefing) VALUES (:at, :regime, :score, :names, CAST(:full AS JSONB))"),
            {"at": generated_at, "regime": regime, "score": score, "names": names,
             "full": json.dumps({"regime": {"regime": regime}, "waterfall_risk_score": score})},
        )


def _cycle(engine, briefing: MorningBriefing, sent: list[MorningBriefing], outcome: str = "sent") -> dict:
    def send(b: MorningBriefing) -> str:
        sent.append(b)
        return outcome

    with patch.object(ffm, "build_morning_briefing", return_value=briefing), \
            patch("alerts.waterfall_watch.deliver_waterfall_alert", side_effect=send):
        return ffm.forced_flow_cycle(engine)


def _alert_records(engine) -> list[dict]:
    with engine.connect() as conn:
        return [row[0] for row in conn.execute(
            text("SELECT full_briefing->'alert' FROM forced_flow_briefings ORDER BY id")).fetchall()]


def test_an_empty_table_reads_as_no_history(pg) -> None:
    assert ffm.load_alert_history(pg) == []


def test_three_runs_in_one_window_send_one_e_mail_and_store_three_rows(pg) -> None:
    sent: list[MorningBriefing] = []
    results = [_cycle(pg, _briefing(f"2026-12-17T06:{minute}:00+00:00"), sent) for minute in ("10", "30", "35")]
    assert [r["alert"]["decision"] for r in results] == ["alert", None, None]
    assert len(sent) == 1 and all(r["briefing_id"] > 0 for r in results)

    history = ffm.load_alert_history(pg)
    assert [h.sent for h in history] == [None, None, "alert"]             # newest first
    assert all(h.usable and h.score == 3 and h.compound and h.day == date(2026, 12, 17) for h in history)
    assert COMPOUND_CONDITION not in history[0].tripped

    with pg.connect() as conn:
        stored = conn.execute(text("SELECT full_briefing->'alert', full_briefing->'chain'->>'schwab_private', "
                                   "waterfall_risk_score FROM forced_flow_briefings ORDER BY id")).fetchall()
    assert stored[0][0] == {"decision": "alert", "reason": "new: 3 conditions tripped", "usable": True,
                            "history_read": True, "sent": True, "delivery": "sent"}
    assert stored[1][0]["delivery"] == "none"
    assert stored[1][0]["decision"] is None and "no worse than the alert sent 2026-12-17" in stored[1][0]["reason"]
    assert [row[1] for row in stored] == ["true"] * 3 and [row[2] for row in stored] == [3] * 3


def test_rows_from_before_the_rework_count_as_already_e_mailed(pg) -> None:
    names = ["short_gamma_regime", "put_wall_proximity", "high_impact_catalyst_within_5d", COMPOUND_CONDITION]
    _legacy_row(pg, datetime(2026, 12, 16, 6, 1, tzinfo=UTC), "SHORT_GAMMA", 4, names)
    _legacy_row(pg, datetime(2026, 12, 17, 6, 35, tzinfo=UTC), "SHORT_GAMMA", 4, names)

    history = ffm.load_alert_history(pg)
    assert [(h.day, h.sent, h.score, h.compound) for h in history] == [
        (date(2026, 12, 17), "alert", 3, True), (date(2026, 12, 16), "alert", 3, True)]

    sent: list[MorningBriefing] = []
    same = _cycle(pg, _briefing("2026-12-18T06:05:00+00:00"), sent)
    assert same["alert"]["decision"] is None and sent == []


def test_a_stale_briefing_is_stored_as_held_and_skipped_by_the_next_run(pg) -> None:
    sent: list[MorningBriefing] = []
    held = _cycle(pg, _briefing("2026-12-16T06:05:00+00:00", behind=1), sent)
    assert held["alert"] == {"decision": None, "usable": False, "history_read": True, "sent": False,
                             "delivery": "none",
                             "reason": "held: options chain of 2026-12-16 misses 1 completed Session"}
    fresh = _cycle(pg, _briefing("2026-12-17T06:05:00+00:00"), sent)
    assert fresh["alert"]["decision"] == "alert" and len(sent) == 1
    assert [h.usable for h in ffm.load_alert_history(pg)] == [True, False]


def test_two_runs_at_once_send_one_e_mail(pg) -> None:
    """Both runs hold their briefing before either has stored one; the lock lets one decide at a time."""
    sent: list[MorningBriefing] = []
    results: list[dict] = []
    ready = threading.Barrier(2)
    real_reserve = ffm.reserve_briefing

    def reserve(engine, briefing, state):
        ready.wait(timeout=10)                                             # both past the build, neither stored
        return real_reserve(engine, briefing, state)

    def run() -> None:
        results.append(ffm.forced_flow_cycle(pg))

    briefings = iter([_briefing("2026-12-17T06:10:00+00:00"), _briefing("2026-12-17T06:10:01+00:00")])
    hand_out = threading.Lock()

    def build(_engine) -> MorningBriefing:
        with hand_out:
            return next(briefings)

    def send(b: MorningBriefing) -> str:
        sent.append(b)
        return "sent"

    with patch.object(ffm, "build_morning_briefing", side_effect=build), \
            patch.object(ffm, "reserve_briefing", side_effect=reserve), \
            patch("alerts.waterfall_watch.deliver_waterfall_alert", side_effect=send):
        workers = [threading.Thread(target=run) for _ in range(2)]                # on an empty schema: no table yet
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30)
    assert not any(worker.is_alive() for worker in workers)
    assert sorted(str(r["alert"]["decision"]) for r in results) == ["None", "alert"]
    assert len(sent) == 1
    assert sorted(a["delivery"] for a in _alert_records(pg)) == ["none", "sent"]


def test_a_run_killed_after_the_send_leaves_a_pending_row_that_is_not_sent_again(pg) -> None:
    sent: list[MorningBriefing] = []
    with patch.object(ffm, "record_delivery", side_effect=SystemExit("restart")), pytest.raises(SystemExit):
        _cycle(pg, _briefing("2026-12-17T06:10:00+00:00"), sent)
    assert len(sent) == 1 and [a["delivery"] for a in _alert_records(pg)] == ["pending"]
    assert [h.sent for h in ffm.load_alert_history(pg)] == ["alert"]

    after = _cycle(pg, _briefing("2026-12-17T06:30:00+00:00"), sent)
    assert after["alert"]["decision"] is None and len(sent) == 1


def test_a_refused_send_is_marked_not_sent_and_the_next_run_sends(pg) -> None:
    sent: list[MorningBriefing] = []
    refused = _cycle(pg, _briefing("2026-12-17T06:10:00+00:00"), sent, outcome="failed")
    assert refused["alert"]["delivery"] == "not_sent" and refused["alert"]["sent"] is False
    assert _alert_records(pg)[0] == {"decision": "alert", "reason": "new: 3 conditions tripped", "usable": True,
                                     "history_read": True, "sent": False, "delivery": "not_sent"}
    retried = _cycle(pg, _briefing("2026-12-17T06:30:00+00:00"), sent)
    assert retried["alert"]["decision"] == "alert" and retried["alert"]["sent"] is True
    assert [a["delivery"] for a in _alert_records(pg)] == ["not_sent", "sent"]


def test_an_uncertain_send_is_stored_as_uncertain_and_not_sent_again(pg) -> None:
    sent: list[MorningBriefing] = []
    first = _cycle(pg, _briefing("2026-12-17T06:10:00+00:00"), sent, outcome="uncertain")
    assert first["alert"]["delivery"] == "uncertain" and _alert_records(pg)[0]["sent"] is False
    again = _cycle(pg, _briefing("2026-12-17T06:30:00+00:00"), sent)
    assert again["alert"]["decision"] is None and len(sent) == 1


def test_an_unreadable_history_sends_nothing_and_stores_nothing(pg) -> None:
    sent: list[MorningBriefing] = []
    ffm._ensure_tables(pg)
    with patch.object(ffm, "_read_alert_history", side_effect=RuntimeError("canceling statement")):
        result = _cycle(pg, _briefing("2026-12-17T06:10:00+00:00"), sent)
    assert result == {"status": "failed", "error": "briefing not stored, no e-mail (RuntimeError)"}
    assert sent == [] and _alert_records(pg) == []


def test_marking_a_row_that_is_not_there_raises(pg) -> None:
    ffm._ensure_tables(pg)
    with pytest.raises(RuntimeError):
        ffm.record_delivery(pg, 999, "sent")


def test_a_refused_cleared_e_mail_is_sent_by_the_next_run(pg) -> None:
    sent: list[MorningBriefing] = []
    _cycle(pg, _briefing("2026-12-17T06:10:00+00:00"), sent)
    calm = {"put_wall": 600.0, "regime": "NEUTRAL", "events": []}
    refused = _cycle(pg, _briefing("2026-12-21T06:10:00+00:00", **calm), sent, outcome="failed")
    assert refused["alert"]["decision"] == "cleared" and refused["alert"]["delivery"] == "not_sent"
    assert [(h.sent, h.unsent) for h in ffm.load_alert_history(pg)] == [(None, "cleared"), ("alert", None)]

    retried = _cycle(pg, _briefing("2026-12-22T06:10:00+00:00", **calm), sent)
    assert retried["alert"]["decision"] == "cleared" and retried["alert"]["sent"] is True
    assert [a["delivery"] for a in _alert_records(pg)] == ["sent", "not_sent", "sent"]
