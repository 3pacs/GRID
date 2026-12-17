"""The waterfall e-mail decision on real PostgreSQL: what the monitor stores is what it reads back.

``load_alert_history`` reads ``full_briefing->'alert'`` (JSONB) and ``tripped_conditions`` (TEXT[]) from
``forced_flow_briefings``; the unit tests in ``tests/test_forced_flow_alert_state.py`` stand in for both. Here
the monitor's own DDL, its ``persist_briefing`` and its history read run in a throwaway schema, including rows
of the pre-2026-12-17 shape (no ``alert`` record).
"""

from __future__ import annotations

import json
import os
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
OPEX = CalendarEvent(date(2026, 12, 18), "QUARTERLY_OPEX", "Quarterly OPEX (Dec 2026)", 1)


@pytest.fixture()
def pg():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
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


def _briefing(generated_at: str, *, put_wall: float = 700.0, behind: int = 0) -> MorningBriefing:
    regime = GammaRegimeSnapshot(
        regime="SHORT_GAMMA", spot=688.57, gamma_flip=713.73, put_wall=put_wall, call_wall=700.0,
        aggregate_gex=-1_042_085_190.0, snapshot_date="2026-12-16",
        chain_completed_at="2026-12-16T20:54:18+00:00", spot_obs_date="2026-12-15", schwab_private=True)
    thresholds = scan_thresholds(regime, [OPEX])
    return MorningBriefing(
        generated_at=generated_at, regime=regime, upcoming_events=[OPEX], thresholds=thresholds,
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


def _cycle(engine, briefing: MorningBriefing, sent: list[MorningBriefing]) -> dict:
    def send(b: MorningBriefing) -> bool:
        sent.append(b)
        return True

    with patch.object(ffm, "build_morning_briefing", return_value=briefing), \
            patch("alerts.waterfall_watch.send_waterfall_alert", side_effect=send):
        return ffm.run_forced_flow_cycle(engine)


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
                            "history_read": True, "sent": True}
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
                             "reason": "held: options chain of 2026-12-16 misses 1 completed Session"}
    fresh = _cycle(pg, _briefing("2026-12-17T06:05:00+00:00"), sent)
    assert fresh["alert"]["decision"] == "alert" and len(sent) == 1
    assert [h.usable for h in ffm.load_alert_history(pg)] == [True, False]
