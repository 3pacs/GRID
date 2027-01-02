"""When the waterfall e-mail is sent (2026-12-17 rework of intelligence.forced_flow_monitor).

Until then every run with a score of 2 or more sent an e-mail: every day from 2026-12-02 to 12-17, three
times on 12-17 (Hermes restarted three times in the run window), with a count of "4/5" that was three
readings and their combination, built on an options chain two days old. These tests pin the four fixes:

* the score counts the four independent conditions, never the compound one;
* an e-mail goes out on a change (new episode, worse, cleared), read from the stored briefings;
* a briefing whose chain misses a completed Session, or whose regime is unknown, sends nothing;
* the briefing reads the owner's Schwab captures (owner decision 2026-12-17).
"""

from __future__ import annotations

import json
from contextlib import ExitStack, contextmanager
from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import alerts.waterfall_watch as ww
import intelligence.forced_flow_monitor as ffm
from intelligence.forced_flow_monitor import (
    COMPOUND_CONDITION,
    AlertState,
    CalendarEvent,
    GammaRegimeSnapshot,
    MorningBriefing,
    alert_state,
    chain_sessions_behind,
    decide_alert,
    risk_score,
    scan_thresholds,
)

UTC = timezone.utc
OPEX = CalendarEvent(date(2026, 12, 18), "QUARTERLY_OPEX", "Quarterly OPEX (Dec 2026)", 1)
FLIP, SHORT, PUT, CATALYST = ("gamma_flip_proximity", "short_gamma_regime", "put_wall_proximity",
                              "high_impact_catalyst_within_5d")


def _state(day: int, *tripped: str, regime: str = "SHORT_GAMMA", compound: bool = False,
           usable: bool = True, sent: str | None = None, hold: str | None = None) -> AlertState:
    return AlertState(day=date(2026, 12, day), regime=regime, tripped=frozenset(tripped), compound=compound,
                      usable=usable, sent=sent, hold=hold)


def _briefing(regime: GammaRegimeSnapshot, events: list[CalendarEvent], *, behind: int | None = 0,
              generated_at: str = "2026-12-17T06:10:25+00:00") -> MorningBriefing:
    thresholds = scan_thresholds(regime, events)
    chain = {}
    if regime.regime != "UNKNOWN":
        chain = {"snapshot_date": regime.snapshot_date, "capture_completed_at": regime.chain_completed_at,
                 "sessions_behind": behind, "spot_obs_date": regime.spot_obs_date,
                 "schwab_private": regime.schwab_private}
    return MorningBriefing(
        generated_at=generated_at, regime=regime, upcoming_events=events, thresholds=thresholds,
        waterfall_risk_score=risk_score(thresholds),
        posture={"lever": "l", "condition": "c", "thesis": "t", "invalidation": "i"}, chain=chain,
    )


def _dec17_regime(**changes) -> GammaRegimeSnapshot:
    """The reading of 2026-12-17: short gamma, SPY under the 700 put wall, 3.7% under the flip."""
    values = dict(regime="SHORT_GAMMA", spot=688.57, gamma_flip=713.73, put_wall=700.0, call_wall=700.0,
                  aggregate_gex=-1_042_085_190.0, snapshot_date="2026-12-16",
                  chain_completed_at="2026-12-16T20:54:18+00:00", spot_obs_date="2026-12-15",
                  schwab_private=True)
    values.update(changes)
    return GammaRegimeSnapshot(**values)


# ── The score ────────────────────────────────────────────────────────────


def test_the_compound_check_is_reported_and_not_counted():
    briefing = _briefing(_dec17_regime(), [OPEX])
    tripped = {t.name for t in briefing.thresholds if t.tripped}
    assert tripped == {SHORT, PUT, CATALYST, COMPOUND_CONDITION}      # what the e-mail called "4/5"
    assert briefing.waterfall_risk_score == 3
    assert briefing.compound_setup is True
    state = alert_state(briefing)
    assert state.score == 3 and state.compound and COMPOUND_CONDITION not in state.tripped


def test_the_score_cannot_exceed_the_four_independent_conditions():
    regime = _dec17_regime(spot=699.0, gamma_flip=705.0)               # inside 1.5% of the flip as well
    briefing = _briefing(regime, [OPEX])
    assert sum(t.tripped for t in briefing.thresholds) == 5
    assert briefing.waterfall_risk_score == 4


def test_the_e_mail_and_the_monitor_name_the_same_compound_check():
    assert ww.COMPOUND_CONDITION == COMPOUND_CONDITION


def test_the_posture_count_matches_the_score():
    briefing = _briefing(_dec17_regime(), [OPEX])
    posture = ffm.build_posture(briefing.regime, briefing.upcoming_events, briefing.thresholds)
    assert posture["tripped_count"] == "3"
    assert "WATERFALL ALERT" in posture["thesis"]


# ── The decision ─────────────────────────────────────────────────────────


def test_a_first_reading_at_the_threshold_alerts():
    decision = decide_alert(_state(17, SHORT, CATALYST), [])
    assert decision.kind == "alert" and decision.reason.startswith("new")


def test_under_the_threshold_with_no_open_episode_sends_nothing():
    assert decide_alert(_state(17, CATALYST), []).kind is None
    assert decide_alert(_state(17, CATALYST), [_state(16, CATALYST)]).kind is None


def test_the_same_reading_is_not_sent_twice():
    """The three e-mails of 2026-12-17: the same briefing built at 06:10, 06:30 and 06:35 UTC."""
    first = _state(17, SHORT, PUT, CATALYST, compound=True, sent="alert")
    again = _state(17, SHORT, PUT, CATALYST, compound=True)
    decision = decide_alert(again, [first])
    assert decision.kind is None and "no worse than the alert sent 2026-12-17" in decision.reason


def test_a_standing_reading_is_not_sent_again_the_next_days():
    history = [_state(16, SHORT, CATALYST), _state(15, SHORT, CATALYST),
               _state(14, SHORT, CATALYST, sent="alert"), _state(11, CATALYST)]
    assert decide_alert(_state(17, SHORT, CATALYST), history).kind is None


def test_more_conditions_than_the_last_alert_sends_another():
    history = [_state(16, SHORT, CATALYST, sent="alert")]
    decision = decide_alert(_state(17, SHORT, PUT, CATALYST), history)
    assert decision.kind == "alert"
    assert "2 -> 3" in decision.reason and PUT in decision.reason


def test_the_compound_setup_coming_on_sends_another():
    history = [_state(14, SHORT, CATALYST, sent="alert")]                 # catalyst 4 Sessions out
    decision = decide_alert(_state(15, SHORT, CATALYST, compound=True), history)
    assert decision.kind == "alert" and "within 3 Sessions" in decision.reason


def test_the_regime_turning_short_sends_another():
    history = [_state(11, FLIP, CATALYST, regime="NEUTRAL", sent="alert")]
    decision = decide_alert(_state(12, SHORT, CATALYST), history)
    assert decision.kind == "alert" and "NEUTRAL -> SHORT_GAMMA" in decision.reason


def test_a_different_pair_at_the_same_count_and_regime_is_not_worse():
    history = [_state(10, FLIP, PUT, regime="NEUTRAL", sent="alert")]
    assert decide_alert(_state(11, FLIP, CATALYST, regime="NEUTRAL"), history).kind is None


def test_easing_and_returning_to_the_alerted_level_is_not_sent_again():
    history = [_state(16, SHORT, CATALYST), _state(15, SHORT, PUT, CATALYST, sent="alert")]
    assert decide_alert(_state(17, SHORT, PUT, CATALYST), history).kind is None


def test_falling_under_the_threshold_sends_one_cleared():
    alerted = _state(16, SHORT, CATALYST, sent="alert")
    decision = decide_alert(_state(17, CATALYST, regime="NEUTRAL"), [alerted])
    assert decision.kind == "cleared" and "2026-12-16" in decision.reason

    cleared = _state(17, CATALYST, regime="NEUTRAL", sent="cleared")
    assert decide_alert(_state(18, CATALYST, regime="NEUTRAL"), [cleared, alerted]).kind is None


def test_a_rise_after_a_cleared_is_a_new_alert():
    history = [_state(17, CATALYST, regime="NEUTRAL", sent="cleared"), _state(16, SHORT, CATALYST, sent="alert")]
    decision = decide_alert(_state(18, SHORT, CATALYST), history)
    assert decision.kind == "alert" and decision.reason.startswith("new")


def test_an_alert_that_was_not_delivered_is_tried_again():
    undelivered = _state(16, SHORT, CATALYST)                              # decided, send failed: sent is None
    decision = decide_alert(_state(17, SHORT, CATALYST), [undelivered, _state(15, CATALYST)])
    assert decision.kind == "alert" and decision.reason.startswith("new")


def test_an_unknown_regime_neither_alerts_nor_clears():
    alerted = _state(16, SHORT, CATALYST, sent="alert")
    unknown = _state(17, CATALYST, regime="UNKNOWN", usable=False, hold="regime unknown")
    decision = decide_alert(unknown, [alerted])
    assert decision.kind is None and decision.reason == "held: regime unknown"
    # ...and it does not end the episode: the next usable reading at the same level stays quiet,
    assert decide_alert(_state(18, SHORT, CATALYST), [unknown, alerted]).kind is None
    # while the next usable reading under the threshold is the one that clears.
    assert decide_alert(_state(18, CATALYST), [unknown, alerted]).kind == "cleared"


def test_a_stale_chain_holds_even_a_worse_reading():
    briefing = _briefing(_dec17_regime(snapshot_date="2026-12-15"), [OPEX], behind=1)
    state = alert_state(briefing)
    assert state.usable is False and "misses 1 completed Session" in state.hold
    assert decide_alert(state, []).kind is None
    assert decide_alert(state, [_state(16, SHORT, CATALYST, sent="alert")]).kind is None


def test_an_unknown_chain_age_is_not_fresh():
    state = alert_state(_briefing(_dec17_regime(), [OPEX], behind=None))
    assert state.usable is False and "age unknown" in state.hold


def test_a_fresh_chain_is_usable():
    state = alert_state(_briefing(_dec17_regime(), [OPEX], behind=0))
    assert state.usable is True and state.hold is None
    assert state.day == date(2026, 12, 17)                                 # 06:10 UTC is 01:10 in New York


def test_the_run_day_is_the_new_york_date():
    state = alert_state(_briefing(_dec17_regime(), [OPEX], generated_at="2026-12-17T03:30:00+00:00"))
    assert state.day == date(2026, 12, 16)


# ── Stored briefings ─────────────────────────────────────────────────────


def _row(day: int, hour: int, regime: str, score: int, names: list[str], alert=None) -> tuple:
    return (datetime(2026, 12, day, hour, 5, tzinfo=UTC), regime, score, names, alert)


def test_a_row_from_before_the_rework_was_e_mailed_when_its_score_was_two_or_more():
    state = ffm._stored_alert_state(_row(16, 6, "SHORT_GAMMA", 4, [SHORT, PUT, CATALYST, COMPOUND_CONDITION]))
    assert state.sent == "alert" and state.usable
    assert state.score == 3 and state.compound and state.day == date(2026, 12, 16)

    quiet = ffm._stored_alert_state(_row(1, 6, "NEUTRAL", 1, [FLIP]))
    assert quiet.sent is None and quiet.usable and quiet.score == 1

    unknown = ffm._stored_alert_state(_row(11, 6, "UNKNOWN", 1, [CATALYST]))
    assert unknown.usable is False and unknown.sent is None


@pytest.mark.parametrize("encode", [lambda a: a, json.dumps])
def test_a_stored_alert_record_is_read_back(encode):
    sent = ffm._stored_alert_state(_row(17, 6, "SHORT_GAMMA", 3, [SHORT, PUT, CATALYST, COMPOUND_CONDITION],
                                        encode({"decision": "alert", "sent": True, "usable": True})))
    assert sent.sent == "alert" and sent.usable

    failed = ffm._stored_alert_state(_row(17, 6, "SHORT_GAMMA", 3, [SHORT, PUT, CATALYST],
                                          encode({"decision": "alert", "sent": False, "usable": True})))
    assert failed.sent is None and failed.usable

    held = ffm._stored_alert_state(_row(17, 6, "SHORT_GAMMA", 3, [SHORT, PUT, CATALYST],
                                        encode({"decision": None, "sent": False, "usable": False})))
    assert held.usable is False and held.sent is None

    cleared = ffm._stored_alert_state(_row(18, 6, "NEUTRAL", 1, [CATALYST],
                                           encode({"decision": "cleared", "sent": True, "usable": True})))
    assert cleared.sent == "cleared"


@pytest.mark.parametrize("delivery,counts_as_sent", [
    ("sent", True), ("pending", True), ("uncertain", True), ("something new", True), (None, True),
    ("not_sent", False), ("none", False)])
def test_only_a_row_marked_not_sent_is_sent_again(delivery, counts_as_sent):
    """A reserved row whose e-mail may have gone out is never a reason to send it again."""
    record = {"decision": "alert", "sent": delivery == "sent", "usable": True, "delivery": delivery}
    state = ffm._stored_alert_state(_row(17, 6, "SHORT_GAMMA", 3, [SHORT, PUT, CATALYST], record))
    assert (state.sent == "alert") is counts_as_sent
    again = decide_alert(_state(17, SHORT, PUT, CATALYST), [state])
    assert (again.kind is None) is counts_as_sent


def test_the_first_run_after_the_rework_stays_quiet_on_the_reading_already_e_mailed():
    """2026-12-18 on the stored rows of 12-16 and 12-17: same three conditions, already sent."""
    history = [ffm._stored_alert_state(_row(17, 6, "SHORT_GAMMA", 4, [SHORT, PUT, CATALYST, COMPOUND_CONDITION])),
               ffm._stored_alert_state(_row(16, 6, "SHORT_GAMMA", 4, [SHORT, PUT, CATALYST, COMPOUND_CONDITION]))]
    current = _state(18, SHORT, PUT, CATALYST, compound=True)
    assert decide_alert(current, history).kind is None


# ── The cycle: decide, send, store ───────────────────────────────────────


class _Conn:
    def execute(self, *_args, **_kwargs) -> None:                          # the advisory lock
        return None


class _Engine:
    """Stands in for the engine: one transaction at a time, nothing else."""

    def __init__(self) -> None:
        self.transactions = 0

    @contextmanager
    def begin(self):
        self.transactions += 1
        yield _Conn()


class _Store:
    """forced_flow_briefings as the cycle sees it: the insert appends, the history read returns newest first."""

    def __init__(self) -> None:
        self.rows: list[tuple] = []
        self.sent: list[MorningBriefing] = []
        self.marks: list[tuple[int, str]] = []

    def insert(self, _conn, briefing: MorningBriefing) -> int:
        payload = json.loads(json.dumps(briefing.to_dict()))               # what the JSONB column holds
        self.rows.append((datetime.fromisoformat(briefing.generated_at), briefing.regime.regime,
                          briefing.waterfall_risk_score, [t.name for t in briefing.thresholds if t.tripped],
                          payload["alert"]))
        return len(self.rows)

    def history(self, _conn, limit: int = ffm.ALERT_HISTORY_ROWS) -> list[AlertState]:
        return [ffm._stored_alert_state(row) for row in reversed(self.rows)][:limit]

    def record(self, _engine, row_id: int, outcome: str) -> str:
        delivery = ffm.DELIVERY_BY_OUTCOME.get(outcome, "uncertain")
        self.rows[row_id - 1][4].update(delivery=delivery, sent=delivery == "sent")
        self.marks.append((row_id, delivery))
        return delivery

    def send(self, briefing: MorningBriefing) -> str:
        self.sent.append(briefing)
        return "sent"


def _run(store: _Store, briefing: MorningBriefing, send=None, record=None, entry=None) -> dict:
    with patch.object(ffm, "build_morning_briefing", return_value=briefing), \
            patch.object(ffm, "_create_tables"), \
            patch.object(ffm, "_read_alert_history", side_effect=store.history), \
            patch.object(ffm, "_insert_briefing", side_effect=store.insert), \
            patch.object(ffm, "record_delivery", side_effect=record or store.record), \
            patch("alerts.waterfall_watch.deliver_waterfall_alert", side_effect=send or store.send):
        return (entry or ffm.forced_flow_cycle)(_Engine())


def test_three_runs_after_three_restarts_send_one_e_mail():
    store = _Store()
    results = [_run(store, _briefing(_dec17_regime(), [OPEX], generated_at=f"2026-12-17T06:{minute}:00+00:00"))
               for minute in ("10", "30", "35")]
    assert len(store.sent) == 1 and len(store.rows) == 3
    assert [r["alert"]["decision"] for r in results] == ["alert", None, None]
    assert [r["alert"]["sent"] for r in results] == [True, False, False]
    assert results[0]["waterfall_risk_score"] == 3
    assert COMPOUND_CONDITION in results[0]["tripped_conditions"]         # still stored by name


def test_an_episode_from_first_alert_to_cleared():
    store = _Store()
    calm = _dec17_regime(regime="NEUTRAL", spot=720.0, gamma_flip=700.0, put_wall=690.0, aggregate_gex=1e8)
    days = [
        ("2026-12-14", _dec17_regime(put_wall=680.0), [CalendarEvent(date(2026, 12, 18), "QUARTERLY_OPEX", "OPEX", 4)]),
        ("2026-12-15", _dec17_regime(put_wall=680.0), [CalendarEvent(date(2026, 12, 18), "QUARTERLY_OPEX", "OPEX", 3)]),
        ("2026-12-16", _dec17_regime(), [CalendarEvent(date(2026, 12, 18), "QUARTERLY_OPEX", "OPEX", 2)]),
        ("2026-12-17", _dec17_regime(), [OPEX]),
        ("2026-12-21", calm, []),
        ("2026-12-22", calm, []),
    ]
    kinds = [_run(store, _briefing(regime, events, generated_at=f"{day}T06:05:00+00:00"))["alert"]["decision"]
             for day, regime, events in days]
    # new (short gamma + catalyst) / compound comes on / put wall adds a third / unchanged / cleared / quiet
    assert kinds == ["alert", "alert", "alert", None, "cleared", None]
    assert len(store.sent) == 4


def test_the_briefing_is_stored_as_pending_before_the_e_mail_is_sent():
    store = _Store()
    seen: list[dict] = []

    def send(briefing: MorningBriefing) -> str:
        seen.append(dict(store.rows[-1][4]))                               # the row exists before the send
        assert briefing.alert["decision"] == "alert" and briefing.alert["reason"].startswith("new")
        return "sent"

    result = _run(store, _briefing(_dec17_regime(), [OPEX]), send=send)
    reserved = {"decision": "alert", "reason": "new: 3 conditions tripped", "usable": True,
                "history_read": True, "sent": False, "delivery": "pending"}
    assert seen == [reserved]
    assert store.rows[0][4] == result["alert"] == {**reserved, "sent": True, "delivery": "sent"}
    assert store.marks == [(1, "sent")]


def test_no_e_mail_due_reserves_nothing_and_marks_nothing():
    store = _Store()
    calm = _dec17_regime(regime="NEUTRAL", spot=720.0, gamma_flip=700.0, put_wall=690.0, aggregate_gex=1e8)
    result = _run(store, _briefing(calm, []))
    assert result["alert"]["delivery"] == "none" and result["alert"]["decision"] is None
    assert store.sent == [] and store.marks == []


def test_a_refused_send_is_stored_as_not_sent_and_tried_on_the_next_run():
    store = _Store()
    first = _run(store, _briefing(_dec17_regime(), [OPEX]), send=lambda _b: "failed")
    assert first["alert"] == {"decision": "alert", "reason": "new: 3 conditions tripped", "usable": True,
                              "history_read": True, "sent": False, "delivery": "not_sent"}
    second = _run(store, _briefing(_dec17_regime(), [OPEX], generated_at="2026-12-17T06:30:00+00:00"))
    assert second["alert"]["sent"] is True and len(store.sent) == 1


def test_a_refused_cleared_e_mail_is_sent_by_the_next_run_and_does_not_end_the_episode_unannounced():
    store = _Store()
    calm = _dec17_regime(regime="NEUTRAL", spot=720.0, gamma_flip=700.0, put_wall=690.0, aggregate_gex=1e8)
    opened = _run(store, _briefing(_dec17_regime(), [OPEX], generated_at="2026-12-17T06:05:00+00:00"))
    refused = _run(store, _briefing(calm, [], generated_at="2026-12-21T06:05:00+00:00"), send=lambda _b: "failed")
    assert (opened["alert"]["decision"], refused["alert"]["decision"]) == ("alert", "cleared")
    assert refused["alert"]["delivery"] == "not_sent" and len(store.sent) == 1

    retried = _run(store, _briefing(calm, [], generated_at="2026-12-22T06:05:00+00:00"))
    assert retried["alert"]["decision"] == "cleared" and retried["alert"]["sent"] is True
    assert "the last alert was sent 2026-12-17" in retried["alert"]["reason"]
    quiet = _run(store, _briefing(calm, [], generated_at="2026-12-23T06:05:00+00:00"))
    assert quiet["alert"]["decision"] is None and len(store.sent) == 2


def test_a_refused_cleared_e_mail_leaves_the_episode_open_for_a_reading_no_worse():
    """The owner never heard "cleared", so the same three conditions coming back are not news."""
    store = _Store()
    calm = _dec17_regime(regime="NEUTRAL", spot=720.0, gamma_flip=700.0, put_wall=690.0, aggregate_gex=1e8)
    _run(store, _briefing(_dec17_regime(), [OPEX], generated_at="2026-12-17T06:05:00+00:00"))
    _run(store, _briefing(calm, [], generated_at="2026-12-21T06:05:00+00:00"), send=lambda _b: "failed")
    back = _run(store, _briefing(_dec17_regime(), [OPEX], generated_at="2026-12-22T06:05:00+00:00"))
    assert back["alert"]["decision"] is None and "no worse than the alert sent 2026-12-17" in back["alert"]["reason"]


def test_a_refused_alert_inside_an_episode_is_compared_with_the_last_one_that_arrived():
    store = _Store()
    two = _dec17_regime(put_wall=680.0)                                    # short gamma + catalyst
    far = [CalendarEvent(date(2026, 12, 18), "QUARTERLY_OPEX", "OPEX", 4)]  # catalyst, compound off
    _run(store, _briefing(two, far, generated_at="2026-12-14T06:05:00+00:00"))
    worse = _run(store, _briefing(_dec17_regime(), far, generated_at="2026-12-15T06:05:00+00:00"),
                 send=lambda _b: "failed")
    assert worse["alert"]["decision"] == "alert" and worse["alert"]["delivery"] == "not_sent"
    again = _run(store, _briefing(_dec17_regime(), far, generated_at="2026-12-16T06:05:00+00:00"))
    assert again["alert"]["decision"] == "alert" and "2 -> 3 conditions" in again["alert"]["reason"]
    assert len(store.sent) == 2


@pytest.mark.parametrize("outcome", ["uncertain", "queued", None])
def test_an_uncertain_send_is_not_sent_again(outcome):
    store = _Store()
    first = _run(store, _briefing(_dec17_regime(), [OPEX]), send=lambda _b: outcome)
    assert first["status"] == "ok" and first["alert"]["sent"] is False
    assert first["alert"]["delivery"] == "uncertain" == store.rows[0][4]["delivery"]
    second = _run(store, _briefing(_dec17_regime(), [OPEX], generated_at="2026-12-17T06:30:00+00:00"))
    assert second["alert"]["decision"] is None and store.sent == []


def test_a_send_that_raises_is_uncertain_and_does_not_lose_the_briefing():
    store = _Store()

    def boom(_briefing: MorningBriefing) -> str:
        raise RuntimeError("smtp")

    result = _run(store, _briefing(_dec17_regime(), [OPEX]), send=boom)
    assert result["status"] == "ok" and result["alert"]["delivery"] == "uncertain" and len(store.rows) == 1
    again = _run(store, _briefing(_dec17_regime(), [OPEX], generated_at="2026-12-17T06:30:00+00:00"))
    assert again["alert"]["decision"] is None


def test_a_process_that_dies_after_the_send_leaves_a_pending_row_and_no_resend():
    """Sent, then killed before the answer was recorded: the reservation alone stops the next run."""
    store = _Store()

    def killed(_engine, _row_id, _outcome):
        raise SystemExit("restart")

    with pytest.raises(SystemExit):
        _run(store, _briefing(_dec17_regime(), [OPEX]), record=killed)
    assert len(store.sent) == 1 and store.rows[0][4]["delivery"] == "pending"
    after = _run(store, _briefing(_dec17_regime(), [OPEX], generated_at="2026-12-17T06:30:00+00:00"))
    assert after["alert"]["decision"] is None and len(store.sent) == 1


def test_a_delivery_mark_that_cannot_be_written_leaves_the_row_pending_and_no_resend():
    store = _Store()

    def unwritable(_engine, _row_id, _outcome):
        raise RuntimeError("permission denied for table forced_flow_briefings")

    first = _run(store, _briefing(_dec17_regime(), [OPEX]), send=lambda _b: "failed", record=unwritable)
    assert first["status"] == "ok" and store.rows[0][4]["delivery"] == "pending"
    after = _run(store, _briefing(_dec17_regime(), [OPEX], generated_at="2026-12-17T06:30:00+00:00"))
    assert after["alert"]["decision"] is None and store.sent == []


@pytest.mark.parametrize("broken", ["_create_tables", "_read_alert_history", "_insert_briefing"])
def test_nothing_is_sent_when_the_alert_record_cannot_be_read_or_written(broken):
    """An unread history is not an empty one, and an alert with no stored receipt could be sent twice."""
    briefing = _briefing(_dec17_regime(), [OPEX])
    parts = {"_create_tables": None, "_read_alert_history": [], "_insert_briefing": 7}
    with ExitStack() as stack:
        stack.enter_context(patch.object(ffm, "build_morning_briefing", return_value=briefing))
        for name, value in parts.items():
            stack.enter_context(patch.object(ffm, name, side_effect=RuntimeError("db: spot 688.57"))
                                if name == broken else patch.object(ffm, name, return_value=value))
        send = stack.enter_context(patch("alerts.waterfall_watch.deliver_waterfall_alert"))
        mark = stack.enter_context(patch.object(ffm, "record_delivery"))
        result = ffm.run_forced_flow_cycle(_Engine())
    send.assert_not_called()
    mark.assert_not_called()
    assert result == {"status": "failed", "error": "briefing not stored, no e-mail (RuntimeError)"}


def test_a_row_id_of_zero_is_not_a_reservation():
    briefing = _briefing(_dec17_regime(), [OPEX])
    with patch.object(ffm, "_create_tables"), patch.object(ffm, "_read_alert_history", return_value=[]), \
            patch.object(ffm, "_insert_briefing", return_value=0), pytest.raises(RuntimeError):
        ffm.reserve_briefing(_Engine(), briefing, alert_state(briefing))


def test_the_decision_and_the_row_share_one_transaction_under_the_lock():
    briefing = _briefing(_dec17_regime(), [OPEX])
    calls: list[str] = []

    class Conn:
        def execute(self, statement, params=None):
            calls.append(" ".join(str(statement).split()))
            assert params == {"key": ffm.ALERT_LOCK_KEY}

    class Engine:
        @contextmanager
        def begin(self):
            calls.append("begin")
            yield Conn()
            calls.append("commit")

    with patch.object(ffm, "_create_tables"), \
            patch.object(ffm, "_read_alert_history", side_effect=lambda _c: calls.append("read") or []), \
            patch.object(ffm, "_insert_briefing", side_effect=lambda _c, _b: calls.append("insert") or 5):
        row_id, decision = ffm.reserve_briefing(Engine(), briefing, alert_state(briefing))
    assert calls == ["begin", "SELECT pg_advisory_xact_lock(:key)", "read", "insert", "commit"]
    assert (row_id, decision.kind) == (5, "alert") and 0 < ffm.ALERT_LOCK_KEY < 2 ** 63


def test_a_stale_chain_sends_nothing_and_is_stored_as_held():
    store = _Store()
    store.rows.append(_row(16, 6, "SHORT_GAMMA", 2, [SHORT, CATALYST]))    # an open episode from before
    result = _run(store, _briefing(_dec17_regime(snapshot_date="2026-12-15"), [OPEX], behind=1))
    assert store.sent == []
    assert result["alert"]["decision"] is None and result["alert"]["usable"] is False
    assert "misses 1 completed Session" in result["alert"]["reason"]


def test_build_morning_briefing_records_the_chain_and_its_age(mock_engine):
    now = datetime(2026, 12, 17, 6, 10, tzinfo=UTC)
    with patch.object(ffm, "check_gamma_regime", return_value=_dec17_regime(snapshot_date="2026-12-15")), \
            patch.object(ffm, "datetime") as clock:
        clock.now.side_effect = lambda tz=None: now.astimezone(tz) if tz else now
        clock.fromisoformat.side_effect = datetime.fromisoformat
        briefing = ffm.build_morning_briefing(mock_engine)
    assert briefing.chain == {
        "snapshot_date": "2026-12-15", "capture_completed_at": "2026-12-16T20:54:18+00:00",
        "sessions_behind": 1, "max_sessions_behind": 0, "spot_obs_date": "2026-12-15", "schwab_private": True,
    }
    assert briefing.to_dict()["chain"] == briefing.chain and briefing.to_dict()["alert"] == {}
    assert alert_state(briefing).usable is False


def test_an_unknown_regime_carries_no_chain(mock_engine):
    unknown = GammaRegimeSnapshot("UNKNOWN", 0.0, None, None, None, 0.0, "2026-12-17")
    with patch.object(ffm, "check_gamma_regime", return_value=unknown):
        briefing = ffm.build_morning_briefing(mock_engine)
    assert briefing.chain == {} and alert_state(briefing).hold.startswith("regime unknown")


# ── What Hermes may keep ─────────────────────────────────────────────────


def _hermes_run(briefing: MorningBriefing, outcome: str = "sent") -> dict:
    with patch.object(ffm, "build_morning_briefing", return_value=briefing), \
            patch.object(ffm, "_create_tables"), \
            patch.object(ffm, "_read_alert_history", return_value=[]), \
            patch.object(ffm, "_insert_briefing", return_value=148), \
            patch.object(ffm, "record_delivery"), \
            patch("alerts.waterfall_watch.deliver_waterfall_alert", return_value=outcome):
        return ffm.run_forced_flow_cycle(_Engine())


def test_hermes_gets_no_schwab_derived_value_from_a_private_use_briefing():
    """Hermes saves this return value in analytical_snapshots, which API routes serve."""
    result = _hermes_run(_briefing(_dec17_regime(), [OPEX]))
    assert result == {"status": "ok", "briefing_id": 148, "upcoming_event_count": 1, "email_sent": True,
                      "private_use": "schwab", "detail": "forced_flow_briefings (owner only)"}
    text = json.dumps(result)
    for leak in ("SHORT_GAMMA", "short_gamma", "put_wall", "tripped", "688", "713", "700", "conditions"):
        assert leak not in text


def test_hermes_keeps_the_full_result_of_a_public_briefing():
    result = _hermes_run(_briefing(_dec17_regime(schwab_private=False), [OPEX]))
    assert result["schwab_private"] is False and result["regime"] == "SHORT_GAMMA"
    assert result["waterfall_risk_score"] == 3 and result["alert"]["decision"] == "alert"


@pytest.mark.parametrize("marker", [True, None, "false", 0, "missing"])
def test_the_summary_fails_closed_unless_the_briefing_is_marked_public(marker):
    full = {"status": "ok", "briefing_id": 9, "regime": "SHORT_GAMMA", "waterfall_risk_score": 3,
            "tripped_conditions": [SHORT], "upcoming_event_count": 2,
            "alert": {"decision": "alert", "reason": "new: 3 conditions tripped", "sent": False}}
    if marker != "missing":
        full["schwab_private"] = marker
    assert ffm.hermes_cycle_summary(full) == {
        "status": "ok", "briefing_id": 9, "upcoming_event_count": 2, "email_sent": False,
        "private_use": "schwab", "detail": "forced_flow_briefings (owner only)"}


def test_a_failed_cycle_is_reported_as_it_is():
    with patch.object(ffm, "build_morning_briefing", side_effect=RuntimeError("calendar")):
        assert ffm.run_forced_flow_cycle(object()) == {"status": "failed", "error": "calendar"}


def test_the_log_line_of_a_private_use_briefing_carries_no_market_value():
    from loguru import logger

    lines: list[str] = []
    sink = logger.add(lines.append, level="INFO", format="{message}")
    try:
        _hermes_run(_briefing(_dec17_regime(), [OPEX]))
        _hermes_run(_briefing(_dec17_regime(schwab_private=False), [OPEX]))
    finally:
        logger.remove(sink)
    private, public = [line for line in lines if line.startswith("Forced flow briefing")]
    assert private.strip() == ("Forced flow briefing stored: id=148 events=1 email=sent "
                               "(private use; see forced_flow_briefings)")
    assert "regime=SHORT_GAMMA score=3" in public


# ── How old the chain is ─────────────────────────────────────────────────


@pytest.mark.parametrize("snapshot, now, behind", [
    # The e-mails of 2026-12-17: Tuesday's chain read on Thursday morning misses Wednesday.
    ("2026-12-15", datetime(2026, 12, 17, 6, 35, tzinfo=UTC), 1),
    ("2026-12-16", datetime(2026, 12, 17, 6, 35, tzinfo=UTC), 0),
    # Friday's chain on Monday morning, and on Saturday: nothing has closed since.
    ("2026-12-11", datetime(2026, 12, 14, 6, 0, tzinfo=UTC), 0),
    ("2026-12-11", datetime(2026, 12, 12, 6, 0, tzinfo=UTC), 0),
    # Wednesday before Thanksgiving, read on the Friday morning: Thursday was no Session.
    ("2026-11-25", datetime(2026, 11, 27, 6, 0, tzinfo=UTC), 0),
    # A Session still open has not been missed; one minute after its close it has.
    ("2026-12-15", datetime(2026, 12, 16, 18, 0, tzinfo=UTC), 0),
    ("2026-12-15", datetime(2026, 12, 16, 21, 1, tzinfo=UTC), 1),
    # The early close of 2026-11-27 (13:00 New York) counts from 18:00 UTC.
    ("2026-11-25", datetime(2026, 11, 27, 18, 1, tzinfo=UTC), 1),
    ("2026-12-01", datetime(2026, 12, 17, 6, 0, tzinfo=UTC), 11),
])
def test_chain_sessions_behind_counts_closed_sessions_on_the_pinned_calendar(snapshot, now, behind):
    assert chain_sessions_behind(snapshot, now) == behind
    assert chain_sessions_behind(date.fromisoformat(snapshot), now) == behind


@pytest.mark.parametrize("snapshot, now", [
    ("not a date", datetime(2026, 12, 17, 6, 0, tzinfo=UTC)),
    (None, datetime(2026, 12, 17, 6, 0, tzinfo=UTC)),
    ("2010-01-04", datetime(2026, 12, 17, 6, 0, tzinfo=UTC)),              # before the pinned calendar
    ("2026-12-16", datetime(2031, 1, 6, 6, 0, tzinfo=UTC)),                # after it
])
def test_chain_age_is_unknown_outside_what_the_calendar_can_answer(snapshot, now):
    assert chain_sessions_behind(snapshot, now) is None


# ── The owner's Schwab captures ──────────────────────────────────────────


@pytest.mark.parametrize("value, admitted", [(None, True), ("", True), ("private-use", True), ("off", False),
                                             (" OFF ", False)])
def test_the_briefing_reads_schwab_captures_unless_the_operator_turns_it_off(mock_engine, monkeypatch,
                                                                           value, admitted):
    if value is None:
        monkeypatch.delenv("GRID_OWNER_SCHWAB", raising=False)
    else:
        monkeypatch.setenv("GRID_OWNER_SCHWAB", value)
    profile = {"ticker": "SPY", "chain_snap_date": "2026-12-16", "spot": 688.57, "regime": "SHORT_GAMMA",
               "gamma_flip": 713.73, "put_wall": 700.0, "call_wall": 700.0, "gex_aggregate": -1_042_085_190.0,
               "chain_capture_completed_at": "2026-12-16T20:54:18.473925+00:00", "spot_obs_date": "2026-12-15"}
    with patch("physics.dealer_gamma.DealerGammaEngine") as engine_cls:
        engine_cls.return_value.compute_latest_completed_gex_profile.return_value = profile
        regime = ffm.check_gamma_regime(mock_engine)
    engine_cls.assert_called_once_with(db_engine=mock_engine, include_schwab=admitted)
    assert regime.schwab_private is admitted
    assert regime.chain_completed_at == "2026-12-16T20:54:18.473925+00:00"
    assert regime.spot_obs_date == "2026-12-15" and regime.snapshot_date == "2026-12-16"


# ── The e-mail ───────────────────────────────────────────────────────────


def _alerted(briefing: MorningBriefing, decision: str = "alert", reason: str = "new: 3 conditions tripped"):
    briefing.alert = {"decision": decision, "reason": reason, "usable": True, "sent": False}
    return briefing


def test_the_headline_counts_four_conditions_and_names_the_compound_setup():
    html = ww._build_html_body(_alerted(_briefing(_dec17_regime(), [OPEX])))
    assert "3/4 checked conditions tripped" in html
    assert "4 supplied conditions: 4 checked, 0 missing-input conditions." in html
    assert "Compound setup (short gamma with a high-impact date within 3 sessions): ON." in html
    assert "is not counted" in html
    assert "Tripped: short gamma regime, put wall proximity, high impact catalyst within 5d<" in html
    assert "Why this email: new: 3 conditions tripped." in html
    assert "has not been tested against what the market did next" in html


def test_the_e_mail_says_which_chain_and_which_close_it_stands_on():
    html = ww._build_html_body(_alerted(_briefing(_dec17_regime(), [OPEX])))
    assert "Options chain: 2026-12-16, capture completed 2026-12-16 20:54 UTC. It is from the latest completed session." in html
    assert "computed at the SPY close of 2026-12-15" in html
    assert "SPY reference close (2026-12-15):</strong> 688.57" in html
    assert "Private use: these numbers may come from the owner&#x27;s Schwab captures. Do not forward." in html


def test_a_public_chain_carries_no_private_use_line():
    html = ww._build_html_body(_alerted(_briefing(_dec17_regime(schwab_private=False), [OPEX])))
    assert "Private use" not in html


def test_the_subject_names_the_chain_day():
    subject = ww.build_alert_subject(_alerted(_briefing(_dec17_regime(), [OPEX])))
    assert subject == "GRID Waterfall Watch - 3/4 checked tripped (SHORT_GAMMA; 3 reported; chain 2026-12-16)"


def test_the_subject_says_when_the_chain_is_behind():
    briefing = _briefing(_dec17_regime(snapshot_date="2026-12-15"), [OPEX], behind=1)
    assert ww.build_alert_subject(briefing).endswith("chain 2026-12-15, 1 session(s) behind)")


def test_a_cleared_e_mail_says_cleared():
    calm = _dec17_regime(regime="NEUTRAL", spot=720.0, gamma_flip=700.0, put_wall=690.0, aggregate_gex=1e8,
                         snapshot_date="2026-12-18", spot_obs_date="2026-12-17")
    briefing = _alerted(_briefing(calm, [], generated_at="2026-12-21T06:05:00+00:00"), "cleared",
                        "back under 2 conditions; the last alert was sent 2026-12-16 with 3")
    assert ww.build_alert_subject(briefing).startswith("GRID Waterfall Watch cleared - 0/4 checked tripped (NEUTRAL;")
    html = ww._build_html_body(briefing)
    assert "Cleared: 0/4 checked conditions tripped" in html and "color:#22C55E" in html
    assert "Compound setup (short gamma with a high-impact date within 3 sessions): off." in html
    with patch("alerts.email._get_settings", return_value=SimpleNamespace(ALERT_EMAIL_ENABLED=True)), \
            patch("alerts.email._send") as send:
        assert ww.send_waterfall_alert(briefing) is True
    assert send.call_args.args[1][0]["accent"] == "green"


@pytest.mark.parametrize("relay,expected", [("sent", "sent"), ("failed", "failed"), ("uncertain", "uncertain"),
                                            ("queued", "uncertain"), (None, "uncertain")])
def test_delivery_waits_for_the_relay_and_passes_its_answer_on(relay, expected):
    briefing = _alerted(_briefing(_dec17_regime(), [OPEX]))
    with patch("alerts.email._send_sync", return_value=relay) as send, patch("alerts.email._send") as threaded:
        assert ww.deliver_waterfall_alert(briefing) == expected
    threaded.assert_not_called()                                           # not the fire-and-forget path
    subject, sections = send.call_args.args
    assert subject == ww.build_alert_subject(briefing) and sections[0]["accent"] == "red"
    assert "Why this email" in sections[0]["body"]


def test_delivery_that_raises_in_the_sender_is_uncertain_and_one_never_built_is_failed():
    briefing = _alerted(_briefing(_dec17_regime(), [OPEX]))
    with patch("alerts.email._send_sync", side_effect=TimeoutError("data phase")):
        assert ww.deliver_waterfall_alert(briefing) == "uncertain"
    with patch("alerts.email._send_sync") as send, patch.object(ww, "_build_html_body", side_effect=ValueError("x")):
        assert ww.deliver_waterfall_alert(briefing) == "failed"
    send.assert_not_called()


def test_the_compound_setup_makes_the_card_red_at_a_score_of_two():
    regime = _dec17_regime(put_wall=680.0)                                 # short gamma + catalyst only
    briefing = _alerted(_briefing(regime, [OPEX]))
    assert briefing.waterfall_risk_score == 2 and briefing.compound_setup
    with patch("alerts.email._get_settings", return_value=SimpleNamespace(ALERT_EMAIL_ENABLED=True)), \
            patch("alerts.email._send") as send:
        assert ww.send_waterfall_alert(briefing) is True
    assert send.call_args.args[1][0]["accent"] == "red"
    assert "not counted in the score" in send.call_args.args[1][0]["body"]
