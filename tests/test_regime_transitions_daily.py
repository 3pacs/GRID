"""Transitions on the daily history, one fixed step, with the count behind every probability (#1306).

Held here:

1. The composite is the four regime axes. Data credibility is reported beside it.
2. Every session is labelled the same way (record mode, ``spy_rsi`` not read), from its own market-state record
   and a stored state vector at most 7 calendar days old.
3. The step is one NYSE session: a weekend is one step, a missing session is never bridged.
4. A probability is served only from 30 counts up; below that the payload says ``insufficient_history``.
5. The range read follows the same as-of rule as the single read.
"""
from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import create_engine, text

from intelligence import hmm_regime_transitions as H
from intelligence.regime import classifier as C
from intelligence.regime import market_state as MS
from intelligence.regime import market_state_reader as R
from tests.test_regime_classifier_market_state import MS_20261119, SV_20261119, _inputs, _sv

KNOWN = datetime(2026, 12, 1, tzinfo=UTC)
WRITTEN = "2026-11-25 00:00:00"
STRESS = MS_20261119
CALM = {name: {**reading, "robust_z": 0.0, "percentile": 0.5,
               "value": {"vix_term": 0.9, "spy_vs_50d": 0.01, "spy_vs_200d": 0.02}.get(name, reading["value"])}
        for name, reading in MS_20261119.items()}
STRESS_LABEL = "RISK_OFF | HOLDING | MIXED | STRESS"
CALM_LABEL = "NEUTRAL | HOLDING | MIXED | NORMAL"


def _sessions(n: int, end: date = date(2026, 11, 18)) -> list[date]:
    """The ``n`` NYSE sessions ending at ``end``, oldest first, from the pinned calendar."""
    days = [d for d in MS.xnys_sessions()[2] if d <= end]
    return days[-n:]


def _engine(tmp_path, rows: dict[date, dict | str], computed: str = WRITTEN):
    """``rows``: session -> the seven readings (or a raw record string)."""
    eng = create_engine(f"sqlite:///{tmp_path / 'ms.db'}")
    MS.ensure_table(eng)
    with eng.begin() as c:
        for day, readings in rows.items():
            body = readings if isinstance(readings, str) else json.dumps({"variables": readings})
            c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) "
                           "VALUES (:d, 'market-state/3', :r, :c)"), {"d": day.isoformat(), "r": body, "c": computed})
    return eng


def _vectors(monkeypatch, days: list[date]) -> None:
    monkeypatch.setattr(C, "load_cached_vectors", lambda engine: [_sv(day=d) for d in days])


# ── 1. The composite and data credibility ────────────────────────────────

def test_data_credibility_is_beside_the_composite_not_inside_it():
    result = C.classify_regime(_sv(), _inputs())
    assert result.composite_label == STRESS_LABEL
    assert "CREDIBLE" not in result.composite_label
    assert result.data_credibility.label == "credible"
    payload = result.to_dict()
    assert payload["data_credibility"]["label"] == "credible"
    assert payload["composite_axes"] == ["risk_appetite", "monetary_policy", "economic_cycle", "stress_level"]
    assert [a["axis"] for a in payload["axes"]][-1] == "data_credibility"     # still listed for display
    assert payload["transitions"] is None                                      # a plain classification has none


def test_a_vector_only_composite_drops_credibility_too():
    assert C.classify_regime(_sv()).composite_label == "NEUTRAL | HOLDING | LATE_CYCLE | NORMAL"


def test_the_composite_is_the_same_whatever_the_credibility_reading():
    labels = {C.classify_regime(_sv({**SV_20261119, "crossref_divergence": x}), _inputs()).composite_label
              for x in (0.1, 1.5, 2.5, None)}
    assert labels == {STRESS_LABEL}


# ── 2. One basis for every session ───────────────────────────────────────

def test_the_transition_state_does_not_read_rsi():
    readings = {**CALM, "vix": {**CALM["vix"], "robust_z": -1.2}}       # one risk-on input of four
    oversold = _sv({**SV_20261119, "spy_rsi": -0.9})
    overbought = _sv({**SV_20261119, "spy_rsi": 0.9})
    ms = _inputs(readings)
    assert C.transition_state(oversold, ms) == C.transition_state(overbought, ms)
    served = {C.classify_regime(v, ms).composite_label for v in (oversold, overbought)}
    assert len(served) == 2                                              # the served composite does read it


def test_rsi_can_only_be_left_out_in_record_mode():
    with pytest.raises(ValueError):
        C.classify_regime(_sv(), read_rsi=False)


def test_every_session_is_labelled_from_its_own_record_and_a_near_vector(tmp_path, monkeypatch):
    days = _sessions(9)
    eng = _engine(tmp_path, {d: (STRESS if i % 2 else CALM) for i, d in enumerate(days)})
    _vectors(monkeypatch, [days[0]])
    history = C.daily_state_history(eng, end=days[-1], known_at=KNOWN)
    assert history.problem is None
    kept = [d for d in days if (d - days[0]).days <= C.MAX_VECTOR_CARRY_DAYS]
    assert [s.session for s in history.states] == kept
    assert [s.label for s in history.states] == [STRESS_LABEL if days.index(d) % 2 else CALM_LABEL for d in kept]
    assert {s.vector_date for s in history.states} == {days[0]}
    assert 0 < len(kept) < len(days)
    assert history.dropped == {"no_state_vector_within_carry": len(days) - len(kept)}
    positions = [s.position for s in history.states]
    assert positions == list(range(positions[0], positions[0] + len(kept)))


def test_a_vector_is_carried_seven_days_and_not_eight(tmp_path, monkeypatch):
    day = _sessions(1)[0]
    eng = _engine(tmp_path, {day: CALM})
    _vectors(monkeypatch, [day - timedelta(days=7)])
    assert len(C.daily_state_history(eng, end=day, known_at=KNOWN).states) == 1
    _vectors(monkeypatch, [day - timedelta(days=8)])
    assert C.daily_state_history(eng, end=day, known_at=KNOWN).dropped == {"no_state_vector_within_carry": 1}


def test_a_later_vector_is_never_read_for_an_earlier_session(tmp_path, monkeypatch):
    days = _sessions(3)
    eng = _engine(tmp_path, {days[0]: CALM})
    _vectors(monkeypatch, [days[1]])
    assert C.daily_state_history(eng, end=days[-1], known_at=KNOWN).dropped == {"no_state_vector_within_carry": 1}


def test_unusable_rows_are_left_out_and_counted(tmp_path, monkeypatch):
    days = _sessions(3)
    saturday = next(d for d in (days[-1] + timedelta(days=i) for i in range(1, 8)) if d.weekday() == 5)
    eng = _engine(tmp_path, {days[0]: CALM, days[1]: json.dumps({"variables": "none"}), days[2]: "[1, 2]",
                             saturday: CALM})
    _vectors(monkeypatch, [days[0], saturday])
    history = C.daily_state_history(eng, end=saturday, known_at=KNOWN)
    assert [s.session for s in history.states] == [days[0]]
    assert history.dropped == {"record_unusable": 1, "record_unreadable": 1, "not_a_calendar_session": 1}


# ── 3. The step ──────────────────────────────────────────────────────────

def test_the_step_is_one_session():
    assert C.TRANSITION_STEP_SESSIONS == 1


def test_a_weekend_is_one_step_and_a_missing_session_is_never_bridged(tmp_path, monkeypatch):
    days = _sessions(41)
    decision, past = days[-1], days[:-1]
    friday = next(i for i, d in enumerate(past[:-1]) if (past[i + 1] - d).days == 3)
    missing = past[10] if friday != 10 and friday != 9 else past[20]
    rows = {d: (CALM if i < 35 else STRESS) for i, d in enumerate(past) if d != missing}
    eng = _engine(tmp_path, rows)
    _vectors(monkeypatch, past)
    block = C.regime_transitions(eng, _sv(day=decision), _inputs(CALM, row=past[-1], decision=decision), known_at=KNOWN)
    assert block["step_sessions"] == 1 and block["state"] == CALM_LABEL
    # 40 past sessions, one missing: 39 labelled. 38 consecutive pairs minus the one the gap breaks.
    assert block["history"]["sessions"] == 39
    assert block["history"]["pairs_counted"] == 37
    assert block["history"]["pairs_skipped"] == 1
    # CALM on past[0..34] less the missing one: 34 sessions; every one has a next session except the one before the
    # gap, so 33 counted, one of them into STRESS.
    assert block["state_sessions"] == 34
    assert block["from_count"] == 33
    assert block["next_counts"] == {CALM_LABEL: 32, STRESS_LABEL: 1}
    assert block["status"] == "ok"
    assert block["next"][0] == {"state": CALM_LABEL, "count": 32, "probability": round(32 / 33, 4)}
    assert sum(n["count"] for n in block["next"]) == block["from_count"]
    assert block["stay_probability"] == round(32 / 33, 4)
    assert block["half_life_sessions"] == round(H.half_life_steps(32 / 33), 2)
    assert block["state_frequency"] == round(34 / 39, 4)


def test_counting_takes_only_pairs_exactly_one_step_apart():
    counted = H.count_step_transitions([(0, "A"), (1, "A"), (2, "B"), (4, "B"), (5, "A")])
    assert counted.counts == {"A": {"A": 1, "B": 1}, "B": {"A": 1}}
    assert (counted.pairs_counted, counted.pairs_skipped, counted.observations) == (3, 1, 5)
    assert counted.state_counts == {"A": 3, "B": 2}
    two = H.count_step_transitions([(0, "A"), (1, "A"), (2, "B"), (4, "B"), (5, "A")], step=2)
    assert two.counts == {"A": {"B": 1}, "B": {"B": 1}} and two.pairs_skipped == 1     # position 1 has no 3
    assert H.count_step_transitions([(5, "A"), (4, "B")]).counts == {"B": {"A": 1}}     # order does not matter


def test_counting_refuses_a_repeated_position_and_a_zero_step():
    with pytest.raises(ValueError):
        H.count_step_transitions([(1, "A"), (1, "B")])
    with pytest.raises(ValueError):
        H.count_step_transitions([(1, "A")], step=0)


def test_the_half_life_rule_is_unchanged_for_the_fitted_matrix():
    fitted = H.fit_transition_matrix(["NEUTRAL"] * 20 + ["CRISIS"] * 5)
    for state, stay in fitted.stickiness_per_state.items():
        assert fitted.half_life_days[state] == H.half_life_steps(stay)
    assert H.half_life_steps(1.0) == 365.0 and H.half_life_steps(0.0) == 0.0
    assert H.half_life_steps(0.5) == pytest.approx(1.0)


# ── 4. Counts behind every probability ───────────────────────────────────

@pytest.mark.parametrize("n_from, status", [(29, "insufficient_history"), (30, "ok")])
def test_probabilities_are_served_from_thirty_counts_up(n_from, status):
    counted = H.count_step_transitions([(i, "A") for i in range(n_from)] + [(n_from, "B")])
    row = counted.row("A")
    assert H.MIN_FROM_COUNT == 30
    assert (row["status"], row["from_count"], row["min_from_count"]) == (status, n_from, 30)
    assert row["next_counts"] == {"A": n_from - 1, "B": 1}                 # counts are shown either way
    if status == "ok":
        assert [n["state"] for n in row["next"]] == ["A", "B"]
        assert sum(n["probability"] for n in row["next"]) == pytest.approx(1.0, abs=1e-3)
    else:
        assert row["next"] == [] and row["stay_probability"] is None and row["half_life_steps"] is None


def test_a_state_never_seen_is_insufficient_not_a_guess():
    row = H.count_step_transitions([(0, "A"), (1, "A")]).row("Z")
    assert row["status"] == "insufficient_history" and row["from_count"] == 0 and row["next"] == []


def test_a_thin_history_says_insufficient_and_fills_no_probability(tmp_path, monkeypatch):
    days = _sessions(11)
    eng = _engine(tmp_path, {d: CALM for d in days[:-1]})
    _vectors(monkeypatch, days)
    result = C.classify_regime_with_transitions(eng, _sv(day=days[-1]),
                                                _inputs(CALM, row=days[-2], decision=days[-1]), known_at=KNOWN)
    block = result.transitions
    assert block["status"] == "insufficient_history" and block["from_count"] == 9
    assert block["next"] == [] and block["next_counts"] == {CALM_LABEL: 9}
    assert result.transition_probabilities == {}
    assert result.historical_frequency == 1.0
    json.dumps(result.to_dict())


def test_the_served_payload_carries_probabilities_with_counts(tmp_path, monkeypatch):
    days = _sessions(61)
    eng = _engine(tmp_path, {d: (STRESS if i % 3 == 0 else CALM) for i, d in enumerate(days[:-1])})
    _vectors(monkeypatch, days)
    result = C.classify_regime_with_transitions(eng, _sv(day=days[-1]),
                                                _inputs(CALM, row=days[-2], decision=days[-1]), known_at=KNOWN)
    payload = result.to_dict()
    block = payload["transitions"]
    assert block["status"] == "ok" and block["basis"] == C.TRANSITION_BASIS and block["read_mode"] == "now"
    # 60 past sessions: 20 STRESS, 40 CALM. The newest CALM session has no next one yet, so 39 are counted.
    assert block["state_sessions"] == 40 and block["from_count"] == 39
    assert block["next_counts"] == {CALM_LABEL: 20, STRESS_LABEL: 19}
    assert block["history"]["pairs_counted"] == 59 and block["history"]["pairs_skipped"] == 0
    assert payload["transition_probabilities"] == {CALM_LABEL: round(20 / 39, 3), STRESS_LABEL: round(19 / 39, 3)}
    assert [n["probability"] for n in block["next"]] == [round(20 / 39, 4), round(19 / 39, 4)]
    assert payload["historical_frequency"] == round(40 / 60, 4)
    assert block["history"]["from"] == days[0].isoformat() and block["history"]["to"] == days[-2].isoformat()
    assert block["history"]["max_vector_carry_days"] == 7 and block["history"]["calendar"]
    json.dumps(payload)


def test_the_decision_sessions_own_row_is_not_part_of_the_history(tmp_path, monkeypatch):
    days = _sessions(5)
    eng = _engine(tmp_path, {d: CALM for d in days})
    _vectors(monkeypatch, days)
    block = C.regime_transitions(eng, _sv(day=days[-1]), _inputs(CALM, row=days[-1], decision=days[-1]), known_at=KNOWN)
    assert block["history"]["sessions"] == 4 and block["history"]["to"] == days[-2].isoformat()


def test_the_block_counts_sessions_whose_record_was_written_after_the_fact(tmp_path, monkeypatch):
    days = _sessions(5)
    decision, past = days[-1], days[:-1]
    eng = _engine(tmp_path, {d: CALM for d in past[:2]})            # written 2026-11-25: a backfill for both
    with eng.begin() as c:
        for d, lag in ((past[2], 4), (past[3], 5)):
            c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) "
                           "VALUES (:d, 'market-state/3', :r, :c)"),
                      {"d": d.isoformat(), "r": json.dumps({"variables": CALM}),
                       "c": f"{(d + timedelta(days=lag)).isoformat()} 23:15:00"})
    _vectors(monkeypatch, days)
    block = C.regime_transitions(eng, _sv(day=decision), _inputs(CALM, row=past[-1], decision=decision), known_at=KNOWN)
    assert C.RECORD_TIMELY_DAYS == 4
    assert block["history"]["sessions"] == 4
    assert block["history"]["sessions_written_after_the_fact"] == 3   # a 4-day lag is timely, 5 is not


def test_the_block_says_when_its_state_is_not_the_served_composite():
    class _NoHistory:
        def connect(self):
            raise RuntimeError("no database")

    readings = {**CALM, "vix": {**CALM["vix"], "robust_z": -1.2}}
    block = C.regime_transitions(_NoHistory(), _sv({**SV_20261119, "spy_rsi": -0.9}), _inputs(readings))
    assert block["state_matches_composite"] is False
    assert block["status"] == "unavailable" and block["history"]["problem"]
    same = C.regime_transitions(_NoHistory(), _sv({**SV_20261119, "spy_rsi": None}), _inputs(readings))
    assert same["state_matches_composite"] is True


# ── 5. The range read ────────────────────────────────────────────────────

def test_the_range_read_takes_only_rows_written_by_the_clock(tmp_path):
    days = _sessions(3)
    eng = _engine(tmp_path, {days[0]: CALM, days[1]: CALM})
    with eng.begin() as c:
        c.execute(text("INSERT INTO market_state_daily (as_of_date, rule, record, computed_at) "
                       "VALUES (:d, 'market-state/3', :r, '2026-12-05 00:00:00')"),
                  {"d": days[2].isoformat(), "r": json.dumps({"variables": CALM})})
    read = R.read_decision_history(eng, start=days[0], end=days[2], known_at=KNOWN)
    assert read.problem is None and [r.session for r in read.records] == days[:2]
    later = R.read_decision_history(eng, start=days[0], end=days[2], known_at=datetime(2026, 12, 6, tzinfo=UTC))
    assert [r.session for r in later.records] == days
    assert [r.session for r in R.read_decision_history(eng, start=days[1], end=days[1], known_at=KNOWN).records] \
        == [days[1]]


def test_the_range_read_shows_a_replaced_version_while_it_stood(tmp_path):
    days = _sessions(2)
    eng = _engine(tmp_path, {days[0]: CALM, days[1]: CALM}, computed="2026-11-20 00:00:00")
    with eng.begin() as c:
        c.execute(text("INSERT INTO market_state_daily_revisions (as_of_date, rule, record, computed_at, "
                       "computed_at_by_trigger, superseded_at, superseded_by_xid, operation, reason, run_tag, "
                       "attributed) SELECT as_of_date, rule, record, computed_at, TRUE, '2026-11-28 00:00:00', "
                       "'1', 'UPDATE', 'test', 'test-run', TRUE FROM market_state_daily WHERE as_of_date = :d"),
                  {"d": days[1].isoformat()})
        c.execute(text("UPDATE market_state_daily SET record = :r, computed_at = '2026-11-28 00:00:00' "
                       "WHERE as_of_date = :d"), {"r": json.dumps({"variables": STRESS}), "d": days[1].isoformat()})
    before = R.read_decision_history(eng, start=days[0], end=days[1], known_at=datetime(2026, 11, 27, tzinfo=UTC))
    assert [(r.session, r.from_archive) for r in before.records] == [(days[0], False), (days[1], True)]
    assert before.records[1].record["variables"]["vix"]["robust_z"] == 0.0
    after = R.read_decision_history(eng, start=days[0], end=days[1], known_at=KNOWN)
    assert [(r.session, r.from_archive) for r in after.records] == [(days[0], False), (days[1], False)]
    assert after.records[1].record["variables"]["vix"]["robust_z"] == STRESS["vix"]["robust_z"]


def test_the_range_read_needs_an_aware_clock_and_never_raises_on_a_dead_engine():
    class _Dead:
        def connect(self):
            raise RuntimeError("no database")

    with pytest.raises(ValueError):
        R.read_decision_history(_Dead(), start=date(2026, 1, 2), end=date(2026, 1, 5), known_at=datetime(2026, 1, 6))
    read = R.read_decision_history(_Dead(), start=date(2026, 1, 2), end=date(2026, 1, 5), known_at=KNOWN)
    assert read.records == () and read.problem == "read failed (RuntimeError)"
    history = C.daily_state_history(_Dead(), end=date(2026, 1, 5), known_at=KNOWN)
    assert history.states == () and history.problem == "read failed (RuntimeError)"
