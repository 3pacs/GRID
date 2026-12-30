"""The second regrade gives stored grades the rule new grades follow, and nothing else.

PostgreSQL only, like the first regrade's tests, whose data it shares. CI runs this in the "Options
Schwab-provenance PostgreSQL contract" step, which fails on a skip. The write, its evidence and its undo are the
first script's and are tested there.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from functools import partial

import pytest
from sqlalchemy import text

from intelligence import trust_scorer
from scripts import regrade_stale_price_signals as base
from scripts import regrade_to_session_closes as regrade
from tests.test_options_column_reads import SOURCES, _close, db  # noqa: F401
from tests.test_regrade_stale_price_signals import FIXED, SIGNAL_DAY, _add, _rows, _state, graded  # noqa: F401

pytestmark = pytest.mark.parametrize("db", ["pg"], indirect=True)
END = SIGNAL_DAY + timedelta(days=7)    # 500 on the signal's day, 521 here: +4.2 %


def _run(engine, *, as_of: datetime = FIXED, returns_too: bool = False, earlier=(), live: datetime = FIXED, **kwargs):
    return base.run(engine, fix_live_at=live, planner=partial(
        regrade.plan, as_of=as_of, returns_too=returns_too, earlier=earlier), **kwargs)


def _sql(engine, statement: str, **params) -> None:
    with engine.begin() as conn:
        conn.execute(text(statement), params)


def test_a_grade_is_corrected_saved_and_can_be_put_back(graded, tmp_path) -> None:  # noqa: F811
    _add(graded, 1, ret="0.3")
    _add(graded, 2, ret="4.2")                                              # right return, wrong grade
    _add(graded, 3, ret="4.2", outcome="CORRECT")
    _add(graded, 4, ret="2.5", outcome="CORRECT")
    before, saved = _rows(graded), str(tmp_path / "old.csv.gz")
    summary, code = _run(graded)
    assert code == 0 and _rows(graded) == before
    assert summary["reasons"] == {
        "regrade_by_price": 1, "regrade_by_direction": 1, "same_grade": 1, "same_grade_other_return": 1}
    assert summary["changes_by_type"] == {"options_flow": {"WRONG->CORRECT": 2}}

    summary, code = _run(graded, apply=True, expect=summary["plan_digest"], evidence=saved)
    after = _rows(graded)
    assert (code, summary["written"], _state(saved)) == (0, 2, "committed")
    assert [after[i][:2] for i in (1, 2)] == [("CORRECT", 4.2)] * 2 and [after[i] == before[i] for i in (3, 4)] == [True] * 2
    assert _run(graded)[0]["to_change"] == 0                                # a second run finds nothing
    receipt = json.loads(base._receipt_path(saved).read_text())
    assert receipt["plan_inputs"] == summary["plan_inputs"] and summary["plan_inputs"]["method"] == regrade.METHOD
    assert base.undo(graded, saved)[1] == 0 and _rows(graded) == before


def test_returns_under_an_unchanged_grade_are_a_separate_choice(graded) -> None:  # noqa: F811
    _add(graded, 1, ret="2.5", outcome="CORRECT")
    alone, both = _run(graded)[0], _run(graded, returns_too=True)[0]
    assert (alone["to_change"], both["to_change"]) == (0, 1)
    assert alone["plan_digest"] != both["plan_digest"]


@pytest.mark.parametrize(("change", "sql", "reason"), [
    ({"value": '{"direction": "?"}'}, None, "direction_unknown"),
    ({"at": None}, None, "no_scoring_time"),
    ({}, "DELETE FROM raw_series WHERE obs_date = :end", "end_close_missing"),       # the day before is on record
    ({}, "DELETE FROM raw_series WHERE obs_date = :start", "entry_close_missing"),
    ({}, "UPDATE raw_series SET source_id = :yahoo WHERE obs_date = :end", "end_close_basis_unknown"),
    ({}, "UPDATE raw_series SET value = value / 8 WHERE obs_date > :start", "split_sized_jump"),
    ({}, "UPDATE signal_sources SET ticker = 'MACRO'", "not_priceable"),
    ({}, "UPDATE signal_sources SET outcome_return = NULL", "no_stored_return"),
    ({"source": "insider", "value": '{"direction": "buy", "price": 300}'}, None, "signal_price_on_another_basis"),
    ({"source": "insider", "value": '{"direction": "buy", "price": "NaN"}'}, None, "signal_price_on_another_basis"),
])
def test_a_row_the_rule_cannot_grade_keeps_its_grade(graded, change, sql, reason) -> None:  # noqa: F811
    _add(graded, 1, **change)
    if sql:
        values = {"end": END, "start": SIGNAL_DAY, "yahoo": SOURCES["yfinance"]}
        _sql(graded, sql, **{k: v for k, v in values.items() if f":{k}" in sql})
    summary, code = _run(graded, returns_too=True)
    assert (code, summary["to_change"], summary["reasons"]) == (0, 0, {reason: 1})


def test_a_recorded_split_is_no_move(graded) -> None:  # noqa: F811
    """10 for 1 inside the window: 500 to 52.1 as traded is +4.2 %. A price from the signal is not graded across it."""
    _add(graded, 1)
    _add(graded, 2, source="insider", value='{"direction": "buy", "price": 500}')
    with graded.begin() as conn:
        split_day = SIGNAL_DAY + timedelta(days=2)
        conn.execute(text("UPDATE raw_series SET value = value / 10 WHERE obs_date >= :d"), {"d": split_day})
        _close(conn, "YF:SPY:split_factor", "yfinance", split_day, 10.0)
    assert _run(graded)[0]["reasons"] == {"regrade_by_price": 1, "signal_price_across_a_split": 1}


def test_a_window_that_is_not_over_and_a_later_close_are_not_used(graded) -> None:  # noqa: F811
    _add(graded, 1, day=FIXED.date() - timedelta(days=7))                   # its last session opens later that day
    assert _run(graded)[0]["reasons"] == {"window_not_over": 1}
    _sql(graded, "DELETE FROM signal_sources")
    _add(graded, 1)
    _sql(graded, "UPDATE raw_series SET pull_timestamp = :late WHERE obs_date = :d", late=FIXED + timedelta(hours=1), d=END)
    assert _run(graded)[0]["reasons"] == {"end_close_missing": 1}
    assert _run(graded, as_of=FIXED + timedelta(hours=2))[0]["to_change"] == 1


def test_the_digest_covers_the_plans_inputs(graded, monkeypatch) -> None:  # noqa: F811
    _add(graded, 1)
    other = {"name": "other", "table_oid": 1, "cluster": "1"}
    plans = [_run(graded), _run(graded, as_of=FIXED + timedelta(hours=1)), _run(graded, returns_too=True),
             _run(graded, live=FIXED - timedelta(hours=1))]
    monkeypatch.setattr(regrade, "_database", lambda _conn: other)
    plans.append(_run(graded))
    assert {p[0]["to_change"] for p in plans} == {1} and len({p[0]["plan_digest"] for p in plans}) == 5
    assert plans[-1][0]["plan_inputs"]["database"] == other


def test_the_rule_must_be_live_by_the_as_of_instant(graded) -> None:  # noqa: F811
    ahead = datetime.now(timezone.utc) + timedelta(days=1)
    for live, as_of in ((ahead, ahead), (ahead, FIXED), (FIXED + timedelta(hours=1), FIXED)):
        with pytest.raises(ValueError, match="must be live"):
            _run(graded, live=live, as_of=as_of)
        with pytest.raises(SystemExit):
            regrade.main(["--rule-live-at", live.isoformat(), "--as-of", as_of.isoformat()])


def test_earlier_regrades_are_checked_against_their_receipts(graded) -> None:  # noqa: F811
    wrote = FIXED - timedelta(hours=2)
    _add(graded, 1, at=wrote)
    _add(graded, 2)
    _add(graded, 3, value='{"direction": "?"}')
    _add(graded, 4, ret="4.2", outcome="CORRECT")
    receipt = {"state": "committed", "regraded_at": wrote.isoformat(),
               "database": _run(graded)[0]["plan_inputs"]["database"]}
    summary = _run(graded, earlier=[receipt])[0]
    assert [summary[k] for k in ("to_change", "rewrites_earlier_regrade", "agrees", "cannot_check")] == [2, 1, 1, 1]
    for wrong in ({"state": "undone"}, {"state": "writing"}, {"database": {"name": "other"}}):
        with pytest.raises(ValueError, match="earlier receipt"):
            _run(graded, earlier=[receipt | wrong])


def test_a_grade_made_after_the_rule_that_still_differs_stops_the_write(graded, tmp_path) -> None:  # noqa: F811
    _add(graded, 1)
    _add(graded, 2, at=FIXED + timedelta(hours=1))
    before, digest = _rows(graded), _run(graded)[0]["plan_digest"]
    assert _run(graded, apply=True, expect=digest, evidence=str(tmp_path / "a.gz"))[1] == 5
    assert _rows(graded) == before


def test_the_scorer_gives_the_same_grades(graded, tmp_path, monkeypatch) -> None:  # noqa: F811
    """The same signals, once graded wrongly and corrected here, once pending and graded by the scorer."""
    cases = [
        {}, {"value": '{"direction": "PUT"}'}, {"value": '{"direction": "?"}'},
        {"source": "insider", "value": '{"direction": "buy", "price": 480}'},
        {"source": "insider", "value": '{"direction": "sell"}'},
        *({"day": SIGNAL_DAY + timedelta(days=i)} for i in range(1, 9)),
    ]
    for i, case in enumerate(cases, 1):
        _add(graded, i, ret="-99", **case)
    summary, _ = _run(graded, returns_too=True)
    assert _run(graded, returns_too=True, apply=True, expect=summary["plan_digest"],
                evidence=str(tmp_path / "e.gz"))[1] == 0
    corrected = {i: r[:2] for i, r in _rows(graded).items() if r[1] != -99}
    assert len(corrected) >= 8

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return FIXED

    monkeypatch.setattr(trust_scorer, "datetime", Clock)
    monkeypatch.setattr(trust_scorer, "_ensure_tables", lambda _engine: None)
    _sql(graded, "UPDATE signal_sources SET outcome = 'PENDING', outcome_return = NULL, scored_at = NULL")
    trust_scorer.score_pending_signals(graded)
    with graded.connect() as conn:
        scored = {r[0]: (r[1], float(r[2])) for r in conn.execute(text(
            "SELECT id, outcome, outcome_return FROM signal_sources WHERE outcome IN ('CORRECT', 'WRONG')"))}
    assert scored == corrected
