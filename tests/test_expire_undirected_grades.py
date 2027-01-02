"""Grades of signals without a direction end as the scorer ends them now, and can be put back.

PostgreSQL only, like the other regrade tests, whose data it shares. CI runs this in the "Options Schwab-provenance
PostgreSQL contract" step, which fails on a skip.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from functools import partial

import pytest
from sqlalchemy import text

from intelligence import trust_scorer
from scripts import expire_undirected_grades as expire
from scripts import regrade_stale_price_signals as base
from tests.test_options_column_reads import db  # noqa: F401
from tests.test_regrade_stale_price_signals import _add, graded  # noqa: F401

pytestmark = pytest.mark.parametrize("db", ["pg"], indirect=True)
LIVE = datetime(2026, 9, 10, tzinfo=timezone.utc)
AS_OF = datetime(2027, 1, 2, tzinfo=timezone.utc)
OLD, SCORED = date(2026, 6, 1), datetime(2026, 8, 1, tzinfo=timezone.utc)
NONE = '{"note": "volume"}'


@pytest.fixture(autouse=True)
def _clock(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return AS_OF + timedelta(hours=1)

    monkeypatch.setattr(expire, "datetime", Clock)


def _run(engine, *, live: datetime = LIVE, as_of: datetime = AS_OF, **kwargs):
    return base.run(engine, fix_live_at=live, planner=partial(expire.plan, as_of=as_of), **kwargs)


def _sql(engine, statement: str, **params) -> None:
    with engine.begin() as conn:
        conn.execute(text(statement), params)


def _rows(engine) -> dict[int, tuple]:
    with engine.connect() as conn:
        return {r[0]: tuple(r)[1:] for r in conn.execute(text(
            "SELECT id, outcome, outcome_return, scored_at FROM signal_sources ORDER BY id"))}


def test_only_undirected_grades_expire_and_undo_restores_them(graded, tmp_path) -> None:  # noqa: F811
    _add(graded, 1, day=OLD, at=SCORED, value=NONE, ret="1.5")
    _add(graded, 2, day=OLD, at=SCORED, value=NONE)
    _sql(graded, "UPDATE signal_sources SET outcome_return = NULL, ticker = NULL WHERE id = 2")
    _add(graded, 3, day=OLD, at=SCORED)                                     # a call: bullish
    _add(graded, 4, day=OLD, at=None, value=NONE)
    _add(graded, 5, day=OLD, at=SCORED, value=NONE, outcome="PENDING")
    before, saved = _rows(graded), str(tmp_path / "old.csv.gz")
    summary, code = _run(graded)
    assert (code, summary["to_change"]) == (0, 2) and _rows(graded) == before
    assert summary["reasons"] == {"expire": 2, "has_direction": 1, "no_scoring_time": 1}
    assert summary["changes_by_type"] == {"options_flow": {"WRONG->EXPIRED": 2}}

    summary, code = _run(graded, apply=True, expect=summary["plan_digest"], evidence=saved)
    after = _rows(graded)
    assert (code, summary["written"]) == (0, 2)
    assert [after[i][:2] for i in (1, 2)] == [("EXPIRED", None)] * 2
    assert [after[i] == before[i] for i in (3, 4, 5)] == [True] * 3
    assert _run(graded)[0]["to_change"] == 0
    assert base.undo(graded, saved)[1] == 0 and _rows(graded) == before


def test_a_row_changed_after_the_plan_rolls_all_back(graded, tmp_path, monkeypatch) -> None:  # noqa: F811
    for i in (1, 2):
        _add(graded, i, day=OLD, at=SCORED, value=NONE)
    _sql(graded, "UPDATE signal_sources SET outcome_return = NULL WHERE id = 2")
    before, write = _rows(graded), base._write

    def late(conn, rows):
        conn.execute(text("UPDATE signal_sources SET outcome_return = 7 WHERE id = 2"))
        return write(conn, rows)

    monkeypatch.setattr(base, "_write", late)
    digest = _run(graded)[0]["plan_digest"]
    assert _run(graded, apply=True, expect=digest, evidence=str(tmp_path / "x.gz"))[1] == 6
    assert _rows(graded) == before


def test_what_expires_is_what_the_scorer_expires(graded, monkeypatch) -> None:  # noqa: F811
    """The scorer, given the same signals as PENDING, expires exactly the ones the plan does."""
    days = {1: 90, 2: 91}
    for i, back in days.items():
        _add(graded, i, day=AS_OF.date() - timedelta(days=back), at=SCORED, value=NONE)
    _add(graded, 3, day=AS_OF.date() - timedelta(days=97), at=SCORED, value=NONE, source="sec_filing")
    # A government-contract row still dated by calendar quarter, then the same quarter at its fiscal end.
    _add(graded, 4, day=date(2026, 3, 31), at=SCORED, value='{"Year": 2026, "Qtr": 1}', source="quiverquant:gov_contracts")
    _add(graded, 5, day=date(2025, 12, 31), at=SCORED, value='{"Year": 2026, "Qtr": 1}', source="quiverquant:gov_contracts")
    assert _run(graded)[0]["reasons"] == {"expire": 2, "not_past_the_age_limit": 2, "not_trust_evidence": 1}
    _sql(graded, "UPDATE signal_sources SET outcome = 'PENDING'")

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return AS_OF

    monkeypatch.setattr(trust_scorer, "datetime", Clock)
    monkeypatch.setattr(trust_scorer, "_ensure_tables", lambda _: None)
    trust_scorer.score_pending_signals(graded)
    assert {i: r[0] for i, r in _rows(graded).items()} == {
        1: "PENDING", 2: "EXPIRED", 3: "PENDING", 4: "PENDING", 5: "EXPIRED"}


def test_a_grade_newer_than_the_rule_refuses_the_run(graded) -> None:  # noqa: F811
    _add(graded, 1, day=OLD, at=LIVE, value=NONE)
    summary, code = _run(graded)
    assert (code, summary["to_change"], summary["affected_after_fix"]) == (5, 0, 1)


def test_the_digest_covers_the_instants(graded) -> None:  # noqa: F811
    _add(graded, 1, day=OLD, at=SCORED, value=NONE)
    plans = [_run(graded), _run(graded, as_of=AS_OF - timedelta(hours=1)), _run(graded, live=LIVE - timedelta(hours=1))]
    assert {p[0]["to_change"] for p in plans} == {1} and len({p[0]["plan_digest"] for p in plans}) == 3
    with pytest.raises(ValueError, match="must be live"):
        _run(graded, live=AS_OF, as_of=LIVE)
