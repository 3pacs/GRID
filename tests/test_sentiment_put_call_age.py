"""An old SPY put/call reading must not enter the sentiment score.

Days captured from Schwab are hidden from this score, so the newest row it may
read can be weeks old. On 2026-12-29 it scored a reading from 2026-11-19 at +1.
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import bindparam, Date, text

from intelligence import sentiment_scorer as ss
from tests.test_flows_sentiment_defects import _make_engine

TODAY = date(2026, 12, 29)


@pytest.fixture
def engine(monkeypatch):
    monkeypatch.setattr(ss, "_utc_today", lambda: TODAY)
    return _make_engine()


def _signal(engine, day, ratio, source=None):
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO options_daily_signals (ticker, signal_date, put_call_ratio, wing_iv_metadata) "
            "VALUES ('SPY', :day, :ratio, :meta)"
        ).bindparams(bindparam("day", type_=Date)),
            {"day": day, "ratio": ratio, "meta": None if source is None else '{"source": "%s"}' % source})


def test_the_reading_that_was_forty_days_old_is_left_out(engine):
    _signal(engine, date(2026, 11, 19), 2.06)
    comp = ss._score_put_call_ratio(engine)
    assert comp.abstain_reason == "stale_put_call_ratio"
    assert comp.score == 0.0
    assert comp.obs_date == "2026-11-19"
    assert "2026-11-19" in comp.detail
    assert ss._is_unavailable_component(comp)


@pytest.mark.parametrize(("age", "used"), [(0, True), (5, True), (6, False)])
def test_age_limit_boundary(engine, age, used):
    _signal(engine, TODAY - timedelta(days=age), 0.9)
    comp = ss._score_put_call_ratio(engine)
    assert (comp.abstain_reason is None) is used
    assert comp.score == (0.3 if used else 0.0)
    assert comp.obs_date == (TODAY - timedelta(days=age)).isoformat()


def test_a_private_schwab_day_does_not_freshen_an_old_reading(engine):
    _signal(engine, date(2026, 11, 19), 2.06)
    _signal(engine, TODAY, 1.5, source="schwab")
    comp = ss._score_put_call_ratio(engine)
    assert comp.abstain_reason == "stale_put_call_ratio"
    assert comp.obs_date == "2026-11-19"


def test_a_stale_reading_has_no_weight_in_the_composite(engine):
    _signal(engine, date(2026, 11, 19), 2.06)
    result = ss.compute_sentiment(engine)
    comp = next(c for c in result.components if c.name == "put_call_ratio")
    assert comp.weight == 0.0
    assert "put_call_ratio" not in result.context
