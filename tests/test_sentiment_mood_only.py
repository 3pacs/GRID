"""Mood readings are real, dated, and never part of the sentiment score.

Three faults: social_sentiment ignored the HEAT_SPIKE rows its own writer
stores, fear_greed was a second copy of VIX labelled as CNN, and both fed the
composite with no forward test behind them.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from intelligence import sentiment_scorer as ss
from tests.test_flows_sentiment_defects import _insert_raw, _make_engine

TODAY = datetime.now(timezone.utc).date()
SOCIAL, CNN, FED = 11, 12, 13


@pytest.fixture(autouse=True)
def _same_day_throughout(monkeypatch):
    """The scorer asks for the date on each call; a run may cross midnight UTC."""
    monkeypatch.setattr(ss, "_utc_today", lambda: TODAY)


@pytest.fixture
def engine():
    eng = _make_engine()
    with eng.begin() as conn:
        conn.execute(text(
            "INSERT INTO source_catalog (id, name) VALUES "
            "(11, 'SocialSentiment'), (12, 'Fear_Greed'), (13, 'SF_Fed_News_Sentiment')"
        ))
    return eng


def _tone(engine, value, day=TODAY, tickers=("SPY", "NVDA", "AAPL"), status="SUCCESS"):
    for t in tickers:
        _insert_raw(engine, f"BSKY:{t}:finbert_compound", day, value, source_id=SOCIAL, status=status)


def _posts(engine, directions, day=TODAY, platform="reddit"):
    with engine.begin() as conn:
        for i, d in enumerate(directions):
            conn.execute(text(
                "INSERT INTO signal_sources (source_type, source_id, ticker, signal_date, signal_type, signal_value) "
                "VALUES ('social', :sid, 'SPY', :day, 'HEAT_SPIKE', :val)"
            ), {"sid": f"{platform}:{i}", "day": day,
                "val": json.dumps(d if not isinstance(d, str) else {"platform": platform, "direction": d})})


# ── social ────────────────────────────────────────────────────────────────

def test_social_reads_heat_spike_direction(engine):
    _posts(engine, ["BULLISH"] * 4 + ["BEARISH"] * 2 + ["NEUTRAL"] * 9)
    comp = ss._score_social_sentiment(engine)
    assert comp.abstain_reason is None
    assert comp.score == pytest.approx((4 - 2) / 6)
    assert "4 bullish, 2 bearish" in comp.detail


def test_social_averages_the_feeds_that_have_a_reading(engine):
    _tone(engine, 0.2)
    _posts(engine, ["BEARISH"] * 5)
    comp = ss._score_social_sentiment(engine)
    assert comp.score == pytest.approx((0.2 - 1.0) / 2)
    assert "Bluesky" in comp.detail and "tracked Reddit author-ticker-days" in comp.detail


@pytest.mark.parametrize("seed", [
    lambda e: None,
    lambda e: _tone(e, 0.4, day=TODAY - timedelta(days=3)),       # stale
    lambda e: _tone(e, 0.4, tickers=("SPY", "NVDA")),             # too few tickers
    lambda e: _tone(e, 0.0, status="FAILED"),                     # a failed pull is not a zero
    lambda e: _tone(e, 0.4, day=TODAY + timedelta(days=1)),       # not known yet
    lambda e: _posts(e, ["BULLISH"] * 4),                         # too few posts
    lambda e: _posts(e, ["NEUTRAL"] * 20),
    lambda e: _posts(e, ["BULLISH"] * 9, platform="twitter"),
    lambda e: _posts(e, ["BULLISH"] * 9, day=TODAY - timedelta(days=4)),
])
def test_social_abstains_without_a_recent_reading(engine, seed):
    seed(engine)
    comp = ss._score_social_sentiment(engine)
    assert comp.abstain_reason == "no_recent_social_reading"
    assert ss._is_unavailable_component(comp)


def _wsb(engine, value, described, fetched=TODAY):
    for t in ("SPY", "NVDA", "AAPL"):
        _insert_raw(engine, f"TRADESTIE:wallstreetbets:{t}:sentiment_score", fetched, value,
                    source_id=SOCIAL, payload={"tradestie_date": described} if described else {})


def test_wallstreetbets_is_dated_by_the_day_it_describes(engine):
    yesterday = TODAY - timedelta(days=1)
    _wsb(engine, 0.3, yesterday.isoformat())
    comp = ss._score_social_sentiment(engine)
    assert comp.score == pytest.approx(0.3)
    assert comp.obs_date == yesterday.isoformat() and str(TODAY) not in comp.detail


@pytest.mark.parametrize("described", [
    (TODAY - timedelta(days=3)).isoformat(),  # old mood, fetched inside the limit
    None, "not a date",
], ids=["old", "unknown", "malformed"])    # no date in a test's name: see test_sffed_news_sentiment.py
def test_wallstreetbets_abstains_when_its_day_is_old_or_unknown(engine, described):
    _wsb(engine, 0.3, described, fetched=TODAY - timedelta(days=2))
    assert ss._score_social_sentiment(engine).abstain_reason == "no_recent_social_reading"


def test_a_malformed_payload_does_not_hide_the_valid_rows(engine):
    _posts(engine, ["BULLISH"] * 5 + [7, ["BEARISH"], None, True])
    comp = ss._score_social_sentiment(engine)
    assert comp.score == 1.0 and "5 bullish, 0 bearish" in comp.detail


def test_one_failed_feed_is_named_and_the_others_still_count(engine):
    _tone(engine, 0.2)
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE signal_sources"))
    comp = ss._score_social_sentiment(engine)
    assert comp.abstain_reason is None and comp.score == pytest.approx(0.2)
    assert "read failed for Reddit" in comp.detail


def test_every_feed_failing_is_not_reported_as_no_data(engine):
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE signal_sources"))
        conn.execute(text("DROP TABLE raw_series"))
    comp = ss._score_social_sentiment(engine)
    assert comp.abstain_reason == "read_failed" and ss._is_unavailable_component(comp)


def test_social_never_averages_tickers_from_different_days(engine):
    _tone(engine, 0.9, day=TODAY - timedelta(days=1), tickers=("MSFT", "AMD"))
    _tone(engine, 0.1)
    assert ss._score_social_sentiment(engine).score == pytest.approx(0.1)


def test_social_tickers_are_ones_the_puller_stores():
    from ingestion.social_sentiment import series_watchlist

    assert set(ss._SOCIAL_TICKERS) <= set(series_watchlist())


# ── fear and greed ────────────────────────────────────────────────────────

def test_fear_greed_is_the_stored_cnn_value(engine):
    _insert_raw(engine, "feargreed.cnn_value", TODAY - timedelta(days=1), 25.0, source_id=CNN)
    comp = ss._score_fear_greed(engine)
    assert (comp.raw_value, comp.score) == (25.0, -0.5)
    assert comp.obs_date == (TODAY - timedelta(days=1)).isoformat()


def test_fear_greed_never_falls_back_to_vix(engine):
    _insert_raw(engine, "YF:^VIX:close", TODAY - timedelta(days=1), 12.0, source_id=1)
    assert ss._score_fear_greed(engine).abstain_reason == "missing_cnn_fear_greed"


@pytest.mark.parametrize("age, value, reason", [
    (5, 60.0, None), (6, 60.0, "stale_cnn_fear_greed"), (0, 140.0, "invalid_cnn_fear_greed"),
])
def test_fear_greed_limits(engine, age, value, reason):
    _insert_raw(engine, "feargreed.cnn_value", TODAY - timedelta(days=age), value, source_id=CNN)
    comp = ss._score_fear_greed(engine)
    assert comp.abstain_reason == reason
    assert ss._is_unavailable_component(comp) is (reason is not None)


# ── news tone ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize("age, reason", [(14, None), (15, "stale_news_tone")])
def test_news_tone_limits(engine, age, reason):
    _insert_raw(engine, "sffed.news_sentiment", TODAY - timedelta(days=age), 0.15, source_id=FED)
    comp = ss._score_news_tone(engine)
    assert comp.abstain_reason == reason
    assert comp.score == (0.15 if reason is None else 0.0)


def test_infinite_news_tone_is_not_a_reading(engine):
    _insert_raw(engine, "sffed.news_sentiment", TODAY, float("inf"), source_id=FED)
    assert ss._score_news_tone(engine).abstain_reason == "invalid_news_tone"


def test_news_tone_abstains_before_the_series_exists(engine):
    assert ss._score_news_tone(engine).abstain_reason == "missing_news_tone"


# ── never in the score ────────────────────────────────────────────────────

def test_mood_never_moves_the_score_even_with_stored_weights(engine, monkeypatch):
    """A sentiment_weights row written before this change still names both components."""
    stored = {**ss.DEFAULT_WEIGHTS, "social_sentiment": 0.5, "fear_greed": 0.5, "news_tone": 0.5}
    monkeypatch.setattr(ss, "_ensure_tables", lambda _e: None)
    monkeypatch.setattr(ss, "_load_weights", lambda _e: (stored, 7))
    monkeypatch.setattr(ss, "_score_momentum", lambda _e: ss.SentimentComponent("momentum", 0.02, 0.4, 0.0, "SPY up"))
    _tone(engine, -1.0)
    _insert_raw(engine, "feargreed.cnn_value", TODAY, 0.0, source_id=CNN)
    _insert_raw(engine, "sffed.news_sentiment", TODAY, -0.7, source_id=FED)

    result = ss.compute_sentiment(engine)
    mood = {c.name: c for c in result.components if c.name in ss.MOOD_ONLY_COMPONENTS}
    assert set(mood) == set(ss.MOOD_ONLY_COMPONENTS)
    assert all(c.score < 0 and c.weight == 0.0 for c in mood.values())
    assert result.score == pytest.approx(0.4)
    assert "momentum" in result.context
    assert result.to_dict()["composite_policy"] == ss.COMPOSITE_POLICY


def test_weight_learning_cannot_bring_mood_back():
    # _update_weights gives every DEFAULT_WEIGHTS name at least 0.05.
    assert not ss.MOOD_ONLY_COMPONENTS & set(ss.DEFAULT_WEIGHTS)


def test_briefing_prompt_says_mood_is_not_a_reason_for_the_score(engine, tmp_path, monkeypatch):
    from tests import test_market_briefing_number_grounding as g

    monkeypatch.setattr(ss, "_ensure_tables", lambda _e: None)
    monkeypatch.setattr(ss, "_load_weights", lambda _e: (dict(ss.DEFAULT_WEIGHTS), 0))
    _insert_raw(engine, "feargreed.cnn_value", TODAY, 25.0, source_id=CNN)
    result = ss.compute_sentiment(engine)
    monkeypatch.setattr(g, "_sentiment_with_proxies", lambda: result)
    llm, _ = g._run_with_sentiment(tmp_path, monkeypatch, "## Action\nWatch the tape.\n")
    user = next(m["content"] for m in llm.calls[0]["messages"] if m["role"] == "user")
    line = next(ln for ln in user.splitlines() if ln.startswith("- fear_greed"))
    assert "25/100" in line and "weight=0%" in line and "not part of the score" in line
