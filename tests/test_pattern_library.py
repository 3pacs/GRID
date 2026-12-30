"""
Tests for intelligence/pattern_library.py — analog matching base-rate engine.

Covers:
- Pure math helpers (cosine similarity, normalizers, percentiles)
- compute_base_rate classification + percentile sanity
- find_nearest_analogs ordering + identity
- confidence_signal_from_base_rates: which side, how far beyond chance
- the market inputs: missing, stale and flat ones are missing, not neutral, and
  a past day sees only what was public then
- independent_returns: windows that don't overlap, by similarity
- read_forward_returns over stored closes: only completed ones known at the
  decision instant, on one share basis, and a missing source is an error
- build_pattern_match_report happy path, insufficient and overlapping analogs
- Frozen dataclass to_dict roundtrip
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import pytest

from ingestion.market_calendar import trading_days_between
from intelligence.pattern_library import (
    BaseRateDistribution,
    DEFAULT_K_NEAREST,
    FORWARD_HORIZONS_DAYS,
    ForwardWindow,
    HistoricalAnalog,
    LOOKBACK_DAYS_DEFAULT,
    MIN_ANALOGS_FOR_BASE_RATE,
    MarketStateVector,
    PatternMatchReport,
    PriceHistoryUnavailable,
    STATE_VECTOR_DIM,
    STATE_VECTOR_FEATURES,
    TRIAL_ID,
    build_pattern_match_report,
    build_state_vector,
    comparable_states,
    compute_base_rate,
    confidence_signal_from_base_rates,
    cosine_similarity,
    find_nearest_analogs,
    independent_returns,
    load_state_inputs,
    normalize_clamp_div,
    normalize_zscore,
    query_historical_states,
    read_forward_returns,
    rule_sha256,
)

NY = ZoneInfo("America/New_York")


def ny(d: date, hh: int, mm: int = 0) -> datetime:
    return datetime(d.year, d.month, d.day, hh, mm, tzinfo=NY)


class FakeDB:
    """Stored observations, answering the shared readers' window queries."""

    def __init__(self, fail: str | None = None) -> None:
        self.rows: list[tuple] = []  # series, date, value, pulled, source
        self.fail = fail

    def add(self, sid: str, d: date, value: float, pulled: datetime, source: str) -> None:
        self.rows.append((sid, d, value, pulled, source))

    def close(self, ticker: str, d: date, value: float, pulled: datetime | None = None,
              source: str = "TIINGO") -> None:
        self.add(f"YF:{ticker}:close", d, value, pulled or ny(d, 17, 30), source)

    def connect(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, stmt, params):
        sql, p = str(stmt), dict(params)
        assert "raw_series" in sql, "prices and inputs come from the stored observations"
        if self.fail and self.fail in p["sid"]:
            raise RuntimeError("relation does not exist")
        upto = p.get("as_of", p.get("end"))
        rows = [(*r, i) for i, r in enumerate(self.rows)
                if r[0] == p["sid"]
                and (p.get("source") is None or r[4].lower() == p["source"].lower())
                and (p["start"] is None or r[1] >= p["start"])
                and (upto is None or r[1] <= upto)
                and (p["as_of_ts"] is None or r[3] <= p["as_of_ts"])]
        by_id = "r.id" in sql
        rows.sort(key=lambda r: (r[1], -r[3].timestamp(), -r[5] if by_id else 0))
        return SimpleNamespace(fetchall=lambda: [
            (*r[1:5], *((r[5],) if by_id else (None,) if "raw_payload" in sql else ())) for r in rows])


# ── Cosine similarity ─────────────────────────────────────────────────────

class TestCosineSimilarity:
    def test_identical(self):
        v = (1.0, 2.0, 3.0, 4.0)
        assert cosine_similarity(v, v) == pytest.approx(1.0, abs=1e-9)

    def test_orthogonal(self):
        a = (1.0, 0.0)
        b = (0.0, 1.0)
        assert cosine_similarity(a, b) == pytest.approx(0.0, abs=1e-9)

    def test_opposite(self):
        a = (1.0, 2.0, 3.0)
        b = (-1.0, -2.0, -3.0)
        assert cosine_similarity(a, b) == pytest.approx(-1.0, abs=1e-9)

    def test_zero_norm(self):
        a = (0.0, 0.0, 0.0)
        b = (1.0, 1.0, 1.0)
        assert cosine_similarity(a, b) == 0.0

    def test_length_mismatch(self):
        assert cosine_similarity((1.0, 2.0), (1.0, 2.0, 3.0)) == 0.0


# ── Normalizers ───────────────────────────────────────────────────────────

class TestNormalizeZscore:
    def test_none_returns_zero(self):
        assert normalize_zscore(None, mean=0.0, std=1.0) == 0.0

    def test_clamping_high(self):
        # value 10 sigma above mean should clamp to +1 (clamp/clamp)
        assert normalize_zscore(10.0, mean=0.0, std=1.0, clamp=3.0) == pytest.approx(1.0)

    def test_clamping_low(self):
        assert normalize_zscore(-10.0, mean=0.0, std=1.0, clamp=3.0) == pytest.approx(-1.0)

    def test_zero_std(self):
        assert normalize_zscore(5.0, mean=0.0, std=0.0) == 0.0

    def test_one_sigma(self):
        # 1 sigma above mean with clamp 3 -> 1/3
        assert normalize_zscore(1.0, mean=0.0, std=1.0, clamp=3.0) == pytest.approx(1.0 / 3.0)


class TestNormalizeClampDiv:
    def test_none(self):
        assert normalize_clamp_div(None, lo=0.0, hi=5.0, scale=5.0) == 0.0

    def test_clamps_then_divides(self):
        assert normalize_clamp_div(10.0, lo=0.0, hi=5.0, scale=5.0) == pytest.approx(1.0)
        assert normalize_clamp_div(2.5, lo=0.0, hi=5.0, scale=5.0) == pytest.approx(0.5)


# ── compute_base_rate ─────────────────────────────────────────────────────

class TestComputeBaseRate:
    def test_60_pct_wins(self):
        # 60 returns of +2%, 40 returns of -2% -> 60% wins, 40% losses
        returns = [2.0] * 60 + [-2.0] * 40
        dist = compute_base_rate(returns, threshold_pct=0.5, horizon_days=7)
        assert dist.win_pct == pytest.approx(0.6)
        assert dist.loss_pct == pytest.approx(0.4)
        assert dist.flat_pct == pytest.approx(0.0)
        assert dist.n_analogs == 100
        assert dist.sufficient_sample is True

    def test_empty(self):
        dist = compute_base_rate([], horizon_days=7)
        assert dist.n_analogs == 0
        assert dist.sufficient_sample is False
        assert dist.win_pct == 0.0

    def test_percentile_sanity(self):
        # 21 returns from -10 to +10 in steps of 1
        returns = [float(x) for x in range(-10, 11)]
        dist = compute_base_rate(returns, threshold_pct=0.5, horizon_days=7)
        assert dist.p05_return_pct < dist.median_return_pct < dist.p95_return_pct
        assert dist.median_return_pct == pytest.approx(0.0, abs=1e-9)

    def test_insufficient_sample_below_min(self):
        returns = [1.0] * (MIN_ANALOGS_FOR_BASE_RATE - 1)
        dist = compute_base_rate(returns, horizon_days=7)
        assert dist.sufficient_sample is False

    def test_nan_handled_as_flat(self):
        returns = [float("nan"), float("nan"), 2.0, -2.0]
        dist = compute_base_rate(returns, threshold_pct=0.5, horizon_days=7)
        # NaN counted as flat for the tally
        assert dist.flat_pct == pytest.approx(0.5)
        assert dist.n_analogs == 4


# ── find_nearest_analogs ──────────────────────────────────────────────────

class TestFindNearestAnalogs:
    def test_query_matches_one_exactly(self):
        history = [
            (date(2024, 1, 1), (1.0, 0.0, 0.0)),
            (date(2024, 1, 2), (0.0, 1.0, 0.0)),
            (date(2024, 1, 3), (1.0, 0.0, 0.0)),  # identical to query
        ]
        result = find_nearest_analogs((1.0, 0.0, 0.0), history, k=3)
        assert result[0][1] == pytest.approx(1.0)

    def test_returns_k_sorted_desc(self):
        history = [
            (date(2024, 1, i + 1), (float(i), 1.0, 0.0)) for i in range(10)
        ]
        result = find_nearest_analogs((5.0, 1.0, 0.0), history, k=3)
        assert len(result) == 3
        sims = [s for _, s in result]
        assert sims == sorted(sims, reverse=True)

    def test_empty_history(self):
        assert find_nearest_analogs((1.0, 0.0), [], k=5) == []


# ── confidence_signal_from_base_rates ─────────────────────────────────────

class TestConfidenceSignal:
    def _make_dist(self, n: int, win: float) -> BaseRateDistribution:
        return BaseRateDistribution(
            horizon_days=7,
            n_analogs=n,
            win_pct=win,
            loss_pct=1.0 - win,
            flat_pct=0.0,
            median_return_pct=0.0,
            p05_return_pct=-1.0,
            p95_return_pct=1.0,
            mean_return_pct=0.0,
            std_return_pct=1.0,
            sufficient_sample=n >= MIN_ANALOGS_FOR_BASE_RATE,
        )

    def _signal(self, n: int, win: float, direction: str | None = "bullish") -> float:
        return confidence_signal_from_base_rates(
            {7: self._make_dist(n, win)}, horizon=7, direction=direction
        )

    def test_seventy_percent_wins_is_not_disagreement(self):
        # The audited case: 0.70 over the default 50 analogs came out as 0.2625,
        # under the gateway's 0.3, so a good record marked the call down.
        assert self._signal(50, 0.7) == pytest.approx(0.8086, abs=1e-3)

    @pytest.mark.parametrize("n", [20, 21, 50, 100, 200])
    @pytest.mark.parametrize("win", [0.5, 0.6, 0.7, 1.0])
    def test_a_history_on_the_calls_side_never_disagrees(self, n, win):
        assert self._signal(n, win) >= win - 1e-9
        assert self._signal(n, 1.0 - win, "bearish") >= win - 1e-9

    @pytest.mark.parametrize("n", [20, 50, 100])
    def test_a_history_against_the_call_still_disagrees(self, n):
        assert 0.0 < self._signal(n, 0.05) < 0.3
        assert 0.0 < self._signal(n, 0.95, "bearish") < 0.3

    def test_bullish_and_bearish_mirror_each_other(self):
        for win in (0.1, 0.35, 0.5, 0.8):
            assert self._signal(50, win) == pytest.approx(self._signal(50, 1.0 - win, "bearish"))

    def test_the_same_rate_on_fewer_analogs_says_less(self):
        # 20% over 20 is within chance of 0.3; over 200 it is not.
        assert self._signal(20, 0.2) > 0.3 > self._signal(200, 0.2)

    def test_flat_analogs_are_evidence_for_neither_side(self):
        from dataclasses import replace

        quiet = replace(self._make_dist(100, 0.0), win_pct=0.28, loss_pct=0.02, flat_pct=0.70)
        rate = confidence_signal_from_base_rates({7: quiet}, horizon=7, direction="bullish")
        assert rate > 0.9                     # 28 of the 30 that moved; was 0.28 of all 100
        few = replace(quiet, win_pct=0.0, loss_pct=0.19, flat_pct=0.81)
        assert confidence_signal_from_base_rates({7: few}, horizon=7, direction="bullish") == 0.0

    def test_no_estimate_is_zero(self):
        assert self._signal(5, 0.7) == 0.0
        assert self._signal(50, 0.7, "neutral") == 0.0
        assert self._signal(50, 0.7, None) == 0.0
        other = {30: self._make_dist(50, 0.6)}
        assert confidence_signal_from_base_rates(other, horizon=7, direction="bullish") == 0.0


# ── independent_returns ───────────────────────────────────────────────────

def _windows(starts, ret=-2.0, days=7, horizon=7):
    return {d: {horizon: ForwardWindow(ret, d + timedelta(days=days))} for d in starts}


class TestIndependentReturns:
    START = date(2025, 1, 6)

    def test_neighbouring_days_count_once(self):
        days = [self.START + timedelta(days=i) for i in range(20)]
        nearest = [(d, 0.9) for d in days]
        assert independent_returns(nearest, _windows(days), 7) == [-2.0] * 3

    def test_windows_that_share_no_day_all_count(self):
        days = [self.START + timedelta(days=8 * i) for i in range(20)]
        assert len(independent_returns([(d, 0.9) for d in days], _windows(days), 7)) == 20
        # A shared end day is an overlap, whichever of the two is picked first.
        first, second = self.START, self.START + timedelta(days=7)
        for sims in ((0.9, 0.8), (0.8, 0.9)):
            nearest = list(zip((first, second), sims))
            assert len(independent_returns(nearest, _windows([first, second]), 7)) == 1

    def test_the_most_similar_wins_then_the_earlier_date(self):
        a, b, c = (self.START + timedelta(days=i) for i in (0, 3, 5))
        windows = {a: {7: ForwardWindow(1.0, a + timedelta(days=7))},
                   b: {7: ForwardWindow(2.0, b + timedelta(days=7))},
                   c: {7: ForwardWindow(3.0, c + timedelta(days=7))}}
        assert independent_returns([(a, 0.5), (b, 0.9), (c, 0.8)], windows, 7) == [2.0]
        for order in ([a, b, c], [c, b, a]):
            assert independent_returns([(d, 0.9) for d in order], windows, 7) == [1.0]

    def test_the_real_end_date_decides(self):
        # A closed market pushes the first window's end past the second's start.
        a, b = self.START, self.START + timedelta(days=9)
        late = {a: {7: ForwardWindow(1.0, a + timedelta(days=10))}, **_windows([b], 2.0)}
        assert independent_returns([(a, 0.9), (b, 0.8)], late, 7) == [1.0]

    def test_a_missing_window_is_skipped_and_blocks_nothing(self):
        a, b = self.START, self.START + timedelta(days=1)
        assert independent_returns([(a, 0.9), (b, 0.8)], {a: {}, **_windows([b], 2.0)}, 7) == [2.0]


# ── read_forward_returns over stored closes ───────────────────────────────

class TestReadForwardReturns:
    BASE = date(2025, 3, 3)  # a Monday

    def _read(self, db, as_of_ts, horizons=(7,), ticker="AAA", base=None):
        base = base or self.BASE
        return read_forward_returns(db, ticker, [base], horizons, as_of_ts=as_of_ts)[base]

    def _day(self, i: int) -> date:
        return self.BASE + timedelta(days=i)

    def _db(self, closes: dict[int, float], ticker="AAA") -> FakeDB:
        db = FakeDB()
        for i, px in closes.items():
            db.close(ticker, self._day(i), px)
        return db

    def test_the_end_date_is_the_session_that_was_read(self):
        # 7 days on is the 10th; its close is missing, so the 11th's is used.
        row = self._read(self._db({0: 100.0, 8: 98.0}), ny(self._day(30), 12))
        assert row[7].return_pct == pytest.approx(-2.0)
        assert row[7].end_date == self._day(8)

    def test_a_hole_in_the_prices_is_unknown(self):
        # The next stored close is weeks late: not this window's outcome.
        assert self._read(self._db({0: 100.0, 28: 50.0}), ny(self._day(40), 12)) == {}

    @pytest.mark.parametrize("days_later", [3, 7])
    def test_a_window_not_closed_before_the_query_date_is_absent(self, days_later):
        db = self._db({0: 100.0, 1: 99.0, 7: 90.0, 8: 95.0})
        row = self._read(db, ny(self._day(days_later), 23), horizons=(1, 7))
        assert set(row) == {1}
        later = self._read(db, ny(self._day(8), 9), horizons=(1, 7))
        assert later[7].return_pct == pytest.approx(-10.0)

    def test_a_close_captured_after_the_decision_is_not_seen(self):
        db = self._db({0: 100.0})
        db.close("AAA", self._day(7), 90.0, pulled=ny(self._day(60), 18))
        assert self._read(db, ny(self._day(30), 12)) == {}
        assert self._read(db, ny(self._day(61), 12))[7].return_pct == pytest.approx(-10.0)

    def test_a_price_captured_during_the_session_is_not_its_close(self):
        db = self._db({0: 100.0})
        db.close("AAA", self._day(7), 90.0, pulled=ny(self._day(7), 12))
        assert self._read(db, ny(self._day(30), 12)) == {}

    def test_a_split_is_not_a_fall(self):
        # NVDA's 10-for-1 on 2024-06-10: 1208.88 as traded, then 121.79.
        base = date(2024, 6, 7)
        db = FakeDB()
        db.close("NVDA", base, 1208.88)
        db.close("NVDA", date(2024, 6, 14), 131.88)
        db.add("YF:NVDA:split_factor", date(2024, 6, 10), 10.0, ny(date(2024, 6, 10), 18), "TIINGO")
        row = self._read(db, ny(date(2024, 7, 1), 12), ticker="nvda", base=base)
        assert row[7].return_pct == pytest.approx(9.09, abs=0.01)

    def test_labels_the_sources_disagree_on_are_left_out(self):
        db = self._db({0: 100.0, 7: 90.0})
        db.close("AAA", self._day(7), 60.0, source="yfinance")
        assert self._read(db, ny(self._day(30), 12)) == {}

    def test_no_ticker_is_spy(self):
        db = self._db({0: 100.0, 7: 101.0}, ticker="SPY")
        assert self._read(db, ny(self._day(30), 12), ticker=None)[7].return_pct == pytest.approx(1.0)

    @pytest.mark.parametrize(("db", "ticker", "why"), [
        (None, "AAA", "no database"),
        (FakeDB(), "AAA", "no usable AAA close"),
        (FakeDB(fail="YF:"), "AAA", "could not be read"),
        (FakeDB(), "BTC-USD", "UnsupportedInstrumentError"),
    ])
    def test_a_missing_source_is_an_error_not_an_outcome(self, db, ticker, why):
        with pytest.raises(PriceHistoryUnavailable, match=why):
            self._read(db, ny(self._day(30), 12), ticker=ticker)


# ── market inputs ─────────────────────────────────────────────────────────

NOW = datetime(2026, 1, 15, 15, tzinfo=timezone.utc)
TODAY = date(2026, 1, 15)
FRED = ("T10Y2Y", "VIXCLS", "BAMLC0A4CBBB", "DTWEXBGS")
AT = {s["series_id"]: i for i, s in enumerate(STATE_VECTOR_FEATURES)}


def _daily(db: FakeDB, sid: str, *, first=date(2024, 1, 2), last=date(2026, 1, 14),
           pulled=None, source="FRED", level=20.0) -> list[date]:
    days = trading_days_between(first, last)
    for i, d in enumerate(days):
        db.add(sid, d, level + (i % 7), pulled or ny(d, 20), source)
    return days


class TestStateInputs:
    def test_nothing_stored_is_missing_not_neutral(self):
        for db in (FakeDB(), None):
            inputs = load_state_inputs(db, NOW)
            vec = build_state_vector(inputs, TODAY)
            assert vec.vector == (None,) * STATE_VECTOR_DIM
            assert vec.coverage == 0.0
            assert all(i.missing for i in inputs)

    def test_only_inputs_with_data_have_a_value(self):
        assert set(AT) == set(FRED)
        db = FakeDB()
        for sid in FRED[:3]:
            _daily(db, sid)
        vec = build_state_vector(load_state_inputs(db, NOW), TODAY)
        assert {i for i, v in enumerate(vec.vector) if v is not None} == {AT[s] for s in FRED[:3]}
        assert vec.coverage == pytest.approx(3 / 4)

    def test_the_z_score_is_the_trailing_window(self):
        db = FakeDB()
        days = _daily(db, "VIXCLS")
        value = build_state_vector(load_state_inputs(db, NOW), TODAY).vector[AT["VIXCLS"]]
        window = [20.0 + (i % 7) for i, d in enumerate(days) if d >= TODAY - timedelta(days=504)]
        mean = sum(window) / len(window)
        std = (sum((v - mean) ** 2 for v in window) / len(window)) ** 0.5
        assert value == pytest.approx((window[-1] - mean) / std / 3.0)

    def test_stale_short_flat_and_mixed_inputs_are_missing(self):
        db = FakeDB()
        _daily(db, "T10Y2Y", last=TODAY - timedelta(days=16))
        _daily(db, "VIXCLS", first=date(2026, 1, 5))
        for d in trading_days_between(date(2025, 1, 2), date(2026, 1, 14)):
            db.add("DTWEXBGS", d, 120.0, ny(d, 20), "FRED")
        _daily(db, "BAMLC0A4CBBB")
        _daily(db, "BAMLC0A4CBBB", source="OTHER")
        inputs = load_state_inputs(db, NOW)
        assert build_state_vector(inputs, TODAY).coverage == 0.0
        assert "more than one source" in inputs[AT["BAMLC0A4CBBB"]].missing

    def test_a_failed_read_says_so(self):
        db = FakeDB(fail="VIXCLS")
        _daily(db, "T10Y2Y")
        inputs = load_state_inputs(db, NOW)
        assert inputs[AT["VIXCLS"]].missing == "read failed (RuntimeError)"
        assert inputs[AT["T10Y2Y"]].missing is None

    def test_values_pulled_after_the_decision_are_not_seen(self):
        db = FakeDB()
        _daily(db, "VIXCLS", pulled=NOW + timedelta(minutes=1))
        assert build_state_vector(load_state_inputs(db, NOW), TODAY).coverage == 0.0

    def test_an_evening_decision_does_not_see_tomorrows_label(self):
        # 19:30 in New York on Dec 28 is already Dec 29 in UTC.
        db = FakeDB()
        _daily(db, "VIXCLS", last=date(2026, 12, 24), level=20.0)
        evening = datetime(2026, 12, 29, 0, 30, tzinfo=timezone.utc)
        db.add("VIXCLS", date(2026, 12, 28), 30.0, ny(date(2026, 12, 28), 18), "FRED")
        with_today = load_state_inputs(db, evening)[AT["VIXCLS"]]
        assert (with_today.dates[-1], with_today.values[-1]) == (date(2026, 12, 28), 30.0)
        db.add("VIXCLS", date(2026, 12, 29), 90.0, ny(date(2026, 12, 28), 19), "FRED")
        assert load_state_inputs(db, evening)[AT["VIXCLS"]] == with_today
        next_day = load_state_inputs(db, ny(date(2026, 12, 29), 0, 1))[AT["VIXCLS"]]
        assert next_day.values[-1] == 90.0

    def test_two_values_pulled_at_one_instant_go_by_the_highest_id(self):
        d = date(2026, 1, 14)
        for first, second in ((21.0, 22.0), (22.0, 21.0)):
            db = FakeDB()
            for value in (first, second):
                db.add("VIXCLS", d, value, ny(d, 20), "FRED")
            assert load_state_inputs(db, NOW)[AT["VIXCLS"]].values == (second,)

    def test_a_past_day_sees_only_what_was_public_before_it(self):
        db = FakeDB()
        # Backfilled long after: the publication lag decides, not the pull.
        days = _daily(db, "VIXCLS", pulled=NOW - timedelta(days=1), last=date(2026, 1, 9))
        spike = days.index(date(2025, 6, 11))  # a Wednesday
        db.rows[spike] = ("VIXCLS", days[spike], 90.0, *db.rows[spike][3:])
        history = dict(query_historical_states(load_state_inputs(db, NOW), TODAY))
        on = {d: history[d][AT["VIXCLS"]] for d in days[spike:spike + 4]}
        # Public on Thursday, so Friday is the first session that knew it.
        assert [v == 1.0 for v in on.values()] == [False, False, True, False]

    def test_history_is_trading_sessions_before_today(self):
        db = FakeDB()
        _daily(db, "VIXCLS")
        days = [d for d, _ in query_historical_states(load_state_inputs(db, NOW), TODAY)]
        assert days == trading_days_between(TODAY - timedelta(days=LOOKBACK_DAYS_DEFAULT),
                                            TODAY - timedelta(days=1))


class TestComparableStates:
    def test_only_inputs_today_has_and_only_days_that_have_them(self):
        a, b, c = (date(2025, 1, d) for d in (6, 7, 8))
        query, history = comparable_states(
            (0.5, None, -0.2), [(a, (0.1, None, 0.3)), (b, (0.1, 0.9, 0.3)), (c, (None, 0.9, 0.3))])
        assert query == (0.5, -0.2)
        assert history == [(a, (0.1, 0.3)), (b, (0.1, 0.3))]

    def test_no_inputs_compare_to_nothing(self):
        assert comparable_states((None, None), [(date(2025, 1, 6), (None, None))]) == ((), [])


# ── build_pattern_match_report end-to-end ────────────────────────────────

class TestBuildPatternMatchReport:
    def test_happy_path_structure(self, monkeypatch):
        from intelligence import pattern_library as pl

        query_date = date(2026, 1, 15)
        query_state = MarketStateVector(
            as_of=query_date,
            vector=tuple([0.5] * STATE_VECTOR_DIM),
            feature_names=tuple(s["name"] for s in STATE_VECTOR_FEATURES),
            coverage=1.0,
        )

        # 30 historical states all very similar to the query, far enough apart
        # for their 7 and 14-day windows not to meet
        history = [
            (query_date - timedelta(days=20 * (i + 1)), tuple([0.5] * STATE_VECTOR_DIM))
            for i in range(30)
        ]

        # Forward returns: 70% wins of +2%, 30% losses of -2% at every horizon
        forward_lookup: dict[date, dict[int, ForwardWindow]] = {}
        for idx, (d, _) in enumerate(history):
            ret = 2.0 if idx < 21 else -2.0
            forward_lookup[d] = {
                h: ForwardWindow(ret, d + timedelta(days=h)) for h in FORWARD_HORIZONS_DAYS}

        monkeypatch.setattr(pl, "build_state_vector", lambda inputs, as_of: query_state)
        monkeypatch.setattr(pl, "query_historical_states", lambda inputs, as_of: history)
        monkeypatch.setattr(
            pl,
            "read_forward_returns",
            lambda eng, ticker, dates, horizons, *, as_of_ts: {
                d: forward_lookup.get(d, {}) for d in dates
            },
        )

        report = build_pattern_match_report(
            engine=MagicMock(),
            ticker="SPY",
            as_of=query_date,
            k=DEFAULT_K_NEAREST,
            direction="bullish",
        )

        assert isinstance(report, PatternMatchReport)
        assert report.ticker == "SPY"
        assert report.query_date == query_date
        assert report.analog_count == 30
        assert len(report.top_k_analogs) == 30
        assert set(report.base_rates.keys()) == set(FORWARD_HORIZONS_DAYS)

        seven_d = report.base_rates[7]
        assert seven_d.n_analogs == 30
        assert seven_d.win_pct == pytest.approx(21 / 30)
        assert seven_d.sufficient_sample is True
        # On trial: the estimate is kept, and the gateway is handed none.
        assert report.confidence_signal == 0.0
        assert report.no_estimate_reason.startswith("on trial (past-patterns-forward/1)")
        assert 0.7 < report.held_signal <= 1.0
        assert (report.direction, report.horizon_days) == ("bullish", 7)
        assert report.independent_windows == 30
        assert report.to_dict()["independent_windows"] == 30

        def rerun(**call):
            return build_pattern_match_report(
                engine=MagicMock(), ticker="SPY", as_of=query_date, **call)

        # The same days, asked about a fall, and asked without a direction.
        assert rerun(direction="bearish").held_signal < report.held_signal
        assert rerun().held_signal == 0.0
        # A horizon outside the standard set is read, and is the one used.
        for d, by_h in forward_lookup.items():
            by_h[14] = ForwardWindow(-by_h[7].return_pct, d + timedelta(days=14))
        at_14 = rerun(direction="bullish", horizon_days=14)
        assert set(at_14.base_rates) == {*FORWARD_HORIZONS_DAYS, 14}
        assert at_14.held_signal == pytest.approx(rerun(direction="bearish").held_signal)

    def test_insufficient_analogs_zero_confidence(self, monkeypatch):
        from intelligence import pattern_library as pl

        query_date = date(2026, 1, 15)
        query_state = MarketStateVector(
            as_of=query_date,
            vector=tuple([0.1] * STATE_VECTOR_DIM),
            feature_names=tuple(s["name"] for s in STATE_VECTOR_FEATURES),
            coverage=1.0,
        )

        # Only 5 historical states — well below MIN_ANALOGS_FOR_BASE_RATE
        history = [
            (query_date - timedelta(days=i + 1), tuple([0.1] * STATE_VECTOR_DIM))
            for i in range(5)
        ]

        monkeypatch.setattr(pl, "build_state_vector", lambda inputs, as_of: query_state)
        monkeypatch.setattr(pl, "query_historical_states", lambda inputs, as_of: history)
        monkeypatch.setattr(
            pl,
            "read_forward_returns",
            lambda eng, ticker, dates, horizons, *, as_of_ts: {
                d: {h: ForwardWindow(1.0, d + timedelta(days=h)) for h in horizons}
                for d in dates
            },
        )

        report = build_pattern_match_report(
            engine=MagicMock(),
            ticker=None,
            as_of=query_date,
            direction="bullish",
        )
        assert report.analog_count == 5
        assert report.held_signal == 0.0
        assert "separate past windows" in report.no_estimate_reason

    @pytest.mark.parametrize(
        ("apart", "ret", "direction", "independent", "disagrees"),
        [
            (1, -2.0, "bullish", 3, False),   # one fall seen from 20 days
            (8, -2.0, "bullish", 20, True),   # 20 separate falls
            (1, 2.0, "bearish", 3, False),
            (8, 2.0, "bearish", 20, True),
            (8, -2.0, "bearish", 20, False),  # and on the call's side
        ],
        ids=["overlapping", "separate", "overlapping-bearish", "separate-bearish", "agreeing"],
    )
    def test_twenty_contrary_analogs(
        self, monkeypatch, apart, ret, direction, independent, disagrees
    ):
        from intelligence import pattern_library as pl

        query_date = date(2026, 1, 15)
        vector = tuple([0.5] * STATE_VECTOR_DIM)
        days = [query_date - timedelta(days=30 + apart * i) for i in range(20)]
        monkeypatch.setattr(pl, "build_state_vector", lambda inputs, as_of: MarketStateVector(
            as_of, vector, tuple(s["name"] for s in STATE_VECTOR_FEATURES), 1.0))
        monkeypatch.setattr(pl, "query_historical_states",
                            lambda inputs, as_of: [(d, vector) for d in sorted(days)])
        monkeypatch.setattr(pl, "read_forward_returns",
                            lambda eng, ticker, dates, horizons, *, as_of_ts: _windows(dates, ret))

        report = build_pattern_match_report(MagicMock(), "SPY", query_date, direction=direction)
        # Every analog is still described; only separate windows are evidence.
        assert report.base_rates[7].n_analogs == 20
        assert report.independent_windows == independent
        assert (0.0 < report.held_signal < 0.3) is disagrees
        if independent < MIN_ANALOGS_FOR_BASE_RATE:
            assert report.held_signal == 0.0      # no estimate: the call is left alone
        # An outcome that was not read is unknown, not flat.
        assert report.base_rates[30].n_analogs == 0
        assert report.top_k_analogs[0].forward_outcomes[30] == "unknown"


def _stored_market(inputs: tuple[str, ...]) -> FakeDB:
    """Seven years of the named inputs, and a stock that falls 3% a week."""
    db = FakeDB()
    first, last = date(2019, 1, 2), date(2026, 1, 14)
    for n, sid in enumerate(inputs):
        for i, d in enumerate(trading_days_between(first, last)):
            db.add(sid, d, 1.0 + ((i * (n + 2)) % 13) / 10, ny(d, 20), "FRED")
    for d in trading_days_between(date(2021, 1, 4), last):
        db.close("AAA", d, 1000.0 * 0.97 ** ((d - date(2021, 1, 4)).days / 7))
    return db


class TestOnStoredData:
    """The whole check on stored rows, with nothing replaced."""

    def _report(self, db, **call):
        return build_pattern_match_report(
            db, "AAA", **{"direction": "bullish", "horizon_days": 1, "as_of_ts": NOW, **call})

    def test_the_estimate_is_kept_and_no_call_is_marked_down(self):
        report = self._report(_stored_market(FRED), horizon_days=2)
        assert report.query_state.coverage == 1.0 and report.missing_inputs == ()
        assert report.analog_count == DEFAULT_K_NEAREST
        assert report.to_dict()["state_history_basis"].startswith("latest_revision_held_at_decision")
        assert report.base_rates[7].win_pct == 0.0 and report.base_rates[7].loss_pct == 1.0
        assert report.base_rates[7].median_return_pct == pytest.approx(-3.0, abs=0.7)
        assert report.independent_windows >= MIN_ANALOGS_FOR_BASE_RATE
        assert 0.0 < report.held_signal < 0.3      # what it would have said
        assert report.confidence_signal == 0.0     # what the gateway is handed
        assert report.no_estimate_reason.startswith("on trial")

    def test_released_from_the_trial_the_estimate_is_the_signal(self, monkeypatch):
        from intelligence import pattern_library as pl

        monkeypatch.setattr(pl, "ESTIMATE_ON_HOLD", False)
        report = self._report(_stored_market(FRED), horizon_days=2)
        assert 0.0 < report.confidence_signal == report.held_signal < 0.3
        assert report.no_estimate_reason is None

    def test_ordinary_rates_cover_every_past_session_with_a_window(self):
        db = _stored_market(FRED)
        report = self._report(db)
        first = NOW.date() - timedelta(days=LOOKBACK_DAYS_DEFAULT)
        # A window counts once its close, a week on, is before today.
        ended = [d for d in trading_days_between(first, TODAY - timedelta(days=8))]
        assert report.ordinary_rates[7].n_analogs == len(ended)
        assert report.base_rates[7].n_analogs <= DEFAULT_K_NEAREST
        saved = report.to_dict()
        assert saved["ordinary_rates"]["7"]["n_analogs"] == len(ended)
        assert (saved["trial"], saved["rule_sha256"]) == (TRIAL_ID, rule_sha256())
        assert self._report(db, k=10).rule_sha256 == ""   # another check, not the one on trial

    def test_with_an_input_missing_there_is_no_estimate(self):
        report = self._report(_stored_market(FRED[:3]), horizon_days=2)
        assert report.base_rates[7].loss_pct == 1.0
        assert report.confidence_signal == report.held_signal == 0.0
        assert report.no_estimate_reason == "only 3 of 4 market inputs have data"
        assert [m.split(":")[0] for m in report.missing_inputs] == ["dxy_z"]

    def test_without_prices_nothing_is_made_up(self):
        db = _stored_market(FRED)
        db.rows = [r for r in db.rows if not r[0].startswith("YF:")]
        report = self._report(db)
        assert report.no_estimate_reason.startswith("no usable AAA close")
        assert report.held_signal == 0.0
        for h in FORWARD_HORIZONS_DAYS:
            assert report.base_rates[h].n_analogs == 0
            assert report.base_rates[h].sufficient_sample is False
        assert set(report.top_k_analogs[0].forward_outcomes.values()) == {"unknown"}

    def test_no_database_says_so(self):
        report = self._report(None)
        assert report.analog_count == 0 and report.held_signal == 0.0
        assert len(report.missing_inputs) == STATE_VECTOR_DIM
        assert report.to_dict()["no_estimate_reason"] == "only 0 of 4 market inputs have data"

    def test_a_replay_does_not_change_when_later_rows_arrive(self):
        db = _stored_market(FRED)
        before = self._report(db, horizon_days=2)
        for d in trading_days_between(date(2025, 6, 2), date(2026, 2, 13)):
            db.close("AAA", d, 5000.0, pulled=NOW + timedelta(days=30))
            for sid in FRED:
                db.add(sid, d, 9.0, NOW + timedelta(days=30), "FRED")
        after = self._report(db, horizon_days=2)
        assert {**after.to_dict(), "generated_at": ""} == {**before.to_dict(), "generated_at": ""}

    def test_the_instant_must_be_clear(self):
        with pytest.raises(ValueError, match="timezone"):
            self._report(None, as_of_ts=datetime(2026, 1, 15))
        with pytest.raises(ValueError, match="not both"):
            self._report(None, as_of=TODAY)


# ── Frozen dataclass to_dict roundtrip ────────────────────────────────────

class TestDataclassRoundtrip:
    def test_all_three_to_dict(self):
        msv = MarketStateVector(
            as_of=date(2026, 1, 15),
            vector=tuple([0.1] * STATE_VECTOR_DIM),
            feature_names=tuple(s["name"] for s in STATE_VECTOR_FEATURES),
            coverage=1.0,
        )
        msv_d = msv.to_dict()
        assert msv_d["as_of"] == "2026-01-15"
        assert msv_d["coverage"] == 1.0
        assert len(msv_d["vector"]) == STATE_VECTOR_DIM

        brd = BaseRateDistribution(
            horizon_days=7,
            n_analogs=50,
            win_pct=0.6,
            loss_pct=0.3,
            flat_pct=0.1,
            median_return_pct=1.5,
            p05_return_pct=-3.0,
            p95_return_pct=6.0,
            mean_return_pct=1.4,
            std_return_pct=2.5,
            sufficient_sample=True,
        )
        brd_d = brd.to_dict()
        assert brd_d["horizon_days"] == 7
        assert brd_d["sufficient_sample"] is True

        analog = HistoricalAnalog(
            date=date(2025, 6, 1),
            similarity=0.95,
            forward_returns={1: 0.5, 7: 2.1},
            forward_outcomes={1: "flat", 7: "win"},
        )
        report = PatternMatchReport(
            ticker="SPY",
            query_date=date(2026, 1, 15),
            query_state=msv,
            analog_count=1,
            top_k_analogs=(analog,),
            base_rates={7: brd},
            confidence_signal=0.55,
            generated_at="2026-01-15T00:00:00+00:00",
        )
        report_d = report.to_dict()
        assert report_d["ticker"] == "SPY"
        assert report_d["query_date"] == "2026-01-15"
        assert report_d["analog_count"] == 1
        assert "7" in report_d["base_rates"]
        assert report_d["top_k_analogs"][0]["forward_outcomes"]["7"] == "win"

        # Frozen dataclass immutability check
        with pytest.raises(Exception):
            msv.coverage = 0.5  # type: ignore[misc]
