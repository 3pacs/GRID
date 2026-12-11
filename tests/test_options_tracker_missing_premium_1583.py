"""Missing stays missing in ``trading/options_tracker.py`` (#1583).

* ``score_option_at_expiry`` (pure): a missing, zero, negative or non-finite
  premium, strike or settlement price, or a direction other than CALL/PUT, is
  UNPRICED. No return and no WIN/LOSS/EXPIRED label is made up for it.
* ``score_expired_recommendations`` writes nothing for an UNPRICED row, so
  ``outcome`` and ``actual_return`` stay NULL, and it counts the row.
* The readers (``compute_signal_scores``, ``generate_improvement_report``,
  ``update_scanner_weights``) leave a NULL or non-finite return out instead of
  averaging it in as 0%, and say "n/a" for a statistic with no input.

The DB is a scripted fake: it answers the SELECT and records every UPDATE.
"""

from __future__ import annotations

import math
import types
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from trading import options_tracker as ot

EXPIRY = date.today() - timedelta(days=3)


# ── score_option_at_expiry ─────────────────────────────────────────────────

@pytest.mark.parametrize("entry", [None, 0, 0.0, -1.0, float("nan"), float("inf"),
                                   Decimal("NaN"), "abc", True])
def test_missing_premium_is_unpriced_not_zero(entry: Any) -> None:
    out = ot.score_option_at_expiry("CALL", 100.0, entry, 120.0)
    assert out == {"status": "UNPRICED", "reason": ot.UNPRICED_NO_ENTRY}
    assert "return" not in out and "outcome" not in out


@pytest.mark.parametrize("strike", [None, 0.0, -5.0, float("nan"), float("-inf")])
def test_missing_strike_is_unpriced_not_a_free_call(strike: Any) -> None:
    # Before #1583 a missing strike became 0.0, so a CALL's intrinsic was the
    # whole spot price: a made-up WIN.
    out = ot.score_option_at_expiry("CALL", strike, 2.0, 120.0)
    assert out == {"status": "UNPRICED", "reason": ot.UNPRICED_NO_STRIKE}


@pytest.mark.parametrize("direction", [None, "", "call", "STRADDLE"])
def test_unknown_direction_is_unpriced_not_expired(direction: Any) -> None:
    # Before #1583 an unknown direction had intrinsic 0: a made-up EXPIRED at -100%.
    out = ot.score_option_at_expiry(direction, 100.0, 2.0, 120.0)
    assert out == {"status": "UNPRICED", "reason": ot.UNPRICED_NO_DIRECTION}


@pytest.mark.parametrize("settle", [None, 0.0, -1.0, float("nan"), float("inf")])
def test_missing_settlement_is_unpriced(settle: Any) -> None:
    out = ot.score_option_at_expiry("PUT", 100.0, 2.0, settle)
    assert out == {"status": "UNPRICED", "reason": ot.UNPRICED_NO_SETTLE}


def test_scored_outcomes_and_returns() -> None:
    win = ot.score_option_at_expiry("CALL", 100.0, 2.0, 105.0)
    assert win["status"] == "SCORED" and win["outcome"] == "WIN"
    assert win["return"] == pytest.approx((5.0 - 2.0) / 2.0)

    loss = ot.score_option_at_expiry("PUT", 100.0, 2.0, 99.0)
    assert loss["outcome"] == "LOSS" and loss["return"] == pytest.approx(-0.5)

    expired = ot.score_option_at_expiry("CALL", 100.0, Decimal("2.5"), 90.0)
    assert expired["outcome"] == "EXPIRED" and expired["return"] == -1.0


# ── score_expired_recommendations (writer) ─────────────────────────────────

class _Result:
    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple]:
        return self._rows


class _Conn:
    def __init__(self, engine: "_Engine") -> None:
        self.engine = engine

    def execute(self, stmt: Any, params: dict | None = None) -> _Result:
        sql = str(stmt)
        self.engine.sqls.append(sql)
        if sql.lstrip().upper().startswith("UPDATE"):
            self.engine.updates.append(dict(params or {}))
            return _Result([])
        return _Result(self.engine.rows)

    def __enter__(self) -> "_Conn":
        return self

    def __exit__(self, *exc: Any) -> None:
        return None


class _Engine:
    def __init__(self, rows: list[tuple]) -> None:
        self.rows = rows
        self.updates: list[dict] = []
        self.sqls: list[str] = []

    def begin(self) -> _Conn:
        return _Conn(self)

    def connect(self) -> _Conn:
        return _Conn(self)


def _rec(rec_id: int, direction: Any = "CALL", strike: Any = 100.0, entry: Any = 2.0,
         ticker: str = "SPY") -> tuple:
    return (rec_id, ticker, direction, strike, EXPIRY, entry, None, None)


def test_writer_leaves_unpriced_rows_null_and_counts_them(monkeypatch: pytest.MonkeyPatch) -> None:
    prices = {"SPY": 105.0, "NOPX": None}
    price_reads: list[str] = []

    def fake_price(engine: Any, ticker: str, d: date) -> float | None:
        price_reads.append(ticker)
        return prices[ticker]

    monkeypatch.setattr(ot, "_get_price_at_date", fake_price)
    engine = _Engine([
        _rec(1),                                  # scorable WIN
        _rec(2, entry=None),                      # premium missing
        _rec(3, entry=float("nan")),              # premium non-finite
        _rec(4, strike=None),                     # strike missing
        _rec(5, direction="STRADDLE"),            # unknown direction
        _rec(6, ticker="NOPX"),                   # no price at expiry
    ])

    summary = ot.score_expired_recommendations(engine)

    assert [u["id"] for u in engine.updates] == [1]
    assert engine.updates[0]["outcome"] == "WIN"
    assert engine.updates[0]["actual_return"] == pytest.approx(1.5)
    assert summary["scored"] == 1 and summary["wins"] == 1
    assert summary["losses"] == 0 and summary["expired"] == 0
    assert summary["unpriced"] == 5
    assert summary["unpriced_reasons"] == {
        ot.UNPRICED_NO_ENTRY: 2,
        ot.UNPRICED_NO_STRIKE: 1,
        ot.UNPRICED_NO_DIRECTION: 1,
        ot.UNPRICED_NO_SETTLE: 1,
    }
    # The recommendation's own fields are refused before any price read.
    assert price_reads == ["SPY", "NOPX"]


def test_writer_never_writes_a_zero_return(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ot, "_get_price_at_date", lambda *a: 90.0)
    engine = _Engine([_rec(i, entry=e) for i, e in enumerate([None, 0, -1, float("inf")])])
    summary = ot.score_expired_recommendations(engine)
    assert engine.updates == []
    assert summary["scored"] == 0 and summary["total_pnl"] == 0.0
    assert summary["unpriced"] == 4


# ── readers ────────────────────────────────────────────────────────────────

def _scored(rec_id: int, outcome: str, ret: Any) -> tuple:
    # id, ticker, direction, outcome, actual_return, sanity_status, confidence, thesis
    return (rec_id, "SPY", "CALL", outcome, ret, None, 0.6, "pcr iv_skew")


def test_signal_scores_leave_missing_returns_out() -> None:
    engine = _Engine([
        _scored(1, "WIN", 1.0),
        _scored(2, "LOSS", Decimal("-0.5")),
        _scored(3, "LOSS", None),
        _scored(4, "WIN", float("nan")),
    ])
    scores = ot.compute_signal_scores(engine)
    pcr = scores["pcr"]
    assert pcr["count"] == 2 and pcr["unpriced"] == 2
    assert pcr["winners"] == 1 and pcr["losers"] == 1
    assert pcr["avg_return"] == pytest.approx(0.25)        # not (1.0 - 0.5 + 0 + 0) / 4
    assert pcr["win_rate"] == pytest.approx(0.5)
    assert pcr["contribution"] == pytest.approx(1.5)


def test_signal_scores_with_no_input_are_none_not_zero() -> None:
    scores = ot.compute_signal_scores(_Engine([_scored(1, "LOSS", None)]))
    pcr = scores["pcr"]
    assert pcr["count"] == 0 and pcr["unpriced"] == 1
    assert pcr["win_rate"] is None and pcr["avg_return"] is None and pcr["contribution"] is None


def test_contribution_needs_both_sides() -> None:
    scores = ot.compute_signal_scores(_Engine([_scored(i, "WIN", 0.5) for i in range(6)]))
    assert scores["pcr"]["count"] == 6 and scores["pcr"]["contribution"] is None


def test_weights_keep_value_when_contribution_is_unmeasured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ot, "_ensure_scanner_weights_table", lambda e: None)
    monkeypatch.setattr(ot, "_load_current_weights", lambda e: dict(ot.DEFAULT_WEIGHTS))
    engine = _Engine([])
    scores = {s: {"count": 10, "win_rate": 1.0, "contribution": None, "avg_return": 0.5}
              for s in ot.SCANNER_SIGNALS}
    out = ot.update_scanner_weights(engine, scores)
    assert out["new_weights"] == ot.DEFAULT_WEIGHTS
    assert all("no measured contribution" in r for r in out["reasons"].values())


def test_report_says_na_when_no_return_is_known(monkeypatch: pytest.MonkeyPatch) -> None:
    # ticker, direction, strike, expiry, entry, target, outcome, actual_return,
    # confidence, generated_at, closed_at
    rows = [("SPY", "CALL", 100.0, EXPIRY, 2.0, None, "LOSS", None, 0.6, None, None)]
    no_input = {"win_rate": None, "avg_return": None, "count": 0, "contribution": None,
                "winners": 0, "losers": 0, "unpriced": 1}
    monkeypatch.setattr(ot, "compute_signal_scores", lambda e: {"pcr": no_input})
    monkeypatch.setattr(ot, "_get_llm_improvement_analysis", lambda *a: None)
    report = ot.generate_improvement_report(_Engine(rows))
    assert "Avg return:      n/a  (1 scored without a return, left out)" in report
    assert "+0.00%" not in report
    assert "win_rate=n/a" in report and "(no return: 1)" in report
    assert "Best ticker:     N/A (avg n/a)" in report


def test_report_averages_only_finite_returns(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [
        ("SPY", "CALL", 100.0, EXPIRY, 2.0, None, "WIN", 0.4, 0.6, None, None),
        ("QQQ", "PUT", 100.0, EXPIRY, 2.0, None, "LOSS", None, 0.6, None, None),
    ]
    monkeypatch.setattr(ot, "compute_signal_scores", lambda e: {})
    monkeypatch.setattr(ot, "_get_llm_improvement_analysis", lambda *a: None)
    report = ot.generate_improvement_report(_Engine(rows))
    assert "Avg return:      +40.00%  (1 scored without a return, left out)" in report
    assert "Best ticker:     SPY (avg +40.00%)" in report
    assert "QQQ" not in report.split("Best ticker:")[1].split("\n")[1]


# ── score_contract_outcome (digest) ────────────────────────────────────────

@pytest.mark.parametrize("kw", [
    {"entry": float("nan"), "settle_spot": 30.0},
    {"entry": 1.0, "settle_spot": float("nan")},
    {"entry": 1.0, "strike": float("nan"), "settle_spot": 30.0},
    {"entry": 1.0, "strike": None, "settle_spot": 30.0},
])
def test_digest_scorer_refuses_non_finite_inputs(kw: dict) -> None:
    strike = kw.pop("strike", 35.0)
    out = ot.score_contract_outcome("PUT", strike, kw.pop("entry"),
                                    expiry=date(2026, 10, 2), as_of=date(2026, 11, 3), **kw)
    assert out["status"] == "UNPRICED" and out["return"] is None


def test_digest_scorer_refuses_non_finite_mark() -> None:
    out = ot.score_contract_outcome("PUT", 35.0, 1.0, expiry=date(2026, 12, 18),
                                    as_of=date(2026, 11, 3), mark_mid=float("nan"))
    assert out["status"] == "UNPRICED"
    ok = ot.score_contract_outcome("PUT", 35.0, 1.0, expiry=date(2026, 12, 18),
                                   as_of=date(2026, 11, 3), mark_mid=Decimal("1.5"))
    assert ok["status"] == "OPEN" and math.isclose(ok["return"], 0.5)


# ── stored postmortem zeros (reader rule, #1583) ───────────────────────────

@pytest.mark.parametrize("record", [
    {"prediction_id": "p", "full_analysis": {"actual_return": 0}},                 # unmarked
    {"prediction_id": "p", "full_analysis": {"actual_return": 0.0,
                                             "actual_return_unit": "fraction"}},    # marked
    {"prediction_id": "p", "full_analysis": {"actual_return": -0.0,
                                             "actual_return_unit": "percent_points"}},
])
def test_stored_prediction_zero_is_not_a_measurement(record: dict) -> None:
    # Measured 2026-12-11: every stored prediction zero is a stale price scored
    # as 0% (see stored_return_fraction), so it is left out, not averaged.
    from intelligence.postmortem import postmortems_from_records, stored_return_fraction
    assert stored_return_fraction(record) is None
    hydrated = postmortems_from_records([record])
    assert hydrated.postmortems == [] and hydrated.excluded == 1


def test_stored_trade_zero_and_small_prediction_returns_are_kept() -> None:
    from intelligence.postmortem import stored_return_fraction
    assert stored_return_fraction({"trade_id": 3, "full_analysis": {"actual_return": 0.0}}) == 0.0
    small = {"prediction_id": "p", "full_analysis": {"actual_return": 0.0001,
                                                     "actual_return_unit": "fraction"}}
    assert stored_return_fraction(small) == pytest.approx(0.0001)


def test_stored_postmortem_missing_return_stays_missing() -> None:
    from intelligence.postmortem import stored_return_fraction
    assert stored_return_fraction({"prediction_id": "p", "full_analysis": {}}) is None
    assert stored_return_fraction({"trade_id": 3, "full_analysis": {"actual_return": None}}) is None


# ── stale prices are missing prices (#1583 review) ─────────────────────────

class _PriceConn:
    def __init__(self, answers: list[Any]) -> None:
        self.answers = answers
        self.params: list[dict] = []

    def execute(self, stmt: Any, params: dict | None = None) -> Any:
        self.params.append(dict(params or {}))
        ans = self.answers.pop(0)
        return types.SimpleNamespace(fetchone=lambda: ans)

    def __enter__(self) -> "_PriceConn":
        return self

    def __exit__(self, *exc: Any) -> None:
        return None


def test_price_reads_are_bounded_to_the_expiry_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """#1583 bounded these reads to the settle gap. Since the close-pricing
    readers change (2026-12-09) the bound is one session: the expiry's own.
    A ticker whose data stopped earlier still never settles at its old price."""
    asked: list[date] = []

    def no_close(conn: Any, ticker: str, session: date, **kw: Any) -> None:
        asked.append(session)

    monkeypatch.setattr(ot, "session_close", no_close)
    monkeypatch.setattr(ot, "_fetch_yfinance_price", lambda t, d: asked.append(d))

    conn = _PriceConn([None, None])
    engine = types.SimpleNamespace(connect=lambda: conn)
    d = date(2026, 4, 17)                      # a Friday, an open session
    assert ot._get_price_at_date(engine, "PFE", d) is None
    assert [p["d"] for p in conn.params] == [d, d]
    assert all("lo" not in p for p in conn.params)   # no lookback window at all
    assert asked == [d, d]

    # An expiry dated on a Saturday names the Friday session, and nothing older.
    asked.clear()
    conn = _PriceConn([None, None])
    engine = types.SimpleNamespace(connect=lambda: conn)
    saturday = date(2026, 4, 18)
    assert d >= saturday - timedelta(days=ot._SETTLE_MAX_GAP_DAYS)
    assert ot._get_price_at_date(engine, "PFE", saturday) is None
    assert [p["d"] for p in conn.params] == [d, d]
    assert asked == [d, d]


def _frame(days: list[str], closes: list[float]) -> Any:
    import pandas as pd
    return pd.DataFrame({"Close": closes}, index=pd.DatetimeIndex(pd.to_datetime(days)))


def test_yfinance_fallback_never_uses_a_close_from_another_day() -> None:
    from unittest.mock import patch
    expiry = date(2026, 4, 17)
    with patch("yfinance.download", return_value=_frame(["2026-04-20", "2026-04-21"], [30.0, 31.0])):
        assert ot._fetch_yfinance_price("PFE", expiry) is None          # only post-expiry closes
    with patch("yfinance.download", return_value=_frame(["2026-04-10"], [27.22])):
        assert ot._fetch_yfinance_price("PFE", expiry) is None          # older than the gap
    # The day before was the #1583 answer here. Since the close-pricing readers
    # change it is not: the day before's close is not the expiry's.
    with patch("yfinance.download", return_value=_frame(["2026-04-16", "2026-04-20"], [28.0, 30.0])):
        assert ot._fetch_yfinance_price("PFE", expiry) is None
    with patch("yfinance.download",
               return_value=_frame(["2026-04-16", "2026-04-17", "2026-04-20"], [28.0, 28.5, 30.0])):
        assert ot._fetch_yfinance_price("PFE", expiry) == pytest.approx(28.5)


def test_report_best_and_worst_signal_are_measured_ones(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [("SPY", "CALL", 100.0, EXPIRY, 2.0, None, "WIN", 0.4, 0.6, None, None)]
    scores = {
        "pcr": {"win_rate": 0.5, "avg_return": 0.1, "count": 6, "contribution": 0.2,
                "winners": 3, "losers": 3, "unpriced": 0},
        "iv_skew": {"win_rate": 0.5, "avg_return": -0.1, "count": 6, "contribution": -0.3,
                    "winners": 3, "losers": 3, "unpriced": 0},
        "gamma_squeeze": {"win_rate": None, "avg_return": None, "count": 0, "contribution": None,
                          "winners": 0, "losers": 0, "unpriced": 0},
    }
    monkeypatch.setattr(ot, "compute_signal_scores", lambda e: scores)
    monkeypatch.setattr(ot, "_get_llm_improvement_analysis", lambda *a: None)
    report = ot.generate_improvement_report(_Engine(rows))
    assert "Best signal:     pcr" in report and "Worst signal:    iv_skew" in report
    assert "Signal 'iv_skew' is a net detractor" in report
    assert "gamma_squeeze' is" not in report


def test_writer_scores_only_expiries_before_today(monkeypatch: pytest.MonkeyPatch) -> None:
    # On the expiry day the newest price can be the previous session or an intraday
    # capture, and a scored row is never revisited: same rule as the digest (expiry < as_of).
    engine = _Engine([])
    ot.score_expired_recommendations(engine)
    select = next(s for s in engine.sqls if "FROM options_recommendations" in s)
    assert "expiry < :today" in select and "expiry <= :today" not in select


def test_raw_series_price_read_takes_the_latest_vintage(monkeypatch: pytest.MonkeyPatch) -> None:
    import inspect
    src = inspect.getsource(ot._get_price_at_date)
    assert "ORDER BY obs_date DESC, pull_timestamp DESC" in src


def test_trace_evolver_average_pnl_is_unknown_not_zero() -> None:
    from unittest.mock import MagicMock

    from oracle.trace_evolver import TraceAnalyzer

    conn = MagicMock()
    conn.execute.return_value.fetchall.return_value = [("m1", 0, 2, 0, 2, None), ("m2", 1, 1, 0, 2, -1.5)]
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = conn
    analyzer = TraceAnalyzer.__new__(TraceAnalyzer)
    analyzer.engine = engine
    out = analyzer._load_scoring_data(datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert out["m1"]["avg_pnl"] is None and out["m2"]["avg_pnl"] == -1.5
    sql = str(conn.execute.call_args[0][0])
    assert "ELSE 0" not in sql and "AVG(pnl_pct)" in sql
