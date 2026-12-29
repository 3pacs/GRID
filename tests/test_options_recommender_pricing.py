"""Regression tests for verified pricing, sizing, freshness, and sanity defects
in ``trading/options_recommender.py``.

All tests are offline (synthetic chains + fake DB/mocks; no database, no network).
Covers defects 1-8 plus rejection-count observability.
"""

from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pandas as pd
import pytest

import trading.options_recommender as recommender_mod
from analysis.vol_surface import _bs_call_price, _bs_put_price
from trading.options_recommender import (
    MAX_KELLY_PER_TICKET,
    OptionsRecommendation,
    OptionsRecommender,
)
from trading.trade_ticket_generator import (
    MAX_KELLY_PER_TICKET as TICKET_MAX_KELLY_PER_TICKET,
)


RUN_WED = date(2026, 11, 18)  # Wednesday; previous trading session is Tue 2026-11-17
EXP_21D = date(2026, 12, 9)   # 21 calendar days from RUN_WED
EXP_MONTHLY = date(2026, 12, 18)  # 3rd Friday of Dec 2026 (30 DTE from RUN_WED)


def _freeze_date(monkeypatch: pytest.MonkeyPatch, today: date) -> None:
    """Pin ``date.today()`` inside ``trading.options_recommender`` while preserving ``isinstance(..., date)``."""

    class _DateMeta(type):
        def __instancecheck__(cls, instance: Any) -> bool:
            return isinstance(instance, date)

    class _FixedDate(date, metaclass=_DateMeta):
        @classmethod
        def today(cls) -> date:
            return today

    monkeypatch.setattr(recommender_mod, "date", _FixedDate)


class _Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None


class _FakeConn:
    """In-memory DB double supporting the recommender's SQL read surfaces."""

    def __init__(
        self,
        *,
        snapshots: list[dict[str, Any]] | None = None,
        atm_iv: float | None = None,
        spot: float | None = None,
    ) -> None:
        self.snapshots = list(snapshots or [])
        self.atm_iv = atm_iv
        self.spot = spot
        self.queries: list[tuple[str, dict[str, Any]]] = []

    def execute(self, statement: Any, params: dict[str, Any] | None = None) -> _Result:
        sql = str(statement)
        bound = dict(params or {})
        self.queries.append((sql, bound))
        upper = sql.upper()

        # 1. Chain loader query
        if "IMPLIED_VOL AS IMPLIED_VOLATILITY" in upper:
            ticker = bound.get("ticker")
            min_snap = bound.get("min_snap_date")
            max_snap = bound.get("run_date")
            rows = [r for r in self.snapshots if r["ticker"] == ticker and r["open_interest"] > 0]
            if min_snap is not None:
                rows = [r for r in rows if r["snap_date"] >= min_snap]
            if max_snap is not None:
                rows = [r for r in rows if r["snap_date"] <= max_snap]
                rows = [r for r in rows if r["expiry"] > max_snap]
            if not rows:
                return _Result([])
            latest_snap = max(r["snap_date"] for r in rows)
            rows = [r for r in rows if r["snap_date"] == latest_snap]
            rows.sort(key=lambda r: (r["expiry"], r["strike"]))
            if "AS DTE" not in upper.split("FROM")[0]:
                return _Result([
                    (
                        r["strike"],
                        r["opt_type"],
                        r["open_interest"],
                        r["implied_vol"],
                        r["expiry"],
                        r["bid"],
                        r["ask"],
                        r["snap_date"],
                    )
                    for r in rows
                ])
            return _Result([
                (
                    r["strike"],
                    r["opt_type"],
                    r["open_interest"],
                    r["implied_vol"],
                    r["expiry"],
                    (r["expiry"] - r["snap_date"]).days,
                    r["bid"],
                    r["ask"],
                )
                for r in rows
            ])

        # 2. Data-quality sanity check query
        if "SELECT IMPLIED_VOL, OPEN_INTEREST, BID, ASK" in upper:
            matches = [
                r for r in self.snapshots
                if r["ticker"] == bound.get("ticker")
                and float(r["strike"]) == float(bound.get("strike"))
                and r["opt_type"] == bound.get("opt_type")
            ]
            # Only filter by expiry if the SQL actually bound :expiry (defect 5!)
            if "expiry" in bound:
                exp_target = bound["expiry"]
                if isinstance(exp_target, str):
                    exp_target = date.fromisoformat(exp_target)
                matches = [r for r in matches if r["expiry"] == exp_target]
            if "min_snap_date" in bound:
                matches = [r for r in matches if r["snap_date"] >= bound["min_snap_date"]]
            if "run_date" in bound:
                matches = [r for r in matches if r["snap_date"] <= bound["run_date"]]
            matches.sort(key=lambda r: r["snap_date"], reverse=True)
            if not matches:
                return _Result([])
            r = matches[0]
            if "SNAP_DATE" in upper.split("FROM")[0]:
                return _Result([(r["implied_vol"], r["open_interest"], r["bid"], r["ask"], r["snap_date"])])
            return _Result([(r["implied_vol"], r["open_interest"], r["bid"], r["ask"])])

        # 3. Single-contract entry quote query
        if "SELECT BID, ASK" in upper:
            exp_target = bound.get("expiry")
            if isinstance(exp_target, str):
                exp_target = date.fromisoformat(exp_target)
            matches = [
                r for r in self.snapshots
                if r["ticker"] == bound.get("ticker")
                and float(r["strike"]) == float(bound.get("strike"))
                and r["expiry"] == exp_target
                and r["opt_type"] == bound.get("opt_type")
            ]
            if "min_snap_date" in bound:
                matches = [r for r in matches if r["snap_date"] >= bound["min_snap_date"]]
            if "run_date" in bound:
                matches = [r for r in matches if r["snap_date"] <= bound["run_date"]]
            matches.sort(key=lambda r: r["snap_date"], reverse=True)
            if not matches:
                return _Result([])
            r = matches[0]
            if "SNAP_DATE" in upper.split("FROM")[0]:
                return _Result([(r["bid"], r["ask"], r.get("last_price", 0.0), r["snap_date"])])
            return _Result([(r["bid"], r["ask"], r.get("last_price", 0.0))])

        # 4. ATM IV fallback query
        if "SELECT IV_ATM" in upper:
            if self.atm_iv is None:
                return _Result([])
            return _Result([(self.atm_iv,)])

        # 5. Resolved series (spot / momentum)
        if "FROM RESOLVED_SERIES" in upper:
            if self.spot is None:
                return _Result([])
            return _Result([(self.spot,), (self.spot,)])

        # 6. Decision journal / historical analogs / persistence
        return _Result([])


class _FakeDb:
    def __init__(self, conn: _FakeConn) -> None:
        self.conn = conn

    def connect(self):
        conn = self.conn

        class _Ctx:
            def __enter__(self_inner):
                return conn

            def __exit__(self_inner, exc_type, exc, tb):
                return False

        return _Ctx()

    def begin(self):
        return self.connect()


def _make_opp(
    *,
    ticker: str = "SPY",
    direction: str = "CALL",
    spot: float = 100.0,
    score: float = 8.5,
    confidence: str = "HIGH",
    iv_atm: float | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        ticker=ticker,
        direction=direction,
        spot_price=spot,
        score=score,
        confidence=confidence,
        thesis=f"{ticker} directional mispricing setup",
        signals={"gamma_squeeze": {"score": 3.0, "direction": "bullish" if direction == "CALL" else "bearish"}},
        iv_atm=iv_atm,
    )


def _make_gex_engine(profile: dict[str, Any]) -> MagicMock:
    engine = MagicMock()
    engine.compute_gex_profile.return_value = profile
    return engine


def _disable_llm(recommender: OptionsRecommender, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        recommender,
        "_sanity_llm_review",
        lambda rec, opp, gex: {"status": "SKIP", "reason": "LLM disabled in unit test"},
    )


def _contract_row(
    *,
    ticker: str = "SPY",
    strike: float = 105.0,
    expiry: date = EXP_21D,
    opt_type: str = "call",
    bid: float = 0.95,
    ask: float = 1.05,
    implied_vol: float | None = 0.28,
    open_interest: int = 1500,
    snap_date: date = date(2026, 11, 17),
    last_price: float = 1.00,
) -> dict[str, Any]:
    return {
        "ticker": ticker,
        "strike": strike,
        "expiry": expiry,
        "opt_type": opt_type,
        "bid": bid,
        "ask": ask,
        "implied_vol": implied_vol,
        "open_interest": open_interest,
        "snap_date": snap_date,
        "last_price": last_price,
    }


# ── Decision instant (Codex review 6030559940 on #1400) ──────────────────────


def test_decision_instant_is_generated_at_and_reaches_cross_asset(monkeypatch: pytest.MonkeyPatch) -> None:
    """The run's decision instant is stamped on ``generated_at`` and passed to CROSS_ASSET.

    A stored recommendation then records the exact instant its CROSS_ASSET
    price, split and journal reads were fenced at, so it can be reproduced.
    """
    from datetime import datetime, timezone

    _freeze_date(monkeypatch, RUN_WED)
    db = _FakeDb(_FakeConn(snapshots=[_contract_row(strike=105.0, expiry=EXP_21D, bid=0.95, ask=1.05, implied_vol=0.28)]))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)
    seen: dict[str, Any] = {}

    def _cross_asset(rec, db_, *, run_date=None, decision_ts=None):
        seen.update(run_date=run_date, decision_ts=decision_ts)
        return {"status": "PASS", "reason": "stub"}

    monkeypatch.setattr(rec_engine, "_sanity_cross_asset", _cross_asset)
    decided = datetime(2026, 11, 18, 16, 0, tzinfo=timezone.utc)  # 11:00 New York
    opp = _make_opp(direction="CALL", spot=100.0, score=8.5)
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0, "put_wall": 90.0})

    rec = rec_engine._build_recommendation(opp, gex, db, run_date=RUN_WED, decision_ts=decided)
    assert rec is not None
    assert rec.generated_at == "2026-11-18T16:00:00Z"
    assert seen == {"run_date": RUN_WED, "decision_ts": decided}


def test_the_entry_reference_holds_the_decided_price_and_the_quote_read_before_it(monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import datetime, timezone

    decided = datetime(2026, 11, 18, 16, 0, tzinfo=timezone.utc)

    def build(**kw):
        rec_engine, db, gex = _gated_engine(monkeypatch, CROSS_ASSET={"status": "PASS", "reason": "aligned"})
        return rec_engine._build_recommendation(_make_opp(spot=100.0), gex, db, run_date=RUN_WED, **kw)

    quote = {"status": "measured", "price": 100.0}
    ticker = build().ticker
    rec = build(decision_ts=decided, entry_quotes={ticker: quote, "OTHER": {}})
    assert rec.entry_reference == {
        "policy": "options_entry_reference_v1", "underlying_price": 100.0, "decided_at": decided.isoformat(),
        "receipt": quote,
    }
    # No recent quote for this ticker: that is stored too, with its reason.
    assert build(decision_ts=decided, entry_quotes={}).entry_reference["receipt"]["status"] == "unavailable"
    # Quotes were not read, or a replay of a date has no decision instant.
    assert build(decision_ts=decided).entry_reference is None
    assert build(entry_quotes={ticker: quote}).entry_reference is None


def test_quotes_are_read_before_a_live_decision_is_stamped_and_never_stop_a_run(monkeypatch: pytest.MonkeyPatch) -> None:
    import discovery.options_scanner as scanner_mod
    import trading.options_recommender as mod
    from datetime import datetime, timezone

    calls: list = []

    class _NoIdeas:
        def __init__(self, db_engine):
            pass

        def scan_all(self, tickers=None, min_score=0.0):
            calls.append("scan")
            return []

    decided = datetime(2026, 11, 18, 16, 0, tzinfo=timezone.utc)
    real = mod.decision_time
    monkeypatch.setattr(scanner_mod, "OptionsScanner", _NoIdeas)
    monkeypatch.setattr(mod, "decision_time", lambda *a: calls.append("decide") or real(*a))
    monkeypatch.setattr(mod, "read_entry_quotes", lambda _conn, tickers: calls.append(("read", tickers)) or {})
    rec_engine = OptionsRecommender(_FakeDb(_FakeConn(snapshots=[])))
    rec_engine.generate_recommendations(tickers=["AAA"])
    assert calls == [("read", ["AAA"]), "decide", "scan"]

    calls.clear()
    rec_engine.generate_recommendations(run_date=RUN_WED, decision_ts=decided)
    assert calls == ["decide", "scan"]  # the instant is given, so a read now would come after it

    def unreadable(*_a):
        raise RuntimeError("capture registry unreadable")

    calls.clear()
    monkeypatch.setattr(mod, "read_entry_quotes", unreadable)
    assert rec_engine.generate_recommendations() == [] and calls == ["decide", "scan"]


# ── Defect 1: Target price must reprice via Black-Scholes (not delta=1) ─────


def test_defect1_target_price_uses_black_scholes_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spot 100, call wall 110, strike 105, bid/ask 0.95/1.05 (mid 1.00), 21 DTE, IV 0.28.

    Delta=1 bug produced $11.00 (11x). BS repricing at S=110 with remaining time
    (half DTE = 10.5d) minus half-spread (0.05) minus fee ($0.65/100 = 0.0065)
    is ~$5.50 — realistic and bounded by BS theory.
    """
    _freeze_date(monkeypatch, RUN_WED)
    db = _FakeDb(_FakeConn(snapshots=[_contract_row(strike=105.0, expiry=EXP_21D, bid=0.95, ask=1.05, implied_vol=0.28)]))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)

    opp = _make_opp(direction="CALL", spot=100.0, score=8.5)
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0, "put_wall": 90.0})

    rec = rec_engine._build_recommendation(opp, gex, db)
    assert rec is not None

    expected_theo = _bs_call_price(110.0, 105.0, 10.5 / 365.0, 0.05, 0.28)
    expected_exit = expected_theo - 0.05 - 0.0065
    assert rec.target_price == pytest.approx(expected_exit, abs=0.05)
    assert rec.target_price < 6.50  # Nowhere near the fabricated $11.00 delta=1 target


def test_defect1_target_price_uses_black_scholes_put(monkeypatch: pytest.MonkeyPatch) -> None:
    """PUT direction also reprices via Black-Scholes at put_wall and remaining time."""
    _freeze_date(monkeypatch, RUN_WED)
    db = _FakeDb(_FakeConn(snapshots=[
        _contract_row(strike=95.0, expiry=EXP_21D, opt_type="put", bid=0.95, ask=1.05, implied_vol=0.28),
    ]))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)

    opp = _make_opp(direction="PUT", spot=100.0, score=8.5)
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0, "put_wall": 90.0})

    rec = rec_engine._build_recommendation(opp, gex, db)
    assert rec is not None

    expected_theo = _bs_put_price(90.0, 95.0, 10.5 / 365.0, 0.05, 0.28)
    expected_exit = expected_theo - 0.05 - 0.0065
    assert rec.target_price == pytest.approx(expected_exit, abs=0.05)
    assert rec.target_price < 6.50


def test_defect1_missing_iv_uses_fallback_or_rejects_no_iv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing contract IV uses repo IV fallback; if none exists, rejects with reason 'no_iv'."""
    _freeze_date(monkeypatch, RUN_WED)

    # Case A: No contract IV AND no ATM IV fallback -> reject with 'no_iv'
    db_no_iv = _FakeDb(_FakeConn(
        snapshots=[_contract_row(strike=105.0, expiry=EXP_21D, implied_vol=None)],
        atm_iv=None,
    ))
    rec_engine = OptionsRecommender(db_no_iv)
    _disable_llm(rec_engine, monkeypatch)
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0})

    rec = rec_engine._build_recommendation(_make_opp(iv_atm=None), gex, db_no_iv)
    assert rec is None
    assert getattr(rec_engine, "last_rejection_counts", {}).get("no_iv") == 1

    # Case B: Missing contract IV, but repo fallback iv_atm=0.28 exists -> reprices & succeeds
    db_fallback = _FakeDb(_FakeConn(
        snapshots=[_contract_row(strike=105.0, expiry=EXP_21D, implied_vol=None)],
        atm_iv=0.28,
    ))
    rec_engine_fb = OptionsRecommender(db_fallback)
    _disable_llm(rec_engine_fb, monkeypatch)

    rec_fb = rec_engine_fb._build_recommendation(_make_opp(iv_atm=0.28), gex, db_fallback)
    assert rec_fb is not None
    expected_theo = _bs_call_price(110.0, 105.0, 10.5 / 365.0, 0.05, 0.28)
    assert rec_fb.target_price == pytest.approx(expected_theo - 0.05 - 0.0065, abs=0.05)


# ── Defect 2: Kelly cap must default to 0.05 and block silent bypasses ──────


def test_defect2_kelly_cap_default_and_override_gate() -> None:
    """Default Kelly cap is 0.05 (shared with trade_ticket_generator); >0.05 requires explicit override."""
    assert MAX_KELLY_PER_TICKET == pytest.approx(0.05)
    assert MAX_KELLY_PER_TICKET == TICKET_MAX_KELLY_PER_TICKET

    rec_default = OptionsRecommender(MagicMock())
    assert rec_default.max_kelly == pytest.approx(0.05)
    assert rec_default._compute_kelly(0.65, 20.0) == pytest.approx(0.05)

    # Lower cap is permitted
    rec_low = OptionsRecommender(MagicMock(), max_kelly=0.02)
    assert rec_low._compute_kelly(0.65, 20.0) == pytest.approx(0.02)

    # Higher cap without explicit override is rejected
    with pytest.raises(ValueError):
        OptionsRecommender(MagicMock(), max_kelly=0.25)

    # Explicit override allows > 0.05
    rec_override = OptionsRecommender(MagicMock(), max_kelly=0.15, allow_kelly_cap_override=True)
    assert rec_override._compute_kelly(0.65, 20.0) == pytest.approx(0.15)


# ── Defect 3: Zero-Kelly / negative-EV recommendations must not be emitted ──


def test_defect3_zero_kelly_and_negative_ev_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """Negative EV / zero Kelly must not be emitted (no max(1, ...) contract fabrication)."""
    _freeze_date(monkeypatch, RUN_WED)
    # Low score (2.0 -> win_prob=0.10) + narrow wall (104) => negative EV and zero Kelly
    db = _FakeDb(_FakeConn(snapshots=[
        _contract_row(strike=103.0, expiry=EXP_21D, bid=0.95, ask=1.05, implied_vol=0.25),
    ]))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)

    opp = _make_opp(direction="CALL", spot=100.0, score=2.0, confidence="LOW")
    gex = _make_gex_engine({"regime": "NEUTRAL", "call_wall": 104.0, "put_wall": 95.0})

    rec = rec_engine._build_recommendation(opp, gex, db)
    assert rec is None
    counts = getattr(rec_engine, "last_rejection_counts", {})
    assert counts.get("nonpositive_ev", 0) + counts.get("zero_kelly", 0) == 1


def test_positive_kelly_below_one_contract_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """A positive-Kelly rec whose capped budget can't buy one contract is not emitted (no 0-contract recs)."""
    _freeze_date(monkeypatch, RUN_WED)
    db = _FakeDb(_FakeConn(snapshots=[
        _contract_row(strike=104.0, expiry=EXP_21D, bid=0.90, ask=1.10, implied_vol=0.25),
    ]))
    # 0.05 Kelly cap x $1,000 capital = $50 budget < one contract (~$110.65)
    rec_engine = OptionsRecommender(db, capital=1_000.0)
    _disable_llm(rec_engine, monkeypatch)

    opp = _make_opp(direction="CALL", spot=100.0, score=9.0, confidence="HIGH")
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 112.0})

    assert rec_engine._build_recommendation(opp, gex, db) is None
    assert rec_engine.last_rejection_counts.get("below_one_contract", 0) == 1


# ── Defect 4: Required sanity checks must PASS (SKIP on required rejects) ───


def test_defect4_required_sanity_check_skip_rejects(monkeypatch: pytest.MonkeyPatch) -> None:
    """SKIP on DATA_QUALITY (or empty sanity_status) fails closed with required_check_skipped."""
    rec_skipped_dq = OptionsRecommendation(
        ticker="SPY",
        direction="CALL",
        strike=105.0,
        expiry=EXP_21D.isoformat(),
        entry_price=1.06,
        sanity_status={
            "DATA_QUALITY": {"status": "SKIP", "reason": "No snapshot data"},
            "DEALER_FLOW": {"status": "PASS", "reason": "ok"},
            "CROSS_ASSET": {"status": "PASS", "reason": "ok"},
            "LLM_REVIEW": {"status": "SKIP", "reason": "offline"},
            "HISTORICAL_ANALOG": {"status": "SKIP", "reason": "cold start"},
        },
    )
    assert rec_skipped_dq.all_sanity_passed is False

    rec_empty = OptionsRecommendation(
        ticker="SPY",
        direction="CALL",
        strike=105.0,
        expiry=EXP_21D.isoformat(),
        entry_price=1.06,
        sanity_status={},
    )
    assert rec_empty.all_sanity_passed is False

    # End-to-end rejection reason code must be required_check_skipped:DATA_QUALITY
    _freeze_date(monkeypatch, RUN_WED)
    db = _FakeDb(_FakeConn(snapshots=[_contract_row(strike=105.0, expiry=EXP_21D)]))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)
    monkeypatch.setattr(
        rec_engine,
        "_sanity_data_quality",
        lambda rec, _db, **kw: {"status": "SKIP", "reason": "simulated skip"},
    )
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0})

    result = rec_engine._build_recommendation(_make_opp(), gex, db)
    assert result is None
    assert getattr(rec_engine, "last_rejection_counts", {}).get("required_check_skipped:DATA_QUALITY") == 1


def test_defect4_optional_checks_constant_and_skip_allowed() -> None:
    """OPTIONAL_CHECKS names genuinely optional checks; SKIP on them is allowed when required checks PASS."""
    optional = getattr(recommender_mod, "OPTIONAL_CHECKS", None)
    assert optional is not None
    assert "DATA_QUALITY" not in optional
    assert "DEALER_FLOW" in optional
    assert "HISTORICAL_ANALOG" in optional

    rec_ok = OptionsRecommendation(
        ticker="SPY",
        direction="CALL",
        strike=105.0,
        expiry=EXP_21D.isoformat(),
        entry_price=1.06,
        sanity_status={
            "DATA_QUALITY": {"status": "PASS", "reason": "ok"},
            "DEALER_FLOW": {"status": "SKIP", "reason": "no GEX"},
            "CROSS_ASSET": {"status": "SKIP", "reason": "no journal"},
            "LLM_REVIEW": {"status": "SKIP", "reason": "offline"},
            "HISTORICAL_ANALOG": {"status": "SKIP", "reason": "cold start"},
        },
    )
    assert rec_ok.all_sanity_passed is True


# ── CROSS_ASSET is a shadow check (Anik 2026-11-23, Codex review 6030559940) ──


def _gated_engine(monkeypatch: pytest.MonkeyPatch, **checks: dict) -> tuple[OptionsRecommender, Any, Any]:
    """A recommender on the fake DB whose named sanity layers return fixed verdicts."""
    _freeze_date(monkeypatch, RUN_WED)
    db = _FakeDb(_FakeConn(snapshots=[_contract_row(strike=105.0, expiry=EXP_21D, bid=0.95, ask=1.05, implied_vol=0.28)]))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)
    layer = {
        "DATA_QUALITY": "_sanity_data_quality",
        "DEALER_FLOW": "_sanity_dealer_flow",
        "CROSS_ASSET": "_sanity_cross_asset",
        "LLM_REVIEW": "_sanity_llm_review",
        "HISTORICAL_ANALOG": "_sanity_historical_analog",
    }
    defaults = {"DATA_QUALITY": {"status": "PASS", "reason": "ok"},
                "DEALER_FLOW": {"status": "PASS", "reason": "ok"},
                "CROSS_ASSET": {"status": "PASS", "reason": "ok"},
                "HISTORICAL_ANALOG": {"status": "SKIP", "reason": "cold start"}}
    for name, verdict in {**defaults, **checks}.items():
        monkeypatch.setattr(rec_engine, layer[name], lambda *_a, _v=verdict, **_k: dict(_v))
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0, "put_wall": 90.0})
    return rec_engine, db, gex


def test_check_classes_are_disjoint_and_shadow_checks_are_named() -> None:
    required = recommender_mod.REQUIRED_CHECKS
    optional = recommender_mod.OPTIONAL_CHECKS
    shadow = recommender_mod.SHADOW_CHECKS
    assert shadow == frozenset({"CROSS_ASSET", "LLM_REVIEW"})
    assert not (required & optional) and not (required & shadow) and not (optional & shadow)
    assert "DEALER_FLOW" in optional  # its FAIL still rejects


def test_cross_asset_fail_alone_does_not_reject_and_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    fail = {"status": "FAIL", "reason": "Momentum (-5.00%, SPY close 2026-11-10 to 2026-11-17) and regime both contradict CALL"}
    rec_engine, db, gex = _gated_engine(monkeypatch, CROSS_ASSET=fail)
    rec = rec_engine._build_recommendation(_make_opp(direction="CALL", spot=100.0, score=8.5), gex, db)
    assert rec is not None
    assert rec.sanity_status["CROSS_ASSET"] == {**fail, "shadow": True}
    assert rec.all_sanity_passed is True
    assert rec_engine.last_rejection_counts == {}


_SHADOW_VERDICTS = [{"status": "FAIL", "reason": "shadow"}, {"status": "SKIP", "reason": "shadow"}]


@pytest.mark.parametrize("shadow", _SHADOW_VERDICTS, ids=["shadow-FAIL", "shadow-SKIP"])
@pytest.mark.parametrize(("dq", "code"), [
    ({"status": "FAIL", "reason": "stale snapshot"}, "sanity_failed:DATA_QUALITY"),
    ({"status": "SKIP", "reason": "no snapshot"}, "required_check_skipped:DATA_QUALITY"),
])
def test_data_quality_still_rejects_beside_a_shadow_verdict(monkeypatch: pytest.MonkeyPatch, dq, code, shadow) -> None:
    rec_engine, db, gex = _gated_engine(monkeypatch, DATA_QUALITY=dq, CROSS_ASSET=shadow)
    assert rec_engine._build_recommendation(_make_opp(), gex, db) is None
    assert rec_engine.last_rejection_counts == {code: 1}


@pytest.mark.parametrize("shadow", _SHADOW_VERDICTS, ids=["shadow-FAIL", "shadow-SKIP"])
def test_dealer_flow_fail_still_rejects_and_is_named(monkeypatch: pytest.MonkeyPatch, shadow) -> None:
    # The rejection reason is DEALER_FLOW's, never the shadow check's (a
    # shadow SKIP is not a "required check skipped").
    rec_engine, db, gex = _gated_engine(
        monkeypatch, DEALER_FLOW={"status": "FAIL", "reason": "long gamma, low confidence"}, CROSS_ASSET=shadow)
    assert rec_engine._build_recommendation(_make_opp(), gex, db) is None
    assert rec_engine.last_rejection_counts == {"sanity_failed:DEALER_FLOW": 1}


def test_shadow_does_not_leak_into_required_check_handling(monkeypatch: pytest.MonkeyPatch) -> None:
    # A shadow SKIP is not a "required check skipped", and a missing or
    # malformed shadow entry neither passes nor fails a recommendation.
    rec_engine, db, gex = _gated_engine(monkeypatch, CROSS_ASSET={"status": "SKIP", "reason": "No momentum: stale"})
    rec = rec_engine._build_recommendation(_make_opp(), gex, db)
    assert rec is not None and rec_engine.last_rejection_counts == {}
    assert rec.sanity_status["CROSS_ASSET"] == {"status": "SKIP", "reason": "No momentum: stale", "shadow": True}
    base = {"DATA_QUALITY": {"status": "PASS", "reason": "ok"}, "DEALER_FLOW": {"status": "PASS", "reason": "ok"}}
    for shadow_entry in ({}, {"CROSS_ASSET": "garbage"}, {"CROSS_ASSET": {"status": "FAIL", "reason": "x"}}):
        rec_x = OptionsRecommendation(ticker="SPY", direction="CALL", strike=105.0, expiry=EXP_21D.isoformat(),
                                      entry_price=1.06, sanity_status={**base, **shadow_entry})
        assert rec_x.all_sanity_passed is True
    only_shadow = OptionsRecommendation(ticker="SPY", direction="CALL", strike=105.0, expiry=EXP_21D.isoformat(),
                                        entry_price=1.06, sanity_status={"CROSS_ASSET": {"status": "PASS", "reason": "x"}})
    assert only_shadow.all_sanity_passed is False  # DATA_QUALITY is still required


def test_pipeline_log_counts_shadow_fail_separately(monkeypatch: pytest.MonkeyPatch) -> None:
    from loguru import logger

    lines: list[str] = []
    sink = logger.add(lambda m: lines.append(str(m)), format="{message}")
    try:
        rec_engine, db, gex = _gated_engine(monkeypatch, CROSS_ASSET={"status": "FAIL", "reason": "shadow"})
        assert rec_engine._build_recommendation(_make_opp(), gex, db) is not None
    finally:
        logger.remove(sink)
    pipeline = [line for line in lines if line.startswith("Sanity pipeline for")]
    assert pipeline and pipeline[-1].strip().endswith("2 PASS, 1 SKIP, 0 FAIL, 1 shadow FAIL")


def _without_check(rec: OptionsRecommendation, name: str) -> dict:
    from dataclasses import asdict

    out = asdict(rec)
    out["sanity_status"] = {k: v for k, v in out["sanity_status"].items() if k != name}
    return out


def _without_cross_asset(rec: OptionsRecommendation) -> dict:
    return _without_check(rec, "CROSS_ASSET")


# ── LLM_REVIEW is a shadow check: a model's opinion is advice, as in the gateway ──


@pytest.mark.parametrize("verdict", [
    {"status": "FAIL", "reason": "Thesis makes no logical sense"},
    {"status": "SKIP", "reason": "LLM not available for review"},
], ids=["FAIL", "SKIP"])
def test_llm_review_never_changes_the_recommendation(monkeypatch: pytest.MonkeyPatch, verdict) -> None:
    from datetime import datetime, timezone

    decided = datetime(2026, 11, 18, 16, 0, tzinfo=timezone.utc)
    built = []
    for llm in ({"status": "PASS", "reason": "plausible"}, verdict):
        rec_engine, db, gex = _gated_engine(monkeypatch, LLM_REVIEW=llm)
        rec = rec_engine._build_recommendation(_make_opp(), gex, db, run_date=RUN_WED, decision_ts=decided)
        assert rec is not None and rec.all_sanity_passed is True and rec_engine.last_rejection_counts == {}
        built.append(rec)
    assert _without_check(built[0], "LLM_REVIEW") == _without_check(built[1], "LLM_REVIEW")
    assert built[1].sanity_status["LLM_REVIEW"] == {**verdict, "shadow": True}


@pytest.mark.parametrize(("check", "entry", "code"), [
    ("DATA_QUALITY", {"status": "FAIL", "reason": "spread too wide"}, "sanity_failed:DATA_QUALITY"),
    ("DEALER_FLOW", {"status": "FAIL", "reason": "long gamma"}, "sanity_failed:DEALER_FLOW"),
    ("HISTORICAL_ANALOG", {"status": "FAIL", "reason": "similar setups lost"}, "sanity_failed:HISTORICAL_ANALOG"),
])
def test_an_llm_pass_does_not_rescue_another_failed_check(monkeypatch: pytest.MonkeyPatch, check, entry, code) -> None:
    for llm in ({"status": "PASS", "reason": "plausible"}, {"status": "FAIL", "reason": "no"}):
        rec_engine, db, gex = _gated_engine(monkeypatch, LLM_REVIEW=llm, **{check: entry})
        assert rec_engine._build_recommendation(_make_opp(), gex, db) is None
        assert rec_engine.last_rejection_counts == {code: 1}


@pytest.mark.parametrize("verdict", [
    {"status": "FAIL", "reason": "Momentum (-9.00%) and regime both contradict CALL"},
    {"status": "SKIP", "reason": "No momentum: no completed SPY close"},
], ids=["FAIL", "SKIP"])
def test_output_parity_build_recommendation_with_or_without_cross_asset_fail(
    monkeypatch: pytest.MonkeyPatch, verdict,
) -> None:
    """Same inputs, CROSS_ASSET PASS vs FAIL/SKIP: the same recommendation is emitted (Codex 6030789774)."""
    from datetime import datetime, timezone

    decided = datetime(2026, 11, 18, 16, 0, tzinfo=timezone.utc)
    built = {}
    for label, ca in (("pass", {"status": "PASS", "reason": "aligned"}), ("other", verdict)):
        rec_engine, db, gex = _gated_engine(monkeypatch, CROSS_ASSET=ca)
        built[label] = (rec_engine._build_recommendation(_make_opp(direction="CALL", spot=100.0, score=8.5), gex, db,
                                                         run_date=RUN_WED, decision_ts=decided),
                        dict(rec_engine.last_rejection_counts))
    (rec_pass, rej_pass), (rec_other, rej_other) = built["pass"], built["other"]
    assert rec_pass is not None and rec_other is not None
    assert _without_cross_asset(rec_pass) == _without_cross_asset(rec_other)
    assert rej_pass == rej_other == {}
    assert rec_other.sanity_status["CROSS_ASSET"] == {**verdict, "shadow": True}


def _generate_with_cross_asset(monkeypatch: pytest.MonkeyPatch, verdict: dict, decided) -> tuple[list, dict, dict]:
    """The rejection-counts fixture (AAA emits, BBB stale, CCC rejected) with a fixed CROSS_ASSET verdict."""
    import sys
    import discovery.options_scanner as scanner_mod
    import physics.dealer_gamma as gex_mod

    _freeze_date(monkeypatch, RUN_WED)
    snapshots = [
        _contract_row(ticker="AAA", strike=105.0, expiry=EXP_21D, bid=0.95, ask=1.05, implied_vol=0.28),
        _contract_row(ticker="BBB", strike=105.0, expiry=EXP_21D, snap_date=date(2026, 11, 10)),
        _contract_row(ticker="CCC", strike=103.0, expiry=EXP_21D, bid=0.95, ask=1.05, implied_vol=0.25),
    ]
    db = _FakeDb(_FakeConn(snapshots=snapshots))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)
    monkeypatch.setattr(rec_engine, "_persist_recommendations", lambda _db, recs: len(recs))
    monkeypatch.setattr(rec_engine, "_sanity_cross_asset", lambda *_a, **_k: dict(verdict))
    opps = [
        _make_opp(ticker="AAA", direction="CALL", spot=100.0, score=8.5),
        _make_opp(ticker="BBB", direction="CALL", spot=100.0, score=8.5),
        _make_opp(ticker="CCC", direction="CALL", spot=100.0, score=2.0, confidence="LOW"),
    ]
    profiles = {"AAA": {"regime": "SHORT_GAMMA", "call_wall": 110.0},
                "BBB": {"regime": "SHORT_GAMMA", "call_wall": 110.0},
                "CCC": {"regime": "NEUTRAL", "call_wall": 104.0}}

    class _FakeScanner:
        def __init__(self, db_engine):
            pass

        def scan_all(self, tickers=None, min_score=0.0):
            return opps

    class _FakeGex:
        def __init__(self, db_engine):
            pass

        def compute_gex_profile(self, ticker):
            return profiles[ticker]

    monkeypatch.setattr(scanner_mod, "OptionsScanner", _FakeScanner)
    monkeypatch.setattr(gex_mod, "DealerGammaEngine", _FakeGex)
    monkeypatch.setitem(sys.modules, "api.main", SimpleNamespace(broadcast_event=lambda *_a, **_k: None))
    recs = rec_engine.generate_recommendations(engine=db, run_date=RUN_WED, decision_ts=decided)
    return recs, dict(rec_engine.last_rejection_counts), dict(rec_engine.last_run_summary)


def test_output_parity_generate_recommendations_with_or_without_cross_asset_fail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The emitted set, rejection counts and run summary do not depend on CROSS_ASSET's verdict."""
    from datetime import datetime, timezone

    decided = datetime(2026, 11, 18, 16, 0, tzinfo=timezone.utc)
    recs_p, rej_p, sum_p = _generate_with_cross_asset(monkeypatch, {"status": "PASS", "reason": "aligned"}, decided)
    recs_f, rej_f, sum_f = _generate_with_cross_asset(
        monkeypatch, {"status": "FAIL", "reason": "both contradict CALL"}, decided)
    assert [r.ticker for r in recs_p] == [r.ticker for r in recs_f] == ["AAA"]
    assert [_without_cross_asset(r) for r in recs_p] == [_without_cross_asset(r) for r in recs_f]
    assert rej_p == rej_f and sum(rej_f.values()) == 2
    assert sum_p == sum_f
    assert recs_f[0].sanity_status["CROSS_ASSET"] == {"status": "FAIL", "reason": "both contradict CALL", "shadow": True}


def test_date_only_reconstruction_never_vetoes_even_outside_shadow(monkeypatch: pytest.MonkeyPatch) -> None:
    """Codex 6030789774: a date-only reconstruction cannot produce a veto, independently of shadow.

    Simulates CROSS_ASSET promoted out of SHADOW_CHECKS into OPTIONAL_CHECKS:
    a FAIL fenced at a decision instant then rejects, a date-only one does not.
    """
    monkeypatch.setattr(recommender_mod, "SHADOW_CHECKS", recommender_mod.SHADOW_CHECKS - {"CROSS_ASSET"})
    monkeypatch.setattr(recommender_mod, "OPTIONAL_CHECKS", recommender_mod.OPTIONAL_CHECKS | {"CROSS_ASSET"})
    live_fail = {"status": "FAIL", "reason": "contradict CALL", "basis": "decision_time"}
    replay_fail = {"status": "FAIL", "reason": "contradict CALL", "basis": "date_only_reconstruction"}

    rec_engine, db, gex = _gated_engine(monkeypatch, CROSS_ASSET=live_fail)
    assert rec_engine._build_recommendation(_make_opp(), gex, db) is None
    assert rec_engine.last_rejection_counts == {"sanity_failed:CROSS_ASSET": 1}

    rec_engine, db, gex = _gated_engine(monkeypatch, CROSS_ASSET=replay_fail)
    rec = rec_engine._build_recommendation(_make_opp(), gex, db)
    assert rec is not None and rec_engine.last_rejection_counts == {}
    assert rec.sanity_status["CROSS_ASSET"] == replay_fail  # the verdict is kept, not relabelled


def test_required_checks_gate_even_when_marked_date_only() -> None:
    assert recommender_mod._vetoes("DATA_QUALITY", {"status": "FAIL", "basis": "date_only_reconstruction"}) is True
    assert recommender_mod._vetoes("CROSS_ASSET", {"status": "FAIL", "basis": "decision_time"}) is False  # shadow
    assert recommender_mod._vetoes("DEALER_FLOW", {"status": "FAIL"}) is True


# ── Defect 5: Data-quality SQL must filter by expiry with bound params ──────


def test_defect5_data_quality_sql_filters_by_expiry_with_bound_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_sanity_data_quality must judge the recommended expiry, not another expiry at the same strike."""
    _freeze_date(monkeypatch, RUN_WED)
    exp_other = date(2026, 12, 4)
    exp_recommended = EXP_MONTHLY  # 2026-12-18

    conn = _FakeConn(snapshots=[
        # Different expiry with healthy metrics (would falsely PASS if expiry isn't filtered)
        _contract_row(
            strike=105.0, expiry=exp_other, bid=2.00, ask=2.10,
            implied_vol=0.25, open_interest=5000, snap_date=RUN_WED,
        ),
        # Recommended expiry with bad OI and wide spread (must FAIL)
        _contract_row(
            strike=105.0, expiry=exp_recommended, bid=0.50, ask=1.50,
            implied_vol=0.25, open_interest=10, snap_date=date(2026, 11, 17),
        ),
    ])
    db = _FakeDb(conn)
    rec_engine = OptionsRecommender(db)

    rec = OptionsRecommendation(
        ticker="SPY",
        direction="CALL",
        strike=105.0,
        expiry=exp_recommended.isoformat(),
        entry_price=1.5065,
    )
    result = rec_engine._sanity_data_quality(rec, db)

    assert result["status"] == "FAIL", result
    dq_sql, dq_params = conn.queries[-1]
    assert ":expiry" in dq_sql
    assert "expiry" in dq_params
    assert exp_recommended.isoformat() not in dq_sql  # bound param, never string-formatted


# ── Defect 6: Ask+fee entry, half-spread+fee exit, freshness, DTE from run_date


def test_defect6_entry_pays_ask_plus_fee_and_exit_pays_half_spread_and_fee(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """EV and Kelly pay ask + $0.65/contract leg fee; target exit deducts half-spread + fee; mid stays displayed."""
    _freeze_date(monkeypatch, RUN_WED)
    fee_const = getattr(recommender_mod, "OPTION_FEE_PER_CONTRACT", None)
    assert fee_const == pytest.approx(0.65)

    bid, ask = 0.90, 1.10  # mid=1.00, half_spread=0.10, spread=20% (< 25% limit)
    db = _FakeDb(_FakeConn(snapshots=[
        _contract_row(strike=104.0, expiry=EXP_21D, bid=bid, ask=ask, implied_vol=0.25),
    ]))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)

    opp = _make_opp(direction="CALL", spot=100.0, score=9.0, confidence="HIGH")
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 112.0})

    rec = rec_engine._build_recommendation(opp, gex, db)
    assert rec is not None

    fee_per_share = 0.65 / 100.0
    expected_entry_cost = ask + fee_per_share
    expected_theo = _bs_call_price(112.0, 104.0, 10.5 / 365.0, 0.05, 0.25)
    expected_exit = expected_theo - 0.10 - fee_per_share

    assert rec.entry_price == pytest.approx(expected_entry_cost, abs=1e-4)
    assert rec.entry_bid == pytest.approx(bid)
    assert rec.entry_ask == pytest.approx(ask)
    assert getattr(rec, "entry_mid", None) == pytest.approx(1.00)
    assert rec.target_price == pytest.approx(expected_exit, abs=0.02)

    # EV must reflect ask+fee entry and spread+fee exit (strictly below fee-free mid EV)
    win_prob = rec_engine._estimate_win_probability(opp, {"regime": "SHORT_GAMMA", "call_wall": 112.0})
    fee_free_ev = win_prob * (expected_theo - 1.00) - (1.0 - win_prob) * (1.00 - 0.50)
    assert rec.expected_return < fee_free_ev


def test_defect6_stale_snapshot_rejected_and_trading_calendar_freshness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Snapshots older than the previous trading session are rejected; weekends & holidays are respected."""
    # Case 1: Wednesday 2026-11-18 -> Monday 2026-11-16 is 2 trading sessions old -> REJECT
    _freeze_date(monkeypatch, RUN_WED)
    db_stale = _FakeDb(_FakeConn(snapshots=[
        _contract_row(strike=105.0, expiry=EXP_21D, snap_date=date(2026, 11, 16)),
    ]))
    rec_engine = OptionsRecommender(db_stale)
    _disable_llm(rec_engine, monkeypatch)
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0})

    assert rec_engine._build_recommendation(_make_opp(), gex, db_stale) is None

    # Case 2: Monday 2026-11-23 -> Friday 2026-11-20 (3 cal days, prev trading session) -> ACCEPT
    mon = date(2026, 11, 23)
    _freeze_date(monkeypatch, mon)
    db_fri = _FakeDb(_FakeConn(snapshots=[
        _contract_row(strike=105.0, expiry=EXP_MONTHLY, snap_date=date(2026, 11, 20)),
    ]))
    rec_mon = OptionsRecommender(db_fri)
    _disable_llm(rec_mon, monkeypatch)
    assert rec_mon._build_recommendation(_make_opp(), gex, db_fri) is not None

    # Thursday 2026-11-19 on Monday 2026-11-23 -> REJECT
    db_thu = _FakeDb(_FakeConn(snapshots=[
        _contract_row(strike=105.0, expiry=EXP_MONTHLY, snap_date=date(2026, 11, 19)),
    ]))
    rec_mon2 = OptionsRecommender(db_thu)
    _disable_llm(rec_mon2, monkeypatch)
    assert rec_mon2._build_recommendation(_make_opp(), gex, db_thu) is None

    # Case 3: Tuesday after Labor Day (2026-09-08) -> Friday 2026-09-04 (prev trading session) -> ACCEPT
    tue_after_labor = date(2026, 9, 8)
    _freeze_date(monkeypatch, tue_after_labor)
    db_holiday = _FakeDb(_FakeConn(snapshots=[
        _contract_row(strike=105.0, expiry=date(2026, 10, 16), snap_date=date(2026, 9, 4)),
    ]))
    rec_hol = OptionsRecommender(db_holiday)
    _disable_llm(rec_hol, monkeypatch)
    assert rec_hol._build_recommendation(_make_opp(), gex, db_holiday) is not None


def test_defect6_dte_measured_from_run_date_not_snap_date(monkeypatch: pytest.MonkeyPatch) -> None:
    """DTE must be measured from run_date (Wed -> Fri = 2 DTE < 3 min), not snap_date (Tue -> Fri = 3)."""
    _freeze_date(monkeypatch, RUN_WED)  # Wed 2026-11-18
    fri_2dte = date(2026, 11, 20)       # 2 days from RUN_WED, 3 days from Tue snap_date
    db = _FakeDb(_FakeConn(snapshots=[
        _contract_row(
            strike=105.0, expiry=fri_2dte, snap_date=date(2026, 11, 17),
            bid=0.95, ask=1.05, implied_vol=0.45, open_interest=2000,
        ),
    ]))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0})

    # Measured from run_date, DTE is 2 < _MIN_DTE (3), so contract must be rejected
    rec = rec_engine._build_recommendation(_make_opp(), gex, db)
    assert rec is None


# ── Defect 7: Joint strike/expiry selection, no BS fallback for missing row ─


def test_defect7_joint_strike_expiry_never_invents_missing_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Strike and expiry are chosen jointly from rows in the same snapshot; missing pairs reject."""
    _freeze_date(monkeypatch, RUN_WED)
    exp_weekly = date(2026, 11, 27)   # 9 DTE weekly
    exp_monthly = EXP_MONTHLY         # 30 DTE monthly (3rd Friday)

    # Weekly has strike 103 (higher gamma due to short T), monthly ONLY has strike 105.
    # Independent selection picks (103, exp_monthly) which does NOT exist in the chain!
    snapshots = [
        _contract_row(strike=103.0, expiry=exp_weekly, open_interest=700, bid=0.95, ask=1.05, implied_vol=0.25),
        _contract_row(strike=105.0, expiry=exp_monthly, open_interest=5000, bid=0.95, ask=1.05, implied_vol=0.25),
    ]
    db = _FakeDb(_FakeConn(snapshots=snapshots, spot=100.0, atm_iv=0.25))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0})

    rec = rec_engine._build_recommendation(_make_opp(), gex, db)
    assert rec is not None
    # Must be an actual pair from the snapshot: (105.0, exp_monthly), NEVER (103.0, exp_monthly)
    existing_pairs = {(r["strike"], r["expiry"].isoformat()) for r in snapshots}
    assert (rec.strike, rec.expiry) in existing_pairs
    assert (rec.strike, rec.expiry) == (105.0, exp_monthly.isoformat())


def test_defect7_missing_contract_rejects_with_contract_not_in_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When no eligible (strike, expiry) exists in chain, reject with 'contract_not_in_chain' (no BS fallback)."""
    _freeze_date(monkeypatch, RUN_WED)
    exp_weekly = date(2026, 11, 27)
    exp_monthly = EXP_MONTHLY

    # Monthly has high OI but only strike 130 (outside OTM window [102, 110]).
    # Weekly has strike 105 but total expiry OI=200 < _MIN_OI_FOR_EXPIRY (500).
    # Independent selection found strike=105 (from weekly) and expiry=monthly, then fell back to BS!
    snapshots = [
        _contract_row(strike=105.0, expiry=exp_weekly, open_interest=200, bid=0.95, ask=1.05, implied_vol=0.25),
        _contract_row(strike=130.0, expiry=exp_monthly, open_interest=5000, bid=0.10, ask=0.12, implied_vol=0.25),
    ]
    db = _FakeDb(_FakeConn(snapshots=snapshots, spot=100.0, atm_iv=0.25))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)
    gex = _make_gex_engine({"regime": "SHORT_GAMMA", "call_wall": 110.0})

    rec = rec_engine._build_recommendation(_make_opp(), gex, db)
    assert rec is None
    assert getattr(rec_engine, "last_rejection_counts", {}).get("contract_not_in_chain") == 1

    # Direct _get_entry_price on a non-existent contract must also return None (no BS fallback)
    assert rec_engine._get_entry_price(db, "SPY", 105.0, exp_monthly, "CALL") is None


# ── Defect 8: to_trade_ticket() stop-loss stock direction ───────────────────


def test_defect8_to_trade_ticket_stop_loss_direction() -> None:
    """CALL stop triggers when stock drops BELOW stop_loss_stock; PUT when stock rises ABOVE."""
    call_rec = OptionsRecommendation(
        ticker="SPY",
        direction="CALL",
        strike=105.0,
        expiry=EXP_21D.isoformat(),
        entry_price=1.06,
        stop_loss=0.53,
        stop_loss_stock=95.0,
    )
    put_rec = OptionsRecommendation(
        ticker="SPY",
        direction="PUT",
        strike=95.0,
        expiry=EXP_21D.isoformat(),
        entry_price=1.06,
        stop_loss=0.53,
        stop_loss_stock=105.0,
    )
    assert "stock below $95.00" in call_rec.to_trade_ticket()
    assert "stock above $105.00" in put_rec.to_trade_ticket()


# ── Rejection counts exposed on run summary ─────────────────────────────────


def test_generate_recommendations_exposes_rejection_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """generate_recommendations exposes per-reason rejection counts without changing its list return."""
    _freeze_date(monkeypatch, RUN_WED)
    snapshots = [
        _contract_row(ticker="AAA", strike=105.0, expiry=EXP_21D, bid=0.95, ask=1.05, implied_vol=0.28),
        _contract_row(ticker="BBB", strike=105.0, expiry=EXP_21D, snap_date=date(2026, 11, 10)),  # stale
        _contract_row(ticker="CCC", strike=103.0, expiry=EXP_21D, bid=0.95, ask=1.05, implied_vol=0.25),
    ]
    db = _FakeDb(_FakeConn(snapshots=snapshots))
    rec_engine = OptionsRecommender(db)
    _disable_llm(rec_engine, monkeypatch)
    monkeypatch.setattr(rec_engine, "_persist_recommendations", lambda _db, recs: len(recs))

    opps = [
        _make_opp(ticker="AAA", direction="CALL", spot=100.0, score=8.5),
        _make_opp(ticker="BBB", direction="CALL", spot=100.0, score=8.5),
        _make_opp(ticker="CCC", direction="CALL", spot=100.0, score=2.0, confidence="LOW"),
    ]
    gex_profiles = {
        "AAA": {"regime": "SHORT_GAMMA", "call_wall": 110.0},
        "BBB": {"regime": "SHORT_GAMMA", "call_wall": 110.0},
        "CCC": {"regime": "NEUTRAL", "call_wall": 104.0},
    }

    class _FakeScanner:
        def __init__(self, db_engine):
            pass

        def scan_all(self, tickers=None, min_score=0.0):
            return opps

    class _FakeGex:
        def __init__(self, db_engine):
            pass

        def compute_gex_profile(self, ticker):
            return gex_profiles[ticker]

    import sys
    import discovery.options_scanner as scanner_mod
    import physics.dealer_gamma as gex_mod

    monkeypatch.setattr(scanner_mod, "OptionsScanner", _FakeScanner)
    monkeypatch.setattr(gex_mod, "DealerGammaEngine", _FakeGex)
    monkeypatch.setitem(sys.modules, "api.main", SimpleNamespace(broadcast_event=lambda *_a, **_k: None))

    recs = rec_engine.generate_recommendations(engine=db)
    assert len(recs) == 1
    assert recs[0].ticker == "AAA"

    counts = getattr(rec_engine, "last_rejection_counts", None)
    assert isinstance(counts, dict)
    assert sum(counts.values()) == 2
    summary = getattr(rec_engine, "last_run_summary", None)
    assert isinstance(summary, dict)
    assert summary["rejection_counts"] == counts
    assert summary["emitted"] == 1
    assert summary["rejected"] == 2
