"""New postmortem records read their price path through the realized-outcome seam (slice E, PR 2).

Settled design (slice E brief, owner decisions Q4-Q8):

* Q5: a new record's price path is the underlying's Settled closes, read through
  ``evaluation.realized_outcomes.settled_path``: settled closes only, received by the writer's one
  injected clock, nothing dated after the expiry (not scored_at past it), on the decision date's
  split basis, Tiingo-anchored (ADR 0001, ``oracle_expiry_close_v3``: never Yahoo alone). No
  usable close is an empty path with its reason recorded, never 0.0 and never a fallback.
* Q6: missing values are None (never 0.0) and a measured 0.0 stays 0.0; an Oracle target is
  never narrated as a strike; BULLISH / BEARISH classify like CALL / PUT through ``graded_side``.
* Q7: clock, store, emit, LLM and market are injected; these tests use in-memory adapters.

Old ``trade_postmortems`` rows are not rewritten (Q8): nothing here reads or writes them.
"""
from __future__ import annotations

import json
import os
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

os.environ.setdefault("DB_PASSWORD", "ci_placeholder_pw")

import intelligence.postmortem as pm_mod
from evaluation.realized_outcomes import (
    V2_1,
    V3,
    CloseVintage,
    InMemorySettledMarket,
    SplitEvent,
    settled_path,
)
from intelligence.postmortem import (
    InMemoryEmit,
    InMemoryRecordStore,
    _classify_prediction_failure,
    _summarise_what_happened,
    generate_postmortem,
    generate_prediction_postmortem,
)

UTC = timezone.utc
NY = ZoneInfo("America/New_York")

# Mon 2026-11-09 .. Fri 11-13 (expiry), Mon 11-16, Tue 11-17 (scored, past the expiry).
MON, TUE, WED, THU, FRI = (date(2026, 11, 9) + timedelta(days=i) for i in range(5))
NEXT_MON, NEXT_TUE = date(2026, 11, 16), date(2026, 11, 17)
CREATED = datetime(2026, 11, 9, 15, 0, tzinfo=UTC)     # 10:00 ET Monday
SCORED = datetime(2026, 11, 17, 22, 0, tzinfo=UTC)     # four days after the expiry
NOW = datetime(2026, 11, 20, 15, 0, tzinfo=UTC)        # the writer's one clock


def _ny(d: date, hh: int, mm: int = 0) -> datetime:
    return datetime.combine(d, time(hh, mm), NY)


def _v(d: date, value: float, *, source: str = "TIINGO", received: datetime | None = None,
       ticker: str = "SPY") -> CloseVintage:
    return CloseVintage(ticker, d, value, source, received or _ny(d, 19, 30).astimezone(UTC))


def _market(*vintages: CloseVintage, splits=None, ticker: str = "SPY") -> InMemorySettledMarket:
    return InMemorySettledMarket({ticker: list(vintages)}, {ticker: list(splits or ())})


WEEK = (_v(MON, 100.0), _v(TUE, 102.0), _v(WED, 101.0), _v(THU, 99.0), _v(FRI, 98.0),
        _v(NEXT_MON, 97.0), _v(NEXT_TUE, 96.0))


# ── the seam: settled_path ──────────────────────────────────────────────────────────────────────────

def test_settled_path_is_tiingo_anchored_a_yahoo_only_date_is_absent():
    market = _market(_v(MON, 100.0), _v(TUE, 102.0, source="yfinance"),
                     _v(WED, 101.0), _v(WED, 101.02, source="yfinance"))
    path = settled_path(market, "SPY", start=MON, end=FRI, known_at=NOW, basis_date=MON, rule=V3)
    assert [p.obs_date for p in path] == [MON, WED]
    assert all(p.close.source == "TIINGO" for p in path)
    # The live rule (first source wins) would price Tuesday on Yahoo alone; the path's rule does not.
    v2 = settled_path(market, "SPY", start=MON, end=FRI, known_at=NOW, basis_date=MON, rule=V2_1)
    assert TUE in [p.obs_date for p in v2]


def test_settled_path_reads_only_settled_closes_known_at_the_clock_and_inside_the_window():
    market = _market(
        _v(MON, 100.0),
        _v(TUE, 102.0, received=_ny(TUE, 15)),           # intraday capture: not a close
        _v(WED, 101.0, received=NOW + timedelta(hours=1)),  # received after the clock
        _v(THU, 99.0),
        _v(NEXT_MON, 97.0),                              # after the window's end
    )
    path = settled_path(market, "SPY", start=MON, end=FRI, known_at=NOW, basis_date=MON, rule=V3)
    assert [(p.obs_date, p.price) for p in path] == [(MON, 100.0), (THU, 99.0)]


def test_settled_path_puts_every_close_on_the_basis_dates_shares():
    split = SplitEvent("SPY", WED, 2.0, "TIINGO", _ny(TUE, 20).astimezone(UTC))
    market = _market(_v(MON, 100.0), _v(TUE, 102.0), _v(WED, 50.5), _v(THU, 49.5), splits=[split])
    path = settled_path(market, "SPY", start=MON, end=THU, known_at=NOW, basis_date=MON, rule=V3)
    assert [p.price for p in path] == pytest.approx([100.0, 102.0, 101.0, 99.0])
    assert [p.split_factor for p in path] == pytest.approx([1.0, 1.0, 2.0, 2.0])
    # A split recorded after the clock is not known yet: no basis repair.
    late = SplitEvent("SPY", WED, 2.0, "TIINGO", NOW + timedelta(days=1))
    unknown = settled_path(_market(_v(WED, 50.5), splits=[late]), "SPY", start=MON, end=THU,
                           known_at=NOW, basis_date=MON, rule=V3)
    assert [p.price for p in unknown] == [50.5]


def test_settled_path_needs_an_aware_clock_and_a_named_rule():
    with pytest.raises(ValueError):
        settled_path(_market(), "SPY", start=MON, end=FRI, known_at=datetime(2026, 11, 20),
                     basis_date=MON, rule=V3)
    with pytest.raises(TypeError):
        settled_path(_market(), "SPY", start=MON, end=FRI, known_at=NOW, basis_date=MON)  # type: ignore[call-arg]
    assert settled_path(_market(*WEEK), "SPY", start=FRI, end=MON, known_at=NOW,
                        basis_date=FRI, rule=V3) == []


# ── the prediction writer ───────────────────────────────────────────────────────────────────────────

def _prediction_row(*, direction="CALL", target=None, entry=100.0, expected=None,
                    actual_price=98.0, actual_move=-2.0, pnl=-2.0, signals=None):
    return (
        "pred-1", "SPY", direction, target, entry, FRI,
        0.7, expected, "some_model", json.dumps(signals or []),
        "[]", "{}", "miss", actual_price, actual_move, pnl, SCORED, "missed", CREATED,
    )


class _RowEngine:
    """Serves the one prediction / trade row a writer selects; any other read is a test failure."""

    def __init__(self, row):
        self.row = row
        self.reads: list[str] = []

    def connect(self):
        return self

    def begin(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, stmt, params=None):
        sql = " ".join(str(stmt).split())
        self.reads.append(sql)
        engine = self

        class _Res:
            def fetchone(self):
                if "WHERE id = :id" in sql:
                    return engine.row
                raise AssertionError("unexpected read: " + sql)

        return _Res()


def _write_prediction(market, **row_kw):
    records = InMemoryRecordStore()
    pm = generate_prediction_postmortem(
        _RowEngine(_prediction_row(**row_kw)), "pred-1", narrate=False,
        records=records, emit=InMemoryEmit(), clock=lambda: NOW, market=market,
    )
    return pm, records


@pytest.fixture(autouse=True)
def _no_ddl(monkeypatch):
    monkeypatch.setattr(pm_mod, "_ensure_tables", lambda _e: None)


def test_a_new_prediction_record_reads_settled_closes_to_the_expiry_not_to_scored_at():
    pm, records = _write_prediction(_market(*WEEK))
    assert pm is not None and len(records.records) == 1
    assert [p["date"] for p in pm.price_path] == [d.isoformat() for d in (MON, TUE, WED, THU, FRI)]
    assert [p["price"] for p in pm.price_path] == [100.0, 102.0, 101.0, 99.0, 98.0]
    assert {p["source"] for p in pm.price_path} == {"TIINGO"}
    basis = pm.data_at_decision["price_path_basis"]
    assert basis["source"] == pm_mod.PRICE_PATH_SOURCE == "settled_closes"
    assert basis["rule"] == V3.version
    assert basis["known_at"] == NOW.isoformat()
    assert (basis["start"], basis["end"]) == (MON.isoformat(), FRI.isoformat())
    assert basis["sessions"] == 5 and "unavailable" not in basis


def test_the_path_is_read_as_known_at_the_writers_injected_clock():
    late = _v(TUE, 102.0, received=NOW + timedelta(minutes=1))
    pm, _ = _write_prediction(_market(_v(MON, 100.0), late, _v(WED, 101.0)))
    assert [p["date"] for p in pm.price_path] == [MON.isoformat(), WED.isoformat()]
    # The same instant dates the record.
    assert pm.generated_at == NOW.isoformat()


def test_no_settled_close_is_an_empty_path_with_its_reason_never_a_yahoo_fallback_or_zero():
    yahoo_only = _market(*(_v(d, 100.0 + i, source="yfinance")
                           for i, d in enumerate((MON, TUE, WED, THU, FRI))))
    pm, records = _write_prediction(yahoo_only)
    assert pm is not None and len(records.records) == 1
    assert pm.price_path == []
    basis = pm.data_at_decision["price_path_basis"]
    assert basis["sessions"] == 0
    assert "no Settled close of SPY" in basis["unavailable"]
    assert V3.version in basis["unavailable"]
    # Without a path there is no timing or shock finding to invent.
    assert pm.failure_category == "wrong_signal"


def test_an_oracle_target_is_narrated_as_a_target_never_as_a_strike():
    pm, _ = _write_prediction(_market(*WEEK), target=105.0)
    assert "target $105.00" in pm.what_actually_happened
    assert "strike" not in pm.what_actually_happened
    missing, _ = _write_prediction(_market(*WEEK), target=None)
    assert "$0.00" not in missing.what_actually_happened
    assert "strike" not in missing.what_actually_happened
    assert "target" not in missing.what_actually_happened


def test_an_unstated_expected_move_is_none_and_a_stated_zero_stays_zero():
    pm, _ = _write_prediction(_market(*WEEK), expected=None)
    assert pm.data_at_decision["expected_move_pct"] is None
    zero, _ = _write_prediction(_market(*WEEK), expected=0.0)
    assert zero.data_at_decision["expected_move_pct"] == 0.0


def test_a_measured_zero_move_is_narrated_as_zero_not_as_missing():
    # Close == entry is a miss for a CALL; the measured move is 0.0 %, not "no data".
    flat = _market(_v(MON, 100.0), _v(TUE, 100.5), _v(WED, 100.0), _v(THU, 100.2), _v(FRI, 100.0))
    pm, _ = _write_prediction(flat, actual_price=100.0, actual_move=0.0, pnl=-0.5)
    assert pm.failure_category == "wrong_signal"
    assert "actual move was +0.0%" in pm.root_cause
    missing, _ = _write_prediction(flat, actual_price=None, actual_move=None, pnl=-0.5)
    assert "the prediction missed" in missing.root_cause


@pytest.mark.parametrize("stored, graded", [("BULLISH", "CALL"), ("BEARISH", "PUT")])
def test_bullish_and_bearish_classify_exactly_like_call_and_put(stored, graded):
    up_then_down = [{"date": "d1", "price": 100.0}, {"date": "d2", "price": 102.0},
                    {"date": "d3", "price": 99.5}]
    down_then_up = [{"date": "d1", "price": 100.0}, {"date": "d2", "price": 98.0},
                    {"date": "d3", "price": 100.5}]
    signals = [{"name": "bull_sig", "direction": "bullish"},
               {"name": "bear_sig", "direction": "bearish"}]
    for path in (up_then_down, down_then_up):
        kw = dict(ticker="SPY", entry_price=100.0, target=None, expiry=FRI, actual_price=99.0,
                  actual_move_pct=-1.0, signals=signals, anti_signals=[], price_path=path)
        mine = _classify_prediction_failure(direction=stored, **kw)
        theirs = _classify_prediction_failure(direction=graded, **kw)
        # Same category, signal attribution and lesson; the prose names the stored direction.
        assert (mine[0], mine[2], mine[3], mine[4]) == (theirs[0], theirs[2], theirs[3], theirs[4])
        assert mine[1] == theirs[1].replace(graded, stored)
    right = up_then_down if graded == "CALL" else down_then_up
    category, *_ = _classify_prediction_failure(
        ticker="SPY", direction=stored, entry_price=100.0, target=None, expiry=FRI,
        actual_price=99.0, actual_move_pct=-1.0, signals=signals, anti_signals=[], price_path=right)
    assert category == "right_signal_wrong_timing"
    _, _, wrong, right_signals, _ = _classify_prediction_failure(
        ticker="SPY", direction=stored, entry_price=100.0, target=None, expiry=FRI,
        actual_price=99.0, actual_move_pct=-1.0, signals=signals, anti_signals=[], price_path=[])
    aligned = "bull_sig" if graded == "CALL" else "bear_sig"
    assert aligned in wrong and aligned not in right_signals


def test_a_bullish_record_written_end_to_end_sees_its_right_way_move():
    pm, _ = _write_prediction(_market(*WEEK), direction="BULLISH")
    assert pm.failure_category == "right_signal_wrong_timing"


# ── the trade writer ────────────────────────────────────────────────────────────────────────────────

def _trade_row(*, strike, closed_at):
    return (7, "SPY", "CALL", strike, FRI, 1.0, 2.0, 0.5, 0.6, "thesis",
            json.dumps({}), CREATED, "LOSS", -0.6, closed_at, "", "[]", "[]", None)


def _write_trade(monkeypatch, market, *, strike=101.0, closed_at=None):
    monkeypatch.setattr(pm_mod, "_reconstruct_decision_data", lambda *_a, **_k: {})
    seen: dict = {}

    def _anchor(*_a, price_source=None, **_k):
        seen["price_source"] = price_source
        return 100.0, "fixture"

    monkeypatch.setattr(pm_mod, "_load_underlying_entry_spot", _anchor)
    records = InMemoryRecordStore()
    pm = generate_postmortem(
        _RowEngine(_trade_row(strike=strike, closed_at=closed_at or _ny(FRI, 16).astimezone(UTC))),
        7, narrate=False, records=records, emit=InMemoryEmit(), clock=lambda: NOW, market=market,
    )
    return pm, seen


def test_a_new_trade_record_reads_settled_closes_and_ends_at_an_early_close(monkeypatch):
    pm, seen = _write_trade(monkeypatch, _market(*WEEK), closed_at=_ny(WED, 15).astimezone(UTC))
    assert [p["date"] for p in pm.price_path] == [MON.isoformat(), TUE.isoformat(), WED.isoformat()]
    assert pm.data_at_decision["price_path_basis"]["end"] == WED.isoformat()
    # The entry anchor shares the path's price source: a completed close, never scanner spot.
    assert seen["price_source"] == pm_mod.PRICE_PATH_SOURCE


def test_a_trade_window_never_reaches_past_the_expiry(monkeypatch):
    pm, _ = _write_trade(monkeypatch, _market(*WEEK), closed_at=_ny(NEXT_TUE, 16).astimezone(UTC))
    assert pm.price_path[-1]["date"] == FRI.isoformat()


def test_a_trade_with_no_recorded_strike_never_narrates_a_zero_strike(monkeypatch):
    pm, _ = _write_trade(monkeypatch, _market(*WEEK), strike=None)
    assert "strike" not in pm.what_actually_happened
    assert "$0.00" not in pm.what_actually_happened
    real, _ = _write_trade(monkeypatch, _market(*WEEK), strike=101.0)
    assert "strike $101.00" in real.what_actually_happened


def test_the_summary_states_strike_and_target_only_when_they_exist():
    assert "strike $101.00" in _summarise_what_happened("SPY", "CALL", 2.0, 101.0, "LOSS", -0.5, [])
    both = _summarise_what_happened("SPY", "CALL", 100.0, None, "miss", -0.02, [], target=105.0)
    assert both.startswith("SPY CALL: entered at $100.00, target $105.00.")
