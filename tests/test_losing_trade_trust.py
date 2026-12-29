"""A losing options trade says which side each signal was on, and grades each on the stock's own move.

Owner decision 2026-12-23: only signals that were wrong lose trust. An option can lose while the
underlying moves the predicted way, so a loss alone doesn't show that a signal was wrong.
"""
from __future__ import annotations

import json
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

import intelligence.postmortem as pm_mod
from contracts.handlers import trust
from contracts.schemas import SignalGrades
from evaluation.realized_outcomes import CloseVintage, InMemorySettledMarket, SplitEvent
from oracle.entry_price_policy import ENTRY_REFERENCE_POLICY, QUOTE_REFERENCE_POLICY
from intelligence.postmortem import (
    InMemoryEmit,
    InMemoryRecordStore,
    PostMortem,
    _emit_trade_postmortem,
    generate_postmortem,
)

CALL_TRADE = {
    "decision_signals": [
        {"name": "pcr", "score": 2.0, "direction": "bullish"},
        {"name": "charm", "score": 1.0, "direction": "CALL"},
        {"name": "iv_percentile", "score": 1.5, "direction": "neutral"},
        {"name": "term_structure", "score": 0.5},
    ],
    "decision_signals_opposing": [{"name": "max_pain", "score": 1.0, "direction": "bearish"}],
}


def _event(direction: str, data: dict, category: str = "wrong_signal", outcome: str = "LOSS", ret: float = -0.5):
    pm = PostMortem(
        trade_id=7, ticker="AAPL", direction=direction, outcome=outcome, actual_return=ret,
        data_at_decision=data, thesis_at_decision="", sanity_results_at_decision={},
        what_actually_happened="", price_path=[], failure_category=category, root_cause="moved down",
        # The stored lists carry the opposite reading for a trade and must not be what is sent.
        which_signals_were_wrong=["pcr_was_bearish", "sanity_DEALER_FLOW_failed"],
        which_signals_were_right=["pcr_bullish"],
        what_we_missed="", recommended_fix="", confidence_in_analysis=0.5, generated_at="2026-12-23T00:00:00+00:00",
    )
    sent = InMemoryEmit()
    _emit_trade_postmortem(pm=pm, trade_id=7, emit=sent)
    (evt,) = sent.events
    assert evt.contributing_signal_ids == [r.signal_id for r in evt.signals_used]
    return evt


def _sources(direction: str, data: dict) -> list[str]:
    return [r.source for r in _event(direction, data).signals_used]


def test_backers_and_warners_are_named_by_side_and_the_rest_are_left_out():
    assert _sources("CALL", CALL_TRADE) == ["opposed_loss:max_pain", "backed_loss:pcr", "backed_loss:charm"]


def test_a_put_reads_the_same_signals_the_other_way():
    data = {
        "decision_signals": [{"name": "max_pain", "score": 1.0, "direction": "bearish"}],
        "decision_signals_opposing": [{"name": "pcr", "score": 2.0, "direction": "bullish"}],
    }
    assert _sources("PUT", data) == ["opposed_loss:pcr", "backed_loss:max_pain"]


@pytest.mark.parametrize("data", [
    {}, {"decision_signals": None}, {"decision_signals": {"pcr": 1}}, {"decision_signals": ["pcr", {"score": 1}]},
])
def test_a_trade_without_usable_signals_names_nothing(data):
    assert _sources("CALL", data) == []


def test_a_trade_with_no_side_names_nothing():
    assert _sources("STRADDLE", CALL_TRADE) == []


def test_only_an_explicit_direction_on_one_side_counts():
    data = {
        "decision_signals": [
            {"name": "both", "direction": "bullish"}, {"name": " pcr ", "direction": "Bullish"},
            {"name": 7, "direction": "bullish"}, {"name": "  ", "direction": "bullish"},
        ],
        "decision_signals_opposing": [
            {"name": "both", "direction": "bearish"}, {"name": "flat", "direction": "neutral"},
            {"name": "odd", "direction": "sideways"},
        ],
    }
    assert _sources("CALL", data) == ["backed_loss:pcr"]


@pytest.mark.parametrize("category", [
    "right_signal_wrong_timing", "insufficient_data", "external_shock", "wrong_signal"])
def test_no_losing_trade_lowers_trust_without_a_graded_direction(category):
    class NoWrites:
        def begin(self):
            raise AssertionError("trust was written")

    evt = _event("CALL", CALL_TRADE, category)
    assert evt.signals_used and evt.verdict == "MISS" and evt.realized_pnl < 0
    trust.on_postmortem_completed(evt, engine=NoWrites())


@pytest.mark.parametrize("outcome,ret", [("WIN", 0.4), ("LOSS", 0.0), ("LOSS", 0.2), ("WIN", -0.1)])
def test_only_a_loss_names_backers_and_opponents(outcome, ret):
    evt = _event("CALL", CALL_TRADE, outcome=outcome, ret=ret)
    assert evt.signals_used == [] and evt.contributing_signal_ids == []


def test_a_name_stored_twice_on_one_side_is_sent_once():
    twice = [{"name": "pcr", "direction": "bullish"}]
    assert _sources("CALL", {"decision_signals": twice, "decision_signals_opposing": twice}) == ["backed_loss:pcr"]


# ── the grade: the stock's quote when the signal fired and its Settled close at the exit ──

UTC, NY = timezone.utc, ZoneInfo("America/New_York")
# Entered Mon 2026-11-09 10:00 ET, when the last settled close was Friday's; expires Fri 11-13.
PRIOR_THU, PRIOR_FRI, MON, TUE, WED, THU, FRI = (
    date(2026, 11, d) for d in (5, 6, 9, 10, 11, 12, 13))
ENTERED = datetime(2026, 11, 9, 15, 0, tzinfo=UTC)
SCORED = datetime(2026, 11, 14, 7, 0, tzinfo=UTC)
NOW = datetime(2026, 11, 20, 15, 0, tzinfo=UTC)
QUOTED = ENTERED - timedelta(minutes=5)
NO_QUOTE = "no timestamped options quote was available at decision time"
FROZEN = object()  # the receipt frozen at the decision carries the same price as the lookup


def _receipt(price: float, decided: datetime, *, read_after: timedelta = timedelta(seconds=2), **over) -> dict:
    return {
        "status": "measured", "policy": QUOTE_REFERENCE_POLICY, "ticker": "SPY", "source": "options_capture_batches",
        "basis": "raw_spot", "provider": "cboe", "capture_batch_id": "b1", "capture_source": "options_puller",
        "backfilled": False, "price": price, "market_at": (decided - timedelta(minutes=5)).isoformat(),
        "capture_started_at": (decided - timedelta(minutes=5)).isoformat(),
        "capture_completed_at": (decided - timedelta(minutes=4)).isoformat(),
        "available_at": (decided - timedelta(minutes=3)).isoformat(),
        "registered_at": (decided - timedelta(minutes=3)).isoformat(),
        "read_observed_at": (decided + read_after).isoformat(), "observed_on": decided.date().isoformat(), **over,
    }


def _reference(price: float, decided: datetime = ENTERED, *, receipt: dict | None = None, **over) -> dict:
    return {
        "policy": ENTRY_REFERENCE_POLICY, "underlying_price": price, "decided_at": decided.isoformat(),
        "frozen_at": (decided + timedelta(seconds=3)).isoformat(), "receipt": receipt or _receipt(price, decided),
        **over,
    }


def _close(day: date, value: float, *, source: str = "TIINGO", received: datetime | None = None) -> CloseVintage:
    received = received or datetime.combine(day, time(19, 30), NY).astimezone(UTC)
    return CloseVintage("SPY", day, value, source, received)


def _week(entry: float, *rest: float) -> list[CloseVintage]:
    return [_close(d, v) for d, v in zip((PRIOR_FRI, MON, TUE, WED, THU, FRI), (entry, *rest))]


class _TradeRow:
    """Serves the one recommendation; any other read is a test failure."""

    def __init__(self, row: tuple) -> None:
        self.row = row

    def connect(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_a):
        return False

    def execute(self, stmt, _params=None):
        assert "FROM options_recommendations" in str(stmt), stmt
        return self

    def fetchone(self):
        return self.row


def _lose(monkeypatch, closes, *, splits=(), direction="CALL", signals=CALL_TRADE, ret=-1.0, outcome="EXPIRED",
          entered=ENTERED, closed_at=SCORED, expiry=FRI, quote: float | None = 100.0, reference=FROZEN):
    """``(grades on the record, grades on the event)`` of one losing trade written end to end."""
    def receipt(_conn, ticker, *, as_of):
        assert (ticker, as_of) == ("SPY", entered)
        if quote is None:
            return {"status": "unavailable", "reason": NO_QUOTE}
        return _receipt(quote, as_of, read_after=timedelta(days=11))

    monkeypatch.setattr(pm_mod, "load_quote_reference", receipt)
    if reference is FROZEN:
        reference = None if quote is None or not isinstance(entered, datetime) else _reference(quote, entered)
    monkeypatch.setattr(pm_mod, "_ensure_tables", lambda _e: None)
    monkeypatch.setattr(pm_mod, "_reconstruct_decision_data", lambda *_a, **_k: {})
    monkeypatch.setattr(pm_mod, "_load_underlying_entry_spot", lambda *_a, **_k: (100.0, "fixture"))
    row = (7, "SPY", direction, 105.0, expiry, 1.0, 2.0, 0.5, 0.6, "thesis", "{}", entered, outcome, ret, closed_at,
           "", json.dumps(signals["decision_signals"]), json.dumps(signals["decision_signals_opposing"]), reference)
    sent, records = InMemoryEmit(), InMemoryRecordStore()
    pm = generate_postmortem(
        _TradeRow(row), 7, narrate=False, records=records, emit=sent, clock=lambda: NOW,
        market=InMemorySettledMarket({"SPY": closes}, {"SPY": list(splits)}),
    )
    assert pm is not None and len(records.records) == 1
    (evt,) = sent.events
    return pm.signal_grades, evt.signal_grades


def test_a_falling_stock_makes_the_bullish_signals_wrong_and_the_warning_right(monkeypatch):
    record, sent = _lose(monkeypatch, _week(100, 99, 98, 97, 96, 95))
    assert (sent.wrong, sent.right) == (["pcr", "charm"], ["max_pain"])
    assert (sent.entry_basis, sent.entry_at, sent.entry_price) == ("signal_time_quote", QUOTED, 100.0)
    assert (sent.exit_session, sent.exit_price) == (FRI, 95.0)
    assert (record["wrong"], record["right"], record["ungraded"]) == (["pcr", "charm"], ["max_pain"], [])
    assert (record["reason"], record["entry_note"], record["dead_band_pct"]) == (None, None, 1.0)


def test_an_option_that_expired_worthless_on_a_rising_stock_leaves_its_backers_right(monkeypatch):
    # +3% never reached the 105 strike: the option lost all of it, the bullish signals were right.
    _, sent = _lose(monkeypatch, _week(100, 101, 101, 102, 102, 103))
    assert (sent.wrong, sent.right) == (["max_pain"], ["pcr", "charm"])


def test_a_losing_put_is_graded_the_other_way(monkeypatch):
    signals = {"decision_signals": [{"name": "max_pain", "direction": "PUT"}],
               "decision_signals_opposing": [{"name": "pcr", "direction": "CALL"}]}
    _, sent = _lose(monkeypatch, _week(100, 101, 102, 103, 104, 105), direction="PUT", signals=signals)
    assert (sent.wrong, sent.right) == (["max_pain"], ["pcr"])


FALL = _week(100, 99, 98, 97, 96, 95)
# Friday closed at 100 and the stock gapped overnight, before the signal: the prior close and the price at
# the signal give opposite answers. (quote, the week's closes, wrong and right since the signal)
GAPS = [
    (90.0, _week(100, 91, 92, 93, 93, 94), ["max_pain"], ["pcr", "charm"]),    # fell to 90, then rose to 94
    (110.0, _week(100, 109, 108, 107, 106, 105), ["pcr", "charm"], ["max_pain"]),  # rose to 110, then fell to 105
]


@pytest.mark.parametrize("quote,closes,wrong,right", GAPS, ids=["gap-down-then-up", "gap-up-then-down"])
def test_an_overnight_gap_before_the_signal_is_not_held_against_it(monkeypatch, quote, closes, wrong, right):
    record, sent = _lose(monkeypatch, closes, quote=quote)
    assert (sent.wrong, sent.right, sent.entry_price) == (wrong, right, quote)
    assert (record["wrong"], record["right"]) == (wrong, right)


@pytest.mark.parametrize("quote,closes,wrong,right", GAPS, ids=["gap-down-then-up", "gap-up-then-down"])
def test_without_a_price_at_signal_time_the_grade_is_a_diagnostic_and_lowers_no_trust(
        monkeypatch, quote, closes, wrong, right):
    record, sent = _lose(monkeypatch, closes, quote=None)
    assert sent is None
    # Graded from Friday's close, the sides swap: kept to read, never sent.
    assert (record["wrong"], record["right"]) == (right, wrong)
    assert (record["entry_basis"], record["entry_price"]) == ("prior_settled_close", 100.0)
    assert record["entry_at"] == "2026-11-06T21:00:00+00:00"
    assert NO_QUOTE in record["entry_note"] and "not used for trust" in record["entry_note"]
    assert record["entry_receipt"] is None


def test_the_frozen_receipt_wins_over_a_different_quote_looked_up_later(monkeypatch):
    # Decided at 90, then 94 at expiry: up. A batch that became visible later says 110: down.
    closes, reference = _week(100, 91, 92, 93, 93, 94), _reference(90.0)
    record, sent = _lose(monkeypatch, closes, quote=110.0, reference=reference)
    assert (sent.wrong, sent.right, sent.entry_price) == (["max_pain"], ["pcr", "charm"], 90.0)
    assert record["entry_receipt"]["read_observed_at"] == reference["receipt"]["read_observed_at"]

    record, sent = _lose(monkeypatch, closes, quote=110.0, reference=None)
    assert sent is None
    assert (record["wrong"], record["entry_basis"]) == (["pcr", "charm"], "reconstructed_signal_reference")
    assert "no entry reference was frozen" in record["entry_note"]
    # The clocks say when it was registered and that it was only read now.
    assert record["entry_receipt"] == {
        "provider": "cboe", "capture_batch_id": "b1", "market_at": QUOTED.isoformat(),
        "registered_at": (ENTERED - timedelta(minutes=3)).isoformat(),
        "read_observed_at": (ENTERED + timedelta(days=11)).isoformat(),
    }


OTHER = ENTERED - timedelta(minutes=1)


@pytest.mark.parametrize("reference,why", [
    ("not json", "no entry reference"),
    (_reference(100.0, policy="something_else"), "no entry reference"),
    (_reference(100.0, OTHER), "not of this decision"),
    (_reference(100.0, frozen_at=OTHER.isoformat()), "not of this decision"),
    (_reference(100.0, frozen_at=None), "not of this decision"),
    # The recommendation was decided on another price than the quote says.
    (_reference(98.0, receipt=_receipt(100.0, ENTERED)), "not the price"),
    (_reference(None, receipt=_receipt(100.0, ENTERED)), "not the price"),
    (_reference(100.0, receipt=_receipt(100.0, ENTERED, ticker="QQQ")), "ticker does not match"),
    (_reference(100.0, receipt=_receipt(100.0, ENTERED, backfilled=True)), "unqualified"),
    # Read only after it was frozen: a reconstruction.
    (_reference(100.0, receipt=_receipt(100.0, ENTERED, read_after=timedelta(days=3))), "not observed"),
    # Too old by the time the recommendation was made.
    (_reference(100.0, frozen_at=(ENTERED + timedelta(minutes=16)).isoformat()), "20-minute"),
    (_reference(100.0, receipt=_receipt(
        100.0, ENTERED, available_at=(ENTERED + timedelta(seconds=1)).isoformat())), "registered after"),
    (_reference(100.0, receipt={"status": "unavailable", "policy": QUOTE_REFERENCE_POLICY, "reason": NO_QUOTE}),
     NO_QUOTE),
], ids=["garbage", "policy", "other-decision", "frozen-before", "no-clock", "other-price", "no-price", "other-ticker",
        "backfilled", "read-later", "aged-out", "registered-later", "no-quote"])
def test_an_unsound_frozen_receipt_lowers_no_trust(monkeypatch, reference, why):
    record, sent = _lose(monkeypatch, FALL, reference=reference)
    assert sent is None and why in record["entry_note"]
    assert (record["entry_basis"], record["wrong"]) == ("reconstructed_signal_reference", ["pcr", "charm"])


@pytest.mark.parametrize("basis", ["prior_settled_close", "reconstructed_signal_reference"])
def test_the_event_refuses_a_diagnostic_grade(basis):
    with pytest.raises(ValidationError):
        SignalGrades(entry_basis=basis, entry_at=QUOTED, entry_price=100.0, exit_session=FRI,
                     exit_price=95.0, right=[], wrong=["pcr"])


def _split(day: date, ratio: float = 2.0) -> SplitEvent:
    return SplitEvent("SPY", day, ratio, "TIINGO", datetime(2026, 11, 8, tzinfo=UTC))


@pytest.mark.parametrize("why,closes,kw", [
    ("1% or less", _week(100, 90, 90, 95, 98, 99), {}),
    ("was known at the entry", FALL[1:], {"quote": None}),
    # An older close never stands in for the entry session's.
    ("was known at the entry", [_close(PRIOR_THU, 100), *FALL[1:]], {"quote": None}),
    ("was known at the entry", [_close(PRIOR_FRI, 100, received=ENTERED + timedelta(hours=1)), *FALL[1:]], {"quote": None}),
    ("expiry session", FALL[:-1], {}),
    ("expiry session", [*FALL[:-1], _close(FRI, 95, source="yfinance")], {}),
    ("expiry session", [*FALL[:-1], _close(FRI, 95, received=NOW + timedelta(hours=1))], {}),
    # As-traded closes across a recorded 2:1 split: smooth once rebased, still not graded.
    ("a split", _week(100, 99, 98, 48.5, 48, 47.5), {"splits": [_split(WED)]}),
    ("a split", _week(100, 99, 98, 97, 96, 47.5), {"splits": [_split(FRI)]}),
    # A split GRID never recorded, forward and reverse.
    ("a split", _week(100, 99, 49, 49, 48, 48), {}),
    ("a split", _week(100, 99, 990, 985, 980, 970), {}),
    # The quote is on another basis than its own session's close.
    ("a split", _week(50, 49.5, 49, 48.5, 48, 47.5), {}),
    ("not held", FALL, {"closed_at": datetime(2026, 11, 11, 20, 0, tzinfo=UTC)}),
    ("time of day", FALL, {"entered": MON}),
    ("no session closed", FALL, {"entered": datetime(2026, 11, 13, 21, 30, tzinfo=UTC)}),
], ids=["dead-band", "no-entry", "stale-entry", "entry-came-late", "no-exit", "exit-yahoo-only", "exit-came-late",
        "split", "split-on-exit-day", "unrecorded-split", "unrecorded-reverse-split", "quote-on-another-basis", "closed-early",
        "no-entry-clock", "entered-after-the-close"])
def test_without_two_sound_prices_nothing_is_graded(monkeypatch, why, closes, kw):
    record, sent = _lose(monkeypatch, closes, **kw)
    assert sent is None
    assert (record["right"], record["wrong"]) == ([], [])
    assert record["ungraded"] == ["pcr", "charm", "max_pain"]
    assert why in record["reason"]


def test_a_split_outside_the_trade_does_not_stop_the_grade(monkeypatch):
    # In force when the stock was quoted, or after the exit: both prices are on one share basis.
    splits = [_split(PRIOR_FRI), _split(MON), _split(date(2026, 11, 16))]
    _, sent = _lose(monkeypatch, FALL, splits=splits)
    assert (sent.entry_price, sent.exit_price, sent.wrong) == (100.0, 95.0, ["pcr", "charm"])


def test_a_holiday_expiry_is_graded_on_the_session_before_it(monkeypatch):
    # Sat 11-14 has no session: Friday's close.
    _, sent = _lose(monkeypatch, FALL, expiry=date(2026, 11, 14), closed_at=datetime(2026, 11, 16, 7, tzinfo=UTC))
    assert sent.exit_session == FRI


@pytest.mark.parametrize("signals,ret", [
    ({"decision_signals": [{"name": "iv", "direction": "neutral"}], "decision_signals_opposing": []}, -1.0),
    (CALL_TRADE, 0.0),
], ids=["no-direction", "no-loss"])
def test_a_trade_with_nothing_to_grade_records_no_grade(monkeypatch, signals, ret):
    assert _lose(monkeypatch, FALL, signals=signals, ret=ret) == (None, None)


def test_a_failed_price_read_is_not_recorded_as_ungraded(monkeypatch):
    class Broken(InMemorySettledMarket):
        def split_events(self, ticker, *, known_at):
            raise RuntimeError("split book unreadable")

    pm = PostMortem(
        trade_id=7, ticker="SPY", direction="CALL", outcome="LOSS", actual_return=-0.5, data_at_decision=CALL_TRADE,
        thesis_at_decision="", sanity_results_at_decision={}, what_actually_happened="", price_path=[],
        failure_category="", root_cause="", which_signals_were_wrong=[], which_signals_were_right=[],
        what_we_missed="", recommended_fix="", confidence_in_analysis=0.5, generated_at="",
    )
    def grade(market):
        return pm_mod._grade_losing_trade(None, pm, decision_at=ENTERED, expiry=FRI, closed_at=SCORED, now=NOW,
                                          market=market)

    monkeypatch.setattr(pm_mod, "_load_signal_quote", lambda *_a: ("signal_time_quote", _receipt(100.0, ENTERED), None))
    assert grade(InMemorySettledMarket({"SPY": FALL}))["wrong"] == ["pcr", "charm"]
    with pytest.raises(RuntimeError, match="split book"):
        grade(Broken({"SPY": FALL}))

    def unreadable(*_a):
        raise RuntimeError("capture registry unreadable")

    monkeypatch.setattr(pm_mod, "_load_signal_quote", unreadable)
    with pytest.raises(RuntimeError, match="capture registry"):
        grade(InMemorySettledMarket({"SPY": FALL}))
