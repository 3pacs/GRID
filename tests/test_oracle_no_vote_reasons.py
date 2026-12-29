"""How each model left a ticker: the forward pass says why no model voted.

On 2026-11-27 and 11-30 every SPY/QQQ forward pass ended ``no_result`` and the
log said only "no candidate". Production reads then found 191 models with no
signals at all (no registry rows, no feature families) and 114 whose registry
rows carried no direction. These pin that the engine counts every exit of its
model loop per ticker, that ``generate_predictions`` adds what the guard and
model admission dropped, and that the counts reach the pass account and the
host-only report. Reporting only: nothing here changes what a model reads or
decides (the existing signal-path tests still pin that).

Offline: a bare engine with stubbed inputs, no database.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from oracle import engine as oe
from oracle import forward_health as fh

NOW = datetime(2026, 11, 30, 16, 0, tzinfo=timezone.utc)


def _signals(direction: str, n: int) -> list[oe.Signal]:
    z = {"bullish": 1.0, "bearish": -1.0}.get(direction, 0.0)
    return [oe.Signal(f"s{i}", "equity", z, z, direction, 1.0, 0) for i in range(n)]


@pytest.fixture
def quiet(monkeypatch):
    """Calibration and weight overrides out of the way, as in the signal-path tests."""
    monkeypatch.setitem(sys.modules, "intelligence.confidence_calibration",
                        SimpleNamespace(publish_confidence=lambda v, *a: (v, {})))
    import intelligence.signal_weight_overrides as swo
    monkeypatch.setattr(swo, "SIGNAL_OVERRIDES_ENABLED", False)


def _oracle(models, *, registry=None, families=None, daily_vol=0.01) -> oe.OracleEngine:
    """``registry``: model name -> registry signals; ``families``: families tuple -> legacy signals."""
    oracle = oe.OracleEngine.__new__(oe.OracleEngine)
    oracle.engine = MagicMock()
    oracle.models = models
    oracle._get_flow_context = lambda ticker: {}
    oracle._get_entry_price_reference = lambda ticker: {"status": "measured", "price": 100.0}
    oracle._get_journal_feedback = lambda ticker: {}
    oracle._get_convergence_for_ticker = lambda ticker: []
    oracle._read_options_signal = lambda ticker: oe.OptionsSignalRead(None, False)
    oracle._cross_lens_anti_signals = lambda ticker, direction: []
    oracle._regulatory_anti_signals = lambda ticker, direction="CALL": []
    oracle._get_realized_daily_vol = lambda ticker, as_of, window=20: daily_vol
    oracle._gather_signals_from_registry = lambda ticker, model: list((registry or {}).get(model.name, []))
    oracle._gather_signals = lambda ticker, fams, options_read=None: list(
        (families or {}).get(tuple(sorted(fams)), []))
    return oracle


def _model(name: str, families: list[str]) -> oe.OracleModel:
    return oe.OracleModel(name, "1.0", "fixture", families)


def test_each_model_exit_is_counted_with_where_its_signals_came_from(monkeypatch, quiet) -> None:
    monkeypatch.setattr(oe, "_USE_SIGNAL_REGISTRY", True)
    models = [
        _model("no_families", []),            # registry empty, no families: nothing to read
        _model("neutral_registry", []),       # three registry rows, none directional
        _model("thin_families", ["equity"]),  # registry empty, families give two signals
        _model("thin_registry", []),          # registry gives two directional rows
        _model("voter", []),                  # registry gives three bullish rows
    ]
    oracle = _oracle(models, registry={
        "neutral_registry": _signals("neutral", 3),
        "thin_registry": _signals("bullish", 2),
        "voter": _signals("bullish", 3),
    }, families={("equity",): _signals("bearish", 2)})
    exits: dict[str, int] = {}
    preds = oracle._oracle_one_ticker(1, "SPY", 1, NOW, {}, horizon_days=1, exit_counts=exits)
    # The no-direction model applies (three rows) and writes its stated
    # abstention (GRID#1510); the exit count still says why it did not vote.
    assert [(p.model_name, p.direction) for p in preds] == [("neutral_registry", "NONE"), ("voter", "CALL")]
    assert exits == {
        "too_few_signals/no_families": 1,
        "no_direction/registry": 1,
        "too_few_signals/families": 1,
        "too_few_signals/registry": 1,
        "candidate": 1,
    }
    assert sum(exits.values()) == len(models)


def test_vetoes_no_vol_and_failures_are_counted(monkeypatch, quiet) -> None:
    monkeypatch.setattr(oe, "_USE_SIGNAL_REGISTRY", True)
    split = _signals("bullish", 4) + _signals("bearish", 3)       # opposing fraction 3/7 > 0.40
    vetoed = _oracle([_model("split", [])], registry={"split": split})
    exits: dict[str, int] = {}
    assert vetoed._oracle_one_ticker(1, "SPY", 1, NOW, {}, horizon_days=1, exit_counts=exits) == []
    assert exits == {"veto_opposing": 1}

    no_vol = _oracle([_model("voter", [])], registry={"voter": _signals("bullish", 3)}, daily_vol=None)
    exits = {}
    assert no_vol._oracle_one_ticker(1, "SPY", 1, NOW, {}, horizon_days=1, exit_counts=exits) == []
    assert exits == {"no_vol": 1}

    broken = _oracle([_model("voter", [])])

    def explode(ticker, model):
        raise RuntimeError("registry read failed")

    broken._gather_signals_from_registry = explode
    exits = {}
    assert broken._oracle_one_ticker(1, "SPY", 1, NOW, {}, horizon_days=1, exit_counts=exits) == []
    assert exits == {"model_error": 1}


def test_counting_changes_no_prediction(monkeypatch, quiet) -> None:
    """The same inputs give the same predictions with and without a counter."""
    monkeypatch.setattr(oe, "_USE_SIGNAL_REGISTRY", True)
    registry = {"a": _signals("bullish", 3), "b": _signals("bearish", 4), "c": _signals("neutral", 3)}
    models = [_model(name, []) for name in registry]
    plain = _oracle(models, registry=registry)._oracle_one_ticker(1, "QQQ", 1, NOW, {}, horizon_days=1)
    counted = _oracle(models, registry=registry)._oracle_one_ticker(
        1, "QQQ", 1, NOW, {}, horizon_days=1, exit_counts={})
    key = lambda p: (p.model_name, p.direction, p.confidence, p.target_price)  # noqa: E731
    assert [key(p) for p in plain] == [key(p) for p in counted]
    # "c" is balanced (three neutral rows): its abstention row, not a vote (GRID#1510).
    assert [(p.model_name, p.direction) for p in plain] == [("a", "CALL"), ("b", "PUT"), ("c", "NONE")]


def test_a_ticker_without_a_spot_counts_no_model_exits(monkeypatch, quiet) -> None:
    """Its placeholders are abstentions, reported with their own reason; no model ran."""
    monkeypatch.setattr(oe, "_USE_SIGNAL_REGISTRY", True)
    oracle = _oracle([_model("voter", [])], registry={"voter": _signals("bullish", 3)})
    oracle._get_entry_price_reference = lambda ticker: {"status": "unavailable", "reason": "stale"}
    exits: dict[str, int] = {}
    preds = oracle._oracle_one_ticker(1, "SPY", 1, NOW, {}, horizon_days=1, exit_counts=exits)
    assert [p.direction for p in preds] == ["NONE"]
    assert exits == {}


def test_generation_gathers_exits_guard_drops_and_unadmitted_per_ticker(monkeypatch) -> None:
    from oracle import calibration, hallucination_guard

    oracle = oe.OracleEngine.__new__(oe.OracleEngine)
    oracle.engine = object()
    oracle._load_models = lambda: [SimpleNamespace(name="fixture", hits=0, misses=0, partials=0)]
    monkeypatch.setenv("GRID_ORACLE_PARALLELISM", "2")
    monkeypatch.setenv("GRID_ORACLE_BATCH_SIZE", "2")
    monkeypatch.setattr(calibration, "compute_calibration", lambda engine: None)

    def one_ticker(idx, ticker, total, now, cache, *, exit_counts=None, **kw):
        if ticker == "SPY":
            exit_counts.update({"too_few_signals/no_families": 191, "no_direction/registry": 114})
            return []
        exit_counts.update({"candidate": 3, "no_direction/registry": 302})
        return [SimpleNamespace(ticker="QQQ", confidence=0.6, model_name=f"m{i}") for i in range(3)]

    oracle._oracle_one_ticker = one_ticker
    # The guard drops one QQQ candidate; admission refuses another.
    monkeypatch.setattr(hallucination_guard, "verify_predictions",
                        lambda preds, **kw: (preds[1:], []))
    monkeypatch.setattr(oe, "replace", lambda p, **kw: p)

    def store(preds):
        oracle._last_store_detail = {"tickers": {"QQQ": {"qualified": 1}}, "abstention_reasons": {}}
        oracle._last_store_not_admitted = {"QQQ": 1}
        oracle._last_store_counts = {}
        return []

    oracle._store_predictions = store
    oracle.generate_predictions(["SPY", "QQQ"], horizon_days=1)
    assert oracle._last_forward_detail["no_vote_reasons"] == {
        "SPY": {"too_few_signals/no_families": 191, "no_direction/registry": 114},
        "QQQ": {"candidate": 3, "no_direction/registry": 302, "guard_rejected": 1, "not_admitted": 1},
    }


# ── The pass account ──────────────────────────────────────────────────


def _detail(**tickers):
    return {"tickers": tickers, "abstention_reasons": {},
            "no_vote_reasons": {"SPY": {"no_direction/registry": 114, "too_few_signals/no_families": 191},
                                "QQQ": {"candidate": 111}}}


def test_the_pass_outcome_names_why_each_ticker_without_a_forecast_got_none() -> None:
    outcome = fh.pass_outcome(["SPY", "QQQ"], _detail(QQQ={"qualified": 111}))
    assert outcome["ticker_outcomes"] == {"SPY": fh.TICKER_NO_VOTE, "QQQ": fh.TICKER_FORECAST}
    # Most frequent first; a ticker that holds a forecast is not explained.
    assert outcome["no_vote_reasons"] == {
        "SPY": {"too_few_signals/no_families": 191, "no_direction/registry": 114}}
    assert list(outcome["no_vote_reasons"]["SPY"]) == ["too_few_signals/no_families", "no_direction/registry"]
    # An engine that predates the counts explains nothing.
    assert fh.pass_outcome(["SPY"], {"tickers": {}, "abstention_reasons": {}})["no_vote_reasons"] == {}
    assert fh.pass_outcome(["SPY"], None)["no_vote_reasons"] == {}


def test_the_note_carries_the_reasons_and_keeps_them_out_of_the_ticker_outcomes() -> None:
    attempt = datetime(2026, 11, 30, 14, 31, tzinfo=timezone.utc)
    reasons = {"SPY": {"no_direction/registry": 114, "too_few_signals/no_families": 191}}
    note = fh.outcome_note("no_result", attempt, {"SPY": "no_vote", "QQQ": "no_vote"}, reasons)
    assert note == ("oracle_forward_v2:SPY_QQQ:1d:outcome:no_result|attempt=2026-11-30T14:31:00+00:00"
                    "|QQQ=no_vote|SPY=no_vote|why.SPY=too_few_signals/no_families:191,no_direction/registry:114")
    parsed = fh.parse_outcome_note(note)
    assert parsed["tickers"] == {"QQQ": "no_vote", "SPY": "no_vote"}     # what retry_plan reads
    assert parsed["no_vote_reasons"] == {
        "SPY": {"too_few_signals/no_families": 191, "no_direction/registry": 114}}
    # Without reasons the note and its parse are what they were.
    plain = fh.outcome_note("no_result", attempt, {"SPY": "no_vote"})
    assert plain == fh.outcome_note("no_result", attempt, {"SPY": "no_vote"}, {})
    assert "no_vote_reasons" not in fh.parse_outcome_note(plain)


def test_the_host_report_lists_how_the_models_left_each_ticker() -> None:
    health = {"message": "No usable Oracle forecast.", "status": fh.STATUS_NO_ROWS, "attempts": 6,
              "last_attempt_at": "2026-11-30T20:31:00+00:00",
              "tickers": {"SPY": {"qualified": 0, "abstained": 0}, "QQQ": {"qualified": 0, "abstained": 0}},
              "no_vote_reasons": {"SPY": {"too_few_signals/no_families": 191, "no_direction/registry": 114}}}
    report = fh.local_report(health)
    assert ("SPY, newest pass, how the models left it: 191 too_few_signals/no_families,"
            " 114 no_direction/registry") in report


def test_the_outbound_alert_still_carries_none_of_it() -> None:
    from oracle import forward_alert

    assert forward_alert.OUTBOUND_ALERT_FIELDS == ("session_date",)
