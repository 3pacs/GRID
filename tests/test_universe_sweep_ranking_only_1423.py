"""GRID #1423: the universe sweep is ranking only.

The weekly 90-day sweep ran every ticker through ``should_i_trade`` with no
``current_price``. Every ticker of all 11 stored sweeps (2026-09-10 to
2026-11-22, and the two after) logged a ``trade_ticket`` stage error, and no
sweep could ever ticket. The fix is option (b) of the issue: the ranker never
attempts the ticket stage, records no stage error for it, and says so in its
output. These tests pin:

* the gateway's ``attempt_ticket=False``: the ticket stage is not entered,
  nothing lands in ``stage_errors``, ``ticket_not_attempted`` says why, and
  the verdict is identical to the attempted call;
* the default (``attempt_ticket=True``) is unchanged, including its stage
  error for a missing price;
* the ranker calls the gateway with ``attempt_ticket=False`` on both the
  sequential and the parallel path, so ``verdict_counts`` has no
  ``trade_ticket`` stage error;
* the report, the persisted ``verdict_counts`` and the narrative say the
  sweep is ranking only, and the verdict histogram is still persisted.
"""
from __future__ import annotations

import importlib
import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

import intelligence.decision_gateway as dg
from intelligence import universe_ranker as ur


# ── gateway: attempt_ticket ───────────────────────────────────────────────


def _stub_stack(monkeypatch: pytest.MonkeyPatch, *, verdict: str = "high") -> list[dict[str, Any]]:
    """Stub every gateway stage; record each ticket-stage entry."""
    prediction = SimpleNamespace(ticker="NVDA", direction="bullish", confidence=0.7, horizon=90)
    provenance = SimpleNamespace(verdict=verdict)
    stress = SimpleNamespace(robustness_label="robust", robustness_score=0.9)
    ticket_calls: list[dict[str, Any]] = []

    monkeypatch.setattr(dg, "_run_prediction", lambda engine, t, h: (prediction, None))
    monkeypatch.setattr(dg, "_run_red_team", lambda p, llm_client=None: (None, 0.1, None))
    monkeypatch.setattr(dg, "_run_provenance", lambda engine, p, r: (provenance, None))
    monkeypatch.setattr(dg, "_run_pattern_library", lambda engine, t, **kw: (None, None, None))
    monkeypatch.setattr(dg, "_run_stress_test", lambda p: (stress, "robust", 0.9, None))

    def fake_ticket(provenance_report: Any, **kwargs: Any) -> tuple[Any, str | None]:
        ticket_calls.append(kwargs)
        if kwargs.get("current_price") is None:
            return None, "current_price missing or non-positive"
        return SimpleNamespace(to_dict=lambda: {"ticket": True}), None

    monkeypatch.setattr(dg, "_run_trade_ticket", fake_ticket)
    return ticket_calls


def test_ranking_only_call_never_enters_the_ticket_stage(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _stub_stack(monkeypatch)
    response = dg.should_i_trade(
        MagicMock(), "nvda", account_size_usd=1000.0, horizon_days=90, attempt_ticket=False,
    )
    assert calls == []
    assert response.trade_ticket is None
    assert "trade_ticket" not in response.stage_errors
    assert response.stage_errors == {}
    assert response.ticket_not_attempted == dg.TICKET_NOT_ATTEMPTED_RANKING_ONLY
    assert response.ticket_not_attempted.startswith("ranking_only:")
    payload = response.to_dict()
    assert payload["ticket_not_attempted"] == dg.TICKET_NOT_ATTEMPTED_RANKING_ONLY
    json.dumps({k: v for k, v in payload.items() if k == "ticket_not_attempted"})


@pytest.mark.parametrize("verdict", ["no_trade", "low", "medium", "high"])
def test_skipping_the_ticket_stage_does_not_change_the_verdict(
    monkeypatch: pytest.MonkeyPatch, verdict: str,
) -> None:
    _stub_stack(monkeypatch, verdict=verdict)
    ranked = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0, attempt_ticket=False)
    _stub_stack(monkeypatch, verdict=verdict)
    full = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0)
    assert ranked.unified_verdict == full.unified_verdict
    assert ranked.verdict_reasons == full.verdict_reasons


def test_default_call_still_runs_the_ticket_stage_and_reports_a_missing_price(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _stub_stack(monkeypatch)
    response = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1000.0)
    assert len(calls) == 1 and calls[0]["current_price"] is None
    assert response.stage_errors["trade_ticket"] == "current_price missing or non-positive"
    assert response.ticket_not_attempted is None


def test_default_call_with_a_price_still_tickets(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _stub_stack(monkeypatch)
    response = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1000.0, current_price=100.0)
    assert len(calls) == 1 and calls[0]["current_price"] == 100.0
    assert response.trade_ticket is not None
    assert "trade_ticket" not in response.stage_errors
    assert response.ticket_not_attempted is None


# ── ranker: never attempts the ticket stage ──────────────────────────────


def _record_gateway(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Replace ``should_i_trade`` with the real ticket-stage behaviour: a
    call that attempts the ticket with no price gets the stage error."""
    seen: list[dict[str, Any]] = []

    def fake_should_i_trade(engine: Any, ticker: str, **kwargs: Any) -> Any:
        seen.append(dict(kwargs, ticker=ticker))
        errors = {}
        if kwargs.get("attempt_ticket", True) and kwargs.get("current_price") is None:
            errors["trade_ticket"] = "current_price missing or non-positive"
        return SimpleNamespace(
            unified_verdict="low", provenance_report=None, stress_report=None,
            trade_ticket=None, stage_errors=errors,
        )

    # Patch the module the ranker's late import will load *now*: a test file
    # that swaps ``intelligence.decision_gateway`` in sys.modules and pops it
    # (test_pair_conviction.py did until #1832) leaves the object imported at
    # the top of this file a stale copy by the time this runs.
    current = importlib.import_module("intelligence.decision_gateway")
    monkeypatch.setattr(current, "should_i_trade", fake_should_i_trade)
    monkeypatch.setattr(ur, "_get_ticker_sector", lambda t: "tech")
    return seen


@pytest.mark.parametrize("parallel", [False, True])
def test_sweep_passes_attempt_ticket_false_and_logs_no_ticket_stage_error(
    monkeypatch: pytest.MonkeyPatch, parallel: bool,
) -> None:
    seen = _record_gateway(monkeypatch)
    report = ur.rank_universe(MagicMock(), ["AAA", "BBB", "CCC"], horizon_days=90, parallel=parallel)
    assert len(seen) == 3
    assert all(call["attempt_ticket"] is False for call in seen)
    assert all(call["horizon_days"] == 90 for call in seen)
    assert "trade_ticket" not in report.verdict_counts["stage_errors"]
    assert report.verdict_counts["stage_errors"] == {}
    assert all(r.stage_errors == () and r.has_ticket is False for r in report.all_rankings)


def test_sweep_output_says_ranking_only_and_keeps_the_histogram(monkeypatch: pytest.MonkeyPatch) -> None:
    _record_gateway(monkeypatch)
    report = ur.rank_universe(MagicMock(), ["AAA", "BBB"], horizon_days=90)
    assert report.ticket_stage == ur.TICKET_STAGE_RANKING_ONLY == "not_attempted_ranking_only"
    assert report.to_dict()["ticket_stage"] == ur.TICKET_STAGE_RANKING_ONLY
    assert report.verdict_counts["ticket_stage"] == ur.TICKET_STAGE_RANKING_ONLY
    assert report.verdict_counts["low"] == 2 and report.verdict_counts["rankable"] == 0
    assert "Ranking only: the sweep issues no tickets" in report.narrative
    assert "verdicts: low=2" in report.narrative


def test_ranked_narrative_also_says_ranking_only() -> None:
    row = ur.TickerRanking(
        ticker="NVDA", sector="tech", verdict="high", aggregate_conviction=1.0,
        robustness_score=1.0, robustness_label="robust", composite_score=1.2, has_ticket=False,
    )
    report = ur.UniverseRankingReport(
        universe_name="custom", tickers_attempted=1, tickers_succeeded=1, top_k=[row],
        all_rankings=[row], sector_distributions=[], concentration_alerts=[],
        regime_signature="trending", narrative="",
    )
    text = ur.build_narrative(report)
    assert "top: NVDA(high:1.20)." in text
    assert text.endswith("Ranking only: the sweep issues no tickets (no point-in-time price).")


def test_persisted_row_carries_the_histogram_and_the_ranking_only_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _record_gateway(monkeypatch)
    report = ur.rank_universe(MagicMock(), ["AAA"], horizon_days=90)

    conn = MagicMock()
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    conn.execute.return_value.first.return_value = (13,)
    engine = MagicMock()
    engine.begin.return_value = conn
    assert ur.persist_ranking(engine, report) == 13

    insert = [c for c in conn.execute.call_args_list if "INSERT INTO universe_ranking_history" in str(c.args[0])][0]
    stored = json.loads(insert.args[1]["verdict_counts"])
    assert stored["low"] == 1 and stored["stage_errors"] == {}
    assert stored["ticket_stage"] == "not_attempted_ranking_only"
    assert "Ranking only" in insert.args[1]["narrative"]
