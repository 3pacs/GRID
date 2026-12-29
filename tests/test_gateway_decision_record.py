"""GRID #1422: every decision-gateway call leaves an insert-only record that replays.

The gateway built its input (``EnsemblePrediction``) fresh on every call and
stored nothing, so no decision could be audited. These tests pin:

* the record of a decision made by the real gateway stack (the #1352 release
  witness's offline composition: real ``EnsemblePredictor``, provenance
  builder, stress test, ticket stage) holds the prediction (confidence,
  direction, timezone-aware ``as_of``, head votes with weights, Shapley
  share), the price and its source, the red-team risk, pattern confidence,
  stress values, the scorecards consulted with their stamps, the adjuster
  layers, the verdict inputs, the verdicts, the ticket and the reason codes;
* the replay reproduces the stored provenance and unified verdicts from the
  record alone, after a JSON round trip, both with and without a ticket, and
  is labelled a replay, never live;
* the replay reports a rule or record difference instead of hiding it, and
  never edits the record;
* required-stage failures and non-finite stage values replay exactly;
* a failed write never changes or breaks a decision;
* the writer has no UPDATE or DELETE path, and every production caller is
  labelled.

The PostgreSQL proof of the table (migration, triggers, constraints, read
back) is ``tests/test_gateway_decision_records_pg.py``.
"""
from __future__ import annotations

import ast
import copy
import json
import math
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from intelligence import decision_gateway as dg
from intelligence import gateway_decision_record as gdr
from tests import test_1352_option_b_release_witness as witness

_REPO = Path(__file__).resolve().parents[1]

# The witness's offline guard (no network) applies to these runs too.
_no_network = witness._no_network


@pytest.fixture()
def captured(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Capture each record the gateway writes; the write returns id 7."""
    records: list[dict[str, Any]] = []

    def _persist(engine: Any, record: dict[str, Any]) -> tuple[int, None]:
        records.append(record)
        return 7, None

    monkeypatch.setattr(gdr, "persist_decision_record", _persist)
    return records


def _round_trip(record: dict[str, Any]) -> dict[str, Any]:
    """What a reader gets back from the JSONB column."""
    return json.loads(gdr.canonical_json(record))


# ── a real gateway decision, recorded ────────────────────────────────────


def test_record_of_a_real_decision_holds_every_gateway_input(captured: list[dict[str, Any]]) -> None:
    resp = witness._gateway()
    assert resp.decision_record_id == 7 and resp.decision_record_error is None
    (record,) = captured
    assert record["schema"] == gdr.RECORD_SCHEMA
    assert record["ticker"] == "NVDA" and record["horizon_days"] == resp.horizon_days
    assert record["generated_at"] == resp.generated_at
    assert record["caller"] == gdr.CALLER_UNSPECIFIED

    pred = record["prediction"]
    assert pred["confidence"] == resp.prediction.confidence
    assert pred["direction"] == resp.prediction.direction
    assert pred["shapley_top_contributor"] == resp.prediction.shapley_top_contributor
    assert pred["shapley_top_share"] == resp.prediction.shapley_top_share
    assert pred["as_of"] == resp.prediction.as_of.isoformat()
    assert len(pred["model_votes"]) == len(resp.prediction.model_votes) > 0
    for stored, live in zip(pred["model_votes"], resp.prediction.model_votes):
        assert stored["weight" if "weight" in live else "vote_weight"] == live.get("weight", live.get("vote_weight"))

    clock = record["decision_clock"]
    assert clock["status"] == "aware" and clock["refusal"] is None
    assert clock["as_of_utc"] == resp.provenance_report.decision_clock

    # The price arrived with the call: on entry, before any stage ran, not
    # when the response was assembled.
    assert record["price"] == {
        "value": witness._PRICE,
        "source": gdr.PRICE_SOURCE_CALLER_UNNAMED,
        "received_with_call_at": record["called_at"],
    }
    assert record["called_at"] <= record["generated_at"]
    assert record["red_team"]["risk"] == 0.2
    assert record["pattern"]["confidence"] == 0.0
    assert record["stress"]["label"] == resp.stress_report.robustness_label
    assert record["stress"]["score"] == resp.stress_report.robustness_score

    inputs = record["provenance"]["verdict_inputs"]
    report = resp.provenance_report
    assert inputs["aggregate_conviction"] == report.aggregate_conviction
    assert inputs["confidence"] == report.confidence
    assert inputs["evidence_coverage"] == report.evidence_coverage
    assert (inputs["layers_present"], inputs["layers_total"]) == (report.layers_present, report.layers_total)
    assert inputs["eligible_directional_evidence"] == 0  # no receipt: the evidence floor
    assert record["provenance"]["verdict"] == report.verdict
    assert record["provenance"]["report"]["decision_clock"] == report.decision_clock

    cards = record["scorecards_consulted"]
    assert [c["signal_source"] for c in cards] == [e.signal_source for e in report.signal_evidence]
    stamped = [c for c in cards if c["scorecard"] is not None]
    assert stamped and all(c["scorecard"]["last_updated"] for c in stamped)

    adjusters = record["adjusters"]
    # Every adjuster layer on the report (its multiplier, penalty and lift
    # fields), derived from the report class, not from the writer's own list.
    import dataclasses

    from intelligence.signal_provenance import TradeProvenanceReport

    layer_fields = {
        f.name for f in dataclasses.fields(TradeProvenanceReport)
        if f.name.endswith(("_multiplier", "_penalty", "_lift"))
    }
    assert len(layer_fields) >= 12
    assert set(adjusters["values"]) == layer_fields
    for name in layer_fields:
        assert adjusters["values"][name] == _round_trip({"v": getattr(report, name, None)})["v"], name
    assert adjusters["layer_coverage"] == {k: v for k, v in report.layer_coverage.items()}
    assert adjusters["advisory_layers"] == report.advisory_layers

    out = record["outcome"]
    assert out["unified_verdict"] == resp.unified_verdict
    assert out["verdict_reasons"] == resp.verdict_reasons
    assert out["stage_errors"] == resp.stage_errors
    assert out["ticket_issued"] is False and out["ticket"] is None
    # No receipt: the evidence floor makes the verdict LOW, below the ticket threshold.
    assert inputs["verdict"] == "low" and inputs["verdict_reason"].startswith(witness._FLOOR)
    assert out["stage_errors"]["trade_ticket"] == "verdict=low below ticket threshold"
    json.dumps(record, allow_nan=False)


@pytest.mark.parametrize("receipts", [False, True])
def test_replay_reproduces_both_verdicts_from_the_stored_record(
    captured: list[dict[str, Any]], receipts: bool,
) -> None:
    resp = witness._gateway(receipts=receipts)
    (record,) = captured
    stored = _round_trip(record)
    assert stored == record
    replay = gdr.replay_record(stored)
    assert replay.mode == gdr.REPLAY_MODE == "replay_from_stored_record"
    assert replay.live is False
    assert replay.provenance_matches is True
    assert replay.replayed_provenance_verdict == resp.provenance_report.verdict
    assert replay.unified_matches is True
    assert replay.replayed_unified_verdict == resp.unified_verdict
    assert replay.reasons_match is True and replay.replayed_reasons == resp.verdict_reasons
    assert replay.ticket_issued is (resp.trade_ticket is not None)
    assert replay.ticket_note == gdr.TICKET_REPLAY_NOTE
    assert replay.record_sha256 == gdr.record_sha256(record)
    assert replay.record_sha256_source == "recomputed"
    assert replay.required_stages_match is True
    assert replay.replayed_required_stages == record["outcome"]["required_errors"]
    assert replay.chained_unified_verdict == resp.unified_verdict
    assert replay.chained_unified_matches is True
    json.dumps(replay.to_dict())


def test_a_real_records_only_opaque_value_is_the_witness_pattern_stub(
    captured: list[dict[str, Any]],
) -> None:
    """Every real stage report is stored field by field. The witness's pattern
    report is a stub object (not a dataclass), the one opaque value."""
    witness._gateway(receipts=True)
    (record,) = captured
    opaque: list[str] = []

    def walk(node: Any, path: str) -> None:
        if isinstance(node, dict):
            if "unserializable" in node:
                opaque.append(path)
            for k, v in node.items():
                walk(v, f"{path}.{k}" if path else k)
        elif isinstance(node, list):
            for i, v in enumerate(node):
                walk(v, f"{path}[{i}]")

    walk(record, "")
    assert opaque == ["pattern.report"]


def test_contract_run_records_its_ticket_and_eligible_evidence(captured: list[dict[str, Any]]) -> None:
    resp = witness._gateway(receipts=True)
    (record,) = captured
    assert resp.trade_ticket is not None
    assert record["outcome"]["ticket_issued"] is True
    assert record["outcome"]["ticket"] == json.loads(json.dumps(resp.trade_ticket.to_dict()))
    assert record["provenance"]["verdict_inputs"]["eligible_directional_evidence"] >= 1
    receipts = [e["receipt"] for e in record["provenance"]["report"]["signal_evidence"] if e["receipt"]]
    assert receipts, "the receipts the eligibility count came from are kept for audit"


def test_replay_reports_a_changed_rule_and_never_edits_the_record(captured: list[dict[str, Any]]) -> None:
    witness._gateway()
    (record,) = captured
    stored = _round_trip(record)
    # A changed stress score changes the unified reasons: reported, not hidden.
    changed = copy.deepcopy(stored)
    changed["stress"].update(label="fragile", score=0.1)
    assert gdr.replay_record(changed).reasons_match is False
    before = copy.deepcopy(stored)
    # Today's record says conviction 0.1: the rule gives no_trade, not what was stored.
    stored["provenance"]["verdict_inputs"]["aggregate_conviction"] = 0.1
    replay = gdr.replay_record(stored)
    assert replay.replayed_provenance_verdict == "no_trade"
    assert replay.provenance_matches is False
    # the unified replay is built on the stored provenance verdict, so it still
    # matches; the chained replay (from the replayed provenance) shows the change
    assert replay.unified_matches is True
    assert replay.chained_unified_verdict == "no_trade"
    assert replay.chained_unified_matches is False
    stored["provenance"]["verdict_inputs"]["aggregate_conviction"] = before["provenance"]["verdict_inputs"]["aggregate_conviction"]
    assert stored == before


def test_replay_applies_the_high_band_coverage_gate(captured: list[dict[str, Any]]) -> None:
    """In the 0.55-0.85 confidence band a stored record is HIGH only with layer
    and evidence coverage; the replay must apply the gate from the stored
    layer counts, not assume full coverage."""
    witness._gateway(receipts=True)
    (record,) = captured
    stored = _round_trip(record)
    inputs = stored["provenance"]["verdict_inputs"]
    inputs.update(aggregate_conviction=0.8, confidence=0.7, evidence_coverage=0.6,
                  eligible_directional_evidence=1, layers_present=5, layers_total=5)
    stored["provenance"]["verdict"] = "high"
    assert gdr.replay_record(stored).replayed_provenance_verdict == "high"
    inputs.update(layers_present=0, layers_total=0)  # no layers: coverage 0, never HIGH
    assert gdr.replay_record(stored).replayed_provenance_verdict == "low"
    inputs.update(layers_present=1, layers_total=5)  # 1 of 5 layers: below the 0.6 coverage floor
    replay = gdr.replay_record(stored)
    assert replay.replayed_provenance_verdict == "low"
    assert replay.provenance_matches is False
    inputs.update(layers_present=5, evidence_coverage=0.2)  # below the 0.5 evidence floor
    assert gdr.replay_record(stored).replayed_provenance_verdict == "low"


def test_replay_rederives_the_required_stages_from_stage_errors(captured: list[dict[str, Any]]) -> None:
    """The replay derives the required stages from the stored ``stage_errors``
    with the current rule (advisory red team and the post-verdict ticket
    stage excluded), and says when that differs from the stored set."""
    witness._gateway()
    (record,) = captured
    stored = _round_trip(record)
    assert "trade_ticket" in stored["outcome"]["stage_errors"]
    stored["outcome"]["stage_errors"]["red_team"] = "llm offline"
    replay = gdr.replay_record(stored)
    assert replay.required_stages_match is True and replay.replayed_required_stages == []
    stored["outcome"]["stage_errors"]["pattern_library"] = "pattern lookup failed"
    replay = gdr.replay_record(stored)
    assert replay.replayed_required_stages == ["pattern_library"]
    assert replay.stored_required_stages == []
    assert replay.required_stages_match is False
    assert replay.replayed_unified_verdict == "no_trade" and replay.unified_matches is False
    assert replay.chained_unified_verdict == "no_trade" and replay.chained_unified_matches is False
    assert replay.reasons_match is False


def test_replay_uses_the_stored_hash_when_given() -> None:
    record = {"provenance": {}, "outcome": {"unified_verdict": "no_trade"}}
    replay = gdr.replay_record(record, stored_sha256="f" * 64)
    assert replay.record_sha256 == "f" * 64 and replay.record_sha256_source == "stored_column"


# ── failures and odd values replay exactly ───────────────────────────────


def _stub_gateway(monkeypatch: pytest.MonkeyPatch, *, prediction_error: bool = False,
                  stress_score: float = 0.9) -> None:
    prediction = None if prediction_error else SimpleNamespace(
        ticker="NVDA", direction="bullish", confidence=0.7, horizon=7, as_of=None,
    )
    provenance = None if prediction_error else SimpleNamespace(verdict="high")
    monkeypatch.setattr(dg, "_run_prediction", lambda e, t, h: (prediction, "oracle.predict failed: x" if prediction_error else None))
    monkeypatch.setattr(dg, "_run_red_team", lambda p, llm_client=None: (None, None, "red-team counterarguments unavailable"))
    monkeypatch.setattr(dg, "_run_provenance", lambda e, p, r: (provenance, "skipped — no prediction" if prediction_error else None))
    monkeypatch.setattr(dg, "_run_pattern_library", lambda e, t, **kw: (None, 0.2, None))
    monkeypatch.setattr(
        dg, "_run_stress_test",
        lambda p: (None, None, None, "skipped — no provenance report") if p is None
        else (SimpleNamespace(robustness_label="fragile"), "fragile", stress_score, None),
    )


def test_required_stage_failure_replays_to_the_same_no_trade(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    _stub_gateway(monkeypatch, prediction_error=True)
    resp = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0)
    assert resp.unified_verdict == "no_trade"
    (record,) = captured
    assert record["outcome"]["required_errors"] == ["prediction", "provenance"]
    assert "counterfactual_stress" in record["outcome"]["stage_errors"]  # recorded, not a veto
    assert record["decision_clock"]["status"] == "no_prediction"
    assert record["provenance"]["verdict"] is None and record["provenance"]["verdict_inputs"] is None
    replay = gdr.replay_record(_round_trip(record))
    assert replay.provenance_matches is None
    assert replay.unified_matches and replay.reasons_match
    assert replay.replayed_reasons[-1] == dg.required_stage_error_reason(
        ["prediction", "provenance"]
    )


def test_downgrades_replay_and_a_naive_clock_is_recorded_as_such(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    _stub_gateway(monkeypatch, stress_score=0.3)
    resp = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0)
    assert resp.unified_verdict == "low"  # high, fragile stress and a disagreeing pattern
    (record,) = captured
    assert record["decision_clock"]["status"] == "decision_clock_missing"
    assert record["decision_clock"]["as_of_utc"] is None
    replay = gdr.replay_record(_round_trip(record))
    assert replay.unified_matches and replay.reasons_match
    assert replay.replayed_unified_verdict == "low"


def test_a_nonfinite_stress_score_is_stored_as_a_marker_and_replays(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    _stub_gateway(monkeypatch, stress_score=math.nan)
    resp = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0)
    assert resp.unified_verdict == "medium"  # high, pattern 0.2 disagrees; stress unknown
    (record,) = captured
    assert record["stress"]["score"] == {"nonfinite": "nan"}
    text = gdr.canonical_json(record)  # allow_nan=False: would raise on a bare NaN
    replay = gdr.replay_record(json.loads(text))
    assert replay.unified_matches and replay.reasons_match


# ── writing never breaks a decision ──────────────────────────────────────


def test_a_failed_write_keeps_the_decision_and_reports_why(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_gateway(monkeypatch)
    engine = MagicMock()
    engine.begin.side_effect = RuntimeError('relation "gateway_decision_records" does not exist')
    resp = dg.should_i_trade(engine, "NVDA", account_size_usd=1.0)
    assert resp.unified_verdict == "medium"  # high, pattern 0.2 disagrees
    assert resp.decision_record_id is None
    assert resp.decision_record_error == "gateway_decision_records table missing"

    engine.begin.side_effect = RuntimeError("connection reset")
    resp = dg.should_i_trade(engine, "NVDA", account_size_usd=1.0)
    assert resp.unified_verdict == "medium"
    assert resp.decision_record_error == "insert failed: RuntimeError"


def test_a_builder_crash_is_reported_not_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_gateway(monkeypatch)

    def boom(*a: Any, **k: Any) -> Any:
        raise ValueError("bad")

    monkeypatch.setattr(gdr, "build_record", boom)
    resp = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0)
    assert resp.unified_verdict == "medium"
    # Only the exception type reaches the API payload.
    assert resp.decision_record_error == "decision record failed: ValueError"


def test_a_ranking_only_call_is_recorded(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    """The sweep and /conviction/top call with attempt_ticket=False; those
    decisions are recorded too, with why no ticket was attempted."""
    _stub_gateway(monkeypatch)
    resp = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0, attempt_ticket=False)
    assert resp.decision_record_id == 7
    (record,) = captured
    assert record["outcome"]["ticket_not_attempted"] == dg.TICKET_NOT_ATTEMPTED_RANKING_ONLY
    assert record["outcome"]["ticket_issued"] is False and "trade_ticket" not in record["outcome"]["stage_errors"]


def test_record_decision_false_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    _stub_gateway(monkeypatch)
    resp = dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0, record_decision=False)
    assert captured == [] and resp.decision_record_id is None and resp.decision_record_error is None


def test_persist_binds_typed_columns_and_the_record_hash() -> None:
    conn = MagicMock()
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    conn.execute.return_value.first.return_value = (41,)
    engine = MagicMock()
    engine.begin.return_value = conn
    record = {
        "schema": gdr.RECORD_SCHEMA, "ticker": "NVDA", "horizon_days": 90, "caller": "universe_ranker",
        "called_at": "2026-12-11T19:59:58+00:00", "generated_at": "2026-12-11T20:00:00+00:00",
        "decision_clock": {"status": "aware", "as_of_utc": "2026-12-11T19:59:00+00:00"},
        "price": None, "provenance": {"verdict": "high"},
        "outcome": {"unified_verdict": "low", "ticket_issued": False,
                    "ticket_not_attempted": dg.TICKET_NOT_ATTEMPTED_RANKING_ONLY},
    }
    assert gdr.persist_decision_record(engine, record) == (41, None)
    stmt, params = conn.execute.call_args_list[0].args
    sql = str(stmt)
    assert "INSERT INTO gateway_decision_records" in sql and "CAST(:record AS JSONB)" in sql
    assert "ON CONFLICT (record_sha256) DO NOTHING" in sql
    assert params["record_sha256"] == gdr.record_sha256(record)
    assert json.loads(params["record"]) == record
    assert params["decision_as_of"] == "2026-12-11T19:59:00+00:00"
    assert params["unified_verdict"] == "low" and params["provenance_verdict"] == "high"
    assert params["generated_at"] == "2026-12-11T20:00:00+00:00"  # not called_at
    assert params["ticker"] == "NVDA" and params["horizon_days"] == 90 and params["caller"] == "universe_ranker"
    assert params["schema_version"] == gdr.RECORD_SCHEMA and params["ticket_issued"] is False
    assert params["price_used"] is None and params["price_source"] is None
    assert params["ticket_not_attempted"] == dg.TICKET_NOT_ATTEMPTED_RANKING_ONLY
    assert params["decision_clock_status"] == "aware"

    naive = dict(record, decision_clock={"status": "decision_clock_missing", "as_of_utc": None})
    assert gdr.persist_decision_record(engine, naive) == (41, None)
    _, params = conn.execute.call_args_list[-1].args
    assert params["decision_clock_status"] == "decision_clock_missing" and params["decision_as_of"] is None


@pytest.mark.parametrize("field,value", [
    ("unified", "maybe"), ("provenance", "strong"),
])
def test_persist_refuses_an_unknown_verdict_instead_of_coercing(field: str, value: str) -> None:
    engine = MagicMock()
    record = {
        "schema": gdr.RECORD_SCHEMA, "ticker": "NVDA", "decision_clock": {"status": "no_prediction"},
        "provenance": {"verdict": value if field == "provenance" else "low"},
        "outcome": {"unified_verdict": value if field == "unified" else "low"},
    }
    assert gdr.persist_decision_record(engine, record) == (None, "record refused: ValueError")
    engine.begin.assert_not_called()


def test_the_gateway_passes_its_caller_and_price_source_into_the_record(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    _stub_gateway(monkeypatch)
    dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0, current_price=12.5,
                      caller="some_caller", price_source="some_source")
    (record,) = captured
    assert record["caller"] == "some_caller"
    assert record["price"]["value"] == 12.5 and record["price"]["source"] == "some_source"


def test_called_at_is_taken_on_entry_not_when_the_response_is_built(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    from datetime import datetime as real_datetime, timezone as tz

    stamps = [real_datetime(2026, 12, 11, 20, 0, 0, tzinfo=tz.utc),
              real_datetime(2026, 12, 11, 20, 0, 9, tzinfo=tz.utc)]
    calls: list[int] = []

    class _Clock(real_datetime):
        @classmethod
        def now(cls, tz: Any = None) -> Any:  # type: ignore[override]
            calls.append(1)
            return stamps[min(len(calls), len(stamps)) - 1]

    _stub_gateway(monkeypatch)
    monkeypatch.setattr(dg, "datetime", _Clock)
    dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0, current_price=12.5)
    (record,) = captured
    assert record["called_at"] == stamps[0].isoformat()
    assert record["price"]["received_with_call_at"] == stamps[0].isoformat()
    assert record["generated_at"] == stamps[1].isoformat()


def test_verdict_inputs_are_stored_unrounded() -> None:
    report = SimpleNamespace(
        aggregate_conviction=0.123456789012345, confidence=0.678901234567891,
        layers_present=3, layers_total=7, layers_advisory=1, evidence_coverage=0.555555555555557,
        signal_evidence=[], direction="bullish", decision_clock="2026-12-11T20:00:00+00:00",
        ticker="NVDA", actionable=False, basis=None, verdict="low", verdict_reason="x",
    )
    inputs = json.loads(gdr.canonical_json({"i": gdr._verdict_inputs(report)}))["i"]
    assert inputs["aggregate_conviction"] == 0.123456789012345
    assert inputs["confidence"] == 0.678901234567891
    assert inputs["evidence_coverage"] == 0.555555555555557
    assert (inputs["layers_present"], inputs["layers_total"], inputs["layers_advisory"]) == (3, 7, 1)


# ── insert-only and labelled callers ─────────────────────────────────────


def test_the_writer_has_no_update_or_delete_path() -> None:
    src = (_REPO / "intelligence/gateway_decision_record.py").read_text(encoding="utf-8")
    statements = [
        node.value for node in ast.walk(ast.parse(src))
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
        and "gateway_decision_records" in node.value
    ]
    verbs = {"INSERT", "SELECT", "UPDATE", "DELETE", "TRUNCATE", "WITH", "MERGE"}
    sql = [s.upper() for s in statements if s.split() and s.split()[0].upper() in verbs]
    assert len(sql) >= 2, "the writer's INSERT and SELECT must be found"
    assert any(q.split()[0] == "INSERT" for q in sql)
    for q in sql:
        assert q.split()[0] in {"INSERT", "SELECT"}, q
        assert "UPDATE " not in q and "DELETE " not in q and "TRUNCATE" not in q and "MERGE " not in q, q


def _calls(rel: str, name: str) -> list[tuple[int, dict[str, ast.expr]]]:
    tree = ast.parse((_REPO / rel).read_text(encoding="utf-8"))
    return [
        (node.lineno, {k.arg: k.value for k in node.keywords})
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and getattr(node.func, "id", getattr(node.func, "attr", None)) == name
    ]


def _caller_default(rel: str, function: str) -> Any:
    tree = ast.parse((_REPO / rel).read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == function:
            for arg, default in zip(node.args.kwonlyargs, node.args.kw_defaults):
                if arg.arg == "caller":
                    return default.value  # type: ignore[union-attr]
    raise AssertionError(f"{rel}::{function} has no caller keyword")


def test_every_production_caller_labels_its_decisions() -> None:
    """Each production ``should_i_trade`` call names its caller."""
    expected = {
        "api/routers/conviction.py": {gdr.CALLER_API_TICKER, gdr.CALLER_API_NARRATIVE},
        "intelligence/pair_conviction.py": {gdr.CALLER_PAIR_CONVICTION},
    }
    for rel, callers in expected.items():
        found = set()
        for lineno, kw in _calls(rel, "should_i_trade"):
            assert "caller" in kw, f"{rel}:{lineno} calls should_i_trade without caller="
            found.add(kw["caller"].value)  # type: ignore[attr-defined]
        assert found == callers, rel
    # The ranker passes its own caller through; the weekly sweep keeps the
    # default label and GET /conviction/top names itself.
    ((_, kw),) = _calls("intelligence/universe_ranker.py", "should_i_trade")
    assert isinstance(kw["caller"], ast.Name) and kw["caller"].id == "caller"
    for function in ("rank_universe", "_run_one_ticker"):
        assert _caller_default("intelligence/universe_ranker.py", function) == gdr.CALLER_UNIVERSE_RANKER
    for lineno, kw in _calls("intelligence/universe_ranker.py", "_run_one_ticker"):
        assert isinstance(kw.get("caller"), ast.Name), f"universe_ranker.py:{lineno} drops caller"
    ((_, kw),) = _calls("api/routers/conviction.py", "rank_universe")
    assert kw["caller"].value == gdr.CALLER_API_TOP  # type: ignore[attr-defined]
    ((_, kw),) = _calls("intelligence/scheduler.py", "rank_universe")
    assert "caller" not in kw
    # The ranker's own CLI is labelled apart from the weekly sweep.
    ((_, kw),) = _calls("intelligence/universe_ranker.py", "rank_universe")
    assert isinstance(kw["caller"], ast.Name) and kw["caller"].id == "CALLER_UNIVERSE_RANKER_CLI"
    assert gdr.CALLER_UNIVERSE_RANKER_CLI not in {
        gdr.CALLER_UNIVERSE_RANKER, gdr.CALLER_API_TOP, gdr.CALLER_UNSPECIFIED,
    }


@pytest.mark.parametrize("parallel", [False, True])
def test_rank_universe_passes_its_caller_to_every_decision(
    monkeypatch: pytest.MonkeyPatch, parallel: bool,
) -> None:
    import importlib

    from intelligence import universe_ranker as ur

    seen: list[str] = []

    def fake(engine: Any, ticker: str, **kw: Any) -> Any:
        seen.append(kw["caller"])
        raise RuntimeError("stop here")

    monkeypatch.setattr(importlib.import_module("intelligence.decision_gateway"), "should_i_trade", fake)
    ur.rank_universe(MagicMock(), ["AAA", "BBB"], parallel=parallel, caller=gdr.CALLER_API_TOP)
    assert seen == [gdr.CALLER_API_TOP] * 2
    seen.clear()
    ur.rank_universe(MagicMock(), ["AAA", "BBB"], parallel=parallel)
    assert seen == [gdr.CALLER_UNIVERSE_RANKER] * 2


def test_the_ticker_route_records_its_price_source() -> None:
    tree = ast.parse((_REPO / "api/routers/conviction.py").read_text(encoding="utf-8"))
    calls = [
        {k.arg: k.value for k in node.keywords}
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "should_i_trade"
    ]
    priced = [kw for kw in calls if "current_price" in kw]
    assert len(priced) == 1
    assert priced[0]["price_source"].value == "operator_query_parameter"


# ── review follow-ups (GRID #1422 closing log) ────────────────────────────


@pytest.mark.parametrize("conviction,confidence,band", [
    (0.9, 0.5, "low"),    # conviction alone would be HIGH: confidence below 0.55 decides
    (0.9, 0.7, "high"),   # the calibrated band
    (0.8, 0.95, "low"),   # the saturated band (#1421)
    (0.8, 0.5, "low"),
])
def test_replay_takes_the_stored_confidence_where_it_decides_the_band(
    captured: list[dict[str, Any]], conviction: float, confidence: float, band: str,
) -> None:
    """Full coverage and one eligible receipt: the band turns on confidence
    alone, so a replay that reads anything but the stored confidence differs."""
    witness._gateway(receipts=True)
    (record,) = captured
    stored = _round_trip(record)
    stored["provenance"]["verdict_inputs"].update(
        aggregate_conviction=conviction, confidence=confidence, evidence_coverage=1.0,
        eligible_directional_evidence=1, layers_present=5, layers_total=5,
    )
    stored["provenance"]["verdict"] = band
    replay = gdr.replay_record(stored)
    assert replay.replayed_provenance_verdict == band
    assert replay.provenance_matches is True


def test_called_at_is_taken_before_the_prediction_stage_runs(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    """The clock moves only while the prediction stage runs: ``called_at``
    read after it would be 5 s later."""
    from datetime import UTC, timedelta
    from datetime import datetime as real_datetime

    t0 = real_datetime(2026, 12, 11, 20, 0, 0, tzinfo=UTC)
    elapsed = [0]

    class _Clock(real_datetime):
        @classmethod
        def now(cls, tz: Any = None) -> Any:  # type: ignore[override]
            return t0 + timedelta(seconds=elapsed[0])

    _stub_gateway(monkeypatch)
    stub_prediction = dg._run_prediction

    def slow_prediction(engine: Any, ticker: str, horizon: int) -> Any:
        elapsed[0] += 5
        return stub_prediction(engine, ticker, horizon)

    monkeypatch.setattr(dg, "_run_prediction", slow_prediction)
    monkeypatch.setattr(dg, "datetime", _Clock)
    dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0, current_price=12.5)
    (record,) = captured
    assert record["called_at"] == t0.isoformat()
    assert record["price"]["received_with_call_at"] == t0.isoformat()
    assert record["generated_at"] == (t0 + timedelta(seconds=5)).isoformat()


def test_the_record_holds_the_calls_instrument_account_size_and_vol(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    _stub_gateway(monkeypatch)
    dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=25_000.0, vol_30d=0.31,
                      instrument="option")
    (record,) = captured
    assert record["instrument"] == "option"
    assert record["account_size_usd"] == 25_000.0
    assert record["vol_30d"] == 0.31
    captured.clear()
    dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0)
    (record,) = captured
    assert (record["instrument"], record["account_size_usd"], record["vol_30d"]) == ("equity", 1.0, None)


def test_a_refused_decision_clock_records_its_refusal(
    monkeypatch: pytest.MonkeyPatch, captured: list[dict[str, Any]],
) -> None:
    from datetime import datetime as real_datetime

    from intelligence.signal_provenance import parse_decision_instant

    naive = real_datetime(2026, 12, 11, 20, 0, 0)
    _stub_gateway(monkeypatch)
    stub_prediction = dg._run_prediction

    def naive_prediction(engine: Any, ticker: str, horizon: int) -> Any:
        prediction, err = stub_prediction(engine, ticker, horizon)
        prediction.as_of = naive
        return prediction, err

    monkeypatch.setattr(dg, "_run_prediction", naive_prediction)
    dg.should_i_trade(MagicMock(), "NVDA", account_size_usd=1.0)
    (record,) = captured
    clock = record["decision_clock"]
    refusal = parse_decision_instant(naive)[1]
    assert refusal is not None and "has no timezone" in refusal
    assert clock["refusal"] == refusal
    assert clock["status"] == refusal.split(":", 1)[0] == "decision_clock_not_timezone_aware"
    assert clock["as_of"] == naive.isoformat() and clock["as_of_utc"] is None


def test_the_typed_ticker_column_is_the_records_upper_case_ticker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lower-case request is recorded upper case, and the typed ``ticker``
    column is bound from the record."""
    _stub_gateway(monkeypatch)
    conn = MagicMock()
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    conn.execute.return_value.first.return_value = (9,)
    engine = MagicMock()
    engine.begin.return_value = conn
    resp = dg.should_i_trade(engine, "nvda", account_size_usd=1.0)
    assert resp.decision_record_id == 9 and resp.ticker == "NVDA"
    _, params = conn.execute.call_args_list[0].args
    assert json.loads(params["record"])["ticker"] == "NVDA"
    assert params["ticker"] == "NVDA"


@pytest.fixture()
def fake_db(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """``db.get_engine`` for the CLIs, with no database behind it."""
    import sys
    import types

    engine = MagicMock()
    module = types.ModuleType("db")
    module.get_engine = lambda: engine  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "db", module)
    return engine


def test_the_replay_cli_exit_codes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], fake_db: MagicMock,
) -> None:
    found = gdr.replay_record({"provenance": {}, "outcome": {"unified_verdict": "no_trade"}},
                              stored_sha256="e" * 64)
    seen: list[int] = []

    def replay(engine: Any, record_id: int) -> Any:
        assert engine is fake_db
        seen.append(record_id)
        return found if record_id == 3 else None

    monkeypatch.setattr(gdr, "replay_stored_decision", replay)
    assert gdr.main(["replay", "404"]) == 1
    assert json.loads(capsys.readouterr().out) == {"record_id": 404, "found": False}
    assert gdr.main(["replay", "3"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["found"] is True and out["record_id"] == 3 and out["record_sha256"] == "e" * 64
    for bad in ([], ["replay"], ["replay", "x"], ["show", "3"], ["replay", "3", "4"]):
        assert gdr.main(bad) == 2, bad
    assert seen == [404, 3]


def _recorded_decision(ids: dict[str, int | None]) -> Any:
    """A fake ``should_i_trade``: AAA is ranked (medium), BBB is low."""
    seen: list[str] = []

    def fake(engine: Any, ticker: str, **kw: Any) -> Any:
        seen.append(kw["caller"])
        return SimpleNamespace(
            unified_verdict="medium" if ticker == "AAA" else "low",
            provenance_report=SimpleNamespace(aggregate_conviction=0.9 if ticker == "AAA" else 0.4),
            stress_report=SimpleNamespace(robustness_score=0.8, robustness_label="robust"),
            trade_ticket=None, stage_errors={},
            decision_record_id=ids.get(ticker),
            decision_record_error=None if ids.get(ticker) else "insert failed: RuntimeError",
        )

    fake.seen = seen  # type: ignore[attr-defined]
    return fake


@pytest.mark.parametrize("parallel", [False, True])
def test_sweep_rankings_and_the_persisted_row_carry_their_record_ids(
    monkeypatch: pytest.MonkeyPatch, parallel: bool,
) -> None:
    import importlib

    from intelligence import universe_ranker as ur

    fake = _recorded_decision({"AAA": 31, "BBB": None})
    monkeypatch.setattr(importlib.import_module("intelligence.decision_gateway"), "should_i_trade", fake)
    monkeypatch.setattr(ur, "_get_ticker_sector", lambda t: None)
    report = ur.rank_universe(MagicMock(), ["AAA", "BBB"], parallel=parallel)
    by_ticker = {r.ticker: r for r in report.all_rankings}
    assert by_ticker["AAA"].decision_record_id == 31 and by_ticker["AAA"].decision_record_error is None
    assert by_ticker["BBB"].decision_record_id is None
    assert by_ticker["BBB"].decision_record_error == "insert failed: RuntimeError"
    body = report.to_dict()
    assert [r["decision_record_id"] for r in body["top_k"]] == [31]
    assert {r["ticker"]: r["decision_record_id"] for r in body["all_rankings"]} == {"AAA": 31, "BBB": None}
    # Every swept ticker joins to its record from the persisted row, top-K or not.
    assert report.verdict_counts["decision_record_ids"] == {"AAA": 31, "BBB": None}

    conn = MagicMock()
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    conn.execute.return_value.first.return_value = (5,)
    engine = MagicMock()
    engine.begin.return_value = conn
    monkeypatch.setattr(ur, "ensure_ranking_table", lambda e: None)
    assert ur.persist_ranking(engine, report) == 5
    _, params = conn.execute.call_args_list[-1].args
    assert [r["decision_record_id"] for r in json.loads(params["top_k"])] == [31]
    assert json.loads(params["verdict_counts"])["decision_record_ids"] == {"AAA": 31, "BBB": None}


def test_a_ticker_the_gateway_never_answered_has_no_record_id(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib

    from intelligence import universe_ranker as ur

    def fake(engine: Any, ticker: str, **kw: Any) -> Any:
        raise RuntimeError("stop here")

    monkeypatch.setattr(importlib.import_module("intelligence.decision_gateway"), "should_i_trade", fake)
    monkeypatch.setattr(ur, "_get_ticker_sector", lambda t: None)
    report = ur.rank_universe(MagicMock(), ["AAA"])
    (ranking,) = report.all_rankings
    assert ranking.error and ranking.decision_record_id is None and ranking.decision_record_error is None
    assert report.verdict_counts["decision_record_ids"] == {"AAA": None}


def test_the_ranker_cli_records_under_its_own_label(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], fake_db: MagicMock,
) -> None:
    import importlib

    from intelligence import universe_ranker as ur

    fake = _recorded_decision({"AAA": 31, "BBB": 32})
    monkeypatch.setattr(importlib.import_module("intelligence.decision_gateway"), "should_i_trade", fake)
    monkeypatch.setattr(ur, "_get_ticker_sector", lambda t: None)
    assert ur.main(["--universe", "AAA,BBB"]) == 0
    assert fake.seen == [gdr.CALLER_UNIVERSE_RANKER_CLI] * 2  # type: ignore[attr-defined]
    assert "record=31" in capsys.readouterr().out
