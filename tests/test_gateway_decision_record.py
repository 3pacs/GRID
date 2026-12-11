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
    assert adjusters["values"]["confidence_bucket_multiplier"] == report.confidence_bucket_multiplier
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
    inputs["layers_present"] = 1  # 1 of 5 layers: below the 0.6 coverage floor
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
    monkeypatch.setattr(dg, "_run_pattern_library", lambda e, t: (None, 0.2, None))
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
    assert record["outcome"]["required_errors"] == ["counterfactual_stress", "prediction", "provenance"]
    assert record["decision_clock"]["status"] == "no_prediction"
    assert record["provenance"]["verdict"] is None and record["provenance"]["verdict_inputs"] is None
    replay = gdr.replay_record(_round_trip(record))
    assert replay.provenance_matches is None
    assert replay.unified_matches and replay.reasons_match
    assert replay.replayed_reasons[-1] == dg.required_stage_error_reason(
        ["counterfactual_stress", "prediction", "provenance"]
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
    assert resp.unified_verdict == "no_trade"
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
        "generated_at": "2026-12-11T20:00:00+00:00",
        "decision_clock": {"status": "aware", "as_of_utc": "2026-12-11T19:59:00+00:00"},
        "price": None, "provenance": {"verdict": "low"},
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
    assert params["unified_verdict"] == "low" and params["provenance_verdict"] == "low"
    assert params["price_used"] is None and params["price_source"] is None
    assert params["ticket_not_attempted"] == dg.TICKET_NOT_ATTEMPTED_RANKING_ONLY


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


def test_every_production_caller_labels_its_decisions() -> None:
    """Each production ``should_i_trade`` call names its caller."""
    expected = {
        "intelligence/universe_ranker.py": {gdr.CALLER_UNIVERSE_RANKER},
        "api/routers/conviction.py": {gdr.CALLER_API_TICKER, gdr.CALLER_API_NARRATIVE},
        "intelligence/pair_conviction.py": {gdr.CALLER_PAIR_CONVICTION},
    }
    for rel, callers in expected.items():
        tree = ast.parse((_REPO / rel).read_text(encoding="utf-8"))
        found = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", getattr(node.func, "attr", None)) == "should_i_trade":
                kw = {k.arg: k.value for k in node.keywords}
                assert "caller" in kw, f"{rel}:{node.lineno} calls should_i_trade without caller="
                found.add(kw["caller"].value)
        assert found == callers, rel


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
