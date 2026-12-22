"""Gateway decision record: what ``should_i_trade`` saw and decided (GRID #1422).

The decision gateway (``intelligence.decision_gateway.should_i_trade``) built
its input, an ``EnsemblePrediction``, fresh on every call and stored none of
it. No decision could be replayed or audited afterwards: not the ensemble
confidence that sets the verdict band, not the head votes, not the price, the
red-team risk, the pattern confidence, the adjuster layers or the scorecards
the provenance report consulted.

This module records one row per gateway decision in
``gateway_decision_records`` (migration ``gateway_decision_rec_20261211``),
insert-only, and replays a stored row.

The record (``RECORD_SCHEMA``, JSON)
------------------------------------

* ``decision_clock``: the prediction's ``as_of`` as given, and the UTC instant
  when it is an explicit, timezone-aware instant (``status = "aware"``);
  otherwise the refusal code from ``parse_decision_instant``.
* ``called_at``: the wall clock on entry to ``should_i_trade``, when the call
  and any caller-supplied price arrived. ``generated_at``: the wall clock
  when the response was assembled, after every stage ran. Neither is the
  decision clock; that is ``decision_clock`` (the prediction's ``as_of``).
* ``prediction``: every field of the ``EnsemblePrediction`` (confidence,
  direction, ``as_of``, the head ``model_votes`` with their weights, the
  Shapley top contributor and share, ...). ``model_votes`` is what the
  ensemble returns: already cut to the 10 heaviest heads upstream, with no
  signal family per vote. The signal families behind the verdict are in the
  provenance evidence rows and their receipts.
* ``price``: the price handed to the ticket stage, its source and
  ``received_with_call_at`` (= ``called_at``), or null.
* ``red_team`` / ``pattern`` / ``stress``: the exact values the verdict rule
  took (risk, confidence, label, score) and each stage's full report.
* ``provenance``: the full report (signal evidence with each scorecard and its
  ``last_updated`` stamp, every adjuster layer, advisory layers, coverage),
  plus ``verdict_inputs``: the unrounded numbers the provenance verdict rule
  took, and the eligible-evidence count computed at the decision.
* ``scorecards_consulted`` and ``adjusters``: flat copies of the scorecards
  and layer values from the provenance report, for reading without walking it.
* ``outcome``: the unified verdict and its reasons, ``stage_errors``, the
  ticket (or why none), and the required-stage errors that forced no_trade.

Non-finite floats are stored as ``{"nonfinite": "nan" | "inf" | "-inf"}``
(JSONB has no NaN) and decoded on replay.

Insert-only
-----------

The table rejects UPDATE, DELETE and TRUNCATE by trigger. A record is never
corrected: a later decision is a new record. ``record_sha256`` is the sha256
of the canonical JSON of the record and is UNIQUE.

``recorded_at`` is the insert statement's clock (``clock_timestamp()``). It is
not a commit time and does not show when the row became visible to a reader
(M2 protocol §2.2 on ``ingested_at``). The ``id`` (BIGSERIAL) is sequence
order, not commit order: do not use it as a "seen up to" cursor. The
decision clock is ``decision_as_of``; ``generated_at`` is response assembly.

Insert-only rests on the triggers. The migration grants the ``grid`` role
SELECT and INSERT only, but that narrows nothing when ``grid`` owns the table
(as when alembic runs as ``grid``): an owner holds every privilege.

Replay
------

``replay_record`` recomputes both verdict levels from the stored record with
the current rules, and labels the result ``mode="replay_from_stored_record"``,
``live=False``:

1. the provenance verdict, from ``verdict_inputs`` through
   ``signal_provenance._verdict_from_aggregate`` (the rule
   ``decide_verdict`` applies);
2. the unified verdict, from the *stored* provenance verdict and the stored
   pattern and stress values through ``decision_gateway.combine_verdict``,
   then the required-stage rule. The required stages are re-derived from the
   stored ``stage_errors`` with ``decision_gateway.required_stage_errors``
   and compared with the stored set (``required_stages_match``);
3. the chained unified verdict: step 2 started from the *replayed*
   provenance verdict (``chained_unified_verdict``).

Steps 1 and 2 are independent, so a provenance rule change shows in
``provenance_matches`` and the chained verdict, not in ``unified_matches``;
a gateway rule change shows in ``unified_matches``.

It never calls the live provenance builder (which refuses a decision clock
more than an hour old by design) and never re-derives a ticket: ticket
issuance is live-only (``actionable_refusal_reason``), so the replay reports
the stored ticket outcome. The eligible-evidence count is replayed as stored;
the receipts it came from are in the stored evidence rows for audit. A
mismatch between a replayed and a stored verdict means the rules have changed
since the decision, or the record is incomplete; the replay says which level
differs and never edits the record.

Failure never breaks a decision: ``persist_decision_record`` never raises and
returns ``(None, reason)`` when the table is missing or the insert fails.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
import sys
from datetime import date, datetime
from typing import Any, Mapping

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DataError, IntegrityError, ProgrammingError

RECORD_SCHEMA: str = "gateway-decision-record/1"
TABLE: str = "gateway_decision_records"
REPLAY_MODE: str = "replay_from_stored_record"

# Callers, as labelled in the record.
CALLER_UNSPECIFIED: str = "unspecified"
CALLER_UNIVERSE_RANKER: str = "universe_ranker"  # the weekly sweep
CALLER_UNIVERSE_RANKER_CLI: str = "universe_ranker_cli"  # python -m intelligence.universe_ranker
CALLER_API_TOP: str = "api_conviction_top"
CALLER_API_TICKER: str = "api_conviction_ticker"
CALLER_API_NARRATIVE: str = "api_conviction_narrative"
CALLER_PAIR_CONVICTION: str = "pair_conviction"

# Price source when the caller hands a price without naming its source.
PRICE_SOURCE_CALLER_UNNAMED: str = "caller_supplied_unnamed"

TICKET_REPLAY_NOTE: str = (
    "ticket issuance is live-only (decision freshness and the evidence floor are "
    "checked at the decision); the replay reports the stored ticket outcome and "
    "does not re-derive it"
)

_VERDICTS: frozenset[str] = frozenset({"no_trade", "low", "medium", "high"})


# ── JSON encoding ─────────────────────────────────────────────────────────


def _jsonable(value: Any, _depth: int = 0) -> Any:
    """Convert ``value`` to plain JSON: dataclasses, ``to_dict`` objects,
    datetimes (ISO), tuples and sets (lists), non-finite floats (a marker).
    Anything else unknown becomes ``{"unserializable": <type name>}``."""
    if _depth > 40:
        return {"unserializable": "max_depth"}
    if value is None or isinstance(value, (bool, str, int)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return {"nonfinite": "nan"}
        if math.isinf(value):
            return {"nonfinite": "inf" if value > 0 else "-inf"}
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v, _depth + 1) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v, _depth + 1) for v in value]
    if isinstance(value, (set, frozenset)):
        items = [_jsonable(v, _depth + 1) for v in value]
        return sorted(items, key=lambda v: json.dumps(v, sort_keys=True))
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            f.name: _jsonable(getattr(value, f.name), _depth + 1)
            for f in dataclasses.fields(value)
        }
    to_dict = getattr(value, "to_dict", None)
    if callable(to_dict):
        try:
            return _jsonable(to_dict(), _depth + 1)
        except Exception as exc:  # noqa: BLE001
            return {"unserializable": type(value).__name__, "error": str(exc)[:200]}
    # numpy scalars and similar expose item()
    item = getattr(value, "item", None)
    if callable(item):
        try:
            return _jsonable(item(), _depth + 1)
        except Exception:  # noqa: BLE001
            pass
    return {"unserializable": type(value).__name__}


def _decode_number(value: Any) -> Any:
    """Inverse of the non-finite marker; other values unchanged."""
    if isinstance(value, Mapping) and set(value) == {"nonfinite"}:
        return {"nan": math.nan, "inf": math.inf, "-inf": -math.inf}.get(value["nonfinite"], value)
    return value


def canonical_json(record: Mapping[str, Any]) -> str:
    """Canonical JSON text of a record (sorted keys, no spaces, no NaN)."""
    return json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False)


def record_sha256(record: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json(record).encode("utf-8")).hexdigest()


# ── Building the record ───────────────────────────────────────────────────


def _decision_clock_block(prediction: Any) -> dict[str, Any]:
    from intelligence.signal_provenance import parse_decision_instant

    if prediction is None:
        return {"as_of": None, "status": "no_prediction", "as_of_utc": None}
    raw = getattr(prediction, "as_of", None)
    clock, refused = parse_decision_instant(raw)
    return {
        "as_of": _jsonable(raw),
        "status": "aware" if refused is None else refused.split(":", 1)[0],
        "refusal": refused,
        "as_of_utc": clock.isoformat() if clock is not None else None,
    }


def _verdict_inputs(report: Any) -> dict[str, Any] | None:
    """The unrounded numbers the provenance verdict rule took, and the
    eligible-evidence count at the decision. None when the report does not
    carry them (no report, or a hand-built one)."""
    if report is None:
        return None
    from intelligence.signal_provenance import count_eligible_directional_evidence

    try:
        rows = list(getattr(report, "signal_evidence", None) or [])
        eligible = count_eligible_directional_evidence(
            rows,
            direction=getattr(report, "direction", ""),
            decision_clock=getattr(report, "decision_clock", None),
            ticker=getattr(report, "ticker", ""),
        )
        return _jsonable({
            "aggregate_conviction": float(getattr(report, "aggregate_conviction")),
            "confidence": float(getattr(report, "confidence")),
            "layers_present": int(getattr(report, "layers_present")),
            "layers_total": int(getattr(report, "layers_total")),
            "layers_advisory": int(getattr(report, "layers_advisory", 0) or 0),
            "evidence_coverage": float(getattr(report, "evidence_coverage")),
            "eligible_directional_evidence": int(eligible),
            "direction": getattr(report, "direction", ""),
            "decision_clock": getattr(report, "decision_clock", ""),
            "actionable": getattr(report, "actionable", False) is True,
            "basis": getattr(report, "basis", None),
            "verdict": getattr(report, "verdict", None),
            "verdict_reason": getattr(report, "verdict_reason", None),
        })
    except Exception as exc:  # noqa: BLE001
        return {"unavailable": f"{type(exc).__name__}: {str(exc)[:200]}"}


def _scorecards_consulted(report: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for ev in list(getattr(report, "signal_evidence", None) or []):
        out.append(_jsonable({
            "signal_source": getattr(ev, "signal_source", None),
            "shapley_weight": getattr(ev, "shapley_weight", None),
            "classification": getattr(ev, "classification", None),
            "calibration_source": getattr(ev, "calibration_source", None),
            "scorecard": getattr(ev, "scorecard", None),
            "advisory_scorecard": getattr(ev, "advisory_scorecard", None),
        }))
    return out


_ADJUSTER_FIELDS: tuple[str, ...] = (
    "cooccurrence_lift",
    "confidence_bucket_multiplier",
    "scenario_multiplier",
    "null_hypothesis_penalty",
    "meta_learning_multiplier",
    "contra_indicator_multiplier",
    "squeeze_multiplier",
    "arbitrage_multiplier",
    "convergence_multiplier",
    "money_flow_multiplier",
    "memory_lesson_multiplier",
    "fragility_multiplier",
)


def _adjusters(report: Any) -> dict[str, Any] | None:
    if report is None:
        return None
    return _jsonable({
        "values": {name: getattr(report, name, None) for name in _ADJUSTER_FIELDS},
        "layer_coverage": getattr(report, "layer_coverage", None),
        "advisory_layers": getattr(report, "advisory_layers", None),
    })


def build_record(
    response: Any,
    *,
    caller: str,
    called_at: str | None = None,
    instrument: str,
    account_size_usd: float,
    vol_30d: float | None,
    current_price: float | None,
    price_source: str | None,
    red_team_risk: float | None,
    pattern_confidence: float | None,
    stress_label: str | None,
    stress_score: float | None,
    required_errors: Mapping[str, str],
) -> dict[str, Any]:
    """The JSON record of one gateway decision. Pure: no I/O."""
    prediction = getattr(response, "prediction", None)
    provenance = getattr(response, "provenance_report", None)
    ticket = getattr(response, "trade_ticket", None)
    generated_at = getattr(response, "generated_at", None)
    price = None
    if current_price is not None:
        price = {
            "value": current_price,
            "source": price_source or PRICE_SOURCE_CALLER_UNNAMED,
            "received_with_call_at": called_at,
        }
    record = {
        "schema": RECORD_SCHEMA,
        "ticker": getattr(response, "ticker", None),
        "horizon_days": getattr(response, "horizon_days", None),
        "called_at": called_at,
        "generated_at": generated_at,
        "caller": caller or CALLER_UNSPECIFIED,
        "instrument": instrument,
        "account_size_usd": account_size_usd,
        "vol_30d": vol_30d,
        "decision_clock": _decision_clock_block(prediction),
        "prediction": prediction,
        "price": price,
        "red_team": {"risk": red_team_risk, "report": getattr(response, "red_team_report", None)},
        "pattern": {"confidence": pattern_confidence, "report": getattr(response, "pattern_report", None)},
        "stress": {
            "label": stress_label,
            "score": stress_score,
            "report": getattr(response, "stress_report", None),
        },
        "provenance": {
            "verdict": getattr(provenance, "verdict", None) if provenance is not None else None,
            "verdict_inputs": _verdict_inputs(provenance),
            "report": provenance,
        },
        "scorecards_consulted": _scorecards_consulted(provenance),
        "adjusters": _adjusters(provenance),
        "outcome": {
            "unified_verdict": getattr(response, "unified_verdict", None),
            "verdict_reasons": list(getattr(response, "verdict_reasons", []) or []),
            "stage_errors": dict(getattr(response, "stage_errors", {}) or {}),
            "required_errors": sorted(required_errors),
            "ticket_issued": ticket is not None,
            "ticket": ticket,
            "ticket_not_attempted": getattr(response, "ticket_not_attempted", None),
        },
    }
    return _jsonable(record)


# ── Persistence (insert-only) ─────────────────────────────────────────────


_INSERT = text(
    """
    INSERT INTO gateway_decision_records (
        schema_version, record_sha256, ticker, horizon_days, caller,
        generated_at, decision_as_of, decision_clock_status,
        unified_verdict, provenance_verdict, ticket_issued, ticket_not_attempted,
        price_used, price_source, record
    ) VALUES (
        :schema_version, :record_sha256, :ticker, :horizon_days, :caller,
        :generated_at, :decision_as_of, :decision_clock_status,
        :unified_verdict, :provenance_verdict, :ticket_issued, :ticket_not_attempted,
        :price_used, :price_source, CAST(:record AS JSONB)
    )
    ON CONFLICT (record_sha256) DO NOTHING
    RETURNING id
    """
)

_SELECT_BY_SHA = text("SELECT id FROM gateway_decision_records WHERE record_sha256 = :sha")

_warned_missing_table = False


def _insert_params(record: Mapping[str, Any]) -> dict[str, Any]:
    clock = record.get("decision_clock") or {}
    outcome = record.get("outcome") or {}
    price = record.get("price") or None
    provenance_verdict = (record.get("provenance") or {}).get("verdict")
    unified = outcome.get("unified_verdict")
    price_value = _decode_number(price.get("value")) if price else None
    if isinstance(price_value, float) and not math.isfinite(price_value):
        price_value = None
    if unified not in _VERDICTS:
        raise ValueError(f"unknown unified verdict {unified!r}")
    if provenance_verdict is not None and provenance_verdict not in _VERDICTS:
        raise ValueError(f"unknown provenance verdict {provenance_verdict!r}")
    return {
        "schema_version": record.get("schema"),
        "record_sha256": record_sha256(record),
        "ticker": record.get("ticker"),
        "horizon_days": record.get("horizon_days"),
        "caller": record.get("caller"),
        "generated_at": record.get("generated_at"),
        "decision_as_of": clock.get("as_of_utc"),
        "decision_clock_status": clock.get("status"),
        "unified_verdict": unified,
        "provenance_verdict": provenance_verdict,
        "ticket_issued": bool(outcome.get("ticket_issued")),
        "ticket_not_attempted": outcome.get("ticket_not_attempted"),
        "price_used": price_value if isinstance(price_value, (int, float)) and not isinstance(price_value, bool) else None,
        "price_source": price.get("source") if price else None,
        "record": canonical_json(record),
    }


def persist_decision_record(engine: Engine, record: Mapping[str, Any]) -> tuple[int | None, str | None]:
    """Insert ``record``; return ``(id, None)`` or ``(None, reason)``. Never
    raises. A record already stored (same sha256) returns its id."""
    global _warned_missing_table
    try:
        params = _insert_params(record)
    except Exception as exc:  # noqa: BLE001
        # A record the typed columns cannot hold is a writer bug.
        log.error("gateway_decision_record: record refused: {t}: {e}", t=type(exc).__name__, e=str(exc)[:300])
        return None, f"record refused: {type(exc).__name__}"
    try:
        with engine.begin() as conn:
            row = conn.execute(_INSERT, params).first()
            if row is None:
                row = conn.execute(_SELECT_BY_SHA, {"sha": params["record_sha256"]}).first()
        if row is None:
            return None, "insert returned no id"
        return int(row[0]), None
    except Exception as exc:  # noqa: BLE001
        message = str(exc)
        if "gateway_decision_records" in message and "does not exist" in message:
            if not _warned_missing_table:
                log.warning(
                    "gateway_decision_record: table missing; decisions are not recorded "
                    "until migration gateway_decision_rec_20261211 is applied"
                )
                _warned_missing_table = True
            return None, "gateway_decision_records table missing"
        if isinstance(exc, (IntegrityError, ProgrammingError, DataError)):
            # A CHECK violation, bad SQL or a missing privilege: an application
            # or deploy bug, not a transient fault.
            log.error("gateway_decision_record: insert failed: {e}", e=message[:300])
        else:
            log.warning("gateway_decision_record: insert failed: {e}", e=message[:300])
        return None, f"insert failed: {type(exc).__name__}"


# ── Reading and replay ────────────────────────────────────────────────────


def _load_row(engine: Engine, record_id: int) -> tuple[dict[str, Any], str] | None:
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT record, record_sha256 FROM gateway_decision_records WHERE id = :id"),
            {"id": int(record_id)},
        ).first()
    if row is None:
        return None
    value = row[0]
    return (json.loads(value) if isinstance(value, str) else dict(value)), str(row[1])


def load_decision_record(engine: Engine, record_id: int) -> dict[str, Any] | None:
    """The stored record JSON for ``record_id``, or None. JSONB may rewrite
    some numbers (``1e+16`` reads back as ``10000000000000000``), so the
    canonical hash of what is read back can differ from the stored
    ``record_sha256``; the stored column is the record's identity."""
    loaded = _load_row(engine, record_id)
    return None if loaded is None else loaded[0]


@dataclasses.dataclass(frozen=True)
class DecisionReplay:
    """A replay of one stored decision. Never a live decision."""

    record_sha256: str                  # the stored column when read from the table
    record_sha256_source: str           # "stored_column" | "recomputed"
    stored_provenance_verdict: str | None
    replayed_provenance_verdict: str | None
    provenance_matches: bool | None     # None: the record has no verdict inputs
    stored_unified_verdict: str | None
    replayed_unified_verdict: str
    unified_matches: bool
    stored_reasons: list[str]
    replayed_reasons: list[str]
    reasons_match: bool
    stored_required_stages: list[str]
    replayed_required_stages: list[str]
    required_stages_match: bool
    chained_unified_verdict: str | None  # step 2 from the replayed provenance verdict
    chained_unified_matches: bool | None  # None: the record has no verdict inputs
    ticket_issued: bool
    ticket_note: str = TICKET_REPLAY_NOTE
    mode: str = REPLAY_MODE
    live: bool = False

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


def _replay_provenance_verdict(inputs: Any) -> str | None:
    """Re-apply the provenance verdict rule to stored inputs; None when the
    record carries none."""
    if not isinstance(inputs, Mapping) or "aggregate_conviction" not in inputs:
        return None
    from intelligence.signal_provenance import _verdict_from_aggregate

    present = int(inputs["layers_present"])
    total = int(inputs["layers_total"])
    return _verdict_from_aggregate(
        float(_decode_number(inputs["aggregate_conviction"])),
        float(_decode_number(inputs["confidence"])),
        layer_coverage_ratio=(present / total if total else 0.0),
        evidence_coverage=float(_decode_number(inputs["evidence_coverage"])),
        eligible_directional_evidence=int(inputs["eligible_directional_evidence"]),
    )


def _replay_unified(record: Mapping[str, Any], base: str | None, required: list[str]) -> tuple[str, list[str]]:
    from intelligence.decision_gateway import combine_verdict, required_stage_error_reason

    verdict, reasons = combine_verdict(
        base or "no_trade",
        _decode_number((record.get("pattern") or {}).get("confidence")),
        (record.get("stress") or {}).get("label"),
        _decode_number((record.get("stress") or {}).get("score")),
        _decode_number((record.get("red_team") or {}).get("risk")),
    )
    if required:
        verdict = "no_trade"
        reasons.append(required_stage_error_reason(required))
    return verdict, reasons


def replay_record(record: Mapping[str, Any], *, stored_sha256: str | None = None) -> DecisionReplay:
    """Recompute the provenance and unified verdicts from a stored record
    (see the module docstring). Pure: no I/O, no live builder.
    ``stored_sha256`` is the table's ``record_sha256`` for the row."""
    from intelligence.decision_gateway import required_stage_errors

    provenance = record.get("provenance") or {}
    outcome = record.get("outcome") or {}
    stored_prov = provenance.get("verdict")
    replayed_prov = _replay_provenance_verdict(provenance.get("verdict_inputs"))

    stored_required = sorted(outcome.get("required_errors") or [])
    required = sorted(required_stage_errors(dict(outcome.get("stage_errors") or {})))
    verdict, reasons = _replay_unified(record, stored_prov, required)
    chained = None if replayed_prov is None else _replay_unified(record, replayed_prov, required)[0]

    stored_reasons = list(outcome.get("verdict_reasons") or [])
    stored_unified = outcome.get("unified_verdict")
    return DecisionReplay(
        record_sha256=stored_sha256 or record_sha256(record),
        record_sha256_source="stored_column" if stored_sha256 else "recomputed",
        stored_provenance_verdict=stored_prov,
        replayed_provenance_verdict=replayed_prov,
        provenance_matches=None if replayed_prov is None else replayed_prov == stored_prov,
        stored_unified_verdict=stored_unified,
        replayed_unified_verdict=verdict,
        unified_matches=verdict == stored_unified,
        stored_reasons=stored_reasons,
        replayed_reasons=reasons,
        reasons_match=reasons == stored_reasons,
        stored_required_stages=stored_required,
        replayed_required_stages=required,
        required_stages_match=required == stored_required,
        chained_unified_verdict=chained,
        chained_unified_matches=None if chained is None else chained == stored_unified,
        ticket_issued=bool(outcome.get("ticket_issued")),
    )


def replay_stored_decision(engine: Engine, record_id: int) -> DecisionReplay | None:
    loaded = _load_row(engine, record_id)
    if loaded is None:
        return None
    record, sha = loaded
    return replay_record(record, stored_sha256=sha)


def main(argv: list[str] | None = None) -> int:
    """``python -m intelligence.gateway_decision_record replay <id>``: print
    the replay of a stored decision as JSON (read-only)."""
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 2 or args[0] != "replay" or not args[1].isdigit():
        print("usage: python -m intelligence.gateway_decision_record replay <record id>", file=sys.stderr)
        return 2
    from db import get_engine

    result = replay_stored_decision(get_engine(), int(args[1]))
    if result is None:
        print(json.dumps({"record_id": int(args[1]), "found": False}))
        return 1
    print(json.dumps({"record_id": int(args[1]), "found": True, **result.to_dict()}, indent=1))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "RECORD_SCHEMA",
    "TABLE",
    "REPLAY_MODE",
    "DecisionReplay",
    "build_record",
    "canonical_json",
    "record_sha256",
    "persist_decision_record",
    "load_decision_record",
    "replay_record",
    "replay_stored_decision",
]
