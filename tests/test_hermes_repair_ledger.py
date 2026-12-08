"""One per-source repair ledger for every Hermes repair path (slice B, PR 1).

scripts/hermes_repair_ledger.py is the one place a repair is admitted
(``admit``) and its outcome recorded (``record``), for all three paths:
``diagnose_and_fix_pulls``, the stale refresh (``hermes_operator.
_refresh_stale_sources``) and the ``REPULL:<source>`` command. These cases
pin the ledger's interface on the in-memory adapter, and the behaviour that
changed for operators, each through the real path:

- REPULL honours deterministic and long skips, counts its failures and
  marks its completed checks recovered (before: it ignored the skips and
  never fed the count);
- a ``repair_hold_reason`` hold refuses every path (before: the stale
  refresh could repair INSTITUTIONAL_FLOWS, GRID #1492's class), and so does
  a source too slow for a repair;
- a budget stop is cooldown-only on every path (before: the stale refresh
  counted it toward the long skip);
- a missing key and a missing handler are recorded the same on every path;
- one key per source for the in-flight claim, the backlog, the ledger and
  the cooldown;
- fill_data_gaps is gone.

Provider calls (``_retry_source``) and the operator-issue writer are fakes;
the failed-pull query answers synthetic rows.
"""
from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from scripts import hermes_fixers as hf
from scripts import hermes_operator as ho
from scripts import hermes_repair_ledger as rl
from scripts.hermes_health import OperatorState
from scripts.hermes_repair_ledger import Admit, Outcome, Refuse
from scripts.hermes_repair_store import MemoryEventStore
from tests.hermes_ledger_support import install_ledger, reset_fixers_memory

T0 = datetime(2026, 12, 4, 6, tzinfo=timezone.utc)
FAILED_AT = datetime(2026, 12, 4, 5, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _quiet(monkeypatch):
    reset_fixers_memory(monkeypatch)
    monkeypatch.setattr(hf, "log_issue", MagicMock())
    monkeypatch.setattr(hf, "resolve_source_issues", MagicMock(return_value=0))
    monkeypatch.setattr(ho, "_STALE_NOT_ACTIONABLE_LOGGED", set())
    monkeypatch.setattr("llm.router.get_llm", lambda *a, **k: pytest.fail("LLM not expected"))


@pytest.fixture
def ledger(monkeypatch):
    return install_ledger(monkeypatch)


def _refusal(ledger, source: str, at: datetime | None = None) -> str | None:
    verdict = ledger.admit(source, at or datetime.now(timezone.utc))
    return verdict.reason if isinstance(verdict, Refuse) else None


# ── the ledger's interface ─────────────────────────────────────────────────


def test_one_admission_rule_in_one_order(monkeypatch):
    """held, recovered since the failure, too slow, skip, cooldown, in flight."""
    held = {"src": "a hold"}
    slow = {"src": "too slow"}
    ledger = install_ledger(monkeypatch, holds=lambda: held, slow=lambda s, e: slow.get(rl.source_key(s)))
    ledger.engine = "an engine"                       # what sync binds; the slow rule needs one
    ledger.record("SRC", Outcome(rl.RECOVERED), T0)
    ledger.record("SRC", Outcome(rl.DETERMINISTIC, "AttributeError: x"), T0)   # skip + cooldown
    ledger.claim("SRC", T0)                           # this thread: alive
    seen = []
    at = T0 + timedelta(minutes=1)                    # every refusal in force at once
    failed_at = T0 - timedelta(minutes=1)             # the recovery came after it
    for _ in rl.REFUSALS:
        verdict = ledger.admit("Src", at, failed_at=failed_at)
        assert isinstance(verdict, Refuse)
        seen.append(verdict.reason)
        if verdict.reason == rl.HELD:
            held.clear()
        elif verdict.reason == rl.RECOVERED_SINCE:
            failed_at = None
        elif verdict.reason == rl.TOO_SLOW:
            slow.clear()
        elif verdict.reason == rl.SKIP:
            # The 12 h skip has ended; a fresh attempt keeps the cooldown on.
            ledger.record("SRC", Outcome(rl.BUDGET_STOPPED), T0 + timedelta(hours=12, minutes=50))
            at = T0 + timedelta(hours=13)
        elif verdict.reason == rl.COOLDOWN:
            at = T0 + timedelta(hours=14)             # past the 30 min cooldown
    assert seen == list(rl.REFUSALS)
    ledger.release("SRC", ledger.view("SRC").in_flight.token)
    assert isinstance(ledger.admit("SRC", at), Admit)


@pytest.mark.parametrize("outcome, attempted, fails, counted, skipped, recovered", [
    (Outcome(rl.RECOVERED), True, 0, False, False, True),
    (Outcome(rl.FAILED, "HTTP 503"), True, 1, True, False, False),
    (Outcome(rl.BUDGET_STOPPED), True, 1, False, False, False),
    (Outcome(rl.DETERMINISTIC, "AttributeError: x"), True, 1, False, True, False),
    (Outcome(rl.NO_HANDLER, "none"), False, 0, False, True, False),
    (Outcome(rl.OVERRAN, "repair exceeded the 60s per-source cap", counted=True), True, 1, True, False, False),
    (Outcome(rl.OVERRAN, "repair exceeded the 12s per-source cap", counted=False), True, 1, False, False, False),
])
def test_one_outcome_rule_per_kind(ledger, outcome, attempted, fails, counted, skipped, recovered):
    ledger.record("S", outcome, T0)
    view = ledger.view("S")
    assert (view.last_attempt is not None) is attempted
    assert view.consecutive_fails == fails
    assert (view.history.repeated is not None) is counted
    assert (view.history.skip_until is not None) is skipped
    assert (view.history.recovered_at is not None) is recovered


def test_an_unknown_outcome_is_refused(ledger):
    with pytest.raises(ValueError):
        ledger.record("S", Outcome("ok"), T0)


def test_only_the_four_stored_kinds_reach_the_event_store(monkeypatch):
    store = MemoryEventStore(clock=lambda: T0)
    ledger = install_ledger(monkeypatch, store=store)
    ledger.sync("the engine", T0)
    for outcome in (Outcome(rl.BUDGET_STOPPED), Outcome(rl.DETERMINISTIC, "x"), Outcome(rl.NO_HANDLER, "y"),
                    Outcome(rl.BLACKLISTED), Outcome(rl.OVERRAN, "z", counted=False)):
        ledger.record("S", outcome, T0)
    assert store.events == [], "pacing and code-defect skips are process memory, as before"
    for _ in range(3):
        ledger.record("S", Outcome(rl.FAILED, "HTTP 503"), T0)
    ledger.record("S", Outcome(rl.RECOVERED), T0)
    assert [(e.event, e.seq) for e in store.events] == [
        ("repair_failed", 1), ("repair_failed", 2), ("repair_failed", 3), ("long_skip", 4), ("recovered", 5)]
    assert ledger.view("S").history.last_seq == 5


def test_a_dead_claim_is_taken_over_and_a_live_one_is_not(ledger):
    live = ledger.claim("S", T0)
    refused = ledger.claim("s", T0 + timedelta(seconds=5))
    assert isinstance(refused, Refuse) and refused.reason == rl.IN_FLIGHT and refused.age_s == 5.0
    ledger.release("S", live)
    dead = threading.Thread(target=lambda: None)
    dead.start()
    dead.join()
    ledger.claim("S", T0, thread=dead.ident)
    assert isinstance(ledger.claim("S", T0), int), "a claim whose thread has ended is taken over"


@pytest.mark.parametrize("result, exc, kind", [
    (None, hf.NoRetryHandler("none"), rl.NO_HANDLER),
    (None, ValueError("Retry handler catalog identity changed before dispatch"), rl.NO_HANDLER),
    (None, AttributeError("no pull_all"), rl.DETERMINISTIC),
    (None, RuntimeError("HTTP 503"), rl.FAILED),
    ({"status": "skipped", "reason": "in_flight"}, None, None),
    ({"status": "abandoned", "reason": "superseded"}, None, None),
    ({"status": "SKIPPED", "outcome": "SKIPPED", "reason": "missing_api_key", "missing_api_key": "K"},
     None, rl.DETERMINISTIC),
    ({"status": "PARTIAL", "outcome": "PARTIAL", "stopped_by_budget": True}, None, rl.BUDGET_STOPPED),
    ({"status": "SUCCESS", "outcome": "NO_NEW_DATA"}, None, rl.RECOVERED),
    ({"status": "FAILED", "outcome": "FAILED", "outcome_note": "5 of 5"}, None, rl.FAILED),
    ({"status": "SUCCESS", "outcome": "SUCCESS", "rows_inserted": 4}, None, rl.RECOVERED),
])
def test_the_one_outcome_rule_maps_every_retry_result(result, exc, kind):
    outcome = hf.repair_outcome(result, exc)
    assert (outcome.kind if outcome else None) == kind


# ── the three paths ────────────────────────────────────────────────────────


def _engine(sources: list[str], at: datetime = FAILED_AT) -> Any:
    engine = MagicMock()
    conn = engine.connect.return_value.__enter__.return_value
    conn.execute.return_value.fetchall.return_value = [(s, 2, at, "synthetic failure") for s in sources]
    return engine


def _diagnose(source: str) -> dict:
    return hf.diagnose_and_fix_pulls(_engine([source]), False, OperatorState())


def _stale(source: str) -> int:
    return ho._refresh_stale_sources(MagicMock(), OperatorState(), [{"source": source}],
                                     ho.time.monotonic() + 600)


def _repull(source: str) -> dict:
    return hf._execute_hermes_repair_command(f"REPULL:{source}", MagicMock(), {}, OperatorState())


PATHS = {"diagnose": _diagnose, "stale": _stale, "repull": _repull}


def _retry(monkeypatch, fn) -> list[str]:
    calls: list[str] = []

    def retry(name, engine, *, attempt=1, state=None, should_continue=None, deadline_at=None):
        calls.append(name)
        return fn(name)

    monkeypatch.setattr(hf, "_retry_source", retry)
    monkeypatch.setattr(ho, "_retry_source", retry)
    return calls


def _never(monkeypatch) -> None:
    def retry(*_a, **_k):
        pytest.fail("a refused source reached a repair")

    monkeypatch.setattr(hf, "_retry_source", retry)
    monkeypatch.setattr(ho, "_retry_source", retry)


@pytest.mark.parametrize("outcome", [
    Outcome(rl.FAILED, "puller reported FAILED: 5 of 5"),          # x3: the long skip
    Outcome(rl.NO_HANDLER, "No explicit dataset handler"),
    Outcome(rl.DETERMINISTIC, "AttributeError: no pull_all"),
], ids=["long skip", "no handler", "code defect"])
def test_repull_is_refused_on_a_skip_another_path_recorded(monkeypatch, ledger, outcome):
    """Before: REPULL read only the hold and the ordinary cooldown, so the
    LLM could re-pull a source on its long skip (TIINGO, polygon) every
    diagnostics pass."""
    _never(monkeypatch)
    for _ in range(3 if outcome.kind == rl.FAILED else 1):
        ledger.record("SYNTH_DEAD", outcome, datetime.now(timezone.utc) - timedelta(hours=1))
    result = _repull("SYNTH_DEAD")
    assert result["status"] == "skipped" and result["reason"] == rl.SKIP


def test_repull_failures_count_toward_the_long_skip_and_its_checks_mark_recovered(monkeypatch, ledger):
    _retry(monkeypatch, lambda _n: {"status": "FAILED", "outcome": "FAILED", "outcome_note": "5 of 5 failed"})
    for hours in (1, 2, 3):
        moved = T0 + timedelta(hours=hours)
        monkeypatch.setattr(hf, "_utcnow", lambda moved=moved: moved)
        assert _repull("SYNTH_DEAD")["status"] == "failed"
    assert _refusal(ledger, "SYNTH_DEAD", T0 + timedelta(hours=4)) == rl.SKIP
    assert "same failure 3x in a row" in ledger.view("SYNTH_DEAD").history.skip_reason

    calls = _retry(monkeypatch, lambda _n: {"status": "SUCCESS", "outcome": "SUCCESS", "rows_inserted": 3})
    monkeypatch.setattr(hf, "_utcnow", lambda: T0 + timedelta(hours=1))
    assert _repull("SYNTH_OK")["status"] == "ok"
    # The diagnose path sees the REPULL's recovery: the same failure is not repaired again.
    monkeypatch.setattr(hf, "_utcnow", lambda: T0 + timedelta(hours=2))
    result = hf.diagnose_and_fix_pulls(_engine(["SYNTH_OK"], at=T0), False, OperatorState())
    assert calls == ["SYNTH_OK"] and result["retried"] == 0


@pytest.mark.parametrize("path", PATHS, ids=list(PATHS))
@pytest.mark.parametrize("source", ["INSTITUTIONAL_FLOWS", "etf_flows", "smart:etf_flows"])
def test_a_repair_hold_is_honoured_on_every_path(monkeypatch, path, source):
    """etf_flows carries repair_hold_reason: its scheduled run is its only
    repair (GRID #1492). Before: the stale refresh retried it."""
    install_ledger(monkeypatch, holds=rl.held_source_names)
    _never(monkeypatch)
    result = PATHS[path](source)
    if path == "repull":
        assert result == {"cmd": f"REPULL:{source}", "status": "skipped", "reason": rl.HELD,
                          "detail": result["detail"]} and "only" in result["detail"]
    elif path == "stale":
        assert result == 0
    else:
        assert result["retried"] == 0


@pytest.mark.parametrize("path", PATHS, ids=list(PATHS))
def test_a_source_too_slow_for_a_repair_is_refused_on_every_path(monkeypatch, path):
    install_ledger(monkeypatch, slow=lambda s, e: "its scheduled run is its only repair"
                   if rl.source_key(s) == "synth_slow" else None)
    _never(monkeypatch)
    result = PATHS[path]("SYNTH_SLOW")
    if path == "repull":
        assert result["status"] == "skipped" and result["reason"] == rl.TOO_SLOW
    elif path == "stale":
        assert result == 0
    else:
        assert result["skipped_too_slow"] == 1


@pytest.mark.parametrize("path", PATHS, ids=list(PATHS))
def test_a_budget_stop_is_cooldown_only_on_every_path(monkeypatch, ledger, path):
    """Before: the stale refresh counted a budget stop toward the long skip."""
    _retry(monkeypatch, lambda _n: {"status": "PARTIAL", "outcome": "PARTIAL", "stopped_by_budget": True,
                                    "outcome_note": "stopped by budget"})
    PATHS[path]("SYNTH_LONG")
    view = ledger.view("SYNTH_LONG")
    assert view.consecutive_fails == 1 and view.history.repeated is None
    assert _refusal(ledger, "SYNTH_LONG") == rl.COOLDOWN


@pytest.mark.parametrize("path", PATHS, ids=list(PATHS))
@pytest.mark.parametrize("refusal, expected", [
    (None, "SYNTH_KEY is not configured"),
    ("key_source_conflict", "SYNTH_KEY is not usable (key_source_conflict)"),
])
def test_a_missing_key_is_recorded_the_same_on_every_path(monkeypatch, ledger, path, refusal, expected):
    """Before: REPULL recorded only a failed cooldown attempt, and the stale
    refresh dropped the refusal reason."""
    result = {"status": "SKIPPED", "outcome": "SKIPPED", "rows_inserted": 0, "reason": "missing_api_key",
              "missing_api_key": "SYNTH_KEY", "outcome_note": "Missing API key: SYNTH_KEY"}
    if refusal:
        result["key_refusal"] = refusal
    _retry(monkeypatch, lambda _n: dict(result))
    PATHS[path]("SYNTH_KEYED")
    view = ledger.view("SYNTH_KEYED")
    assert view.history.skip_reason == expected and view.consecutive_fails == 1
    assert view.history.repeated is None, "a configuration skip is not a counted failure"


@pytest.mark.parametrize("path", PATHS, ids=list(PATHS))
def test_no_handler_is_recorded_the_same_on_every_path(monkeypatch, ledger, path):
    """Before: the stale refresh kept its own process-lifetime set and REPULL
    recorded nothing. Now every path records the ledger's 12 h skip, with no
    cooldown attempt (nothing ran)."""
    def no_handler(name):
        raise hf.NoRetryHandler("No explicit dataset handler registered for requested source")

    _retry(monkeypatch, no_handler)
    if path == "repull":
        with pytest.raises(hf.NoRetryHandler):
            _repull("SYNTH_ORPHAN")
    else:
        PATHS[path]("SYNTH_ORPHAN")
    view = ledger.view("SYNTH_ORPHAN")
    assert view.history.skip_reason.startswith("no retry handler: ")
    assert view.last_attempt is None
    later = datetime.now(timezone.utc) + timedelta(hours=11)
    assert _refusal(ledger, "SYNTH_ORPHAN", later) == rl.SKIP
    assert _refusal(ledger, "SYNTH_ORPHAN", later + timedelta(hours=2)) is None


@pytest.mark.parametrize("path", PATHS, ids=list(PATHS))
def test_a_cooldown_any_path_records_refuses_every_path(monkeypatch, ledger, path):
    ledger.record("SYNTH_COOL", Outcome(rl.BLACKLISTED), datetime.now(timezone.utc))   # COOLDOWN_SOURCE
    _never(monkeypatch)
    result = PATHS[path]("synth cool")
    if path == "repull":
        assert result["status"] == "cooldown"
    elif path == "stale":
        assert result == 0
    else:
        assert result["skipped_cooldown"] == 1


# ── one key per source ─────────────────────────────────────────────────────


class _Stopping:
    SOURCE_NAME = "Asset Registries"

    def __init__(self) -> None:
        self.ticker_lists: list[Any] = []

    def pull_all(self, ticker_list=None, should_continue=None):
        self.ticker_lists.append(ticker_list)
        if ticker_list is None:
            return {"status": "PARTIAL", "stopped_by_budget": True, "rows_inserted": 1,
                    "tickers_not_attempted": ["B", "C"]}
        return {"status": "SUCCESS", "rows_inserted": 2, "tickers_not_attempted": []}


def test_one_key_for_the_in_flight_claim_backlog_ledger_and_cooldown(monkeypatch, ledger):
    """Before: the in-flight guard and the backlog keyed "Asset Registries" by
    lowercasing only, so another spelling started an overlapping repair and
    did not resume the backlog."""
    puller = _Stopping()
    monkeypatch.setattr(hf, "_resolve_puller", lambda name, engine: (puller, "pull_all", {}))
    monkeypatch.setattr(hf, "_retry_target_matches", lambda name, p: True)
    engine = MagicMock()
    state = OperatorState()

    owner = ledger.claim("asset_registries", T0)
    assert hf._retry_source("Asset Registries", engine, state=state)["reason"] == "in_flight"
    ledger.release("asset-registries", owner)

    first = hf._retry_source("Asset Registries", engine, state=state)
    assert first["stopped_by_budget"] is True
    assert state.repair_backlog == {"asset_registries": ["B", "C"]}
    hf.settle_repair("Asset Registries", first)
    assert _refusal(ledger, "ASSET-REGISTRIES") == rl.COOLDOWN
    hf._retry_source("asset-registries", engine, state=state)
    assert puller.ticker_lists == [None, ["B", "C"]], "the other spelling resumes the backlog"
    assert state.repair_backlog == {}
    assert ledger.sources() == ["asset_registries"]


def test_a_snapshot_backlog_written_under_the_old_key_is_read_under_the_new_one():
    from scripts.hermes_health import _repair_key

    assert _repair_key("asset registries") == _repair_key("Asset-Registries") == "asset_registries"


def test_reports_list_the_sources_the_ledger_is_pacing(monkeypatch, ledger):
    now = datetime.now(timezone.utc)
    ledger.record("SYNTH_COOL", Outcome(rl.BUDGET_STOPPED), now)
    ledger.record("SYNTH_BLACK", Outcome(rl.BLACKLISTED), now)
    report = OperatorState().to_dict()
    assert {"synth_cool", "synth_black"} <= set(report["sources_in_cooldown"])
    assert [b["source"] for b in report["sources_blacklisted"]] == ["synth_black"]


# ── fill_data_gaps ─────────────────────────────────────────────────────────


def test_fill_data_gaps_is_gone():
    """Q7: no caller but its own tests; its own cooldown and outcome rules
    were a fourth copy."""
    import inspect

    assert not hasattr(hf, "fill_data_gaps")
    assert not hasattr(ho, "fill_data_gaps")
    assert "fill_data_gaps" not in inspect.getsource(ho)


def test_a_stale_refresh_that_overlaps_a_running_repair_is_refused_before_it_takes_a_slot(monkeypatch, ledger):
    owner = ledger.claim("SYNTH_BUSY", datetime.now(timezone.utc))
    calls = _retry(monkeypatch, lambda _n: {"status": "SUCCESS", "outcome": "SUCCESS", "rows_inserted": 1})
    stale = [{"source": "SYNTH_BUSY"}] + [{"source": f"SYNTH_{n}"} for n in range(15)]
    assert ho._refresh_stale_sources(MagicMock(), OperatorState(), stale, ho.time.monotonic() + 600) == 15
    assert "SYNTH_BUSY" not in calls and len(calls) == 15
    ledger.release("SYNTH_BUSY", owner)


def test_sync_binds_the_engine_the_too_slow_rule_reads(monkeypatch):
    engines: list[Any] = []
    ledger = install_ledger(monkeypatch, slow=lambda s, e: engines.append(e) or None)
    ledger.admit("S", T0)
    assert engines == [], "no engine bound yet: the rule is not asked"
    hf._sync_repair_store("the engine", SimpleNamespace())
    ledger.admit("S", T0)
    assert engines == ["the engine"]
