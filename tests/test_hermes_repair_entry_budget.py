"""Call-entry deadline/ownership regression, on the real module.

The real ``diagnose_and_fix_pulls`` with a fresh in-memory repair ledger
(tests/hermes_ledger_support.py), a hand-moved monotonic clock, synthetic
failed-pull rows, a synthetic REASON-tier client and a recording
``_retry_source``. No live connection, provider or pipeline runs. (Before
slice B this file compiled the function and its helpers out of the source
into a namespace of stand-ins.)
"""
from __future__ import annotations

from datetime import datetime, timezone
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scripts import hermes_fixers as hf
from tests.hermes_ledger_support import install_ledger, reset_fixers_memory


def _exercise(monkeypatch, *, query_seconds=0, diagnosis_seconds=0,
              supersede_in_diagnosis=False, dry_run=False,
              expire_in_first_pull=False, supersede_in_query=False,
              diagnosis_raises=False):
    reset_fixers_memory(monkeypatch)
    ledger = install_ledger(monkeypatch)
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(hf, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(hf, "log_issue", MagicMock())
    monkeypatch.setattr(hf, "resolve_source_issues", MagicMock(return_value=0))
    rows = [(name, 1, datetime(2026, 10, 28, tzinfo=timezone.utc), "synthetic timeout")
            for name in ("Synthetic_A", "Synthetic_B")]
    engine = MagicMock()
    conn = engine.connect.return_value.__enter__.return_value

    def execute(statement, *a, **k):
        if "to_regclass" in str(statement):                 # the pull_log probe
            return SimpleNamespace(scalar=lambda: True)
        clock.now += query_seconds
        if supersede_in_query:
            hf._next_diagnostics_token()
        return SimpleNamespace(fetchall=lambda: rows)

    conn.execute.side_effect = execute
    client = MagicMock()

    def chat(**kwargs):
        clock.now += diagnosis_seconds
        if diagnosis_raises:
            raise RuntimeError("synthetic diagnosis failure")
        if supersede_in_diagnosis:
            hf._next_diagnostics_token()
        return "Synthetic_A: RETRY - synthetic"

    client.chat.side_effect = chat
    router = ModuleType("llm.router")
    router.get_llm = MagicMock(return_value=client)
    router.Tier = SimpleNamespace(REASON="synthetic")
    monkeypatch.setitem(__import__("sys").modules, "llm.router", router)
    pulls = []

    def retry(name, engine, *, attempt, state, should_continue, deadline_at=None):
        pulls.append((name, should_continue()))
        if expire_in_first_pull:
            clock.now = 181
            pulls.append(("AFTER_EXPIRY_CALLBACK", should_continue()))
        return {"outcome": "NO_NEW_DATA"}

    monkeypatch.setattr(hf, "_retry_source", retry)
    state = SimpleNamespace(cooldowns=MagicMock(), cycle_count=1)
    token_before = hf._DIAGNOSTICS_TOKEN
    result = hf.diagnose_and_fix_pulls(engine, hermes_available=True, state=state, dry_run=dry_run)
    return result, pulls, client, ledger, hf._DIAGNOSTICS_TOKEN - token_before


def _recorded(ledger) -> list[str]:
    """Sources with an outcome recorded in the ledger (an attempt or a skip)."""
    return [key for key in ledger.sources()
            if ledger.view(key).last_attempt is not None or ledger.view(key).history.skip_until]


@pytest.mark.parametrize("query_seconds,diagnosis_seconds", [(181, 0), (0, 241), (120, 61)])
def test_expired_call_never_starts_a_source_repair(monkeypatch, query_seconds, diagnosis_seconds):
    result, pulls, client, ledger, _tokens = _exercise(
        monkeypatch, query_seconds=query_seconds, diagnosis_seconds=diagnosis_seconds)
    assert pulls == []
    assert result["skipped_actions"] == ["Synthetic_A", "Synthetic_B"]
    assert _recorded(ledger) == []
    hf.log_issue.assert_not_called()
    hf.resolve_source_issues.assert_not_called()
    if query_seconds >= 180:
        client.chat.assert_not_called()


@pytest.mark.parametrize("where", ["query", "diagnosis"])
def test_older_slow_call_cannot_reclaim_newer_diagnostics_ownership(monkeypatch, where):
    result, pulls, client, ledger, tokens = _exercise(
        monkeypatch, supersede_in_query=where == "query",
        supersede_in_diagnosis=where == "diagnosis")
    assert pulls == []
    assert result["skipped_actions"] == ["Synthetic_A", "Synthetic_B"]
    assert _recorded(ledger) == []
    assert tokens == 2


def test_timely_query_and_diagnosis_keep_normal_repair_checks(monkeypatch):
    result, pulls, client, ledger, _tokens = _exercise(
        monkeypatch, query_seconds=20, diagnosis_seconds=30)
    assert pulls == [("Synthetic_A", True), ("Synthetic_B", True)]
    assert result["retried"] == 2
    assert result["fixed"] == 0  # unchanged checks are not fresh materialization
    assert _recorded(ledger) == ["synthetic_a", "synthetic_b"]


def test_inflight_callback_and_next_source_use_original_deadline(monkeypatch):
    result, pulls, client, ledger, _tokens = _exercise(
        monkeypatch, diagnosis_seconds=30, expire_in_first_pull=True)
    assert pulls == [("Synthetic_A", True), ("AFTER_EXPIRY_CALLBACK", False)]
    assert result["skipped_actions"] == ["Synthetic_B"]


def test_dry_run_does_not_take_diagnostics_ownership_or_dispatch(monkeypatch):
    result, pulls, client, ledger, tokens = _exercise(monkeypatch, dry_run=True)
    assert tokens == 0
    assert pulls == []
    assert _recorded(ledger) == []


def test_failed_slow_diagnosis_does_not_restart_repair_budget(monkeypatch):
    result, pulls, client, ledger, _tokens = _exercise(
        monkeypatch, diagnosis_seconds=241, diagnosis_raises=True)
    assert pulls == []
    assert result["skipped_actions"] == ["Synthetic_A", "Synthetic_B"]
    assert _recorded(ledger) == []
