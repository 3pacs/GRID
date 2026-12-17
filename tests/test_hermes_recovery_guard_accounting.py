"""The stale refresh's retry guards and outcomes, through the repair ledger.

The real ``hermes_operator._refresh_stale_sources`` (step 2b of a cycle) and
the real ``hermes_fixers._retry_source``; pullers and the engine are fakes,
and the ledger is a fresh in-memory one (tests/hermes_ledger_support.py).
fill_data_gaps, the other reader these cases once covered, is deleted
(slice B, PR 1): nothing but its tests called it.
"""
import threading
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scripts import hermes_fixers as hf, hermes_operator as ho
from scripts.hermes_repair_ledger import COOLDOWN, Admit, Outcome, Refuse
from tests.hermes_ledger_support import in_flight, install_ledger

SOURCE = "guard_accounting"


@pytest.fixture
def setup(monkeypatch):
    ledger = install_ledger(monkeypatch)
    state = SimpleNamespace(cooldowns=MagicMock(), current_step="prior",
                            repair_backlog={}, repair_last_check={}, repair_uncovered={})
    state.cooldowns.can_retry.side_effect = AssertionError("source pacing is the ledger's")
    state.cooldowns.record_attempt.side_effect = AssertionError("source pacing is the ledger's")
    monkeypatch.setattr(ho, "_STALE_NOT_ACTIONABLE_LOGGED", set())
    return ledger, state, MagicMock()


def _refresh(state, engine, stale_sources=None, deadline=None):
    return ho._refresh_stale_sources(
        engine, state, [{"source": SOURCE}] if stale_sources is None else stale_sources,
        ho.time.monotonic() + 600 if deadline is None else deadline,
    )


def _attempts(ledger, source=SOURCE):
    view = ledger.view(source)
    return (view.last_attempt is not None, view.consecutive_fails) if view else (False, 0)


@pytest.mark.parametrize("mode", ["in_flight", "superseded"])
def test_real_guard_does_not_change_cooldowns_or_claim_recovery(monkeypatch, setup, mode):
    ledger, state, engine = setup
    if mode == "in_flight":
        owner = ledger.claim(SOURCE, datetime.now(timezone.utc), thread=threading.get_ident())
        monkeypatch.setattr(hf, "_resolve_puller", lambda *_a: pytest.fail("live retry constructed a puller"))
    else:
        holder: dict = {}

        class Superseded:
            SOURCE_NAME = SOURCE

            def pull(self):
                # Another worker takes the claim over while this pull runs.
                token = ledger.view(SOURCE).in_flight.token
                ledger.release(SOURCE, token)
                holder["owner"] = ledger.claim(SOURCE, datetime.now(timezone.utc),
                                               thread=threading.get_ident())
                return {"status": "SUCCESS", "rows_inserted": 6}
        monkeypatch.setattr(hf, "_resolve_puller", lambda *_a: (Superseded(), "pull", {}))

    assert _refresh(state, engine) == 0
    assert _attempts(ledger) == (False, 0)            # no outcome recorded
    if mode == "in_flight":
        assert ledger.owns(SOURCE, owner)            # the live owner's claim stays
    else:
        assert ledger.owns(SOURCE, holder["owner"])
    engine.begin.assert_not_called()                 # nor any catalogue publication


@pytest.mark.parametrize("outcome, rows, recovered, success", [
    ("SUCCESS", 6, True, True),
    ("SUCCESS", 0, False, True),
    ("SUCCESS", None, False, False),
    ("PARTIAL", None, False, False),
    ("FAILED", 0, False, False),
])
def test_completed_retry_keeps_true_recovery_cadence_and_failure_accounting(
        monkeypatch, setup, outcome, rows, recovered, success):
    ledger, state, engine = setup

    class Completed:
        SOURCE_NAME = SOURCE

        def pull(self):
            return {"status": outcome, "rows_inserted": rows}
    monkeypatch.setattr(hf, "_resolve_puller", lambda *_a: (Completed(), "pull", {}))

    assert _refresh(state, engine) == (1 if recovered else 0)
    view = ledger.view(SOURCE)
    assert view.last_attempt is not None
    assert view.consecutive_fails == (0 if success else 1)
    # A completed check is a recovery; a failure counts toward the long skip.
    assert (view.history.recovered_at is not None) is success
    assert (view.history.repeated is not None) is (not success)
    assert not in_flight(SOURCE)
    assert engine.begin.call_count == int(recovered)
    # The next cycle is refused by the ledger's cooldown, on every path.
    verdict = ledger.admit(SOURCE, datetime.now(timezone.utc))
    assert isinstance(verdict, Refuse) and verdict.reason == COOLDOWN


def test_stale_reader_admits_nothing_at_original_cycle_deadline(monkeypatch, setup):
    ledger, state, engine = setup
    retry = MagicMock(side_effect=AssertionError("retry admitted after original deadline"))
    monkeypatch.setattr(ho, "_retry_source", retry)
    assert _refresh(state, engine, deadline=ho.time.monotonic()) == 0
    retry.assert_not_called()
    assert ledger.view(SOURCE) is None
    engine.begin.assert_not_called()


def test_stale_reader_forwards_original_deadline_and_withholds_late_recovery(monkeypatch, setup):
    ledger, state, engine = setup
    clock = [100.0]
    monkeypatch.setattr(ho, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    state.repair_backlog[SOURCE] = ["SYNTHETIC_PENDING"]
    callbacks = []
    deadline = 100.0 + ho.CYCLE_TIMEOUT_SECONDS

    class Late:
        SOURCE_NAME = SOURCE

        def pull(self, should_continue):
            callbacks.append(should_continue())
            clock[0] = deadline
            callbacks.append(should_continue())
            return {"status": "SUCCESS", "rows_inserted": 6}
    resolve = MagicMock(return_value=(Late(), "pull", {}))
    monkeypatch.setattr(hf, "_resolve_puller", resolve)
    assert _refresh(state, engine, [{"source": SOURCE}, {"source": "later_source"}], deadline) == 0
    assert callbacks == [True, False]
    resolve.assert_called_once()
    assert ledger.view(SOURCE).last_attempt is None   # abandoned: no outcome
    assert state.repair_backlog[SOURCE] == ["SYNTHETIC_PENDING"]
    assert not in_flight(SOURCE)
    engine.begin.assert_not_called()


def test_stale_reader_keeps_fifteen_invocation_limit_for_nonrecovery(monkeypatch, setup):
    ledger, state, engine = setup
    retry = MagicMock(return_value={"status": "skipped", "reason": "in_flight"})
    monkeypatch.setattr(ho, "_retry_source", retry)
    sources = [{"source": f"{SOURCE}_{index}"} for index in range(20)]
    assert _refresh(state, engine, sources) == 0
    assert retry.call_count == 15
    assert [call.args[0] for call in retry.call_args_list] == [row["source"] for row in sources[:15]]
    assert all(call.kwargs["attempt"] == 1 and callable(call.kwargs["should_continue"])
               for call in retry.call_args_list)
    assert all(ledger.view(row["source"]) is None for row in sources)
    engine.begin.assert_not_called()


def test_stale_reader_cooling_prefix_does_not_consume_admitted_slots(monkeypatch, setup):
    ledger, state, engine = setup
    now = datetime.now(timezone.utc)
    sources = [{"source": f"cooling_{index}"} for index in range(15)] + [{"source": SOURCE}]
    for row in sources[:15]:
        ledger.record(row["source"], Outcome("budget_stopped"), now)
    retry = MagicMock(return_value={"status": "skipped", "reason": "in_flight"})
    monkeypatch.setattr(ho, "_retry_source", retry)
    assert _refresh(state, engine, sources) == 0
    retry.assert_called_once()
    assert retry.call_args.args[0] == SOURCE
    engine.begin.assert_not_called()


def test_stale_block_gives_slots_to_configured_sources_only(monkeypatch, setup):
    """2026-11-04: entries health marks ``not_configured`` (no key/token/SDK
    on the latest pull_log row) must not take one of the 15 refresh slots;
    a payload without the field behaves exactly as before."""
    ledger, state, engine = setup
    pulled = []

    class Completed:
        SOURCE_NAME = SOURCE

        def pull(self):
            pulled.append(SOURCE)
            return {"status": "SUCCESS", "rows_inserted": 6}

    def resolve(name, *_a):
        if name != SOURCE:
            pytest.fail(f"not-configured source {name} reached a retry")
        return Completed(), "pull", {}

    monkeypatch.setattr(hf, "_resolve_puller", resolve)
    stale = [{"source": f"UNSET_{i}", "not_configured": True} for i in range(20)]
    stale.append({"source": SOURCE})
    assert _refresh(state, engine, stale) == 1
    assert pulled == [SOURCE]
    assert isinstance(ledger.admit(SOURCE, datetime(2099, 1, 1, tzinfo=timezone.utc)), Admit)
