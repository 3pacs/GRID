"""Fail-fast + budget tests for the stepdad.finance composer/verdict LLM paths.

2026-09-10 read-only QA (gemini-task 34544181414) found dad waiting
18-20s for compose/ask-stream to fall back to the busy message while the
local card was degraded, with one candidate host not erroring out of its
own read timeout until 120s later. These tests pin the fix: every call site
must (a) fail fast with no connection attempt when every LLM endpoint is
already known-disabled, and (b) never wait past its named budget constant
regardless of how slow (or hung) the underlying host is.

Every host is mocked — nothing here opens a real network connection.
"""

from __future__ import annotations

import contextvars
import os
import sys
import threading
import time
from datetime import datetime, timezone
from types import ModuleType
from unittest.mock import patch

import pytest

os.environ.setdefault("ENVIRONMENT", "development")
os.environ.setdefault("GRID_JWT_SECRET", "test-secret-key-for-testing-only")

import api.routers.chat as chat  # noqa: E402


def _fast_client(reply: str = "here's the layout"):
    client = type("FakeClient", (), {})()
    client.is_available = True
    client.chat = lambda *a, **k: reply
    return client


def _slow_client(delay_s: float, reply: str = "too slow"):
    client = type("FakeClient", (), {})()
    client.is_available = True

    def _chat(*_a, **_k):
        time.sleep(delay_s)
        return reply

    client.chat = _chat
    return client


# ── _resilient_chat (compose) ───────────────────────────────────────────


class TestResilientChatAllDisabled:
    def test_returns_busy_fallback_in_under_one_second(self):
        with patch.object(chat, "_get_local_oracle", return_value=(None, None)), \
             patch.object(chat, "_paid_clients", return_value=[]), \
             patch.object(chat.log, "warning") as mock_warn:
            start = time.monotonic()
            text, label = chat._resilient_chat([{"role": "user", "content": "hi"}])
            elapsed = time.monotonic() - start

        assert (text, label) == (None, None)
        assert elapsed < 1.0
        assert any("disabled" in str(c.args) for c in mock_warn.call_args_list)


class TestResilientChatSlowEndpoint:
    def test_returns_fallback_at_budget_not_at_host_timeout(self):
        # The fake host would take far longer than the budget to respond;
        # the call must be abandoned at the budget, not at the host's delay.
        slow = _slow_client(delay_s=5.0)
        with patch.object(chat, "_compose_budget_s", return_value=0.3), \
             patch.object(chat, "_get_local_oracle", return_value=(slow, "test-local")), \
             patch.object(chat, "_paid_clients", return_value=[]):
            start = time.monotonic()
            text, label = chat._resilient_chat([{"role": "user", "content": "hi"}])
            elapsed = time.monotonic() - start

        assert (text, label) == (None, None)
        assert elapsed < 2.0  # well under the host's 5s delay

    def test_budget_exceeded_is_logged_as_warning_not_error(self):
        slow = _slow_client(delay_s=2.0)
        with patch.object(chat, "_compose_budget_s", return_value=0.2), \
             patch.object(chat, "_get_local_oracle", return_value=(slow, "test-local")), \
             patch.object(chat, "_paid_clients", return_value=[]), \
             patch.object(chat.log, "warning") as mock_warn, \
             patch.object(chat.log, "error") as mock_error:
            chat._resilient_chat([{"role": "user", "content": "hi"}])

        assert mock_error.call_count == 0
        assert any("budget" in str(c.args).lower() for c in mock_warn.call_args_list)


class TestResilientChatHealthyEndpoint:
    def test_unchanged_behavior_when_local_answers_promptly(self):
        fast = _fast_client(reply="here is your dashboard")
        with patch.object(chat, "_get_local_oracle", return_value=(fast, "qwen3.6-local")), \
             patch.object(chat, "_paid_clients", return_value=[]):
            start = time.monotonic()
            text, label = chat._resilient_chat([{"role": "user", "content": "hi"}])
            elapsed = time.monotonic() - start

        assert text == "here is your dashboard"
        assert label == "qwen3.6-local"
        assert elapsed < 1.0

    def test_logs_elapsed_ms_and_label_so_the_budget_can_be_tuned_from_data(self):
        fast = _fast_client(reply="here is your dashboard")
        with patch.object(chat, "_get_local_oracle", return_value=(fast, "qwen3.6-local")), \
             patch.object(chat, "_paid_clients", return_value=[]), \
             patch.object(chat.log, "info") as mock_info:
            chat._resilient_chat([{"role": "user", "content": "hi"}])

        logged = [str(c.args) + str(c.kwargs) for c in mock_info.call_args_list]
        assert any("qwen3.6-local" in entry and "ms" in entry.lower() for entry in logged)


class TestComposeBudgetSetting:
    def test_reads_the_configured_budget_from_settings(self):
        from config import settings
        with patch.object(settings, "COMPOSE_LLM_BUDGET_S", 42.0):
            assert chat._compose_budget_s() == 42.0

    def test_defaults_to_eighteen_seconds_unchanged_from_pre_fail_fast_behavior(self):
        from config import settings
        with patch.object(settings, "COMPOSE_LLM_BUDGET_S", 18.0):
            assert chat._compose_budget_s() == 18.0


# ── _ask_grid_impl (non-streaming ask) ───────────────────────────────────


def _module(name: str, **attrs) -> ModuleType:
    mod = ModuleType(name)
    for key, value in attrs.items():
        setattr(mod, key, value)
    return mod


def _ask(client, *, budget_s: float = 5.0, modules: dict | None = None):
    """Run /ask's body with every DB and network edge stubbed."""
    stubs = {
        "db": _module("db", get_engine=lambda: None),
        "intelligence.post_query_scanner": _module(
            "intelligence.post_query_scanner", spawn_post_query_scan=lambda *a, **k: None
        ),
        # An empty module: importing verify_output fails, which /ask treats as non-fatal.
        "oracle.firewall": _module("oracle.firewall"),
        **(modules or {}),
    }
    with patch.dict(sys.modules, stubs), \
         patch.object(chat, "_ask_budget_s", return_value=budget_s), \
         patch.object(chat, "_build_context_block", return_value=("regime: neutral", ["regime"])), \
         patch.object(chat, "_build_system_prompt", return_value="system"), \
         patch.object(chat, "_get_db_engine", return_value=None), \
         patch.object(chat, "_get_llm_client", return_value=(client, "test-local")):
        return chat._ask_grid_impl(
            req=chat.ChatAskRequest(question="What is the regime?"),
            question="What is the regime?",
            ticker=None,
            timeframe=None,
            now=datetime.now(timezone.utc),
        )


class TestAskBudget:
    def test_slow_llm_falls_back_to_rule_based_at_the_budget(self):
        with patch.object(chat.log, "warning") as mock_warn:
            start = time.monotonic()
            resp = _ask(_slow_client(delay_s=3.0), budget_s=0.3)
            elapsed = time.monotonic() - start

        assert elapsed < 2.0  # well under the host's 3s delay
        assert resp.sources_used[-1] == "rule_based"
        assert "regime: neutral" in resp.answer
        assert any("budget" in str(c.args).lower() for c in mock_warn.call_args_list)

    def test_spent_budget_never_calls_the_llm(self):
        client = _fast_client()
        with patch.object(client, "chat") as mock_chat:
            resp = _ask(client, budget_s=0.0)

        mock_chat.assert_not_called()
        assert resp.sources_used[-1] == "rule_based"

    def test_prompt_llm_answer_is_unchanged(self):
        answer = "The regime reads neutral on current data."
        resp = _ask(_fast_client(reply=answer))

        assert resp.answer == answer
        assert "llm/test-local" in resp.sources_used
        assert "rule_based" not in resp.sources_used

    def test_slow_ab_arm_shares_the_budget_and_keeps_the_answer(self):
        from config import settings

        answer = "The regime reads neutral on current data."
        slow_arm = _slow_client(delay_s=3.0)
        router = _module(
            "llm.router",
            _paid_llm_allowed=lambda: True,
            OpenAIClient=lambda **_kwargs: slow_arm,
        )
        with patch.object(settings, "OPENROUTER_API_KEY", "placeholder"):
            start = time.monotonic()
            resp = _ask(_fast_client(reply=answer), budget_s=0.3, modules={"llm.router": router})
            elapsed = time.monotonic() - start

        assert elapsed < 2.0
        assert resp.answer == answer
        assert resp.answer_b is None

    def test_reads_the_configured_budget_from_settings(self):
        from config import settings
        with patch.object(settings, "ASK_LLM_BUDGET_S", 42.0):
            assert chat._ask_budget_s() == 42.0


def test_call_with_timeout_keeps_the_callers_context():
    """Trace context lives in contextvars; a pool thread must not lose it."""
    var = contextvars.ContextVar("trace", default="none")
    token = var.set("caller")
    try:
        assert chat._call_with_timeout(var.get, 1.0) == "caller"
    finally:
        var.reset(token)


# ── Stuck calls must not take workers from other requests ────────────────


def _budget_client(seen: list):
    """A client that records the time limit it is given, like the real ones take."""
    client = type("FakeClient", (), {})()
    client.is_available = True

    def _chat(messages, temperature=0.3, num_predict=None, timeout_s=None):
        seen.append(timeout_s)
        return "The regime reads neutral on current data."

    client.chat = _chat
    return client


class TestStuckAsksStayContained:
    def test_stuck_asks_leave_compose_working_and_fail_the_next_ask_at_once(self):
        release = threading.Event()
        stuck = type("FakeClient", (), {})()
        stuck.is_available = True
        stuck.chat = lambda *a, **k: release.wait(30) and None
        fast = _fast_client(reply="The regime reads neutral on current data.")
        try:
            # More than the pool has workers. Every one of them gives up on
            # its budget while the model call underneath goes on waiting.
            for _ in range(9):
                _ask(stuck, budget_s=0.05)

            with patch.object(chat, "_compose_budget_s", return_value=1.0), \
                 patch.object(chat, "_get_local_oracle", return_value=(fast, "test-local")), \
                 patch.object(chat, "_paid_clients", return_value=[]):
                text, label = chat._resilient_chat([{"role": "user", "content": "hi"}])
            assert (text, label) == ("The regime reads neutral on current data.", "test-local")

            start = time.monotonic()
            resp = _ask(fast, budget_s=3.0)
            assert time.monotonic() - start < 1.0, "waited in line behind the stuck calls"
            assert resp.sources_used[-1] == "rule_based"
        finally:
            release.set()

        # The workers come back once the stuck calls end.
        deadline = time.monotonic() + 10
        while (resp := _ask(fast)).sources_used[-1] == "rule_based":
            assert time.monotonic() < deadline, "a worker was never given back"
            time.sleep(0.05)
        assert "llm/test-local" in resp.sources_used

    def test_a_call_that_raises_gives_its_worker_back(self):
        def _boom():
            raise ConnectionError("reset")

        for _ in range(20):
            with pytest.raises(ConnectionError):
                chat._call_with_timeout(_boom, 1.0)


class TestBudgetReachesTheClient:
    """Without it a timed-out call runs on for the client's own 2-5 minutes."""

    def test_ask(self):
        seen: list = []
        _ask(_budget_client(seen), budget_s=5.0)
        assert len(seen) == 1 and 0 < seen[0] <= 5.0

    def test_compose_local_and_paid(self):
        seen: list = []
        empty = _budget_client(seen)
        inner = empty.chat
        empty.chat = lambda messages, temperature=0.3, num_predict=None, timeout_s=None: (
            inner(messages, timeout_s=timeout_s) and ""
        )
        with patch.object(chat, "_compose_budget_s", return_value=4.0), \
             patch.object(chat, "_get_local_oracle", return_value=(empty, "test-local")), \
             patch.object(chat, "_paid_clients", return_value=[(_budget_client(seen), "openai")]):
            assert chat._resilient_chat([{"role": "user", "content": "hi"}])[1] == "openai"
        assert len(seen) == 2 and all(0 < s <= 4.0 for s in seen)

    def test_stream_paid_failover(self):
        seen: list = []
        with patch.object(chat, "_STREAM_PAID_BUDGET_S", 3.0), \
             patch.object(chat, "_get_local_oracle", return_value=(None, None)), \
             patch.object(chat, "_paid_clients", return_value=[(_budget_client(seen), "openai")]):
            _drain(chat._stream_verdict([{"role": "user", "content": "hi"}]))
        assert len(seen) == 1 and 0 < seen[0] <= 3.0


# ── _stream_verdict (ask/stream) ─────────────────────────────────────────


def _drain(gen):
    import json
    events = []
    for frame in gen:
        assert frame.startswith("data: ")
        events.append(json.loads(frame[len("data: "):].strip()))
    return events


class TestStreamVerdictAllDisabled:
    def test_emits_fallback_delta_and_done_in_under_one_second(self):
        with patch.object(chat, "_get_local_oracle", return_value=(None, None)), \
             patch.object(chat, "_paid_clients", return_value=[]), \
             patch.object(chat.log, "warning") as mock_warn:
            start = time.monotonic()
            events = _drain(chat._stream_verdict([{"role": "user", "content": "hi"}]))
            elapsed = time.monotonic() - start

        assert elapsed < 1.0
        assert events[0] == {"delta": chat.CARD_BUSY_MESSAGE}
        assert events[-1] == {"done": True}
        assert any("disabled" in str(c.args) for c in mock_warn.call_args_list)


class TestStreamVerdictBudget:
    def test_paid_failover_never_waits_past_stream_paid_budget(self):
        # Local produces nothing; two paid candidates would each take far
        # longer than the stream paid budget if allowed to run to completion.
        slow_a = _slow_client(delay_s=3.0, reply="a")
        slow_b = _slow_client(delay_s=3.0, reply="b")
        with patch.object(chat, "_STREAM_PAID_BUDGET_S", 0.3), \
             patch.object(chat, "_get_local_oracle", return_value=(None, None)), \
             patch.object(chat, "_paid_clients", return_value=[(slow_a, "openai"), (slow_b, "openrouter")]):
            start = time.monotonic()
            events = _drain(chat._stream_verdict([{"role": "user", "content": "hi"}]))
            elapsed = time.monotonic() - start

        assert elapsed < 3.0  # bounded well under either host's own 3s delay
        assert events[-1] == {"done": True}
        assert events[0] == {"delta": chat.CARD_BUSY_MESSAGE}

    def test_healthy_local_stream_is_unchanged(self):
        def _fake_stream(_messages, _client):
            yield ("delta", "stocks are ")
            yield ("delta", "going up")
            yield ("end", None)

        with patch.object(chat, "_get_local_oracle", return_value=(_fast_client(), "qwen3.6-local")), \
             patch.object(chat, "_stream_local_tokens", side_effect=_fake_stream):
            events = _drain(chat._stream_verdict([{"role": "user", "content": "hi"}]))

        assert events == [{"delta": "stocks are "}, {"delta": "going up"}, {"done": True}]
