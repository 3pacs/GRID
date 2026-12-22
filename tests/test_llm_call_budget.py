"""``chat(timeout_s=...)``: a caller's budget ends the HTTP request itself.

api/routers/chat.py gives up on a model after 18-90 s, but the request
underneath ran on for the client's own 120-300 s, holding a pool worker and
the model server's slot for an answer nobody would read. Local HTTP only.
"""

from __future__ import annotations

import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from requests.exceptions import ConnectTimeout, ReadTimeout

import llamacpp.client as lc
from llm.router import AnthropicClient, GeminiClient, HuggingFaceClient, OpenAIClient
from ollama.client import OllamaClient

_MESSAGES = [{"role": "user", "content": "hi"}]


@pytest.fixture(autouse=True)
def _clean_endpoint_state():
    tables = (lc._ENDPOINT_BACKOFF_UNTIL, lc._PROBE_FAILED_UNTIL, lc._CTX_SIZE_BY_URL, lc._UNANSWERED_WAIT)
    for table in tables:
        table.clear()
    yield
    for table in tables:
        table.clear()


@pytest.fixture
def stalled_server():
    """A model server that is healthy and accepts chats but never answers one."""
    release = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # /health and /props
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        def do_POST(self):
            release.wait(30)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    release.set()
    server.shutdown()
    server.server_close()


def _llama(url: str, timeout: float) -> lc.LlamaCppClient:
    client = lc.LlamaCppClient(base_url=url, timeout=timeout)
    assert client.is_available
    return client


def test_the_request_ends_with_the_callers_budget(stalled_server):
    client = _llama(stalled_server, timeout=20)
    start = time.monotonic()
    assert client.chat(_MESSAGES, timeout_s=0.3) is None
    assert time.monotonic() - start < 5.0
    # One short wait is no evidence against the endpoint.
    assert client.is_available
    assert stalled_server not in lc._ENDPOINT_BACKOFF_UNTIL


def test_a_hung_endpoint_still_backs_off_once_the_short_waits_add_up(stalled_server):
    client = _llama(stalled_server, timeout=0.9)
    waits = 0
    while client.is_available and waits < 10:
        assert client.chat(_MESSAGES, timeout_s=0.25) is None
        waits += 1
    assert 2 <= waits <= 4
    assert stalled_server in lc._ENDPOINT_BACKOFF_UNTIL


def test_overlapping_waits_count_once_and_an_answer_clears_them(monkeypatch):
    client = object.__new__(lc.LlamaCppClient)
    client.base_url = client._backoff_key = "http://model"
    client.timeout = 100.0
    client.is_available = True
    clock = [1000.0]
    monkeypatch.setattr(lc.time, "monotonic", lambda: clock[0])

    clock[0] = 1090.0
    for _ in range(8):  # eight callers waited for the same 90 s
        client._note_budget_timeout(1000.0)
    assert client.is_available
    assert lc._UNANSWERED_WAIT["http://model"] == (90.0, 1090.0)

    clock[0] = 1101.0
    client._note_budget_timeout(1083.0)
    assert not client.is_available
    assert lc._UNANSWERED_WAIT["http://model"] == (0.0, 1101.0)


def test_an_answer_clears_the_waits_for_calls_already_waiting_too(monkeypatch, stalled_server):
    client = _llama(stalled_server, timeout=20)
    started = time.monotonic()
    client.chat(_MESSAGES, timeout_s=0.2)
    assert lc._UNANSWERED_WAIT[stalled_server][0] > 0

    class _Ok:
        status_code = 200

        def json(self):
            return {"choices": [{"message": {"content": "OK"}, "finish_reason": "stop"}]}

    monkeypatch.setattr(lc.requests, "post", lambda *a, **k: _Ok())
    assert client.chat(_MESSAGES, timeout_s=5) == "OK"
    waited, answered_at = lc._UNANSWERED_WAIT[stalled_server]
    assert waited == 0.0

    # A call that began before the answer is cut off 10 s after it: only
    # those 10 s went unanswered, not the time before the answer.
    monkeypatch.setattr(lc.time, "monotonic", lambda: answered_at + 10.0)
    client._note_budget_timeout(started - 80.0)
    assert lc._UNANSWERED_WAIT[stalled_server][0] == pytest.approx(10.0)
    assert client.is_available


@pytest.mark.parametrize(
    ("error", "timeout_s"),
    [
        (ReadTimeout("read"), None),  # the client's own timeout ran out
        (ReadTimeout("read"), 60.0),  # so it did here: the budget was longer
        (ConnectTimeout("connect"), 5.0),  # nobody there, whatever the budget
    ],
)
def test_other_failures_back_off_at_once_as_before(monkeypatch, stalled_server, error, timeout_s):
    client = _llama(stalled_server, timeout=20)

    def _post(*args, **kwargs):
        raise error

    monkeypatch.setattr(lc.requests, "post", _post)
    assert client.chat(_MESSAGES, timeout_s=timeout_s) is None
    assert stalled_server in lc._ENDPOINT_BACKOFF_UNTIL


def test_a_spent_budget_sends_nothing(monkeypatch, stalled_server):
    client = _llama(stalled_server, timeout=20)
    posts: list = []
    monkeypatch.setattr(lc.requests, "post", lambda *a, **k: posts.append(a))
    assert client.chat(_MESSAGES, timeout_s=0.0) is None
    assert posts == [] and client.is_available


def _ollama() -> OllamaClient:
    client = object.__new__(OllamaClient)
    client.base_url, client.model = "http://ollama", "m"
    client.timeout, client.connect_timeout = 120, 2.0
    client.is_available, client._knowledge_cache = True, {}
    return client


@pytest.mark.parametrize(
    "make",
    [
        lambda: OpenAIClient(api_key="k"),
        lambda: HuggingFaceClient(api_key="k"),
        lambda: GeminiClient(api_key="k"),
        lambda: AnthropicClient(api_key="k"),
        _ollama,
    ],
    ids=["openai", "huggingface", "gemini", "anthropic", "ollama"],
)
def test_every_client_caps_its_timeout_at_the_budget(monkeypatch, make):
    sent: list = []

    def _post(*args, timeout=None, **kwargs):
        sent.append(timeout[-1] if isinstance(timeout, tuple) else timeout)
        raise ReadTimeout("read")

    monkeypatch.setattr("requests.post", _post)
    client = make()
    for timeout_s in (None, 7.5, 9999.0):
        assert client.chat(_MESSAGES, timeout_s=timeout_s) is None
    assert sent == [120, 7.5, 120]
