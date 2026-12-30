"""``chat(timeout_s=...)``: a caller's budget ends the HTTP request itself.

api/routers/chat.py gives up on a model after 18-90 s, but the request
underneath ran on for the client's own 120-300 s, holding a pool worker and
the model server's slot for an answer nobody would read. Local HTTP only.
"""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from requests.exceptions import ConnectTimeout, ReadTimeout
from urllib3.util import Timeout

import llamacpp.client as lc
from llm.router import AnthropicClient, GeminiClient, HuggingFaceClient, OpenAIClient
from ollama.client import OllamaClient

_MESSAGES = [{"role": "user", "content": "hi"}]


@pytest.fixture(autouse=True)
def _clean_endpoint_state():
    tables = (lc._ENDPOINT_BACKOFF_UNTIL, lc._PROBE_FAILED_UNTIL, lc._CTX_SIZE_BY_URL, lc._UNANSWERED_WAIT,
              lc._SUSPECT_ENDPOINTS)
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


@pytest.mark.parametrize("stalls_on", ["/health", "/v1/chat/completions"])
def test_a_body_that_never_comes_is_judged_like_any_other_wait(stalls_on):
    """Headers sent, body withheld: requests calls that a ConnectionError."""
    release = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def _answer(self):
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.flush()
            if self.path == stalls_on:
                release.wait(30)
            self.wfile.write(b"{}")

        do_GET = do_POST = _answer

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}"
    try:
        client = object.__new__(lc.LlamaCppClient)
        client.base_url = client._backoff_key = url
        client.model, client._knowledge_cache, client._ctx_size = "m", {}, 8192
        client.timeout, client.connect_timeout = 20, 2.0
        client.default_num_predict, client.min_num_predict, client.reasoning_headroom = 100, 0, 0
        client.is_available = stalls_on != "/health"

        assert client.chat(_MESSAGES, timeout_s=0.3) is None
        assert not lc._ENDPOINT_BACKOFF_UNTIL and not lc._PROBE_FAILED_UNTIL

        # The client's own timeout still counts against the endpoint.
        client.timeout = 0.3
        client.is_available = True
        if stalls_on != "/health":
            assert client.chat(_MESSAGES, timeout_s=10.0) is None
            assert url in lc._ENDPOINT_BACKOFF_UNTIL
    finally:
        release.set()
        server.shutdown()
        server.server_close()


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


class _Transport:
    """Fake llama-server on a fake clock. ``cost`` is how long each path takes.

    Like a socket, a request raises once its timeout is up. Each one must fit
    in what is left of the budget when it starts.
    """

    LONG_PROMPT = [{"role": "user", "content": "word " * 8000}]

    def __init__(self, monkeypatch, cost: dict[str, float], deadline: float) -> None:
        self.clock, self.cost, self.deadline = 0.0, cost, deadline
        self.sent: list[str] = []
        monkeypatch.setattr(lc.time, "monotonic", lambda: self.clock)
        monkeypatch.setattr(lc.requests, "get", self._request)
        monkeypatch.setattr(lc.requests, "post", self._request)

    def _request(self, url, data=None, headers=None, timeout=None):
        path = url.removeprefix("http://model")
        if data is not None:
            assert headers == {"Content-Type": "application/json"}
            assert json.loads(data)
        self.sent.append(path)
        left = self.deadline - self.clock
        assert left > 0, f"{path} was sent after the budget ran out"
        assert timeout.connect_timeout <= left
        timeout.start_connect()
        assert timeout.read_timeout <= left
        took = self.cost.get(path, 0.0)
        if took >= timeout.read_timeout:
            self.clock += timeout.read_timeout
            raise ReadTimeout(path)
        self.clock += took
        body = {
            "/props": {"default_generation_settings": {"n_ctx": 8192}},
            "/tokenize": {"tokens": [0] * 9000},
            "/v1/chat/completions": {"choices": [{"message": {"content": "OK"}, "finish_reason": "stop"}]},
        }.get(path, {})
        return type("Resp", (), {"status_code": 200, "json": lambda _self: body})()

    def client(self, available: bool) -> lc.LlamaCppClient:
        client = object.__new__(lc.LlamaCppClient)
        client.base_url = client._backoff_key = "http://model"
        client.model, client._knowledge_cache, client._ctx_size = "m", {}, 8192
        client.timeout, client.connect_timeout = 300, 2.0
        client.default_num_predict, client.min_num_predict, client.reasoning_headroom = 2000, 0, 0
        client.is_available = available
        return client


@pytest.mark.parametrize("available", [True, False])
def test_a_spent_budget_sends_nothing(monkeypatch, available):
    transport = _Transport(monkeypatch, {}, deadline=0.0)
    client = transport.client(available)
    assert client.chat(transport.LONG_PROMPT, timeout_s=0.0) is None
    assert transport.sent == []
    assert client.is_available is available
    assert not lc._ENDPOINT_BACKOFF_UNTIL and not lc._PROBE_FAILED_UNTIL


@pytest.mark.parametrize(
    ("available", "cost", "sent"),
    [
        (False, {"/health": 9.0}, ["/health"]),
        (False, {"/health": 1.0, "/props": 9.0}, ["/health", "/props"]),
        (True, {"/tokenize": 9.0}, ["/tokenize"]),
        (True, {"/tokenize": 0.9}, ["/tokenize"] * 3),
    ],
    ids=["health", "props", "one-count", "several-counts"],
)
def test_preparation_ends_with_the_budget_and_sends_no_chat(monkeypatch, available, cost, sent):
    """These ran on their own 3-5 s timeouts, up to about 35 s past the budget."""
    transport = _Transport(monkeypatch, cost, deadline=2.5)
    client = transport.client(available)
    assert client.chat(transport.LONG_PROMPT, timeout_s=2.5) is None
    assert transport.sent == sent
    assert transport.clock <= 2.5
    # Running out of the caller's time is no evidence against the endpoint:
    # a cached failure would hide a healthy one for five or ten minutes.
    assert client.is_available is available
    assert not lc._ENDPOINT_BACKOFF_UNTIL and not lc._PROBE_FAILED_UNTIL


def test_encoding_a_long_prompt_counts_against_the_budget(monkeypatch):
    transport = _Transport(monkeypatch, {}, deadline=1.0)
    client = transport.client(available=True)
    encode = json.dumps

    def _slow_dumps(*args, **kwargs):
        transport.clock += 1.5
        return encode(*args, **kwargs)

    monkeypatch.setattr(lc.json, "dumps", _slow_dumps)
    assert client.chat(transport.LONG_PROMPT, timeout_s=1.0) is None
    assert transport.sent == []


def test_preparation_inside_the_budget_still_gets_an_answer(monkeypatch):
    transport = _Transport(monkeypatch, {"/health": 0.1, "/tokenize": 0.1}, deadline=5.0)
    client = transport.client(available=False)
    assert client.chat(transport.LONG_PROMPT, timeout_s=5.0) == "OK"
    assert transport.sent[:3] == ["/health", "/props", "/tokenize"]
    assert transport.sent[-1] == "/v1/chat/completions"
    assert client.is_available


def test_an_endpoint_that_hangs_while_preparing_backs_off_in_the_end(monkeypatch):
    transport = _Transport(monkeypatch, {"/tokenize": 99.0}, deadline=0.0)
    client = transport.client(available=True)
    client.timeout = 10
    for _ in range(4):
        transport.deadline = transport.clock + 3.0
        client.chat(transport.LONG_PROMPT, timeout_s=3.0)
    assert not client.is_available
    assert "http://model" in lc._ENDPOINT_BACKOFF_UNTIL


def test_a_dead_endpoint_is_still_remembered_when_there_was_time_to_tell(monkeypatch):
    transport = _Transport(monkeypatch, {"/health": 99.0}, deadline=30.0)
    client = transport.client(available=False)
    assert client.chat(_MESSAGES, timeout_s=30.0) is None
    assert "http://model" in lc._PROBE_FAILED_UNTIL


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
        if isinstance(timeout, Timeout):
            timeout.start_connect()
            assert timeout.connect_timeout <= 120
            sent.append(round(timeout.read_timeout, 1))
        else:
            sent.append(timeout[-1] if isinstance(timeout, tuple) else timeout)
        raise ReadTimeout("read")

    monkeypatch.setattr("requests.post", _post)
    client = make()
    for timeout_s in (None, 7.5, 9999.0):
        assert client.chat(_MESSAGES, timeout_s=timeout_s) is None
    assert sent == [120, 7.5, 120]
