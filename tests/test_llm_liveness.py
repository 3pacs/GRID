"""A model server that says "ok" on /health but never answers (gridz4, 2026-12-29)."""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
import requests

import llamacpp.client as lc
from llm import liveness, router

_MESSAGES = [{"role": "user", "content": "hi"}]


class FakeLlama:
    """llama-server on loopback. ``hang`` locks everything except /health and /props."""

    def __init__(self) -> None:
        self.hang = False
        self.slots_status = 200
        self.processing = [False, False]
        self.slots: object = None  # overrides the /slots body
        self.reply: object = {"choices": [{"finish_reason": "stop", "message": {"content": "ok"}}]}
        self.requests: list[str] = []
        self._release = threading.Event()
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def _serve(self) -> None:
                if length := int(self.headers.get("Content-Length") or 0):
                    self.rfile.read(length)
                fake.requests.append(self.path)
                status, body = 200, {}
                if self.path in ("/slots", "/v1/chat/completions") and fake.hang:
                    fake._release.wait(10)
                    return
                if self.path == "/slots":
                    status, body = fake.slots_status, fake.slots
                    if body is None:
                        body = [{"is_processing": p} for p in fake.processing]
                elif self.path == "/v1/chat/completions":
                    body = fake.reply
                elif self.path == "/props":
                    body = {"default_generation_settings": {"n_ctx": 8192}}
                payload = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = _serve

            def log_message(self, *_args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self._release.set()
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def servers(monkeypatch):
    for name in ("_ENDPOINT_BACKOFF_UNTIL", "_PROBE_FAILED_UNTIL", "_CTX_SIZE_BY_URL", "_UNANSWERED_WAIT"):
        monkeypatch.setattr(lc, name, {})
    monkeypatch.setattr(lc, "_SUSPECT_ENDPOINTS", set())
    monkeypatch.setattr(liveness, "_SLOTS_TIMEOUT_S", 0.3)
    monkeypatch.setattr(liveness, "_ANSWER_TIMEOUT_S", 0.3)
    monkeypatch.setattr(liveness, "_snapshot", None)
    monkeypatch.setattr(router, "_client_cache", {})
    monkeypatch.setattr(router, "_PROVIDER_BACKOFF_UNTIL", {})
    started = [FakeLlama(), FakeLlama()]
    yield started
    for server in started:
        server.close()


def _hung_client(server: FakeLlama) -> lc.LlamaCppClient:
    client = lc.LlamaCppClient(base_url=server.url, model="m")
    assert client.is_available
    client.timeout = 0.3
    server.hang = True
    assert client.chat(_MESSAGES) is None
    return client


def test_health_ok_is_not_enough_after_a_hang(servers):
    client = _hung_client(servers[0])
    lc._ENDPOINT_BACKOFF_UNTIL.clear()  # five minutes later
    client.timeout = 60  # a full wait would fail the test run

    servers[0].requests.clear()
    assert client.chat(_MESSAGES) is None
    assert not client.is_available
    assert servers[0].requests == ["/health", "/slots"]
    assert servers[0].url in lc._ENDPOINT_BACKOFF_UNTIL
    assert lc.LlamaCppClient(base_url=servers[0].url, model="m").is_available is False


def test_health_check_does_not_bring_a_hung_endpoint_back(servers):
    client = _hung_client(servers[0])
    assert client.health_check()["available"] is False
    assert client.is_available is False


def test_it_comes_back_once_it_answers(servers):
    client = _hung_client(servers[0])
    lc._ENDPOINT_BACKOFF_UNTIL.clear()
    servers[0].hang = False
    assert client.chat(_MESSAGES) == "ok"
    assert servers[0].url not in lc._SUSPECT_ENDPOINTS


def test_a_server_that_hides_its_slots_must_answer_too(servers, monkeypatch):
    server = servers[0]
    client = _hung_client(server)
    server.hang, server.slots_status = False, 501
    server.reply = {"choices": []}
    lc._ENDPOINT_BACKOFF_UNTIL.clear()
    assert client.chat(_MESSAGES) is None
    assert server.url in lc._SUSPECT_ENDPOINTS and server.url in lc._ENDPOINT_BACKOFF_UNTIL

    server.reply = {"choices": [{"message": {"content": "ok"}}]}
    lc._ENDPOINT_BACKOFF_UNTIL.clear()
    assert client.chat(_MESSAGES) == "ok"


def test_a_busy_suspect_is_left_alone_for_a_minute_and_stays_suspect(servers):
    server = servers[0]
    client = _hung_client(server)
    lc._ENDPOINT_BACKOFF_UNTIL.clear()
    server.hang, server.processing, server.requests = False, [True, True], []
    assert client.chat(_MESSAGES) is None
    assert "/v1/chat/completions" not in server.requests
    assert server.url in lc._SUSPECT_ENDPOINTS
    assert 0 < lc._ENDPOINT_BACKOFF_UNTIL[server.url] - time.time() <= 60


def test_a_check_cut_short_by_the_caller_does_not_extend_the_backoff(servers, monkeypatch):
    client = _hung_client(servers[0])
    lc._ENDPOINT_BACKOFF_UNTIL.clear()
    monkeypatch.setattr(liveness, "_SLOTS_TIMEOUT_S", 5.0)
    assert client.chat(_MESSAGES, timeout_s=0.3) is None
    assert not lc._ENDPOINT_BACKOFF_UNTIL
    assert servers[0].url in lc._SUSPECT_ENDPOINTS


def test_the_other_route_to_a_hung_gpu_is_checked_before_use(servers, monkeypatch):
    from config import settings

    direct, proxy = servers
    monkeypatch.setattr(settings, "LLAMACPP_SAME_GPU_URLS", f"http://other:1;{direct.url}/, {proxy.url}")
    cached = lc.LlamaCppClient(base_url=proxy.url, model="m")
    proxy.hang = True
    _hung_client(direct)
    # A cached client must read as down, or the router hands it out again.
    assert cached.is_available is False
    proxy.requests.clear()
    assert lc.LlamaCppClient(base_url=proxy.url, model="m").is_available is False
    assert "/v1/chat/completions" not in proxy.requests

    # Only the first route failed: the other one answers and is used at once.
    lc._ENDPOINT_BACKOFF_UNTIL.clear()
    proxy.hang = False
    assert lc.LlamaCppClient(base_url=proxy.url, model="m").is_available is True


def test_unrelated_servers_are_left_alone(servers):
    other = lc.LlamaCppClient(base_url=servers[1].url, model="m")
    _hung_client(servers[0])
    assert other.is_available is True


def test_check_llama_server_states(servers):
    server = servers[0]
    assert liveness.check_llama_server(server.url, "m") == liveness.ANSWERING

    # All slots taken: alive, and no request is added to its queue.
    server.processing, server.requests = [True, True], []
    assert liveness.check_llama_server(server.url, "m") == liveness.BUSY
    assert server.requests == ["/slots"]

    # /slots switched off (the 3090): busy and stuck look alike, so nothing is sent.
    server.slots_status, server.requests = 501, []
    assert liveness.check_llama_server(server.url, "m") == liveness.UNSURE
    assert server.requests == ["/slots"]
    server.slots_status, server.processing = 200, [True, False]
    assert liveness.check_llama_server(server.url, "m") == liveness.ANSWERING

    # A /slots reply that doesn't say is no sign of a free slot.
    for odd in ([], {}, ["x"], [{"is_processing": 1}], [{"id": 0}]):
        server.slots, server.requests = odd, []
        assert liveness.check_llama_server(server.url, "m") == liveness.UNSURE
        assert server.requests == ["/slots"]
    server.slots = None

    # Only a token counts as an answer.
    for reply in ({"choices": [{}]}, {"choices": [{"message": {"content": ""}}]}, [], {},
                  {"choices": [{"message": {"content": True}}]},
                  {"choices": [{"message": {}}], "usage": {"completion_tokens": True}},
                  {"choices": [{"message": {}}], "usage": {"completion_tokens": 0}}):
        server.reply = reply
        with pytest.raises(ValueError):
            liveness.check_llama_server(server.url, "m")
    server.reply = {"choices": [{"message": {"content": ""}}], "usage": {"completion_tokens": 1}}
    assert liveness.check_llama_server(server.url, "m") == liveness.ANSWERING

    server.hang = True
    with pytest.raises(requests.Timeout):
        liveness.check_llama_server(server.url, "m")


def test_monitor_stores_the_state_of_every_enabled_node(servers):
    servers[0].hang = True
    settings = SimpleNamespace(
        LLM_LOCAL_PROVIDER="llamacpp_quick", LLM_LIVENESS_INTERVAL_SECONDS=300.0,
        LLAMACPP_QUICK_ENABLED=True, LLAMACPP_QUICK_BASE_URL=servers[0].url,
        LLAMACPP_ORACLE_ENABLED=True, LLAMACPP_ORACLE_BASE_URL=servers[1].url,
        LLAMACPP_Z4_ENABLED=False, LLAMACPP_Z4_BASE_URL=servers[1].url,
    )
    liveness.check_nodes(settings)
    seen = liveness.health_state()
    assert seen["nodes"] == {"llamacpp_quick": "not_answering", "llamacpp_oracle": "answering"}
    assert (seen["state"], seen["fresh"]) == ("unavailable", True)

    servers[0].hang = False
    liveness.check_nodes(settings)
    assert liveness.health_state()["state"] == "available"


def test_health_stays_down_after_a_hang_until_a_token_is_written(monkeypatch):
    settings = SimpleNamespace(
        LLM_LOCAL_PROVIDER="llamacpp_quick", LLAMACPP_SAME_GPU_URLS="http://z4:8080,http://proxy:8086",
        LLAMACPP_ENABLED=True, LLAMACPP_BASE_URL="http://proxy:8086",
        LLAMACPP_QUICK_ENABLED=True, LLAMACPP_QUICK_BASE_URL="http://z4:8080",
        LLAMACPP_ORACLE_ENABLED=True, LLAMACPP_ORACLE_BASE_URL="http://3090:18081",
    )
    seen: dict[str, str] = {}

    def check(url, _model, **_kwargs):
        if seen[url] == liveness.NOT_ANSWERING:
            raise requests.Timeout
        return seen[url]

    logged: list[str] = []
    monkeypatch.setattr(liveness, "check_llama_server", check)
    monkeypatch.setattr(liveness, "_snapshot", None)
    monkeypatch.setattr(liveness, "log", SimpleNamespace(
        debug=lambda *_a, **_k: None,
        warning=lambda _m, p: logged.append(f"{p} down"), info=lambda _m, p: logged.append(f"{p} back")))

    def step(z4, proxy="busy"):
        seen.update({"http://z4:8080": z4, "http://proxy:8086": proxy, "http://3090:18081": "busy"})
        logged.clear()
        liveness.check_nodes(settings)
        state = liveness.health_state()
        return state["state"], state["suspects"], list(logged)

    both = ["llamacpp", "llamacpp_quick"]
    assert step("busy") == ("available", [], [])  # never hung: busy is fine
    assert step("not_answering") == ("unavailable", both, ["llamacpp_quick down"])
    assert step("busy") == ("unknown", both, [])
    assert step("unsure") == ("unknown", both, [])
    assert step("not_answering") == ("unavailable", both, [])  # one outage, one warning
    assert step("answering") == ("available", [], ["llamacpp_quick back"])
    assert step("busy") == ("available", [], [])
    # Only the route failed: the same GPU wrote a token through the other one.
    assert step("not_answering", proxy="answering") == ("unavailable", [], ["llamacpp_quick down"])


def test_addresses_of_one_gpu_are_checked_in_turn_and_once_each(monkeypatch):
    settings = SimpleNamespace(
        LLM_LOCAL_PROVIDER="llamacpp", LLAMACPP_SAME_GPU_URLS="http://z4:8080,http://proxy:8086",
        LLAMACPP_ENABLED=True, LLAMACPP_BASE_URL="http://proxy:8086",
        LLAMACPP_QUICK_ENABLED=True, LLAMACPP_QUICK_BASE_URL="http://z4:8080",
        LLAMACPP_Z4_ENABLED=True, LLAMACPP_Z4_BASE_URL="http://z4:8080/",
    )
    active, calls = [], []

    def check(url, _model, **_kwargs):
        assert not active
        active.append(url)
        calls.append(url)
        time.sleep(0.05)
        active.remove(url)
        return liveness.ANSWERING

    monkeypatch.setattr(liveness, "check_llama_server", check)
    monkeypatch.setattr(liveness, "_snapshot", None)
    nodes = liveness.check_nodes(settings)["nodes"]
    assert set(nodes) == {"llamacpp", "llamacpp_quick", "llamacpp_z4"}
    assert sorted(calls) == ["http://proxy:8086", "http://z4:8080"]


@pytest.mark.parametrize(("value", "used"), [
    (300, 300), (1, 30), (1e9, 3600), (0, 0), (-5, 0), (float("inf"), 300), (float("nan"), 300), ("x", 300),
])
def test_interval_is_always_usable(value, used):
    assert liveness._interval_s(SimpleNamespace(LLM_LIVENESS_INTERVAL_SECONDS=value)) == used


def test_monitor_starts_once_and_stops(monkeypatch):
    checked = threading.Event()
    monkeypatch.setenv("TESTING", "false")
    monkeypatch.setattr(liveness, "check_nodes", lambda _settings: checked.set())
    monkeypatch.setattr(liveness, "_monitor", None)
    assert liveness.start_monitor() is True
    assert liveness.start_monitor() is False
    assert checked.wait(5)
    liveness.stop_monitor()
    liveness._monitor.join(5)
    assert not liveness._monitor.is_alive()


def test_monitor_is_off_in_tests_and_at_interval_zero(monkeypatch):
    from config import settings

    monkeypatch.setenv("TESTING", "true")
    assert liveness.start_monitor() is False
    monkeypatch.setenv("TESTING", "false")
    monkeypatch.setattr(settings, "LLM_LIVENESS_INTERVAL_SECONDS", 0.0)
    assert liveness.start_monitor() is False
