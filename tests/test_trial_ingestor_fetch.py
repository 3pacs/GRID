"""``trial_ingestor.fetch_active_trials`` is bounded and says when it is incomplete.

It had no limit on time or pages, downloaded whole studies, and a fetch that
broke off was reported as a full run. No network, no DB.
"""
from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import MagicMock

import pytest
import requests
from urllib3.exceptions import ProtocolError

import grid.ingestors.trial_ingestor as ti
from grid.signals import trial_signal


def _study(n: int) -> dict:
    return {"protocolSection": {"identificationModule": {"nctId": f"NCT{n}"}}, "hasResults": False}


class _Server:
    """Answers ``requests.get`` from a list of payloads, status codes or errors; time passes per chunk."""

    def __init__(self, monkeypatch, *answers, seconds_per_chunk=0.0, repeat=False):
        self.answers, self.asked, self.now, self.slept = list(answers), [], 0.0, []
        self.seconds_per_chunk, self.repeat = seconds_per_chunk, repeat
        monkeypatch.setattr(ti.requests, "get", self.get)
        monkeypatch.setattr(ti.time, "monotonic", lambda: self.now)
        monkeypatch.setattr(ti.time, "sleep", self.sleep)

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds

    def get(self, url, params, timeout, stream):
        assert stream is True and timeout == ti.FETCH_IDLE_TIMEOUT_S
        self.asked.append(dict(params))
        answer = self.answers[0] if self.repeat else self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        resp = MagicMock()
        resp.__enter__.return_value = resp
        resp.__exit__.return_value = False
        if isinstance(answer, int):
            resp.raise_for_status.side_effect = requests.HTTPError(
                f"{answer}", response=MagicMock(status_code=answer))
        body = b"" if isinstance(answer, int) else json.dumps(answer).encode()

        pieces = [body[i:i + 40] for i in range(0, len(body), 40)]

        def read1(amt, decode_content):
            if pieces:
                self.now += self.seconds_per_chunk
            return pieces.pop(0) if pieces else b""

        resp.raw.read1 = read1
        return resp


def test_all_pages_are_read_and_only_the_fields_in_use(monkeypatch):
    # The first page is short of page_size but names a next page: not the end.
    server = _Server(monkeypatch, {"studies": [_study(1)], "nextPageToken": "b"}, {"studies": [_study(2)]})
    out = ti.fetch_active_trials()
    assert out == [_study(1), _study(2)] and out.incomplete is None
    assert [p.get("pageToken") for p in server.asked] == [None, "b"]
    assert all(p["fields"] == "protocolSection|hasResults" for p in server.asked)


def test_a_page_that_trickles_in_stops_at_the_budget(monkeypatch):
    server = _Server(monkeypatch, {"studies": [_study(n) for n in range(200)]}, seconds_per_chunk=20)
    out = ti.fetch_active_trials()
    assert out == [] and "time budget" in out.incomplete
    assert server.now <= ti.FETCH_BUDGET_S + 20 and len(server.asked) == 1


def test_a_server_that_never_ends_the_list_is_stopped(monkeypatch):
    server = _Server(monkeypatch, {"studies": [_study(1)], "nextPageToken": "same"}, repeat=True)
    out = ti.fetch_active_trials()
    assert "repeated a page token" in out.incomplete and len(server.asked) == 2

    pages = [{"studies": [_study(n)], "nextPageToken": str(n)} for n in range(ti.MAX_PAGES + 5)]
    server = _Server(monkeypatch, *pages)
    out = ti.fetch_active_trials()
    assert "page limit" in out.incomplete and len(out) == len(server.asked) == ti.MAX_PAGES


def test_a_failing_page_is_retried_a_few_times_then_reported(monkeypatch):
    first = {"studies": [_study(1)], "nextPageToken": "b"}
    server = _Server(monkeypatch, first, 503, requests.ConnectionError("reset"), {"studies": [_study(2)]})
    out = ti.fetch_active_trials()
    assert len(out) == 2 and out.incomplete is None and len(server.slept) == 2

    server = _Server(monkeypatch, first, *[503] * 10)
    out = ti.fetch_active_trials()
    assert out == [_study(1)] and "503" in out.incomplete
    assert len(server.asked) == 1 + ti.FETCH_ATTEMPTS


@pytest.mark.parametrize("answer", [400, {"studies": [{"protocolSection": {}}]}], ids=["refused", "field-missing"])
def test_without_a_working_field_filter_whole_studies_are_fetched(monkeypatch, answer):
    server = _Server(monkeypatch, answer, {"studies": [_study(1)]})
    out = ti.fetch_active_trials()
    assert out == [_study(1)] and out.incomplete is None
    assert ["fields" in p for p in server.asked] == [True, False]


@pytest.mark.parametrize(("studies", "why", "status"), [
    ([_study(1)], None, "SUCCESS"), ([_study(1)], "503", "PARTIAL"), ([], "503", "FAILED"), ([], None, "EMPTY"),
])
def test_the_run_summary_says_when_the_fetch_was_incomplete(monkeypatch, studies, why, status):
    fetched = ti.FetchedTrials(studies)
    fetched.incomplete = why
    monkeypatch.setattr(ti, "fetch_active_trials", lambda: fetched)
    monkeypatch.setattr(ti, "get_conn", MagicMock())
    monkeypatch.setattr(ti, "sync_to_actor_network", lambda conn: None)
    summary = ti.run(engine="ENGINE")
    assert summary["status"] == status and summary["fetch_incomplete"] == why


def test_the_signal_still_sees_posted_results_without_the_results_section(monkeypatch):
    sig = trial_signal.TrialGemSignal(db_conn=MagicMock())
    today = trial_signal.datetime.date.today()
    soon = (today + trial_signal.datetime.timedelta(days=90)).isoformat()
    study = {"protocolSection": {"identificationModule": {"nctId": "NCT1"},
                                 "statusModule": {"primaryCompletionDateStruct": {"date": soon}}}}
    monkeypatch.setattr(ti, "fetch_active_trials", lambda: ti.FetchedTrials(
        [{**study, "hasResults": True}, {**study, "resultsSection": {"x": 1}}, {**study, "hasResults": False}]))
    assert [t.has_results for t in sig._fetch_candidates_live()] == [True, True, False]


def test_a_real_slow_response_is_cut_off_at_the_deadline(monkeypatch):
    """A small body that trickles in never fills a 64 KiB chunk, so the clock has to be checked per read."""
    stop = threading.Event()

    class Slow(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", "1000")
            self.end_headers()
            for _ in range(100):
                if stop.wait(0.05):
                    return
                try:
                    self.wfile.write(b" ")
                except OSError:
                    return

        def log_message(self, *_a):
            pass

    server = HTTPServer(("127.0.0.1", 0), Slow)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(ti, "CT_GOV_BASE", f"http://127.0.0.1:{server.server_port}/")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    started = time.monotonic()
    try:
        with pytest.raises(ti.FetchIncomplete):
            ti._get_page({}, started + 0.2)
        assert time.monotonic() - started < 2.5  # the whole body takes 5 s
    finally:
        stop.set()
        server.shutdown()
        server.server_close()


def test_a_broken_connection_is_an_error_requests_users_expect(monkeypatch):
    _Server(monkeypatch, {"studies": []})
    resp = ti.requests.get(ti.CT_GOV_BASE, params={}, timeout=ti.FETCH_IDLE_TIMEOUT_S, stream=True)
    resp.raw.read1 = MagicMock(side_effect=ProtocolError("connection broken"))
    monkeypatch.setattr(ti.requests, "get", lambda *a, **k: resp)
    with pytest.raises(requests.ConnectionError):
        ti._get_page({}, 100.0)


@pytest.mark.parametrize(("results", "status"), [([], "FAILED"), ([MagicMock(signal_type="BUY")], "PARTIAL")])
def test_a_signal_run_on_an_incomplete_fetch_does_not_report_success(monkeypatch, results, status):
    sig = MagicMock(stats={}, fetch_incomplete="FetchIncomplete: page limit")
    sig.generate.return_value = results
    monkeypatch.setattr(trial_signal, "TrialGemSignal", lambda **_k: sig)
    monkeypatch.setattr(trial_signal, "_db_config_from_engine", lambda _e: {})
    out = trial_signal.run_daily("ENGINE")
    assert (out["status"], out["fetch_incomplete"]) == (status, "FetchIncomplete: page limit")


def test_the_signal_keeps_why_its_own_fetch_stopped(monkeypatch):
    sig = trial_signal.TrialGemSignal(db_conn=MagicMock())
    fetched = ti.FetchedTrials([])
    fetched.incomplete = "FetchIncomplete: page limit"
    monkeypatch.setattr(ti, "fetch_active_trials", lambda: fetched)
    assert sig._fetch_candidates_live() == [] and sig.fetch_incomplete == fetched.incomplete
