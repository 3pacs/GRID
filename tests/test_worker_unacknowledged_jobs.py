"""A finished job stays "running" for the drain until the coordinator has its result.

2026-12-29, two deploys: the coordinator restarted just after grid-worker claimed a job. ``/start``
failed once and was not retried, the job ran anyway, and every ``/complete`` was refused because the
job was still DISPATCHED. The worker then counted the job as finished, the drain read "drained", the
deploy restarted the worker, and the job was requeued and ran a second time.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import threading
import time

import pytest
import requests

from scripts import worker
from scripts.compute_coordinator import VALID_TRANSITIONS, JobState
from tests.worker_clock import own_clock


class Resp:
    def __init__(self, data, status=200):
        self._data, self.status_code = data, status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error", response=self)

    def json(self):
        return self._data


class Coordinator:
    """One job behind the coordinator's real transition table, with scripted outages."""

    def __init__(self, state="DISPATCHED", worker_id=7):
        self.job = {"id": 1, "job_type": "EMBEDDING_BATCH", "name": "x", "params": {}, "state": state,
                    "assigned_worker": worker_id, "dispatched_at": "2026-12-29T10:04:06+00:00"}
        self.calls: list[str] = []
        self.results: list[dict] = []
        self.fail: dict[str, list] = {}     # route -> queue of exceptions / status codes, used first
        self.always: dict[str, object] = {}  # route -> the same, for every call

    def _answer(self, route):
        queue = self.fail.get(route)
        fault = queue.pop(0) if queue else self.always.get(route)
        if isinstance(fault, Exception):
            raise fault
        return Resp({}, fault) if fault else None

    def _move(self, target):
        if JobState(target) not in VALID_TRANSITIONS[JobState(self.job["state"])]:
            return Resp({}, 400)
        self.job["state"] = target
        return Resp({"status": "ok"})

    def post(self, url, json=None, params=None, **kwargs):
        route = url.rsplit("/", 1)[1]
        self.calls.append(route)
        requests.Request("POST", "http://c/", json=json).prepare()  # encodes as the real call does
        return self._answer(route) or self._fence(json or params) or self._serve(route, json)

    def _fence(self, claim):
        held = (self.job["assigned_worker"], self.job["dispatched_at"])
        return None if (claim["worker_id"], claim["claimed_at"]) == held else Resp({}, 409)

    def _serve(self, route, body):
        if route == "start":
            return self._move("IN_PROGRESS")
        if route == "complete":
            if self.results and self.job["state"] in ("COMPLETED", "FAILED"):
                return Resp({"status": "already_recorded"})
            answer = self._move("FAILED" if body["error"] else "COMPLETED")
            if answer.status_code == 200:
                self.results.append(body)
            return answer
        return Resp({})

    def get(self, url, **kwargs):
        self.calls.append("get")
        return self._answer("get") or Resp(dict(self.job))


DOWN = requests.ConnectionError("connection refused")


@pytest.fixture
def coord(monkeypatch):
    c = Coordinator()
    monkeypatch.setattr(worker.requests, "post", c.post)
    monkeypatch.setattr(worker.requests, "get", c.get)
    c.slept = []
    own_clock(monkeypatch, sleep=c.slept.append)
    c.runs = []

    def execute(job, _url):
        c.runs.append(c.job["state"])
        return {"output": {"rows": 3}, "metrics": {}}

    monkeypatch.setattr(worker, "execute_job", execute)
    return c


def run(c, **job):
    return worker.run_claimed_job({**c.job, **job}, "http://c", 7)


# ── starting ────────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_start_is_retried_and_the_job_runs_only_once_it_is_recorded_as_started(coord):
    coord.fail["start"] = [DOWN, DOWN, 500]
    coord.fail["get"] = [DOWN, DOWN]
    assert run(coord) is True
    assert coord.runs == ["IN_PROGRESS"], "the job ran before the coordinator had it as started"
    assert coord.job["state"] == "COMPLETED" and len(coord.results) == 1


@pytest.mark.unit
def test_a_start_whose_response_was_lost_counts_as_started(coord):
    real = coord._serve

    def serve(route, body):
        answer = real(route, body)
        if route == "start" and coord.calls.count("start") == 1:
            raise requests.ReadTimeout("response lost")
        return answer

    coord._serve = serve
    assert run(coord) is True
    assert coord.runs == ["IN_PROGRESS"] and coord.calls.count("start") == 1


@pytest.mark.unit
@pytest.mark.parametrize("change", [
    {"state": "QUEUED", "assigned_worker": None},
    {"state": "IN_PROGRESS", "assigned_worker": 8},
    {"state": "DISPATCHED", "dispatched_at": "2026-12-29T10:09:00+00:00"},   # ours again, a later claim
    {"state": "CANCELLED"},
    {"state": "COMPLETED"},
    {"state": "COMPLETED", "assigned_worker": 8},
])
def test_a_claim_that_is_no_longer_ours_is_not_run(coord, change):
    claimed = dict(coord.job)
    coord.job.update(change)
    if change == {"state": "COMPLETED"}:
        coord.always["start"] = 400
    assert worker.run_claimed_job(claimed, "http://c", 7) is False
    assert coord.runs == [] and "complete" not in coord.calls


@pytest.mark.unit
def test_a_job_that_no_longer_exists_is_not_run(coord):
    coord.always.update(start=404, get=404)
    assert run(coord) is False
    assert coord.runs == [] and coord.calls == ["start", "get"]


@pytest.mark.unit
def test_a_start_that_is_never_accepted_gives_up_without_running(coord, monkeypatch):
    now = {"t": 0.0}
    own_clock(monkeypatch, monotonic=lambda: now["t"], sleep=lambda s: now.__setitem__("t", now["t"] + s))
    coord.always["start"] = 500
    assert run(coord) is False
    assert coord.runs == [] and coord.job["state"] == "DISPATCHED"
    assert worker.START_GIVE_UP_S <= now["t"] <= worker.START_GIVE_UP_S + worker.RETRY_MAX_S


# ── reporting ───────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_a_result_is_reported_until_it_is_accepted(coord):
    """The old code gave up after three attempts, seconds into a coordinator outage."""
    coord.fail["complete"] = [DOWN] * 20
    coord.fail["get"] = [DOWN] * 20
    assert run(coord) is True
    assert coord.results[0]["output"] == {"rows": 3} and coord.results[0]["error"] is None
    assert len(coord.runs) == 1


@pytest.mark.unit
def test_a_result_already_recorded_is_not_sent_again(coord):
    def serve(route, body, real=coord._serve):
        answer = real(route, body)
        if route == "complete" and coord.calls.count("complete") == 1:
            raise requests.ReadTimeout("response lost")
        return answer

    coord._serve = serve
    assert run(coord) is True
    # The second call only gets the acknowledgement: a terminal state alone is not one.
    assert coord.calls.count("complete") == 2 and len(coord.results) == 1


@pytest.mark.unit
def test_a_job_closed_without_its_result_is_not_reported_as_recorded(coord, monkeypatch):
    """An operator can fail a running job. That is no result, and none can be recorded any more."""
    def execute(*_a):
        coord.job["state"] = "FAILED"
        return {"output": {"rows": 3}}

    monkeypatch.setattr(worker, "execute_job", execute)
    assert run(coord) is False
    assert coord.results == [] and coord.calls.count("complete") == 1


@pytest.mark.unit
def test_a_start_the_coordinator_lost_is_recorded_again(coord, monkeypatch):
    """The job ran and is still ours, but is DISPATCHED: its result is good, only the start is gone."""
    def execute(*_a):
        coord.job["state"] = "DISPATCHED"
        return {"output": {"rows": 3}}

    monkeypatch.setattr(worker, "execute_job", execute)
    assert run(coord) is True
    assert coord.job["state"] == "COMPLETED" and coord.results[0]["output"] == {"rows": 3}


@pytest.mark.unit
@pytest.mark.parametrize("claimed_at", [None, "", "garbage", "2026-12-29T10:04:06"])
def test_a_claim_without_a_readable_time_is_neither_sent_nor_run(coord, claimed_at):
    """Sent without it, the calls would be unchecked, like those of a worker from before the check."""
    assert run(coord, dispatched_at=claimed_at) is False
    assert coord.runs == [] and coord.calls == []


@pytest.mark.unit
@pytest.mark.parametrize("answer", [
    {"assigned_worker": 7, "dispatched_at": "2026-12-29T10:04:06+00:00"},
    {"state": "IN_PROGRESS", "dispatched_at": "2026-12-29T10:04:06+00:00"},
    {"state": "IN_PROGRESS", "assigned_worker": 7},
    {"state": "COMPLETED", "assigned_worker": 7, "dispatched_at": None},
    {"state": "IN_PROGRESS", "assigned_worker": 7, "dispatched_at": "garbage"},
    {"state": "SOMETHING", "assigned_worker": 7, "dispatched_at": "2026-12-29T10:04:06+00:00"},
])
def test_an_answer_that_does_not_say_whose_claim_it_is_reads_as_unknown(coord, monkeypatch, answer):
    monkeypatch.setattr(worker.requests, "get", lambda *a, **k: Resp(answer))
    assert worker.claim_status("http://c", coord.job, 7) == "unknown"


@pytest.mark.unit
def test_a_refusal_is_not_acted_on_until_the_claim_is_known(coord):
    coord.fail.update(complete=[422], get=[DOWN])
    assert run(coord) is True
    assert coord.job["state"] == "COMPLETED" and coord.results[0]["output"] == {"rows": 3}


@pytest.mark.unit
@pytest.mark.parametrize("change", [
    {"state": "QUEUED", "assigned_worker": None, "dispatched_at": None},
    {"dispatched_at": "2026-12-29T10:09:00+00:00"},                          # this worker's later claim
    {"dispatched_at": "2026-12-29T10:09:00+00:00", "state": "COMPLETED"},    # ...which has finished
])
def test_a_result_for_an_earlier_claim_is_not_recorded(coord, monkeypatch, change):
    def execute(job, _url):
        coord.job.update(change)
        return {"output": {}}

    monkeypatch.setattr(worker, "execute_job", execute)
    assert run(coord) is False
    assert coord.calls.count("complete") == 1 and coord.results == []


@pytest.mark.unit
@pytest.mark.parametrize("result", [
    {"output": {"sharpe": float("nan")}, "metrics": {}},     # JSON has no NaN
    {"output": {"blob": object()}},
    {"output": {}, "metrics": ["not", "a", "dict"]},
    {"output": {}, "metrics": "text"},
    {"output": ["\ud800"]},
    None,
    ["not", "a", "dict"],
])
def test_a_malformed_result_is_recorded_as_failed(coord, monkeypatch, result):
    """It ran, so it must not be left for the reaper to run again, nor hold the slot for ever."""
    monkeypatch.setattr(worker, "execute_job", lambda *a: result)
    assert run(coord) is True
    assert coord.job["state"] == "FAILED" and coord.calls.count("complete") == 1
    assert coord.results[0]["output"] == {} and "could not be recorded" in coord.results[0]["error"]


@pytest.mark.unit
@pytest.mark.parametrize("raised", [SystemExit(3), RuntimeError("boom"), asyncio.CancelledError()])
def test_a_handler_that_ends_badly_is_still_reported(coord, monkeypatch, raised):
    def execute(*_a):
        raise raised

    monkeypatch.setattr(worker, "execute_job", execute)
    assert run(coord) is True
    assert coord.job["state"] == "FAILED" and type(raised).__name__ in coord.results[0]["error"]


@pytest.mark.unit
@pytest.mark.parametrize("status", [400, 413, 422])
def test_a_result_the_coordinator_can_never_accept_is_recorded_as_failed(coord, status):
    coord.fail["complete"] = [status]
    assert run(coord) is True
    assert coord.job["state"] == "FAILED" and coord.calls.count("complete") == 2
    assert "could not be recorded" in coord.results[0]["error"]


@pytest.mark.unit
@pytest.mark.parametrize("fault", [DOWN, requests.ReadTimeout("slow"), 401, 403, 409, 429, 500, 503])
@pytest.mark.parametrize("readable", [True, False])
def test_what_can_pass_never_costs_a_good_result(coord, fault, readable):
    """Reads may answer throughout: that says nothing about whether the result was refused."""
    coord.fail["complete"] = [fault] * 60
    if not readable:
        coord.fail["get"] = [DOWN] * 60
    assert run(coord) is True
    assert coord.job["state"] == "COMPLETED"
    assert coord.results[0]["output"] == {"rows": 3} and coord.results[0]["metrics"]["compute_time_ms"] >= 0


@pytest.mark.unit
def test_a_day_long_outage_neither_raises_nor_waits_longer(coord):
    """2.0 ** 1024 raises: an uncapped exponent dropped the result about four hours in."""
    coord.fail["complete"] = [DOWN] * 6000
    coord.fail["get"] = [DOWN] * 6000
    assert run(coord) is True
    assert coord.results[0]["output"] == {"rows": 3}
    assert coord.slept[:5] == [1.0, 2.0, 4.0, 8.0, worker.RETRY_MAX_S] and set(coord.slept[4:]) == {worker.RETRY_MAX_S}


@pytest.mark.unit
def test_another_threads_sleep_is_not_the_workers(coord):
    """Another test's leftover thread slept 30 s during the test above, which then failed in CI."""
    other = threading.Thread(target=time.sleep, args=(0.001,))
    other.start()
    other.join()
    assert coord.slept == []
    coord.fail["complete"], coord.fail["get"] = [DOWN], [DOWN]
    assert run(coord) is True and coord.slept == [1.0]


@pytest.mark.unit
@pytest.mark.parametrize("held, same", [
    ("2026-12-29T10:04:06.500000+00:00", True),
    ("2026-12-29T10:04:06.500000Z", True),
    ("2026-12-29T02:04:06.500000-08:00", True),              # another session time zone
    ("2026-12-29T10:04:06.500001+00:00", False),
    ("2026-12-29T10:04:06.500000-08:00", False),
])
def test_claims_are_compared_as_instants(coord, held, same):
    job = {**coord.job, "dispatched_at": "2026-12-29T10:04:06.500000+00:00"}
    coord.job["dispatched_at"] = held
    assert worker.claim_status("http://c", job, 7) == ("claimed" if same else "lost")


# ── the drain, through the real main loop ───────────────────────────────────


@pytest.fixture
def restore_signals():
    saved = {s: signal.getsignal(s) for s in (signal.SIGUSR1, signal.SIGUSR2)}
    yield
    for sig, handler in saved.items():
        signal.signal(sig, handler)


@pytest.mark.unit
@pytest.mark.parametrize("lost", ["start", "complete"])
def test_the_drain_waits_for_an_unacknowledged_result(monkeypatch, tmp_path, restore_signals, lost):
    """The 2026-12-29 deploys. The coordinator goes away as the worker calls *lost*, the deploy asks
    for a drain, and the coordinator comes back later. No pass may read "drained" while the job is
    not COMPLETED: that is the receipt that let the deploy restart the worker and run the job twice."""
    status = tmp_path / "worker-status.json"
    monkeypatch.setenv("GRID_WORKER_STATUS_FILE", str(status))
    monkeypatch.setattr("sys.argv", ["worker.py", "--coordinator", "http://coord", "--max-concurrent", "1"])
    for name, value in {"detect_cpu_cores": 4, "detect_ram_gb": 8, "detect_gpu": (None, None),
                        "detect_docker": False, "get_tailscale_ip": "127.0.0.1"}.items():
        monkeypatch.setattr(worker, name, lambda *a, _v=value, **k: _v)
    monkeypatch.setattr(worker, "probe_ollama", lambda: {"available": False, "reason": "t", "models": []})

    coord = Coordinator()
    runs, claims, up, went_down = [], [], threading.Event(), threading.Event()
    main_thread = threading.get_ident()

    def post(url, json=None, **kwargs):
        if url.endswith("/register"):
            return Resp({"id": 7})
        if url.endswith("/claim"):
            claims.append(url)
            return Resp(dict(coord.job) if len(claims) == 1 else {"status": "no_jobs"})
        if url.endswith(f"/{lost}") and not up.is_set():
            went_down.set()
            raise DOWN
        return coord.post(url, json=json, **kwargs)

    def get(url, **kwargs):
        if went_down.is_set() and not up.is_set():
            raise DOWN
        return coord.get(url, **kwargs)

    monkeypatch.setattr(worker.requests, "post", post)
    monkeypatch.setattr(worker.requests, "get", get)
    monkeypatch.setattr(worker, "execute_job", lambda job, _u: runs.append(job["id"]) or {"output": {}})

    real_sleep = time.sleep
    seen: list[tuple] = []

    def sleep(_seconds):
        if threading.get_ident() != main_thread:
            real_sleep(0.002)                          # the job thread's own retry waits
            return
        if not seen:
            assert went_down.wait(5)
            real_sleep(0.1)                            # long enough for a bounded retry to give up
            os.kill(os.getpid(), signal.SIGUSR1)
            seen.append((None, None))
            return
        state = coord.job["state"]                     # read before the receipt it is compared with
        receipt = json.loads(status.read_text())
        seen.append((receipt["drained"], state))
        if len(seen) == 8:
            up.set()                                   # the coordinator is back
        if receipt["drained"] or len(seen) > 400:
            raise KeyboardInterrupt
        real_sleep(0.01)

    own_clock(monkeypatch, sleep=sleep)
    try:
        worker.main()
    finally:
        up.set()

    assert seen[-1] == (True, "COMPLETED"), "drained while the coordinator still had the job open"
    assert not any(drained for drained, _ in seen[1:8])
    assert runs == [1] and len(claims) == 1
