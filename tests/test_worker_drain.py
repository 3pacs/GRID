"""grid-worker's drain protocol: scripts/worker.py DrainControl and scripts/worker_drain_receipt.py.

The deploy restarts grid-worker only after a receipt saying it claims nothing more and runs no job
(review of #1838: the reaper retries a cut-off job, it does not undo one that already committed).
"""

from __future__ import annotations

import json
import os
import signal
import threading

import pytest

from scripts import worker
from scripts import worker_drain_receipt as receipt


class Clock:
    def __init__(self, t: float = 1000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


# ── DrainControl ────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_drain_reads_drained_only_when_requested_and_no_job_runs(tmp_path):
    clock = Clock()
    drain = worker.DrainControl(str(tmp_path / "s.json"), clock=clock)
    assert drain.claims_allowed() and drain.status(0)["drained"] is False

    drain.request()
    assert not drain.claims_allowed()
    assert drain.status(1)["drained"] is False and drain.status(1)["active_jobs"] == 1
    assert drain.status(0)["drained"] is True
    assert drain.status(0)["drain_requested_at"] == 1000.0

    clock.t = 2000.0
    drain.request()  # a second request keeps the first instant
    assert drain.status(0)["drain_requested_at"] == 1000.0

    drain.resume()
    assert drain.claims_allowed()
    assert drain.status(0)["drained"] is False and drain.status(0)["drain_requested_at"] is None


@pytest.mark.unit
def test_status_file_is_replaced_whole_and_names_this_process(tmp_path):
    path = tmp_path / "run" / "worker-status.json"
    drain = worker.DrainControl(str(path), clock=Clock())
    drain.worker_id = 7
    assert drain.write(2) is True
    data = json.loads(path.read_text())
    assert data == {
        "protocol": worker.DRAIN_PROTOCOL, "pid": os.getpid(), "worker_id": 7, "draining": False,
        "drain_requested_at": None, "active_jobs": 2, "drained": False, "updated_at": 1000.0,
    }
    assert [p.name for p in path.parent.iterdir()] == ["worker-status.json"]


@pytest.mark.unit
def test_unwritable_status_file_never_stops_the_worker(tmp_path):
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("x")
    drain = worker.DrainControl(str(blocker / "worker-status.json"))
    assert drain.write(0) is False
    assert drain.write(0) is False  # logged once, then skipped
    assert drain.claims_allowed()


@pytest.mark.unit
def test_status_file_path_comes_from_the_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("GRID_WORKER_STATUS_FILE", str(tmp_path / "x.json"))
    assert worker.DrainControl().status_file == str(tmp_path / "x.json")
    monkeypatch.delenv("GRID_WORKER_STATUS_FILE")
    assert worker.DrainControl().status_file == worker.DEFAULT_STATUS_FILE


# ── receipt checker (the deploy's side) ─────────────────────────────────────


def _r(**changes):
    base = {"protocol": 1, "pid": 42, "worker_id": 7, "draining": True, "drain_requested_at": 100.0,
            "active_jobs": 0, "drained": True, "updated_at": 101.0}
    base.update(changes)
    return base


@pytest.mark.unit
@pytest.mark.parametrize("data,pid,since,code", [
    (_r(), 42, 99.0, receipt.DRAINED),
    (_r(), 42, 100.0, receipt.DRAINED),
    (_r(active_jobs=1, drained=False), 42, 99.0, receipt.DRAINING),
    (_r(active_jobs=0, drained=False), 42, 99.0, receipt.DRAINING),
    (_r(), 42, 100.5, receipt.NOT_DRAINING),                      # left by an earlier request
    (_r(draining=False, drain_requested_at=None, drained=False), 42, 99.0, receipt.NOT_DRAINING),
    (_r(updated_at=99.5), 42, 99.0, receipt.NOT_DRAINING),        # written before the request
    (_r(active_jobs="0"), 42, 99.0, receipt.NOT_DRAINING),
    (_r(active_jobs=-1), 42, 99.0, receipt.NOT_DRAINING),
    (_r(), 43, 99.0, receipt.NO_RECEIPT),                         # another process's file
    (_r(pid=True), 1, 99.0, receipt.NO_RECEIPT),
    (_r(protocol=2), 42, 99.0, receipt.NO_RECEIPT),
    ([], 42, 99.0, receipt.NO_RECEIPT),
    (_r(draining=False, drained=False), 42, None, receipt.DRAINED),  # protocol probe only
    (_r(protocol=None), 42, None, receipt.NO_RECEIPT),
])
def test_receipt_classification(data, pid, since, code):
    assert receipt.classify(data, pid, since)[0] == code


@pytest.mark.unit
def test_receipt_cli_exit_codes(tmp_path, capsys):
    path = tmp_path / "s.json"
    assert receipt.main(["check", "--file", str(path), "--pid", "42"]) == receipt.NO_RECEIPT
    path.write_text("{not json")
    assert receipt.main(["check", "--file", str(path), "--pid", "42"]) == receipt.NO_RECEIPT
    path.write_text(json.dumps(_r()))
    assert receipt.main(["check", "--file", str(path), "--pid", "42", "--since", "99"]) == 0
    assert "drained" in capsys.readouterr().out
    assert receipt.main(["now"]) == 0
    float(capsys.readouterr().out)


# ── the main loop under a real SIGUSR1 ──────────────────────────────────────


@pytest.fixture
def restore_signals():
    saved = {s: signal.getsignal(s) for s in (signal.SIGUSR1, signal.SIGUSR2)}
    yield
    for sig, handler in saved.items():
        signal.signal(sig, handler)


@pytest.mark.unit
def test_main_loop_claims_nothing_while_draining_and_reports_drained_after_the_job(
        monkeypatch, tmp_path, restore_signals):
    """One job is running and has committed its side effects when SIGUSR1 arrives. The loop must not
    claim again, the receipt must say "running" until the job reports completion, then "drained"."""
    status = tmp_path / "worker-status.json"
    monkeypatch.setenv("GRID_WORKER_STATUS_FILE", str(status))
    monkeypatch.setattr("sys.argv", ["worker.py", "--coordinator", "http://coord", "--max-concurrent", "1"])
    for name, value in {"detect_cpu_cores": 4, "detect_ram_gb": 8, "detect_gpu": (None, None),
                        "detect_docker": False, "get_tailscale_ip": "127.0.0.1"}.items():
        monkeypatch.setattr(worker, name, lambda *a, _v=value, **k: _v)
    monkeypatch.setattr(worker, "probe_ollama",
                        lambda: {"available": False, "reason": "test", "models": []})

    claims: list[str] = []

    class Resp:
        def __init__(self, data):
            self._data = data

        def raise_for_status(self):
            return None

        def json(self):
            return self._data

    def post(url, *args, **kwargs):
        if url.endswith("/workers/register"):
            return Resp({"id": 7})
        if url.endswith("/jobs/claim"):
            claims.append(url)
            return Resp({"id": len(claims), "job_type": "DATA_PULL"} if len(claims) == 1
                        else {"status": "no_jobs"})
        return Resp({})

    monkeypatch.setattr(worker.requests, "post", post)

    job_started, job_release, job_done = threading.Event(), threading.Event(), threading.Event()

    def side_effecting_job(job, coordinator, worker_id):
        job_started.set()          # its rows are committed from here on
        job_release.wait(10)       # ...but completion is not reported yet
        job_done.set()

    monkeypatch.setattr(worker, "run_claimed_job", side_effecting_job)

    seen: list[dict] = []
    sleeps = {"n": 0}
    real_sleep = worker.time.sleep

    def sleep(_seconds):
        sleeps["n"] += 1
        if sleeps["n"] == 1:
            assert job_started.wait(5)
            os.kill(os.getpid(), signal.SIGUSR1)       # the deploy's drain request
            return
        seen.append(json.loads(status.read_text()))
        if sleeps["n"] == 3:
            job_release.set()                          # the job reports completion
            assert job_done.wait(5)
        if seen[-1]["drained"] or sleeps["n"] > 200:
            raise KeyboardInterrupt
        real_sleep(0.01)                               # let the pool mark the future done

    monkeypatch.setattr(worker.time, "sleep", sleep)
    worker.main()

    assert len(claims) == 1, "claimed again while draining"
    states = [(s["draining"], s["active_jobs"], s["drained"]) for s in seen]
    assert states[:2] == [(True, 1, False), (True, 1, False)]
    assert states[-1] == (True, 0, True)
    assert set(states[2:-1]) <= {(True, 1, False)}
    assert {s["pid"] for s in seen} == {os.getpid()} and seen[-1]["worker_id"] == 7
