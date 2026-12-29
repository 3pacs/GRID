"""grid-worker's drain protocol: scripts/worker.py DrainControl and scripts/worker_drain_receipt.py.

The deploy restarts grid-worker only after a receipt saying it claims nothing more and runs no job
(review of #1838: the reaper retries a cut-off job, it does not undo one that already committed).
"""

from __future__ import annotations

import json
import os
import signal
import threading
import time

import pytest

from scripts import worker
from scripts import worker_drain_receipt as receipt
from tests.worker_clock import own_clock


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
    # Queued by the handler: claims close at once, the drain state changes only when applied.
    assert not drain.claims_allowed() and not drain.draining
    drain.apply_pending()
    assert drain.draining and not drain.claims_allowed()
    assert drain.status(1)["drained"] is False and drain.status(1)["active_jobs"] == 1
    assert drain.status(0)["drained"] is True
    assert drain.status(0)["drain_requested_at"] == 1000.0

    clock.t = 2000.0
    drain.request()  # a second request keeps the first instant
    drain.apply_pending()
    assert drain.status(0)["drain_requested_at"] == 1000.0

    drain.resume()
    drain.apply_pending()
    assert drain.claims_allowed()
    assert drain.status(0)["drained"] is False and drain.status(0)["drain_requested_at"] is None


@pytest.mark.unit
def test_queued_requests_apply_in_order():
    drain = worker.DrainControl("/nonexistent/x.json", clock=Clock())
    drain.request()
    drain.resume()
    drain.apply_pending()
    assert not drain.draining and drain.claims_allowed()
    drain.resume()
    drain.request()
    drain.apply_pending()
    assert drain.draining


@pytest.mark.unit
def test_status_file_is_replaced_whole_and_names_this_process(tmp_path):
    path = tmp_path / "run" / "worker-status.json"
    drain = worker.DrainControl(str(path), clock=Clock())
    drain.worker_id = 7
    assert drain.write(2) is True
    data = json.loads(path.read_text())
    boot_id, start_ticks = worker.process_identity()
    assert boot_id and isinstance(start_ticks, int)
    assert data == {
        "protocol": worker.DRAIN_PROTOCOL, "pid": os.getpid(), "boot_id": boot_id,
        "start_ticks": start_ticks, "worker_id": 7, "draining": False,
        "drain_requested_at": None, "active_jobs": 2, "drained": False, "updated_at": 1000.0,
    }
    # The deploy's reader sees the same identity for this process.
    assert receipt.process_identity(os.getpid()) == (boot_id, start_ticks)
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


LIVE = ("boot-A", 4200)


def _r(**changes):
    base = {"protocol": 1, "pid": 42, "boot_id": "boot-A", "start_ticks": 4200, "worker_id": 7,
            "draining": True, "drain_requested_at": 100.0, "active_jobs": 0, "drained": True,
            "updated_at": 101.0}
    base.update(changes)
    return base


def _fake_proc(root, pid, ticks, boot="boot-A"):
    (root / "sys/kernel/random").mkdir(parents=True, exist_ok=True)
    (root / "sys/kernel/random/boot_id").write_text(boot + "\n")
    (root / str(pid)).mkdir(exist_ok=True)
    (root / str(pid) / "stat").write_text(
        f"{pid} (a) b) S 1 {pid} {pid} 0 -1 4194560 " + "0 " * 12 + f"{ticks} 0 0\n")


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
    # Same pid, another process lifetime: an earlier boot, or an earlier process that had the pid.
    (_r(boot_id="boot-B"), 42, None, receipt.NO_RECEIPT),
    (_r(start_ticks=1), 42, None, receipt.NO_RECEIPT),
    (_r(start_ticks="4200"), 42, None, receipt.NO_RECEIPT),
    (_r(boot_id=None), 42, 99.0, receipt.NO_RECEIPT),
])
def test_receipt_classification(data, pid, since, code):
    assert receipt.classify(data, pid, since, LIVE)[0] == code


@pytest.mark.unit
@pytest.mark.parametrize("live", [None, (None, 4200), ("boot-A", None)])
def test_unreadable_live_identity_is_no_receipt(live):
    assert receipt.classify(_r(), 42, 99.0, live)[0] == receipt.NO_RECEIPT


@pytest.mark.unit
def test_process_identity_reads_field_22_past_a_command_name_with_parentheses(tmp_path):
    _fake_proc(tmp_path, 42, 4200)
    assert receipt.process_identity(42, str(tmp_path)) == ("boot-A", 4200)
    assert worker.process_identity(42, str(tmp_path)) == ("boot-A", 4200)
    assert receipt.process_identity(43, str(tmp_path)) == ("boot-A", None)


@pytest.mark.unit
def test_receipt_cli_exit_codes(tmp_path, capsys):
    path = tmp_path / "s.json"
    proc = tmp_path / "proc"
    _fake_proc(proc, 42, 4200)
    base = ["check", "--file", str(path), "--pid", "42", "--proc-root", str(proc)]
    assert receipt.main(base) == receipt.NO_RECEIPT
    path.write_text("{not json")
    assert receipt.main(base) == receipt.NO_RECEIPT
    path.write_text(json.dumps(_r()))
    assert receipt.main([*base, "--since", "99"]) == 0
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
    real_sleep = time.sleep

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

    own_clock(monkeypatch, sleep=sleep)
    worker.main()

    assert len(claims) == 1, "claimed again while draining"
    states = [(s["draining"], s["active_jobs"], s["drained"]) for s in seen]
    assert states[:2] == [(True, 1, False), (True, 1, False)]
    assert states[-1] == (True, 0, True)
    assert set(states[2:-1]) <= {(True, 1, False)}
    assert {s["pid"] for s in seen} == {os.getpid()} and seen[-1]["worker_id"] == 7


@pytest.mark.unit
@pytest.mark.parametrize("arrives", ["mid_claim", "after_check"])
def test_drain_arriving_mid_claim_admits_no_further_claim(monkeypatch, tmp_path, restore_signals, arrives):
    """Codex on #1935: a SIGUSR1 handled between the claim check and the claim request must not
    be followed by that claim. Here the signal arrives while the first claim is in flight, with a
    second slot free: no claim may start while the drain is applied, and none after it."""
    status = tmp_path / "worker-status.json"
    monkeypatch.setenv("GRID_WORKER_STATUS_FILE", str(status))
    monkeypatch.setattr("sys.argv", ["worker.py", "--coordinator", "http://coord", "--max-concurrent", "2"])
    for name, value in {"detect_cpu_cores": 4, "detect_ram_gb": 8, "detect_gpu": (None, None),
                        "detect_docker": False, "get_tailscale_ip": "127.0.0.1"}.items():
        monkeypatch.setattr(worker, name, lambda *a, _v=value, **k: _v)
    monkeypatch.setattr(worker, "probe_ollama",
                        lambda: {"available": False, "reason": "test", "models": []})

    controls: list = []

    class Recording(worker.DrainControl):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            controls.append(self)
            self.checks = 0

        def claims_allowed(self):
            allowed = super().claims_allowed()
            self.checks += 1
            if arrives == "after_check" and self.checks == 1:
                # Exactly the window Codex named: the check has said yes, the claim is not sent yet.
                os.kill(os.getpid(), signal.SIGUSR1)
            return allowed

    monkeypatch.setattr(worker, "DrainControl", Recording)
    claims: list[bool] = []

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
            claims.append(controls[0].draining)
            if len(claims) == 1 and arrives == "mid_claim":
                os.kill(os.getpid(), signal.SIGUSR1)   # the drain lands mid-claim
            return Resp({"id": len(claims), "job_type": "BACKTEST"})
        return Resp({})

    monkeypatch.setattr(worker.requests, "post", post)
    release = threading.Event()
    monkeypatch.setattr(worker, "run_claimed_job", lambda *a: release.wait(10))
    real_sleep = time.sleep
    seen: list[dict] = []

    def sleep(_seconds):
        if status.exists():
            seen.append(json.loads(status.read_text()))
        if len(seen) == 3:
            release.set()
        if (seen and seen[-1]["drained"]) or len(seen) > 200:
            raise KeyboardInterrupt
        real_sleep(0.01)

    own_clock(monkeypatch, sleep=sleep)
    worker.main()

    assert claims == [False], "a claim was sent after the drain request arrived"
    assert seen[-1]["drained"] is True and seen[-1]["active_jobs"] == 0
    assert all(s["active_jobs"] == 1 for s in seen[:-1] if s["draining"])


@pytest.mark.unit
def test_a_drain_nobody_ends_expires(monkeypatch):
    """Reviewer note B on #1935: a deploy that dies mid-drain must not stop the worker for good."""
    monkeypatch.setenv("GRID_WORKER_DRAIN_MAX_S", "600")
    clock = Clock()
    drain = worker.DrainControl("/nonexistent/x.json", clock=clock)
    drain.request()
    drain.apply_pending()
    clock.t += 600
    drain.apply_pending()
    assert drain.draining                      # at the bound: still draining
    clock.t += 1
    drain.apply_pending()
    assert not drain.draining and drain.claims_allowed()


@pytest.mark.unit
@pytest.mark.parametrize("value", [None, "", "nonsense"])
def test_drain_bound_defaults_to_six_deploy_waits(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("GRID_WORKER_DRAIN_MAX_S", raising=False)
    else:
        monkeypatch.setenv("GRID_WORKER_DRAIN_MAX_S", value)
    assert worker.DrainControl("/nonexistent/x.json").drain_max_s == worker.DEFAULT_DRAIN_MAX_S == 1800.0


@pytest.mark.unit
def test_resume_rewrites_the_status_file_and_claiming_restarts(monkeypatch, tmp_path, restore_signals):
    status = tmp_path / "worker-status.json"
    monkeypatch.setenv("GRID_WORKER_STATUS_FILE", str(status))
    monkeypatch.setattr("sys.argv", ["worker.py", "--coordinator", "http://coord", "--max-concurrent", "1"])
    for name, value in {"detect_cpu_cores": 4, "detect_ram_gb": 8, "detect_gpu": (None, None),
                        "detect_docker": False, "get_tailscale_ip": "127.0.0.1"}.items():
        monkeypatch.setattr(worker, name, lambda *a, _v=value, **k: _v)
    monkeypatch.setattr(worker, "probe_ollama",
                        lambda: {"available": False, "reason": "test", "models": []})
    claims: list[int] = []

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
            claims.append(1)
            return Resp({"status": "no_jobs"})
        return Resp({})

    monkeypatch.setattr(worker.requests, "post", post)
    seen: list[tuple] = []
    n = {"sleeps": 0}

    def sleep(_seconds):
        n["sleeps"] += 1
        data = json.loads(status.read_text())
        seen.append((data["draining"], data["drained"], len(claims)))
        if n["sleeps"] == 1:
            os.kill(os.getpid(), signal.SIGUSR1)
        elif n["sleeps"] == 3:
            os.kill(os.getpid(), signal.SIGUSR2)
        elif n["sleeps"] == 5:
            raise KeyboardInterrupt

    own_clock(monkeypatch, sleep=sleep)
    worker.main()
    # pass 1 claims; passes 2-3 drain (no claim); pass 4 writes the resumed state and claims again.
    assert seen[1][:2] == (True, True) and seen[2][:2] == (True, True)
    assert seen[1][2] == seen[2][2] == 1
    assert seen[3][:2] == (False, False) and seen[3][2] == 2
