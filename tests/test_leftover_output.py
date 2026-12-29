"""Output from a thread that an earlier test left running stays out of capsys (tests/leftover_output.py)."""
import json
import queue
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from loguru import logger

from config import scrubbed_stderr
from tests import leftover_output


@pytest.fixture
def left_by_an_earlier_test(monkeypatch):
    """Start a thread as if an earlier test had, and let it act during this one."""
    go, threads = threading.Event(), []

    def start(target):
        with monkeypatch.context() as earlier:
            earlier.setattr(leftover_output, "current_test", "tests/test_earlier.py::test_leaves_a_thread")
            thread = threading.Thread(target=lambda: (go.wait(10), target()), daemon=True)
            thread.start()
        threads.append(thread)

    def act():
        go.set()
        for thread in threads:
            thread.join(10)

    yield start, act
    act()
    leftover_output.diverted.pop("tests/test_earlier.py::test_leaves_a_thread", None)


@pytest.fixture
def console_log():
    sink = logger.add(scrubbed_stderr, format="2026-12-29 11:09:58 | {message}")
    yield
    logger.remove(sink)


def test_a_late_log_line_does_not_reach_another_tests_receipt(left_by_an_earlier_test, console_log, capsys):
    start, act = left_by_an_earlier_test
    start(lambda: logger.warning("late line from an earlier test"))
    act()
    print(json.dumps({"status": "ABORTED"}), file=sys.stderr)
    assert json.loads(capsys.readouterr().err) == {"status": "ABORTED"}
    assert leftover_output.diverted["tests/test_earlier.py::test_leaves_a_thread"] >= 1


def test_a_thread_started_by_a_left_thread_is_left_too(left_by_an_earlier_test, capsys):
    start, act = left_by_an_earlier_test

    def restart():
        child = threading.Thread(target=lambda: print("late"))
        child.start()
        child.join(10)

    start(restart)
    act()
    assert capsys.readouterr().out == ""


def test_this_tests_own_threads_are_captured(console_log, capsys):
    thread = threading.Thread(target=lambda: (print("own"), logger.warning("own log")))
    thread.start()
    thread.join(10)
    output = capsys.readouterr()
    assert output.out == "own\n" and "own log" in output.err


def test_a_pooled_worker_belongs_to_whoever_submitted_the_work(monkeypatch, capsys):
    with ThreadPoolExecutor(max_workers=1) as pool:
        with monkeypatch.context() as earlier:
            earlier.setattr(leftover_output, "current_test", "tests/test_earlier.py::test_first_use")
            first = pool.submit(threading.get_ident).result(10)
        assert pool.submit(lambda: (print("from this test"), threading.get_ident())[1]).result(10) == first
    assert capsys.readouterr().out == "from this test\n"


def test_the_summary_names_the_test_that_left_the_thread():
    assert leftover_output.summary_lines({"tests/test_a.py::test_b": 3}) == [
        "    3 write(s) from a thread left by tests/test_a.py::test_b"]


@pytest.fixture(scope="module")
def shared_worker():
    """One queue-driven worker for the whole module, started by whichever test asks first."""
    requests: queue.Queue = queue.Queue()

    def serve():
        while (request := requests.get()) is not None:
            text, done = request
            print(text)
            done.set()

    worker = threading.Thread(target=serve, daemon=True)
    worker.start()

    def ask(text):
        done = threading.Event()
        requests.put((text, done))
        assert done.wait(10)

    yield ask
    requests.put(None)
    worker.join(10)


@pytest.mark.parametrize("turn", ["first", "second"])
def test_a_worker_shared_by_a_module_fixture_is_captured_in_every_test(shared_worker, capsys, turn):
    shared_worker(f"for the {turn} test")
    assert capsys.readouterr().out == f"for the {turn} test\n"


@pytest.mark.parametrize(("scope", "nodeid", "inside", "outside"), [
    ("module", "tests/test_a.py", "tests/test_a.py::test_x", "tests/test_ab.py::test_x"),
    ("class", "tests/test_a.py::TestA", "tests/test_a.py::TestA::test_x", "tests/test_a.py::test_x"),
    ("package", "tests/contracts", "tests/contracts/test_a.py::test_x", "tests/test_a.py::test_x"),
    ("session", "", "tests/test_a.py::test_x", None),
])
def test_a_shared_thread_belongs_to_its_fixtures_scope_only(monkeypatch, scope, nodeid, inside, outside):
    with leftover_output.fixture_setup(scope, nodeid):
        shared = leftover_output.owner()
    monkeypatch.setattr(leftover_output, "current_test", inside)
    assert leftover_output._is_current(shared)
    if outside is not None:
        monkeypatch.setattr(leftover_output, "current_test", outside)
        assert not leftover_output._is_current(shared)
