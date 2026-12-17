"""Idea queue for the intraday module factory: the file loads, its order is kept, each entry gets one look."""
import copy
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from analysis import ledger_steered_exploration as lse
from analysis import module_factory as mf
from analysis import module_factory_queue as Q
from tests.test_module_factory import file_ledger, staged

ROOT = Path(__file__).resolve().parent.parent


def small_queue(days, **defaults) -> dict:
    base = {"version": 1, "status": "queued", "idea": "an idea", "source": "a test", "differs_from": "nothing earlier"}
    return {"schema": Q.SCHEMA,
            "defaults": {"first_session": days[0], "last_session": days[-1], "decision_times": ["14:00"], "horizons": ["60m"],
                         "z_thresholds": [1.0], "perms": 199, "seed": 1, "min_n": 30, "z_history": 20, **defaults},
            "entries": [
                {**base, "id": "first", "features": ["F1", "F10"]},
                {**base, "id": "blocked-one", "status": "blocked", "blocked_reason": "needs a frozen input", "features": ["F1"]},
                {**base, "id": "second", "features": ["F11"], "horizons": ["30m"], "z_thresholds": [1.5]},
            ]}


def write(root, q):
    p = root / "queue.json"
    p.write_text(json.dumps(q))
    return p


def test_the_real_queue_loads_and_every_queued_entry_is_a_run_the_factory_accepts():
    q = Q.load_queue()
    ids = [e["id"] for e in q["entries"]]
    assert len(ids) == len(set(ids))
    queued = [e for e in q["entries"] if e["status"] == "queued"]
    assert queued
    for e in queued:
        body = Q.run_file(q, e)
        run = mf.RunFile.from_dict(body)
        assert run.run_id == f"mfq-{e['id']}-v{e['version']}" and run.first_session >= mf.DEV_FIRST
        assert Q.run_file(q, e) == body                                    # the same entry gives the same file
        assert not run.oi_archive_sha256 and not run.macro_sha256          # a queued entry needs no file nobody staged
    assert all(row["modules"] > 0 for row in Q.status(q) if row["status"] == "queued")


@pytest.mark.parametrize("change", [
    lambda q: q["entries"][0].pop("idea"),
    lambda q: q["entries"][0].update(differs_from="  "),
    lambda q: q["entries"][1].pop("blocked_reason"),
    lambda q: q["entries"][0].update(colour="blue"),
    lambda q: q["entries"][0].update(run_id="mine"),
    lambda q: q["entries"][0].update(symbol="QQQ"),
    lambda q: q["entries"].append(copy.deepcopy(q["entries"][0])),
    lambda q: q["entries"][0].update(features=["NOT_A_FEATURE"]),
    lambda q: q["entries"][0].update(first_session="2019-01-02"),          # before the development days: the holdout
    lambda q: q["entries"][0].update(version="1"),
    lambda q: q["defaults"].pop("decision_times"),
    lambda q: q["defaults"].update(bogus=1),
    lambda q: q.update(schema="other/1"),
])
def test_queue_files_it_refuses(tmp_path, change):
    q = small_queue(["2023-01-03", "2024-03-01"])
    change(q)
    with pytest.raises(Q.QueueError):
        Q.load_queue(write(tmp_path, q))


def test_the_queue_runs_in_order_and_each_entry_gets_one_look(tmp_path):
    data, days = staged(tmp_path)
    qp = write(tmp_path, small_queue(days))
    lp, ap = file_ledger(tmp_path)
    ledger = lse.Ledger(lp, anchor=ap)
    q = Q.load_queue(qp)
    assert Q.next_entry(q, ledger)["id"] == "first"
    rep = Q.run_next(qp, data, ledger, tmp_path / "runs")
    assert rep["run_id"] == "mfq-first-v1" and rep["trial_count"] == 8 and not rep["promotion_allowed"]
    assert json.loads((tmp_path / "runs" / "mfq-first-v1.run.json").read_text()) == Q.run_file(q, q["entries"][0])
    assert (tmp_path / "runs" / "mfq-first-v1" / "report.md").exists()
    assert Q.next_entry(q, ledger)["id"] == "second"                        # the blocked entry is passed over
    rep2 = Q.run_next(qp, data, ledger, tmp_path / "runs")
    assert rep2["run_id"] == "mfq-second-v1" and rep2["trial_count"] == 4   # its own horizon and threshold, the defaults' time
    st = {s["id"]: s for s in Q.status(q, lse.Ledger(lp, anchor=ap))}
    assert st["first"]["run"] == st["second"]["run"] == "result" and st["blocked-one"]["run"] is None
    assert Q.run_next(qp, data, ledger, tmp_path / "runs") is None          # nothing left: idle, not an error
    summary = lse.summarize(lse.Ledger(lp, anchor=ap))
    assert (summary["runs_declared"], summary["runs_recorded"], summary["candidates_declared"]) == (2, 2, 12)
    bumped = small_queue(days)
    bumped["entries"][0]["version"] = 2                                     # a changed entry is a new version
    assert Q.next_entry(Q.load_queue(write(tmp_path, bumped)), ledger)["id"] == "first"


def test_a_run_the_factory_abandons_is_not_tried_again(tmp_path):
    data, days = staged(tmp_path)
    qp = write(tmp_path, small_queue(days))
    lp, ap = file_ledger(tmp_path)
    ledger = lse.Ledger(lp, anchor=ap)
    bars = data / mf.DATA_FILE
    original = bars.read_bytes()
    bars.write_bytes(original + b"x")                                       # the staged file no longer matches its manifest
    with pytest.raises(Exception):
        Q.run_next(qp, data, ledger, tmp_path / "runs")
    bars.write_bytes(original)
    q = Q.load_queue(qp)
    assert {s["id"]: s["run"] for s in Q.status(q, ledger)}["first"] == "abandoned"
    assert Q.next_entry(q, ledger)["id"] == "second"                        # the queue moves on; the entry needs a new version


def test_leftovers_from_an_attempt_the_ledger_never_saw(tmp_path):
    data, days = staged(tmp_path)
    q = small_queue(days)
    qp = write(tmp_path, q)
    lp, ap = file_ledger(tmp_path)
    ledger = lse.Ledger(lp, anchor=ap)
    runs = tmp_path / "runs"
    runs.mkdir()
    (runs / "mfq-first-v1.run.json").write_text(json.dumps({"run_id": "mfq-first-v1", "other": True}))
    with pytest.raises(Q.QueueError, match="differs from the entry"):
        Q.run_next(qp, data, ledger, runs)
    (runs / "mfq-first-v1.run.json").write_text(json.dumps(Q.run_file(q, q["entries"][0])))
    (runs / "mfq-first-v1").mkdir()
    with pytest.raises(Q.QueueError, match="never declared"):
        Q.run_next(qp, data, ledger, runs)
    assert not lse.summarize(lse.Ledger(lp, anchor=ap))["runs_declared"]    # neither refusal touched the ledger
    (runs / "mfq-first-v1").rmdir()
    assert Q.run_next(qp, data, ledger, runs)["run_id"] == "mfq-first-v1"   # the same run file is reused as written


def test_an_entry_may_queue_two_feature_modules(tmp_path):
    data, days = staged(tmp_path)
    q = small_queue(days)
    q["entries"] = [{**q["entries"][0], "id": "pairs", "features": ["F1", "F10"], "pairs": [["F10", "F1"]], "singles": False}]
    qp = write(tmp_path, q)
    lp, ap = file_ledger(tmp_path)
    assert Q.status(Q.load_queue(qp))[0]["modules"] == 8
    rep = Q.run_next(qp, data, lse.Ledger(lp, anchor=ap), tmp_path / "runs")
    assert rep["run_id"] == "mfq-pairs-v1" and set(rep["classes"]) == {"pair:price+price"}
    q["entries"][0]["pairs"] = [["F10", "F2"]]                             # F2 is not among the entry's features
    with pytest.raises(Q.QueueError, match="the factory refuses its run file"):
        Q.load_queue(write(tmp_path, q))


def test_an_entry_that_needs_a_frozen_input_is_refused_until_it_is_passed(tmp_path):
    data, days = staged(tmp_path)
    q = small_queue(days)
    q["entries"][0].update(features=["OIR1A"], oi_archive_sha256="a" * 64)
    qp = write(tmp_path, q)
    lp, ap = file_ledger(tmp_path)
    with pytest.raises(Q.QueueError, match="frozen side input"):
        Q.run_next(qp, data, lse.Ledger(lp, anchor=ap), tmp_path / "runs")
    assert not lse.summarize(lse.Ledger(lp, anchor=ap))["runs_declared"]


def test_command_line_and_the_scheduler_script(tmp_path):
    data, days = staged(tmp_path)
    one = small_queue(days)
    one["entries"] = one["entries"][:1]
    qp = write(tmp_path, one)
    lp, ap = file_ledger(tmp_path)
    argv = ["run", "--queue", str(qp), "--data-dir", str(data), "--ledger", str(lp), "--anchor", str(ap),
            "--out-root", str(tmp_path / "runs")]
    assert Q.main(argv) == 0 and Q.main(argv) == 0                         # the second call is idle
    assert Q.main(["status", "--queue", str(qp), "--ledger", str(lp), "--anchor", str(ap)]) == 0
    bad = tmp_path / "bad-queue.json"
    bad.write_text(json.dumps({"schema": "other/1"}))
    assert Q.main(["run", "--queue", str(bad), "--data-dir", str(data), "--ledger", str(lp), "--anchor", str(ap),
                   "--out-root", str(tmp_path / "runs")]) == 2

    script = ROOT / "scripts" / "module_factory_queue_nightly.sh"
    env = {k: v for k, v in os.environ.items() if not k.startswith("FACTORY_")}
    missing = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert missing.returncode == 78 and "FACTORY_PYTHON is not set" in missing.stderr
    (tmp_path / "second").mkdir()
    lp2, ap2 = file_ledger(tmp_path / "second")
    note = tmp_path / "notify.sh"
    note.write_text("#!/usr/bin/env bash\nprintf '%s\\n' \"$1\" >> \"$(dirname \"$0\")/notified.txt\"\n")
    note.chmod(0o755)
    env.update(FACTORY_PYTHON=sys.executable, FACTORY_DATA_DIR=str(data), FACTORY_LEDGER=str(lp2), FACTORY_ANCHOR=str(ap2),
               FACTORY_OUT_ROOT=str(tmp_path / "nightly"), FACTORY_QUEUE_LOG=str(tmp_path / "queue.log"),
               FACTORY_QUEUE_NOTIFY=str(note), FACTORY_QUEUE=str(qp))
    ran = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert ran.returncode == 0, ran.stderr
    line = (tmp_path / "queue.log").read_text().strip().splitlines()[-1]
    assert line in ran.stdout and '"run_id": "mfq-first-v1"' in line and '"idle": false' in line
    assert (tmp_path / "notified.txt").read_text().count("mfq-first-v1") == 1
    assert lse.summarize(lse.Ledger(lp2, anchor=ap2))["runs_recorded"] == 1
    idle = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert idle.returncode == 0 and '"idle": true' in idle.stdout
    assert (tmp_path / "notified.txt").read_text().count("\n") == 1          # an idle night notifies nobody
    env["FACTORY_QUEUE"] = str(bad)
    refused = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert refused.returncode == 2 and '"ok": false' in refused.stdout
    assert (tmp_path / "notified.txt").read_text().count("\n") == 2          # a refusal does
    assert lse.summarize(lse.Ledger(lp2, anchor=ap2))["runs_declared"] == 1
