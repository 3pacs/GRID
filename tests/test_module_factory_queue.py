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
from analysis.ledger_lock import LedgerBusy
from tests.test_module_factory import file_ledger, run_file, staged

ROOT = Path(__file__).resolve().parent.parent


def small_queue(days, **defaults) -> dict:
    base = {"version": 1, "status": "queued", "idea": "an idea", "source": "a test", "differs_from": "nothing earlier",
            "overlaps": []}
    return {"schema": Q.SCHEMA, "batch": {"max_queued_entries": 5, "max_queued_modules": 1000},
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


def args_for(qp, data, lp, ap, out):
    return qp, Q.sha256_file(qp), data, lp, ap, out


# The one side file reviewed for a queued entry: the frozen factory-macro/1 snapshot the macro run on the ledger
# declared, and of its series only the VIX close (bytes, dates against the staged SPY sessions and 15:00 timing checked).
REVIEWED_MACRO = "7348dce40c54c9c168f5f0bd13a88cd4051f0e44485fca477c5b42eae9aecae2"
REVIEWED_MACRO_FEATURES = {"VIX"}


def test_the_real_queue_is_bounded_and_every_queued_entry_is_a_run_the_factory_accepts():
    q = Q.load_queue()
    ids = [e["id"] for e in q["entries"]]
    assert len(ids) == len(set(ids))
    assert q["batch"] == {"max_queued_entries": 1, "max_queued_modules": 64}  # one small question at a time
    queued = [e for e in q["entries"] if e["status"] == "queued"]
    assert len(queued) <= 1
    for e in queued:
        body = Q.run_file(q, e)
        run = mf.RunFile.from_dict(body)
        assert run.run_id == f"mfq-{e['id']}-v{e['version']}" and run.first_session >= mf.DEV_FIRST
        assert Q.run_file(q, e) == body                                    # the same entry gives the same file
        assert not run.oi_archive_sha256                                   # no open-interest archive is reviewed for the queue
        macro = {f for f in run.features if mf.FEATURE_CLASS[f] == "macro"}
        assert (run.macro_sha256 or None) in (None, REVIEWED_MACRO) and macro <= REVIEWED_MACRO_FEATURES
        assert bool(macro) == bool(run.macro_sha256)                       # the one reviewed snapshot, and only for VIX
        assert not any(mf.FEATURE_CLASS[f] == "tape" for f in run.features)  # tape waits for a qualified volume history
        assert not any("unqualified" in mf.REGISTRY[f].get("measurement", "") for f in run.features)
        assert isinstance(e["overlaps"], list) and run.trial_count() <= 64
    rows = Q.status(q)
    assert all(r["why"] for r in rows if r["status"] == "blocked")
    burden = Q.search(q)
    assert burden["queue_modules"] == sum(r["modules"] for r in rows) > 10_000 and not burden["uncounted_entries"]
    assert burden["queue_entries"] == len(rows) and burden["ledger_modules_declared"] is None


def test_the_pilot_is_exactly_its_two_side_matched_modules():
    q = Q.load_queue()
    e = next(x for x in q["entries"] if x["id"] == "intraday-momentum-into-close")
    assert e["status"] == "retired" and "mfq-intraday-momentum-into-close-v1" in e["retired_reason"]   # it ran once
    run = mf.RunFile.from_dict(Q.run_file(q, e))
    assert run.modules() == ("F1&F1_shift30|z>=0.5&z>=0.5|long", "F1&F1_shift30|z<=0.5&z<=0.5|short")
    assert run.trial_count() == 2 and run.families() == ("SPY|change|15:00+close",)
    assert next(r["modules"] for r in Q.status(q) if r["id"] == e["id"]) == 2
    body = Q.run_file(q, e)
    for wrong in ("F1&F1_shift30|z>=0.5&z<=0.5|long", "F1&F1_shift30|z<=0.5&z>=0.5|short",      # mixed directions
                  "F1&F1_shift30|z>=0.5&z>=0.5|short", "F1&F1_shift30|z<=0.5&z<=0.5|long"):     # traded the other way
        assert wrong not in run.modules()
        assert wrong in mf.RunFile.from_dict({**body, "only_modules": []}).modules()   # the general terms would make it
    assert "standardized" in e["idea"].lower() and "raw sign" in e["idea"]


def test_the_second_batch_states_one_direction_each_and_one_is_runnable_at_a_time():
    q = Q.load_queue()
    by = {e["id"]: e for e in q["entries"]}
    stated = {                                                             # id: (status, the two names and no others)
        "vol-confirmed-momentum-into-close": ("retired", ("F2&F1|z>=0.5&z<=0.5|short", "F2&F1|z<=0.5&z>=0.5|long")),
        "high-vix-momentum-into-close": ("retired", ("VIX&F1|z>=0.5&z>=0.5|long", "VIX&F1|z>=0.5&z<=0.5|short")),
        "negative-gamma-momentum-into-close": ("blocked", ("NGEX&F1|z<=0.5&z>=0.5|long", "NGEX&F1|z<=0.5&z<=0.5|short")),
        "high-volume-momentum-into-close": ("blocked", ("VRDAY&F1|z>=0.5&z>=0.5|long", "VRDAY&F1|z>=0.5&z<=0.5|short")),
    }
    for name, (status, modules) in stated.items():
        e = by[name]
        run = mf.RunFile.from_dict(Q.run_file(q, e))                       # a parked entry is a well-formed run too
        assert e["status"] == status and run.modules() == modules and run.families() == ("SPY|change|15:00+close",)
        assert "after its unconditional form" in e["source"]               # chosen knowing the first result: said so
        general = mf.RunFile.from_dict({**Q.run_file(q, e), "only_modules": []}).modules()
        assert len(general) == 8 and set(modules) < set(general)           # six combinations are left out, by name
    ran = by["vol-confirmed-momentum-into-close"]
    assert ran["part_of"] == "cross-asset-x-price" and "mfq-intraday-momentum-into-close-v1" in ran["overlaps"]
    assert "mfq-vol-confirmed-momentum-into-close-v1" in ran["retired_reason"]                    # it ran once
    assert by["negative-gamma-momentum-into-close"]["part_of"] == "gamma-state-x-price"
    for name in ("negative-gamma-momentum-into-close", "high-volume-momentum-into-close"):
        assert "waiting for its" in by[name]["blocked_reason"]
    vix = by["high-vix-momentum-into-close"]                               # queued once its snapshot was reviewed; ran once
    assert "mfq-high-vix-momentum-into-close-v1" in vix["retired_reason"]
    assert vix["macro_sha256"] == REVIEWED_MACRO and "blocked_reason" not in vix
    assert "also been run and its result read" in vix["source"] and "never the same day's" in vix["source"]
    assert {"factory5-macro-20261119", "mfq-intraday-momentum-into-close-v1",
            "mfq-vol-confirmed-momentum-into-close-v1"} <= set(vix["overlaps"])
    assert not [r["id"] for r in Q.status(q) if r["status"] == "queued"]     # nothing is runnable until an input qualifies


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
    lambda q: q.pop("batch"),
    lambda q: q.update(extra=1),
    lambda q: q["batch"].update(max_queued_entries=1),                     # two entries are queued
    lambda q: q["batch"].update(max_queued_modules=7),                     # the synthetic queue's first entry has 8 modules
    lambda q: q["batch"].update(max_queued_modules="many"),
    lambda q: q["entries"][0].update(part_of="no-such-entry"),
    lambda q: q["entries"][0].pop("overlaps"),                             # a queued entry says what it overlaps
    lambda q: q["entries"][0].update(overlaps="factory1"),
    lambda q: q["entries"][0].update(overlaps=["a", "a"]),
    lambda q: q["entries"][0].update(part_of="first"),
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


def test_an_unchanged_refusal_is_said_once_and_declares_nothing(tmp_path):
    data, days = staged(tmp_path)
    q = small_queue(days)
    q["entries"][0].update(features=["OIR1A"], oi_archive_sha256="a" * 64)   # needs a file nobody passed
    qp = write(tmp_path, q)
    lp, ap = file_ledger(tmp_path)
    before = lp.read_bytes()
    code, first = Q.run_once(*args_for(qp, data, lp, ap, tmp_path / "runs"))
    assert code == 2 and first["held"] and not first["repeat"] and first["kind"] == "refused_before_declaring"
    assert first["run_id"] == "mfq-first-v1" and "frozen side input" in first["refused"]
    code, second = Q.run_once(*args_for(qp, data, lp, ap, tmp_path / "runs"))
    assert code == 2 and second["repeat"] and second["fingerprint"] == first["fingerprint"]
    fixed = tmp_path / "fixed.json"
    fixed.write_text(json.dumps(small_queue(days)))                        # a new reviewed file does not lift the hold
    code, third = Q.run_once(*args_for(fixed, data, lp, ap, tmp_path / "elsewhere"))
    assert code == 2 and third["repeat"] and third["fingerprint"] == first["fingerprint"]
    assert lp.read_bytes() == before and not (tmp_path / "elsewhere").exists()   # nothing declared, nothing started

    hold = Q.read_hold(lp)
    assert hold["schema"] == Q.HOLD_SCHEMA and hold["ledger_id"] == "factory-test" and hold["genesis_sha256"]
    assert hold["queue_sha256"] == Q.sha256_file(qp) and hold["run_file_sha256"] and not hold["oi_archive_passed"]
    assert hold["data_manifest_sha256"] == Q.sha256_file(data / "MANIFEST.json")
    for wrong in ("0" * 12, hold["fingerprint"][:8]):
        with pytest.raises(Q.QueueError):
            Q.release(lp, wrong)
    done = Q.release(lp, hold["fingerprint"][:12])
    assert (lp.parent / done["kept_as"]).exists() and Q.read_hold(lp) is None
    code, line = Q.run_once(*args_for(fixed, data, lp, ap, tmp_path / "runs"))
    assert code == 0 and line["run_id"] == "mfq-first-v1" and "not evidence across the queue" in line["note"]
    assert line["search"] == {"queue_entries": 3, "queue_modules": 16, "uncounted_entries": [], "ledger_modules_declared": 8}


def test_two_out_roots_on_one_ledger_cannot_both_run(tmp_path):
    data, days = staged(tmp_path)
    qp = write(tmp_path, small_queue(days))
    lp, ap = file_ledger(tmp_path)
    before = lp.read_bytes()
    rf, _body = run_file(tmp_path, days, run_id="by-hand-1")
    holder = subprocess.Popen(
        [sys.executable, "-c", "import sys, time\nsys.path.insert(0, sys.argv[2])\n"
                               "from analysis.ledger_lock import ledger_lock\n"
                               "with ledger_lock(sys.argv[1]):\n    print('locked', flush=True)\n    time.sleep(120)\n",
         str(lp), str(ROOT)], stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout.readline().strip() == "locked"                 # another process is mid-run on this ledger
        code, line = Q.run_once(*args_for(qp, data, lp, ap, tmp_path / "other-root"))
        assert code == 75 and line["busy"] and "held" not in line
        assert mf.main(["run", "--run-file", str(rf), "--data-dir", str(data), "--ledger", str(lp), "--anchor", str(ap),
                        "--out", str(tmp_path / "by-hand")]) == 75          # a run by hand meets the same lock
        with pytest.raises(LedgerBusy):
            Q.release(lp, "0" * 12)
        assert lp.read_bytes() == before and Q.read_hold(lp) is None
        assert not (tmp_path / "other-root").exists() and not (tmp_path / "by-hand").exists()
    finally:
        holder.kill()
        holder.wait()
    code, line = Q.run_once(*args_for(qp, data, lp, ap, tmp_path / "other-root"))
    assert code == 0 and line["run_id"] == "mfq-first-v1"                  # the lock went with its holder


def test_a_run_left_open_stops_the_queue_until_a_person_closes_it(tmp_path, monkeypatch):
    data, days = staged(tmp_path)
    qp = write(tmp_path, small_queue(days))
    lp, ap = file_ledger(tmp_path)
    args = args_for(qp, data, lp, ap, tmp_path / "runs")

    def stopped(*_a, **_k):
        raise KeyboardInterrupt                                            # the process dies after the declaration

    monkeypatch.setattr(mf, "build_rows", stopped)
    with pytest.raises(KeyboardInterrupt):
        Q.run_once(*args)
    monkeypatch.undo()
    left = lp.read_bytes()
    assert Q.declared(lse.Ledger(lp, anchor=ap)) == {"mfq-first-v1": "open"} and Q.read_hold(lp) is None

    code, line = Q.run_once(*args)
    assert code == 2 and line["kind"] == "open_run" and line["run_id"] == "mfq-first-v1" and not line["repeat"]
    assert "close-open" in line["next"]
    code, again = Q.run_once(*args)
    assert code == 2 and again["repeat"] and lp.read_bytes() == left       # no retry, no next entry
    Q.release(lp, line["fingerprint"])                                     # lifting the hold alone changes nothing
    code, line = Q.run_once(*args)
    assert code == 2 and line["kind"] == "open_run" and not line["repeat"] and lp.read_bytes() == left
    with pytest.raises(Q.QueueError, match="open run is mfq-first-v1"):
        Q.close_open(lp, ap, "mfq-second-v1", "wrong run")
    with pytest.raises(Q.QueueError, match="say why"):
        Q.close_open(lp, ap, "mfq-first-v1", "  ")
    assert Q.close_open(lp, ap, "mfq-first-v1", "the process was stopped")["closed"] == "mfq-first-v1"
    code, held = Q.run_once(*args)
    assert code == 2 and held["repeat"]                                    # closed, and still held until released
    Q.release(lp, held["fingerprint"])
    code, line = Q.run_once(*args)
    assert code == 0 and line["run_id"] == "mfq-second-v1"                 # the stopped entry is not run again
    runs = Q.declared(lse.Ledger(lp, anchor=ap))
    assert runs == {"mfq-first-v1": "abandoned", "mfq-second-v1": "result"}


def test_an_abandoned_run_holds_the_queue_too(tmp_path):
    data, days = staged(tmp_path)
    qp = write(tmp_path, small_queue(days))
    lp, ap = file_ledger(tmp_path)
    args = args_for(qp, data, lp, ap, tmp_path / "runs")
    bars = data / mf.DATA_FILE
    original = bars.read_bytes()
    bars.write_bytes(original + b"x")                                       # the staged file no longer matches its manifest
    code, line = Q.run_once(*args)
    assert code == 2 and line["kind"] == "abandoned" and line["run_id"] == "mfq-first-v1" and not line["repeat"]
    bars.write_bytes(original)
    code, again = Q.run_once(*args)
    assert code == 2 and again["repeat"]                                   # the data is whole again; a person still decides
    assert lse.summarize(lse.Ledger(lp, anchor=ap))["runs_declared"] == 1
    Q.release(lp, line["fingerprint"])
    code, line = Q.run_once(*args)
    assert code == 0 and line["run_id"] == "mfq-second-v1"


def test_an_entry_is_bound_to_the_earlier_runs_it_overlaps(tmp_path):
    data, days = staged(tmp_path)
    q = small_queue(days)
    again = {**q["entries"][0], "id": "again", "features": ["F10", "F11"], "horizons": ["60m", "30m"]}
    q["entries"] = [q["entries"][0], again]                                # shares F10 at 14:00+60m with the first run
    qp = write(tmp_path, q)
    lp, ap = file_ledger(tmp_path)
    code, line = Q.run_once(*args_for(qp, data, lp, ap, tmp_path / "runs"))
    assert code == 0 and line["run_id"] == "mfq-first-v1"
    recorded = lp.read_bytes()
    ledger = lse.Ledger(lp, anchor=ap)
    body = Q.run_file(q, again)
    assert Q.overlapping_runs(ledger, body) == ["mfq-first-v1"]
    assert Q.overlapping_runs(ledger, {**body, "features": ["F11"]}) == []                    # no shared feature
    assert Q.overlapping_runs(ledger, {**body, "horizons": ["30m"]}) == []                    # no shared window
    assert Q.overlapping_runs(ledger, {**body, "horizons": ["120m"]}) == []
    assert Q.overlapping_runs(ledger, {**body, "decision_times": ["15:00"], "horizons": ["close"]}) == []
    late = {"features": ["F10"], "decision_times": ["15:00"]}
    assert Q._windows({**late, "horizons": ["60m"]}) == Q._windows({**late, "horizons": ["close"]})  # one and the same hold
    assert Q.status(q, ledger)[1]["overlaps_on_ledger"] == ["mfq-first-v1"]

    code, line = Q.run_once(*args_for(qp, data, lp, ap, tmp_path / "runs"))                   # it names none
    assert code == 2 and line["kind"] == "refused_before_declaring" and "the ledger shows ['mfq-first-v1']" in line["refused"]
    assert lp.read_bytes() == recorded
    Q.release(lp, line["fingerprint"])
    again["overlaps"] = ["mfq-first-v1"]
    qp.write_text(json.dumps(q))
    code, line = Q.run_once(*args_for(qp, data, lp, ap, tmp_path / "runs"))
    assert code == 0 and line["run_id"] == "mfq-again-v1"


def test_only_the_reviewed_queue_file_runs(tmp_path):
    data, days = staged(tmp_path)
    qp = write(tmp_path, small_queue(days))
    lp, ap = file_ledger(tmp_path)
    before = lp.read_bytes()
    reviewed = Q.sha256_file(qp)
    other = small_queue(days)
    other["entries"][0]["features"] = ["F11"]
    qp.write_text(json.dumps(other))                                       # the file changed after its review
    code, line = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs")
    assert code == 78 and line["config"] and line["queue_sha256"] == Q.sha256_file(qp) != reviewed
    code, line = Q.run_once(qp, Q.sha256_file(qp), data, tmp_path / "no-ledger.jsonl", ap, tmp_path / "runs")
    assert code == 78 and line["config"]
    assert lp.read_bytes() == before and Q.read_hold(lp) is None and not (tmp_path / "runs").exists()


def test_the_bytes_that_were_checked_are_the_bytes_that_run(tmp_path, monkeypatch):
    data, days = staged(tmp_path)
    q = small_queue(days)
    qp = write(tmp_path, q)
    reviewed = Q.sha256_file(qp)
    lp, ap = file_ledger(tmp_path)
    other = small_queue(days)
    other["entries"][0].update(id="swapped", features=["F11"], z_thresholds=[1.5])
    reads, original_read = [], Path.read_bytes

    def counted(self):
        if self == qp:
            reads.append(1)
        return original_read(self)

    real_next = Q.next_entry

    def swap_then_pick(queue, ledger):
        qp.write_text(json.dumps(other))                                   # the file is replaced after it was read
        return real_next(queue, ledger)

    monkeypatch.setattr(Path, "read_bytes", counted)
    monkeypatch.setattr(Q, "next_entry", swap_then_pick)
    code, line = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs")
    monkeypatch.undo()
    assert code == 0 and line["run_id"] == "mfq-first-v1" and line["modules"] == 8   # the reviewed entry, not the swap
    assert reads == [1]                                                    # the queue's path was opened exactly once
    assert Q.sha256_file(qp) != reviewed                                   # and the swap really happened
    expected = Q.run_file(q, q["entries"][0])
    assert json.loads((tmp_path / "runs" / "mfq-first-v1.run.json").read_text()) == expected
    ledger = lse.Ledger(lp, anchor=ap)
    declared_files = [r["run_file"] for r in ledger.records if r["kind"] == lse.FACTORY_DECLARED]
    assert declared_files == [expected] and not (tmp_path / "runs" / "mfq-swapped-v1.run.json").exists()

    # the run file on disk is a record, not an input: a different file left in its place is refused, never run
    lp2, ap2 = file_ledger(tmp_path / "b") if (tmp_path / "b").mkdir() is None else None
    qp.write_text(json.dumps(q))
    (tmp_path / "runs2").mkdir()
    (tmp_path / "runs2" / "mfq-first-v1.run.json").write_text(json.dumps({**expected, "features": ["F11"]}))
    code, line = Q.run_once(qp, reviewed, data, lp2, ap2, tmp_path / "runs2")
    assert code == 2 and "differs from the entry" in line["refused"]
    assert not lse.summarize(lse.Ledger(lp2, anchor=ap2))["runs_declared"]

    # a swap inside the factory's own read window changes nothing either: the checked run file is handed over
    lp3, ap3 = file_ledger(tmp_path / "c") if (tmp_path / "c").mkdir() is None else None
    real_run = mf.run

    def swap_run_file_then_run(rf, *a, **k):
        Path(rf).write_text(json.dumps({**expected, "features": ["F11"]}))
        return real_run(rf, *a, **k)

    monkeypatch.setattr(mf, "run", swap_run_file_then_run)
    code, line = Q.run_once(qp, reviewed, data, lp3, ap3, tmp_path / "runs3")
    monkeypatch.undo()
    assert code == 0 and line["modules"] == 8
    assert [r["run_file"] for r in lse.Ledger(lp3, anchor=ap3).records if r["kind"] == lse.FACTORY_DECLARED] == [expected]


def test_a_queue_or_manifest_that_cannot_be_read_is_held_once(tmp_path):
    data, days = staged(tmp_path)
    qp = write(tmp_path, small_queue(days))
    reviewed = Q.sha256_file(qp)
    lp, ap = file_ledger(tmp_path)
    before = lp.read_bytes()
    manifest = data / "MANIFEST.json"
    manifest.rename(data / "MANIFEST.away")                                # the staged manifest cannot be read tonight
    code, first = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs")
    assert code == 2 and first["held"] and not first["repeat"] and first["kind"] == "refused_before_declaring"
    assert "FileNotFoundError" in first["refused"] and first["run_id"] is None
    hold = Q.read_hold(lp)
    assert hold["data_manifest_sha256"] is None and hold["queue_sha256"] == reviewed
    (data / "MANIFEST.away").rename(manifest)                              # readable again: still held, said once
    code, second = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs")
    assert code == 2 and second["repeat"] and second["fingerprint"] == first["fingerprint"]
    assert lp.read_bytes() == before and not (tmp_path / "runs").exists()
    Q.release(lp, first["fingerprint"])

    code, line = Q.run_once(tmp_path / "missing.json", reviewed, data, lp, ap, tmp_path / "runs")
    assert code == 2 and line["held"] and not line["repeat"] and "FileNotFoundError" in line["refused"]
    assert Q.read_hold(lp)["queue_sha256"] is None                         # a queue that cannot be read is held too
    code, again = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs")
    assert code == 2 and again["repeat"] and lp.read_bytes() == before
    Q.release(lp, line["fingerprint"])
    qp.write_text("{ not json")
    code, line = Q.run_once(qp, Q.sha256_file(qp), data, lp, ap, tmp_path / "runs")
    assert code == 2 and "not JSON" in line["refused"] and lp.read_bytes() == before
    Q.release(lp, line["fingerprint"])
    qp.write_text(json.dumps(small_queue(days)))
    code, line = Q.run_once(qp, Q.sha256_file(qp), data, lp, ap, tmp_path / "runs")
    assert code == 0 and line["run_id"] == "mfq-first-v1"


def test_a_wrong_code_stage_or_ledger_pin_changes_nothing(tmp_path, monkeypatch):
    data, days = staged(tmp_path)
    qp = write(tmp_path, small_queue(days))
    reviewed = Q.sha256_file(qp)
    lp, ap = file_ledger(tmp_path)
    before = (lp.read_bytes(), ap.read_bytes())
    good = dict(data_manifest_sha256=mf.check_data(data)[1], code_sha256=Q.code_digest(),
                ledger_head_sha256=lse.Ledger(lp, anchor=ap).head)

    def untouched():
        return (lp.read_bytes(), ap.read_bytes()) == before and Q.read_hold(lp) is None and not (tmp_path / "runs").exists()

    for name in good:                                                      # each pin alone, wrong: refused, nothing written
        code, line = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs", **{**good, name: "0" * 64})
        assert code == 78 and line["config"] and line[name] == good[name] and untouched()

    (tmp_path / "b").mkdir()
    other, _days = staged(tmp_path / "b", plant=0.9)                       # a different stage, valid in itself
    assert mf.check_data(other)[1] != good["data_manifest_sha256"]
    code, line = Q.run_once(qp, reviewed, other, lp, ap, tmp_path / "runs", **good)
    assert code == 78 and "not the approved stage" in line["refused"] and untouched()

    # the stage changes between the queue's check and the factory's own read: refused before the declaration
    real_check = mf.check_data
    monkeypatch.setattr(mf, "check_data", lambda d: (real_check(d)[0], "f" * 64))
    code, line = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs", **good)
    monkeypatch.undo()
    assert code == 2 and line["kind"] == "refused_before_declaring" and "not the approved one" in line["refused"]
    assert (lp.read_bytes(), ap.read_bytes()) == before
    Q.release(lp, line["fingerprint"])

    # a staged file altered under an untouched manifest: with the stage named, refused before the declaration
    bars = data / mf.DATA_FILE
    original = bars.read_bytes()
    bars.write_bytes(original + b"\0")
    code, line = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs2", **good)
    assert code == 2 and line["kind"] == "refused_before_declaring" and "does not match its manifest" in line["refused"]
    assert (lp.read_bytes(), ap.read_bytes()) == before and not (tmp_path / "runs2" / "mfq-first-v1").exists()
    Q.release(lp, line["fingerprint"])
    bars.write_bytes(original)

    code, line = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs3", **good)   # everything as approved: it runs
    assert code == 0 and line["run_id"] == "mfq-first-v1"
    ledger = lse.Ledger(lp, anchor=ap)
    assert [r["data_manifest_sha256"] for r in ledger.records if r["kind"] == lse.FACTORY_DECLARED] == [good["data_manifest_sha256"]]
    assert Q.code_digest() == good["code_sha256"]                          # the run loaded no factory code the digest missed
    code, line = Q.run_once(qp, reviewed, data, lp, ap, tmp_path / "runs3", **good)   # a one-time approval is spent
    assert code == 78 and "not in the state this run was approved on" in line["refused"]
    assert lse.summarize(lse.Ledger(lp, anchor=ap))["runs_declared"] == 1


def test_a_pinned_run_reads_only_its_own_checked_copy_of_the_stage(tmp_path, monkeypatch):
    def fresh(name):
        (tmp_path / name).mkdir()
        data, days = staged(tmp_path / name)
        qp = write(tmp_path / name, small_queue(days))
        lp, ap = file_ledger(tmp_path / name)
        pins = dict(data_manifest_sha256=mf.check_data(data)[1], code_sha256=Q.code_digest(),
                    ledger_head_sha256=lse.Ledger(lp, anchor=ap).head)
        return data, qp, lp, ap, pins, tmp_path / name / "runs"

    def result_of(lp, ap):
        return [r for r in lse.Ledger(lp, anchor=ap).records if r["kind"] == lse.FACTORY_RESULT][-1]

    def leftovers(runs):
        return [p.name for p in runs.glob(".*stage-*")]

    data, qp, lp, ap, pins, runs = fresh("clean")                          # the reference: nothing changes
    seen = []
    real_load = mf.load_bars
    monkeypatch.setattr(mf, "load_bars", lambda path, spec: (seen.append(Path(path)), real_load(path, spec))[1])
    code, line = Q.run_once(qp, Q.sha256_file(qp), data, lp, ap, runs, **pins)
    assert code == 0 and leftovers(runs) == []
    assert len(seen) == 1 and data not in seen[0].parents and seen[0].parent.parent.name == "stage"   # the copy was read
    clean = result_of(lp, ap)

    # the staged file is replaced right after the declaration, before any loader opens it: the checked bytes run
    data, qp, lp, ap, pins2, runs = fresh("swapped")
    assert pins2["data_manifest_sha256"] == pins["data_manifest_sha256"]   # the same stage, byte for byte
    real_declare = lse.record_factory_declared

    def declare_then_swap(ledger, **kw):
        real_declare(ledger, **kw)
        (data / mf.DATA_FILE).write_bytes(b"not the staged bars")
    monkeypatch.setattr(lse, "record_factory_declared", declare_then_swap)
    code, line = Q.run_once(qp, Q.sha256_file(qp), data, lp, ap, runs, **pins2)
    monkeypatch.setattr(lse, "record_factory_declared", real_declare)
    assert code == 0 and (data / mf.DATA_FILE).read_bytes() == b"not the staged bars" and leftovers(runs) == []
    swapped = result_of(lp, ap)
    assert (swapped["report_sha256"], swapped["frozen_sha256"]) == (clean["report_sha256"], clean["frozen_sha256"])

    # the bytes change while the copy is made: refused before the declaration, nothing written, nothing left behind
    data, qp, lp, ap, pins3, runs = fresh("torn")
    before = (lp.read_bytes(), ap.read_bytes())
    real_copy = mf.shutil.copyfile

    def torn_copy(source, target):
        real_copy(source, target)
        with open(target, "ab") as stream:
            stream.write(b"\0")
    monkeypatch.setattr(mf.shutil, "copyfile", torn_copy)
    code, line = Q.run_once(qp, Q.sha256_file(qp), data, lp, ap, runs, **pins3)
    monkeypatch.setattr(mf.shutil, "copyfile", real_copy)
    assert code == 2 and line["kind"] == "refused_before_declaring" and "does not match its manifest" in line["refused"]
    assert (lp.read_bytes(), ap.read_bytes()) == before and leftovers(runs) == []
    assert not (runs / "mfq-first-v1").exists()

    # a run that is not pinned reads the stage in place, as before: the same swap ends as an abandoned run
    data, days = staged(tmp_path / "torn" / "unpinned")
    lp, ap = file_ledger(tmp_path / "torn" / "unpinned")
    ledger = lse.Ledger(lp, anchor=ap)
    monkeypatch.setattr(lse, "record_factory_declared", lambda ledger, **kw: (real_declare(ledger, **kw), (data / mf.DATA_FILE).write_bytes(b"x"))[0])
    with pytest.raises(mf.RunFileError, match="does not match its manifest"):
        mf.run(run_file(tmp_path / "torn" / "unpinned", days)[0], data, ledger, tmp_path / "torn" / "unpinned" / "out")
    assert lse.summarize(lse.Ledger(lp, anchor=ap))["runs_abandoned"] == 1


def test_the_code_digest_follows_the_loaded_source(tmp_path, monkeypatch):
    package = tmp_path / "pinned_pkg_for_digest"
    package.mkdir()
    (package / "__init__.py").write_text("VALUE = 1\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    import importlib
    module = importlib.import_module("pinned_pkg_for_digest")
    try:
        assert Q.code_files(tmp_path) == [package / "__init__.py"]
        first = Q.code_digest(tmp_path)
        (package / "__init__.py").write_text("VALUE = 2\n")
        assert Q.code_digest(tmp_path) != first and len(first) == 64
    finally:
        sys.modules.pop(module.__name__, None)
    here = {f.relative_to(ROOT).as_posix() for f in Q.code_files()}
    assert {"analysis/module_factory.py", "analysis/module_factory_queue.py", "analysis/ledger_steered_exploration.py",
            "analysis/ledger_lock.py", "analysis/factory_stats.py"} <= here


def test_command_line_and_the_scheduler_script(tmp_path):
    data, days = staged(tmp_path)
    one = small_queue(days)
    one["entries"] = one["entries"][:1]
    qp = write(tmp_path, one)
    lp, ap = file_ledger(tmp_path)
    argv = ["run", "--queue", str(qp), "--queue-sha256", Q.sha256_file(qp), "--data-dir", str(data), "--ledger", str(lp),
            "--anchor", str(ap), "--out-root", str(tmp_path / "runs")]
    with pytest.raises(SystemExit):                                        # the stage and the code are named, always
        Q.main(argv)
    argv += ["--data-manifest-sha256", mf.check_data(data)[1], "--code-sha256", Q.code_digest()]
    assert Q.main(argv) == 0 and Q.main(argv) == 0                         # the second call is idle
    assert Q.main(argv + ["--ledger-head-sha256", "0" * 64]) == 78         # a one-time run on another ledger state
    assert Q.main(["status", "--queue", str(qp), "--ledger", str(lp), "--anchor", str(ap), "--data-dir", str(data)]) == 0
    assert Q.main(["release", "--ledger", str(lp), "--fingerprint", "0" * 12]) == 2          # there is no hold
    assert Q.main(["close-open", "--ledger", str(lp), "--anchor", str(ap), "--run-id", "x", "--reason", "y"]) == 2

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
    unpinned = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert unpinned.returncode == 78 and "FACTORY_QUEUE_SHA256 is not set" in unpinned.stderr
    env["FACTORY_QUEUE_SHA256"] = Q.sha256_file(qp)
    unpinned = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert unpinned.returncode == 78 and "FACTORY_DATA_MANIFEST_SHA256 is not set" in unpinned.stderr
    # the pins are read the way an operator reads them: from `status`, run as the script runs the module
    shown = subprocess.run([sys.executable, "-m", "analysis.module_factory_queue", "status", "--queue", str(qp),
                            "--data-dir", str(data), "--ledger", str(lp2), "--anchor", str(ap2)], cwd=ROOT,
                           env={**env, "PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1"},
                           capture_output=True, text=True)
    pins = json.loads(shown.stdout)
    assert pins["stage_files_match_manifest"] and pins["ledger_records"] == 1 and len(pins["ledger_head_sha256"]) == 64
    assert "analysis/module_factory.py" in pins["code_files"] and not any(f.startswith("tests/") for f in pins["code_files"])
    env.update(FACTORY_DATA_MANIFEST_SHA256=pins["data_manifest_sha256"], FACTORY_CODE_SHA256="0" * 64)
    wrong_code = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert wrong_code.returncode == 78 and "factory code is not the approved one" in wrong_code.stdout
    assert lse.summarize(lse.Ledger(lp2, anchor=ap2))["runs_declared"] == 0
    (tmp_path / "notified.txt").unlink()                                   # that refusal was said; start the count clean
    env["FACTORY_CODE_SHA256"] = pins["code_sha256"]

    def notices():
        return (tmp_path / "notified.txt").read_text().splitlines() if (tmp_path / "notified.txt").exists() else []

    ran = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert ran.returncode == 0, ran.stderr
    line = (tmp_path / "queue.log").read_text().strip().splitlines()[-1]
    assert line in ran.stdout and '"run_id": "mfq-first-v1"' in line and '"idle": false' in line
    assert notices() == ["module-factory-queue: mfq-first-v1: recorded"]   # which run and how it ended; no result
    assert lse.summarize(lse.Ledger(lp2, anchor=ap2))["runs_recorded"] == 1
    idle = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
    assert idle.returncode == 0 and '"idle": true' in idle.stdout
    assert len(notices()) == 1                                             # an idle night notifies nobody

    two = small_queue(days)                                                # a reviewed file whose next entry cannot start
    two["entries"][2].update(features=["OIR1A"], oi_archive_sha256="a" * 64)
    qp.write_text(json.dumps(two))
    for _night in range(2):                                                # the pin is stale: said once, then quiet
        stale = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
        assert stale.returncode == 78 and '"config": true' in stale.stdout
    assert notices()[1:] == ["module-factory-queue: no run: configuration refused"]
    env["FACTORY_QUEUE_SHA256"] = Q.sha256_file(qp)
    for _night in range(3):                                                # the refusal: one notice, then a quiet hold
        held = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True)
        assert held.returncode == 2 and '"held": true' in held.stdout
    assert notices()[2:] == ["module-factory-queue: mfq-second-v1: held"]
    assert not any(word in " ".join(notices()) for word in ("tested", "selected", "critical_t", "{"))
    assert '"repeat": true' in held.stdout
    assert lse.summarize(lse.Ledger(lp2, anchor=ap2))["runs_declared"] == 1  # three nights, nothing declared
    assert not (tmp_path / "nightly" / ".queue.lock").exists()              # the lock is the ledger's, not the out root's
    assert (lp2.parent / (lp2.name + ".lock")).exists()
