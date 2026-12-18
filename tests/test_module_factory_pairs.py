"""Two-feature modules of the intraday factory: a pair fires only when both of its features' rules hold."""
import json

import pytest

from analysis import ledger_steered_exploration as lse
from analysis import module_factory as mf
from tests.test_module_factory import file_ledger, run_file, staged


def body_for(days, **over):
    return {"run_id": "pairs-test-1", "first_session": days[0], "last_session": days[-1], "decision_times": ["14:00"],
            "horizons": ["60m"], "features": ["F1", "F10", "F11", "F1_shift30"], "z_thresholds": [1.0], "perms": 199,
            "seed": 1, "min_n": 30, "z_history": 20, **over}


def test_names_counts_and_classes():
    days = ["2023-01-03", "2024-03-01"]
    plain = mf.RunFile.from_dict(body_for(days))
    run = mf.RunFile.from_dict(body_for(days, pairs=[["F10", "F1"], ["F11", "F1_shift30"]]))
    singles = plain.modules()
    assert run.modules()[:len(singles)] == singles                      # the one-feature modules are untouched, and first
    pairs = run.modules()[len(singles):]
    assert len(pairs) == 2 * (2 * 2) * 2 and run.trial_count() == len(singles) + len(pairs)
    assert pairs[0] == "F10&F1|z>=1&z>=1|long" and "F10&F1|z<=1&z>=1|short" in pairs
    assert all(len(m.split("|")) == 3 for m in pairs)
    assert mf.module_features(pairs[0]) == ("F10", "F1") and mf.module_class(pairs[0]) == "pair:price+price"
    assert mf.module_class("F10|z>=1|long") == "price"
    assert run.class_counts() == {"price": 16, "pair:price+price": 16}

    only = mf.RunFile.from_dict(body_for(days, pairs=[["F10", "F1"]], singles=False, pair_z_thresholds=[0.5, 1.5]))
    assert len(only.modules()) == (2 * 2) ** 2 * 2 and set(only.class_counts()) == {"pair:price+price"}
    assert "F10&F1|z>=0.5&z<=1.5|long" in only.modules()

    mixed = mf.RunFile.from_dict(body_for(days, features=["F10", "VR30", "MON"], pairs=[["VR30", "F10"], ["MON", "F10"]],
                                          singles=False))
    names = mixed.modules()
    assert "MON&F10|on&z>=1|long" in names and len(names) == (4 + 2) * 2      # a flag has the one rule "on"
    assert mixed.class_counts() == {"pair:price+tape": 8, "pair:calendar+price": 4}
    assert mf.signal_name("SPY|change|14:00+60m", names[0]) == "14:00|VR30&F10|z>=1&z>=1"


@pytest.mark.parametrize("over", [
    {"pairs": [["F10", "F10"]]},
    {"pairs": [["F10", "F2"]]},                                  # F2 is not among this run's features
    {"pairs": [["F10", "NOPE"]]},
    {"pairs": [["F10", "F1"], ["F1", "F10"]]},                   # the same pair, named the other way round
    {"pairs": [["F10", "F1", "F11"]]},
    {"pairs": "F10&F1"},
    {"pairs": [["F10", 1]]},
    {"pair_z_thresholds": [1.0]},                                # without pairs
    {"pairs": [["F10", "F1"]], "pair_z_thresholds": [1.0, 1.0]},
    {"pairs": [["F10", "F1"]], "pair_z_thresholds": [9.0]},
    {"singles": False},                                          # nothing left to test
    {"z_thresholds": [0.5000001]},                               # its name says z>=0.5: it would run at another value
    {"z_thresholds": [0.5000001, 0.5000002]},                    # two values, one name
    {"pairs": [["F10", "F1"]], "pair_z_thresholds": [0.5000001]},
    {"pairs": [["F10", "F1"]], "pair_z_thresholds": [0.5000001, 0.5000002]},
    {"pairs": [["F10", "F1"]], "z_thresholds": [1.0000001]},     # a pair inherits the run's thresholds
    {"pairs": [["F10", "NOPE"]], "class_shares": {"price": 1.0}},  # refused as a bad pair, not a lookup error
    {"pairs": [["F10", "F1"]], "singles": "no"},
    {"only_modules": ["F10|z>=2|long"]},                           # a threshold this run file does not generate
    {"only_modules": ["F10|z>=1|long", "F10|z>=1|long"]},          # named twice
    {"only_modules": ["F10&F1|z>=1&z>=1|long"]},                   # a pair the run file does not name
    {"pairs": [["F10", "F1"]], "only_modules": ["F1&F10|z>=1&z>=1|long"]},   # the pair's name is the declared order
    {"pairs": [["F10", "F1"]], "singles": False, "only_modules": ["F10|z>=1|long"]},  # singles were left out
    {"only_modules": [["F10|z>=1|long"]]},
    {"only_modules": "F10|z>=1|long"},
])
def test_run_files_it_refuses(over):
    with pytest.raises(mf.RunFileError):
        mf.RunFile.from_dict(body_for(["2023-01-03", "2024-03-01"], **over))


def test_every_threshold_is_read_back_from_its_name_exactly():
    days = ["2023-01-03", "2024-03-01"]
    run = mf.RunFile.from_dict(body_for(days, z_thresholds=[1, 0.25, 1.5, 2.0, 0.123456], pairs=[["F10", "F1"]],
                                        pair_z_thresholds=[0.5, 3]))
    names = run.modules()
    assert len(set(names)) == len(names) == run.trial_count() // len(run.families())
    for name in names:
        for rule in name.split("|")[1].split("&"):
            assert float(rule[3:]) in (run.pair_z_thresholds if "&" in name else run.z_thresholds)
    assert "F1|z>=1|long" in names and "F1|z<=0.25|short" in names          # the names runs already carry are unchanged
    with pytest.raises(mf.RunFileError, match="not held exactly by its name"):
        mf.RunFile.from_dict(body_for(days, z_thresholds=[0.5000001]))


def test_a_pair_fires_exactly_when_both_of_its_rules_fire(tmp_path):
    data, days = staged(tmp_path)
    run = mf.RunFile.from_dict(body_for(days, features=["F1", "F10", "F11", "MON"],
                                        pairs=[["F10", "F1"], ["MON", "F11"]]))
    families, _coverage = mf.build_rows(mf.load_sessions(data / mf.DATA_FILE, run), run)
    rows = families["SPY|change|14:00+60m"]
    assert len(rows) > 200
    fired = {"both": 0, "pair": 0, "flag": 0}
    for row in rows:
        f = row["features"]
        for a, b in (("F10|z>=1", "F1|z<=1"), ("F10|z<=1", "F1|z<=1"), ("MON|on", "F11|z>=1")):
            fa, ra = a.split("|")
            fb, rb = b.split("|")
            for side in ("long", "short"):
                pair = f[f"{fa}&{fb}|{ra}&{rb}|{side}"]["value"]
                both = f[f"{a}|{side}"]["value"] is not None and f[f"{b}|{side}"]["value"] is not None
                assert (pair is not None) == both
                assert pair in (None, mf.SIDES[side])
                fired["both"] += both
                fired["pair"] += pair is not None
                fired["flag"] += both and fa == "MON"
    assert fired["pair"] == fired["both"] > 0 and fired["flag"] > 0       # the comparison was not empty


PILOT = ("F1&F1_shift30|z>=0.5&z>=0.5|long", "F1&F1_shift30|z<=0.5&z<=0.5|short")


def test_only_modules_leaves_exactly_the_named_modules(tmp_path):
    data, days = staged(tmp_path)
    terms = dict(features=["F1", "F1_shift30"], pairs=[["F1", "F1_shift30"]], z_thresholds=[0.5])
    full = mf.RunFile.from_dict(body_for(days, **terms))                       # the two features alone, and all 8 pairs
    pilot = mf.RunFile.from_dict(body_for(days, **terms, singles=False, only_modules=list(reversed(PILOT))))
    assert pilot.modules() == PILOT and pilot.trial_count() == 2               # exactly two, in the generator's order
    assert pilot.class_counts() == {"pair:price+price": 2}
    others = set(full.modules()) - set(PILOT)
    assert len(others) == 8 + 6 and {"F1&F1_shift30|z>=0.5&z<=0.5|long", "F1&F1_shift30|z<=0.5&z>=0.5|short",   # mixed
                                     "F1&F1_shift30|z>=0.5&z>=0.5|short", "F1&F1_shift30|z<=0.5&z<=0.5|long"    # reversed
                                     } <= others

    sessions = mf.load_sessions(data / mf.DATA_FILE, full)
    wide = mf.build_rows(sessions, full)[0]["SPY|change|14:00+60m"]
    narrow = mf.build_rows(sessions, pilot)[0]["SPY|change|14:00+60m"]
    assert len(narrow) == len(wide) > 200
    seen = {"long": 0, "short": 0, "mixed": 0, "neither": 0}
    for w, n in zip(wide, narrow, strict=True):
        f = n["features"]
        assert set(f) == set(PILOT)                                            # no other module exists in the run
        up = all(w["features"][f"{x}|z>=0.5|long"]["value"] is not None for x in ("F1", "F1_shift30"))
        down = all(w["features"][f"{x}|z<=0.5|short"]["value"] is not None for x in ("F1", "F1_shift30"))
        mixed = any(w["features"][m]["value"] is not None for m in others if "&" in m and m.split("|")[1] in
                    ("z>=0.5&z<=0.5", "z<=0.5&z>=0.5"))
        assert (f[PILOT[0]]["value"], f[PILOT[1]]["value"]) == (1.0 if up else None, -1.0 if down else None)
        assert not (up and down) and not (mixed and (up or down))              # a mixed session trades neither way
        seen["long"] += up
        seen["short"] += down
        seen["mixed"] += mixed
        seen["neither"] += not (up or down)
    assert min(seen.values()) > 0                                              # every case was met in the fixture


def test_an_only_modules_run_ranks_and_ledgers_nothing_else(tmp_path):
    data, days = staged(tmp_path, plant=0.9)
    rf, body = run_file(tmp_path, days, run_id="pairs-pilot-1", features=["F10", "F1"], pairs=[["F10", "F1"]],
                        singles=False, pair_z_thresholds=[0.25],
                        only_modules=["F10&F1|z>=0.25&z>=0.25|long", "F10&F1|z<=0.25&z<=0.25|short"])
    lp, ap = file_ledger(tmp_path)
    rep = mf.run(rf, data, lse.Ledger(lp, anchor=ap), tmp_path / "out")
    kept = {"F10&F1|z>=0.25&z>=0.25|long", "F10&F1|z<=0.25&z<=0.25|short"}
    assert rep["trial_count"] == 2 and {r["feature"] for r in rep["ranking"]} <= kept
    assert set(rep["buckets"]["rule"]) == {"z>=0.25&z>=0.25", "z<=0.25&z<=0.25"}
    summary = lse.summarize(lse.Ledger(lp, anchor=ap))
    assert summary["candidates_declared"] == summary["candidates_measured"] == 2    # the count is what was named, not all 8 the terms generate
    frozen = json.loads((tmp_path / "out" / "discovery-frozen.json").read_text())
    assert {t["feature"] for t in frozen["payload"]["ledger"]} == kept


def test_a_pairs_only_run_is_ranked_reported_and_ledgered(tmp_path):
    data, days = staged(tmp_path, plant=0.9)
    # two rules at z 1 hold together on too few of 320 sessions to reach min_n; 0.25 leaves enough to rank
    rf, body = run_file(tmp_path, days, run_id="pairs-run-1", pairs=[["F10", "F1"], ["F10", "F11"]], singles=False,
                        pair_z_thresholds=[0.25], class_shares={"pair:price+price": 1.0})
    lp, ap = file_ledger(tmp_path)
    rep = mf.run(rf, data, lse.Ledger(lp, anchor=ap), tmp_path / "out")
    assert rep["trial_count"] == 16 == mf.RunFile.from_dict(body).trial_count()
    assert set(rep["classes"]) == {"pair:price+price"}
    cls = rep["classes"]["pair:price+price"]
    assert cls["features"] == ["F10&F1", "F10&F11"] and cls["modules"] == 16 and cls["share_declared"] == 1.0
    assert set(rep["buckets"]["class"]) == {"pair:price+price"} and "F10&F1" in rep["buckets"]["feature"]
    assert "z>=0.25&z<=0.25" in rep["buckets"]["rule"]
    assert rep["tested"] >= 8
    top = rep["ranking"][0]
    assert top["class"] == "pair:price+price" and top["feature"].startswith("F10&") and "|z>=0.25&" in top["feature"]
    assert top["net_dollars"] is not None
    reps = [c["representative"] for c in rep["clusters"] if c["representative"]]
    assert reps and all(r["live_source"].count(" AND ") == 1 and r["class"] == "pair:price+price" for r in reps)
    assert rep["cofiring"]["signals"] == 8                                  # a pair's two sides share one decision signal
    assert (tmp_path / "out" / "report.md").read_text().startswith("# Factory run pairs-run-1")
    summary = lse.summarize(lse.Ledger(lp, anchor=ap))
    assert summary["candidates_declared"] == summary["candidates_measured"] == 16
    assert summary["runs"][0]["classes"]["pair:price+price"]["trials"] == 16
    frozen = json.loads((tmp_path / "out" / "discovery-frozen.json").read_text())
    assert {t["feature"] for t in frozen["payload"]["ledger"]} == set(mf.RunFile.from_dict(body).modules())


def test_class_shares_name_the_pair_class(tmp_path):
    days = ["2023-01-03", "2024-03-01"]
    ok = mf.RunFile.from_dict(body_for(days, pairs=[["F10", "F1"]], class_shares={"price": 0.6667, "pair:price+price": 0.3333}))
    assert ok.class_counts() == {"price": 16, "pair:price+price": 8}
    with pytest.raises(mf.RunFileError, match="class_shares"):
        mf.RunFile.from_dict(body_for(days, pairs=[["F10", "F1"]], class_shares={"price": 1.0}))
