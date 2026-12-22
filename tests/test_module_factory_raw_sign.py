"""The raw-sign rule of the intraday factory: ``raw<0`` fires when a feature's own raw value is known and below zero.

It is a research rule beside the z rules, never one of them: no z, no z history, zero does not fire, and a value
that is not known is neither negative nor not negative. Only a feature that declares what its sign means may carry
it. These tests also hold that every rule name that existed before reads exactly as it did. Synthetic data only.
"""
import itertools
import json
import math
from pathlib import Path

import pytest

from analysis import factory_prescreen as fp
from analysis import module_factory as mf
from analysis import module_factory_queue as Q
from tests.test_factory_prescreen import DEV_RUN, FAMILY, T1, ledger_with
from tests.test_module_factory import staged

RAW = mf.RAW_SIGN_RULE
LONG, SHORT = "NGEX&F1|raw<0&z>=0.5|long", "NGEX&F1|raw<0&z<=0.5|short"   # the two modules of the stated mechanism
DAYS = ["2023-01-03", "2024-03-01"]


def body_for(days, **over):
    return {"run_id": "raw-sign-test-1", "first_session": days[0], "last_session": days[-1], "decision_times": ["14:00"],
            "horizons": ["60m"], "features": ["NGEX", "F1"], "z_thresholds": [0.5], "perms": 199, "seed": 1,
            "min_n": 30, "z_history": 20, **over}


def old_reader(rule):
    """The row builder's reader of one rule as it was before this rule existed: (threshold, is ``>=``)."""
    return None if rule == "on" else float(rule[3:]), rule[1:3] == ">="


# --- the name, and what generates it ---------------------------------------------------------------------------

def test_the_rule_has_its_own_name_and_is_generated_after_the_z_rules_only_when_asked():
    assert RAW == "raw<0" and set(mf.RAW_SIGN) == {"NGEX"}
    plain = mf.RunFile.from_dict(body_for(DAYS, pairs=[["NGEX", "F1"]]))
    run = mf.RunFile.from_dict(body_for(DAYS, pairs=[["NGEX", "F1"]], raw_sign_features=["NGEX"]))
    assert plain.raw_sign_features == () and not any(RAW in m for m in plain.modules())
    old_singles, old_pairs = plain.modules()[:8], plain.modules()[8:]
    assert run.modules() == (*old_singles[:4], "NGEX|raw<0|long", "NGEX|raw<0|short", *old_singles[4:],
                             *old_pairs[:8], "NGEX&F1|raw<0&z>=0.5|long", "NGEX&F1|raw<0&z>=0.5|short",
                             "NGEX&F1|raw<0&z<=0.5|long", "NGEX&F1|raw<0&z<=0.5|short")
    assert [m for m in run.modules() if RAW not in m] == list(plain.modules())      # every earlier name, in its order
    assert run.trial_count() == plain.trial_count() + 6 == 22                        # counted like any module
    assert run.class_counts() == {"options": 6, "price": 4, "pair:options+price": 12}
    assert mf.module_class(LONG) == "pair:options+price" and mf.module_features(LONG) == ("NGEX", "F1")
    assert mf.signal_name("SPY|change|14:00+60m", LONG) == "14:00|NGEX&F1|raw<0&z>=0.5"
    # the low-z entry's two names are still generated, unchanged, and are other modules
    assert {"NGEX&F1|z<=0.5&z>=0.5|long", "NGEX&F1|z<=0.5&z<=0.5|short"} <= set(run.modules())


def test_the_stated_mechanism_is_exactly_two_modules():
    run = mf.RunFile.from_dict(body_for(DAYS, decision_times=["15:00"], horizons=["close"], pairs=[["NGEX", "F1"]],
                                        singles=False, pair_z_thresholds=[0.5], raw_sign_features=["NGEX"],
                                        only_modules=[LONG, SHORT]))
    assert run.modules() == (LONG, SHORT) and run.trial_count() == 2
    assert [mf.rule_condition(r) for r in LONG.split("|")[1].split("&")] == [(RAW, None), ("z>=", 0.5)]
    assert [mf.rule_condition(r) for r in SHORT.split("|")[1].split("&")] == [(RAW, None), ("z<=", 0.5)]


@pytest.mark.parametrize("over, message", [
    ({"raw_sign_features": ["F1"]}, "does not declare a sign"),
    ({"features": ["NGEX", "F1", "FLIP"], "raw_sign_features": ["FLIP"]}, "does not declare a sign"),   # signed, undeclared
    ({"features": ["NGEX", "F1", "OIR1"], "raw_sign_features": ["OIR1"]}, "does not declare a sign"),
    ({"features": ["NGEX", "F1", "MON"], "raw_sign_features": ["MON"]}, "does not declare a sign"),     # a flag
    ({"raw_sign_features": ["NGEX", "F1"]}, "does not declare a sign"),
    ({"features": ["F1", "F10"], "raw_sign_features": ["NGEX"]}, "raw_sign_features names"),            # not in this run
    ({"raw_sign_features": ["NGEX", "NGEX"]}, "raw_sign_features names"),
    ({"raw_sign_features": "NGEX"}, "raw_sign_features names"),
    ({"raw_sign_features": [1]}, "raw_sign_features names"),
    ({"only_modules": ["NGEX|raw<0|long"]}, "only_modules"),                # the run file did not ask for the rule
    ({"pairs": [["NGEX", "F1"]], "only_modules": [LONG]}, "only_modules"),
    ({"pairs": [["NGEX", "F1"]], "raw_sign_features": ["NGEX"], "only_modules": ["NGEX&F1|z>=0.5&raw<0|long"]},
     "only_modules"),                                                       # the rule belongs to NGEX, not to F1
    ({"raw_sign_features": ["NGEX"], "only_modules": ["F1|raw<0|long"]}, "only_modules"),
])
def test_run_files_it_refuses(over, message):
    with pytest.raises(mf.RunFileError, match=message):
        mf.RunFile.from_dict(body_for(DAYS, **over))


def test_every_feature_that_declares_no_sign_is_refused():
    for f in mf.KNOWN_FEATURES:
        if f not in mf.RAW_SIGN:
            with pytest.raises(mf.RunFileError):
                mf.RunFile.from_dict(body_for(DAYS, features=["F1", f] if f != "F1" else ["F1", "F10"],
                                              raw_sign_features=[f]))


# --- every rule name that existed reads as before ----------------------------------------------------------------

def existing_names():
    """Module names the factory made before this rule: z thresholds as run files hold them, flags, pairs, and
    every name the repository's queue generates today."""
    bodies = [
        body_for(DAYS, features=["F1", "F10", "F11", "F1_shift30"],
                 z_thresholds=[1, 0.25, 1.5, 2.0, 0.123456, 4, 0.00001, 0.000123],     # %g writes 1e-05 and 0.000123
                 pairs=[["F10", "F1"]], pair_z_thresholds=[0.5, 3]),
        body_for(DAYS, features=["F10", "VR30", "MON", "W1L"], z_thresholds=[1.0], pairs=[["VR30", "F10"], ["MON", "F10"]]),
        body_for(DAYS, features=["NGEX", "FLIP", "F1"], pairs=[["NGEX", "F1"], ["FLIP", "F1"]]),
    ]
    names = [m for b in bodies for m in mf.RunFile.from_dict(b).modules()]
    queue = json.loads((Path(mf.__file__).resolve().parents[1] / "docs/research/module-factory-queue.json").read_text())
    for entry in queue["entries"]:
        try:
            names += mf.RunFile.from_dict({**Q.run_file(queue, entry), "only_modules": []}).modules()
        except mf.RunFileError:
            pass                                    # an entry that is not a runnable run file adds no names
    return names


def test_every_existing_rule_name_reads_exactly_as_before():
    names = existing_names()
    rules = {r for n in names for r in n.split("|")[1].split("&") if r != RAW}
    assert {"on", "z>=1", "z<=1", "z>=0.25", "z<=0.123456", "z>=4", "z<=0.5", "z>=3", "z>=1.5", "z<=2",
            "z>=1e-05", "z<=1e-05", "z>=0.000123"} <= rules                  # the exponent form %g writes is a name too
    assert mf.rule_condition("z>=1e-05") == ("z>=", 1e-05) and mf.rule_condition(f"z<={mf.Z_CAP:g}") == ("z<=", mf.Z_CAP)
    assert len(names) > 300 and len(rules) >= 15
    for rule in rules:
        kind, k = mf.rule_condition(rule)
        want_k, want_ge = old_reader(rule)
        assert (k, kind == "z>=") == (want_k, want_ge) and type(k) is type(want_k)
        assert (kind == "on") == (rule == "on") and kind in ("on", "z>=", "z<=")
        assert kind == "on" or f"{kind}{k:g}" == rule                       # the name still holds its threshold


@pytest.mark.parametrize("rule", ["raw<0.5", "raw<=0", "raw>0", "raw<", "RAW<0", "raw<0 ", "sign<0", "z>0.5", "z=1",
                                  "z>=", "z>=abc", "z<=1e", "", "ON", "on ", "raw<0&z>=1", "x>=1",
                                  # a threshold no run file can generate: not finite, not above zero, above the cap
                                  "z>=nan", "z<=nan", "z>=inf", "z<=inf", "z>=-inf", "z>=0", "z<=0", "z>=-1",
                                  "z<=-0.5", "z>=4.0001", "z<=5", "z>=1e9"])
def test_anything_else_is_not_a_rule(rule):
    with pytest.raises(mf.RunFileError, match="is not a rule"):
        mf.rule_condition(rule)


def test_a_reader_that_was_not_updated_fails_on_the_name_instead_of_running_at_a_threshold():
    with pytest.raises(ValueError):
        old_reader(RAW)                                                     # float("<0"): no threshold comes out of it


# --- what fires ---------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value, want", [
    (-1e-12, True), (-0.4, True), (-1, True), (0, False), (0.0, False), (-0.0, False), (1e-12, False), (0.7, False),
    (None, None), (float("nan"), None), (float("inf"), None), (float("-inf"), None), (True, None), (False, None),
    ("-1", None)])
def test_strictly_below_zero_fires_zero_does_not_and_unknown_is_neither(value, want):
    assert mf.raw_negative(value) is want


class Scripted:
    """Stands in for the options inputs: one NGEX value per session, from a script."""
    gexhist, archive = object(), None

    def __init__(self, by_day):
        self.by_day = by_day

    def features_at(self, day, _session, _t, _decided, wanted):
        return {f: self.by_day.get(day) for f in wanted}

    def coverage(self):
        return {"scripted": True}


CYCLE = (-0.4, 0.0, 0.3, None, -1e-9, float("nan"), 0.6, -0.9)


def built(tmp_path, script, **over):
    data, days = staged(tmp_path)
    run = mf.RunFile.from_dict(body_for(days, target_unit="dollars", **over))
    by_day = {d: script(i) for i, d in enumerate(days)}
    families, coverage = mf.build_rows(mf.load_sessions(data / mf.DATA_FILE, run), run, options=Scripted(by_day))
    return run, families["SPY|change|14:00+60m"], coverage, by_day


def fired(row, name):
    return row["features"][name]["value"] is not None


def test_the_rule_fires_on_the_raw_sign_alone_and_the_pair_keeps_the_other_features_history(tmp_path):
    run, rows, coverage, by_day = built(tmp_path, lambda i: CYCLE[i % len(CYCLE)], pairs=[["NGEX", "F1"]],
                                        raw_sign_features=["NGEX"])
    assert len(rows) > 250
    seen = {True: 0, False: 0, None: 0}
    for row in rows:
        value = by_day[row["decision_at"][:10]]
        negative = mf.raw_negative(value)
        seen[negative] += 1
        assert fired(row, "NGEX|raw<0|long") == fired(row, "NGEX|raw<0|short") == (negative is True)
        assert row["features"]["NGEX|raw<0|long"]["value"] == (1.0 if negative else None)
        assert row["features"]["NGEX|raw<0|short"]["value"] == (-1.0 if negative else None)
        for f1_rule in ("z>=0.5", "z<=0.5"):                 # the pair: the raw sign AND F1's own z rule, nothing else
            for side in ("long", "short"):
                assert fired(row, f"NGEX&F1|raw<0&{f1_rule}|{side}") == \
                    (negative is True and fired(row, f"F1|{f1_rule}|{side}"))
    assert all(seen.values())                                # negative, not negative and not known all occurred
    # F1's z needs its history: no F1 rule and so no pair fires in the first sessions, while the raw sign already does
    early = rows[:run.z_history]
    assert not any(fired(r, n) for r in early for n in run.modules() if "F1" in n)
    assert sum(fired(r, "NGEX|raw<0|long") for r in early) >= 5
    assert any(fired(r, LONG) for r in rows) and any(fired(r, SHORT) for r in rows)
    counts = coverage["raw_sign"]["decisions"]["NGEX@14:00"]
    assert coverage["raw_sign"]["rule"] == RAW and set(coverage["raw_sign"]["declared"]) == {"NGEX"}
    assert counts == {"negative": seen[True], "not_negative": seen[False], "not_known": seen[None]}


def test_the_rule_does_not_wait_for_or_read_the_z_history(tmp_path):
    """A value that is negative every session has no spread to rank against, so no z rule of it can ever fire. The
    raw-sign rule fires from the first decision; a value of exactly zero every session never fires."""
    run, rows, coverage, _ = built(tmp_path, lambda _i: -0.25, raw_sign_features=["NGEX"], z_history=60)
    assert all(fired(r, "NGEX|raw<0|long") for r in rows) and fired(rows[0], "NGEX|raw<0|short")
    assert not any(fired(r, n) for r in rows for n in run.modules() if n.startswith("NGEX|z"))
    assert coverage["features"]["NGEX@14:00"]["coverage_z"] < 1                       # the z's own coverage, as before
    _run, zero, cov0, _ = built(tmp_path / "zero", lambda _i: 0.0, raw_sign_features=["NGEX"])
    assert not any(fired(r, "NGEX|raw<0|long") for r in zero)
    assert cov0["raw_sign"]["decisions"]["NGEX@14:00"]["negative"] == 0 and \
        cov0["raw_sign"]["decisions"]["NGEX@14:00"]["not_known"] == 0
    _run, unknown, cov1, _ = built(tmp_path / "none", lambda _i: None, raw_sign_features=["NGEX"])
    assert not any(fired(r, "NGEX|raw<0|long") for r in unknown)
    assert cov1["raw_sign"]["decisions"]["NGEX@14:00"]["not_negative"] == 0           # not known is not "false"


def wave(i):
    return math.sin(i * 0.7) + (0.1 if i % 5 else -0.3)


def built_watching_z(tmp_path, monkeypatch, script, **over):
    """As :func:`built`, also returning every NGEX call of the factory's z: (value, its history, the z), in order."""
    calls, real = [], mf.robust_z

    def watched(x, hist):
        z = real(x, hist)
        calls.append((x, tuple(hist), z))
        return z

    monkeypatch.setattr(mf, "robust_z", watched)
    out = built(tmp_path, script, **over)
    monkeypatch.setattr(mf, "robust_z", real)
    assert out[0].features == ("NGEX", "F1") and len(calls) == 2 * len(out[1])       # one call per feature per row
    return (*out, calls[0::2])


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")], ids=["nan", "+inf", "-inf"])
def test_a_value_the_rule_calls_unknown_is_unknown_to_the_z_rules_and_to_every_history(tmp_path, monkeypatch, bad):
    """Mixed rules on a warmed history. The capped z of a value that is not a finite number is +/- the cap, so a z
    rule beside the raw-sign rule would fire on the very input the raw-sign rule calls unknown, and the value
    would sit in the history of the sessions after it. It is set aside before both."""
    at = 40
    terms = {"pairs": [["NGEX", "F1"]], "raw_sign_features": ["NGEX"]}
    run, rows, cov, by_day, calls = built_watching_z(tmp_path / "bad", monkeypatch,
                                                     lambda i: bad if i == at else wave(i), **terms)
    _run, ref_rows, ref_cov, _by, ref_calls = built_watching_z(tmp_path / "ref", monkeypatch,
                                                              lambda i: None if i == at else wave(i), **terms)
    day = sorted(by_day)[at]
    r = next(i for i, row in enumerate(rows) if row["decision_at"][:10] == day)
    x, hist, z = calls[r]
    assert len(hist) == run.z_history and len(set(hist)) > 5 and calls[r - 1][2] not in (None, 0.0)     # warmed
    assert abs(mf.robust_z(bad, mf.deque(hist, maxlen=len(hist)))) == mf.Z_CAP      # what its z would have been
    assert mf.raw_negative(bad) is None and (x, z) == (None, None)                  # unknown to the z as well
    assert not any(fired(rows[r], m) for m in run.modules() if "NGEX" in m)         # no rule of it fires: neither z
    assert {m for m in run.modules() if "NGEX" in m} >= {                           # direction, nor the raw sign
        "NGEX|z>=0.5|long", "NGEX|z<=0.5|long", "NGEX|raw<0|long", "NGEX&F1|z>=0.5&z>=0.5|long", LONG}
    assert all(math.isfinite(h) for _x, history, _z in calls for h in history)      # and it enters no later history
    # the sessions after it read as if the value had been missing: the next valid z, and every one after it
    assert calls == ref_calls and calls[r + 1][2] == ref_calls[r + 1][2] is not None and calls[r + 1][0] is not None
    assert rows == ref_rows and cov == ref_cov
    assert cov["raw_sign"]["decisions"]["NGEX@14:00"]["not_known"] == 1
    # a run that does not ask for the rule is not touched: its value reaches the z as it always did
    _run, _rows, plain_cov, _by, plain_calls = built_watching_z(tmp_path / "plain", monkeypatch,
                                                              lambda i: bad if i == at else wave(i),
                                                              pairs=[["NGEX", "F1"]])
    assert plain_calls[r][0] is bad and "raw_sign" not in plain_cov


def test_a_run_that_does_not_ask_for_the_rule_is_built_exactly_as_before(tmp_path):
    plain, rows_a, cov_a, _ = built(tmp_path / "a", wave, pairs=[["NGEX", "F1"]])
    asked, rows_b, cov_b, _ = built(tmp_path / "b", wave, pairs=[["NGEX", "F1"]], raw_sign_features=["NGEX"])
    assert "raw_sign" not in cov_a and {k: v for k, v in cov_b.items() if k != "raw_sign"} == cov_a
    assert len(rows_a) == len(rows_b) and any(fired(r, m) for r in rows_a for m in plain.modules() if "NGEX|z" in m)
    for a, b in zip(rows_a, rows_b):
        assert {k: v for k, v in b["features"].items() if RAW not in k} == a["features"]   # the z modules are untouched
        assert {k: v for k, v in a.items() if k != "features"} == {k: v for k, v in b.items() if k != "features"}
    trials = [{"family": "SPY|change|14:00+60m", "feature": m, "status": "declared"} for m in asked.modules()]
    assert RAW in mf.buckets(asked, trials)["rule"] and "raw<0&z>=0.5" in mf.buckets(asked, trials)["rule"]


# --- the pre-screen's reader of a rule name -----------------------------------------------------------------------

def candidate(module, run_body=DEV_RUN):
    ledger, sha = ledger_with([{"trial_id": T1, "family": FAMILY, "feature": module, "status": "tested", "selected": True,
                                "representative": True, "cluster": "c1", "class": "price"}], run_body)
    return ledger, {"run_id": run_body["run_id"], "trial_id": T1, "result_sha256": sha, "family": FAMILY, "feature": module}


@pytest.mark.parametrize("module, declared", [
    ("F10|z>=1|long", [1.0]), ("F10|z<=1|short", [1.0]), ("F1|z>=0.5|long", [0.5, 1.5]), ("F11|z<=0.25|long", [0.25]),
    ("F1_shift30|z>=1.5|short", [0.5, 1.5]), ("F10|z<=2|long", [1.0, 2.0]), ("F1|z>=0.123456|short", [0.123456]),
    ("F10|z>=4|long", [4.0])])
def test_the_pre_screen_reduces_every_existing_z_rule_to_the_same_run_file_as_before(module, declared):
    ledger, cand = candidate(module, {**DEV_RUN, "z_thresholds": declared})
    run, got, family = fp.candidate_run(ledger, cand)
    feature, rule, side = module.split("|")
    assert (got, family) == (module, FAMILY) and run.z_thresholds == (float(rule[3:]),)       # the old read: rule[3:]
    assert run.features == (feature,) and run.sides == (side,) and run.raw_sign_features == ()
    assert run.modules() == tuple(f"{feature}|z{op}{float(rule[3:]):g}|{side}" for op in (">=", "<="))


def test_the_pre_screen_reduces_a_flag_rule_as_before():
    body = {**DEV_RUN, "features": ["F10", "W1L"]}
    ledger, cand = candidate("W1L|on|long", body)
    run, got, _family = fp.candidate_run(ledger, cand)
    assert got == "W1L|on|long" and run.z_thresholds == (1.0,) and run.modules() == ("W1L|on|long",)


@pytest.mark.parametrize("module, message", [
    ("F10|raw<0|long", "does not declare a sign"),                 # read as the raw-sign rule, then refused for F10
    ("F10|z>1|long", "does not hold a rule"), ("F10|raw<0.5|long", "does not hold a rule"),
    ("F10|zzz1|long", "does not hold a rule"),
    ("NGEX|raw<0|long", "the older store cannot supply it")])      # an options feature: refused before its rule is read
def test_the_pre_screen_refuses_a_rule_it_cannot_compute_instead_of_reading_a_threshold_from_it(module, message):
    ledger, cand = candidate(module)
    with pytest.raises(fp.PrescreenError, match=message):
        fp.candidate_run(ledger, cand)


def test_permutations_of_the_two_rules_are_not_interchangeable():
    run = mf.RunFile.from_dict(body_for(DAYS, pairs=[["NGEX", "F1"]], raw_sign_features=["NGEX"]))
    for a, b in itertools.permutations(("raw<0", "z>=0.5")):
        assert (f"NGEX&F1|{a}&{b}|long" in run.modules()) == (a == "raw<0")
