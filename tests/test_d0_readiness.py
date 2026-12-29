"""d0_readiness: "ready to sign" means nothing but the two signatures is missing (#1129)."""

from __future__ import annotations

import copy
import json
import shutil

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M
from analysis import d0_readiness as R
from tests.test_d0_admission import HYP, INP, TODAY, _build

IDEAS = sorted(A.FROZEN_SPEC["hypotheses"])


def _real():
    return json.loads((M.REPO / M.MANIFEST_PATH).read_text(encoding="utf-8"))


@pytest.fixture()
def world(tmp_path):
    if shutil.which("ssh-keygen") is None:
        pytest.skip("ssh-keygen not installed")
    return _build(tmp_path, HYP, 120)


def _unsign(w):
    """Every prerequisite in place, the way the floor day should look before anyone signs."""
    m = copy.deepcopy(w["m"])
    h = next(h for h in m["hypotheses"] if h["id"] == HYP)
    h["status"] = "COLLECTING"
    h.pop("admission")
    m["reviewer"].update(signed=False)
    m["reviewer"].pop("manifest_sha256")
    m["reviewer"].pop("signed_at")
    for p in A.REQUIRED_PRINCIPALS:
        (w["root"] / A.SIGNATURE_DIR / f"{HYP}.{p}.sig").unlink()
    return m


def _state(w, m, hid=HYP):
    r = R.readiness(m, w["root"], TODAY)
    return r["ideas"][hid]["state"], r["ideas"][hid]["refusals"], r["ready"]


def test_nothing_committed_is_ready_although_the_verifier_reports_no_error():
    m = _real()
    assert A.admission_errors(m) == []  # nothing is claimed; this is what must not be read as "ready"
    r = R.readiness(m)
    assert r["ready"] == [] and sorted(r["ideas"]) == IDEAS
    assert all(i["state"] == R.NOT_READY and i["refusals"] for i in r["ideas"].values())


def test_the_committed_d2_h2_waits_for_its_count_and_both_clock_4_receipts():
    why = " | ".join(R.readiness(_real())["ideas"]["D2-H2"]["refusals"])
    assert "below the sample floor 100" in why
    for iid in A.FROZEN_SPEC["hypotheses"]["D2-H2"]["required_inputs"]:
        assert f"{iid}: durable visibility applies but is not qualified" in why
    assert ".sig" not in why  # an unsigned idea is not "missing a signature" yet


def test_ready_only_when_nothing_but_the_signatures_is_left(world):
    assert _state(world, _unsign(world)) == (R.READY, [], [HYP])


def test_a_signed_admission_reads_as_admitted_not_as_ready(world):
    assert _state(world, world["m"]) == (R.ADMITTED, [], [])


def test_an_admitted_label_that_does_not_verify_is_not_ready(world):
    m = copy.deepcopy(world["m"])
    next(i for i in m["inputs"] if i["id"] == INP)["missingness"] = "not measured"
    state, why, ready = _state(world, m)
    assert state == R.NOT_READY and ready == [] and any("missingness not measured" in e for e in why)


@pytest.mark.parametrize(("change", "needle"), [
    (lambda m, h, i: h["coverage"].update(measured_n=99), "below the sample floor"),
    (lambda m, h, i: i.update(admission_status="FORWARD_ONLY"), "required input is not ADMITTED"),
    (lambda m, h, i: i["clocks"]["durable_visibility"].update(state="applicable"), "not qualified"),
    (lambda m, h, i: m["research_owner"].update(signed=False), "research owner has not signed"),
])
def test_one_missing_requirement_is_enough(world, change, needle):
    m = _unsign(world)
    change(m, next(h for h in m["hypotheses"] if h["id"] == HYP), next(i for i in m["inputs"] if i["id"] == INP))
    state, why, ready = _state(world, m)
    assert state == R.NOT_READY and ready == [] and any(needle in e for e in why), why


@pytest.mark.parametrize("signers", ["", 'reviewer namespaces="grid-d0-admission" ssh-ed25519 AAAA r\n', "nonsense\n"])
def test_an_unusable_signer_list_is_a_missing_requirement(world, signers):
    m = _unsign(world)
    (world["root"] / A.ALLOWED_SIGNERS).write_text(signers, encoding="utf-8")
    state, why, _ready = _state(world, m)
    assert state == R.NOT_READY and any("allowed_signers" in e for e in why), why


def test_a_signature_that_no_longer_fits_the_statement_is_only_not_signed_yet(world):
    signed = {p: (world["root"] / A.SIGNATURE_DIR / f"{HYP}.{p}.sig").read_bytes() for p in A.REQUIRED_PRINCIPALS}
    m = _unsign(world)
    for p, raw in signed.items():
        (world["root"] / A.SIGNATURE_DIR / f"{HYP}.{p}.sig").write_bytes(raw)
    m["research_owner"]["note"] = "edited after signing"  # the digest, and so the statement, moved
    assert _state(world, m) == (R.READY, [], [HYP])


def test_a_machine_that_cannot_verify_a_signature_makes_nothing_ready(world, monkeypatch):
    m = _unsign(world)
    monkeypatch.setattr(A.shutil, "which", lambda _: None)
    assert _state(world, m) == (R.NOT_READY, [f"{HYP}: ssh-keygen not found; signatures cannot be verified"], [])


def test_a_verifier_that_fails_to_run_makes_nothing_ready(world, monkeypatch):
    m = _unsign(world)
    (world["root"] / A.SIGNATURE_DIR / f"{HYP}.reviewer.sig").write_text("x", encoding="utf-8")

    def fail(*_a, **_k):
        raise OSError("no exec")

    monkeypatch.setattr(A.subprocess, "run", fail)
    state, why, ready = _state(world, m)
    assert (state, ready) == (R.NOT_READY, []) and why == [f"{HYP}: ssh-keygen verify failed to run: no exec"]


def test_a_symlinked_signer_list_is_refused_and_not_read(world, tmp_path_factory, monkeypatch):
    m = _unsign(world)
    signers = world["root"] / A.ALLOWED_SIGNERS
    outside = tmp_path_factory.mktemp("outside") / "allowed_signers"
    signers.rename(outside)
    signers.symlink_to(outside)

    def never(*_a):
        raise AssertionError("read through a symlink")

    monkeypatch.setattr(A, "parse_signers", never)
    monkeypatch.setattr(A, "verify_signature", never)
    state, why, ready = _state(world, m)
    assert (state, ready) == (R.NOT_READY, []) and len(why) == 1 and "symlink" in why[0]


def test_a_symlinked_signature_is_refused_and_not_read(world, tmp_path_factory, monkeypatch):
    m = _unsign(world)
    outside = tmp_path_factory.mktemp("outside") / "x.sig"
    outside.write_text("x", encoding="utf-8")
    sig = world["root"] / A.SIGNATURE_DIR / f"{HYP}.reviewer.sig"
    sig.symlink_to(outside)
    real, seen = A.verify_signature, []
    monkeypatch.setattr(A, "verify_signature", lambda st, path, *a: seen.append(path.name) or real(st, path, *a))
    state, why, ready = _state(world, m)
    assert (state, ready) == (R.NOT_READY, []) and len(why) == 1 and "symlink" in why[0]
    assert sig.name not in seen and f"{HYP}.operator.sig" in seen


def test_an_unaccepted_verifier_makes_nothing_ready(world, monkeypatch):
    monkeypatch.setattr(A, "VERIFIER_ACCEPTED", False)
    assert _state(world, _unsign(world))[0] == R.NOT_READY


def test_a_manifest_that_cannot_be_read_makes_nothing_ready(world):
    m = _unsign(world)
    m["hypotheses"].append(dict(m["hypotheses"][0]))  # a duplicate id
    r = R.readiness(m, world["root"], TODAY)
    assert r["ready"] == [] and r["manifest_errors"] and {i["state"] for i in r["ideas"].values()} == {R.NOT_READY}
    assert R.readiness([], world["root"], TODAY)["ready"] == []


def test_asking_changes_nothing(world):
    m = _unsign(world)
    before = copy.deepcopy(m)
    R.readiness(m, world["root"], TODAY)
    assert m == before


def test_the_text_leads_with_the_answer(capsys):
    assert R.main([]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[1] == "READY TO SIGN: none"
    assert any(x.startswith("- D2-H2: NOT READY; 21 of 100 traded sessions, measured 2026-12-16") for x in out)
    assert out[-1].startswith("Nothing can be signed.")
    assert R.main(["--json"]) == 0
    assert json.loads(capsys.readouterr().out)["ready"] == []


def test_g14_says_what_the_code_and_the_signer_list_say():
    """The gap's text said "no keys, not accepted" for 20 days after both had changed."""
    g14 = next(g for g in _real()["gaps"] if g["id"] == "G14")
    lines, errs = A.parse_signers(M.REPO / A.ALLOWED_SIGNERS)
    assert errs == []
    assert (f"VERIFIER_ACCEPTED={str(A.VERIFIER_ACCEPTED).lower()}" in g14["status"]) and sorted(lines) == ["operator", "reviewer"]
    assert "both keys are registered" in g14["status"] and "allowed_signers has no keys" not in g14["status"]
    assert "analysis.d0_readiness" in g14["status"] and "closure" not in g14
