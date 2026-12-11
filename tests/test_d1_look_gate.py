"""Tests for the admission-before-read gate (contract §8, G14). Synthetic only.

Every reader here is a recording sentinel: the claim under test is that a look which is not
admitted makes zero reads, and that an admitted look makes exactly one, after the check.
"""

from __future__ import annotations

import ast
import copy
from datetime import date, timedelta
import fcntl
import hashlib
import inspect
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import stat
import subprocess
import threading

import pytest

from analysis import d0_admission as A
from analysis import d0_manifest as M
from analysis import d1_look_gate as G
from tests.test_d0_admission import HYP, TODAY, _build, _resign

pytestmark = pytest.mark.skipif(shutil.which("ssh-keygen") is None, reason="ssh-keygen not installed")


class Sentinel:
    """A reader that records every call. Zero calls is the proof of 'no read'."""

    def __init__(self, result: object = None, error: Exception | None = None) -> None:
        self.requests: list[dict] = []
        self.result, self.error = result, error

    def __call__(self, request: dict) -> object:
        self.requests.append(copy.deepcopy(request))
        if self.error is not None:
            raise self.error
        return self.result


#: The module's own place file, read before any fixture replaces it: the suite never touches it.
REAL_PLACE_FILE = G.PLACE_FILE

DAY_BEFORE = TODAY - timedelta(days=1)
D1 = "D1-F1"


def _here() -> str:
    """This test's own place digest (the autouse ``place`` fixture made it)."""
    digest, err = G.local_place()
    assert err is None, err
    return digest


def _register(w, hypothesis=HYP, cell=None, look_date=TODAY, on=DAY_BEFORE, manifest=None, place=None):
    return G._register_look(w["m"] if manifest is None else manifest, hypothesis, cell,
                            look_date.isoformat() if isinstance(look_date, date) else look_date,
                            _here() if place is None else place, repo_root=w["root"], today=on)


def _ledger(w) -> Path:
    return w["root"] / G.LEDGER_PATH


def _cell(hid):
    cells = A.FROZEN_SPEC["hypotheses"][hid]["cells"]
    return cells[0] if cells else None


@pytest.fixture(autouse=True)
def place(tmp_path_factory, monkeypatch):
    """Every test gets its own place file; none ever touches the real one under the home directory."""
    monkeypatch.setattr(G, "PLACE_FILE", tmp_path_factory.mktemp("home") / ".config" / "grid" / "d1-look-place")
    digest, err = G.init_place()
    assert err is None, err
    return digest


@pytest.fixture()
def bare(tmp_path, monkeypatch):
    """An admitted synthetic world with an empty look ledger."""
    monkeypatch.setattr(A, "VERIFIER_ACCEPTED", True)
    return _build(tmp_path, HYP, 120)


@pytest.fixture()
def world(tmp_path, monkeypatch):
    """An admitted synthetic world whose one look on ``HYP`` is registered for ``TODAY``."""
    w = _build(tmp_path, HYP, 120)
    with monkeypatch.context() as mp:
        mp.setattr(A, "VERIFIER_ACCEPTED", True)
        assert _register(w).status == G.REGISTERED
    return w


@pytest.fixture()
def d1world(tmp_path, monkeypatch):
    monkeypatch.setattr(A, "VERIFIER_ACCEPTED", True)
    return _build(tmp_path, D1, 240)


@pytest.fixture()
def accepted(monkeypatch):
    """The verifier flag on for this test only; the committed flag is never changed."""
    monkeypatch.setattr(A, "VERIFIER_ACCEPTED", True)


_UNSET = object()


def _look(world, manifest=_UNSET, hypothesis=HYP, reader=None, cell=None, today=TODAY):
    reader = reader if reader is not None else Sentinel()
    res = G._run_look(world["m"] if manifest is _UNSET else manifest, hypothesis, cell, reader,
                      repo_root=world["root"], today=today)
    return res, reader


def _denied(res, sentinel, needle=None):
    assert res.status == G.DENIED, res
    assert sentinel.requests == [], "a denied look read something"
    assert [e for e, _ in res.events] == ["denied"]
    if needle is not None:
        assert any(needle in e for e in res.errors), res.errors


# ---- the committed state: the flag is on, nothing is admitted ----

def test_the_committed_manifest_denies_every_supported_hypothesis():
    assert A.VERIFIER_ACCEPTED is True
    for hid in A.FROZEN_SPEC["hypotheses"]:
        sentinel = Sentinel()
        res = G.run_look(hid, _cell(hid), sentinel)
        _denied(res, sentinel)


def test_the_door_still_denies_every_supported_hypothesis_with_the_verifier_flag_on(accepted):
    """Activation alone admits nothing: the committed manifest has no ADMITTED row and no keys."""
    for hid in A.FROZEN_SPEC["hypotheses"]:
        sentinel = Sentinel()
        res = G.run_look(hid, _cell(hid), sentinel)
        _denied(res, sentinel)


def test_a_complete_signed_admission_is_still_denied_while_the_verifier_flag_is_off(world, monkeypatch):
    assert A.VERIFIER_ACCEPTED is True
    monkeypatch.setattr(A, "VERIFIER_ACCEPTED", False)
    res, sentinel = _look(world)
    _denied(res, sentinel, "not yet accepted")


# ---- the admitted path: one read, after the check, with the frozen request ----

def test_an_admitted_look_makes_exactly_one_read_after_the_check(world, accepted):
    sentinel = Sentinel(result={"rows": 3})
    res, _ = _look(world, reader=sentinel)
    assert res.status == G.READ and res.errors == () and res.data == {"rows": 3}
    assert [e for e, _ in res.events] == ["admission_verified", "look_spent", "read_started", "look_closed"]
    assert len(sentinel.requests) == 1
    req = sentinel.requests[0]
    assert req["hypothesis"] == HYP and req["cell"] is None
    assert req["window"] == {"name": "forward_from", "start": "2026-11-12", "end": None}  # frozen, not a caller's
    assert req["manifest_sha256"] == A.manifest_digest(world["m"])
    assert req["gate"] == G.GATE_VERSION


def test_the_reader_runs_only_after_the_verifier_has_answered(world, accepted, monkeypatch):
    order: list[str] = []
    real = A.admission_errors

    def spy(*a, **k):
        order.append("verify")
        return real(*a, **k)

    monkeypatch.setattr(A, "admission_errors", spy)
    res, _ = _look(world, reader=lambda req: order.append("read"))
    assert res.status == G.READ and order == ["verify", "read"]


# ---- denied inputs: each makes zero reads and returns a structured denial ----

def _unsigned(w):
    m = copy.deepcopy(w["m"])
    m["reviewer"]["signed"] = False
    return m


def _near_spelled(w):
    m = copy.deepcopy(w["m"])
    next(h for h in m["hypotheses"] if h["id"] == HYP)["status"] = "admitted"
    return m


def _duplicate_hypothesis(w):
    m = copy.deepcopy(w["m"])
    m["hypotheses"].append(copy.deepcopy(next(h for h in m["hypotheses"] if h["id"] == HYP)))
    return _resign(w, m)


def _relabelled_after_signing(w):
    m = copy.deepcopy(w["m"])
    m["signed_at"] = "2026-11-19"
    return m


def _tampered_input(w):
    m = copy.deepcopy(w["m"])
    next(i for i in m["inputs"] if i.get("admission_status") == "ADMITTED")["missingness"] = "edited after signing"
    return m


@pytest.mark.parametrize("build", [_unsigned, _near_spelled, _duplicate_hypothesis, _relabelled_after_signing,
                                   _tampered_input])
def test_an_inadmissible_manifest_makes_zero_reads(world, accepted, build):
    res, sentinel = _look(world, manifest=build(world))
    _denied(res, sentinel)


def test_a_missing_signature_makes_zero_reads(world, accepted):
    (world["root"] / A.SIGNATURE_DIR / f"{HYP}.operator.sig").unlink()
    res, sentinel = _look(world)
    _denied(res, sentinel)


@pytest.mark.parametrize("bad", [None, [], "manifest", 7, True])
def test_a_manifest_that_is_not_a_mapping_makes_zero_reads(world, accepted, bad):
    res, sentinel = _look(world, manifest=bad)
    _denied(res, sentinel, "not a mapping")


@pytest.mark.parametrize("key", ["inputs", "gaps", "hypotheses"])
@pytest.mark.parametrize("bad", ["x", {"id": HYP}, 5])
def test_a_collection_that_is_not_a_list_makes_zero_reads(world, accepted, key, bad):
    m = copy.deepcopy(world["m"])
    m[key] = bad
    res, sentinel = _look(world, manifest=m)
    _denied(res, sentinel, "not a list")


@pytest.mark.parametrize("key", ["inputs", "gaps", "hypotheses"])
@pytest.mark.parametrize("bad", [None, "x", 3, ["a"]])
def test_a_malformed_member_makes_zero_reads(world, accepted, key, bad):
    m = copy.deepcopy(world["m"])
    m[key] = [bad] + m[key]
    res, sentinel = _look(world, manifest=m)
    _denied(res, sentinel, "not a mapping")


# ---- the named hypothesis must itself be admitted ----

def test_an_empty_manifest_verifies_nothing_and_is_not_permission(accepted):
    assert A.admission_errors({}, today=TODAY) == []  # the trap: the verifier alone says 'no errors'
    sentinel = Sentinel()
    res = G._run_look({}, HYP, None, sentinel, repo_root=M.REPO, today=None)
    _denied(res, sentinel, "not an ADMITTED row")


def test_admitting_one_hypothesis_does_not_admit_another(world, accepted):
    res, sentinel = _look(world, hypothesis="D2-H3")
    _denied(res, sentinel, "not an ADMITTED row")


@pytest.mark.parametrize("hid", [None, "", 7, ["D2-H2"], "D9-H9", "d2-h2"])
def test_an_unsupported_or_malformed_hypothesis_id_makes_zero_reads(world, accepted, hid):
    res, sentinel = _look(world, hypothesis=hid)
    _denied(res, sentinel)


# ---- fail closed on the gate's own collaborators ----

@pytest.mark.parametrize("reader", [None, "reader", 3, [lambda r: r]])
def test_a_reader_that_is_not_callable_is_denied_not_raised(world, accepted, reader):
    before = _ledger(world).read_bytes()
    res = G._run_look(world["m"], HYP, None, reader, repo_root=world["root"], today=TODAY)
    assert res.status == G.DENIED and any("not callable" in e for e in res.errors)
    assert _ledger(world).read_bytes() == before  # a look that cannot read does not spend the window


def test_a_verifier_that_raises_denies_the_look(world, accepted, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("verifier broke")

    monkeypatch.setattr(A, "admission_errors", boom)
    res, sentinel = _look(world)
    _denied(res, sentinel, "RuntimeError")


def test_a_reader_that_raises_is_reported_and_not_retried(world, accepted):
    sentinel = Sentinel(error=OSError("disk gone"))
    res, _ = _look(world, reader=sentinel)
    assert res.status == G.READ_FAILED and "OSError" in res.errors[0]
    assert len(sentinel.requests) == 1
    assert [e for e, _ in res.events] == ["admission_verified", "look_spent", "read_started", "look_closed"]


# ---- no way around the gate ----

def test_the_gate_has_no_override_argument():
    """The door takes a hypothesis, a cell and a reader: no override, root, manifest, ledger or clock (B1)."""
    params = inspect.signature(G.run_look).parameters
    assert list(params) == ["hypothesis", "cell", "reader"]
    assert list(inspect.signature(G.register_look).parameters) == ["hypothesis", "cell", "look_date", "place"]
    assert all(p.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD and p.default is inspect.Parameter.empty
               for p in params.values())


def _calls(fn_node):
    for node in ast.walk(fn_node):
        if isinstance(node, ast.Call):
            yield node


def test_the_verifier_call_precedes_the_reader_call_in_the_source():
    tree = ast.parse(Path(G.__file__).read_text(encoding="utf-8"))
    door = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "run_look")
    run = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_run_look")
    deny = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_denials")
    # the door never calls the reader itself; it hands it to the seam exactly once
    assert not [c for c in _calls(door) if isinstance(c.func, ast.Name) and c.func.id == "reader"]
    assert len([c for c in _calls(door) if isinstance(c.func, ast.Name) and c.func.id == "_run_look"]) == 1
    verify_lines = [c.lineno for c in _calls(deny)
                    if isinstance(c.func, ast.Attribute) and c.func.attr == "admission_errors"]
    reader_lines = [c.lineno for c in _calls(run) if isinstance(c.func, ast.Name) and c.func.id == "reader"]
    denial_lines = [c.lineno for c in _calls(run) if isinstance(c.func, ast.Name) and c.func.id == "_denials"]
    assert len(verify_lines) == 1 and len(reader_lines) == 1 and len(denial_lines) == 1
    assert denial_lines[0] < reader_lines[0]  # run_look asks _denials before it ever calls the reader
    ret = [n for n in ast.walk(run) if isinstance(n, ast.If)]
    assert ret and ret[0].lineno < reader_lines[0] and any(isinstance(b, ast.Return) for b in ret[0].body)
    # the look is spent in the ledger before the reader is called, and a refused spend returns first
    spend_lines = [c.lineno for c in _calls(run) if isinstance(c.func, ast.Name) and c.func.id == "_append"]
    assert len(spend_lines) == 2 and denial_lines[0] < spend_lines[0] < reader_lines[0] < spend_lines[1]
    refused = [n for n in run.body if isinstance(n, ast.If) and spend_lines[0] < n.lineno < reader_lines[0]]
    assert refused and all(any(isinstance(b, ast.Return) for b in n.body) for n in refused)


def _imports(path: Path) -> set[str]:
    out: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            out.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            out.add(node.module or "")
            out.update(f"{node.module}.{a.name}" for a in node.names)
    return out


def test_the_gate_imports_no_data_access_of_its_own():
    imported = _imports(Path(G.__file__))
    stdlib = {"__future__", "argparse", "dataclasses", "datetime", "fcntl", "hashlib", "json", "os", "pathlib",
              "pwd", "secrets", "stat", "subprocess", "sys", "typing"}
    # subprocess: read-only git queries for the ledger anchor (pinned below); pwd, secrets, stat: the place file
    assert {m.split(".")[0] for m in imported} <= stdlib | {"analysis"}
    assert {m for m in imported if m.startswith("analysis.")} <= {"analysis.d0_admission", "analysis.d0_manifest"}


HOLDOUT_READERS = ("holdout_basis_probe", "evals.e3.holdout", "evals.e3")
_SKIP_DIRS = {"tests", "node_modules", "__pycache__", "venv", "site-packages"}


def _repo_modules():
    """Every .py file in the committed tree outside tests/ and hidden or vendored directories."""
    for dirpath, dirnames, filenames in os.walk(G.COMMITTED_ROOT):
        dirnames[:] = sorted(d for d in dirnames if not d.startswith(".") and d not in _SKIP_DIRS)
        for name in sorted(filenames):
            if name.endswith(".py"):
                yield Path(dirpath) / name


_D_TRACK = re.compile(r"\banalysis\.d[012]_\w+|\bfrom analysis import\b[^\n]*\bd[012]_\w+")


def test_no_d_track_module_anywhere_imports_a_holdout_reader():
    """A look must go through the gate. No module that is, or imports, a D-track module
    (``analysis/d0_*``, ``d1_*``, ``d2_*``), anywhere in the repository, may import a holdout reader itself."""
    offenders, scanned = [], 0
    for path in _repo_modules():
        rel = path.relative_to(G.COMMITTED_ROOT).as_posix()
        if rel == "analysis/d1_look_gate.py":
            continue
        own = bool(re.fullmatch(r"analysis/d[012]_\w+\.py", rel))
        text = path.read_text(encoding="utf-8", errors="replace")
        if not own and not _D_TRACK.search(text):
            continue
        scanned += 1
        for mod in _imports(path):
            if any(h in mod for h in HOLDOUT_READERS):
                offenders.append((rel, mod))
    assert scanned >= 5, "the scan found too few D-track modules to mean anything"
    assert offenders == []


# ---- B1 (G14 activation review, #1129): the door is bound to committed state ----

def test_the_committed_root_is_this_checkout():
    assert G.COMMITTED_ROOT == M.REPO == Path(G.__file__).resolve().parents[1]
    assert (G.COMMITTED_ROOT / M.MANIFEST_PATH).is_file()


@pytest.mark.parametrize("kw", ["repo_root", "manifest", "today", "accepted"])
def test_the_door_refuses_a_caller_root_manifest_or_clock(world, accepted, kw):
    """Review probe 6: ``run_look(..., repo_root=<temp>)`` resolved the contract under the caller's
    tree. The door now has no such parameter: Python refuses the call before any read."""
    sentinel = Sentinel()
    value = {"repo_root": world["root"], "manifest": world["m"], "today": TODAY, "accepted": True}[kw]
    with pytest.raises(TypeError):
        G.run_look(HYP, None, sentinel, **{kw: value})
    assert sentinel.requests == []


@pytest.mark.parametrize("kw", ["repo_root", "manifest", "today", "ledger", "registered_on"])
def test_registration_refuses_a_caller_root_manifest_ledger_or_clock(world, kw):
    with pytest.raises(TypeError):
        G.register_look(HYP, None, "2099-01-01", _here(), **{kw: world["root"]})


def test_a_caller_manifest_cannot_be_passed_positionally(world, accepted):
    sentinel = Sentinel()
    with pytest.raises(TypeError):
        G.run_look(world["m"], HYP, None, sentinel)
    assert sentinel.requests == []
    _denied(G.run_look(world["m"], HYP, sentinel), sentinel, "hypothesis id must be a non-empty string")


def test_a_self_signed_temp_world_is_denied_through_the_door(world, accepted, monkeypatch):
    """The suite's own throwaway-key world reads through the private seam, but not through the door,
    even when the process runs inside that world."""
    control = Sentinel()
    assert G._run_look(world["m"], HYP, None, control, repo_root=world["root"], today=TODAY).status == G.READ
    assert len(control.requests) == 1
    mpath = world["root"] / M.MANIFEST_PATH
    mpath.parent.mkdir(parents=True, exist_ok=True)
    mpath.write_text(json.dumps(world["m"]), encoding="utf-8")
    monkeypatch.chdir(world["root"])
    sentinel = Sentinel()
    res = G.run_look(HYP, None, sentinel)
    _denied(res, sentinel)


@pytest.mark.parametrize("hid", ["D1-F1", HYP])
def test_a_stubbed_verifier_cannot_admit_a_manifest_the_door_never_reads(world, accepted, monkeypatch, hid):
    """Review probe 5: with ``admission_errors`` stubbed to 'admitted', three caller-manifest looks
    gave READ, READ, READ. The door reads only the committed manifest, which admits nothing."""
    monkeypatch.setattr(A, "admission_errors", lambda *a, **k: [])
    for _ in range(3):
        sentinel = Sentinel()
        res = G.run_look(hid, _cell(hid), sentinel)
        _denied(res, sentinel, "not an ADMITTED row")


def test_the_door_verifies_the_committed_manifest_at_the_committed_root_on_the_real_clock(monkeypatch):
    seen: list[tuple] = []
    real = A.admission_errors

    def spy(manifest, repo_root=M.REPO, today=None, accepted=None):
        seen.append((copy.deepcopy(manifest), repo_root, today, accepted))
        return real(manifest, repo_root=repo_root, today=today, accepted=accepted)

    monkeypatch.setattr(A, "admission_errors", spy)
    sentinel = Sentinel()
    _denied(G.run_look("D1-F1", "+5", sentinel), sentinel)
    committed = json.loads((M.REPO / M.MANIFEST_PATH).read_text(encoding="utf-8"))
    assert seen == [(committed, G.COMMITTED_ROOT, None, None)]  # None: the verifier's own UTC date


def _relocate(world, monkeypatch):
    """Point the door's committed root at a synthetic tree holding the world's manifest. This stands in
    for a commit that admits ``HYP``; it is the only way a test can show the door's positive path."""
    path = world["root"] / M.MANIFEST_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(world["m"]), encoding="utf-8")
    if not (world["root"] / ".git").exists():  # the public doors refuse a root with no .git (R3 on #1605)
        _git(world["root"], "init", "-q")
    monkeypatch.setattr(G, "COMMITTED_ROOT", world["root"])
    return path


def test_an_admission_committed_at_the_root_reads_once_with_that_manifest_digest(world, accepted, monkeypatch):
    _relocate(world, monkeypatch)
    monkeypatch.setattr(A, "_today", lambda: TODAY)  # the registered look date; the door has no clock argument
    sentinel = Sentinel(result={"rows": 1})
    res = G.run_look(HYP, None, sentinel)
    assert res.status == G.READ and len(sentinel.requests) == 1
    assert sentinel.requests[0]["manifest_sha256"] == A.manifest_digest(world["m"])
    assert sentinel.requests[0]["gate"] == G.GATE_VERSION == "d1-look-gate-v4"


def test_a_committed_manifest_edited_after_signing_is_denied_through_the_door(world, accepted, monkeypatch):
    path = _relocate(world, monkeypatch)
    m = copy.deepcopy(world["m"])
    m["signed_at"] = "2026-11-13"  # any edit changes the digest the signatures cover
    path.write_text(json.dumps(m), encoding="utf-8")
    monkeypatch.setattr(A, "_today", lambda: TODAY)
    sentinel = Sentinel()
    _denied(G.run_look(HYP, None, sentinel), sentinel)


def test_the_door_uses_the_real_clock_not_a_callers(world, accepted, monkeypatch):
    """A non-today clock: the world was admitted 2026-11-15. On a real date before that the door denies."""
    _relocate(world, monkeypatch)
    monkeypatch.setattr(A, "_today", lambda: date(2026, 11, 14))
    sentinel = Sentinel()
    _denied(G.run_look(HYP, None, sentinel), sentinel, "admission.signed_at is in the future")


@pytest.mark.parametrize("content", [None, b"{not json", b"\xff\xfe\x00"])
def test_an_unreadable_committed_manifest_denies_the_look(tmp_path, accepted, monkeypatch, content):
    if content is not None:
        (tmp_path / M.MANIFEST_PATH).parent.mkdir(parents=True)
        (tmp_path / M.MANIFEST_PATH).write_bytes(content)
    (tmp_path / ".git").mkdir()  # past the no-.git refusal, so the manifest read is what denies
    monkeypatch.setattr(G, "COMMITTED_ROOT", tmp_path)
    sentinel = Sentinel()
    _denied(G.run_look(HYP, None, sentinel), sentinel, "committed manifest unreadable")


def test_no_module_outside_tests_calls_the_private_seam():
    """``_run_look`` and ``_register_look`` take a manifest, root and clock; only the doors in their own
    module may call them."""
    seam = re.compile(r"\b_run_look\b|\b_register_look\b")
    users = [p.relative_to(G.COMMITTED_ROOT).as_posix() for p in _repo_modules()
             if seam.search(p.read_text(encoding="utf-8", errors="replace"))]
    assert users == ["analysis/d1_look_gate.py"]


# ---- one look per cell (contract §4, §5.2, §7.2, §7.3; first-admission requirement on #1129) ----

def _lines(w) -> list[dict]:
    return [json.loads(x) for x in _ledger(w).read_text(encoding="utf-8").splitlines()]


def test_the_committed_ledger_is_sound_and_registers_nothing():
    entries, errs = G.read_ledger(G.COMMITTED_ROOT)
    assert errs == [] and entries == []
    assert G.main(["check"]) == 0


def test_a_look_that_was_never_registered_is_denied_with_zero_reads(bare):
    res, sentinel = _look(bare)
    _denied(res, sentinel, "no registration in the look ledger")
    assert not _ledger(bare).exists()  # a denial writes nothing


def test_three_looks_give_read_denied_denied(world):
    """Review probe 5: three looks through an admitted row gave READ, READ, READ."""
    first, s1 = _look(world, reader=Sentinel(result=1))
    second, s2 = _look(world)
    third, s3 = _look(world)
    assert first.status == G.READ and len(s1.requests) == 1
    _denied(second, s2, "this look is spent")
    _denied(third, s3, "this look is spent")
    assert [e["kind"] for e in _lines(world)] == [G.REGISTERED, G.OPENED, G.CLOSED]
    assert _lines(world)[-1]["outcome"] == G.READ


def test_a_failed_read_is_spent(world):
    failed, _ = _look(world, reader=Sentinel(error=OSError("disk gone")))
    assert failed.status == G.READ_FAILED
    assert _lines(world)[-1]["outcome"] == G.READ_FAILED
    again, sentinel = _look(world)
    _denied(again, sentinel, "this look is spent")


def test_a_read_that_dies_is_spent(world):
    """A reader that never returns (here: a BaseException) leaves OPENED with no CLOSED; that is spent."""
    def dies(request):
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        _look(world, reader=dies)
    assert [e["kind"] for e in _lines(world)] == [G.REGISTERED, G.OPENED]
    again, sentinel = _look(world)
    _denied(again, sentinel, "this look is spent")
    assert G.read_ledger(world["root"])[1] == []


def test_the_spend_is_on_disk_before_the_reader_runs(world):
    seen: list[list[str]] = []
    res, _ = _look(world, reader=lambda request: seen.append([e["kind"] for e in _lines(world)]) or request)
    assert res.status == G.READ and seen == [[G.REGISTERED, G.OPENED]]
    assert res.data["look_seq"] == 2


def test_the_door_opens_only_on_the_registered_date(world):
    early, s1 = _look(world, today=DAY_BEFORE)
    _denied(early, s1, "does not open before that date")
    late, s2 = _look(world, today=TODAY + timedelta(days=1))
    _denied(late, s2, "abandoned unread")
    assert [e["kind"] for e in _lines(world)] == [G.REGISTERED]


def test_an_abandoned_look_cannot_be_registered_again(world):
    later = TODAY + timedelta(days=30)
    res = _register(world, look_date=later + timedelta(days=1), on=later)
    assert res.status == G.DENIED and "already registered" in res.errors[0]
    again, sentinel = _look(world, today=later + timedelta(days=1))
    _denied(again, sentinel, "abandoned unread")


def test_a_spent_look_cannot_be_registered_again(world):
    assert _look(world)[0].status == G.READ
    res = _register(world, look_date=TODAY + timedelta(days=2), on=TODAY + timedelta(days=1))
    assert res.status == G.DENIED and "already registered" in res.errors[0]


@pytest.mark.parametrize("look_date", [DAY_BEFORE, DAY_BEFORE - timedelta(days=1), "2026-13-01", "tomorrow", None, 7])
def test_a_registration_must_name_a_real_later_date(bare, look_date):
    res = _register(bare, look_date=look_date)
    assert res.status == G.DENIED and "look_date must be a real YYYY-MM-DD date after today" in res.errors[0]
    assert not _ledger(bare).exists()


def test_a_registration_needs_the_same_admission_as_a_look(bare, monkeypatch):
    assert _register(bare, manifest=_unsigned(bare)).status == G.DENIED
    assert _register(bare, hypothesis="D2-H3").status == G.DENIED
    monkeypatch.setattr(A, "VERIFIER_ACCEPTED", False)
    assert _register(bare).status == G.DENIED
    assert not _ledger(bare).exists()


def test_registering_through_the_door_is_denied_at_the_committed_root():
    for hid in A.FROZEN_SPEC["hypotheses"]:
        res = G.register_look(hid, _cell(hid), "2099-01-01", _here())
        assert res.status == G.DENIED
    assert not (G.COMMITTED_ROOT / G.LEDGER_PATH).exists()
    assert G.main(["register", HYP, "--look-date", "2099-01-01", "--place", _here()]) == 1


def test_a_registration_through_the_door_uses_the_real_clock(bare, monkeypatch):
    _relocate(bare, monkeypatch)
    monkeypatch.setattr(A, "_today", lambda: DAY_BEFORE)
    assert G.register_look(HYP, None, DAY_BEFORE.isoformat(), _here()).status == G.DENIED  # not after today
    res = G.register_look(HYP, None, TODAY.isoformat(), _here())
    assert res.status == G.REGISTERED and res.data["registered_on"] == DAY_BEFORE.isoformat()
    sentinel = Sentinel()
    _denied(G.run_look(HYP, None, sentinel), sentinel, "does not open before that date")
    monkeypatch.setattr(A, "_today", lambda: TODAY)
    assert G.run_look(HYP, None, Sentinel()).status == G.READ


# ---- the door names one window and one cell ----

def test_a_d1_look_opens_the_holdout_for_one_cell_only(d1world):
    assert _register(d1world, D1, "+5").status == G.REGISTERED
    res, sentinel = _look(d1world, hypothesis=D1, cell="+5")
    assert res.status == G.READ and res.cell == "+5"
    req = sentinel.requests[0]
    assert req["cell"] == "+5"
    assert req["window"] == {"name": "holdout", "start": "2019-01-01", "end": "2025-12-31"}
    assert "dev" not in json.dumps(req)
    other, s2 = _look(d1world, hypothesis=D1, cell="+20")
    _denied(other, s2, "no registration in the look ledger")  # one cell's look does not open the other
    again, s3 = _look(d1world, hypothesis=D1, cell="+5")
    _denied(again, s3, "this look is spent")


def test_each_cell_has_its_own_one_look(d1world):
    for cell in ("+5", "+20"):
        assert _register(d1world, D1, cell).status == G.REGISTERED
    for cell in ("+5", "+20"):
        res, sentinel = _look(d1world, hypothesis=D1, cell=cell)
        assert res.status == G.READ and sentinel.requests[0]["cell"] == cell
    assert G.read_ledger(d1world["root"])[1] == []


@pytest.mark.parametrize("cell", [None, "", "+7", "5", 5, ["+5"], "+5 "])
def test_a_cell_outside_the_frozen_cells_is_denied(d1world, cell):
    assert _register(d1world, D1, cell).status == G.DENIED
    res, sentinel = _look(d1world, hypothesis=D1, cell=cell)
    _denied(res, sentinel, "cell must be one of")


@pytest.mark.parametrize("cell", ["+5", "", "all", 0])
def test_a_hypothesis_without_cells_takes_no_cell(world, cell):
    res, sentinel = _look(world, cell=cell)
    _denied(res, sentinel, "has no cells")


def test_a_reader_cannot_change_the_frozen_spec_through_the_request(world):
    """Activation review, note 1: the request used to alias the window dict inside FROZEN_SPEC."""
    def vandal(request):
        request["window"]["start"] = "1900-01-01"
        request["window"]["holdout"] = ["1900-01-01", "2099-12-31"]
        request["cell"] = "+5"

    assert _look(world, reader=vandal)[0].status == G.READ
    assert A.frozen_spec_errors() == []
    assert A.frozen_hypothesis(HYP)["window"] == {"forward_from": "2026-11-12"}
    assert _lines(world)[-1]["window"] == {"name": "forward_from", "start": "2026-11-12", "end": None}


# ---- a ledger that cannot be trusted or written denies every look ----

def _rewrite(w, fn):
    lines = _ledger(w).read_bytes().splitlines(keepends=True)
    _ledger(w).write_bytes(b"".join(fn(lines)))


def _edit_first(lines):
    entry = json.loads(lines[0])
    entry["look_date"] = "2026-11-25"
    return [A.canonical(entry) + b"\n"] + lines[1:]


@pytest.mark.parametrize("damage,needle", [
    (lambda ls: ls[1:], "seq is not the integer 1"),                                   # the registration removed after a look
    (lambda ls: [ls[0]], None),                                             # truncated back to 'unopened': see below
    (_edit_first, "prev does not match"),                                   # an earlier line edited
    (lambda ls: ls[:-1] + [ls[-1][:-1]], "not terminated"),                 # a torn last line
    (lambda ls: ls + [b"{}\n"], "unknown kind"),
    (lambda ls: ls + [b"not json\n"], "not UTF-8 JSON"),
    (lambda ls: [ls[0], ls[1].replace(b'","', b'", "', 1)] + ls[2:], "not in canonical form"),
    (lambda ls: ls + [ls[1]], "seq is not the integer 4"),                              # a replayed OPENED
])
def test_a_damaged_ledger_denies_the_look(bare, damage, needle):
    assert _register(bare).status == G.REGISTERED
    assert _look(bare)[0].status == G.READ
    assert [e["kind"] for e in _lines(bare)] == [G.REGISTERED, G.OPENED, G.CLOSED]
    _rewrite(bare, damage)
    res, sentinel = _look(bare)
    if needle is None:
        # Cutting the ledger back to its committed registration is not detectable from the file alone:
        # the trust boundary is the checkout (module docstring). It reads once more, on the look date only.
        assert G.read_ledger(bare["root"])[1] == [] and res.status == G.READ
        return
    _denied(res, sentinel, needle)
    assert any(needle in e for e in G.read_ledger(bare["root"])[1])
    assert _register(bare, "D2-H3").status == G.DENIED  # nothing is appended to a ledger that is not sound


@pytest.mark.parametrize("entry,needle", [
    ({"kind": "OPENED"}, "are not exactly the OPENED fields"),
    ({"hypothesis": "D2-H1a"}, "not a supported hypothesis"),
    ({"cell": "+5"}, "has no cells"),
    ({"window": {"name": "forward_from", "start": "2020-01-01", "end": None}}, "is not the frozen"),
    ({"schema": "d1-look-ledger/0"}, "schema is not"),
    ({"manifest_sha256": "abc"}, "manifest_sha256"),
    ({"look_date": "2026-11-19"}, "look_date must be after registered_on"),
    ({"registered_on": "2026-02-30"}, "real YYYY-MM-DD"),
    ({"seq": True}, "seq is not the integer 1"),
    ({"seq": 2}, "seq is not the integer 1"),
    ({"prev": "0" * 64}, "prev does not match"),
])
def test_a_malformed_ledger_line_is_refused(bare, entry, needle):
    assert _register(bare).status == G.REGISTERED
    line = {**_lines(bare)[0], **entry}
    _ledger(bare).write_bytes(A.canonical(line) + b"\n")
    entries, errs = G.read_ledger(bare["root"])
    assert entries == [] and len(errs) == 1 and needle in errs[0], errs
    res, sentinel = _look(bare)
    _denied(res, sentinel, needle)


def test_a_hand_written_second_registration_is_refused(bare):
    assert _register(bare).status == G.REGISTERED
    first = _ledger(bare).read_bytes()
    second = {**_lines(bare)[0], "seq": 2, "prev": G._line_sha(first[:-1]), "look_date": "2026-12-01"}
    _ledger(bare).write_bytes(first + A.canonical(second) + b"\n")
    res, sentinel = _look(bare, today=date(2026, 12, 1))
    _denied(res, sentinel, "a second REGISTERED")


def test_a_hand_written_open_on_another_date_is_refused(bare):
    assert _register(bare).status == G.REGISTERED
    first = _ledger(bare).read_bytes()
    reg = _lines(bare)[0]
    opened = {"schema": G.LEDGER_SCHEMA, "seq": 2, "prev": G._line_sha(first[:-1]), "kind": G.OPENED,
              "hypothesis": HYP, "cell": None, "window": reg["window"], "manifest_sha256": reg["manifest_sha256"],
              "basis_sha256": reg["basis_sha256"], "place_sha256": reg["place_sha256"],
              "opened_on": "2026-11-21", "gate": G.GATE_VERSION}
    _ledger(bare).write_bytes(first + A.canonical(opened) + b"\n")
    assert "other than the registered look_date" in G.read_ledger(bare["root"])[1][0]


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores file modes")
def test_a_ledger_that_cannot_be_appended_to_denies_the_look(world):
    _ledger(world).chmod(0o444)
    try:
        res, sentinel = _look(world)
        _denied(res, sentinel, "cannot be opened for append")
    finally:
        _ledger(world).chmod(0o644)


def test_a_symlinked_ledger_denies_the_look(world, tmp_path_factory):
    outside = tmp_path_factory.mktemp("outside") / "ledger.jsonl"
    outside.write_bytes(_ledger(world).read_bytes())
    _ledger(world).unlink()
    _ledger(world).symlink_to(outside)
    res, sentinel = _look(world)
    _denied(res, sentinel, "symlink")
    assert "symlink" in G.read_ledger(world["root"])[1][0]


def test_two_racing_looks_make_one_read(world):
    barrier, results, reads = threading.Barrier(2), [], []

    def one():
        barrier.wait()
        results.append(G._run_look(world["m"], HYP, None, lambda request: reads.append(request["look_seq"]),
                                   repo_root=world["root"], today=TODAY).status)

    threads = [threading.Thread(target=one) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(results) == [G.DENIED, G.READ] and reads == [2]
    assert G.read_ledger(world["root"])[1] == []


def test_the_spend_waits_for_the_ledger_lock(world):
    """Check-then-append is one locked step: while another writer holds the ledger, no look reads."""
    reads, done = [], threading.Event()
    fd = os.open(_ledger(world), os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        t = threading.Thread(target=lambda: (_look(world, reader=lambda request: reads.append(1)), done.set()))
        t.start()
        assert not done.wait(0.4) and reads == []
        assert [e["kind"] for e in _lines(world)] == [G.REGISTERED]
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)
    t.join(10)
    assert done.is_set() and reads == [1]


# ---- activation review, note 2: nothing the verifier reads may come through a symlink ----

def _swap_for_symlink(path: Path, outside_dir: Path) -> None:
    target = outside_dir / path.name
    target.write_bytes(path.read_bytes())
    path.unlink()
    path.symlink_to(target)


@pytest.mark.parametrize("rel", [A.ALLOWED_SIGNERS, A.SIGNATURE_DIR / f"{HYP}.reviewer.sig",
                                 A.SIGNATURE_DIR / f"{HYP}.operator.sig", M.CONTRACT_PATH])
def test_a_verifier_file_behind_a_symlink_is_refused(world, tmp_path_factory, rel):
    """The bytes are identical, so only the path check can refuse this."""
    assert A.admission_errors(world["m"], repo_root=world["root"], today=TODAY) == []
    _swap_for_symlink(world["root"] / rel, tmp_path_factory.mktemp("outside"))
    errs = A.admission_errors(world["m"], repo_root=world["root"], today=TODAY)
    assert errs and all("symlink" in e for e in errs), errs
    res, sentinel = _look(world)
    _denied(res, sentinel, "symlink")


def test_a_signature_directory_behind_a_symlink_is_refused(world, tmp_path_factory):
    real = world["root"] / A.SIGNATURE_DIR
    moved = tmp_path_factory.mktemp("outside") / "d0-admission"
    shutil.move(str(real), str(moved))
    real.symlink_to(moved, target_is_directory=True)
    errs = A.admission_errors(world["m"], repo_root=world["root"], today=TODAY)
    assert errs and all("symlink" in e for e in errs), errs


def test_a_committed_manifest_behind_a_symlink_denies_the_look(world, tmp_path_factory, monkeypatch):
    path = _relocate(world, monkeypatch)
    monkeypatch.setattr(A, "_today", lambda: TODAY)
    _swap_for_symlink(path, tmp_path_factory.mktemp("outside"))
    sentinel = Sentinel()
    _denied(G.run_look(HYP, None, sentinel), sentinel, "symlink")


def test_no_verifier_file_in_the_committed_tree_is_a_symlink():
    for rel in (M.CONTRACT_PATH, M.MANIFEST_PATH, A.ALLOWED_SIGNERS, G.LEDGER_PATH):
        assert A.tree_path_errors(G.COMMITTED_ROOT, rel, "committed") == []


# ---- review notes N5 and N6 on the one-look change: the write path and the sequence number ----

@pytest.mark.parametrize("seq", [1.0, True, "1"])
def test_a_sequence_number_that_is_not_an_integer_is_refused(world, seq):
    """``1.0 == 1`` and ``True == 1`` in Python; a rewritten chain must not pass on that."""
    entry = json.loads(_ledger(world).read_bytes())
    assert entry["seq"] == 1 and G.read_ledger(world["root"])[1] == []
    _ledger(world).write_bytes(A.canonical({**entry, "seq": seq}) + b"\n")
    assert G.read_ledger(world["root"])[1] == ["look ledger line 1: seq is not the integer 1"]
    res, sentinel = _look(world)
    _denied(res, sentinel, "seq is not the integer 1")


def test_every_ledger_line_is_synced_before_the_door_moves_on(bare, monkeypatch):
    synced: list[int] = []
    real = os.fsync

    def recording(fd):
        synced.append(len(_ledger(bare).read_bytes().splitlines()))  # lines on disk when the sync is asked for
        real(fd)

    monkeypatch.setattr(G.os, "fsync", recording)
    assert _register(bare).status == G.REGISTERED and synced == [1]
    order: list[int] = []
    res, _ = _look(bare, reader=lambda request: order.append(len(synced)))
    assert res.status == G.READ and order == [2], "the OPENED line was not synced before the reader ran"
    assert synced == [1, 2, 3]  # REGISTERED, OPENED, CLOSED: one sync each


def test_a_spend_that_cannot_be_synced_denies_the_look(world, monkeypatch):
    def failing(fd):
        raise OSError("disk gone")

    monkeypatch.setattr(G.os, "fsync", failing)
    res, sentinel = _look(world)
    _denied(res, sentinel, "cannot be written")


def test_a_short_write_denies_the_look_and_leaves_the_ledger_refused(world, monkeypatch):
    real = os.write
    # only the ledger line is cut (everything but its newline); other writers in the process are untouched
    with monkeypatch.context() as mp:
        mp.setattr(G.os, "write", lambda fd, data: real(fd, data[:-1] if G.LEDGER_SCHEMA.encode() in data else data))
        res, sentinel = _look(world)
        _denied(res, sentinel, "short write")
    assert "torn write" in G.read_ledger(world["root"])[1][0]
    res, sentinel = _look(world)
    _denied(res, sentinel, "torn write")


def test_the_append_itself_refuses_a_symlinked_ledger(world, tmp_path_factory, monkeypatch):
    """The path check normally refuses this first; with that check out of the way the open must still refuse."""
    outside = tmp_path_factory.mktemp("outside") / "ledger.jsonl"
    before = _ledger(world).read_bytes()
    outside.write_bytes(before)
    _ledger(world).unlink()
    _ledger(world).symlink_to(outside)
    monkeypatch.setattr(G, "_ledger_file", lambda root: (Path(root).resolve() / G.LEDGER_PATH, None))
    res, sentinel = _look(world)
    _denied(res, sentinel, "cannot be opened for append")
    assert outside.read_bytes() == before


# ---- review note N2: where the root is a git checkout, the ledger at HEAD anchors the ledger on disk ----

needs_git = pytest.mark.skipif(shutil.which("git") is None, reason="git not installed")


def _git(root: Path, *args: str) -> None:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    subprocess.run(["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                    "-c", "commit.gpgsign=false", "-c", "init.defaultBranch=main", *args],
                   check=True, capture_output=True, env=env)


def _commit_all(w, message="state") -> None:
    if not (w["root"] / ".git").exists():
        _git(w["root"], "init", "-q")
    _git(w["root"], "add", "-A")
    _git(w["root"], "commit", "-q", "--allow-empty", "-m", message)


ANCHOR = "does not start with the ledger committed at HEAD"


@needs_git
def test_a_committed_registration_still_opens_and_later_lines_extend_it(world):
    _commit_all(world)
    assert G.committed_ledger(world["root"]) == (_ledger(world).read_bytes(), None)
    res, sentinel = _look(world)
    assert res.status == G.READ and len(sentinel.requests) == 1  # OPENED and CLOSED are appended after HEAD's line
    entries, errs = G.read_ledger(world["root"])
    assert errs == [] and [e["kind"] for e in entries] == [G.REGISTERED, G.OPENED, G.CLOSED]


@needs_git
@pytest.mark.parametrize("damage", ["deleted", "emptied", "rewritten"])
def test_a_ledger_changed_after_it_was_committed_denies_everything(world, damage):
    """The rewrite is a sound, well-chained ledger on its own: only the committed copy can refuse it."""
    _commit_all(world)
    _ledger(world).unlink()
    if damage == "emptied":
        _ledger(world).write_bytes(b"")
    if damage == "rewritten":  # a fresh registration for a later day, as after an abandoned look
        assert _register(world, look_date=TODAY + timedelta(days=1), on=TODAY).status == G.DENIED
        entry = {"schema": G.LEDGER_SCHEMA, "seq": 1, "prev": "", "kind": G.REGISTERED, "hypothesis": HYP, "cell": None,
                 "window": G.look_window(A.frozen_hypothesis(HYP)), "manifest_sha256": A.manifest_digest(world["m"]),
                 "basis_sha256": G.basis_sha256(world["m"], HYP), "place_sha256": _here(),
                 "registered_on": TODAY.isoformat(), "look_date": (TODAY + timedelta(days=1)).isoformat()}
        _ledger(world).write_bytes(A.canonical(entry) + b"\n")
        assert G.parse_ledger(_ledger(world).read_bytes())[1] == []
    assert any(ANCHOR in e for e in G.read_ledger(world["root"])[1])
    for today in (TODAY, TODAY + timedelta(days=1)):
        res, sentinel = _look(world, today=today)
        _denied(res, sentinel, ANCHOR)
    assert _register(world, look_date=TODAY + timedelta(days=2), on=TODAY).status == G.DENIED
    if damage == "deleted":
        assert not _ledger(world).exists()  # a refused registration does not recreate the file


@needs_git
def test_a_checkout_with_no_commit_or_no_committed_ledger_anchors_the_empty_ledger(bare):
    _git(bare["root"], "init", "-q")
    assert G.committed_ledger(bare["root"]) == (b"", None)
    _commit_all(bare, "no ledger yet")
    assert G.committed_ledger(bare["root"]) == (b"", None)
    assert _register(bare).status == G.REGISTERED
    res, sentinel = _look(bare)
    assert res.status == G.READ and len(sentinel.requests) == 1


def test_a_root_that_is_not_a_git_checkout_has_no_anchor(world):
    assert not (world["root"] / ".git").exists()
    assert G.committed_ledger(world["root"]) == (None, None) and G.anchor_errors(world["root"], b"anything") == []


@needs_git
def test_the_anchor_ignores_git_variables_of_the_caller(world, tmp_path_factory, monkeypatch):
    _commit_all(world)
    other = tmp_path_factory.mktemp("other")
    _git(other, "init", "-q")
    _git(other, "commit", "-q", "--allow-empty", "-m", "empty")
    monkeypatch.setenv("GIT_DIR", str(other / ".git"))  # would anchor the empty ledger of another repository
    monkeypatch.setenv("GIT_WORK_TREE", str(other))
    _ledger(world).write_bytes(b"")
    res, sentinel = _look(world)
    _denied(res, sentinel, ANCHOR)


@needs_git
def test_a_checkout_git_cannot_answer_for_denies_the_look(world, monkeypatch):
    _commit_all(world)

    def no_git(root, *args):
        raise FileNotFoundError("git")

    with monkeypatch.context() as mp:
        mp.setattr(G, "_git", no_git)
        res, sentinel = _look(world)
        _denied(res, sentinel, "git could not be run")
    shutil.rmtree(world["root"] / ".git")
    (world["root"] / ".git").write_text("gitdir: /nonexistent\n")  # looks like a checkout, is not a readable one
    res, sentinel = _look(world)
    _denied(res, sentinel, "git cannot read this checkout")


@needs_git
def test_a_ledger_committed_as_a_symlink_is_not_an_anchor(bare, tmp_path_factory):
    outside = tmp_path_factory.mktemp("outside") / "ledger.jsonl"
    outside.write_bytes(b"")
    _ledger(bare).parent.mkdir(parents=True, exist_ok=True)
    _ledger(bare).symlink_to(outside)
    _commit_all(bare, "ledger as a symlink")
    _ledger(bare).unlink()
    assert G.committed_ledger(bare["root"]) == (None, "look ledger git anchor: the ledger at HEAD is not a regular file")
    assert _register(bare).status == G.DENIED


@needs_git
def test_a_head_commit_git_cannot_read_is_not_an_empty_anchor(world):
    """A damaged HEAD must not pass for 'nothing committed yet' and so anchor the empty ledger."""
    _commit_all(world)
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    sha = subprocess.run(["git", "-C", str(world["root"]), "rev-parse", "HEAD"], check=True, capture_output=True, env=env).stdout.decode().strip()
    obj = world["root"] / ".git" / "objects" / sha[:2] / sha[2:]
    obj.chmod(0o644)
    obj.unlink()
    _ledger(world).write_bytes(b"")
    assert G.committed_ledger(world["root"]) == (None, "look ledger git anchor: HEAD does not name a commit git can read")
    res, sentinel = _look(world)
    _denied(res, sentinel, "HEAD does not name a commit")


@needs_git
def test_a_replaced_ledger_blob_does_not_move_the_anchor(world):
    _commit_all(world)
    committed = _ledger(world).read_bytes()
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}

    def git_out(*args, data=None):
        return subprocess.run(["git", "-C", str(world["root"]), *args], check=True, capture_output=True, env=env, input=data).stdout.decode().strip()

    old = git_out("rev-parse", f"HEAD:{G.LEDGER_PATH.as_posix()}")
    new = git_out("hash-object", "-w", "--stdin", data=b"")
    git_out("replace", old, new)
    assert git_out("cat-file", "blob", old) == ""  # plain git now shows the empty replacement
    assert G.committed_ledger(world["root"]) == (committed, None)
    _ledger(world).write_bytes(b"")
    res, sentinel = _look(world)
    _denied(res, sentinel, ANCHOR)


@needs_git
def test_a_root_that_is_not_the_top_of_its_checkout_is_refused(world):
    _commit_all(world)
    inner = world["root"] / "inner"
    (inner / ".git").mkdir(parents=True)  # not a repository: git walks up and answers for the outer checkout
    assert G.committed_ledger(inner) == (None, "look ledger git anchor: the checkout's top level is not the committed root")


@needs_git
def test_git_is_run_without_prompts_lazy_fetches_or_a_terminal(world, monkeypatch):
    _commit_all(world)
    seen = []
    real = subprocess.run

    def spy(cmd, **kw):
        seen.append((cmd, kw))
        return real(cmd, **kw)

    monkeypatch.setattr(G.subprocess, "run", spy)
    monkeypatch.setenv("GIT_DIR", "/nonexistent")
    assert G.committed_ledger(world["root"])[1] is None and seen
    for cmd, kw in seen:
        assert cmd[:2] == ["git", "--no-replace-objects"] and kw["stdin"] is subprocess.DEVNULL and kw["timeout"] == 30
        assert kw["env"]["GIT_NO_LAZY_FETCH"] == "1" and kw["env"]["GIT_TERMINAL_PROMPT"] == "0" and "GIT_DIR" not in kw["env"]


@needs_git
@pytest.mark.parametrize("failing", ["ls-tree", "cat-file"])
def test_a_git_query_that_fails_denies_instead_of_anchoring_nothing(world, monkeypatch, failing):
    _commit_all(world)
    real = G._git

    def flaky(root, *args):
        res = real(root, *args)
        return subprocess.CompletedProcess(res.args, 128, b"", b"") if args[0] == failing else res

    monkeypatch.setattr(G, "_git", flaky)
    assert G.committed_ledger(world["root"])[0] is None and G.committed_ledger(world["root"])[1] is not None
    monkeypatch.setattr(G, "_git", lambda root, *args: (_ for _ in ()).throw(subprocess.TimeoutExpired("git", 30)))
    res, sentinel = _look(world)
    _denied(res, sentinel, "git could not be run")


@needs_git
def test_check_reports_the_anchor(world, monkeypatch, capsys):
    monkeypatch.setattr(G, "COMMITTED_ROOT", world["root"])
    assert G.main(["check"]) == 0 and "no git checkout, so no committed anchor" in capsys.readouterr().out
    _commit_all(world)
    assert G.main(["check"]) == 0 and "continues the ledger committed at HEAD" in capsys.readouterr().out
    _ledger(world).write_bytes(b"")
    assert G.main(["check"]) == 1 and ANCHOR in capsys.readouterr().out


@needs_git
def test_this_checkout_s_ledger_continues_the_one_committed_at_head():
    committed, err = G.committed_ledger(G.COMMITTED_ROOT)
    assert err is None
    if committed is not None:  # a source export without git has no anchor
        path = G.COMMITTED_ROOT / G.LEDGER_PATH
        assert (path.read_bytes() if path.exists() else b"").startswith(committed)


# ---- review note N1 (operator 2026-12-10): a registration names the one place that may open it ----

def _other_place(tmp_path_factory) -> tuple[Path, str]:
    """A second host's place file, made the same way; the current one is restored by the caller."""
    path = tmp_path_factory.mktemp("elsewhere") / ".config" / "grid" / "d1-look-place"
    here = G.PLACE_FILE
    G.PLACE_FILE = path
    try:
        digest, err = G.init_place()
    finally:
        G.PLACE_FILE = here
    assert err is None, err
    return path, digest


def test_the_place_file_is_under_the_users_home_and_outside_the_checkout():
    assert REAL_PLACE_FILE == Path(pwd.getpwuid(os.getuid()).pw_dir) / ".config" / "grid" / "d1-look-place"
    assert G.COMMITTED_ROOT not in REAL_PLACE_FILE.parents
    src = inspect.getsource(G)  # the password database names the home, not the environment
    assert "Path.home(" not in src and "expanduser" not in src and "environ.get(\"HOME" not in src


def test_a_look_at_another_place_makes_zero_reads_and_spends_nothing(world, tmp_path_factory, monkeypatch):
    before = _ledger(world).read_bytes()
    elsewhere, _ = _other_place(tmp_path_factory)
    with monkeypatch.context() as mp:
        mp.setattr(G, "PLACE_FILE", elsewhere)
        res, sentinel = _look(world)
        _denied(res, sentinel, "registered to be opened at another place")
    assert _ledger(world).read_bytes() == before  # a refusal writes nothing, so the right place still opens it
    res, sentinel = _look(world)
    assert res.status == G.READ and len(sentinel.requests) == 1
    opened = _lines(world)[1]
    assert opened["kind"] == G.OPENED and opened["place_sha256"] == _here()


def test_a_registration_names_the_reading_place_not_the_registering_one(bare, tmp_path_factory, monkeypatch):
    elsewhere, digest = _other_place(tmp_path_factory)
    assert _register(bare, place=digest).status == G.REGISTERED
    res, sentinel = _look(bare)
    _denied(res, sentinel, "another place")
    monkeypatch.setattr(G, "PLACE_FILE", elsewhere)
    res, sentinel = _look(bare)
    assert res.status == G.READ and len(sentinel.requests) == 1


def test_the_ledger_holds_the_place_digest_never_the_token(world):
    token = G.PLACE_FILE.read_bytes().strip()
    assert token not in _ledger(world).read_bytes()
    assert _lines(world)[0]["place_sha256"] == hashlib.sha256(token).hexdigest() == _here()


@pytest.mark.parametrize("place", ["", "abc", "A" * 64, "g" * 64, None, 7, ["0" * 64]])
def test_a_registration_with_a_malformed_place_is_denied(bare, place):
    res = G._register_look(bare["m"], HYP, None, TODAY.isoformat(), place, repo_root=bare["root"], today=DAY_BEFORE)
    assert res.status == G.DENIED and "place must be the sha256" in res.errors[0]
    assert not _ledger(bare).exists()


def test_a_missing_place_file_denies_the_look_with_zero_reads(world):
    before = _ledger(world).read_bytes()
    G.PLACE_FILE.unlink()
    res, sentinel = _look(world)
    _denied(res, sentinel, "no place file")
    assert _ledger(world).read_bytes() == before


def _symlinked(path: Path) -> None:
    real = path.with_name("real-place")
    path.rename(real)
    path.symlink_to(real)


def _shared(path: Path) -> None:
    path.chmod(0o664)


def _directory(path: Path) -> None:
    path.unlink()
    path.mkdir()


def _symlinked_dir(path: Path) -> None:
    real = path.parent.with_name("grid-real")
    path.parent.rename(real)
    path.parent.symlink_to(real)


@pytest.mark.parametrize("damage, content", [
    (_symlinked, None), (_shared, None), (_directory, None), (_symlinked_dir, None),
    (None, b""), (None, b"abc\n"), (None, b"A" * 64 + b"\n"), (None, b"0" * 64 + b"\n" + b"0" * 64 + b"\n"),
    (None, b"0" * 64 + b"\r\n"), (None, b"\xff" * 64), (None, b"0" * 65 + b"\n"),
])
def test_a_place_file_that_is_not_one_private_token_denies_the_look(world, damage, content):
    if content is not None:
        G.PLACE_FILE.write_bytes(content)
    if damage is not None:
        damage(G.PLACE_FILE)
    res, sentinel = _look(world)
    _denied(res, sentinel, "look place")
    assert len(_lines(world)) == 1


def test_a_place_token_with_or_without_its_newline_is_the_same_place(world):
    token = G.PLACE_FILE.read_bytes().strip()
    G.PLACE_FILE.write_bytes(token)
    assert G.local_place() == (hashlib.sha256(token).hexdigest(), None)
    assert _look(world)[0].status == G.READ


def test_a_place_is_created_once_private_and_never_replaced():
    before = G.PLACE_FILE.read_bytes()
    assert G.PLACE_FILE.stat().st_mode & 0o777 == 0o600
    assert G.init_place() == (None, "look place: this host already has a place file; it is never replaced")
    assert G.PLACE_FILE.read_bytes() == before


def test_the_place_command_shows_or_creates_the_digest(capsys, tmp_path_factory, monkeypatch):
    assert G.main(["place", "show"]) == 0
    assert capsys.readouterr().out == f"PLACE {_here()}\n"
    assert G.main(["place", "init"]) == 1
    assert "never replaced" in capsys.readouterr().out
    monkeypatch.setattr(G, "PLACE_FILE", tmp_path_factory.mktemp("new") / ".config" / "grid" / "d1-look-place")
    assert G.main(["place", "show"]) == 1
    assert "no place file" in capsys.readouterr().out
    assert G.main(["place", "init"]) == 0
    assert capsys.readouterr().out == f"PLACE {_here()}\n"


def test_a_hand_written_open_at_another_place_is_refused(bare, tmp_path_factory):
    assert _register(bare).status == G.REGISTERED
    first = _ledger(bare).read_bytes()
    reg = _lines(bare)[0]
    for field, value in (("place_sha256", _other_place(tmp_path_factory)[1]), ("basis_sha256", "0" * 64)):
        opened = {"schema": G.LEDGER_SCHEMA, "seq": 2, "prev": G._line_sha(first[:-1]), "kind": G.OPENED,
                  "hypothesis": HYP, "cell": None, "window": reg["window"], "manifest_sha256": reg["manifest_sha256"],
                  "basis_sha256": reg["basis_sha256"], "place_sha256": reg["place_sha256"],
                  "opened_on": reg["look_date"], "gate": G.GATE_VERSION, field: value}
        _ledger(bare).write_bytes(first + A.canonical(opened) + b"\n")
        assert f"OPENED {field} is not the registered one" in G.read_ledger(bare["root"])[1][0]


def test_a_version_1_ledger_line_is_refused(bare):
    assert _register(bare).status == G.REGISTERED
    line = _lines(bare)[0]
    for field in ("basis_sha256", "place_sha256"):
        line.pop(field)
    _ledger(bare).write_bytes(A.canonical({**line, "schema": "d1-look-ledger/1"}) + b"\n")
    assert "not exactly the REGISTERED fields" in G.read_ledger(bare["root"])[1][0]


# ---- review note N3 (operator 2026-12-10): the look opens only on the admission basis it was registered on ----

def test_the_basis_is_the_row_its_inputs_and_its_gaps_without_the_admission_date(world):
    m = world["m"]
    basis = G.admission_basis(m, HYP)
    row = next(h for h in m["hypotheses"] if h["id"] == HYP)
    assert basis["row"] == {k: v for k, v in row.items() if k != "admission"}
    assert [i["id"] for i in basis["inputs"]] == sorted(row["required_inputs"])
    assert [g["id"] for g in basis["gaps"]] == sorted(row["blocking_gaps"])
    want = G.basis_sha256(m, HYP)

    def edited(fn):
        m2 = copy.deepcopy(m)
        fn(m2)
        return G.basis_sha256(m2, HYP)

    def own(m2):
        return next(h for h in m2["hypotheses"] if h["id"] == HYP)
    def other(m2):
        return next(h for h in m2["hypotheses"] if h["id"] != HYP)
    def required(m2):
        return next(i for i in m2["inputs"] if i["id"] in row["required_inputs"])
    def unrelated(m2):
        return next(i for i in m2["inputs"] if i["id"] not in row["required_inputs"])
    assert edited(lambda m2: own(m2)["admission"].update(signed_at="2026-12-01")) == want
    assert edited(lambda m2: other(m2).update(note="edited")) == want
    assert edited(lambda m2: unrelated(m2).update(note="edited")) == want
    assert edited(lambda m2: m2.update(signed_at="2026-12-01")) == want
    assert edited(lambda m2: own(m2).update(note="edited")) != want
    assert edited(lambda m2: own(m2)["coverage"].update(measured_n=121)) != want
    assert edited(lambda m2: required(m2).update(note="edited")) != want
    assert G.basis_sha256({"hypotheses": []}, HYP) is None
    assert G.basis_sha256({"hypotheses": [own(m), own(m)]}, HYP) is None


def test_an_unrelated_manifest_edit_resigned_keeps_the_registered_look(world):
    m = copy.deepcopy(world["m"])
    next(h for h in m["hypotheses"] if h["id"] != HYP)["note"] = "an unrelated edit, re-signed"
    _resign(world, m)
    assert A.admission_errors(m, repo_root=world["root"], today=TODAY) == []
    assert A.manifest_digest(m) != _lines(world)[0]["manifest_sha256"]
    res, sentinel = _look(world, manifest=m)
    assert res.status == G.READ and len(sentinel.requests) == 1
    assert sentinel.requests[0]["basis_sha256"] == _lines(world)[0]["basis_sha256"]


def test_a_changed_admission_row_resigned_does_not_open_the_look(world):
    m = copy.deepcopy(world["m"])
    next(h for h in m["hypotheses"] if h["id"] == HYP)["note"] = "the row it was registered on, edited"
    _resign(world, m)
    assert A.admission_errors(m, repo_root=world["root"], today=TODAY) == []
    before = _ledger(world).read_bytes()
    res, sentinel = _look(world, manifest=m)
    _denied(res, sentinel, "the admission it was registered on has changed")
    assert _ledger(world).read_bytes() == before
    _resign(world, world["m"])  # the registered basis, signed again, still opens it
    res, sentinel = _look(world)
    assert res.status == G.READ


def test_a_rebuilt_admission_with_new_coverage_does_not_open_the_look(world):
    shutil.rmtree(world["root"] / "keys")
    rebuilt = _build(world["root"], HYP, 121)  # new receipts, keys and signatures in the same tree and ledger
    assert A.admission_errors(rebuilt["m"], repo_root=world["root"], today=TODAY) == []
    res, sentinel = _look(world, manifest=rebuilt["m"])
    _denied(res, sentinel, "has changed")


# ---- review note R3 on #1605 (operator 2026-12-10): the public doors refuse a root with no .git ----

@needs_git
def test_the_public_doors_refuse_a_root_with_no_git(world, accepted, monkeypatch):
    _relocate(world, monkeypatch)
    monkeypatch.setattr(A, "_today", lambda: DAY_BEFORE)
    shutil.rmtree(world["root"] / ".git")
    before = _ledger(world).read_bytes()
    sentinel = Sentinel()
    _denied(G.run_look(HYP, None, sentinel), sentinel, "not a git checkout")
    res = G.register_look(HYP, None, TODAY.isoformat(), _here())
    assert res.status == G.DENIED and "not a git checkout" in res.errors[0]
    assert _ledger(world).read_bytes() == before
    _git(world["root"], "init", "-q")
    monkeypatch.setattr(A, "_today", lambda: TODAY)
    assert G.run_look(HYP, None, Sentinel()).status == G.READ


def test_check_says_the_doors_refuse_a_root_with_no_git(world, monkeypatch, capsys):
    monkeypatch.setattr(G, "COMMITTED_ROOT", world["root"])
    assert G.main(["check"]) == 0
    assert "no git checkout, so no committed anchor: the doors refuse here" in capsys.readouterr().out


# ---- review notes A5 and A6 on #1605 ----

@needs_git
def test_a_checkout_git_refuses_says_why(world):
    (world["root"] / ".git").write_text("gitdir: /nonexistent\n")
    res, sentinel = _look(world)
    _denied(res, sentinel, "git cannot read this checkout: fatal:")


def test_subprocess_only_ever_runs_git():
    """subprocess is allowed for the ledger anchor only: imported once under its own name, never aliased or
    imported from, and called at exactly one site anywhere in the module, ``_git``'s ``subprocess.run`` whose
    argv starts with git (notes A6 on #1605 and on #1607: module-level calls and aliases are covered)."""
    _process_call_check(Path(G.__file__).read_text(encoding="utf-8"))


_PROCESS_ATTR = re.compile(r"(system|popen|exec|spawn|posix_spawn|fork|startfile)")
_SUBPROCESS_VALUES = {"CompletedProcess", "DEVNULL", "SubprocessError"}  # names read, never called


def _process_call_check(source: str) -> None:
    """Raise AssertionError unless ``source`` reaches a process in exactly one way: ``_git``'s
    ``subprocess.run(["git", ...])`` (note N-d on #1608 added the by-value, ``from os``, ``getattr`` and
    ``__import__`` routes)."""
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                assert not (a.name == "subprocess" and a.asname), f"subprocess imported as {a.asname}"
                assert not (a.name == "os" and a.asname), f"os imported as {a.asname}"
                assert a.name.split(".")[0] not in _NO_IMPORT, f"{a.name} imported"
        if isinstance(node, ast.ImportFrom):
            assert node.module != "subprocess", "names imported from subprocess"
            assert (node.module or "").split(".")[0] not in _NO_IMPORT | {"os"}, f"names imported from {node.module}"
            assert all(a.name not in ("subprocess", "os") for a in node.names)
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            assert node.func.id not in ("__import__", "eval", "exec", "compile"), f"{node.func.id}() call"
            if node.func.id == "getattr":
                target, name = node.args[0], node.args[1]
                assert not (isinstance(target, ast.Name) and target.id == "subprocess"), "getattr(subprocess, ...)"
                if isinstance(target, ast.Name) and target.id == "os":
                    assert isinstance(name, ast.Constant) and isinstance(name.value, str), "getattr(os, <not a literal>)"
                    assert not _PROCESS_ATTR.match(name.value), f"getattr(os, {name.value!r})"
        if isinstance(node, ast.Name) and node.id in ("__import__", "__builtins__", "builtins"):
            raise AssertionError(f"{node.id} referenced at line {node.lineno}")
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            if node.value.id == "os":  # called or taken as a value
                assert not _PROCESS_ATTR.match(node.attr), f"os.{node.attr}"
            if node.value.id == "subprocess":
                called = isinstance(parents.get(node), ast.Call) and parents[node].func is node
                assert called or node.attr in _SUBPROCESS_VALUES, f"subprocess.{node.attr} taken as a value"

    def enclosing(node):
        while node in parents:
            node = parents[node]
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                return node.name
        return None

    calls = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
            continue
        base = node.func.value
        if isinstance(base, ast.Name) and base.id == "subprocess":
            calls.append((enclosing(node), node.func.attr, node))
    for node in ast.walk(tree):  # subprocess never passed around or rebound as a value
        if isinstance(node, ast.Name) and node.id == "subprocess" and not isinstance(parents.get(node), ast.Attribute):
            raise AssertionError(f"bare subprocess reference at line {node.lineno}")
    assert [(name, attr) for name, attr, _ in calls] == [("_git", "run")]
    argv = calls[0][2].args[0]
    assert isinstance(argv, ast.List) and isinstance(argv.elts[0], ast.Constant) and argv.elts[0].value == "git"
    assert "shell" not in {k.arg for k in calls[0][2].keywords}


_NO_IMPORT = {"importlib", "builtins", "multiprocessing", "pty", "runpy", "ctypes", "shlex", "posix"}


@pytest.mark.parametrize("extra, needle", [
    ("def f():\n    run = subprocess.run\n    return run(['sh'])\n", "taken as a value"),
    ("from os import system\n", "imported from os"),
    ("def f():\n    return getattr(os, 'system')('true')\n", "getattr(os, 'system')"),
    ("def f(name):\n    return getattr(os, name)\n", "not a literal"),
    ("def f():\n    return getattr(subprocess, 'run')(['sh'])\n", "getattr(subprocess"),
    ("def f():\n    return __import__('subprocess').run(['sh'])\n", "__import__"),
    ("def f():\n    go = os.system\n    return go('true')\n", "os.system"),
    ("def f():\n    return os.posix_spawn('/bin/sh', ['sh'], {})\n", "os.posix_spawn"),
    ("import importlib\n", "importlib imported"),
    ("import os as _o\n", "os imported as"),
    ("def f():\n    return eval('1')\n", "eval() call"),
    ("def f():\n    return subprocess.Popen(['git'])\n", None),
])
def test_the_process_call_check_refuses_every_other_route(extra, needle):
    """N-d on #1608: the four routes that survived, and their neighbours, now fail the static check."""
    source = Path(G.__file__).read_text(encoding="utf-8")
    _process_call_check(source)  # the module itself passes the first stage
    if needle is None:  # a second subprocess call site is caught by the call-site list, as before
        tree = ast.parse(source + "\n\n" + extra)
        sites = [n.func.attr for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                 and isinstance(n.func.value, ast.Name) and n.func.value.id == "subprocess"]
        assert sites != ["run"]
        return
    with pytest.raises(AssertionError, match=re.escape(needle)):
        _process_call_check(source + "\n\n" + extra)


# ---- review notes N-c on #1608 and the four notes on #1609 ----

def test_a_fifo_at_the_committed_manifest_path_is_refused_not_waited_on(tmp_path, accepted, monkeypatch):
    """N-c: the door's own manifest read never blocks."""
    (tmp_path / M.MANIFEST_PATH).parent.mkdir(parents=True)
    os.mkfifo(tmp_path / M.MANIFEST_PATH, 0o600)
    (tmp_path / ".git").mkdir()
    monkeypatch.setattr(G, "COMMITTED_ROOT", tmp_path)
    sentinel = Sentinel()
    res = _within(10, lambda: G.run_look(HYP, None, sentinel))
    _denied(res, sentinel, "committed manifest unreadable")


def test_a_directory_at_the_committed_manifest_path_denies_the_look(tmp_path, accepted, monkeypatch):
    (tmp_path / M.MANIFEST_PATH).mkdir(parents=True)
    (tmp_path / ".git").mkdir()
    monkeypatch.setattr(G, "COMMITTED_ROOT", tmp_path)
    sentinel = Sentinel()
    _denied(G.run_look(HYP, None, sentinel), sentinel, "committed manifest unreadable")


def test_the_manifest_reader_returns_a_regular_file_whole(tmp_path):
    big = tmp_path / "big.json"
    big.write_bytes(b"x" * ((1 << 16) * 2 + 7))  # more than one read
    assert G._read_regular(big) == big.read_bytes()


def test_the_manifest_reader_refuses_a_fifo_that_has_data(tmp_path):
    """A FIFO someone already wrote to would read like a file; it is refused for what it is."""
    fifo = tmp_path / "manifest.json"
    os.mkfifo(fifo, 0o600)
    keep = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    try:
        w = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        os.write(w, b"{}")
        os.close(w)
        with pytest.raises(OSError, match="not a regular file"):
            G._read_regular(fifo)
    finally:
        os.close(keep)


@pytest.mark.parametrize("umask", [0o400, 0o277, 0o777, 0o022])
def test_place_init_sets_the_token_mode_whatever_the_umask(tmp_path_factory, monkeypatch, umask):
    """#1609 note: a umask that removes the owner's read bit must not leave an unreadable token."""
    path = _fresh_place(tmp_path_factory, monkeypatch)
    path.parent.mkdir(parents=True, mode=0o700)  # the directory exists; only the file is made under the umask
    old = os.umask(umask)
    try:
        digest, why = G.init_place()
    finally:
        os.umask(old)
    assert why is None and G.local_place() == (digest, None)
    assert path.stat().st_mode & 0o7777 == 0o600


def test_place_init_makes_a_missing_config_directory_private(tmp_path_factory, monkeypatch):
    """#1609 note: .config, when init makes it, is 0700 even under a 002 umask."""
    path = _fresh_place(tmp_path_factory, monkeypatch)
    old = os.umask(0o002)
    try:
        assert G.init_place()[1] is None
    finally:
        os.umask(old)
    assert path.parent.parent.stat().st_mode & 0o777 == 0o700
    assert path.parent.stat().st_mode & 0o777 == 0o700


def test_place_init_leaves_an_existing_config_directory_as_it_is(tmp_path_factory, monkeypatch):
    path = _fresh_place(tmp_path_factory, monkeypatch)
    path.parent.parent.mkdir(parents=True)
    path.parent.parent.chmod(0o755)
    assert G.init_place()[1] is None
    assert path.parent.parent.stat().st_mode & 0o777 == 0o755


def test_a_place_directory_that_is_not_a_directory_is_refused(tmp_path_factory, monkeypatch):
    """#1609 note: a regular file or a FIFO where grid/ should be is named as such, for show and init."""
    for make in (lambda q: q.write_bytes(b""), lambda q: os.mkfifo(q, 0o600)):
        path = _fresh_place(tmp_path_factory, monkeypatch)
        path.parent.parent.mkdir(parents=True)
        make(path.parent)
        assert "is not a directory" in _within(10, G.local_place)[1]
        assert "is not a directory" in _within(10, G.init_place)[1]


def test_the_opened_place_directory_is_checked_again(tmp_path_factory, monkeypatch):
    """The rule is applied to the opened directory itself, not only to its path a moment earlier."""
    path = _fresh_place(tmp_path_factory, monkeypatch)
    assert G.init_place()[1] is None
    real_open = os.open

    def share_then_open(target, flags, mode=0o777, *, dir_fd=None):
        if flags & os.O_DIRECTORY:
            path.parent.chmod(0o777)  # after the path check, before the open
        return real_open(target, flags, mode, dir_fd=dir_fd)

    monkeypatch.setattr(G.os, "open", share_then_open)
    assert "writable by no one else" in G.local_place()[1]
    assert "writable by no one else" in G.init_place()[1]


def test_the_place_file_is_created_in_the_directory_that_was_checked(tmp_path_factory, monkeypatch):
    """#1609 note: the directory is swapped after the last check; the token goes to the checked one."""
    path = _fresh_place(tmp_path_factory, monkeypatch)
    path.parent.mkdir(parents=True, mode=0o700)
    moved, real_open, calls = path.parent.with_name("grid-checked"), os.open, []

    def swap_then_open(target, flags, mode=0o777, *, dir_fd=None):
        if dir_fd is not None and flags & os.O_CREAT:  # the create: by now the directory has been checked
            calls.append((target, dir_fd))
            path.parent.rename(moved)
            path.parent.mkdir(mode=0o777)
            path.parent.chmod(0o777)  # what a stranger's directory would look like
        return real_open(target, flags, mode, dir_fd=dir_fd)

    monkeypatch.setattr(G.os, "open", swap_then_open)
    G.init_place()
    assert calls and calls[0][0] == path.name  # created by name, relative to the opened directory
    assert list(path.parent.iterdir()) == []  # nothing in the swapped-in directory
    assert (moved / path.name).stat().st_mode & 0o777 == 0o600


def test_the_place_file_is_read_from_the_directory_that_was_checked(world, monkeypatch):
    """The read goes through the same opened directory: a shared directory swapped in is not read."""
    path = G.PLACE_FILE
    moved, real_open, seen = path.parent.with_name("grid-checked"), os.open, []

    def swap_then_open(target, flags, mode=0o777, *, dir_fd=None):
        if dir_fd is not None and not seen:
            seen.append(target)
            path.parent.rename(moved)
            path.parent.mkdir()
            path.parent.chmod(0o777)
            (path.parent / path.name).write_text("0" * 64 + "\n")
            (path.parent / path.name).chmod(0o600)
        return real_open(target, flags, mode, dir_fd=dir_fd)

    want = hashlib.sha256((path.read_text().strip()).encode()).hexdigest()
    monkeypatch.setattr(G.os, "open", swap_then_open)
    assert G.local_place() == (want, None) and seen == [path.name]


# ---- review notes on #1607 ----

def _within(seconds, fn):
    """Run ``fn`` on a thread; fail, never hang, if it does not return in time."""
    out: list = []
    t = threading.Thread(target=lambda: out.append(fn()), daemon=True)
    t.start()
    t.join(seconds)
    assert out, f"did not return within {seconds}s (blocked)"
    return out[0]


def test_a_fifo_at_the_place_path_is_refused_not_waited_on(world):
    """N1: opening the place never blocks."""
    G.PLACE_FILE.unlink()
    os.mkfifo(G.PLACE_FILE, 0o600)
    res, sentinel = _within(10, lambda: _look(world))
    _denied(res, sentinel, "not a regular file")
    assert len(_lines(world)) == 1


@pytest.mark.parametrize("mode", [0o640, 0o604, 0o644, 0o400])
def test_the_place_file_must_be_private(world, mode):
    """N4: the token is readable by its owner only; 0400 is fine."""
    G.PLACE_FILE.chmod(mode)
    res, sentinel = _look(world)
    if mode & 0o077:
        _denied(res, sentinel, "private to it")
    else:
        assert res.status == G.READ


@pytest.mark.parametrize("mode", [0o770, 0o707, 0o777])
def test_the_place_directory_must_not_be_shared(world, mode):
    G.PLACE_FILE.parent.chmod(mode)
    res, sentinel = _look(world)
    _denied(res, sentinel, "place directory must be owned by this user")


def test_a_hard_linked_place_file_is_refused(world):
    os.link(G.PLACE_FILE, G.PLACE_FILE.with_name("second-name"))
    res, sentinel = _look(world)
    _denied(res, sentinel, "hard link")


def test_a_place_file_or_directory_owned_by_another_user_is_refused(world, monkeypatch):
    real_uid, real_fstat = os.getuid(), os.fstat

    def other_owner(fd):
        st = list(real_fstat(fd))
        if stat.S_ISREG(st[0]):
            st[4] = real_uid + 1  # st_uid of the file only; its directory stays ours
        return os.stat_result(st)

    with monkeypatch.context() as mp:
        mp.setattr(G.os, "fstat", other_owner)
        assert "the place file must be owned by this user" in G.local_place()[1]
        res, sentinel = _look(world)
        _denied(res, sentinel, "the place file must be owned by this user")
    with monkeypatch.context() as mp:
        mp.setattr(G.os, "getuid", lambda: real_uid + 1)
        assert "the place directory must be owned by this user" in G.local_place()[1]


def test_a_user_with_no_password_entry_has_no_place(world, monkeypatch):
    """N7: no KeyError at import; no place, so no look."""
    def missing(uid):
        raise KeyError(uid)

    monkeypatch.setattr(G.pwd, "getpwuid", missing)
    assert G._default_place_file() is None
    monkeypatch.setattr(G, "PLACE_FILE", None)
    assert "no home directory" in G.local_place()[1] and "no home directory" in G.init_place()[1]
    res, sentinel = _look(world)
    _denied(res, sentinel, "no home directory")


def test_registering_the_raw_token_instead_of_its_digest_is_refused(bare):
    """N5: the raw token is 64 hex too; registered, it would never open."""
    token = G.PLACE_FILE.read_text().strip()
    res = _register(bare, place=token)
    assert res.status == G.DENIED and "raw place token" in res.errors[0]
    assert not _ledger(bare).exists()
    assert _register(bare).status == G.REGISTERED  # the digest itself is fine


def test_reordering_required_inputs_or_gaps_keeps_the_basis(d1world):
    """N2: order means nothing to the verifier, so it does not cost a registered look."""
    assert _register(d1world, D1, "+5").status == G.REGISTERED
    m = copy.deepcopy(d1world["m"])
    row = next(h for h in m["hypotheses"] if h["id"] == D1)
    assert len(row["required_inputs"]) > 1 and len(row["blocking_gaps"]) > 1
    row["required_inputs"].reverse()
    row["blocking_gaps"].reverse()
    assert G.basis_sha256(m, D1) == G.basis_sha256(d1world["m"], D1)
    _resign(d1world, m)
    assert A.admission_errors(m, repo_root=d1world["root"], today=TODAY) == []
    res, sentinel = _look(d1world, manifest=m, hypothesis=D1, cell="+5")
    assert res.status == G.READ and len(sentinel.requests) == 1


def test_a_blocking_gap_entry_is_part_of_the_basis(d1world):
    """M-survivor on #1607: a gap entry the admission rests on changes the basis; another gap does not."""
    m = d1world["m"]
    row = next(h for h in m["hypotheses"] if h["id"] == D1)
    want = G.basis_sha256(m, D1)
    for gid, changes in (("G2", True), ("G15", True), ("G1", False)):
        assert (gid in row["blocking_gaps"]) is changes
        m2 = copy.deepcopy(m)
        next(g for g in m2["gaps"] if g["id"] == gid)["text"] = "edited"
        assert (G.basis_sha256(m2, D1) != want) is changes, gid


# ---- review note N-a on #1608: place init checks its directory before it writes ----

def _fresh_place(tmp_path_factory, monkeypatch) -> Path:
    path = tmp_path_factory.mktemp("newhome") / ".config" / "grid" / "d1-look-place"
    monkeypatch.setattr(G, "PLACE_FILE", path)
    return path


@pytest.mark.parametrize("mode", [0o775, 0o757, 0o777])
def test_place_init_refuses_a_shared_directory_before_writing(tmp_path_factory, monkeypatch, mode):
    path = _fresh_place(tmp_path_factory, monkeypatch)
    path.parent.mkdir(parents=True)
    path.parent.chmod(mode)
    digest, why = G.init_place()
    assert digest is None and "writable by no one else" in why and f"chmod 700 {path.parent}" in why
    assert not path.exists() and list(path.parent.iterdir()) == []  # nothing written
    path.parent.chmod(0o700)  # what the refusal says to run
    digest, why = G.init_place()
    assert why is None and G.local_place() == (digest, None)


def test_place_init_under_a_002_umask_makes_a_place_the_door_accepts(tmp_path_factory, monkeypatch):
    path = _fresh_place(tmp_path_factory, monkeypatch)
    old = os.umask(0o002)
    try:
        digest, why = G.init_place()
    finally:
        os.umask(old)
    assert why is None and G.local_place() == (digest, None)
    assert path.parent.stat().st_mode & 0o777 == 0o700 and path.stat().st_mode & 0o777 == 0o600


def test_place_init_refuses_a_symlinked_directory_before_writing(tmp_path_factory, monkeypatch):
    path = _fresh_place(tmp_path_factory, monkeypatch)
    real = tmp_path_factory.mktemp("elsewhere")
    real.chmod(0o700)
    path.parent.parent.mkdir(parents=True)
    path.parent.symlink_to(real)
    digest, why = G.init_place()
    assert digest is None and "symlink" in why
    assert list(real.iterdir()) == []


def test_place_init_reports_the_directory_not_the_existing_file(tmp_path_factory, monkeypatch):
    """A token already written into a shared directory (as before this fix) is reported by its directory."""
    path = _fresh_place(tmp_path_factory, monkeypatch)
    assert G.init_place()[1] is None
    before = path.read_bytes()
    path.parent.chmod(0o775)
    assert "chmod 700" in G.init_place()[1] and "chmod 700" in G.local_place()[1]
    path.parent.chmod(0o700)
    assert "never replaced" in G.init_place()[1] and G.local_place()[1] is None
    assert path.read_bytes() == before


def test_place_init_creates_nothing_when_the_directory_check_fails_after_mkdir(tmp_path_factory, monkeypatch):
    """The second check guards a directory that changed between the first check and the write."""
    path = _fresh_place(tmp_path_factory, monkeypatch)
    real_mkdir = Path.mkdir

    def mkdir_shared(self, *args, **kwargs):
        real_mkdir(self, *args, **kwargs)
        if self == path.parent:
            self.chmod(0o777)

    monkeypatch.setattr(Path, "mkdir", mkdir_shared)
    digest, why = G.init_place()
    assert digest is None and "writable by no one else" in why and not path.exists()


def test_place_init_creates_no_directory_through_a_symlinked_config(tmp_path_factory, monkeypatch):
    """The check before mkdir: with ~/.config a symlink, init refuses before making grid/ at its target."""
    path = _fresh_place(tmp_path_factory, monkeypatch)
    elsewhere = tmp_path_factory.mktemp("elsewhere")
    path.parent.parent.parent.mkdir(parents=True, exist_ok=True)
    path.parent.parent.symlink_to(elsewhere)
    digest, why = G.init_place()
    assert digest is None and "symlink" in why
    assert list(elsewhere.iterdir()) == []
