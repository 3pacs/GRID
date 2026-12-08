"""Tests for the admission-before-read gate (contract §8, G14). Synthetic only.

Every reader here is a recording sentinel: the claim under test is that a look which is not
admitted makes zero reads, and that an admitted look makes exactly one, after the check.
"""

from __future__ import annotations

import ast
import copy
from datetime import date
import inspect
import json
import os
from pathlib import Path
import re
import shutil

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


@pytest.fixture()
def world(tmp_path):
    return _build(tmp_path, HYP, 120)


@pytest.fixture()
def accepted(monkeypatch):
    """The verifier flag on for this test only; the committed flag is never changed."""
    monkeypatch.setattr(A, "VERIFIER_ACCEPTED", True)


_UNSET = object()


def _look(world, manifest=_UNSET, hypothesis=HYP, reader=None):
    reader = reader if reader is not None else Sentinel()
    res = G._run_look(world["m"] if manifest is _UNSET else manifest, hypothesis, reader,
                      repo_root=world["root"], today=TODAY)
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
        res = G.run_look(hid, sentinel)
        _denied(res, sentinel)


def test_the_door_still_denies_every_supported_hypothesis_with_the_verifier_flag_on(accepted):
    """Activation alone admits nothing: the committed manifest has no ADMITTED row and no keys."""
    for hid in A.FROZEN_SPEC["hypotheses"]:
        sentinel = Sentinel()
        res = G.run_look(hid, sentinel)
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
    assert [e for e, _ in res.events] == ["admission_verified", "read_started"]
    assert len(sentinel.requests) == 1
    req = sentinel.requests[0]
    assert req["hypothesis"] == HYP
    assert req["window"] == A.frozen_hypothesis(HYP)["window"]  # the frozen window, not a caller's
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
    res = G._run_look({}, HYP, sentinel, repo_root=M.REPO, today=None)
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
    res = G._run_look(world["m"], HYP, reader, repo_root=world["root"], today=TODAY)
    assert res.status == G.DENIED and any("not callable" in e for e in res.errors)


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
    assert [e for e, _ in res.events] == ["admission_verified", "read_started"]


# ---- no way around the gate ----

def test_the_gate_has_no_override_argument():
    """The door takes a hypothesis and a reader: no override, no root, no manifest, no clock (B1)."""
    params = inspect.signature(G.run_look).parameters
    assert list(params) == ["hypothesis", "reader"]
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
    stdlib = {"__future__", "dataclasses", "datetime", "json", "pathlib", "typing"}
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
        G.run_look(HYP, sentinel, **{kw: value})
    assert sentinel.requests == []


def test_a_caller_manifest_cannot_be_passed_positionally(world, accepted):
    sentinel = Sentinel()
    with pytest.raises(TypeError):
        G.run_look(world["m"], HYP, sentinel)
    assert sentinel.requests == []


def test_a_self_signed_temp_world_is_denied_through_the_door(world, accepted, monkeypatch):
    """The suite's own throwaway-key world reads through the private seam, but not through the door,
    even when the process runs inside that world."""
    control = Sentinel()
    assert G._run_look(world["m"], HYP, control, repo_root=world["root"], today=TODAY).status == G.READ
    assert len(control.requests) == 1
    mpath = world["root"] / M.MANIFEST_PATH
    mpath.parent.mkdir(parents=True, exist_ok=True)
    mpath.write_text(json.dumps(world["m"]), encoding="utf-8")
    monkeypatch.chdir(world["root"])
    sentinel = Sentinel()
    res = G.run_look(HYP, sentinel)
    _denied(res, sentinel)


@pytest.mark.parametrize("hid", ["D1-F1", HYP])
def test_a_stubbed_verifier_cannot_admit_a_manifest_the_door_never_reads(world, accepted, monkeypatch, hid):
    """Review probe 5: with ``admission_errors`` stubbed to 'admitted', three caller-manifest looks
    gave READ, READ, READ. The door reads only the committed manifest, which admits nothing."""
    monkeypatch.setattr(A, "admission_errors", lambda *a, **k: [])
    for _ in range(3):
        sentinel = Sentinel()
        res = G.run_look(hid, sentinel)
        _denied(res, sentinel, "not an ADMITTED row")


def test_the_door_verifies_the_committed_manifest_at_the_committed_root_on_the_real_clock(monkeypatch):
    seen: list[tuple] = []
    real = A.admission_errors

    def spy(manifest, repo_root=M.REPO, today=None, accepted=None):
        seen.append((copy.deepcopy(manifest), repo_root, today, accepted))
        return real(manifest, repo_root=repo_root, today=today, accepted=accepted)

    monkeypatch.setattr(A, "admission_errors", spy)
    sentinel = Sentinel()
    _denied(G.run_look("D1-F1", sentinel), sentinel)
    committed = json.loads((M.REPO / M.MANIFEST_PATH).read_text(encoding="utf-8"))
    assert seen == [(committed, G.COMMITTED_ROOT, None, None)]  # None: the verifier's own UTC date


def _relocate(world, monkeypatch):
    """Point the door's committed root at a synthetic tree holding the world's manifest. This stands in
    for a commit that admits ``HYP``; it is the only way a test can show the door's positive path."""
    path = world["root"] / M.MANIFEST_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(world["m"]), encoding="utf-8")
    monkeypatch.setattr(G, "COMMITTED_ROOT", world["root"])
    return path


def test_an_admission_committed_at_the_root_reads_once_with_that_manifest_digest(world, accepted, monkeypatch):
    _relocate(world, monkeypatch)
    sentinel = Sentinel(result={"rows": 1})
    res = G.run_look(HYP, sentinel)
    assert res.status == G.READ and len(sentinel.requests) == 1
    assert sentinel.requests[0]["manifest_sha256"] == A.manifest_digest(world["m"])
    assert sentinel.requests[0]["gate"] == G.GATE_VERSION == "d1-look-gate-v2"


def test_a_committed_manifest_edited_after_signing_is_denied_through_the_door(world, accepted, monkeypatch):
    path = _relocate(world, monkeypatch)
    m = copy.deepcopy(world["m"])
    m["signed_at"] = "2026-11-13"  # any edit changes the digest the signatures cover
    path.write_text(json.dumps(m), encoding="utf-8")
    sentinel = Sentinel()
    _denied(G.run_look(HYP, sentinel), sentinel)


def test_the_door_uses_the_real_clock_not_a_callers(world, accepted, monkeypatch):
    """A non-today clock: the world was admitted 2026-11-15. On a real date before that the door denies."""
    _relocate(world, monkeypatch)
    monkeypatch.setattr(A, "_today", lambda: date(2026, 11, 14))
    sentinel = Sentinel()
    _denied(G.run_look(HYP, sentinel), sentinel, "admission.signed_at is in the future")


@pytest.mark.parametrize("content", [None, b"{not json", b"\xff\xfe\x00"])
def test_an_unreadable_committed_manifest_denies_the_look(tmp_path, accepted, monkeypatch, content):
    if content is not None:
        (tmp_path / M.MANIFEST_PATH).parent.mkdir(parents=True)
        (tmp_path / M.MANIFEST_PATH).write_bytes(content)
    monkeypatch.setattr(G, "COMMITTED_ROOT", tmp_path)
    sentinel = Sentinel()
    _denied(G.run_look(HYP, sentinel), sentinel, "committed manifest unreadable")


def test_no_module_outside_tests_calls_the_private_seam():
    """``_run_look`` takes a manifest, root and clock; only the door in its own module may call it."""
    seam = re.compile(r"\b_run_look\b")
    users = [p.relative_to(G.COMMITTED_ROOT).as_posix() for p in _repo_modules()
             if seam.search(p.read_text(encoding="utf-8", errors="replace"))]
    assert users == ["analysis/d1_look_gate.py"]
