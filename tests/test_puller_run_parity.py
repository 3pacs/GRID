"""PR 1 of "run one puller once" moves code; it must not change any runner.

For every PULLER_REGISTRY entry (SmartScheduler) and every Hermes repair
registry entry (``scripts.hermes_operator._SOURCE_REGISTRY``), this compares
the rules each runner used at origin/main 7927871d (frozen copies below,
``_legacy_*``) with ``ingestion.puller_run``:

- construction: constructor arguments with the key set, and MissingApiKey
  with it unset (each runner's own key source);
- call-time kwargs: callable resolution and the cooperative stop wiring;
- freshness: which outcomes are Fresh, and which catalog row is written.

The classifier itself moved byte-for-byte apart from three renames; the
existing classifier tests run through the smart_scheduler aliases unchanged.
"""
from __future__ import annotations

import time
from typing import Any

import pytest

from ingestion import puller_run as pr
from ingestion.smart_scheduler import PULLER_REGISTRY, catalog_name_for
from scripts.hermes_operator import _SOURCE_REGISTRY

ENGINE = object()
KEY_VALUE = "parity-key-not-real"
SMART = PULLER_REGISTRY
REPAIR = sorted((k, v) for k, v in _SOURCE_REGISTRY.items() if "cls" in v)


class _Recorder:
    SOURCE_NAME = "Recorder"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args, self.kwargs = args, kwargs


class _LegacyMissing(Exception):
    pass


# ── Frozen origin/main 7927871d rules ───────────────────────────────────


def _legacy_smart_build(entry, cls, engine, environ):
    """SmartScheduler._build_puller_instance at 7927871d."""
    api_key_name = entry.get("api_key")
    if not api_key_name:
        return cls(db_engine=engine)
    key_val = environ.get(api_key_name, "")
    if not key_val:
        raise _LegacyMissing(api_key_name)
    mode = entry.get("api_key_mode", "first")
    if mode == "first":
        return cls(key_val, engine)
    if mode == "keyword":
        return cls(db_engine=engine, api_key=key_val)
    if mode == "env":
        return cls(db_engine=engine)
    raise ValueError(mode)


def _legacy_retry_build(entry, cls, engine, lookup):
    """hermes_fixers._construct_retry_puller at 7927871d."""
    key_name = entry.get("api_key")
    if not key_name:
        return cls(db_engine=engine)
    mode = entry.get("api_key_mode", "keyword")
    if mode not in {"env", "first", "keyword"}:
        raise ValueError(mode)
    key_value = lookup(key_name)
    if not key_value:
        raise _LegacyMissing(key_name)
    if mode == "first":
        return cls(key_value, engine)
    if mode == "keyword":
        return cls(db_engine=engine, api_key=key_value)
    return cls(db_engine=engine)


def _legacy_resolve(kwargs):
    kwargs = dict(kwargs or {})
    for key, val in list(kwargs.items()):
        if key != "should_continue" and callable(val):
            kwargs[key] = val()
    return kwargs


def _legacy_smart_kwargs(method, registry_kwargs, deadline):
    kwargs = _legacy_resolve(registry_kwargs)
    params = pr.accepted_params(method)
    if "should_continue" not in kwargs and "should_continue" in params:
        kwargs["should_continue"] = lambda _d=deadline: time.monotonic() < _d
    if "deadline_at" not in kwargs and "deadline_at" in params:
        kwargs["deadline_at"] = deadline
    return kwargs


def _legacy_repair_kwargs(method, registry_kwargs, stop):
    kwargs = _legacy_resolve(registry_kwargs)
    if "should_continue" in pr.accepted_params(method):
        kwargs["should_continue"] = stop
    return kwargs


def _legacy_owns(name, puller=None):
    return str(name or "").lower() in {"options", "yfinance_options"} or (
        str(getattr(puller, "SOURCE_NAME", "")).upper() == "YFINANCE_OPTIONS"
    )


# ── Construction ────────────────────────────────────────────────────────


def _shape(obj):
    return (obj.args, obj.kwargs)


def test_every_keyed_entry_declares_its_mode() -> None:
    """The defaults ("first" here, "keyword" in repair) are gone, not relied on."""
    assert [e["name"] for e in SMART if e.get("api_key") and "api_key_mode" not in e] == []
    assert [k for k, v in REPAIR if v.get("api_key") and "api_key_mode" not in v] == []


@pytest.mark.parametrize("entry", SMART, ids=[e["name"] for e in SMART])
def test_smart_construction_parity(entry) -> None:
    environ = {entry["api_key"]: KEY_VALUE} if entry.get("api_key") else {}
    legacy = _legacy_smart_build(entry, _Recorder, ENGINE, environ)
    new = pr.build_puller(entry, _Recorder, ENGINE, lookup_key=pr.environ_key_lookup(environ))
    assert _shape(new) == _shape(legacy)
    if entry.get("api_key"):
        with pytest.raises(_LegacyMissing):
            _legacy_smart_build(entry, _Recorder, ENGINE, {})
        with pytest.raises(pr.MissingApiKey):
            pr.build_puller(entry, _Recorder, ENGINE, lookup_key=pr.environ_key_lookup({}))


@pytest.mark.parametrize("name,entry", REPAIR, ids=[k for k, _ in REPAIR])
def test_repair_construction_parity(name, entry) -> None:
    lookup = (lambda k: KEY_VALUE) if entry.get("api_key") else (lambda k: "")
    legacy = _legacy_retry_build(entry, _Recorder, ENGINE, lookup)
    new = pr.build_puller(entry, _Recorder, ENGINE, lookup_key=lookup)
    assert _shape(new) == _shape(legacy)
    if entry.get("api_key"):
        with pytest.raises(_LegacyMissing):
            _legacy_retry_build(entry, _Recorder, ENGINE, lambda k: "")
        with pytest.raises(pr.MissingApiKey):
            pr.build_puller(entry, _Recorder, ENGINE, lookup_key=lambda k: "")


# ── Call-time kwargs ────────────────────────────────────────────────────


def _cooperative(should_continue=None, deadline_at=None, **kw):
    return None


def _plain(**kw):
    return None


def _counted(kwargs):
    """Swap callables for counters so both rules see identical, countable values."""
    calls: list[str] = []
    out = {}
    for key, val in (kwargs or {}).items():
        if callable(val) and key != "should_continue":
            out[key] = (lambda k=key: calls.append(k) or f"resolved:{k}")
        else:
            out[key] = val
    return out, calls


def test_no_registry_entry_supplies_its_own_stop() -> None:
    """Repair used to override a registry should_continue; none exists to override."""
    for entry in SMART:
        assert not {"should_continue", "deadline_at"} & set(entry.get("kwargs") or {}), entry["name"]
    for name, entry in REPAIR:
        assert not {"should_continue", "deadline_at"} & set(entry.get("pull_kwargs") or {}), name


@pytest.mark.parametrize("method", [_cooperative, _plain], ids=["cooperative", "plain"])
@pytest.mark.parametrize("entry", SMART, ids=[e["name"] for e in SMART])
def test_smart_call_kwargs_parity(entry, method) -> None:
    deadline = time.monotonic() + 60
    registry_kwargs, calls = _counted(entry.get("kwargs"))
    legacy = _legacy_smart_kwargs(method, registry_kwargs, deadline)
    legacy_calls = list(calls)
    new = pr.prepare_call(method, registry_kwargs,
                          should_continue=pr.deadline_check(deadline), deadline_at=deadline)
    assert calls == legacy_calls * 2  # each callable resolved once per run
    assert set(new) == set(legacy)
    for key in legacy:
        if key == "should_continue":
            assert new[key]() == legacy[key]() is True
        else:
            assert new[key] == legacy[key]


@pytest.mark.parametrize("method", [_cooperative, _plain], ids=["cooperative", "plain"])
@pytest.mark.parametrize("name,entry", REPAIR, ids=[k for k, _ in REPAIR])
def test_repair_call_kwargs_parity(name, entry, method) -> None:
    registry_kwargs, calls = _counted(entry.get("pull_kwargs"))

    def stop() -> bool:
        return True

    legacy = _legacy_repair_kwargs(method, registry_kwargs, stop)
    new = pr.prepare_call(method, registry_kwargs, should_continue=stop)
    assert new == legacy
    assert len(calls) == 2 * len([v for k, v in registry_kwargs.items() if callable(v)])


# ── Freshness ───────────────────────────────────────────────────────────

_RAW_BY_OUTCOME = {
    "SUCCESS": {"rows_inserted": 3},
    "NO_NEW_DATA": {"rows_inserted": 0},
    "PARTIAL": {"status": "PARTIAL", "rows_inserted": 3},
    "FAILED": {"status": "FAILED", "error": "x"},
    "SKIPPED": {"status": "SKIPPED", "reason": "x"},
}


@pytest.mark.parametrize("outcome", sorted(_RAW_BY_OUTCOME))
@pytest.mark.parametrize("entry", SMART, ids=[e["name"] for e in SMART])
def test_smart_fresh_parity(entry, outcome) -> None:
    run = pr.conclude(_RAW_BY_OUTCOME[outcome], owner_name=entry["name"],
                      normalize_spy_refusal=pr.expects_spy_refusal(entry))
    assert run.outcome == outcome
    assert run.fresh == (outcome == "SUCCESS" and not _legacy_owns(entry["name"]))


@pytest.mark.parametrize("outcome", sorted(_RAW_BY_OUTCOME))
@pytest.mark.parametrize("name,entry", REPAIR, ids=[k for k, _ in REPAIR])
def test_repair_fresh_parity(name, entry, outcome) -> None:
    writer = _Recorder()
    run = pr.conclude(_RAW_BY_OUTCOME[outcome], owner_name=name, writer=writer,
                      expected_identity=pr.writer_identity(writer))
    assert run.outcome == outcome
    assert run.fresh == (outcome == "SUCCESS" and not _legacy_owns(name, writer))


def test_catalog_names_are_ascii_so_sql_lower_matches_python_lower() -> None:
    """SmartScheduler compared LOWER(name) with a Python-lowered name; the
    shared adapter compares LOWER(name) = LOWER(:name). Same row for ASCII."""
    names = [catalog_name_for(e["name"]) for e in SMART] + [k for k, _ in REPAIR]
    assert [n for n in names if not n.isascii()] == []
