"""PR 2 of "run one puller once": the three behaviour changes, per runner.

1. Every runner reads API keys settings-then-environment
   (``puller_run.settings_then_env_key``); the SmartScheduler used to read
   only ``os.environ``.
2. Hermes repair normalizes the expected SPY provisional-close refusal and
   passes ``deadline_at`` to a pull method that accepts it.
3. The SmartScheduler fails a run whose writer declares another catalog row
   after the call than before (repair already did).

Fake pullers and fake modules only; nothing reaches a provider or database.
"""
from __future__ import annotations

import importlib
import types
from typing import Any
from unittest.mock import MagicMock

import pytest

import ingestion.smart_scheduler as ss
import scripts.hermes_fixers as hf
from ingestion import puller_run as pr


class _Lock:
    def acquire(self, **_kwargs):
        return True

    def release(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False


class _InlineThread:
    def __init__(self, target, **_):
        self.target = target

    def start(self):
        self.target()

    def join(self, **_):
        pass

    def is_alive(self):
        return False


def _smart(monkeypatch, cls) -> tuple[ss.SmartScheduler, list[str]]:
    monkeypatch.setattr(importlib, "import_module", lambda _: types.SimpleNamespace(Puller=cls))
    monkeypatch.setattr(ss, "threading", types.SimpleNamespace(Thread=_InlineThread))
    sched = ss.SmartScheduler.__new__(ss.SmartScheduler)
    sched.engine = object()
    sched._thread_semaphore = _Lock()
    sched._threads_lock = _Lock()
    sched._active_threads = set()
    sched._orphan_thread_count = 0
    sched.MAX_CONCURRENT_THREADS = 1
    fresh: list[str] = []
    sched._update_last_pull = fresh.append
    return sched, fresh


def _entry(**extra: Any) -> dict[str, Any]:
    return {"name": "synthetic", "mod": "fake", "cls": "Puller", "method": "pull_all",
            "timeout_s": 60, "kwargs": {}, **extra}


# ── 1. Settings-then-environment keys in the SmartScheduler ─────────────


class _KeyedPuller:
    SOURCE_NAME = "synthetic"
    seen: list[str] = []

    def __init__(self, api_key, db_engine):
        _KeyedPuller.seen.append(api_key)

    def pull_all(self):
        return {"rows_inserted": 1}


def test_smart_scheduler_reads_a_key_that_only_settings_holds(monkeypatch) -> None:
    import config

    # A declared Settings field (pydantic refuses undeclared ones), with the
    # process environment cleared: the old environ-only lookup skipped this.
    monkeypatch.delenv("UK_COMPANIES_HOUSE_KEY", raising=False)
    monkeypatch.setattr(config.settings, "UK_COMPANIES_HOUSE_KEY", "from-settings")
    _KeyedPuller.seen = []
    sched, fresh = _smart(monkeypatch, _KeyedPuller)
    out = sched._run_puller(_entry(api_key="UK_COMPANIES_HOUSE_KEY", api_key_mode="first"))
    assert out["status"] == "SUCCESS"
    assert _KeyedPuller.seen == ["from-settings"]
    assert fresh == ["synthetic"]


def test_smart_scheduler_still_skips_a_key_neither_source_holds(monkeypatch) -> None:
    monkeypatch.delenv("SYNTH_ABSENT_KEY_PR2", raising=False)
    _KeyedPuller.seen = []
    sched, fresh = _smart(monkeypatch, _KeyedPuller)
    out = sched._run_puller(_entry(api_key="SYNTH_ABSENT_KEY_PR2", api_key_mode="first"))
    assert out["status"] == "SKIPPED"
    assert out["reason"] == pr.MISSING_API_KEY_PREFIX + "SYNTH_ABSENT_KEY_PR2"
    assert _KeyedPuller.seen == [] and fresh == []


def test_smart_scheduler_falls_back_to_the_environment(monkeypatch) -> None:
    monkeypatch.setenv("SYNTH_ENV_ONLY_KEY_PR2", "from-env")
    _KeyedPuller.seen = []
    sched, _ = _smart(monkeypatch, _KeyedPuller)
    out = sched._run_puller(_entry(api_key="SYNTH_ENV_ONLY_KEY_PR2", api_key_mode="first"))
    assert out["status"] == "SUCCESS" and _KeyedPuller.seen == ["from-env"]


# ── 3. Writer identity in the SmartScheduler ────────────────────────────


def test_smart_scheduler_fails_a_writer_that_changes_its_catalog(monkeypatch) -> None:
    class Rebinding:
        SOURCE_NAME = "Target"

        def __init__(self, db_engine):
            pass

        def pull_all(self):
            self.SOURCE_NAME = "Other"
            return {"rows_inserted": 5}

    sched, fresh = _smart(monkeypatch, Rebinding)
    out = sched._run_puller(_entry())
    assert out["status"] == "FAILED"
    assert out["error"] == pr.IDENTITY_CHANGED_NOTE
    assert out["rows_inserted"] is None
    assert fresh == []


def test_smart_scheduler_keeps_a_steady_writer_fresh(monkeypatch) -> None:
    class Steady:
        SOURCE_NAME = "Target"

        def __init__(self, db_engine):
            pass

        def pull_all(self):
            return {"rows_inserted": 5}

    sched, fresh = _smart(monkeypatch, Steady)
    assert sched._run_puller(_entry())["status"] == "SUCCESS"
    assert fresh == ["synthetic"]


# ── 2. Hermes repair: SPY normalization and deadline_at ─────────────────

_SPY_REFUSAL = {
    "ticker": "SPY", "status": "PARTIAL", "daily_policy_refusals": 1, "rows_inserted": 0,
    "errors": ["Daily captures refused: incomplete or unknown session policy"],
    "outcome": "no_data",
}


def _yfinance_like(result):
    cls = type("YFinancePuller", (), {
        "SOURCE_NAME": "yfinance",
        "__init__": lambda self, db_engine=None: None,
        "pull_all": lambda self: result,
    })
    cls.__module__ = "ingestion.yfinance_pull"
    return cls


def _resolve_to(monkeypatch, puller, method="pull_all", kwargs=None):
    monkeypatch.setattr(hf, "_resolve_puller", lambda name, engine: (puller, method, dict(kwargs or {})))


def test_repair_treats_the_expected_spy_refusal_as_a_clean_check(monkeypatch) -> None:
    raw = [{"ticker": "QQQ", "status": "SUCCESS", "rows_inserted": 3}, dict(_SPY_REFUSAL)]
    _resolve_to(monkeypatch, _yfinance_like(raw)())
    engine = MagicMock()
    result = hf._retry_source("yfinance", engine)
    assert result["outcome"] == "SUCCESS"
    assert hf.retry_not_fresh_reason(result) is None
    engine.begin.assert_called_once()  # freshness advanced


def test_repair_keeps_other_writers_partial_on_the_same_shape(monkeypatch) -> None:
    raw = [{"ticker": "QQQ", "status": "SUCCESS", "rows_inserted": 3}, dict(_SPY_REFUSAL)]
    other = type("OtherPuller", (), {"SOURCE_NAME": "yfinance",
                                     "pull_all": lambda self: raw})()
    _resolve_to(monkeypatch, other)
    engine = MagicMock()
    result = hf._retry_source("yfinance", engine)
    assert result["outcome"] == "PARTIAL"
    engine.begin.assert_not_called()


@pytest.mark.parametrize("accepts", [True, False])
def test_repair_passes_deadline_at_only_to_methods_that_accept_it(monkeypatch, accepts) -> None:
    seen: dict[str, Any] = {}

    class Cooperative:
        SOURCE_NAME = "fred"

        def pull_all(self, should_continue=None, deadline_at=None):
            seen.update(deadline_at=deadline_at, stop=should_continue)
            return {"rows_inserted": 1}

    class Plain:
        SOURCE_NAME = "fred"

        def pull_all(self, **kw):
            seen.update(kw)
            return {"rows_inserted": 1}

    _resolve_to(monkeypatch, Cooperative() if accepts else Plain())
    hf._retry_source("fred", MagicMock(), should_continue=lambda: True, deadline_at=1234.5)
    if accepts:
        assert seen["deadline_at"] == 1234.5 and callable(seen["stop"])
    else:
        assert "deadline_at" not in seen


def test_repull_command_forwards_its_deadline(monkeypatch) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(hf, "_held_source_names", lambda: {})
    monkeypatch.setattr(hf, "_retry_source",
                        lambda *a, **kw: calls.append(kw) or {"status": "ok", "outcome": "SUCCESS"})
    state = MagicMock()
    state.cooldowns.can_retry.return_value = True
    hf._execute_hermes_repair_command("REPULL:fred", MagicMock(), {}, state,
                                      should_continue=lambda: True, deadline_at=99.0)
    assert calls and calls[0]["deadline_at"] == 99.0


def test_smart_scheduler_loads_settings_at_construction_not_mid_run(monkeypatch) -> None:
    """config is imported once when the scheduler starts; a Pull run (and its
    worker thread) never performs config's first import."""
    calls: list[str] = []
    monkeypatch.setattr(pr, "preload_settings", lambda: calls.append("preload"))
    monkeypatch.setattr(ss.SmartScheduler, "_load_state_from_db", lambda self: calls.append("state"))
    monkeypatch.setattr(ss.SmartScheduler, "_warn_registry_divergence", lambda self: None)
    ss.SmartScheduler(object())
    assert calls == ["preload", "state"]


# ── 1b. "env"-mode keys: validate exactly what the writer reads ─────────
#
# An "env"-mode writer reads os.environ itself, so the runners resolve its
# key from the process environment only and refuse, before construction
# and dispatch, when settings holds a value the writer would never see
# (Codex review of PR 2, 2026-12-03). Fake key values only.

_ENV_KEY = "WORLDNEWS_API_KEY"  # a declared Settings field, "env" mode in the registry


class _EnvWriter:
    """Reads its key from os.environ at call time, as the real env writers do."""

    SOURCE_NAME = "fred"
    built: list[str] = []
    consumed: list[str] = []

    def __init__(self, db_engine):
        _EnvWriter.built.append("built")

    def pull_all(self):
        import os

        _EnvWriter.consumed.append(os.environ.get(_ENV_KEY, ""))
        return {"rows_inserted": 1}


def _key_sources(monkeypatch, *, settings_value: str, env_value: str | None) -> None:
    import config

    monkeypatch.setattr(config.settings, _ENV_KEY, settings_value)
    if env_value is None:
        monkeypatch.delenv(_ENV_KEY, raising=False)
    else:
        monkeypatch.setenv(_ENV_KEY, env_value)
    _EnvWriter.built, _EnvWriter.consumed = [], []


def _repair_builds(monkeypatch, cls) -> None:
    """Repair resolves the source to ``cls`` through its real constructor path."""
    monkeypatch.setattr(hf, "_resolve_puller", lambda name, engine: (
        hf._construct_retry_puller({"api_key": _ENV_KEY, "api_key_mode": "env"}, cls, engine),
        "pull_all", {}))


_REFUSALS = [
    # settings only: the writer would read an empty environment
    ("fake-settings-only-0001", None, pr.KEY_MISSING_IN_ENVIRONMENT),
    # both set, different: the writer would read the environment's value
    ("fake-settings-value-0002", "fake-env-value-0003", pr.KEY_SOURCE_CONFLICT),
]


@pytest.mark.parametrize("settings_value,env_value,reason", _REFUSALS)
def test_build_puller_refuses_env_mode_key_drift(monkeypatch, settings_value, env_value, reason) -> None:
    _key_sources(monkeypatch, settings_value=settings_value, env_value=env_value)
    with pytest.raises(pr.ApiKeySourceRefused) as info:
        pr.build_puller(_entry(api_key=_ENV_KEY, api_key_mode="env"), _EnvWriter, object())
    assert info.value.reason == reason and info.value.key_name == _ENV_KEY
    assert isinstance(info.value, pr.MissingApiKey)  # every runner's config-skip path
    assert str(info.value).startswith(pr.MISSING_API_KEY_PREFIX + _ENV_KEY + f" ({reason}:")
    assert settings_value not in str(info.value)
    assert env_value is None or env_value not in str(info.value)
    assert _EnvWriter.built == []


@pytest.mark.parametrize("settings_value,env_value,reason", _REFUSALS)
def test_smart_scheduler_refuses_env_mode_key_drift_before_dispatch(
        monkeypatch, settings_value, env_value, reason) -> None:
    _key_sources(monkeypatch, settings_value=settings_value, env_value=env_value)
    sched, fresh = _smart(monkeypatch, _EnvWriter)
    out = sched._run_puller(_entry(api_key=_ENV_KEY, api_key_mode="env"))
    assert out["status"] == "SKIPPED"
    assert out["reason"].startswith(pr.MISSING_API_KEY_PREFIX + _ENV_KEY + f" ({reason}:")
    assert _EnvWriter.built == [] and _EnvWriter.consumed == [] and fresh == []


@pytest.mark.parametrize("settings_value,env_value,reason", _REFUSALS)
def test_repair_refuses_env_mode_key_drift_before_dispatch(
        monkeypatch, settings_value, env_value, reason) -> None:
    _key_sources(monkeypatch, settings_value=settings_value, env_value=env_value)
    _repair_builds(monkeypatch, _EnvWriter)
    engine = MagicMock()
    result = hf._retry_source("fred", engine)
    assert result["outcome"] == "SKIPPED"
    assert result["reason"] == "missing_api_key"  # the existing configuration-skip category
    assert result["key_refusal"] == reason and result["missing_api_key"] == _ENV_KEY
    assert _EnvWriter.built == [] and _EnvWriter.consumed == []
    engine.begin.assert_not_called()


@pytest.mark.parametrize("settings_value", ["fake-matching-key-0004", ""])
def test_env_mode_runs_with_the_validated_environment_value(monkeypatch, settings_value) -> None:
    # Matching values, or the environment alone: the writer runs and reads
    # exactly the value that was validated.
    _key_sources(monkeypatch, settings_value=settings_value, env_value="fake-matching-key-0004")
    sched, fresh = _smart(monkeypatch, _EnvWriter)
    out = sched._run_puller(_entry(api_key=_ENV_KEY, api_key_mode="env"))
    assert out["status"] == "SUCCESS"
    assert _EnvWriter.consumed == ["fake-matching-key-0004"] and fresh == ["synthetic"]

    _EnvWriter.consumed = []
    _repair_builds(monkeypatch, _EnvWriter)
    result = hf._retry_source("fred", MagicMock())
    assert result["outcome"] == "SUCCESS"
    assert "key_refusal" not in result
    assert _EnvWriter.consumed == ["fake-matching-key-0004"]


@pytest.mark.parametrize("mode", ["first", "keyword"])
def test_argument_modes_are_passed_the_value_that_was_selected(monkeypatch, mode) -> None:
    # Settings wins and that very value is the constructor argument, so the
    # writer consumes what was validated even when the environment differs.
    _key_sources(monkeypatch, settings_value="fake-settings-value-0005", env_value="fake-env-value-0006")
    seen: list[str] = []

    class Arg:
        def __init__(self, *args, db_engine=None, api_key=None):
            seen.append(api_key if mode == "keyword" else args[0])

    pr.build_puller(_entry(api_key=_ENV_KEY, api_key_mode=mode), Arg, object())
    assert seen == ["fake-settings-value-0005"]
