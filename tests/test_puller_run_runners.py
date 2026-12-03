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
