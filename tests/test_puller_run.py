"""One Pull run through ``ingestion.puller_run``'s interface, with fake pullers.

Nothing here patches a private name. Each test builds a fake writer class,
runs it through build_puller -> prepare_call -> (call) -> conclude ->
publish_freshness, and records freshness in ``InMemoryFreshness``.
"""
from __future__ import annotations

import time
from typing import Any

import pytest

from ingestion import puller_run as pr

ENGINE = object()


class _FirstArg:
    SOURCE_NAME = "FirstSource"

    def __init__(self, api_key, db_engine):
        self.api_key, self.db_engine = api_key, db_engine


class _Keyword:
    SOURCE_NAME = "KeywordSource"

    def __init__(self, db_engine, api_key=""):
        self.api_key, self.db_engine = api_key, db_engine


class _EnvOnly:
    SOURCE_NAME = "EnvSource"

    def __init__(self, db_engine):
        self.db_engine = db_engine


def _keys(**present: str):
    return lambda name: present.get(name, "")


def _run(entry: dict[str, Any], cls: type, *, keys=None, store=None,
         should_continue=None, deadline_at=None, catalog_name=None):
    """A minimal runner: the same four steps every real runner takes."""
    writer = pr.build_puller(entry, cls, ENGINE, lookup_key=keys or _keys())
    method = getattr(writer, entry.get("method", "pull_all"))
    kwargs = pr.prepare_call(method, entry.get("kwargs"),
                             should_continue=should_continue, deadline_at=deadline_at)
    expected = pr.writer_identity(writer)  # taken before dispatch
    run = pr.conclude(method(**kwargs), owner_name=entry["name"], writer=writer,
                      expected_identity=expected)
    store = store if store is not None else pr.InMemoryFreshness()
    pr.publish_freshness(run, store, catalog_name or entry["name"])
    return run, store, writer


# ── Construction ─────────────────────────────────────────────────────────


def test_unkeyed_entry_builds_with_engine_keyword() -> None:
    writer = pr.build_puller({"name": "x"}, _EnvOnly, ENGINE, lookup_key=_keys())
    assert writer.db_engine is ENGINE


@pytest.mark.parametrize("mode,cls,expect_key", [
    ("first", _FirstArg, "k"), ("keyword", _Keyword, "k"), ("env", _EnvOnly, None),
])
def test_each_mode_builds_its_constructor_shape(mode, cls, expect_key) -> None:
    entry = {"name": "x", "api_key": "SYNTH_KEY", "api_key_mode": mode}
    writer = pr.build_puller(entry, cls, ENGINE, lookup_key=_keys(SYNTH_KEY="k"))
    assert writer.db_engine is ENGINE
    assert getattr(writer, "api_key", None) == expect_key


def test_keyed_entry_without_mode_is_refused_before_key_lookup() -> None:
    looked: list[str] = []
    with pytest.raises(ValueError, match="api_key_mode is required"):
        pr.build_puller({"name": "x", "api_key": "K"}, _FirstArg, ENGINE,
                        lookup_key=lambda n: looked.append(n) or "k")
    assert looked == []


def test_unknown_mode_is_refused() -> None:
    with pytest.raises(ValueError, match="Unknown api_key_mode"):
        pr.build_puller({"name": "x", "api_key": "K", "api_key_mode": "positional"},
                        _FirstArg, ENGINE, lookup_key=_keys(K="k"))


@pytest.mark.parametrize("mode", sorted(pr.API_KEY_MODES))
def test_unset_key_raises_missing_api_key_and_builds_nothing(mode) -> None:
    built: list[Any] = []

    class _Recorder:
        def __init__(self, *a, **kw):
            built.append((a, kw))

    with pytest.raises(pr.MissingApiKey) as info:
        pr.build_puller({"name": "x", "api_key": "UNSET_KEY", "api_key_mode": mode},
                        _Recorder, ENGINE, lookup_key=_keys())
    assert info.value.key_name == "UNSET_KEY"
    assert str(info.value) == pr.MISSING_API_KEY_PREFIX + "UNSET_KEY"
    assert not isinstance(info.value, ValueError)
    assert built == []


def test_environ_lookup_reads_only_the_mapping() -> None:
    lookup = pr.environ_key_lookup({"A": "1"})
    assert (lookup("A"), lookup("B")) == ("1", "")


def test_settings_then_env_prefers_settings_and_tolerates_undeclared(monkeypatch) -> None:
    import config

    monkeypatch.setattr(config.settings, "FRED_API_KEY", "from-settings", raising=False)
    monkeypatch.setenv("FRED_API_KEY", "from-env")
    assert pr.settings_then_env_key("FRED_API_KEY") == "from-settings"
    monkeypatch.delenv("SYNTH_UNDECLARED_KEY_PR", raising=False)
    assert pr.settings_then_env_key("SYNTH_UNDECLARED_KEY_PR") == ""
    monkeypatch.setenv("SYNTH_UNDECLARED_KEY_PR", "env-only")
    assert pr.settings_then_env_key("SYNTH_UNDECLARED_KEY_PR") == "env-only"


# ── Call-time kwargs and cooperative stop ───────────────────────────────


def test_callable_kwargs_resolve_at_call_time_but_should_continue_never() -> None:
    calls: list[str] = []

    def start() -> str:
        calls.append("start")
        return "2026-12-01"

    def explicit_stop() -> bool:
        calls.append("stop")
        return True

    def method(start_date=None, should_continue=None):
        return None

    kwargs = pr.prepare_call(method, {"start_date": start, "should_continue": explicit_stop},
                             should_continue=lambda: False)
    assert kwargs["start_date"] == "2026-12-01"
    assert kwargs["should_continue"] is explicit_stop  # registry-supplied one wins
    assert calls == ["start"]


def test_stop_is_wired_only_into_methods_that_accept_it() -> None:
    stop = pr.deadline_check(time.monotonic() + 60)

    def plain():
        return None

    def cooperative(should_continue=None, deadline_at=None):
        return None

    assert pr.prepare_call(plain, None, should_continue=stop, deadline_at=1.0) == {}
    wired = pr.prepare_call(cooperative, None, should_continue=stop, deadline_at=1.0)
    assert wired == {"should_continue": stop, "deadline_at": 1.0}
    assert pr.prepare_call(cooperative, None) == {}


def test_deadline_check_turns_false_after_the_instant() -> None:
    assert pr.deadline_check(time.monotonic() + 60)() is True
    assert pr.deadline_check(time.monotonic() - 1)() is False


# ── Judgement and freshness ─────────────────────────────────────────────


def _writer(result: Any, source: str = "FakeSource"):
    class _Fake:
        SOURCE_NAME = source

        def __init__(self, db_engine):
            self.db_engine = db_engine

        def pull_all(self):
            return result

    return _Fake


@pytest.mark.parametrize("result,outcome,rows,fresh", [
    ({"rows_inserted": 4}, "SUCCESS", 4, True),
    (7, "SUCCESS", 7, True),
    ({"rows_inserted": 0}, "NO_NEW_DATA", 0, False),
    ({"status": "NO_DATA"}, "NO_NEW_DATA", 0, False),
    ({"status": "SKIPPED", "reason": "lock held"}, "SKIPPED", None, False),
    ({"status": "FAILED", "error": "boom"}, "FAILED", None, False),
    ({"status": "PARTIAL", "rows_inserted": 3}, "PARTIAL", 3, False),
    ({"something": "opaque"}, "FAILED", None, False),
    ([], "SKIPPED", 0, False),
])
def test_conclude_outcomes_and_freshness(result, outcome, rows, fresh) -> None:
    run, store, _ = _run({"name": "fake"}, _writer(result))
    assert (run.outcome, run.rows, run.fresh) == (outcome, rows, fresh)
    assert run.outcome in pr.OUTCOMES
    assert store.marked == (["fake"] if fresh else [])


def test_a_check_that_found_nothing_new_is_never_fresh() -> None:
    run, store, _ = _run({"name": "fake"}, _writer({"rows_inserted": 0}))
    assert run.outcome == pr.OUTCOME_NO_NEW_DATA and not run.fresh and store.marked == []


@pytest.mark.parametrize("owner,source", [("options", "X"), ("yfinance_options", "X"),
                                          ("anything", "YFINANCE_OPTIONS")])
def test_a_writer_that_owns_its_catalog_row_is_never_fresh(owner, source) -> None:
    run, store, _ = _run({"name": owner}, _writer({"rows_inserted": 9}, source))
    assert run.outcome == "SUCCESS" and not run.fresh and store.marked == []


def test_freshness_marks_the_catalog_name_not_the_registry_name() -> None:
    _, store, _ = _run({"name": "fx_rates"}, _writer({"rows_inserted": 1}), catalog_name="yfinance")
    assert store.marked == ["yfinance"]


def test_identity_change_during_the_call_fails_with_unknown_rows() -> None:
    class _Rebinding:
        SOURCE_NAME = "Target"

        def __init__(self, db_engine):
            pass

        def pull_all(self):
            self.SOURCE_NAME = "Other"
            return {"rows_inserted": 5}

    run, store, _ = _run({"name": "target"}, _Rebinding)
    assert (run.outcome, run.rows, run.fresh, run.identity_changed) == ("FAILED", None, False, True)
    assert run.note == pr.IDENTITY_CHANGED_NOTE
    assert store.marked == []


def test_conclude_without_expected_identity_does_not_check_it() -> None:
    run = pr.conclude({"rows_inserted": 2}, owner_name="x", writer=object())
    assert run.outcome == "SUCCESS" and run.fresh and not run.identity_changed


_SPY_REFUSAL = {
    "ticker": "SPY", "status": "PARTIAL", "daily_policy_refusals": 1, "rows_inserted": 0,
    "errors": ["Daily captures refused: incomplete or unknown session policy"],
    "outcome": "no_data",
}


def test_expected_spy_refusal_is_a_clean_check_only_when_asked() -> None:
    raw = [{"ticker": "QQQ", "status": "SUCCESS", "rows_inserted": 3}, dict(_SPY_REFUSAL)]
    plain = pr.conclude(raw, owner_name="yfinance")
    normalized = pr.conclude(raw, owner_name="yfinance", normalize_spy_refusal=True)
    assert plain.outcome == "PARTIAL"
    assert (normalized.outcome, normalized.rows, normalized.fresh) == ("SUCCESS", 3, True)
    assert normalized.raw[1]["outcome"] == "duplicate_only"


def test_expects_spy_refusal_is_the_yfinance_entry_only() -> None:
    assert pr.expects_spy_refusal({"mod": "ingestion.yfinance_pull", "cls": "YFinancePuller"})
    assert not pr.expects_spy_refusal({"mod": "ingestion.yfinance_pull", "cls": "Other"})


# ── Postgres adapter ────────────────────────────────────────────────────


class _Conn:
    def __init__(self, sink, fail):
        self.sink, self.fail = sink, fail

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params):
        if self.fail:
            raise RuntimeError("db down")
        self.sink.append((str(sql), dict(params)))


class _Engine:
    def __init__(self, fail=False):
        self.sink: list = []
        self.fail = fail

    def begin(self):
        return _Conn(self.sink, self.fail)


def test_postgres_adapter_updates_the_row_case_insensitively() -> None:
    engine = _Engine()
    pr.PostgresFreshness(engine).mark_fresh("FRED")
    ((sql, params),) = engine.sink
    assert "UPDATE source_catalog SET last_pull_at = NOW()" in sql
    assert "LOWER(name) = LOWER(:name)" in sql
    assert params == {"name": "FRED"}


def test_postgres_adapter_is_best_effort() -> None:
    pr.PostgresFreshness(_Engine(fail=True)).mark_fresh("FRED")  # does not raise


def test_publish_freshness_returns_whether_it_wrote() -> None:
    store = pr.InMemoryFreshness()
    fresh = pr.conclude({"rows_inserted": 1}, owner_name="a")
    stale = pr.conclude({"rows_inserted": 0}, owner_name="a")
    assert pr.publish_freshness(fresh, store, "A") is True
    assert pr.publish_freshness(stale, store, "A") is False
    assert store.marked == ["A"]
