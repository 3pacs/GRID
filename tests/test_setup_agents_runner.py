"""The setup-agent runner paces each subscription CLI and obeys the kill switch."""

from __future__ import annotations

from pathlib import Path

import pytest

from intelligence.setup_agents import runner as R


class _Clock:
    def __init__(self, t: float = 1_000_000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def _spec(**kw) -> R.AgentSpec:
    base = dict(name="haiku", argv=("claude",), min_interval_s=60.0, window_s=3600.0,
                max_calls=3, backoff_s=600.0, max_backoff_s=3000.0)
    base.update(kw)
    return R.AgentSpec(**base)


def _caller(code=0, answer="ready", stderr=""):
    calls: list[str] = []

    def call(spec, prompt):
        calls.append(prompt)
        return code, answer, stderr

    call.calls = calls  # type: ignore[attr-defined]
    return call


def _run(tmp_path: Path, clock: _Clock, caller, spec=None, prompt="hi") -> R.RunResult:
    spec = spec or _spec()
    return R.run(spec.name, prompt, task="t", data_dir=tmp_path,
                 specs={spec.name: spec}, now=clock, caller=caller)


@pytest.mark.unit
def test_ok_call_is_ledgered_with_hashes_not_text(tmp_path: Path) -> None:
    res = _run(tmp_path, _Clock(), _caller(), prompt="secret-ish prompt")
    assert res.status == "ok" and res.text == "ready"
    rows = R.read_ledger(tmp_path)
    assert [r["status"] for r in rows] == ["started", "ok"]
    assert rows[0]["call_id"] == rows[1]["call_id"]
    raw = (tmp_path / "runs.jsonl").read_text()
    assert "secret-ish prompt" not in raw and "ready" not in raw
    assert rows[0]["prompt_sha256"] == R._sha("secret-ish prompt")


@pytest.mark.unit
def test_min_interval_paces_the_next_call(tmp_path: Path) -> None:
    clock, call = _Clock(), _caller()
    _run(tmp_path, clock, call)
    clock.t += 30
    res = _run(tmp_path, clock, call)
    assert res.status == "skipped" and "min interval" in res.reason
    assert res.retry_after_s == pytest.approx(30.0)
    clock.t += 31
    assert _run(tmp_path, clock, call).status == "ok"
    assert len(call.calls) == 2


@pytest.mark.unit
def test_window_cap_holds_until_the_oldest_call_ages_out(tmp_path: Path) -> None:
    clock, call = _Clock(), _caller()
    for _ in range(3):
        assert _run(tmp_path, clock, call).status == "ok"
        clock.t += 61
    res = _run(tmp_path, clock, call)
    assert res.status == "skipped" and "window cap" in res.reason
    clock.t = 1_000_000.0 + 3600 + 1
    assert _run(tmp_path, clock, call).status == "ok"


@pytest.mark.unit
def test_usage_limit_backs_off_and_doubles(tmp_path: Path) -> None:
    clock = _Clock()
    limited = _caller(code=1, answer="", stderr="You've hit your usage limit. Resets at 5pm")
    assert _run(tmp_path, clock, limited).status == "limited"
    clock.t += 601
    assert _run(tmp_path, clock, limited).status == "limited"
    clock.t += 601  # second backoff is 1200 s
    res = _run(tmp_path, clock, _caller())
    assert res.status == "skipped" and "backoff x2" in res.reason
    clock.t += 600
    assert _run(tmp_path, clock, _caller()).status == "ok"


@pytest.mark.unit
def test_failure_without_limit_text_is_failed_not_limited(tmp_path: Path) -> None:
    res = _run(tmp_path, _Clock(), _caller(code=2, answer="", stderr="not logged in as user@example.com"))
    assert res.status == "failed" and res.reason == "exit 2"
    raw = (tmp_path / "runs.jsonl").read_text()
    assert "user@example.com" not in raw and "not logged in" not in raw
    assert R.read_ledger(tmp_path)[-1]["stderr_sha256"]


@pytest.mark.unit
def test_empty_answer_with_exit_zero_is_failed(tmp_path: Path) -> None:
    assert _run(tmp_path, _Clock(), _caller(code=0, answer="")).status == "failed"


@pytest.mark.unit
@pytest.mark.parametrize("stop", ["STOP", "STOP.haiku"])
def test_kill_switch_stops_before_any_call(tmp_path: Path, stop: str) -> None:
    (tmp_path / stop).write_text("")
    call = _caller()
    res = _run(tmp_path, _Clock(), call)
    assert res.status == "skipped" and stop in res.reason
    assert call.calls == [] and R.read_ledger(tmp_path) == []


@pytest.mark.unit
def test_other_agents_stop_file_does_not_stop_this_one(tmp_path: Path) -> None:
    (tmp_path / "STOP.gemini").write_text("")
    assert _run(tmp_path, _Clock(), _caller()).status == "ok"


@pytest.mark.unit
def test_lock_held_elsewhere_skips(tmp_path: Path) -> None:
    with R._agent_lock(tmp_path, "haiku") as held:
        assert held
        res = _run(tmp_path, _Clock(), _caller())
    assert res.status == "skipped" and "another process" in res.reason


@pytest.mark.unit
def test_torn_ledger_line_is_ignored(tmp_path: Path) -> None:
    clock = _Clock()
    _run(tmp_path, clock, _caller())
    with open(tmp_path / "runs.jsonl", "a") as fh:
        fh.write('{"schema": "setup-agent-run/1", "ts": ')
    assert len(R.read_ledger(tmp_path)) == 2


@pytest.mark.unit
def test_unknown_agent_and_empty_prompt_skip(tmp_path: Path) -> None:
    assert R.run("nope", "x", task="t", data_dir=tmp_path).status == "skipped"
    assert _run(tmp_path, _Clock(), _caller(), prompt="  ").status == "skipped"


@pytest.mark.unit
def test_usage_summary_counts_by_status(tmp_path: Path) -> None:
    clock = _Clock()
    _run(tmp_path, clock, _caller())
    clock.t += 61
    _run(tmp_path, clock, _caller(code=3, answer="", stderr="boom"))
    summary = R.usage_summary(tmp_path, since_s=3600, now=clock.t)
    assert summary["haiku"]["calls"] == 2
    assert summary["haiku"]["by_status"] == {"ok": 1, "failed": 1}


@pytest.mark.unit
def test_default_specs_keep_haiku_toolless_and_codex_read_only() -> None:
    haiku = R.DEFAULT_SPECS["haiku"].argv
    assert haiku[haiku.index("--tools") + 1] == ""
    assert "claude-haiku-5-5" in haiku
    luna = R.DEFAULT_SPECS["luna"].argv
    assert luna[luna.index("--sandbox") + 1] == "read-only"
    assert R.OUT_PLACEHOLDER in luna and R.DEFAULT_SPECS["luna"].output == "file"


@pytest.mark.unit
def test_real_caller_substitutes_output_file(tmp_path: Path) -> None:
    spec = R.AgentSpec(
        name="sh", argv=("sh", "-c", 'cat > /dev/null; printf from-file > "$0"', R.OUT_PLACEHOLDER),
        output="file", timeout_s=10,
    )
    code, answer, _ = R._call(spec, "prompt")
    assert code == 0 and answer == "from-file"


@pytest.mark.unit
def test_limited_reason_names_the_matched_token_only(tmp_path: Path) -> None:
    res = _run(tmp_path, _Clock(), _caller(code=1, answer="", stderr="Quota exceeded for key sk-abc123"))
    assert res.status == "limited" and res.reason == "limit:quota"
    assert "sk-abc123" not in (tmp_path / "runs.jsonl").read_text()


@pytest.mark.unit
def test_consecutive_timeouts_back_off(tmp_path: Path) -> None:
    clock = _Clock()
    assert _run(tmp_path, clock, _caller(code=None, answer="", stderr="timed out after 1s")).status == "timeout"
    clock.t += 61
    res = _run(tmp_path, clock, _caller())
    assert res.status == "skipped" and "backoff x1" in res.reason


@pytest.mark.unit
def test_a_crashing_caller_is_recorded_and_still_paces(tmp_path: Path) -> None:
    clock = _Clock()

    def boom(spec, prompt):
        raise RuntimeError("unexpected")

    res = _run(tmp_path, clock, boom)
    assert res.status == "failed" and res.reason == "runner error RuntimeError"
    clock.t += 10
    assert "min interval" in _run(tmp_path, clock, _caller()).reason


@pytest.mark.unit
def test_a_started_row_without_outcome_still_counts(tmp_path: Path) -> None:
    clock = _Clock()
    R._append_ledger(tmp_path, {"schema": R.LEDGER_SCHEMA, "agent": "haiku", "ts": clock.t,
                                "status": "started"})
    clock.t += 5
    assert "min interval" in _run(tmp_path, clock, _caller()).reason


@pytest.mark.unit
def test_gemini_is_refused_until_its_flags_are_confirmed(tmp_path: Path) -> None:
    res = R.run("gemini", "hi", task="t", data_dir=tmp_path, caller=_caller())
    assert res.status == "skipped" and res.reason.startswith("disabled:")
    assert R.read_ledger(tmp_path) == []


@pytest.mark.unit
def test_child_env_drops_keys_and_credentials() -> None:
    env = R.child_env({
        "PATH": "/usr/bin", "HOME": "/home/x",
        "ANTHROPIC_API_KEY": "sentinel-1", "DB_PASSWORD": "sentinel-2",
        "GITHUB_TOKEN": "sentinel-3", "GEMINI_API_KEY": "sentinel-4",
    })
    assert env == {"PATH": "/usr/bin", "HOME": "/home/x"}


@pytest.mark.unit
def test_real_child_does_not_see_a_secret(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sentinel-secret")
    spec = R.AgentSpec(name="sh", argv=("sh", "-c", 'cat > /dev/null; printf "%s" "${ANTHROPIC_API_KEY:-none}"'),
                       timeout_s=10)
    code, answer, _ = R._call(spec, "prompt")
    assert code == 0 and answer == "none"


@pytest.mark.unit
def test_real_timeout_kills_the_process_group(tmp_path: Path) -> None:
    marker = tmp_path / "grandchild-survived"
    script = f'(sleep 2; touch "{marker}") & sleep 30'
    spec = R.AgentSpec(name="sh", argv=("sh", "-c", script), timeout_s=1)
    code, _, stderr = R._call(spec, "prompt")
    assert code is None and stderr.startswith("timed out")
    import time
    time.sleep(2.5)
    assert not marker.exists()
