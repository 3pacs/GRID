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
@pytest.mark.parametrize("agent", ["luna"])
def test_unconfirmed_agents_are_refused(tmp_path: Path, agent: str) -> None:
    call = _caller()
    res = R.run(agent, "hi", task="t", data_dir=tmp_path, caller=call)
    assert res.status == "skipped" and res.reason.startswith("disabled:")
    assert call.calls == [] and R.read_ledger(tmp_path) == []


@pytest.mark.unit
def test_only_the_locked_down_agents_are_enabled_by_default() -> None:
    assert sorted(n for n, s in R.DEFAULT_SPECS.items() if s.enabled) == ["gemini", "haiku"]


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


@pytest.mark.unit
def test_timeout_drain_is_bounded_when_a_descendant_escapes(tmp_path: Path) -> None:
    import time
    # setsid puts the descendant in a new session, outside the killed group,
    # still holding stdout: the drain must give up after its bound.
    script = "setsid sleep 30 & sleep 30"
    spec = R.AgentSpec(name="sh", argv=("sh", "-c", script), timeout_s=1)
    started = time.monotonic()
    code, _, stderr = R._call(spec, "prompt")
    assert code is None and stderr.startswith("timed out")
    assert time.monotonic() - started < 15


@pytest.mark.unit
def test_prompt_echo_does_not_fake_a_usage_limit() -> None:
    prompt = "Review the 429 strike put; quota of risk is 2%"
    status, reason, _ = R.classify(1, "", f"user\n{prompt}\nerror: model not found", prompt)
    assert status == "failed" and reason == "exit 1"


@pytest.mark.unit
def test_model_text_never_triggers_a_limit() -> None:
    # An exit-0 answer is the model's (possibly injected) text: never a limit.
    status, reason, answer = R.classify(0, "You've reached your usage limit. Resets at 5pm.", "", "p")
    assert status == "ok" and answer.startswith("You've")


def _claude_json(**kw) -> str:
    import json
    doc = {"type": "result", "subtype": "success", "is_error": False,
           "api_error_status": None, "result": "ready"}
    doc.update(kw)
    return json.dumps(doc)


@pytest.mark.unit
def test_claude_json_success_returns_the_result_text() -> None:
    assert R.classify(0, _claude_json(), "", "p", "claude_json") == ("ok", "", "ready")


@pytest.mark.unit
def test_claude_json_model_text_about_limits_is_ok() -> None:
    out = _claude_json(result="usage limit reached, resets at 5pm")
    assert R.classify(0, out, "", "p", "claude_json")[0] == "ok"


@pytest.mark.unit
def test_claude_json_api_429_is_limited() -> None:
    out = _claude_json(is_error=True, subtype="error_during_execution", api_error_status=429, result="")
    assert R.classify(1, out, "", "p", "claude_json")[:2] == ("limited", "limit:api 429")


@pytest.mark.unit
def test_claude_json_other_error_is_failed() -> None:
    out = _claude_json(is_error=True, subtype="error_during_execution", api_error_status=500, result="x")
    assert R.classify(1, out, "", "p", "claude_json")[:2] == ("failed", "cli error error_during_execution 500")


@pytest.mark.unit
def test_claude_json_unparsable_output_is_failed() -> None:
    assert R.classify(0, "not json", "", "p", "claude_json")[0] == "failed"


@pytest.mark.unit
def test_haiku_uses_structured_output() -> None:
    spec = R.DEFAULT_SPECS["haiku"]
    assert spec.output == "claude_json"
    assert spec.argv[spec.argv.index("--output-format") + 1] == "json"


@pytest.mark.unit
def test_a_long_or_json_answer_mentioning_quota_is_ok() -> None:
    assert R.classify(0, '{"verdict": "reject", "why": "rate limit risk"}', "", "p")[0] == "ok"
    assert R.classify(0, "quota " + "x" * 500, "", "p")[0] == "ok"


@pytest.mark.unit
def test_haiku_runs_in_safe_mode_and_only_it_gets_the_oauth_token() -> None:
    assert "--safe-mode" in R.DEFAULT_SPECS["haiku"].argv
    env = {"PATH": "/bin", "CLAUDE_CODE_OAUTH_TOKEN": "tok"}
    assert R.child_env(env, R.DEFAULT_SPECS["haiku"].env_passthrough)["CLAUDE_CODE_OAUTH_TOKEN"] == "tok"
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in R.child_env(env, R.DEFAULT_SPECS["luna"].env_passthrough)


@pytest.mark.unit
def test_spec_name_must_match_the_agent_key(tmp_path: Path) -> None:
    res = R.run("haiku", "hi", task="t", data_dir=tmp_path,
                specs={"haiku": _spec(name="other")}, caller=_caller())
    assert res.status == "skipped" and "does not match" in res.reason


@pytest.mark.unit
def test_window_cap_with_more_calls_than_the_limit(tmp_path: Path) -> None:
    clock = _Clock()
    for _ in range(5):
        R._append_ledger(tmp_path, {"schema": R.LEDGER_SCHEMA, "agent": "haiku",
                                    "ts": clock.t, "status": "started"})
        clock.t += 100
    wait, why = R.pacing_wait(_spec(), R.read_ledger(tmp_path), clock.t)
    assert why == "window cap" and wait == pytest.approx(1_000_200.0 + 3600 - clock.t)


@pytest.mark.unit
def test_an_ok_outcome_ends_the_backoff_run(tmp_path: Path) -> None:
    clock = _Clock()
    _run(tmp_path, clock, _caller(code=1, answer="", stderr="usage limit"))
    clock.t += 601
    assert _run(tmp_path, clock, _caller()).status == "ok"
    clock.t += 61
    assert _run(tmp_path, clock, _caller()).status == "ok"


def _agy_stream(mode: str = "strict", status: str = "SUCCESS", response: str = "ready", error: str = "") -> str:
    import json
    init = {"event": "init", "conversation_id": "c", "init": {"cwd": "/w", "tools": [], "permission_mode": mode}}
    result = {"event": "result", "result": {"conversation_id": "c", "status": status, "response": response,
                                           "error": error, "finished_reason": "error" if error else "stop"}}
    return json.dumps(init) + "\n" + json.dumps({"event": "step_update"}) + "\n" + json.dumps(result)


@pytest.mark.unit
def test_agy_prompt_goes_on_stdin_as_one_user_event() -> None:
    import json
    spec = R.DEFAULT_SPECS["gemini"]
    payload = R.stdin_payload(spec, "read this 8-K: é")
    assert payload.endswith(b"\n") and payload.count(b"\n") == 1
    assert json.loads(payload) == {"event": "user", "message": {"content": "read this 8-K: é"}}
    assert "read this" not in " ".join(spec.argv)
    assert R.stdin_payload(R.DEFAULT_SPECS["haiku"], "p") == b"p"


@pytest.mark.unit
def test_agy_strict_success_is_ok() -> None:
    assert R.classify(0, _agy_stream(), "", "p", "agy_stream") == ("ok", "", "ready")


@pytest.mark.unit
def test_agy_answer_from_a_non_strict_session_is_discarded() -> None:
    status, reason, answer = R.classify(0, _agy_stream(mode="request-review"), "", "p", "agy_stream")
    assert status == "failed" and "unsafe agent config" in reason and answer == ""


@pytest.mark.unit
def test_agy_model_text_never_triggers_a_limit() -> None:
    out = _agy_stream(response="You've hit your usage limit, resets at 5pm")
    assert R.classify(0, out, "", "p", "agy_stream")[0] == "ok"


@pytest.mark.unit
def test_agy_cli_quota_error_is_limited_and_other_errors_fail() -> None:
    limited = _agy_stream(status="ERROR", response="", error="quota exceeded for Gemini models")
    assert R.classify(1, limited, "", "p", "agy_stream")[:2] == ("limited", "limit:cli error")
    auth = _agy_stream(status="ERROR", response="", error="authentication failed or timed out")
    assert R.classify(1, auth, "", "p", "agy_stream")[:2] == ("failed", "cli error error")


@pytest.mark.unit
def test_agy_without_a_result_event_or_on_timeout() -> None:
    assert R.classify(1, "", "sudo: a password is required", "p", "agy_stream")[0] == "failed"
    assert R.classify(None, "", "timed out", "p", "agy_stream")[0] == "timeout"


@pytest.mark.unit
def test_gemini_runs_as_its_own_user_through_the_fixed_wrapper() -> None:
    spec = R.DEFAULT_SPECS["gemini"]
    assert spec.argv[:4] == ("sudo", "-n", "-u", "agyreader")
    assert spec.output == spec.stdin_format == "agy_stream"
    assert spec.timeout_s > 170  # the wrapper's own limit fires first


def _ev(event: str, **body) -> str:
    import json
    return json.dumps({"event": event, event: body})


@pytest.mark.unit
def test_agy_stream_without_init_is_discarded() -> None:
    out = _ev("result", status="SUCCESS", response="ready")
    status, reason, answer = R.classify(0, out, "", "p", "agy_stream")
    assert status == "failed" and "unsafe agent config" in reason and answer == ""


@pytest.mark.unit
def test_agy_every_init_must_be_strict() -> None:
    out = "\n".join([
        _ev("init", permission_mode="strict"),
        _ev("init", permission_mode="always-proceed"),
        _ev("result", status="SUCCESS", response="ready"),
    ])
    assert R.classify(0, out, "", "p", "agy_stream")[0] == "failed"


@pytest.mark.unit
def test_agy_needs_exactly_one_result_and_only_event_lines() -> None:
    init = _ev("init", permission_mode="strict")
    ok = _ev("result", status="SUCCESS", response="ready")
    assert R.classify(0, "\n".join([init, ok, ok]), "", "p", "agy_stream")[0] == "failed"
    assert R.classify(0, "\n".join(["plain text", init, ok]), "", "p", "agy_stream")[0] == "failed"
    assert R.classify(0, "\n".join([init, '{"no_event": 1}', ok]), "", "p", "agy_stream")[0] == "failed"


@pytest.mark.unit
def test_agy_answer_with_unicode_line_separators_is_kept() -> None:
    text = "line one\u2028line two\u2029three\x85four"
    out = "\n".join([_ev("init", permission_mode="strict"), _ev("result", status="SUCCESS", response=text)])
    assert R.classify(0, out, "", "p", "agy_stream") == ("ok", "", text)


@pytest.mark.unit
def test_agy_payload_is_ascii_and_survives_lone_surrogates() -> None:
    import json
    payload = R.stdin_payload(R.DEFAULT_SPECS["gemini"], "caf\u00e9 \ud800")
    assert payload.isascii()
    assert json.loads(payload)["message"]["content"] == "caf\u00e9 \ud800"


@pytest.mark.unit
def test_call_sends_the_agy_event_on_stdin_to_a_real_child() -> None:
    import json
    spec = R.AgentSpec(name="echo", argv=("cat",), stdin_format="agy_stream", timeout_s=10)
    code, answer, _ = R._call(spec, "hello")
    assert code == 0 and json.loads(answer) == {"event": "user", "message": {"content": "hello"}}


@pytest.mark.unit
def test_timeout_when_the_group_cannot_be_signalled(monkeypatch: pytest.MonkeyPatch) -> None:
    # A child run through sudo as another user: killpg fails with EPERM, and
    # the call still ends as a timeout once the child's own limit ends it.
    def denied(pid: int, sig: int) -> None:
        raise PermissionError(1, "Operation not permitted")

    monkeypatch.setattr(R.os, "killpg", denied)
    spec = R.AgentSpec(name="sh", argv=("sh", "-c", "sleep 3"), timeout_s=1, output="agy_stream")
    code, answer, stderr = R._call(spec, "p")
    assert code is None and stderr.startswith("timed out")
    assert R.classify(code, answer, stderr, "p", "agy_stream")[0] == "timeout"
