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
    assert sorted(n for n, s in R.DEFAULT_SPECS.items() if s.enabled) == ["gemini", "haiku", "opus"]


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


# --- sign-in token file, finding the CLI, sign-in errors, stop signals ---------------------------

TOKEN = "sk-test-" + "x" * 40


def _token_home(tmp_path: Path, body: str = TOKEN + "\n", mode: int = 0o600) -> tuple[Path, Path]:
    home = tmp_path / "home"
    path = home / R.SECRET_DIR / "claude-oauth-token"
    path.parent.mkdir(parents=True)
    path.write_text(body)
    path.chmod(mode)
    return home, path


@pytest.mark.unit
def test_token_file_reaches_the_claude_cli_only(tmp_path: Path) -> None:
    home, _ = _token_home(tmp_path)
    env = {"HOME": str(home)}
    assert R.secret_env(R.DEFAULT_SPECS["haiku"], env) == {"CLAUDE_CODE_OAUTH_TOKEN": TOKEN}
    assert R.secret_env(R.DEFAULT_SPECS["opus"], env) == {"CLAUDE_CODE_OAUTH_TOKEN": TOKEN}
    assert R.secret_env(R.DEFAULT_SPECS["gemini"], env) == {}
    assert R.secret_env(R.DEFAULT_SPECS["luna"], env) == {}


@pytest.mark.unit
def test_a_set_variable_wins_and_no_file_means_the_cli_login(tmp_path: Path) -> None:
    home, path = _token_home(tmp_path)
    haiku = R.DEFAULT_SPECS["haiku"]
    assert R.secret_env(haiku, {"HOME": str(home), "CLAUDE_CODE_OAUTH_TOKEN": "already"}) == {}
    path.unlink()
    assert R.secret_env(haiku, {"HOME": str(home)}) == {}


@pytest.mark.unit
@pytest.mark.parametrize(("body", "mode"), [
    (TOKEN, 0o644), (TOKEN, 0o640), ("", 0o600), ("short", 0o600),
    (f"{TOKEN}\n{TOKEN}", 0o600), (f"export X={TOKEN} y", 0o600), ("x" * 5000, 0o600),
])
def test_an_unsafe_or_malformed_token_file_is_refused(tmp_path: Path, body: str, mode: int) -> None:
    home, _ = _token_home(tmp_path, body, mode)
    with pytest.raises(R.SecretRefused) as err:
        R.secret_env(R.DEFAULT_SPECS["haiku"], {"HOME": str(home)})
    assert TOKEN not in str(err.value)


@pytest.mark.unit
def test_a_linked_or_special_token_file_is_refused(tmp_path: Path) -> None:
    import os
    home, path = _token_home(tmp_path)
    real = path.rename(tmp_path / "elsewhere")
    path.symlink_to(real)
    haiku, env = R.DEFAULT_SPECS["haiku"], {"HOME": str(home)}
    with pytest.raises(R.SecretRefused):
        R.secret_env(haiku, env)
    path.unlink()
    os.mkfifo(path, 0o600)  # must not block waiting for a writer
    with pytest.raises(R.SecretRefused):
        R.secret_env(haiku, env)


@pytest.mark.unit
def test_token_reaches_a_real_child_and_never_the_ledger(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, path = _token_home(tmp_path)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    script = 'cat > /dev/null; printf "%s" "${#CLAUDE_CODE_OAUTH_TOKEN}"'
    spec = _spec(argv=("sh", "-c", script), min_interval_s=0.0, timeout_s=10,
                 secret_file=("CLAUDE_CODE_OAUTH_TOKEN", "claude-oauth-token"))
    data = tmp_path / "data"
    res = R.run("haiku", "hi", task="t", data_dir=data, specs={"haiku": spec})
    assert res.status == "ok" and res.text == str(len(TOKEN))
    path.chmod(0o644)
    res = R.run("haiku", "hi", task="t", data_dir=data, specs={"haiku": spec})
    assert res.status == "failed" and "chmod 600" in res.reason
    assert TOKEN not in (data / "runs.jsonl").read_text()


@pytest.mark.unit
def test_cli_is_found_in_local_bin_when_path_lacks_it(tmp_path: Path) -> None:
    cli = tmp_path / ".local" / "bin" / "claude-for-test"
    cli.parent.mkdir(parents=True)
    cli.write_text("#!/bin/sh\n")
    cli.chmod(0o755)
    assert R.find_cli("claude-for-test", {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path)}) == str(cli)
    assert R.find_cli("claude-for-test", {"PATH": "/usr/bin:/bin"}) is None


@pytest.mark.unit
@pytest.mark.parametrize("fields", [
    {"api_error_status": 401, "result": "whatever"},
    {"result": "Failed to authenticate: this login reached its time limit and cannot be renewed"},
    {"result": "Not logged in · Please run /login"},
])
def test_an_expired_login_is_named_and_is_not_a_limit(fields: dict) -> None:
    out = R.classify(1, _claude_json(is_error=True, **fields), "", "p", "claude_json")
    assert out == ("failed", "sign-in expired or refused", "")


@pytest.mark.unit
def test_model_text_about_logins_is_ok() -> None:
    assert R.classify(0, _claude_json(result="not logged in"), "", "p", "claude_json")[0] == "ok"


@pytest.mark.unit
def test_model_is_read_from_argv() -> None:
    assert R.DEFAULT_SPECS["haiku"].model == "claude-haiku-5-5"
    assert R.DEFAULT_SPECS["gemini"].model is None
    assert R.AgentSpec(name="x", argv=("x", "--model")).model is None


@pytest.mark.unit
def test_interval_counts_from_the_end_of_a_long_call(tmp_path: Path) -> None:
    clock = _Clock()

    def slow(spec, prompt):
        clock.t += 100
        return 0, "ready", ""

    _run(tmp_path, clock, slow)
    clock.t += 10
    res = _run(tmp_path, clock, slow)
    assert res.status == "skipped" and res.retry_after_s == pytest.approx(50.0)


@pytest.mark.unit
def test_a_child_that_cannot_be_killed_does_not_hold_the_call(monkeypatch: pytest.MonkeyPatch) -> None:
    import time
    monkeypatch.setattr(R, "_kill_group", lambda proc: None)
    spec = R.AgentSpec(name="sh", argv=("sh", "-c", "exec sleep 25"), timeout_s=1)
    started = time.monotonic()
    assert R._call(spec, "p")[0] is None
    assert time.monotonic() - started < 20


@pytest.mark.unit
def test_unsafe_config_reason_is_bounded() -> None:
    import json
    lines = [json.dumps({"event": "init", "init": {"permission_mode": "x" * 5000}}),
             json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": "hi"}})]
    status, reason, _ = R.classify(0, "\n".join(lines), "", "p", "agy_stream")
    assert status == "failed" and len(reason) <= 80


def _fake_claude(tmp_path: Path, body: str) -> dict[str, str]:
    import os
    cli = tmp_path / "bin" / "claude"
    cli.parent.mkdir()
    cli.write_text("#!/bin/sh\n" + body)
    cli.chmod(0o755)
    env = {k: v for k, v in os.environ.items() if k != "CLAUDE_CODE_OAUTH_TOKEN"}
    return env | {"PATH": f"{cli.parent}:/usr/bin:/bin", "HOME": str(tmp_path)}


def _ask_argv(tmp_path: Path, *extra: str) -> list[str]:
    import sys
    return [sys.executable, "-m", "intelligence.setup_agents", "ask", "--agent", "haiku",
            "--task", "t", "--data-dir", str(tmp_path / "data"), *extra]


ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.unit
def test_ask_sends_stdin_and_prints_the_whole_answer(tmp_path: Path) -> None:
    import json
    import subprocess
    env = _fake_claude(tmp_path, """n=$(wc -c)
printf '{"type":"result","subtype":"success","is_error":false,"result":"%s %0300d","modelUsage":{"claude-haiku-5-5":{}}}' "$n" 7
""")
    out = subprocess.run(_ask_argv(tmp_path), input=b"a prompt", capture_output=True, env=env, cwd=ROOT, timeout=60)
    doc = json.loads(out.stdout)
    assert out.returncode == 0 and doc["status"] == "ok" and doc["model"] == "claude-haiku-5-5"
    assert doc["answer"] == "8 " + "0" * 299 + "7"


@pytest.mark.unit
def test_a_callers_deadline_ends_the_cli_and_does_not_block_others(tmp_path: Path) -> None:
    import json
    import subprocess
    import time
    marker = tmp_path / "survived"
    env = _fake_claude(tmp_path, f'sleep 3; touch "{marker}"\n')
    out = subprocess.run(_ask_argv(tmp_path, "--timeout-s", "1"), input=b"p", capture_output=True,
                         env=env, cwd=ROOT, timeout=60)
    assert out.returncode == 1 and json.loads(out.stdout)["status"] == "deadline"
    time.sleep(3)
    assert not marker.exists()
    rows = R.read_ledger(tmp_path / "data")
    wait, why = R.pacing_wait(R.DEFAULT_SPECS["haiku"], rows, rows[-1]["ts"])
    assert (wait, why) == (30.0, "min interval")


@pytest.mark.unit
@pytest.mark.parametrize("name", ["SIGTERM", "SIGINT", "SIGHUP", "SIGQUIT"])
def test_every_stop_signal_ends_the_cli_and_leaves_a_receipt(tmp_path: Path, name: str) -> None:
    import signal
    import subprocess
    import time
    marker = tmp_path / "survived"
    env = _fake_claude(tmp_path, f'touch "{tmp_path}/started"; sleep 3; touch "{marker}"\n')
    proc = subprocess.Popen(_ask_argv(tmp_path), stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, env=env, cwd=ROOT,
                            # A background shell job starts with SIGINT ignored; the runner would keep it so.
                            preexec_fn=lambda: signal.signal(getattr(signal, name), signal.SIG_DFL))
    proc.stdin.write(b"p")
    proc.stdin.close()
    for _ in range(400):
        if (tmp_path / "started").exists():
            break
        time.sleep(0.05)
    signum = getattr(signal, name)
    proc.send_signal(signum)
    proc.send_signal(signal.SIGTERM)  # a second stop must not cut the clean-up short
    assert proc.wait(timeout=20) == 128 + signum
    time.sleep(3.2)
    assert not marker.exists()
    assert [r["status"] for r in R.read_ledger(tmp_path / "data")] == ["started", "interrupted"]


@pytest.mark.unit
def test_a_stop_is_put_off_until_the_child_is_known(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(R.signal, "signal", lambda *a: None)
    with pytest.raises(SystemExit) as stop:
        with R.stops_held():
            R._on_stop(15, None)
            reached = True
    assert reached and stop.value.code == 143 and R._Stops.pending is None


@pytest.mark.unit
def test_a_stopped_call_that_may_still_run_backs_off(tmp_path: Path) -> None:
    def go(where: str, stoppable: bool, child_ended: bool | None) -> str:
        def stopped(spec, prompt):
            stop = SystemExit(143)
            if child_ended is not None:  # None: stopped before any child started
                stop.child_ended = child_ended
            raise stop

        with pytest.raises(SystemExit):
            _run(tmp_path / where, _Clock(), stopped, _spec(stoppable=stoppable))
        return R.read_ledger(tmp_path / where)[-1]["status"]

    assert [go("a", True, True), go("b", True, None), go("c", False, None)] == ["interrupted"] * 3
    assert [go("d", True, False), go("e", False, True)] == ["timeout"] * 2
    assert "backoff" in _run(tmp_path / "e", _Clock(), _caller()).reason


@pytest.mark.unit
def test_deadline_can_only_shorten_and_only_when_the_child_can_be_stopped(tmp_path: Path) -> None:
    seen: list[int] = []

    def caller(spec, prompt):
        seen.append(spec.timeout_s)
        return 0, "ready", ""

    def go(deadline, **kw):
        spec = _spec(timeout_s=100, min_interval_s=0.0, max_calls=99, **kw)
        return R.run("haiku", "hi", task="t", data_dir=tmp_path, deadline_s=deadline,
                     specs={"haiku": spec}, caller=caller)

    assert [go(d).status for d in (None, 20, 100, 5000, 0, -1)] == ["ok"] * 4 + ["skipped"] * 2
    assert seen == [100, 20, 100, 100]
    assert "cannot be stopped early" in go(99, stoppable=False).reason
    assert go(100, stoppable=False).status == "ok"
    assert [s.name for s in R.DEFAULT_SPECS.values() if not s.stoppable] == ["gemini"]


@pytest.mark.unit
def test_only_a_confirmed_end_counts_as_the_callers_deadline(tmp_path: Path) -> None:
    def caller(spec, prompt):
        return None, "", R.STILL_RUNNING + "\n"

    res = R.run("haiku", "hi", task="t", data_dir=tmp_path, deadline_s=5, specs={"haiku": _spec()}, caller=caller)
    assert res.status == "timeout" and "may still be running" in res.reason


@pytest.mark.unit
def test_a_dead_login_waits_briefly_and_keeps_an_earlier_limit_backoff() -> None:
    spec = _spec(min_interval_s=0.0, max_calls=99, signin_retry_s=300.0)
    limited = {"agent": "haiku", "status": "limited", "ts": 1000.0}
    signin = {"agent": "haiku", "status": "failed", "reason": R.SIGNIN_REASON, "ts": 1100.0}
    assert R.pacing_wait(spec, [signin], 1100.0) == (300.0, "sign-in failed")
    assert R.pacing_wait(spec, [signin, {**signin, "ts": 1400.0}], 1400.0)[0] == 300.0  # flat, never doubling
    assert R.pacing_wait(spec, [limited, signin], 1100.0) == (500.0, "backoff x1")
    neutral = [{"agent": "haiku", "status": s, "ts": 1100.0} for s in sorted(R.NEUTRAL_STATUSES)]
    assert R.pacing_wait(spec, [limited, *neutral], 1100.0) == (500.0, "backoff x1")
    assert R.pacing_wait(spec, [limited, {**signin, "reason": "exit 1"}], 1100.0)[0] == 0.0


@pytest.mark.unit
def test_a_refused_token_file_is_a_sign_in_failure_for_pacing() -> None:
    spec = _spec(min_interval_s=0.0, max_calls=99, signin_retry_s=300.0)
    limited = {"agent": "haiku", "status": "limited", "ts": 1000.0}
    refused = {"agent": "haiku", "status": "failed", "reason": f"{R.TOKEN_REFUSED} is open to other users", "ts": 1100.0}
    assert R.pacing_wait(spec, [refused], 1100.0) == (300.0, "sign-in failed")
    assert R.pacing_wait(spec, [limited, refused], 1100.0) == (500.0, "backoff x1")


@pytest.mark.unit
def test_a_cli_that_always_hangs_backs_off_for_hurried_callers_too() -> None:
    spec = _spec(min_interval_s=0.0, max_calls=99)

    def wait(*statuses: str) -> tuple[float, str]:
        rows = [{"agent": "haiku", "status": s, "ts": 1000.0 + i} for i, s in enumerate(statuses)]
        return R.pacing_wait(spec, rows, rows[-1]["ts"])

    late = "deadline"
    assert wait(late, late) == (0.0, "")
    assert wait(late, late, late) == (600.0, "backoff x1")
    assert wait(late, "interrupted", late, late) == (600.0, "backoff x1")
    assert wait(*[late] * 6) == (1200.0, "backoff x2")
    assert wait("timeout", late, late, late) == (1200.0, "backoff x2")
    assert wait("timeout", late) == (599.0, "backoff x1")
    assert wait(late, late, "ok", late) == (0.0, "")
    short = [{"agent": "haiku", "status": late, "ts": 1000.0 + i, "duration_s": 5.0} for i in range(9)]
    assert R.pacing_wait(spec, short, 1008.0) == (0.0, "")  # cut off after 5 s: no sign of a hang


@pytest.mark.unit
def test_an_answer_survives_a_failed_outcome_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real = R._append_ledger

    def append(data_dir, row):
        if row["status"] != "started":
            raise OSError("disk full")
        real(data_dir, row)

    monkeypatch.setattr(R, "_append_ledger", append)
    res = _run(tmp_path, _Clock(), _caller())
    assert res.status == "ok" and res.text
    assert [r["status"] for r in R.read_ledger(tmp_path)] == ["started"]


@pytest.mark.unit
def test_a_stop_before_communicate_is_set_up_still_ends_the_child(monkeypatch: pytest.MonkeyPatch) -> None:
    import subprocess
    first = [True]
    real = subprocess.Popen.communicate

    def communicate(self, *a, **kw):
        if first.pop() if first else False:
            self._communication_started = True  # as when the signal lands inside the first call
            raise SystemExit(143)
        return real(self, *a, **kw)

    monkeypatch.setattr(subprocess.Popen, "communicate", communicate)
    spec = R.AgentSpec(name="x", argv=("sleep", "30"))
    with pytest.raises(SystemExit) as stop:
        R._call(spec, "p")
    assert stop.value.child_ended is True


@pytest.mark.unit
@pytest.mark.parametrize("where", ["started row", "Popen", "classify", "outcome row"])
def test_a_stop_at_any_point_leaves_a_receipt_and_no_child(tmp_path: Path, where: str) -> None:
    import subprocess
    import sys
    import time
    marker = tmp_path / "survived"
    slow = "sleep 2; " if where in ("started row", "Popen") else ""
    env = _fake_claude(tmp_path, f"""{slow}touch "{marker}"
echo '{{"type":"result","is_error":true,"api_error_status":429,"result":"x"}}'
""")
    script = f"""
import os, signal, sys
from pathlib import Path
from intelligence.setup_agents import runner as R
where, stop = {where!r}, lambda: os.kill(os.getpid(), signal.SIGTERM)
R.install_stop_handlers()
def after(real, when=lambda *a: True):
    def wrapped(*a, **k):
        out = real(*a, **k)
        if when(*a):
            stop()
        return out
    return wrapped
if where == "Popen":
    R.subprocess.Popen = after(R.subprocess.Popen)
elif where == "classify":
    R.classify = after(R.classify)
else:
    R._append_ledger = after(R._append_ledger, lambda d, row: (row["status"] == "started") == (where == "started row"))
R.run("haiku", "p", task="t", data_dir=Path({str(tmp_path / "data")!r}))
"""
    proc = subprocess.run([sys.executable, "-c", script], env=env, cwd=ROOT, capture_output=True, timeout=60)
    assert proc.returncode == 143, proc.stderr[-500:]
    want = "interrupted" if slow else "limited"
    assert [r["status"] for r in R.read_ledger(tmp_path / "data")] == ["started", want]
    if slow:
        time.sleep(2.2)
        assert not marker.exists()


@pytest.mark.unit
def test_a_stop_with_a_descendant_still_alive_is_not_called_clean(tmp_path: Path) -> None:
    import signal
    import subprocess
    import time
    env = _fake_claude(tmp_path, f'setsid sleep 9 & touch "{tmp_path}/started"; sleep 9\n')
    proc = subprocess.Popen(_ask_argv(tmp_path), stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, env=env, cwd=ROOT)
    proc.stdin.write(b"p")
    proc.stdin.close()
    for _ in range(400):
        if (tmp_path / "started").exists():
            break
        time.sleep(0.05)
    time.sleep(0.3)
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=20) == 143
    last = R.read_ledger(tmp_path / "data")[-1]
    assert last["status"] == "timeout" and "may still be running" in last["reason"]


@pytest.mark.unit
def test_a_deadline_with_a_descendant_still_alive_backs_off(tmp_path: Path) -> None:
    import json
    import subprocess
    env = _fake_claude(tmp_path, "setsid sleep 9 & sleep 9\n")
    out = subprocess.run(_ask_argv(tmp_path, "--timeout-s", "1"), input=b"p", capture_output=True,
                         env=env, cwd=ROOT, timeout=60)
    doc = json.loads(out.stdout)
    assert doc["status"] == "timeout" and "may still be running" in doc["reason"]


@pytest.mark.unit
def test_an_inherited_ignored_signal_stays_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    import signal
    taken = []
    monkeypatch.setattr(R.signal, "getsignal", lambda s: signal.SIG_IGN if s == signal.SIGHUP else signal.SIG_DFL)
    monkeypatch.setattr(R.signal, "signal", lambda s, h: taken.append(s))
    R.install_stop_handlers()
    assert taken == [s for s in R.STOP_SIGNALS if s != signal.SIGHUP]


@pytest.mark.unit
@pytest.mark.parametrize(("status", "text", "want"), [
    (None, "usage limit reached; please run /login to switch", "limited"),
    (None, "You've hit your limit, resets at 5pm. Please run /login", "limited"),
    (None, "Failed to authenticate, try again later", "failed"),
    (429, "Not logged in", "limited"),
    (403, "usage limit reached", "limited"),
    (403, "Invalid bearer token", "failed"),
    (None, "You've reached your usage limit. Use /login to switch accounts.", "limited"),
])
def test_sign_in_and_limit_notices_are_told_apart(status, text: str, want: str) -> None:
    out = R.classify(1, _claude_json(is_error=True, api_error_status=status, result=text), "", "p", "claude_json")
    assert out[0] == want and (want == "limited" or out[1] == R.SIGNIN_REASON)


@pytest.mark.unit
def test_a_403_about_something_else_is_not_a_sign_in_problem() -> None:
    body = _claude_json(is_error=True, api_error_status=403, result="model not available in your region")
    assert R.classify(1, body, "", "p", "claude_json")[1] == "cli error success 403"


@pytest.mark.unit
def test_a_sign_in_notice_on_stderr_is_named() -> None:
    assert R.classify(1, "", "Invalid API key - Please run /login", "p", "claude_json")[1] == R.SIGNIN_REASON
    assert R.classify(1, "", "echo: not logged in", "not logged in", "claude_json")[1] != R.SIGNIN_REASON


@pytest.mark.unit
def test_no_other_agents_child_gets_the_token(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _ = _token_home(tmp_path)
    monkeypatch.setenv("HOME", str(home))
    script = 'cat > /dev/null; printf "%s" "${CLAUDE_CODE_OAUTH_TOKEN:-none}"'
    for value in (None, TOKEN):
        if value:
            monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", value)
        else:
            monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
        for name in ("gemini", "luna"):
            real = R.DEFAULT_SPECS[name]
            spec = R.AgentSpec(name=name, argv=("sh", "-c", script), timeout_s=10,
                               env_passthrough=real.env_passthrough, secret_file=real.secret_file)
            assert R._call(spec, "p")[1] == "none"


@pytest.mark.unit
def test_a_token_file_of_another_user_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _ = _token_home(tmp_path)
    me = R.os.geteuid()
    monkeypatch.setattr(R.os, "geteuid", lambda: me + 1)
    with pytest.raises(R.SecretRefused):
        R.secret_env(R.DEFAULT_SPECS["haiku"], {"HOME": str(home)})


@pytest.mark.unit
def test_the_child_runs_the_found_cli_with_its_helpers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bindir = tmp_path / ".local" / "bin"
    bindir.mkdir(parents=True)
    for name, body in (("cli-for-test", "#!/usr/bin/env helper-for-test\n"),
                       ("helper-for-test", "#!/bin/sh\ncat > /dev/null; echo from-helper\n")):
        (bindir / name).write_text(body)
        (bindir / name).chmod(0o755)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    assert R._call(R.AgentSpec(name="x", argv=("cli-for-test",), timeout_s=10), "p")[:2] == (0, "from-helper")


@pytest.mark.unit
def test_a_cli_in_the_current_directory_is_not_found(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "claude-for-test").write_text("#!/bin/sh\n")
    (tmp_path / "claude-for-test").chmod(0o755)
    monkeypatch.chdir(tmp_path)
    for path in ("", ".", ":/usr/bin", "bin:/usr/bin"):
        assert R.find_cli("claude-for-test", {"PATH": path, "HOME": ""}) is None


@pytest.mark.unit
def test_ask_always_answers_with_one_json_object(tmp_path: Path) -> None:
    import json
    import subprocess
    env = _fake_claude(tmp_path, "cat > /dev/null; exit 3\n")
    (tmp_path / "file").write_text("")
    bad_dir = _ask_argv(tmp_path)
    bad_dir[bad_dir.index(str(tmp_path / "data"))] = str(tmp_path / "file")
    cases = [(_ask_argv(tmp_path), b"\xff\xfe", "failed"), (_ask_argv(tmp_path), b"", "skipped"),
             (_ask_argv(tmp_path, "--timeout-s", "0"), b"p", "skipped"), (bad_dir, b"p", "failed")]
    procs = [subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              env=env, cwd=ROOT) for argv, _, _ in cases]
    for proc, (_, stdin, want) in zip(procs, cases, strict=True):
        out, _ = proc.communicate(stdin, timeout=60)
        assert proc.returncode == 1 and json.loads(out)["status"] == want


# --- who may reason ---------------------------------------------------------


@pytest.mark.unit
def test_only_the_frontier_model_is_a_reasoner() -> None:
    assert [n for n, s in R.DEFAULT_SPECS.items() if s.role == R.REASONER] == ["opus"]
    assert {s.role for s in R.DEFAULT_SPECS.values()} == set(R.ROLES)
    assert R.AgentSpec(name="new", argv=("x",)).role == R.RUNNER


@pytest.mark.unit
@pytest.mark.parametrize("agent", ["haiku", "gemini", "luna"])
def test_a_runner_is_never_asked_to_reason(tmp_path: Path, agent: str) -> None:
    call = _caller()
    res = R.run(agent, "judge this", task="t", data_dir=tmp_path, role=R.REASONER, caller=call)
    assert res.status == "skipped" and res.reason == f"{agent} is a runner; this job needs a reasoner"
    assert call.calls == [] and R.read_ledger(tmp_path) == []


@pytest.mark.unit
def test_the_reasoner_is_not_spent_on_errands_and_no_role_asks_nothing(tmp_path: Path) -> None:
    call = _caller(answer=_claude_json(modelUsage={"claude-opus-5-6": {"outputTokens": 4}}))
    assert R.run("opus", "fetch", task="t", data_dir=tmp_path, role=R.RUNNER, caller=call).status == "skipped"
    assert R.run("opus", "judge", task="t", data_dir=tmp_path, role=R.REASONER, caller=call).status == "ok"
    call = _caller(answer=_claude_json(modelUsage={"claude-haiku-5-5": {}}))
    assert R.run("haiku", "either", task="t", data_dir=tmp_path, caller=call).status == "ok"


@pytest.mark.unit
def test_opus_is_as_locked_down_as_haiku() -> None:
    haiku, opus = R.DEFAULT_SPECS["haiku"], R.DEFAULT_SPECS["opus"]
    assert opus.model == "claude-opus-5-6"
    rest = [a for a in opus.argv if a not in ("claude-opus-5-6", "--effort", "high")]
    assert rest == [a for a in haiku.argv if a != "claude-haiku-5-5"]
    assert (opus.output, opus.env_passthrough, opus.secret_file) == (haiku.output, haiku.env_passthrough, haiku.secret_file)


@pytest.mark.unit
def test_opus_stops_at_thirty_calls_in_five_hours(tmp_path: Path) -> None:
    clock = _Clock()
    call = _caller(answer=_claude_json(modelUsage={"claude-opus-5-6": {"outputTokens": 4}}))
    statuses = []
    for _ in range(31):
        statuses.append(R.run("opus", "judge", task="t", data_dir=tmp_path, role=R.REASONER, caller=call, now=clock).status)
        clock.t += 60
    assert statuses == ["ok"] * 30 + ["skipped"] and len(call.calls) == 30
    clock.t += 5 * 3600
    assert R.run("opus", "judge", task="t", data_dir=tmp_path, role=R.REASONER, caller=call, now=clock).status == "ok"


@pytest.mark.unit
def test_another_models_answer_is_not_the_reasoners(tmp_path: Path) -> None:
    def said(**kw):
        return R.classify(0, _claude_json(**kw), "", "p", "claude_json", "claude-opus-5-6")[:2]
    assert said(modelUsage={"claude-opus-5-6": {}}) == ("ok", "")
    assert said(modelUsage={"claude-haiku-5-5": {}, "claude-opus-5-6-20261201": {}}) == ("ok", "")
    assert said(modelUsage={"claude-opus-5-6[1m]": {}}) == ("ok", "")
    assert said(modelUsage={"claude-sonnet-5-6": {}}) == ("failed", "another model answered")
    assert said(modelUsage={"claude-opus-5-60": {}}) == ("failed", "another model answered")
    for nothing in ({}, None, "claude-opus-5-6"):
        assert said(modelUsage=nothing)[0] == "failed"
    assert said() == ("failed", "the CLI did not name its model")
    res = R.run("opus", "judge", task="t", data_dir=tmp_path, caller=_caller(answer=_claude_json(modelUsage={"claude-sonnet-5-6": {}})))
    assert (res.status, res.text) == ("failed", "") and R.read_ledger(tmp_path)[-1]["reason"] == "another model answered"


def _usage(out: object) -> dict:
    """One model's entry as the CLI reports it (shape of a real answer, 2026-12-30)."""
    return {"inputTokens": 2, "outputTokens": out, "cacheReadInputTokens": 1745, "cacheCreationInputTokens": 303,
            "webSearchRequests": 0, "costUSD": 0.0014, "contextWindow": 1000000, "maxOutputTokens": 128000}


@pytest.mark.unit
@pytest.mark.parametrize("usage, reason", [
    ({"claude-opus-5-6": _usage(4)}, ""),
    ({"claude-opus-5-6": _usage(4), "claude-haiku-5-5": _usage(0)}, ""),
    ({"claude-opus-5-6[1m]": _usage(4), "claude-opus-5-6": _usage(0)}, ""),
    ({"claude-opus-5-6": _usage(0), "claude-haiku-5-5": _usage(4)}, "another model wrote some or all of the answer"),
    ({"claude-opus-5-6": _usage(4), "claude-haiku-5-5": _usage(1)}, "another model wrote some or all of the answer"),
    ({"claude-opus-5-6": _usage(0)}, "another model wrote some or all of the answer"),
    ({"claude-haiku-5-5": _usage(4)}, "another model answered"),
    ({"claude-opus-5-6": {}}, "the CLI did not say which model wrote the answer"),
    ({"claude-opus-5-6": 4}, "the CLI did not say which model wrote the answer"),
    ({"claude-opus-5-6": _usage(True)}, "the CLI did not say which model wrote the answer"),
    ({"claude-opus-5-6": _usage(4), "claude-haiku-5-5": _usage(-1)}, "the CLI did not say which model wrote the answer"),
    ({}, "the CLI did not name its model"),
])
def test_a_judgement_is_written_by_the_reasoner_alone(tmp_path: Path, usage: dict, reason: str) -> None:
    res = R.run("opus", "judge", task="t", data_dir=tmp_path, role=R.REASONER, caller=_caller(answer=_claude_json(modelUsage=usage)))
    assert (res.status, res.reason, res.text) == (("failed", reason, "") if reason else ("ok", "", "ready"))


@pytest.mark.unit
def test_an_errand_needs_only_the_name(tmp_path: Path) -> None:
    call = _caller(answer=_claude_json(modelUsage={"claude-haiku-5-5": _usage(0), "claude-sonnet-5-6": _usage(3)}))
    assert R.run("haiku", "fetch", task="t", data_dir=tmp_path, caller=call).status == "ok"


@pytest.mark.unit
def test_ask_refuses_a_runner_for_a_judgement(tmp_path: Path) -> None:
    import json
    import subprocess
    env = _fake_claude(tmp_path, f'touch "{tmp_path / "called"}"\n')
    out = subprocess.run(_ask_argv(tmp_path, "--role", "reasoner"), input=b"p", capture_output=True, env=env, cwd=ROOT, timeout=60)
    assert out.returncode == 1 and json.loads(out.stdout)["reason"] == "haiku is a runner; this job needs a reasoner"
    assert not (tmp_path / "called").exists()


@pytest.mark.parametrize("night", [[], ["timeout"], ["limited", "limited", "timeout"], ["deadline", "deadline"], ["failed"],
                                   ["interrupted", "timeout", "deadline"]])
@pytest.mark.parametrize("trader", [["timeout"], ["deadline"], ["deadline", "deadline"], ["deadline", "deadline", "deadline"], ["limited", "timeout"]])
def test_a_failed_background_call_costs_no_other_caller_anything(night: list[str], trader: list[str]) -> None:
    spec = _spec()

    def rows(statuses: list[str], start: float, **more) -> list[dict]:
        return [{"agent": spec.name, "status": s, "ts": start + 60.0 * i, "duration_s": 240.0, "reason": "x", **more}
                for i, s in enumerate(statuses)]
    alone = rows(["timeout", "ok"], 0.0) + rows(trader, 100_000.0)
    after_night = alone + rows(night, 50_000.0, background=True)
    for now in (100_300.0, 101_500.0):
        assert R.pacing_wait(spec, after_night, now) == R.pacing_wait(spec, alone, now)


def test_a_background_answer_shows_that_the_agent_is_up_and_its_calls_still_count(tmp_path: Path) -> None:
    spec = _spec(max_calls=2, min_interval_s=0.0)
    rows = [{"agent": spec.name, "status": "timeout", "ts": 0.0}, {"agent": spec.name, "status": "ok", "ts": 5.0, "background": True}]
    assert R.pacing_wait(spec, rows, 10.0)[0] == 0.0
    started = [{"agent": spec.name, "status": "started", "ts": t, "background": True} for t in (1.0, 2.0)]
    assert R.pacing_wait(spec, started, 10.0)[1] == "window cap"
    for background in (True, False):
        R.run(spec.name, "p", task="t", data_dir=tmp_path / str(background), specs={spec.name: spec}, background=background,
              caller=lambda *a: (None, "", "timed out"))
        got = R.read_ledger(tmp_path / str(background))
        assert [x["status"] for x in got] == ["started", "timeout"] and [x.get("background") for x in got] == [background or None] * 2
