"""utils.redaction: credentials must not reach logs, alert emails or LLM prompts.

2026-11-04: the Polygon key appeared in 60 grid-scheduler journal lines in
7 days, via ingestion.base.retry_on_failure logging str(exc) with the
request URL in it.
"""

from __future__ import annotations

import pytest
import requests

from utils.redaction import redact_secrets


@pytest.mark.parametrize(
    "text, secret",
    [
        ("403 for url: https://api.polygon.io/v3/snapshot/options/SPY?apiKey=PolyKey123456", "PolyKey123456"),
        ("https://api.stlouisfed.org/fred/series/observations?series_id=X&api_key=fredkey999", "fredkey999"),
        ("400 for url: https://firms.modaps.eosdis.nasa.gov/api/area/csv/" + "ab" * 16 + "/VIIRS_SNPP_NRT/world/1",
         "ab" * 16),
        ("postgresql://grid:p@ss@db:5432/griddb", "p@ss"),
        ('{"api_key": "json secret"}', "json secret"),
        ("Authorization: Bearer abcdefghijkl", "abcdefghijkl"),
    ],
)
def test_secret_is_removed(text: str, secret: str) -> None:
    assert secret not in redact_secrets(text)


def test_plain_text_is_unchanged() -> None:
    msg = "SOMA par value missing for 2026-10-28"
    assert redact_secrets(msg) == msg
    assert redact_secrets(None) is None


def test_retry_wrapper_never_logs_the_url_key(monkeypatch) -> None:
    from ingestion import base

    logged: list[str] = []
    monkeypatch.setattr(base.log, "warning", lambda msg, **kw: logged.append(msg.format(**kw)))
    monkeypatch.setattr(base.time, "sleep", lambda s: None)

    @base.retry_on_failure(max_attempts=2, backoff=0.0)
    def fetch() -> None:
        raise requests.exceptions.ConnectionError(
            "Max retries exceeded with url: https://api.polygon.io/v3/x?apiKey=PolyKey123456"
        )

    with pytest.raises(requests.exceptions.ConnectionError):
        fetch()
    assert logged and all("PolyKey123456" not in line for line in logged)


def test_log_pull_failure_redacts(monkeypatch) -> None:
    from ingestion import base

    logged: list[str] = []
    monkeypatch.setattr(base.log, "warning", lambda msg, **kw: logged.append(msg.format(**kw)))
    base.log_pull_failure("polygon", "SPY", requests.exceptions.HTTPError(
        "403 Client Error for url: https://api.polygon.io/v3/x?apiKey=PolyKey123456"))
    assert logged and "PolyKey123456" not in logged[0]


def test_nasa_fire_pull_failure_redacts_map_key(monkeypatch) -> None:
    from ingestion.physical import nasa_fire

    key = "ab" * 16  # built at runtime: not a literal secret
    cls = next(v for v in vars(nasa_fire).values() if isinstance(v, type) and hasattr(v, "_fetch_csv"))
    puller = object.__new__(cls)

    def boom(days: int = 1):
        raise requests.exceptions.HTTPError(
            f"400 Client Error for url: https://firms.modaps.eosdis.nasa.gov/api/area/csv/{key}/VIIRS_SNPP_NRT/x/1"
        )

    logged: list[str] = []
    monkeypatch.setattr(puller, "_fetch_csv", boom, raising=False)
    monkeypatch.setattr(nasa_fire.log, "warning", lambda msg, **kw: logged.append(msg.format(**kw)))
    out = puller.pull()
    assert out["status"] == "FAILED" and key not in out["error"]
    assert logged and key not in logged[0]


@pytest.mark.parametrize(
    "text, secret",
    [
        ("Authorization: Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
        ("headers={'Authorization': 'Token abc123def456 extra'}", "abc123def456"),
        ("jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.c2lnbmF0dXJlX3Zh", "eyJzdWIiOiIxMjM0In0"),
        ("aws_access_key=AKIAABCDEFGH", "AKIAABCDEFGH"),
        ("private_key: -----BEGINKEY", "BEGINKEY"),
        ("client_secret=zzz123", "zzz123"),
        ("redis://default:pa/ss@cache:6379/0", "pa/ss"),
        ("wss://feed.example/stream?token=abc123xyz", "abc123xyz"),
        ("ftp://u:p@ss/word@files.example/x", "ss/word"),
    ],
)
def test_more_credential_forms_are_removed(text: str, secret: str) -> None:
    assert secret not in redact_secrets(text)


def test_reason_words_survive() -> None:
    # Plain prose naming a credential kind must stay readable in alerts.
    for msg in ("SKIPPED: ['no CF Radar token configured']", "PullerReportedFailure: no_api_key",
                "Data unavailable due to the 2025 lapse in appropriations"):
        assert redact_secrets(msg) == msg


def test_central_loguru_config_redacts_messages_and_disables_diagnose() -> None:
    import io

    import config  # noqa: F401  (installs the patcher)
    from loguru import logger

    buf = io.StringIO()
    sink = logger.add(buf, level="DEBUG", format="{message}", diagnose=False)
    try:
        logger.warning("failed: {e}", e="for url: https://api.polygon.io/v3/x?apiKey=PolyKey123456")
    finally:
        logger.remove(sink)
    out = buf.getvalue()
    assert "PolyKey123456" not in out
    assert "failed: for url: https://api.polygon.io/v3/x?apiKey=[REDACTED]" in out
    src = open(config.__file__, encoding="utf-8").read()
    assert src.count("diagnose=LOG_DIAGNOSE") >= 2  # console sink and GitSink


def test_stderr_sink_redacts_exception_tracebacks(capsys) -> None:
    import config
    from loguru import logger

    sink = logger.add(config.scrubbed_stderr, level="DEBUG", format="{message}", diagnose=False)
    try:
        try:
            raise requests.exceptions.HTTPError(
                "403 Client Error for url: https://api.polygon.io/v3/x?apiKey=PolyKey123456"
            )
        except requests.exceptions.HTTPError:
            logger.bind(url="https://api.polygon.io/v3/y?apiKey=PolyKey123456").exception("pull failed")
    finally:
        logger.remove(sink)
    err = capsys.readouterr().err
    assert "pull failed" in err and "HTTPError" in err
    assert "PolyKey123456" not in err


def test_git_sink_output_is_redacted(tmp_path, monkeypatch) -> None:
    from server_log import git_sink as gs

    sink = object.__new__(gs.GitSink)
    sink.__dict__.update(
        _buffer_lock=__import__("threading").Lock(), _dedup={}, _pending_count=0,
        _errors_path=tmp_path / "errors.jsonl",
        _sanitizer=type("S", (), {"scrub": staticmethod(lambda t: t)})(),
    )
    monkeypatch.setattr(sink, "_format_entry",
                        lambda record: {"message": "for url: https://api.x.io/v1?api_key=PolyKey123456"}, raising=False)
    monkeypatch.setattr(sink, "_rotate_locked", lambda: None, raising=False)
    msg = type("M", (str,), {})("x")
    msg.record = {"message": "x", "name": "n", "function": "f", "line": 1}
    sink.write(msg)
    assert "PolyKey123456" not in (tmp_path / "errors.jsonl").read_text()


def test_git_sink_redacts_fields_before_json_escaping(tmp_path, monkeypatch) -> None:
    from server_log import git_sink as gs

    sink = object.__new__(gs.GitSink)
    sink.__dict__.update(
        _buffer_lock=__import__("threading").Lock(), _dedup={}, _pending_count=0,
        _errors_path=tmp_path / "errors.jsonl",
        _sanitizer=type("S", (), {"scrub": staticmethod(lambda t: t)})(),
    )
    monkeypatch.setattr(sink, "_format_entry", lambda record: {
        "message": "bad payload",
        "exception": 'ValueError: {"api_key": "JsonKey998877"} token="TokKey665544"',
    }, raising=False)
    monkeypatch.setattr(sink, "_rotate_locked", lambda: None, raising=False)
    msg = type("M", (str,), {})("x")
    msg.record = {"message": "x", "name": "n", "function": "f", "line": 2}
    sink.write(msg)
    out = (tmp_path / "errors.jsonl").read_text()
    assert "JsonKey998877" not in out and "TokKey665544" not in out


def test_logging_survives_patched_import() -> None:
    from unittest.mock import patch

    import config  # noqa: F401
    from loguru import logger

    with patch("builtins.__import__", side_effect=ImportError("blocked")):
        logger.info("still logs with imports blocked")


def test_config_fallback_redactor_fails_closed(tmp_path) -> None:
    """config.py loaded without utils/ still redacts, and warns."""
    import shutil
    import subprocess
    import sys

    shutil.copy("config.py", tmp_path / "config.py")
    key, tok = "Fb" * 8, "Tk" * 6  # built at runtime: not literal secrets
    code = (
        "import io, sys; sys.path.insert(0, '.');\n"
        "import config\n"
        "from loguru import logger\n"
        "buf = io.StringIO(); logger.add(buf, format='{message}')\n"
        f"logger.warning('x https://api.polygon.io/v3/a?apiKey={key} token={tok}')\n"
        "print(buf.getvalue())\n"
    )
    env = {"DB_PASSWORD": "testpass", "GRID_JWT_SECRET": "test-secret-ci", "GRID_GIT_SINK_DISABLED": "1",
           "PATH": "/usr/bin:/bin"}
    proc = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, env=env, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr[-2000:]
    assert key not in proc.stdout and tok not in proc.stdout
    assert "fallback log redactor" in proc.stderr


def test_log_location_and_prose_stay_readable() -> None:
    # The rendered loguru line carries "module:function:line"; a module named
    # *auth*/*secret*/*token* must not lose its location.
    for msg in ("api.auth:login:42 — token refreshed", "tests.test_log_secret_scrubbing:test_x:9 — ok",
                "token refresh scheduled", "no CF Radar token configured"):
        assert redact_secrets(msg) == msg
    assert "v4lue" not in redact_secrets("token: v4lue") and "v5lue" not in redact_secrets('{"secret": "v5lue"}')


# 2026-12-03: forms the daily layout relayed before (a key word, a space, then the value; vendor-shaped keys;
# PEM blocks). Values are fake and built at runtime.
_FAKE_GHP = "ghp_" + "Fake0Test0" * 4
_FAKE_AWS = "AKIA" + "FAKE0TEST0KEY000"


@pytest.mark.parametrize(
    "text, secret",
    [
        ("upstream said API key abc123 was rejected", "abc123"),
        ("login failed: password hunter2", "hunter2"),
        ("the password is hunter22", "hunter22"),
        ("client secret xyz789abc refused", "xyz789abc"),
        ('token "two words 42"', "words 42"),
        ("decoded " + "eyJ" + "hbGciOiJIUzI1NiJ9.eyJzdWIiOiJmYWtlIn0.ZmFrZS1zaWc" + " here", "ZmFrZS1zaWc"),
        ("clone with " + _FAKE_GHP + " failed", _FAKE_GHP),
        ("github_pat_" + "Fake0Test0_" * 3, "Fake0Test0_Fake0Test0"),
        ("AWS rejected " + _FAKE_AWS, _FAKE_AWS),
        ("openai said " + "sk-" + "fake" * 6, "fake" * 6),
        ("stripe " + "sk_live_" + "Fake0Test" * 2, "Fake0Test" * 2),
        ("slack " + "xoxb-" + "1234567890-fake-test", "1234567890-fake-test"),
        ("maps " + "AIza" + "FakeTestKey0" * 3, "FakeTestKey0" * 3),
        ("-----BEGIN PRIVATE KEY-----\nMIIfakeTEST0\n-----END PRIVATE KEY-----", "MIIfakeTEST0"),
    ],
)
def test_spaced_and_vendor_credential_forms_are_removed(text: str, secret: str) -> None:
    assert secret not in redact_secrets(text)


def test_several_spaced_credentials_in_one_text_are_all_removed() -> None:
    out = redact_secrets("API key aaa111\npassword bbb222 and token ccc333, then " + _FAKE_GHP)
    for secret in ("aaa111", "bbb222", "ccc333", _FAKE_GHP):
        assert secret not in out


def test_credential_words_without_a_value_stay_readable() -> None:
    for msg in ("no API key configured for FRED", "password reset required before the next pull",
                "token budget 4096 of 8192 used", "max tokens 8192 reached", "token refreshed at 2026-12-03T13:30:00Z",
                "the key levels for SPY are 736.93", "merged at 5d7a3b5a1e2f3c4d5e6f708192a3b4c5d6e7f809",
                "risk-adjusted desk-brief sk-learn", "password file /etc/grid/db2.pass is missing"):
        assert redact_secrets(msg) == msg


# 2026-12-03 (Codex hold on #1558): a backslash-escaped quote inside a quoted value does not close it. Before, the
# recognizers took the escaped quote as the end, so the rest of the value (here "leakedtail9") stayed. Values are
# benign markers: "testpass" is the credential guard's placeholder and the tails are plain words.
_ESC = "\\"


@pytest.mark.parametrize(
    "text, tail",
    [
        # JSON quoted in an error message (a request or response body)
        ('400: body {"password": "testpass' + _ESC + '" leakedtail9"} rejected', "leakedtail9"),
        ('{"api_key": "testpass' + _ESC + '"' + _ESC + '" leakedtail9", "ok": 1}', "leakedtail9"),
        # a Python repr with an escaped single quote
        ("kwargs={'client_secret': 'testpass" + _ESC + "' leakedtail9'}", "leakedtail9"),
        # key=value and the spaced form
        ('secret="testpass' + _ESC + '" leakedtail9" next', "leakedtail9"),
        ('password "testpass' + _ESC + '" leakedtail9" next', "leakedtail9"),
        # a quoted Authorization header
        ('headers {"Authorization": "Token testpass' + _ESC + '" leakedtail9"}', "leakedtail9"),
        # cut at its length limit right after the escape: runs to the end
        ('token: "testpass leakedtail9' + _ESC, "leakedtail9"),
    ],
)
def test_an_escaped_quote_does_not_close_a_quoted_value(text: str, tail: str) -> None:
    out = redact_secrets(text)
    assert "testpass" not in out and tail not in out, out
    assert "[REDACTED]" in out


def test_text_after_a_properly_closed_escaped_value_stays_readable() -> None:
    out = redact_secrets('{"password": "testpass' + _ESC + '" more", "ticker": "SPY"} done')
    assert "testpass" not in out and "more" not in out
    assert '"ticker": "SPY"} done' in out


# 2026-12-03 (automated security review of e211bbf8): the escape branch took any character except a line break, so
# a backslash right before a line break inside a quoted value stopped the match and the whole value leaked (the
# pre-#1558 recognizer redacted it). An escape now covers a line break too; the line-bounded spaced form ends the
# value at the break and still redacts it.
@pytest.mark.parametrize(
    "text, gone",
    [
        ('password="testpass' + _ESC + '\nleakedtail9" x', ("testpass", "leakedtail9")),
        ("{'api_key': 'testpass" + _ESC + "\r\nleakedtail9'}", ("testpass", "leakedtail9")),
        ('token: "testpass' + _ESC + '\n', ("testpass",)),
        ('password "testpass' + _ESC + '\nnext line', ("testpass",)),
        ('password "testpass\nnext line', ("testpass",)),
        ('{"Authorization": "Token testpass' + _ESC + '\nnext"}', ("testpass",)),
    ],
)
def test_a_backslash_before_a_line_break_does_not_leak_the_value(text: str, gone: tuple[str, ...]) -> None:
    out = redact_secrets(text)
    for word in gone:
        assert word not in out, out
    assert "[REDACTED]" in out
