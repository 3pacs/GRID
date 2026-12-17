"""Secret redaction in the daily layout (analysis/daily_layout.py, scripts/daily_layout.py).

The layout relays agent, log and provider text into the owner's vault and the cloud Morning Brief. Before
2026-12-03 its own pattern caught ``api_key=value`` but let through credential forms written without ``=`` or
``:`` (a key word, a space, then the value), JWTs without a ``Bearer`` prefix, a ``Bearer`` value after a
``token:`` key, userinfo passwords holding ``/``, quoted values with spaces, vendor-shaped keys (AWS access key
ids, ``sk-``, ``ghp_``, Slack, Google) and PEM private-key blocks.

Every value here is fake and most are built at runtime so the literal-secret audit and push protection stay quiet.
"""

from __future__ import annotations

import json
from datetime import timedelta

import pytest

from analysis import daily_layout as L
from tests.test_daily_layout import AS_OF, NOW, TODAY, FakeProbe, _board, _pred, _run_cli, engine  # noqa: F401

_JWT = "eyJ" + "hbGciOiJIUzI1NiJ9" + "." + "eyJ" + "zdWIiOiJmYWtlIn0" + "." + "ZmFrZS1zaWduYXR1cmU"
_AWS = "AKIA" + "FAKE" + "0TEST0" + "KEY000"                    # AKIA + 16 upper-case letters and digits
_SK = "sk-" + "fake" * 6
_SK_PROJ = "sk-proj-" + "Fake0Test" * 3
_GHP = "ghp_" + "Fake0Test0" * 4
_GH_PAT = "github_pat_" + "Fake0Test0_" * 3
_SLACK = "xoxb-" + "1234567890-fake-test-token"
_GOOGLE = "AIza" + "FakeTestKey0" * 3
_STRIPE = "sk_live_" + "Fake0Test" * 2
_PEM_BODY = "MIIEfake" + "TEST0line" * 4


# ── forms that leaked before: (raw text, the fake value that must not survive) ──

LEAKS = [
    ("upstream said API key abc123 was rejected", "abc123"),
    ("Api Key ZYX987wvu not valid", "ZYX987wvu"),
    ("api-key q1w2e3r4 expired", "q1w2e3r4"),
    ("login failed: password hunter2", "hunter2"),
    ("PASSWORD Hunter2! did not match", "Hunter2!"),
    ("the password is hunter22 for the test box", "hunter22"),
    ("client secret xyz789abc refused", "xyz789abc"),
    ("access token at1b2c3d4 revoked", "at1b2c3d4"),
    ("401 with Bearer " + _JWT, "ZmFrZS1zaWduYXR1cmU"),
    ("decoded " + _JWT + " from the cookie", "zdWIiOiJmYWtlIn0"),
    ("token: Bearer " + _JWT, "hbGciOiJIUzI1NiJ9"),
    ("token: tok_9f8e7d", "tok_9f8e7d"),
    ('token: "two words 42"', "words 42"),
    ("secret=s3cr3t-value", "s3cr3t-value"),
    ("SECRET = 'quoted value 1'", "value 1"),
    ('{"password": "hunter two 2"}', "two 2"),
    ("Authorization: Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
    ("headers={'Authorization': 'Token abc123def456'}", "abc123def456"),
    ("redis://default:pa/ss@cache:6379/0 refused", "pa/ss"),
    ("postgres://grid:p@ss@db.local/griddb", "p@ss"),
    ("ftp://u:fakepw9@files.example/x", "fakepw9"),
    ("AWS rejected " + _AWS + " for s3", _AWS),
    ("openai said " + _SK + " is invalid", _SK),
    ("key " + _SK_PROJ + " over quota", _SK_PROJ),
    ("clone with " + _GHP + " failed", _GHP),
    ("clone with " + _GH_PAT + " failed", _GH_PAT),
    ("slack post " + _SLACK + " failed", _SLACK),
    ("maps call " + _GOOGLE + " denied", _GOOGLE),
    ("stripe " + _STRIPE + " live key", _STRIPE),
]


@pytest.mark.parametrize("raw,secret", LEAKS)
def test_safe_removes_every_credential_form(raw: str, secret: str) -> None:
    out = L._safe(raw, 400)
    assert secret not in out, out
    assert "(redacted)" in out or "(url removed)" in out, out


def test_safe_removes_a_pem_private_key_block_across_lines() -> None:
    raw = ("loaded key\n-----BEGIN RSA PRIVATE KEY-----\n" + _PEM_BODY + "\n" + _PEM_BODY[::-1]
           + "\n-----END RSA PRIVATE KEY-----\nthen continued")
    out = L._safe(raw, 400)
    assert _PEM_BODY not in out and _PEM_BODY[::-1] not in out
    assert out.startswith("loaded key") and out.endswith("then continued")


def test_safe_removes_secrets_on_every_line_of_multi_line_text() -> None:
    raw = "pull ok\npassword hunter2\napi_key=abc123\nAPI key def456\nAuthorization: Bearer " + _JWT + "\ndone"
    out = L._safe(raw, 400)
    for secret in ("hunter2", "abc123", "def456", _JWT, "ZmFrZS1zaWduYXR1cmU"):
        assert secret not in out, out
    assert out.startswith("pull ok") and out.endswith("done")


def test_safe_removes_several_occurrences_in_one_string() -> None:
    raw = ("token=aaa111 then token=bbb222, API key ccc333, password ddd444, Bearer eee555fff and "
           + _GHP + " and " + _AWS)
    out = L._safe(raw, 400)
    for secret in ("aaa111", "bbb222", "ccc333", "ddd444", "eee555fff", _GHP, _AWS):
        assert secret not in out, out
    assert out.count("(redacted)") >= 7


def test_key_words_are_matched_in_any_case() -> None:
    for raw in ("API KEY abc123", "api key abc123", "Api Key abc123", "PassWord abc123", "TOKEN: abc123",
                "Secret=abc123", "authorization: Basic abc123"):
        assert "abc123" not in L._safe(raw), raw


# ── text that must stay intact ───────────────────────────────────────────────

CONTROLS = [
    "Schwab refresh token expired; renew it",
    "no API key configured for FRED",
    "password reset required before the next pull",
    "the secret sauce is momentum",
    "the key levels for SPY are 736.93 and 745.00",
    "token budget 4096 of 8192 used",
    "max tokens 8192 reached",
    "SPY QQQ NVDA BRK.B 595.20 -1.5% 0.62 confidence",
    "as of 2026-12-03T13:30:00Z for session 2026-12-02",
    "token refreshed at 2026-12-03T13:30:00Z",
    "read /data/grid_v4/grid_release/.server-logs/errors.jsonl failed",
    "merged at 5d7a3b5a1e2f3c4d5e6f708192a3b4c5d6e7f809 (short 5d7a3b5a)",
    "oracle_predictions 3f9a1c2b7d4e labelled schwab-private",
    "api.auth:login:42 token refreshed",
    "PullerReportedFailure: no_api_key",
    "risk-adjusted desk-brief sk-learn",
]


@pytest.mark.parametrize("text_", CONTROLS)
def test_safe_keeps_ordinary_text(text_: str) -> None:
    assert L._safe(text_, 400) == text_


# ── every writer: section lines, problems, facts, the JSON twin and the command's own output ──

def _leaky_readers() -> L.Readers:
    health = {"status": "failing password hunter2", "level": "failing", "session_date": "2026-12-02",
              "session_state": "ended", "attempts": 6, "last_outcome": "error API key abc123",
              "last_attempt_at": "2026-12-02T20:27:10+00:00", "message": "upstream Bearer " + _JWT,
              "operator_notes": {"SPY": "rotated " + _GHP}}
    asks = [{"agent": "codex", "date": "2026-12-02", "created_at": AS_OF - timedelta(hours=1),
             "ask": "Oracle: please rotate the Schwab token: tok_9f8e7d and " + _AWS}]
    probe = FakeProbe(failed=["grid-x.service"],
                      release={"sha": "7927871d", "commit_time": "2026-11-29T10:00:00-08:00",
                               "subject": "fix: drop password hunter2 from config"},
                      log={"available": True, "total": 2, "top": [("for redis://default:pa/ss@cache:6379/0", 1),
                                                                 ("slack " + _SLACK, 1)]})
    return L.Readers(health=lambda c, n: health, scoreboard=lambda e: _board(),
                     gex=lambda e, t: {"owner": {"available": False, "reason": "API key def456 refused"},
                                       "public": None},
                     probe=probe, asks=lambda e, since: asks)


SEEDED = ("hunter2", "abc123", _JWT, "ZmFrZS1zaWduYXR1cmU", _GHP, "tok_9f8e7d", _AWS, "pa/ss", _SLACK, "def456",
          "ghi789", "jkl012")


def test_no_seeded_secret_reaches_the_markdown_or_the_json(engine) -> None:  # noqa: F811
    from sqlalchemy import text

    _pred(engine, made=AS_OF - timedelta(hours=2), direction="NONE", reason="no forecast: password ghi789")
    with engine.begin() as c:
        c.execute(text("INSERT INTO pull_log VALUES ('cboe', :s, :s, 'FAILED', :e)"),
                  {"s": (AS_OF - timedelta(hours=1)).isoformat(sep=" "), "e": "403 API key jkl012 for " + _SK})
    layout = L.build_layout(engine, as_of=AS_OF, generated_at=NOW, readers=_leaky_readers(), session_day=TODAY,
                            code_version="7f3e2d1")
    md = L.render_markdown(layout)
    js = json.dumps(layout)
    for secret in (*SEEDED, _SK):
        assert secret not in md, secret
        assert secret not in js, secret
    assert "(redacted)" in md
    assert "7927871d" in md and "7f3e2d1" in md                    # the release sha and code version stay
    assert "2026-12-03" in md and "SPY" in md


def test_the_final_pass_changes_nothing_in_a_clean_layout(engine, monkeypatch) -> None:  # noqa: F811
    from tests.test_daily_layout import _readers

    _pred(engine, made=AS_OF - timedelta(hours=3), private=True)
    kw = dict(as_of=AS_OF, generated_at=NOW, readers=_readers(), session_day=TODAY, code_version="abc1234")
    with_pass = L.build_layout(engine, **kw)
    monkeypatch.setattr(L, "_redact_tree", lambda obj: obj)
    without = L.build_layout(engine, **kw)
    assert with_pass == without
    assert L.render_markdown(with_pass) == L.render_markdown(without)


def test_command_output_never_prints_a_credential(monkeypatch, engine, tmp_path, capsys) -> None:  # noqa: F811
    def deny(_engine):
        raise RuntimeError("could not connect to postgresql://grid:testpass@db.local/griddb password hunter2")

    monkeypatch.setattr(L, "assert_read_only", deny)
    assert _run_cli(monkeypatch, engine, tmp_path) == 2
    out = capsys.readouterr().out
    assert "testpass" not in out and "hunter2" not in out and "read-only connection not confirmed" in out

    monkeypatch.undo()
    reporter = tmp_path / "fake-agent-report"
    reporter.write_text("#!/bin/sh\necho \"spooled; hub said token: tok_9f8e7d and " + _GHP + "\"\n")
    reporter.chmod(0o755)
    assert _run_cli(monkeypatch, engine, tmp_path, "--report", "--reporter", str(reporter), "--force") == 0
    result = json.loads(capsys.readouterr().out)
    assert "tok_9f8e7d" not in result["report"]["receipt"] and _GHP not in result["report"]["receipt"]
    assert "spooled" in result["report"]["receipt"]


# ── 2026-12-03 Codex hold on #1558: escaped quotes and published keys, at each output boundary ──
# Benign markers only: "testpass" is the credential guard's placeholder and "leakedtail" a plain word. An escaped
# quote inside a quoted value must not close it, or the rest of the value ("leakedtail") would be published.

_ESC = "\\"
_ESCAPED_JSON = '{"password": "testpass' + _ESC + '" leakedtail"}'
_ESCAPED_REPR = "{'client_secret': 'testpass" + _ESC + "' leakedtail'}"


def _seed_failed_pull(engine, message: str) -> None:  # noqa: F811
    from sqlalchemy import text

    with engine.begin() as c:
        c.execute(text("INSERT INTO pull_log VALUES ('fake_src', :s, :s, 'FAILED', :e)"),
                  {"s": (AS_OF - timedelta(hours=1)).isoformat(sep=" "), "e": message})


@pytest.mark.parametrize("raw", [_ESCAPED_JSON, _ESCAPED_REPR, 'password "testpass' + _ESC + '" leakedtail"'])
def test_safe_takes_an_escaped_quote_as_part_of_the_value(raw: str) -> None:
    out = L._safe("upstream body " + raw + " end", 400)
    assert "testpass" not in out and "leakedtail" not in out, out
    assert "(redacted)" in out and out.endswith("end")


def test_markdown_and_json_carry_no_value_past_an_escaped_quote(engine, monkeypatch, tmp_path) -> None:  # noqa: F811
    """The markdown file and its JSON twin as the command writes them (both from the one sanitized dict)."""
    _seed_failed_pull(engine, "400 body " + _ESCAPED_JSON + " and " + _ESCAPED_REPR)
    assert _run_cli(monkeypatch, engine, tmp_path, "--force") == 0
    out = tmp_path / "out"
    md = (out / "2026-12-03-grid-daily-layout.md").read_text()
    js_text = (out / "2026-12-03-grid-daily-layout.json").read_text()
    assert "FAILED fake_src" in md                                   # the line is relayed, its value is not
    for published in (md, js_text, json.dumps(json.loads(js_text))):
        assert "testpass" not in published and "leakedtail" not in published


def test_command_output_carries_no_value_past_an_escaped_quote(monkeypatch, engine, tmp_path, capsys) -> None:  # noqa: F811
    def deny(_engine):
        raise RuntimeError("driver said " + _ESCAPED_JSON)

    monkeypatch.setattr(L, "assert_read_only", deny)
    assert _run_cli(monkeypatch, engine, tmp_path) == 2
    out = capsys.readouterr().out
    assert "testpass" not in out and "leakedtail" not in out and "read-only connection not confirmed" in out

    monkeypatch.undo()
    echoed = tmp_path / "hub-echo.txt"
    echoed.write_text("spooled; hub echoed " + _ESCAPED_JSON + "\n")
    reporter = tmp_path / "fake-agent-report"
    reporter.write_text("#!/bin/sh\ncat " + str(echoed) + "\n")
    reporter.chmod(0o755)
    assert _run_cli(monkeypatch, engine, tmp_path, "--report", "--reporter", str(reporter), "--force") == 0
    printed = capsys.readouterr().out
    assert "spooled" in json.loads(printed)["report"]["receipt"]
    assert "testpass" not in printed and "leakedtail" not in printed


def _all_keys(obj) -> set:
    if isinstance(obj, dict):
        return set(obj) | {k for v in obj.values() for k in _all_keys(v)}
    if isinstance(obj, (list, tuple)):
        return {k for v in obj for k in _all_keys(v)}
    return set()


def test_every_published_key_is_in_the_key_contract(engine) -> None:  # noqa: F811
    from tests.test_daily_layout import _readers

    _pred(engine, made=AS_OF - timedelta(hours=3), private=True)
    layout = L.build_layout(engine, as_of=AS_OF, generated_at=NOW, readers=_readers(), session_day=TODAY,
                            code_version="abc1234")
    gex = next(s for s in layout["sections"] if s["key"] == "gex_levels")
    tickers = set(gex["facts"])
    verdicts = {k for s in layout["sections"] for k in (s["facts"].get("verdicts") or {})}
    unknown = _all_keys(layout) - L.LAYOUT_KEYS - tickers - verdicts
    assert not unknown, unknown
    assert not any(k.startswith("(unexpected key") for k in _all_keys(layout))


def test_an_unexpected_key_is_replaced_not_published(engine, monkeypatch) -> None:  # noqa: F811
    from analysis import desk_brief as B
    from tests.test_daily_layout import _readers

    def leaky_regime(engine_, prev_day, as_of):
        return B.Section("regime", "Regime", "ok", "fake", AS_OF - timedelta(hours=1), ("regime CALM",),
                         {"regime": "CALM", "obs_date": "2026-12-02", "password=testpass leakedtail": 1,
                          "testpass": {"obs_date": "x"}})

    monkeypatch.setattr(L, "regime_row", leaky_regime)
    layout = L.build_layout(engine, as_of=AS_OF, generated_at=NOW, readers=_readers(), session_day=TODAY,
                            code_version="abc1234")
    md, js = L.render_markdown(layout), json.dumps(layout, sort_keys=True)
    for published in (md, js):
        assert "testpass" not in published and "leakedtail" not in published
    facts = next(s for s in layout["sections"] if s["key"] == "regime")["facts"]
    assert facts["regime"] == "CALM"
    assert set(facts) == {"regime", "obs_date", "(unexpected key 1)", "(unexpected key 2)"}
    assert {"obs_date": "x"} in facts.values()                       # the value is kept (and redacted), the key is not


def test_data_keys_pass_only_where_keys_are_data_and_only_as_short_words() -> None:
    tree = {"sections": [
        {"key": "gex_levels", "title": "GEX", "facts": {"SPY": {"gamma_flip": 1.0}, "BRK.B": {},
                                                        "testpass9x": {}, "token=testpass": {}}},
        {"key": "yesterday", "title": "Yesterday", "facts": {"verdicts": {"correct": 2, "not scored yet": 1,
                                                                          "testpass9x": 1}}},
        {"key": "regime", "title": "Regime", "facts": {"SPY": 1}},      # not a data-keyed map: a ticker is refused
    ]}
    out = L._redact_tree(tree)
    gex, yest, regime = (s["facts"] for s in out["sections"])
    assert {"SPY", "BRK.B"} <= set(gex) and "testpass9x" not in gex and "token=testpass" not in gex
    assert gex["SPY"] == {"gamma_flip": 1.0}
    assert {"correct", "not scored yet"} <= set(yest["verdicts"]) and "testpass9x" not in yest["verdicts"]
    assert "SPY" not in regime
    assert not any("testpass" in k for k in _all_keys(out))
