"""Credential redaction for text that leaves the process.

Shared by ingestion logging (``ingestion/base.py``), Hermes health
reasons (``scripts/hermes_health.py``) and the daily layout
(``analysis/daily_layout.py``), which reach journald, alert emails, the
Hermes LLM prompt and the owner's vault. 2026-11-04: the Polygon key was
found in 60 grid-scheduler journal lines in 7 days via the retry wrapper's
``str(exc)``. 2026-12-03: a key word followed by a space and its value
("API key ...", "password ..."), bare JWTs and vendor-shaped keys were added.
"""

from __future__ import annotations

import re

# Query strings of any scheme are dropped whole (to whitespace or "#").
_URL_QUERY_RE = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://[^\s?#'\"<>]+)\?([^\s#'\"<>]*)")
# Userinfo of any scheme, greedy to the LAST "@" that is followed by a host,
# so passwords containing "@" or "/" are covered (over-redacts a path "@").
_URL_USERINFO_RE = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://)[^\s'\"<>]*@(?=[^\s@/'\"<>]+)")
# A quoted value, escape-aware: a backslash-escaped quote inside it (a JSON
# body '{"password": "a\"b c"}' quoted in an error, a Python repr) does not
# close it, so the whole value is taken. An unterminated value (a message cut
# at its length limit, a trailing backslash) runs to the end of the text. The
# _LINE forms also stop at a line break, which ends the value (it is redacted
# up to the break). A backslash escapes any character, a line break included:
# in the full forms "a\<LF>b" is one value, never cut short at the backslash.
_DQ = r'"(?:[^"\\]|\\[\s\S])*\\?(?:"|$)'
_SQ = r"'(?:[^'\\]|\\[\s\S])*\\?(?:'|$)"
_DQ_LINE = r'"(?:[^"\\\r\n]|\\[^\r\n])*\\?(?:"|$|(?=[\r\n]))'
_SQ_LINE = r"'(?:[^'\\\r\n]|\\[^\r\n])*\\?(?:'|$|(?=[\r\n]))"
# Authorization headers: everything to end of line / closing quote (an
# escaped quote does not close it).
_AUTH_HEADER_RE = re.compile(r"(?i)\b((?:proxy-)?authorization['\"]?\s*[:=]\s*['\"]?)(?:[^\r\n'\"\\]|\\[^\r\n])+\\?")
# Credential schemes outside a header (Bearer/Basic/Digest + value).
_AUTH_SCHEME_RE = re.compile(r"(?i)\b(bearer|basic|digest)\s+[A-Za-z0-9._~+/=-]{8,}")
# JSON Web Tokens.
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}")
# A 32+ char hex path segment is a key (NASA FIRMS /api/area/csv/<MAP_KEY>/).
_HEX_PATH_KEY_RE = re.compile(r"(?i)(/)[0-9a-f]{32,}(?=/|\b)")
# key=value, key: value, "key": "value", 'key'='value' -- the key may be
# quoted, and a quoted value is redacted whole (spaces included). An
# unterminated quote (pull_log truncates messages at 500 chars) is redacted
# to the end of the text.
_SECRET_ASSIGN_RE = re.compile(
    r"(?i)\b([a-z0-9_-]*(?:api[_-]?key|apikey|access[_-]?key|private[_-]?key|client[_-]?secret"
    r"|credential|token|secret|password|passwd|auth)[a-z0-9_-]*"
    # Separator: "=", a quoted key's colon ('"api_key": ...'), or a colon
    # followed by whitespace ("token: ..."). A bare colon is not one: the
    # rendered log location "api.auth:login:42" must stay readable.
    r"(?:\s*=\s*|['\"]\s*:\s*|:\s+))"
    r"(?:" + _DQ + "|" + _SQ + r"|[^\s,&'\"}]+)"
)

# Vendor-shaped keys that need no key word in front: AWS access key ids,
# OpenAI/Anthropic "sk-", Stripe, GitHub, Slack and Google API keys.
_VENDOR_KEY_RE = re.compile(
    r"\b(?:(?:AKIA|ASIA)[0-9A-Z]{16}"
    r"|sk-[A-Za-z0-9_-]{16,}"
    r"|[rsp]k_(?:live|test)_[A-Za-z0-9]{10,}"
    r"|gh[pousr]_[A-Za-z0-9]{20,}"
    r"|github_pat_[A-Za-z0-9_]{20,}"
    r"|xox[abposr]-[A-Za-z0-9-]{10,}"
    r"|AIza[0-9A-Za-z_-]{30,})"
)
# PEM private-key blocks, across lines; an unterminated block runs to the end.
_PEM_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\Z)", re.DOTALL)
# A key word, whitespace (optionally "is"/"was"), then a value written
# without "=" or ":" ("API key abc123", "password hunter2", 'token "a b"').
# The value counts only when it is quoted or mixes letters and digits in
# six or more characters, so prose stays readable: "token expired", "no API
# key configured", "max tokens 8192", "token refreshed at 2026-12-03T13:30Z",
# a path ("password file /etc/x") and a bare number are left alone.
_SECRET_SPACED_RE = re.compile(
    r"(?i)\b((?:api[ _-]?key|apikey|access[ _-]?key|secret[ _-]?key|private[ _-]?key|client[ _-]?secret"
    r"|(?:access|refresh|auth|bearer|api)[ _-]?token|token|secret|password|passwd|passphrase)"
    r"\s+(?:(?:is|was)\s+)?)"
    r"(?:" + _DQ_LINE + "|" + _SQ_LINE +
    r"|(?![/~.])(?!\d{4}-\d{2}-\d{2})(?=[^\s'\"<>,;)}\]]*[A-Za-z])(?=[^\s'\"<>,;)}\]]*\d)[^\s'\"<>,;)}\]]{6,})"
)


def _redact_query(m: re.Match[str]) -> str:
    """Keep each query parameter's name, mask every value (unknown names such
    as ``k=`` or ``sig=`` can carry keys too)."""
    parts = []
    for part in m.group(2).split("&"):
        if "=" in part:
            parts.append(part.split("=", 1)[0] + "=[REDACTED]")
        else:
            parts.append("[REDACTED]" if part else part)
    return m.group(1) + "?" + "&".join(parts)


def redact_secrets(reason: str | None) -> str | None:
    """Strip credentials from error text before it is logged or sent.

    Upstream errors embed request URLs (``?api_key=...``, Polygon's
    ``?apiKey=...``, FIRMS' key as a path segment) and occasionally
    ``token=...`` text. Drops URL query strings and userinfo entirely, masks
    long hex path segments, bearer tokens, JWTs, PEM private keys,
    vendor-shaped keys and key/token/secret/password values written with
    "=", ":" or a space. Non-string input is stringified; ``None`` stays ``None``.
    """
    if reason is None:
        return None
    # Callable replacements, not "\\1" templates: re parses templates via a
    # lazy import, which breaks logging wherever builtins.__import__ is
    # patched (and this runs inside the global log patcher).
    text_ = _URL_USERINFO_RE.sub(lambda m: m.group(1) + "[REDACTED]@", str(reason))
    text_ = _URL_QUERY_RE.sub(_redact_query, text_)
    text_ = _HEX_PATH_KEY_RE.sub(lambda m: m.group(1) + "[REDACTED]", text_)
    text_ = _PEM_RE.sub(lambda m: "[REDACTED-PRIVATE-KEY]", text_)
    text_ = _JWT_RE.sub(lambda m: "[REDACTED-JWT]", text_)
    text_ = _VENDOR_KEY_RE.sub(lambda m: "[REDACTED]", text_)
    text_ = _AUTH_HEADER_RE.sub(lambda m: m.group(1) + "[REDACTED]", text_)
    text_ = _AUTH_SCHEME_RE.sub(lambda m: m.group(1) + " [REDACTED]", text_)
    text_ = _SECRET_ASSIGN_RE.sub(lambda m: m.group(1) + "[REDACTED]", text_)
    return _SECRET_SPACED_RE.sub(lambda m: m.group(1) + "[REDACTED]", text_)
