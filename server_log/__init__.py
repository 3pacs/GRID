"""Server-side logging of sanitized errors.

This module provides three capabilities:

1. **Sanitizer** — scrubs secrets, tokens, and credentials from log messages
   before they leave the process.
2. **GitSink** — a loguru sink that appends ERROR+ messages to a JSONL file,
   which stays on the machine that wrote it.
3. **Inbox** — the server periodically pulls and reads operator commands from
   a git-tracked inbox file, enabling two-way communication with no SSH/VPN.

All files live under ``<repo_root>/.server-logs/``.
"""
