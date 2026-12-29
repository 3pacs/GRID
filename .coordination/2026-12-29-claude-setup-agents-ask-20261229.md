# 2026-12-29 — Setup-agent runner: `ask` command, sign-in token file, clearer sign-in error

- Agent: Claude (precision). Branch `claude/setup-agents-ask-20261229`, base origin/main dc62c6b49.
- Changed:
  - `python -m intelligence.setup_agents ask`: one paced, ledgered call with the prompt on stdin, for
    callers outside this repository. `--timeout-s` gives a caller with a deadline a shorter limit.
  - Haiku's sign-in token may sit in a private file under the user's config directory; only the Haiku
    child gets it. A file that is open to others, linked, or malformed is refused before any call.
  - An expired login is recorded as `sign-in expired or refused` (it read `cli error success`).
  - The CLI is also looked up in `~/.local/bin`, which cron's PATH lacks.
  - Reviewers' leftovers from #1872 and #1880: the interval counts from the end of a call; a child that
    outlives its kill is not waited for; a stop signal kills the child's group; the `unsafe agent
    config` reason is capped.
- Not changed: Luna stays refused, nothing schedules itself, no caps moved.
- Left: the owner's sign-in on the host, then a Haiku probe there.
