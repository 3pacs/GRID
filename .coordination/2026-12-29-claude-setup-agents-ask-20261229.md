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
- Red team at 1f161e50 (ACCEPT_WITH_NOTES) and a second source review, fixed in the next commit:
  - a caller's own deadline is `deadline` and backs nobody off; Gemini refuses one it cannot keep;
  - every stop signal ends the CLI and leaves an `interrupted` row; a second signal changes nothing;
  - `ask` prints one JSON object for bad input and a bad data directory too;
  - sign-in text is read before limit text, a 403 needs sign-in text, and a dead login waits 5 minutes
    flat without clearing an earlier limit backoff;
  - the child's PATH includes the directory the CLI was found in; relative PATH entries are ignored;
  - tests for each guarantee the reviewer could break without a failing test.
- Recheck at 109cb24e (accepted with eight notes), all taken: repeated deadlines back off, a named usage cap wins over
  "run /login", every stop leaves an outcome row, an escaped descendant is not a clean stop, a refused token file keeps
  an earlier backoff, and the untested guarantees have tests.
- Second recheck at 06ed6303 (accepted with four notes), all taken: a failed outcome write keeps the answer, a stop during
  the first moment of a call is clean, deadlines under 30 s are no sign of a hang, one more limit wording.
