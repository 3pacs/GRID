# claude/setup-agents-gemini-reader-20261222

- 2026-12-22 (Claude, for Anik): Gemini (agy) reader spec for `intelligence/setup_agents/runner.py`.
  - Why: under the shared service account's agy settings, headless agy read a file outside its workspace and ran a shell command with no approval (canary test). Anik chose a separate unprivileged user for it.
  - Host side (done, outside this repo):
    - an unprivileged reader user;
    - a root-owned pinned agy binary and a fixed-argv wrapper (empty workspace, internal 170 s limit);
    - a sudo rule for that wrapper only;
    - root-owned deny-by-default agy settings: strict tool permission, no non-workspace access, all tools disabled, deny rules for commands, file reads and writes, URLs and MCP.
  - Code: the prompt goes on stdin as one stream-json user event. Answers from any session whose permission mode is not `strict` are discarded. Limits are read only from the CLI's error field.
  - Gemini stays `enabled=False`.
  - Verified: 62 setup-agent tests pass locally; the host wrapper runs and stops at "authentication required".
  - Left:
    - Anik signs the reader user in;
    - re-run the canary tests (read a file outside the workspace; run a command) and expect both blocked;
    - if both are blocked, flip `enabled=True`, push, review, merge.
