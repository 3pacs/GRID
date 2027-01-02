# 2026-12-30 — Setup agents: frontier models reason, Haiku runs errands

- Agent: Claude. Branch `claude/frontier-reasoner-20261230`, base origin/main e244a8a7d.
- Why: the owner's rule of 2026-12-29: Haiku does runner work, frontier models do the reasoning, and
  reasoning that works is written as code.
- Changed:
  - every agent has a role; `runner` is the default and only Opus is a `reasoner`;
  - `run(role=...)` and `ask --role` refuse an agent whose role does not fit, before any call;
  - `opus` (`claude-opus-5-6`, high effort) runs through the same locked-down CLI call as Haiku;
  - a Claude answer counts only if the CLI's usage report names the model that was asked for; for a
    reasoner, that model must also have written output tokens and no other model may have.
- Not changed: callers that pass no role are not checked; Luna stays refused; nothing schedules itself.
- Verified: runner and candidate tests; on the host, Opus answered a made-up selector question in 8 s and
  the usage report named it.
- Left: the caller outside this repository moves to `--agent opus --role reasoner`; after that,
  `ask` can require `--role`.
