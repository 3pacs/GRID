# Setup-hunting agents — candidate format and paced runner (phase 0)

Code: `intelligence/setup_agents/`. Tests: `tests/test_setup_agents_candidate.py`, `tests/test_setup_agents_runner.py`.
Nothing here schedules itself, places an order, or touches a service.

## The plan in one paragraph

The owner's plan (2026-12-22) runs agents around the clock that find setups in two lanes. The
**live** lane looks for instances of known playbook cards right now. The **research** lane looks for
new setups, written as levers. They run on the owner's subscriptions, not per-token API keys:

| agent | model and plan | job |
|---|---|---|
| Hermes | local GPUs | bulk card drafts |
| Gemini | Gemini CLI on the owner's plan | long-document lever reading |
| Haiku | Claude Code CLI | gate and critic |
| Luna | `gpt-5.6-luna` through the Codex CLI | builder |

Every candidate becomes a paper trade (`trading/paper_engine.py`) plus a text or a digest line, and
is graded later.

## `setup-candidate/1` (`candidate.py`)

One JSON object per setup. `validate()` lists every problem; `parse()` raises on any.

- `lane` is `live` or `research`. A live candidate needs `card_id`; a live long or short also needs
  `invalidation`.
- A research candidate needs a full `lever`: `forced_party`, `forced_incentive`, `other_side`,
  `other_incentive` and `state_effect`.
- A research candidate also needs `search_count` (`{family, tried}`), so the amount of searching
  behind it stays visible.
- `decision_ts` and each `inputs[].as_of_ts` are ISO-8601 instants with an offset. An input known
  after the decision is refused ("what did we know when we decided").
- NaN, infinity and unknown keys are refused.
- `gate` (`pending` / `pass` / `reject`) is outside the identity. `candidate_id` is the sha256 of
  the canonical body.

## Runner (`runner.py`)

`run(agent, prompt, task=..., data_dir=...)` sends one prompt through one CLI, if the kill switch
and pacing allow it.

- **Pacing per agent.**
  - `min_interval_s` between calls;
  - `max_calls` per rolling `window_s`;
  - after a usage-limit answer, a backoff of `backoff_s` that doubles per consecutive limited call,
    up to `max_backoff_s`.

  All of it is derived from the ledger, so a restart cannot reset it. The default caps are starting
  points; the phase-0 soak replaces them with measured ones.
- **Kill switch:** a file `STOP` in the data dir stops every agent, and `STOP.<agent>` stops one.
- **Ledger:** `runs.jsonl`, schema `setup-agent-run/1`. One fsynced line per call that reached the
  CLI. It holds hashes and lengths of the prompt and answer, never their text.
- **Safety:** list argv, no shell, prompt on stdin, a throwaway working directory. Haiku runs with
  `--tools ""`; Codex runs in a read-only sandbox. A per-agent `flock` stops two processes from
  calling one agent at once.

Soak commands:

```bash
python -m intelligence.setup_agents probe --agent haiku --data-dir <dir>
python -m intelligence.setup_agents usage --data-dir <dir> --hours 24
```

## Not built yet

The live scanner over the playbook cards, the Gemini lever reader, the routing to
`paper_engine` / texts / digest, and the scheduler units. Installing the units is the owner's step.
The Gemini argv is unconfirmed until the Gemini CLI is installed and logged in on the host.
