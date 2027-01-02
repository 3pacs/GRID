# Setup-hunting agents — candidate format and paced runner (phase 0)

Code: `intelligence/setup_agents/`. Tests: `tests/test_setup_agents_candidate.py`, `tests/test_setup_agents_runner.py`,
`tests/test_setup_agents_night.py`.
Nothing here schedules itself, places an order, or touches a service.

## The plan in one paragraph

The owner's plan (2026-12-22) runs agents around the clock that find setups in two lanes. The
**live** lane looks for instances of known playbook cards right now. The **research** lane looks for
new setups, written as levers. They run on the owner's subscriptions, not per-token API keys:

| agent | model and plan | role | job |
|---|---|---|---|
| Hermes | local GPUs | runner | bulk card drafts |
| Gemini | Antigravity CLI (`agy`) on the owner's plan, as its own locked-down user | runner | long-document reading: pull out who must trade, when and how much |
| Haiku | Claude Code CLI | runner | fetch, look up, format, check that a draft is complete, route |
| Luna | `gpt-5.6-luna` through the Codex CLI | runner | builder |
| Opus | Claude Code CLI | **reasoner** | judge a setup, critique a lever, pick a play |

### Runners, reasoners and code (the owner's rule, 2026-12-29)

- **Runners do the legwork.** They gather, format and draft. They do not decide.
- **Frontier models reason.** A caller whose job is a judgement passes `role="reasoner"` (`ask --role
  reasoner`), and a runner is refused before any call. A new agent is a runner unless its spec says otherwise.
  A caller that names no role is not checked, so a review of a new caller asks which role its job needs.
  Once every caller names one, `ask` will require it.
- **Reasoning that works becomes code.** A reason is worth keeping only as a rule that can be checked
  without a model: which play, for or against, under which measurable conditions. Code tries that rule on
  past days whose results were already read, then scores it on days after it was written. One that holds up
  on both is proposed as a change to the coded rules, by pull request.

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
- `decision_ts` and each `inputs[].as_of_ts` are ISO-8601 instants with an offset, and each input
  carries `ref`, an exact version reference. An input known after the decision is refused ("what
  did we know when we decided").
- Every long or short needs `invalidation`, because it becomes a paper trade.
- Those times are the agent's claims. `parse(record, received_ts=...)` adds the system's receipt
  stamp, once, when the candidate first arrives. A decision later than its receipt is refused.
- NaN, infinity, non-JSON values and unknown keys (nested ones too) are refused.
- `gate` (`pending` / `pass` / `reject`) and `received_ts` are outside the identity.
- `candidate_id` is the sha256 of the canonical body. Timestamps are normalised to UTC before
  hashing, and a missing `cited_flags` hashes as `[]`.

## Runner (`runner.py`)

`run(agent, prompt, task=..., data_dir=...)` sends one prompt through one CLI, if the kill switch
and pacing allow it.

- **Pacing per agent.**
  - `min_interval_s` from the end of one call to the start of the next;
  - `max_calls` per rolling `window_s`;
  - after a usage-limit answer, a backoff of `backoff_s` that doubles per consecutive limited call,
    up to `max_backoff_s`.

  All of it is derived from the ledger, so a restart cannot reset it. The default caps are starting
  points; the phase-0 soak replaces them with measured ones.
- **Kill switch:** a file `STOP` in the data dir stops every agent, and `STOP.<agent>` stops one.
- **Ledger:** `runs.jsonl`, schema `setup-agent-run/1`. Each call that reaches a CLI gets two
  fsynced rows:
  - a `started` row before the call. It counts for pacing, so a crash mid-call cannot reset the
    pace;
  - an outcome row after it: `ok`, `limited`, `timeout`, `deadline`, `interrupted` or `failed`.

  Reasons are classified, for example `exit 2`, `limit:usage limit` or `timeout`. The ledger
  holds hashes and lengths, never prompt, answer or stderr text. Consecutive `limited` or
  `timeout` outcomes back off.
- **Background calls:** `run(..., background=True)` is for a caller that must not get in anyone's way. Its calls count
  toward the interval and the window, but a failed one never makes a later caller wait longer. A process that still
  runs an older `runner.py` does not know the mark, so every caller of a shared data directory must be on this version
  before anything makes background calls.
- **Safety:**
  - list argv, no shell, prompt on stdin, a throwaway working directory;
  - Haiku and Opus run with `--safe-mode --tools ""`, so no user hooks, CLAUDE.md, plugins or MCP load;
  - their answer counts only if the CLI's own usage report names the model that was asked for. Another
    model's answer is `failed` (`another model answered`);
  - Codex runs in a read-only sandbox;
  - a usage limit is never inferred from the model's own words. Haiku's structured JSON result
    decides (`is_error`, `api_error_status` 429). For other CLIs, only a failed call's stderr is
    matched, with the prompt's own text removed first, since a CLI may echo it;
  - a per-agent `flock` stops two processes from calling one agent at once;
  - the child gets only `ENV_ALLOWLIST`, so no API key, database credential or token reaches it
    (an inherited `ANTHROPIC_API_KEY` would also move Claude off the subscription). The one
    exception is the spec's own `env_passthrough`: Haiku and Opus get `CLAUDE_CODE_OAUTH_TOKEN`, the
    unattended sign-in from `claude setup-token`;
  - that token can sit in `~/.config/grid-setup-agents/claude-oauth-token`, so cron needs no token in
    its own environment. Only the Claude CLI's child gets it. The file must be a regular file of the same
    user, mode 600, holding one token; otherwise the call fails with the reason and the CLI is not
    started. A variable that is already set wins over the file;
  - the child runs in its own process group, which is killed as a group on timeout or on a stop signal.
- **Sign-in:** a refused or expired login is recorded as `sign-in expired or refused`, not as a
  usage limit. The next call waits 5 minutes, never longer, so that it works soon after the owner
  signs in.
- **One data directory per host.** Every caller on a host passes the same `--data-dir`. Another
  directory has its own ledger, lock and `STOP` file, so it would split the pacing and escape the
  kill switch.
- **Haiku, Opus and Gemini are enabled; Luna is refused.** Haiku and Opus are paced apart but share one
  plan with the owner's own sessions, so Opus is capped at 30 calls in 5 hours.
  - Gemini (`agy`) has no flag that turns tools off, and under a shared account's settings it read
    files and ran commands with no approval. So it runs as its own unprivileged user through a
    fixed root-owned wrapper (`sudo -n -u agyreader /opt/agy/agy-reader`):
    - an empty workspace, a root-owned pinned binary, and an internal 170 s limit (the runner
      cannot signal the other user's processes);
    - root-owned settings: strict tool permission, no access outside the workspace, deny rules for
      commands, file reads and writes, URLs and MCP;
    - a root-owned `PreToolUse` hook that denies every tool call;
    - the prompt on stdin as one stream-json `user` event.

    The runner discards an answer from any session whose `init.permission_mode` is not `strict`,
    and reads limits only from the CLI's `error` field. Host canary test 2026-12-23: file read,
    command, web search and file write were all denied, and a planted file never came back.
  - Luna is refused until it runs with no shell or file tools, or as its own user whose HOME holds
    only the CLI's auth. Codex's read-only sandbox can still read local secrets and repeat them in
    an answer. Luna's builder work runs in its own Codex panes.
- **Timeouts:** after the kill, the drain is bounded at 5 s even when a descendant escaped the
  process group. A child that outlives its kill is left behind and backs the agent off.

Code outside this repository uses the same runner through its command line. The prompt goes on
stdin, and one JSON object with `status`, `reason`, `model` and `answer` comes back:

```bash
python -m intelligence.setup_agents ask --agent opus --role reasoner --task <name> --data-dir <dir> --timeout-s 240 < prompt.txt
```

- Exit 0 means `ok`; 1 means any other status. Only a wrong command line (exit 2) and a stop signal
  (128 + the signal) print nothing.
- `--timeout-s` can only shorten the agent's own limit. A call it cuts off is `deadline`, which does
  not back the agent off for other callers, except that three in a row, each at least 30 s
  long and with no answer between them, count as one timeout. Gemini refuses it: its child belongs to another user, so
  this process cannot end it early.
- SIGTERM, SIGINT, SIGHUP and SIGQUIT end the CLI and leave an `interrupted` row. SIGKILL cannot be
  caught and leaves the CLI running, so use `--timeout-s` rather than killing the runner. A program that calls `run()` itself gets this
  only after `install_stop_handlers()`.

Soak commands:

```bash
python -m intelligence.setup_agents probe --agent haiku --data-dir <dir>
python -m intelligence.setup_agents probe --agent gemini --data-dir <dir>
agy usage   # Gemini's own weekly and 5-hour quota, for setting the pacing caps
python -m intelligence.setup_agents usage --data-dir <dir> --hours 24
```

## Not built yet

The live scanner over the playbook cards, the Gemini lever reader's prompts and parsing, the
routing to `paper_engine` / texts / digest, and the scheduler units. Installing the units is the
owner's step.

## Night research run (`night.py`, `night_sources.py`)

One run reads public sources GRID already holds and leaves a short list of forced trades. Paper only: it reads no
price and no outcome, trades nothing and sends no text. Nothing here schedules it.

```bash
python -m intelligence.setup_agents.night run --data-dir <dir> --raw-dir <8-K collector>/raw [--post]
python -m intelligence.setup_agents.night resume --data-dir <dir>     # after a pause
```

| step | who | what it may do | what code checks |
|---|---|---|---|
| sources | code | picks 8-Ks by keyword, index and buyback headlines, and coins whose funding is extreme against their own 90 days | GRID had the version by the cutoff; a filing's text hashes to its `body_sha256` |
| read | Gemini | who trades, which side, what, how much, when, with a quote | the quote and the instrument are in the text, whole words only; the page shows the source's whole sentence, so a missing "not" comes back; a name that any company could use ("Senior Notes due 2029") is refused; every figure and day of a month in Gemini's sentence is in the text, by value ("$1 billion" is "$1.0 billion", not "$1 million"), and half a figure at a cut does not count; a party, size or date that is not there word for word counts as not stated |
| look up | Haiku | names recorded findings that tested the same trade | a closed `NOT_CONFIRMED` or `FAILED_BAR` stops the idea; an id that is not on the list is shown as such, never as "nothing recorded" |
| judge | Opus | is somebody forced, and is the trade still ahead | a kept idea must be a valid `setup-candidate/1` with all five lever fields; a ticker or a figure that is not the source's is pointed out; the rest of its reasoning is printed under the words "which no code has checked" |
| report | code | short list, what was not kept and why, what was not read | |

- **Ledger:** `<dir>/night/ledger.jsonl`, schema `setup-night/1`, append-only. Every source, event, lookup and verdict
  is written as it happens, and the rows of one answer go to disk together or not at all. What code can decide
  (repeats, tested before, too old) it decides from the ledger alone, so a run that stopped anywhere is put right by
  the next one.
- **Nothing is lost quietly.** What was in a call without an answer is sent again on a later night, after the others
  and in ever smaller groups, so a bad item soon stands alone. An idea waits up to 7 days and is then closed on the
  page as never judged. A run looks back at least `--days`, and further to the last look that read every feed and to
  the oldest source nobody has read yet, at most 60 days. What falls out of that unread is named. Each run has its own
  page; one that did not arrive is sent again by a later run with `--post`, after that night's own page and at most
  five a night. A dead feed, a skipped agent, unread filings and anything left over are named.
- **Normal trading:** before Opus judges, code looks up how much the instrument trades on a normal day
  (`night_volume.py`). Stocks: close times volume, the middle of the last 20 sessions, from Tiingo or else Yahoo, never
  mixed; an estimate, not the money that changed hands. Stocks that neither carries: FINRA's count of trades made off
  the exchanges, named as only a part of the market, and not given when the count has just collapsed, as after a
  reverse split. Coins: dollars on Binance alone where stored, and the positions open on Hyperliquid. Data older than 6
  days, fewer than 10 days, a name without a ticker, a source that names a market abroad (by exchange, city or an
  ending such as `.TO`) or an unknown one before the ticker, or letters that could be a coin or a share are "not known"
  with the reason. For a buyback, an index change or a margin call whose whole size reads as one plain amount ("$250M",
  "5 million shares"), code adds how many normal days that is; "up to", yearly amounts, debts, the dollars of a margin
  call and a closing fund's assets get no such number. Opus, the page and the verdict row (`normal`) get the same line.
  Only what GRID had at the start of the run counts. Known limit: rarer ways to write a listing abroad, such as "(CCO
  CN)" or "(NYSE, TSX: CCO)", can still read as the US ticker.
- **Size on record:** a filing that says a fund will close does not say what it holds. For these, code looks up the
  filer's net assets in the SEC's free company figures (`night_size.py`, through the reader in
  `ingestion/altdata/sec_xbrl_financials.py`), and for a coin sets them against normal trading. The line names the day
  the number was true and the report it is from. It is "not known" when it is older than 200 days or under $1 million
  (a fund that has only just started), when a newer report gives no newer figure, and for more than one filer. It is
  the filer's figure, after debts and for all its funds together, so the line names the filer: it is the size of the
  sale only when the filer is the fund that closes. Opus, the page and the verdict row (`size_on_record`) get the same
  line. Index changes, spin-offs and note redemptions have no such lookup yet. The excerpt that Gemini reads also takes
  in up to six passages with large dollar or share amounts, the nearest to the announcement first.
- **The same trade** is the same ticker, side and kind within 30 days; for a name that is not a ticker, also the same
  filer. Evidence that any earlier idea for that trade already had is closed as a repeat. New evidence is judged on its
  own, with the earlier verdict shown to Opus and on the page: another size or date, also when one of them is not
  stated; another day of funding; or, after a rejection, a new 8-K in other words, because a plan may be signed now. A
  headline in other words with the same size and date stays a repeat. The first idea for each trade is judged before
  second looks, and of a coin's funding only the newest waiting day is judged.
- **Pause:** after 20 trades rejected or already tested since the last night that kept one, no model is called until
  `resume`. A trade counts once, however often it comes back. Repeats and crowded coins do not count. 20 is a starting
  number, and a quiet month will reach it: in two trials on the same twelve days, 24 and 12 ideas were rejected and
  none was kept.
- **Opus's limit is shared** with the live trader and the afternoon pick, so no Opus call starts on weekdays from 13:00
  to 21:45 UTC, or so close before that it could still be going then (`--any-hour` lifts this). Every call of the night
  is a background call, so its failures never lengthen the trader's wait. A run makes at most two Opus calls.
- **Outside text is data.** It goes to a model between random markers, no model has tools, and the report strips links
  and markup from everything a model or a source wrote. A source's own link is shown only if it is a plain web address.
- **Exit codes:** 0 done, 1 a crash or a full disk, 3 a page was not delivered (`--post` files it through
  `agent-report`), 4 the run broke off and its page says so, 5 another run is going. A scheduler must give it a `PATH`
  that holds the model CLIs and `agent-report`.
- **Settled reasoning is in the filter.** Share sales a company chooses, normal buyback programs, fixed-price offers
  and delistings are not read: Opus turned each of them down for the same reason every time. Add a kind there when its
  rejections repeat.
- **Limits:** the filter reads an 8-K's main document, not its exhibits, so a trade that only a press release mentions
  is missed. Gemini's one-sentence summary is checked for its figures only; the quote beside it is the source's own
  words. The findings catalogue is as new as its last load. `--max-minutes` covers the model calls, not the reading of
  the files before them. Few filings state a size, and no step yet tells Opus how much the instrument normally trades,
  so many ideas fail on size. A kept idea is a question to measure, not evidence.
