# The idea queue of the intraday module factory

`docs/research/module-factory-queue.json` is the file the intraday module factory (`analysis/module_factory.py`) takes
its next run from. `analysis/module_factory_queue.py` reads it. It is the same arrangement the cross-section factory
has (`docs/reference/CROSS_SECTION_FACTORY.md`, "The queue of published effects").

## Why it exists

Until now each factory run was a run file written and launched by hand. Every feature class has been ranked once, and
then nothing ran. The queue makes the search continuous: an idea is added by a reviewed change, and a scheduled job
runs the next one. Nobody has to remember to launch it, and nothing is searched that was not written down first.

## An entry

| Field | Meaning |
|---|---|
| `id`, `version` | The run id is `mfq-<id>-v<version>`. A changed entry is a new version, never an edit. |
| `status` | `queued`, `blocked` (with `blocked_reason`) or `retired` (with `retired_reason`). |
| `idea` | What might pay and why, in a sentence. |
| `source` | Where the idea came from: a coverage gap, a paper, an observation. |
| `differs_from` | How it differs from the runs already on the ledger. |
| run file terms | Any term of the factory's run file (`features`, `z_thresholds`, `decision_times`, `horizons`, ...). The queue's `defaults` fill in the rest. |

The reader refuses a file with an unknown key, a missing sentence, a repeated `(id, version)`, or a queued entry whose
run file the factory itself would refuse. The development window and the refusal of older (holdout) days are therefore
the factory's own checks, not a second copy.

## One look per entry

`run` takes the first `queued` entry whose run id the ledger has not declared. A declared run is never run again,
whether it ended in a result or was abandoned, so a failing entry cannot loop: fix it and give it a new version.

## What a run means

A run is a ranking on the development days under its own max-T bar. A selected module is a candidate for the
pre-screen and a live slot. It is not a finding, and nothing here registers, promotes or trades anything. Each run adds
its modules to the ledger's running count of everything declared, which is the record of how wide the search has been.
The wider the search, the less a single selected module means on its own; the forward test is the evidence.

Do not run a real queue entry against the staged data on a scratch ledger "to try it". That is the same look taken
off the record. Rehearse with the synthetic data the tests build.

## Commands

```bash
python -m analysis.module_factory_queue status [--ledger L.jsonl --anchor A.jsonl]
python -m analysis.module_factory_queue run --data-dir DIR --ledger L.jsonl --anchor A.jsonl --out-root ROOT
```

`run` prints one JSON line. Exit 0: a run was recorded, or nothing is queued (`"idle": true`). Exit 2: refused before
anything was declared.

An entry that names `oi_archive_sha256` or `macro_sha256` runs only when `--oi-archive` or `--macro` passes the frozen
file. Until that file is staged, mark the entry `blocked` so it does not hold the queue.

## Scheduling it

`scripts/module_factory_queue_nightly.sh` is the entry point for a scheduler. One call runs at most one entry. It takes
every path from the environment and has no defaults, holds a lock, prints and optionally logs one line, and can call a
notifier after a recorded run or a refusal. Installing a schedule for it is a host change and is decided separately;
merging this file schedules nothing.

## Two features at once

An entry may name `pairs`: `[feature, feature]` from its own `features`. A pair module fires only when both
features' rules hold at the same decision (`analysis/module_factory.py`, "Two-feature modules"). With
`"singles": false` the entry tests its pairs only, which is the usual case when the features were already ranked
alone. Two rules hold together far less often than one: use `pair_z_thresholds` of about 0.5, and avoid pairs with
rare event flags, which cannot reach `min_n` on the development days.

A selected pair is research-only for now. The pre-screen and the live slot family grade one-feature modules; a pair
needs a live family of its own before it can be tested forward.

## Adding an idea

Add an entry at the end of the queue in a pull request. Say the idea, its source and how it differs from earlier runs.
`python -m analysis.module_factory_queue status` shows how many modules it declares. Keep entries small enough that the
bar of one run means something: a few thousand modules, one question.
