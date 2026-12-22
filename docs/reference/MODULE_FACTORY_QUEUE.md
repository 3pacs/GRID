# The idea queue of the intraday module factory

`docs/research/module-factory-queue.json` is the file the intraday module factory (`analysis/module_factory.py`) takes
its next run from. `analysis/module_factory_queue.py` reads it. It is the same arrangement the cross-section factory
has (`docs/reference/CROSS_SECTION_FACTORY.md`, "The queue of published effects").

## Why it exists

Until now each factory run was a run file written and launched by hand. Every feature class has been ranked once, and
then nothing ran. The queue makes the search continuous: an idea is added by a reviewed change, and a scheduled job
runs the next one. Nothing is searched that was not written down and reviewed first.

## An entry

| Field | Meaning |
|---|---|
| `id`, `version` | The run id is `mfq-<id>-v<version>`. A changed entry is a new version, never an edit. |
| `status` | `queued`, `blocked` (with `blocked_reason`) or `retired` (with `retired_reason`). |
| `part_of` | Optional: the id of the larger entry this one was split from. |
| `overlaps` | Required when `queued`: the run ids of every earlier run that judged any of this entry's features in any of its windows. `[]` if none. |
| `idea` | What might pay and why, in a sentence. |
| `source` | Where the idea came from: a coverage gap, a paper, an observation. |
| `differs_from` | How it differs from the runs already on the ledger. |
| run file terms | Any term of the factory's run file (`features`, `z_thresholds`, `decision_times`, `horizons`, ...). The queue's `defaults` fill in the rest. |

The reader refuses a file with an unknown key, a missing sentence, a repeated `(id, version)`, or a queued entry whose
run file the factory itself would refuse. The development window and the refusal of older (holdout) days are therefore
the factory's own checks, not a second copy.

## Bounds, and what the search has cost

The file's `batch` states how many entries may be `queued` at once and how many modules a queued entry may hold. The
reader refuses a file beyond its own bounds. The bounds are one entry and 64 modules: one small, stated question at
a time. A larger idea stays `blocked` until it is split into such questions; a part names the entry it came from in
`part_of`.

Splitting does not shrink the search. `search` in every status and result line counts the modules of every entry of
the file, whatever its status, and everything the ledger ever declared. A part and the entry it was split from are
both counted.

## Overlap with earlier runs

`run` works out, from the declarations on the ledger, which earlier runs judged any of the entry's features in any of
its windows (a hold to the close and a timed hold that ends at 16:00 are the same window). It refuses the entry when
that list and the entry's `overlaps` differ. `status` with a ledger shows the list for each entry not yet run.

Naming the overlap is a record, not a correction. The max-T bar covers the modules of one run. A candidate reached
after several overlapping runs has had several looks, and nothing in this file adjusts for that.

## One look per entry

`run` takes the first `queued` entry whose run id the ledger has not declared. A declared run is never run again,
whether it ended in a result or was abandoned. A changed entry is a new version.

## What a run means

A run is a ranking on the development days under that run's own max-T bar. The bar covers one run; it is not evidence
across the queue. A selected module is a candidate for the pre-screen and the separate forward test. It is not a
finding, and nothing here registers, promotes or trades anything.

Do not run a real queue entry against the staged data on a scratch ledger "to try it". That is the same look taken
off the record. Rehearse with the synthetic data the tests build.

## One writer per ledger

`run` takes the ledger's lock before it opens the ledger and keeps it until the run has its result or abandonment on
the ledger (`analysis/ledger_lock.py`: an exclusive lock on `<ledger file>.lock`). A second `run` on the same ledger
is refused with exit 75 and declares nothing, whatever out root it uses. The factory's own commands that may append
(`module_factory` run, verdicts, pre-screen; `cross_section_factory` run; `cross_section_queue` run) take the same
lock. Code that calls the ledger's Python API directly has to take it too.

## Nothing repeats

`run` ends in one of three ways.

| Ending | Exit | What happens next |
|---|---|---|
| A result on the ledger, or nothing queued | 0 | The next call takes the next entry. |
| Configuration: no ledger file, or the queue file is not the one whose sha256 was named | 78 | Nothing was run or written. Fix the configuration. |
| Anything else | 2 | A hold is written. Every later call says `"repeat": true` and does nothing. |

"Anything else" is a queue file or staged manifest that cannot be read or parsed, a refusal before the declaration (a
missing side input, a bad staged manifest, a leftover run folder), a run the factory abandoned, or a run the ledger
shows declared with no result because its process stopped.
The hold is `<ledger file>.queue-hold.json`. It records the ledger, the entry and version, the sha256 of the reviewed
queue file and of the staged manifest, and the reason; its fingerprint is the hash of those.

A hold is never lifted by a changed input. A person reads it and then:

```bash
python -m analysis.module_factory_queue status --ledger L.jsonl --anchor A.jsonl          # shows the hold
python -m analysis.module_factory_queue close-open --ledger L.jsonl --anchor A.jsonl --run-id ID --reason "why"
python -m analysis.module_factory_queue release --ledger L.jsonl --fingerprint FIRST-12-OR-MORE
```

`close-open` is needed only for a run left open: it records that run's abandonment, for exactly the run named.
`release` renames the hold file, so the record is kept. If the cause is still there, the next call writes a new hold.

## Commands

```bash
python -m analysis.module_factory_queue status [--ledger L.jsonl --anchor A.jsonl]
python -m analysis.module_factory_queue run --queue-sha256 HEX --data-manifest-sha256 HEX --code-sha256 HEX --data-dir DIR --ledger L.jsonl --anchor A.jsonl --out-root ROOT [--ledger-head-sha256 HEX]
```

`status` prints the file's sha256, its bounds, every entry with its module count, the search count and the hold.
`run` prints one JSON line.

An entry that names `oi_archive_sha256` or `macro_sha256` runs only when `--oi-archive` or `--macro` passes the frozen
file. Until that file is staged, the entry is `blocked`.

One side file is reviewed for a queued entry: the frozen `factory-macro/1` snapshot with sha256 `7348dce4…ecae2`, the
one the macro run on the ledger declared, and of its series only the VIX close. The review checked the file's bytes,
its dates against the staged SPY sessions, and its timing at 15:00: under the factory's publication rule the reading
used is normally the close of two sessions back and never the same day's. The same series from the staged FRED copy
agrees on every date, which shows consistency and is not a second source. Any other side file, and any other series
of this one, keeps its entry `blocked` until it has its own review; the real file's test holds that line. A run of
such an entry passes the file with `--macro` (`FACTORY_MACRO`), and a pinned run checks and reads its own private
copy of it.

## One read of the queue

`run` takes the ledger's lock first. Under it, it reads the queue file once. Those bytes are hashed against the
sha256 the caller named, parsed, and run: the chosen entry's run file is built from them and handed to the factory
directly. The queue's path is not opened a second time, and the `<run id>.run.json` written to the out root is a
record, not an input (a different file already at that name is refused before any declaration). A queue file replaced
after the read changes nothing in that call; the next call sees a file whose hash no longer matches and refuses.

## What a run is pinned to

A run names what it was approved with, and `run` compares each under the ledger's lock before the ledger is written.
A mismatch is a configuration refusal (exit 78): nothing is declared, no hold is written, the ledger and anchor
files are byte-for-byte unchanged.

| Pin | What it fixes | Required |
|---|---|---|
| `--queue-sha256` | the queue file: which ideas, in which order | always |
| `--data-manifest-sha256` | the stage: the `MANIFEST.json` of the data folder | always |
| `--code-sha256` | the factory code: one digest over the source file of every module the process loaded from this tree | always |
| `--ledger-head-sha256` | the exact ledger state: the hash of its last record | a one-time run |

The stage is checked twice, and then it is copied. `run` compares the manifest's hash to the pin, and the factory,
reading the manifest itself, compares again. The factory then copies the staged files the run needs, and any side
input passed, into a private folder beside the run's output (mode 0700, a new random name), checks the copies against
their hashes, and reads the copies and nothing else. All of that happens before the declaration. So:

- a folder swapped for another valid stage, or a staged file changed under an untouched manifest, is refused with
  nothing on the ledger;
- a staged file changed while it is being copied is refused the same way;
- a staged file changed after the check changes nothing: the run reads its own checked copy.

The ledger's lock does not protect the stage, which is why the run does not read it in place. The private folder is
removed when the run ends, whatever the ending. The copy costs the size of the files read, once per run.

`status` prints the interpreter it ran under and the pins of the tree it is run from: `queue_sha256`, `code_sha256` with the list of files behind it,
and, given `--data-dir` and `--ledger`, `data_manifest_sha256` (after checking the staged files) and
`ledger_head_sha256`. Read them from the exact tree that will run. A different release of this repository has a
different code digest whenever any of those files changed, and the same queue file under it is refused.

The ledger-head pin makes a run one-time: once the run is recorded the head has moved, and the same command is
refused. A standing schedule cannot use it.

## Scheduling it

`scripts/module_factory_queue_nightly.sh` is the entry point for a scheduler or for one run by hand. One call runs at
most one entry. It takes every path and pin from the environment and has no defaults. `FACTORY_QUEUE_SHA256`,
`FACTORY_DATA_MANIFEST_SHA256` and `FACTORY_CODE_SHA256` are required, so a merged change to the queue or to the
factory code, or a restaged data folder, does nothing until the caller's own pins are changed to match.
`FACTORY_LEDGER_HEAD_SHA256` is for a one-time run. The script prints and optionally logs one line.

Its notifier is called for a recorded run, a new hold, a configuration refusal or a failure, and never twice running
for the same line. It receives a receipt of the run id and the ending (`recorded`, `held`, `configuration refused`,
`failed`) and nothing from the result: counts, selections and thresholds stay in the out root on the host.

Installing a schedule is a host change and is decided separately; merging this file schedules nothing. A first run of
a new kind is made once by hand, from a release directory named by its commit, with all four pins.

A command that runs the script on another host keeps the script's own exit status: end the remote command with
`; rc=$?; printf "exit %s\n" "$rc"; exit "$rc"`, inside the remote quoting. Exit 0 alone is not a receipt, since an
idle call also exits 0. The receipt of a run is the line with `"idle": false` and the run's id, and a read of the
ledger afterwards.

## Two features at once

An entry may name `pairs`: `[feature, feature]` from its own `features`. A pair module fires only when both
features' rules hold at the same decision (`analysis/module_factory.py`, "Two-feature modules"). With
`"singles": false` the entry tests its pairs only, which is the usual case when the features were already ranked
alone. Two rules hold together far less often than one: use `pair_z_thresholds` of about 0.5, and avoid pairs with
rare event flags, which cannot reach `min_n` on the development days.

An entry that states a direction names its modules. `only_modules` lists names the entry's other terms generate, and
the run tests exactly those. A pair's general terms make every rule of one feature with every rule of the other, on
both sides: eight modules for two z features at one threshold, six of which are mixed directions or the agreement
traded the other way. An entry whose idea is "both high: long, both low: short" lists the two names that say so.
The others are not comparators for it; testing one is a separate entry with its own count. A robust z is measured
against the feature's own prior median, so a rule on z is a rule on a standardized reading, not on the sign of the
raw move: word the idea that way unless the entry also requires the raw signs.

A selected pair is research-only for now. The pre-screen and the live slot family grade one-feature modules; a pair
needs a live family of its own before it can be tested forward.

## The volume side file

The staged bars carry one venue's volume. The volume class (`CVRDAY`, `CVRDAY_LAG1`) reads consolidated SPY share
counts from one frozen side file instead, and never the staged column. An entry that uses it names `volume_sha256`
and runs only when `--volume` (or `FACTORY_VOLUME` for the script) passes that exact file; a wrong or missing file
is refused before the declaration, and a pinned run reads its own checked copy. No queue entry uses the class yet.

```bash
python -m analysis.factory_volume snapshot --raw DIR --out volume.db   # offline: one saved payload per session
python -m analysis.factory_volume counts --snapshot volume.db          # eligibility counts; reads no return
```

The builder reads one saved payload per session of the pinned factory calendar and keeps, per session: the time it
was retrieved, the sha256 of its bytes, the request as sent (consolidated feed, 1-minute bars, unadjusted, start,
end), the session's open and close, how many minutes the session has, the exact minutes that are absent, and each
bar's share count. The bar's volume-weighted price is kept beside it for validation and no feature reads it.
Nothing is filled. A payload that repeats a minute, holds a bar outside its session, has pages left or does not
match its request is recorded with that reason and keeps no minutes. The same holds for a payload with no retrieval
time taken after the session's close, and for a request that names a field twice. Every time in a payload must
carry its own UTC offset; a time without one is refused and is never read in the time zone of the machine.

| Feature | Reads, for a decision at T | For 15:00 |
|---|---|---|
| `CVRDAY` | shares from the open through the bar stamped T-1, over the median of the same in the 20 eligible sessions before the day | through 14:59 |
| `CVRDAY_LAG1` | the same through the bar stamped T-2 | through 14:58 |

A session is eligible at T when it is open at T and holds every minute the feature reads. A session that closed by
T, a session with an absent minute in that span and a refused session have no value: the feature is not known
(never zero), no module fires, and the session is in no later baseline. The report counts each reason. The form is
`VRDAY`'s (shares since the open over a 20-session median at the same clock); it differs in the source, in a
baseline taken from the side file's own eligible sessions, and in a baseline length fixed in the code.

Timing. The side file is development history only, and both features are `measurement-unqualified`:

- It is the provider's finalized series as served on the retrieval date, with whatever late reports and corrections
  were applied after each session. What a caller would have received during the session was not recorded.
- A provider's stream first sends the bar stamped 14:59 just after 15:00:00 and may send it again, corrected, about
  half a minute later. `CVRDAY` at 15:00 is therefore not a value anyone held at 15:00:00. `CVRDAY_LAG1` stops at
  14:58, a bar first sent just after 14:59:00. It is the conservative form and is still not a witness, because it is
  the finalized bar.
- An exact-15:00 claim needs a live record first: for every minute, the time each version of the bar was first
  received, to the second, and every later version with its own time. The value at T is the sum of the last
  versions received strictly before T. That series is then compared minute by minute with the finalized one, and
  the size and frequency of the differences is the evidence.
- A payload may carry a first-received time per bar, on every bar or on none. With none it is finalized
  development data, read as it is. With one, a bar counts at T only when it was received at or after its own
  minute's end and strictly before T. A receipt before the minute ended is an invalid witness; a receipt at or
  after T is unavailable. The report counts the two separately, and neither as a missing minute.

## Adding an idea

Add an entry at the end of the queue in a pull request. Say the idea, its source and how it differs from earlier runs.
State the mechanism: why this reading should move price, and which way. A gap in what has been tried is a reason to
park an entry as `blocked`, not to queue it. `python -m analysis.module_factory_queue status` shows the module count
and the search count.
