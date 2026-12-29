# Move-size forecast, forward test 1: what changed after the rules were merged

The rules (`move-size-forward-1-protocol.md`) and the registration (`move-size/forward-1.json`) were merged on 2026-12-29 in pull request 1923 and have not
changed since. This page lists changes to the code that carries them out. A reader of the result should see them.

## 2026-12-29, before the test was opened: how the stored prices are read
**Why.** The first `check` on GRID's server ended after 721 seconds without an answer. The second batch of 25 names ran into the 300-second limit for one statement.
Nothing was written and the test was not opened. No forecast and no score existed, so nothing about the change could follow from a result.

**What the first version did.** It asked for 25 names and eight years in one statement, and read VIX again with every batch, 21 times in all. By its own
note, the Cboe puller stored whole files again on every daily run until October, so each of those reads most likely went through many copies of the same days. The failed statement had the 300-second limit, and so did the batch before it. That leaves
at least 115 of the 721 seconds for the one VIX read and the start-up.

**What it does now.**
- VIX is read once. For each day it takes the newest value stored so far and the first one stored after the close. Those two decide everything the test uses.
- Each name is a statement of its own, so the limit applies to one name and not to 25.
- A read that the database stops, or that uses up `--minutes`, ends with `could_not_finish`, the name it stopped at, the slowest names and the database's plan. The exit code is 3: neither ready nor not ready.
- `check` reports the measured plan of its first four reads.

**What it does not change.** The days, names, model, rivals, pass bars, history start and which stored values count. `tests/test_move_size_forward_pg.py` compares both reads with
reading every stored row, on a real PostgreSQL.

**What is still open.** Whether the server's disk gets through all 505 names in reasonable time is only known after the next `check`. If a single name is slow too, the reported plan says why.

**One consequence for the rules.** The protocol says that `open` runs only from the commit of the pull request that merged it. That commit has the first version of the read, which does
not finish. The test would be opened from the merge commit of this change, with GitHub's record of this pull request. That commit holds the protocol and the registration byte for byte, `open` checks
their hashes, and it must still be merged before the first day. The merge of pull request 1923 stays on record as the time the rules were set.
