# GRID

A systematic trading-intelligence platform: it captures market and macro data, makes predictions, and grades them against what later happened. This glossary pins the words those parts share.

## Language

### Grading

**Realized outcome**:
What one prediction turned out to be: the **Settled close** that counts at its grading instant, the return from entry on the same split basis, and the **Verdict**. **Pending** and **No data** are realized outcomes too, not errors.
_Avoid_: result, actual, score (alone), resolution

**Verdict**:
The judgement a **Realized outcome** carries about the prediction's call: hit (the expiry **Settled close** moved the called way by at least half the expected move), partial (the called way, but less), or miss.
_Avoid_: grade, label, correct/wrong

**Pending**:
A **Realized outcome** whose **Settled close** may still arrive; it becomes a **Verdict** or **No data** later.
_Avoid_: unscored, open

**No data**:
A **Realized outcome** that can never become a **Verdict**, always carrying the reason (no close stored, sources disagree, no **Session** between creation and expiry).
_Avoid_: missing, null, unscorable, ineligible

**Held**:
A **Realized outcome** withheld because the prediction's entry price cannot be trusted (a legacy zero or negative value, or a missing value never proven to be honestly missing); unlike **Pending**, no close will resolve it, and unlike **No data**, fixing the entry would.
_Avoid_: skipped, stuck, quarantined

**Rescore**:
A later **Realized outcome** for an already-graded prediction under a newer grading rule, kept beside the original, which is never changed.
_Avoid_: regrade, correction, re-run

### Postmortems

**Recordable miss**:
A failure that gets a postmortem record: a visible Oracle prediction whose **Verdict** is miss, with a finite return, a gradeable direction (CALL, PUT, BULLISH, BEARISH), a scored instant and an id outside AstroGrid; or a trade that closed LOSS or EXPIRED with a finite return. It is dated by its own instant (scored or closed), and a window of them always ends at a stated now.
_Avoid_: eligible failure, candidate (alone), missed prediction

### Market calendar

**Session**:
One XNYS regular-hours trading day, identified by its date and bounded by its open and close instants.
_Avoid_: trading day, market day

**Settled close**:
A **Session**'s closing price once it is final: received at or after 17:00 New York time on that date (crypto: after the UTC day ends), with every source agreeing once put on one split basis. Under `oracle_expiry_close_v3` (the live grading rule once realized-outcome PR 3 is deployed), a date is established only by a Tiingo close (a yfinance close corroborates but never stands alone), except for an instrument that cannot split, whose close from any source establishes it (ADR 0001). A price received earlier, or one the sources disagree on, is not a settled close.
_Avoid_: close (alone), EOD price, last price, spot

**Early close**:
A **Session** whose close is 13:00 ET instead of 16:00 ET.
_Avoid_: half day, short day

**Session manifest**:
The pinned, generated list of every **Session** in a date range, with each one's open and close; the only source of truth for which days are **Sessions**.
_Avoid_: holiday list, econ calendar (that file carries event tags, not sessions)

**Coverage**:
The date range a **Session manifest** answers for. Inside it, a date with no **Session** is definitely not one; outside it, the answer is unknown, never "weekdays are **Sessions**".
_Avoid_: calendar range, horizon

### Ingestion

**Pull run**:
One call of one registry entry's pull method, by any runner (grid-scheduler, the SmartScheduler or Hermes repair). Built, called and judged by `ingestion/puller_run.py`; the runner keeps its own budget and its own `pull_log` row.
_Avoid_: pull (alone), job, attempt, tick

**Outcome**:
What a **Pull run** turned out to be: SUCCESS (complete coverage, known positive writes), PARTIAL (some coverage missing, deferred or failed; committed rows kept), FAILED (nothing trustworthy, including an unknown write count), SKIPPED (not attempted: a hold, a lock, a missing key, outside a session) or NO_NEW_DATA (a completed check that wrote nothing).
_Avoid_: status, result, ok

**Fresh**:
A **Pull run** that may advance its source's `last_pull_at`: only a SUCCESS, only when the writer's catalog identity did not change during the call, and only when the writer does not publish its own catalog freshness (options). A check that found nothing new is never Fresh.
_Avoid_: current, up to date, recovered

**Repair ledger**:
Hermes's one per-source record of repairs (`scripts/hermes_repair_ledger.py`): whether a repair may start (admit: held, recovered since the failure, too slow, skip, cooldown, in flight, in that order) and what each attempt turned out to be (recovered, failed, budget stopped, deterministic, no handler, overran, blacklisted), for every repair path alike. Counted failures, long skips, recoveries and operator clears are stored; pacing and code-defect skips are process memory.
_Avoid_: cooldown table, repair state, retry bookkeeping
