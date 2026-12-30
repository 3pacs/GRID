# E2 v4 (proposal): forward D1's controls and the reader of its decision log

Status: **PROPOSAL, `approved_by: PENDING`**. Nothing is activated. e2-v1 stays the live scoreboard; e2-v2 and e2-v3 are
unchanged. Issue: GRID #1131. Contract: `docs/research/d0-research-contract-v0.md`, revision 10, §5.1 and §10.9.

e2-v3 fixed the judged statistic, `d1.top_minus_declare_all.v1`, and named two things it did not have: §5.1's two
controls, and an adapter for the live log. This version adds both and changes nothing in e2-v3.

| File | What it is |
|---|---|
| `d1_controls.py` | Rule `d1.controls.v1`: the ±60-session placebo and the shuffled-relationship control |
| `d1_reader.py` | Reads the `d1_forward_v1` log, picks a cell's events, counts the look trigger, computes a look |
| `source_log.py` | The log's hash chain: how a line is written, and the check before one is read |
| `rules.json` | Every number, and the choices a reviewer should check |

Two callers outside this package touch files and stores:

- `ingestion/d1_forward/decision_log.py` writes the log after each session's universe run.
- `analysis/d1_forward_look.py` counts a cell's progress (`status`), freezes a cell whose trigger is met (`snapshot`)
  and takes its one look (`look`).

## Why it cannot run yet

1. The writer and the runner refuse a family with no window-open receipt, `docs/research/d1-window-open/<family>.json`.
   None exists. A receipt must be the bytes of a commit on `origin/main`, quote the owner's own yes, name this version's
   manifest hash as signed off in `evals/RELEASED.json`, and name a decision-log writer in the qualified-versions record.
   A file placed or edited on the host opens nothing.
2. `snapshot` refuses until rule 7's trigger is met, and `look` refuses without a snapshot.
3. `look` reads prices only behind `analysis/d1_look_gate.py`. That door is shut until D1-F1-FWD or D1-F2-FWD is in the
   frozen admission spec (rule 10), is admitted by signature, and has a registered look.

## The controls

§5.1 names them and gives no threshold. So both are reported beside the cell's result and neither is judged.

**Placebo.** Each read event keeps its side, quintile and sector fund. Its day 0 moves 60 held sessions back or
forward, and everything else follows e2-v3: entry, exit, returns, costs, clusters, exclusions. If the real dates and
the shifted dates give the same number, the event explains nothing.

- A shifted event whose exit is not matured at the look is counted as `not_matured`. It is never read later.
- No session before 2026-01-01 is read, so the parked history stays closed.
- Companies report about every 63 sessions. A shifted span therefore often holds the same company's neighbouring
  release. `spans_with_another_logged_event` counts them. A placebo with many such spans is a weak placebo, and the
  count shows it. For −60 it is a lower bound, because the log does not hold events from before W₀.

**Shuffled relationship.** A D1 v1 card uses one link: the 8-K's filer to its security. Within each day 0 the links are
dealt again at random, 10 000 times. An event keeps its date, side and quintile and takes the excess return of a security
linked to another event of the same day. `share_at_or_above` is the share of shuffles that do at least as well as the
real links. No extra price is read, because the returns cover the same dates. An event alone on its day keeps its link
and is counted, and so is every event on a day where no shuffle can change the statistic.

## When a logged decision counts

The writer appends under one exclusive lock, reads the database clock inside it, and writes nothing at or after the
entry open. Once the lines are on disk it records an append receipt with the log's last line and the database clock.
The reader counts a decision only when a receipt proves its line was on disk before its entry open. Without one the
decision is input-excluded as late. A log line's own time says when it was made, not when it was kept.

## Choices for the reviewer and the owner

1. **The placebo keeps the event's own side and quintile.** The other reading would decide a new side and strength at the
   shifted date. This one follows the contract's words, "the same issuers on dates shifted by ±60 sessions".
2. **The link that is shuffled is filer to security.** Company-to-company links are outside D1 v1 (§5.1). A version that
   adds them needs its own control.
3. **A security keeps its first logged issuer CIK as its cluster.** A holding-company reorganisation gives a company a
   new CIK. e2-v3 refuses a cell in which one security carries two issuers, so over a window of more than a year one
   such company would end the cell's only look. This changes how the bootstrap clusters, so it is the owner's to accept
   before W₀. Each decision keeps its original linked CIKs, and `issuers_rekeyed` says how often it happened.
4. **An 8-K the log does not hold counts as input-excluded, late.** That covers a filing stored after D, a session whose
   run failed, and a record the reader refused. The denominator then never shrinks because a job did not run. A filing
   whose first stored version no qualified receipt proves is also counted late, and reported apart.
5. **When a look is taken.** Rule 7 takes a look at the first session its trigger is met. The look gate wants the
   look's date registered, through review, on an earlier day. `snapshot` joins the two. By counts alone it finds the
   first scheduled price capture at whose end the trigger was met, and records the cell as known at that instant, with
   one hash over its events and one over the bar rows its counts rest on. The owner then registers a later date. `look` rebuilds the cell at the recorded instant, refuses if
   anything differs, and never adds an event that matured or was stored in between. So the data are the ones rule 7
   names, and only the day of the reading is later. **The owner must accept or refuse this before W₀.** If rule 7 means
   something else, the contract needs a new revision. The gate is unchanged either way.

## Left before a window can open

- The burn-in's final-span test, and the tool that computes breakpoints and seals the window-open receipt (rules 2 and 5).
- The forward entries in `analysis/d0_admission.py` (rule 10).
- An independent qualification of `d1-decision-log-v1` (§10.7), then its timer.
- The owner's decision on choice 3 (clusters) and choice 5 (when a look is taken).

## Commands

```bash
python -m evals.e2v4 verify
python -m evals.e2v4 manifest --write --version e2-vN   # maintainers: a new version
python -m analysis.d1_forward_look status --family D1-F1 --horizon 5   # refuses: NotOpen
```
