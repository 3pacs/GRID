# D2 admission prep: D2-H2 (fly-shadow/1) and D2-H3 (bounce-shadow/1), v0

| Field | Value |
|---|---|
| Issue | #1129 (D0 research contract, revision 10) |
| Prepared | 2026-12-16, by the research owner's side session `a1973365-d4da-4ddf-bdcb-187358064f61` (an author: it may not review or sign this work, contract §10.7) |
| Status | Draft evidence. Not reviewed. It admits nothing, labels nothing `ADMITTED` and reads no outcome |
| Receipts | `docs/research/d0-receipts/d2_forward_counts.py` (counts only) and its output `d2_forward_counts.result.json`; interim coverage receipts `d2_h2_coverage_interim_20261216.json` and `d2_h3_coverage_interim_20261216.json` |
| Manifest | `docs/research/d0-coverage-manifest-v0.json`: the new input `ledger.fly_shadow_1.fly_days`, evidence on `live.schwab.chains_quotes_bars`, and an `admission_prep` block on D2-H2 and D2-H3. `python -m analysis.d0_manifest` prints OK |

What was read: the forward ledgers' `day, version, status, reason, graded_at` columns; the option-mids and minute-bar lines' timestamp and source tag; the dte0 regime samples' timestamps. No price, quote, credit, exit, net, settle, option proxy, regime value or row `detail` was read. The GEX lane's daily phone line and its `--status` command print interim outcomes; neither was used.

## 1. Forward counts through the 2026-12-16 session

GRID's `ingestion/market_calendar.py` gives 24 NYSE sessions from 2026-11-12 to 2026-12-16: 23 full sessions and one 13:00 close (2026-11-27). Both ledgers have exactly one row for each of the 24 sessions.

| | D2-H2 fly-shadow/1 | D2-H3 bounce-shadow/1 |
|---|---|---|
| Unit and floor | traded sessions, 100 | qualifying sessions, 50 |
| Counted so far | **21** | **0** |
| Not counted, out of scope | 2026-11-27 early close (`skipped early_close:calendar`) | 2026-11-27 early close (`ungraded early_close:calendar`) |
| Not counted, input missing | 2026-11-20 `ungraded x2_no_line`; 2026-12-01 `skipped no_entry_line` | 2026-12-04 and 2026-12-11 `ungraded missing_regime` |
| Not counted, rule not met | none | 21 `no_setup`: low before 13:00 (8), bounce below 0.30 (6), gamma not negative (7) |
| Input exclusions / full sessions | 2 / 23 = 8.7 % | 2 / 23 = 8.7 % |
| Other rows | none | 2026-11-26 (Thanksgiving, closed) `ungraded missing_bars`: not a session, not counted |
| Projected floor session | about **2027-04-26** at 21 per 23 full sessions (2027-04-14 if every full session trades) | not projectable from 0; about **2029-05** at the registration's historical ~21 a year |

**Under the registered rule.** Every counted row carries version `fly-shadow/1`. Rows 2026-11-12..11-19 were graded by the registered grader (gex `07e3f54`); from 2026-11-20 the grader carries the early-close correction registered that day, before the first early close. The two versions differ only on early-close days. bounce-shadow/1 has the same history (`31ab033`, then its 2026-11-20 early-close correction). The deployed grader files hash to gex main.

**On the frozen inputs.** All 21 entries used a Schwab-served 15:00 line. The judged 15:55 exit line was Schwab-served on 20 and thinkorswim RTD-served on 1 (2026-11-25). The nearest-strike change to the option-mids recorder (D6 amendment 5, installed 2026-11-23) adds strikes outside the $6 band. On every traded day since then, all four entry legs lay inside the original band, so it changed no counted entry. The exit legs were not checked against the band, because that needs the exit-time spot.

**Why each day was missed**

- **2026-11-20 (fly).** From 15:51 ET the RTD fallback leg served only the 700-769 strike core while spot was near 688. The $6 band then had no usable quote, and the recorder writes no line without one. So no 15:52-15:55 line exists. Amendment 5 addressed this from 11-23.
- **2026-12-01 (fly).** The weekday 08:40 ET re-centre of the contract universe was installed at 08:53 ET without the same-day expiry. From then on no 0DTE line was written all day; the next-expiry file kept writing. Cause, found 12-16: the roll-auto builder added Schwab-only dailies only after a package's first RTD expiry. On a Tuesday or Thursday session that is the next day's RTD expiry, so the session's own daily was left out. The 12-09 and 12-16 re-centres were Wednesdays and kept theirs. Fixed by gex merge commit 2dcced4a. The first firing on the fix was the 12-17 13:40Z re-centre, which decided skip and built no package. Tue/Thu re-centres now keep the session's expiry in the spot-centred window, as Mon/Wed/Fri re-centres have since the first daily re-centre on 11-18 (gex fa867f7).
- **2026-12-04 and 2026-12-11 (bounce), both Fridays.** The regime sampler stopped writing dte0 levels-book samples at 09:29 ET while the week horizon kept sampling. The Fridays 11-13 and 11-20 were complete. The cause is not isolated. **It will probably recur every Friday.** On Friday 2026-12-18 that makes 3 of 24 full sessions (12.5 %), over the 10 % halt in §6.4 (the #647 stop rule) if the reviewer applies it to D2-H3.

## 2. Input evidence

### `ledger.fly_shadow_1.fly_days` (D2-H2 only)

| Item | Evidence |
|---|---|
| Source | fly-shadow/1 grader of the GEX lane (private gex repository). It runs on the GRID server, outside GRID custody and outside griddb |
| Custody | A weekday cron at 21:30 UTC runs `fly_shadow.py`. It writes one row per ET session to an insert-only SQLite table. `BEFORE UPDATE` and `BEFORE DELETE` triggers abort; file mode 0600. Code as in §1; grader sha256s are in the counts receipt |
| Clocks | Observation: the session day. Availability, ingestion and calculation: `graded_at` (forward only, §2.3). Durable visibility (clock 4): **applicable, unqualified**. The triggers stop SQL edits but not a replaced file. The first external anchor is this receipt's sha256 of the ledger file, read 2026-12-16 23:20Z |
| Coverage | 24 rows for the 24 sessions; 21 traded |
| Defects | The input misses in §1. Amendments 1-4 (fly_x4, fly_gate, fly_netgamma, fly_netgamma2) register further looks on the same traded rows. They are not D0 hypotheses; they are disclosed for the program count in §4 / §6.4 |

### `live.schwab.chains_quotes_bars` (D2-H2 and D2-H3)

| Item | Evidence |
|---|---|
| Source | Schwab Market Data (read-only), with the thinkorswim RTD collector as the fallback leg. Recorded by the GEX lane's gex-watch process into private per-day files: 0DTE option-mids lines with bid/ask, Schwab-derived SPY minute bars. The regime sampler stores dte0 levels-book samples. GRID code neither writes nor reads them |
| Custody | gex-watch runs as a service from the GEX lane's deploy tree. It was redeployed many times in the window: broker, Schwab leg, levels, option-mids (11-23) and minute-bar (12-02, 12-03) code. Two deploys fell inside a session: 11-12 13:46 ET (page files) and 11-20 13:40 ET (server, levels page). Roll-auto timers rewrite the contract universe: daily ring, weekly roll, weekday 08:40 ET re-centre. No per-day code hash of gex-watch is recorded |
| Clocks | Observation: the provider's chain/quote response; per-contract `quoteTime` is not stored. Availability (forward, §2.3): the receipt minute. A line's `t` is the UTC minute floor of the first admitted cycle in that minute. So the "15:00 line" holds quotes received at or just after 15:00:00, not "in force at or before" the mark as §6.3 requires. D2-H2 keeps fe8318a's own fill rule (§6.3, §6.4), so this is disclosed, not corrected. Bars: minute start. Regime: sample `ts_utc`. Durable visibility: **applicable, unqualified**; there is no per-day seal of the files |
| Coverage, 23 full sessions | 15:00 entry line on 22; 15:55 exit line on 21; 15:29 and 15:59 bars on 23; regime samples at 14:00 and 15:30 on 21 |
| Defects | As in §1. Also: RTD receipt clocks were mis-parsed before 2026-12-02, so RTD-sourced bars took `now()` as their receipt clock (seconds, not the minute key). The shared Schwab allowance: in the about 14 days the call ledger keeps, gex-watch took one 429 within 15:47-15:56 ET on 2 sessions and within 14:58-15:02 ET on 5. None removed a judged line |

The D2-H3 regime is derived from the same live chains by the GEX regime sampler. The frozen spec lists only `live.schwab.chains_quotes_bars` for D2-H3, and the manifest counts the regime samples under that id. Whether that is enough, or the regime needs its own input entry (a contract revision), is for the reviewer.

### Mapping to the manifest and the coverage receipt

| Verifier needs (`analysis/d0_admission.py`) | Now |
|---|---|
| Each required input present in `inputs` | Done. `ledger.fly_shadow_1.fly_days` was added; it was refused before as an unknown dependency |
| `admission_status: ADMITTED` per input | Not set. Both are `FORWARD_ONLY`. ADMITTED needs the reviewer's signature (§8) |
| Measured `missingness` | Filled from the receipt |
| `clocks.first_availability_receipt` (file receipt) | Filled: the counts receipt. Retrieval stands in for availability, forward only (§2.3) |
| `clocks.durable_visibility` `{state, reason, receipt}` with a qualified or not-applicable state | `state: applicable`, `receipt: null`, for both. **This blocks admission.** It needs a receipt design the reviewer qualifies; a sketch: a per-evening seal of each day's files and of the new ledger rows, written before grading |
| `receipts` (query and snapshot hashes) | Filled: the counts script and its output |
| `coverage.measured_n` ≥ floor, with a typed `d0-coverage-receipt/1` | Interim receipts at 21 and 0, typed and labelled `interim`. Being below the floor, they cannot admit |
| `blocking_gaps` | `[]`, as frozen |
| `admission.signed_at`, `reviewer.*`, signatures | Unset, as briefed |

The receipt's typed fields: `hypothesis`; `scope {window: forward_from, range: 2026-11-12}`; `unit`; `inputs`, exactly the frozen ids; `measured_n`; `measured_at`, a date no later than the reviewer's signing date.

**Verifier dry run** (a scratch copy with the row labelled `ADMITTED`; nothing committed). `admission_errors` refuses D2-H2 for 12 reasons and D2-H3 for 9:

- the reviewer has not signed;
- `admission.signed_at` is unset;
- each required input is not `ADMITTED`;
- each input's durable visibility is applicable but unqualified, and has no receipt file;
- coverage is below the floor, both in the count and in the receipt;
- both signature files are missing.

There are no unknown dependencies. No missingness, first-availability or query-receipt error remains.

## 3. Frozen scope (§6.1) on the counted sessions

- **Calendar.** The ledger days equal `market_calendar.py`'s sessions: no session without a row, and no fly row on a closed day. bounce-shadow wrote a row on Thanksgiving; it is `ungraded` and not counted. The graders take early closes from the GEX lane's own `calendar.json` (plus a volume rule), not from `market_calendar.py`. The two agree on 2026-11-27. A reviewer may want the receipt to check that they agree on every half day.
- **Half days excluded.** Yes, both, by the corrections registered 2026-11-20.
- **Thin-open-interest rule (edge4).** **Not applied and not recorded per session.** The recorder drops zero-OI contracts one by one, which is not the session rule. §6.4 says D2-H2 "keeps fe8318a's own inclusion rule", so the section 6.1 rule may not bind an adopted-unchanged hypothesis. That is a reviewer ruling. If it binds, the forward OI source the rule needs is not recorded today. For D2-H3, a shares trade, the rule has no option leg to act on.

## 4. Admission must fall between the floor and the look

The verifier admits only with `coverage.measured_n` ≥ the floor. The count must be measured no later than the reviewer's signing date, and the reviewer's date no later than the admission date. A look is then registered for a date strictly after the registration day (`analysis/d1_look_gate.py`). So neither hypothesis can be admitted early. The order on the day the floor is reached, about 2027-04-26 for D2-H2, is:

1. the 100th traded row is graded;
2. the count is measured, counts only;
3. the reviewer re-runs it, runs §8 and signs;
4. the operator signs;
5. admission is committed;
6. the look is registered and committed through review;
7. the look opens on its date and reads the first 100 traded rows only.

Everything else must be ready before that day. That covers the inputs' clock-4 receipts, the §6.7 examples and both keys. The look's basis hashes the hypothesis row and its input entries, so they cannot change between registration and the look.

## 5. What remains (per hypothesis, in order)

1. Fix the Friday regime gap (GEX lane work outside this repository). The re-centre dropping the same-day expiry is fixed (gex 2dcced4a, 12-17); no Tue/Thu re-centre package has been built on the fix yet.
2. A durable-visibility (clock 4) receipt for each input, qualified by the reviewer, running from as early as possible. Sessions before it have only the 2026-12-16 anchor.
   - **2026-12-28:** a nightly seal is built in the GEX lane (`d2-seal/1`, private gex repository, `agentic-20261105/d2-seal/`). It hashes the session's line files before the 21:30 UTC grading and the ledger rows after it, chains the hashes, has a public timestamp service sign the time of each head, and copies it to the agent hub. It is a pre-grading snapshot: it does not show what was visible at 15:00 ET. **It is not installed, so nothing is sealed yet**, and both inputs stay `applicable`, unqualified. A session that was graded before the seal ran can never be sealed.
   - For the reviewer: whether sessions from before the seal count toward the 100. Section 2.3 lets retrieval time stand in for visibility in the forward period; section 2.1 excludes an input whose clocks are not all known. The window is frozen at 2026-11-12, so counting only from the first sealed session would need a contract revision.
3. §6.7 examples. The refusal example can be 2026-12-01 (`no_entry_line`). For the traceable example, use a pre-registration row, as §6.7 allows, so that no counted outcome is read. The lines carry no per-leg quote time, so "each leg's quote time and age" can show only the line minute.
4. The reviewer-key decision (§6 below), then keys in `allowed_signers`. Each principal adds its own key in a reviewed commit.
5. On the floor day: the measured count, the reviewer's §8 run and signature, the operator's signature, the admission, the look registration and the look.

## 6. Who signs as reviewer: options for the owner

The signed contract (§10.7 rule 4, revision 8, carried unchanged into revision 10) says a dedicated key for the reviewer principal "is created once by a reviewer session, with the operator's one-time approval: the operator chose 'Reviewer session signs' on 2026-12-08". It is kept where only reviewer sessions use it. The operator key is the operator's, passphrase-protected or hardware-backed. The standing rule now says no agent signs, generates or adds keys. The two conflict, so one has to give.

| Option | What happens | Contract consequence |
|---|---|---|
| **A. As written** | A fresh reviewer session generates the reviewer key once on the operator's approval and signs after its §8 run | **The only option the signed text allows without a revision.** It needs the owner to make a narrow, recorded exception to the standing rule: one key, reviewer statements only. §10.7 rule 5 already says agent custody is procedural |
| **B. Owner holds a second key for the reviewer principal** | The operator keeps a distinct `reviewer` key, passphrase-protected or hardware-backed. They sign the reviewer statement only after checking that `reviewer.session_id` names a session whose ACCEPT is posted at the exact head and manifest digest, and that it is not an author | Needs a revision (11). It changes rule 4 (who creates and holds the key) and rule 1/2 (who signs as reviewer); the README follows. The verifier is unchanged: two principals and two distinct keys still hold. Both signatures then prove only the operator's custody, which rule 5 says is all a reviewer signature ever proved |
| **C. Verdict, not signature** | The reviewer principal is dropped. The reviewer's session id, verdict link, head and digest go into the manifest digest, and the operator's signature alone admits | Needs a revision and a verifier change (`REQUIRED_PRINCIPALS`). The changed verifier must be re-accepted (G14) before `VERIFIER_ACCEPTED` stands for it |
| **D. Reviewer key on separate hardware the operator controls** | A variant of B: the key sits on a device only the operator unlocks, used per verdict | Same as B (revision 11) |

Recommendation, for the owner to decide: **B through a short revision 11.** It keeps the standing rule with no exception, needs no verifier change, and describes custody honestly. A is the fastest path if the owner prefers to grant the exception. There is no time pressure from D2: neither hypothesis can be admitted before its floor (D2-H2 about April 2027). The same decision gates the forward D1 admissions.

## 7. Does grid-scheduler feed these inputs?

**No.** Every input of D2-H2 and D2-H3 is written by the GEX lane's own processes and timers: the gex-watch service, the regime sampler, the roll-auto timers and the graders' cron. None reads griddb, a grid-scheduler output or GRID release code. Activating grid-scheduler on a newer release (it runs b4d4fad2 of 2026-12-05) changes no code, rule or value path of either hypothesis. **It is not a frozen-input change.**

**One indirect coupling: the shared Schwab app allowance and call ledger.** grid-scheduler's options pull (call-ledger writer `grid-options/daily_scheduler`) already makes roughly 20-160 `/chains` calls on each session day, from about 09:32 ET. Activating the newer release would run that pull under #1668 (the all-writer 429 hold drops from 10 to 2 minutes) and #1669 (requests kept off the busy seconds of each minute). That moves when GRID's calls land. It can change how often gex-watch meets a 429, in either direction, and so the inputs' **missingness**, not their values. GRID writers hold back after anyone's 429; gex-watch does not read GRID's hold. This coupling already exists without the scheduler:

- grid-hermes's options pull runs current code. On 2026-12-16 it made about 69 `/chains` calls between 15:50 and 15:54 ET, across the fly's 15:50 and 15:55 marks.
- The closing capture (`grid-options-closing`, installed 2026-12-11) reads `/chains` at 15:54 ET.
- The gamma-time recorder reads every minute.

Suggestion, not done: record per session in the coverage receipt the gex-watch 429s and RTD fallbacks at 15:00, 15:50 and 15:55. Keeping GRID's Schwab writers off 14:58-15:02 and 15:48-15:57 ET is a GRID scheduling change and needs the owner's word.
