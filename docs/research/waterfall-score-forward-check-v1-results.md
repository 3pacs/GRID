# Waterfall score forward check v1: result (2026-12-17)

Question: does the forced-flow score (0 to 4) or the compound setup say anything about SPY's next 1, 3 and 5
sessions? Definitions were fixed first in `waterfall-score-forward-check-v1-protocol.md`, written 2026-12-17
07:27 UTC; session counts were committed at 07:30 UTC, before any forward price was read. This is a
description on data partly read before. It is not a registered look and confirms nothing.

The two commits that hold the protocol and the counts (`aa3db36b`, `32b281d4`) were remade before the first
push: the protocol's table of earlier desk findings quoted figures from the private catalogue and now lists
ids only. Every definition is unchanged. The original commits (`25b82819`, `94d44666`) stay on the machine
that ran this under the tag `waterfall-score-prereg-local-20261217`; the original protocol's sha256 is
`7c1f0225…87c26`. The order of the steps rests on those and on the run's own clocks, not on the public
history.

Numbers: `waterfall-score-forward-check-v1-results.json` (every cell), `-inventory.json` (counts).
Run read-only on grid-svr, release `636f0c37`, conditions frozen in a state file (sha256 `c809daa4…`).
All figures are percentage points of SPY. Intervals are 95 %, block bootstrap.

## The answer

**On the 170 sessions that can be scored, the score did not separate what SPY did next.** Sessions with the
alert on (score 2 or more) were followed by the same returns, the same drawdowns and the same size of move as
sessions with it off, within wide intervals. A higher score was not followed by worse outcomes. The compound
setup was followed by higher returns if anything. None of the 12 primary intervals excludes zero.

That is not evidence the score is useless. This sample could only have seen a 5-session return gap of about
1.5 points or a drawdown gap of about 0.8 points. Smaller effects are untested.

Two things did show, both outside the primary comparisons:

- **The short-gamma reading goes with larger moves, not with falls.** In the replay and, far more strongly,
  on eleven years of an index-level gamma series, short-gamma sessions were followed by moves about twice as
  large in both directions and by deeper drawdowns, with mean returns not lower.
- **The calendar adds nothing measurable.** A quarterly expiration, JHEQX roll or FOMC day within five
  sessions changed no outcome, on 170 sessions or on 2,937. The compound setup behaves like short gamma alone.

## What it stands on

| | sessions | span | how the conditions were rebuilt |
|---|---|---|---|
| Arm A | 180, of which 170 scored | 2026-03-26..2026-12-10 | the monitor's own checks on GRID's non-Schwab SPY chains |
| Arm B | 2,937 | 2011-05-03..2022-12-30 | SqueezeMetrics dealer gamma below zero for short gamma, the monitor's calendar; no flip, no put wall |

Arm A in detail:

- 41 sessions came through the capture registry and the engine's own replay; 129 were rebuilt from snapshot
  rows that carry no capture provenance (before 2026-09-26). On 60 of those the spot close was first stored
  after the chain was captured, so its earliest stored copy was used.
- 10 sessions have no reading: 6 with a stale chain, 4 with no verified close (2026-10-15..10-20).
- Scores: 0 on 12 sessions, 1 on 72, 2 on 48, 3 on 27, 4 on 11. The alert would be on for 86 of 170 sessions,
  in 19 separate runs. The compound setup is on for 26, in 9 runs.
- Regime: short gamma 67, neutral 68, long gamma 35. "Within 1.5 % of the flip" is on for 135 of 170.
- The replay is today's code on the chains GRID held. It is not what was e-mailed: on the 39 days that also
  have a stored briefing with a known regime, the regime matches on 24 and the tripped set on 15.

Arm B is a stand-in that turned out to be a different measurement. On the 97 sessions of 2026 where both
exist and the monitor is not neutral, SqueezeMetrics was short on 4 and the monitor on 62; they agree on 39.
Arm B therefore says what an index-level negative-gamma reading has gone with. It does not check the
monitor's own regime.

## Arm A: alert on against off

86 sessions on (19 runs), 84 off. Unconditional 5-session figures: return +0.21, worst drawdown -1.51,
size of move 1.63.

| outcome | on | off | difference | 95 % interval |
|---|---|---|---|---|
| return, 1 session | +0.04 | +0.02 | +0.01 | -0.27 to +0.28 |
| return, 3 sessions | +0.05 | +0.19 | -0.14 | -0.82 to +0.48 |
| return, 5 sessions | +0.06 | +0.36 | -0.29 | -1.37 to +0.76 |
| worst drawdown, 1 | -0.59 | -0.57 | -0.02 | -0.25 to +0.21 |
| worst drawdown, 3 | -1.18 | -1.07 | -0.11 | -0.56 to +0.31 |
| worst drawdown, 5 | -1.61 | -1.41 | -0.20 | -0.80 to +0.36 |
| size of move, 5 | 1.67 | 1.60 | +0.07 | -0.57 to +0.73 |

By half of the sample the 5-session return gap is -0.04 then -0.28, the drawdown gap -0.25 then -0.06.

## Arm A: by score

| score | sessions (runs) | return, 5 | worst drawdown, 5 | size of move, 5 |
|---|---|---|---|---|
| 0 or 1 | 84 | +0.36 | -1.41 | 1.60 |
| 2 | 48 (28) | -0.20 | -1.62 | 1.58 |
| 3 | 27 (16) | +0.10 | -1.72 | 1.79 |
| 4 | 11 (5) | +1.13 | -1.31 | 1.75 |

Per point of score: return -0.03 (-0.56 to +0.40), drawdown -0.12 (-0.39 to +0.13), size +0.09 (-0.15 to
+0.35). No dose. Score 4, the level of the e-mail that prompted this, has 11 sessions in 5 runs: too few for
an interval, and what followed them was not worse than what followed score 0 or 1.

## Arm A: compound setup on against off

26 sessions on (9 runs), 144 off.

| outcome | on | off | difference | 95 % interval |
|---|---|---|---|---|
| return, 1 session | +0.04 | +0.03 | +0.02 | -0.33 to +0.35 |
| return, 3 sessions | +0.51 | +0.05 | +0.45 | -0.22 to +1.06 |
| return, 5 sessions | +0.89 | +0.09 | +0.81 | -0.15 to +1.65 |
| worst drawdown, 1 | -0.63 | -0.57 | -0.06 | -0.36 to +0.25 |
| worst drawdown, 3 | -1.21 | -1.11 | -0.10 | -0.66 to +0.42 |
| worst drawdown, 5 | -1.51 | -1.51 | 0.00 | -0.67 to +0.66 |
| size of move, 5 | 1.87 | 1.59 | +0.28 | -0.25 to +0.85 |

## Arm A: each condition alone (5 sessions unless said)

| condition | on (runs) / off | return | worst drawdown | size of move |
|---|---|---|---|---|
| dealers short gamma | 67 (19) / 103 | +0.26 (-0.85 to +1.28) | -0.54 (-1.30 to +0.10) | +0.45 (-0.10 to +1.02) |
| within 1.5 % of the flip | 135 (15) / 35 | -1.05 (-1.99 to -0.04) | +0.12 (-0.51 to +0.86) | -0.18 (-0.81 to +0.42) |
| under the put wall, within 2 % | 37 (19) / 133 | +0.34 (-0.83 to +1.32) | -0.03 (-0.55 to +0.46) | +0.25 (-0.26 to +0.80) |
| high-impact date within 5 sessions | 54 (9) / 116 | +0.07 (-0.78 to +0.88) | -0.08 (-0.77 to +0.66) | -0.12 (-0.69 to +0.47) |

Short gamma at shorter horizons: size of move +0.28 at 1 session (+0.03 to +0.54) and +0.51 at 3 (+0.16 to
+0.86); worst drawdown -0.53 at 3 (-1.10 to -0.07). Four of these 36 secondary intervals exclude zero, where
about two would by chance. Three of the four are the short-gamma reading and all point the same way: larger
moves. The fourth is the flip condition, which is on four sessions in five and so describes the 35 sessions
far from the flip more than it describes a signal.

## The one sensitivity: the spot taken from the latest close

The monitor's spot is the close before the chain's capture day, one session older than the latest close when
the chain was captured during the session. With the latest close instead, 125 of 170 scores are unchanged,
and the alert-on sessions (88, in 18 runs) show somewhat deeper drawdowns:

| outcome | difference, on minus off | 95 % interval |
|---|---|---|
| worst drawdown, 1 session | -0.30 | -0.55 to -0.07 |
| worst drawdown, 5 sessions | -0.53 | -1.08 to -0.01 |
| size of move, 1 session | +0.29 | +0.10 to +0.49 |
| return, 5 sessions | -0.54 | -1.49 to +0.36 |

The 5-session drawdown gap has the same sign in both halves (-0.69, -0.24). Two of this variant's 12 primary
intervals exclude zero, both barely. It is one pre-set variant on one stretch of one year. It suggests the
session-old spot blurs the score; it does not show the score works.

## Arm B: short gamma, the calendar and the compound setup, 2011-05..2022-12

Unconditional 5-session figures: return +0.21, worst drawdown -1.56, size of move 1.61.

| comparison | on (runs) / off | return, 5 | worst drawdown, 5 | size of move, 5 |
|---|---|---|---|---|
| index-level gamma below zero | 305 (82) / 2,632 | +0.65 (-0.17 to +1.39) | -1.40 (-2.22 to -0.72) | +1.57 (+1.07 to +2.18) |
| the same, 2020 left out | 274 (73) / 2,410 | +0.85 (+0.32 to +1.39) | -0.92 (-1.31 to -0.53) | +1.18 (+0.86 to +1.50) |
| high-impact date within 5 sessions | 951 (127) / 1,986 | -0.08 (-0.37 to +0.20) | -0.11 (-0.38 to +0.16) | +0.04 (-0.17 to +0.25) |
| compound setup | 76 (32) / 2,861 | +0.24 (-0.87 to +1.44) | -1.60 (-2.56 to -0.59) | +1.45 (+0.81 to +2.08) |
| the same, 2020 left out | 67 (27) / 2,617 | +0.13 (-1.01 to +1.36) | -1.38 (-2.22 to -0.45) | +1.34 (+0.69 to +1.95) |

The compound setup's drawdown gap has the same sign in both halves and survives leaving 2020 out. It is not
the calendar's doing:

| sessions | count (runs) | return, 5 | worst drawdown, 5 | size of move, 5 |
|---|---|---|---|---|
| short gamma, date within 3 sessions | 76 (32) | +0.44 | -3.12 | 3.03 |
| short gamma, no such date | 229 (75) | +0.91 | -2.71 | 3.02 |
| date within 3 sessions, not short gamma | 594 (143) | +0.07 | -1.51 | 1.48 |
| neither | 2,038 (187) | +0.16 | -1.39 | 1.44 |

What the date adds on top of short gamma: return -0.39 (-1.76 to +1.08), drawdown -0.29 (-1.31 to +0.91),
size of move -0.03 (-0.88 to +0.79). Nothing distinguishable from zero.

## How to read it

- **Direction.** Nothing here says SPY falls after a high score, a compound setup or a short-gamma reading.
  Mean returns after short gamma were not lower in either arm, and higher in Arm B.
- **Size.** Negative gamma goes with larger moves and deeper drawdowns. That matches the playbook's claim
  that moves accelerate. It is not shown to be more than volatility clustering: index gamma turns negative
  after the market has already fallen, when moves are large anyway. No control for the previous sessions'
  moves or for VIX was set in advance, so none was run.
- **The count.** Adding conditions did not add information. Flip distance is on most days, the put-wall and
  calendar conditions separated nothing, and the compound setup is short gamma with a date attached.
- **For the e-mail.** "3 of 4" is not known to mean more than "2 of 4", and on this record it did not.
  The line PR #1753 adds, that the score is untested, can now say: tested once on 170 sessions, no separation
  found, effects under about a point not ruled out.

## What a properly powered test would need

At the alert's own on-rate (about half of sessions) and this year's volatility:

| to detect, at 80 % power | sessions needed | at 21 a month |
|---|---|---|
| 0.5 points of mean 5-session worst drawdown | about 460 | to early 2028 |
| 0.5 points of mean 5-session return | about 1,530 | more than six years |

For the compound setup (on about one session in seven): about 600 sessions for drawdown, about 1,140 for
return. So the forward record alone answers the drawdown question in a little over a year from now and the
return question not for years. Two things would shorten or sharpen it:

1. **A history of every-expiry SPY open interest.** GRID's chains start 2026-03-25 and the rebuilt 0DTE books
   hold same-day expiries only. A purchased history of open interest across expiries would let the monitor's
   own conditions be replayed over several years. Not priced; a purchase is the owner's decision.
2. **A control for volatility state**, set before the look: the same contrast after removing what the
   previous five sessions' realized move already says. Without it a size-of-move result cannot be credited to
   dealer gamma.

A registered version should take the size of the move as its outcome, where the readings showed, and keep
direction as a second line.

## What this read, and what it left unread

- Read: SPY daily prices 2026-03-26..2026-12-16 against GRID's replayed score; S&P 500 closes and SPY lows
  2011-05..2023-01 against SqueezeMetrics dealer gamma and the calendar. The Arm B years had already been
  read with the same series (`lever-map-ten-levers`, `positioning-series-at-turns`).
- Left unread: SqueezeMetrics dealer gamma against the index from 2023-01-03 to 2026-03-25. A registered
  confirmation of the size-of-move reading has those 810 or so sessions.
- No forward record, trial ledger, Schwab capture or gex store was read.

## Limits

- Arm A is one stretch of one year: 170 sessions, 19 alert runs, 9 compound runs.
- 129 of its 170 chains are rebuilt from rows without capture provenance; 60 spots use a close stored after
  the capture. A daily close is not revised, but that is an assumption here, not a receipt.
- **A departure from the protocol.** The adjusted close was meant to keep SPY's dividend out of the returns.
  GRID's Tiingo rows were each pulled near their own date, so from 2026-03-20 on the adjusted close equals
  the raw close and the June and September ex-dividend days are read as falls of about 0.28 % (the March
  step). At most ten 5-session windows span them. If all ten were compound-on sessions, that bucket's mean
  5-session return would be understated by about 0.1 point; the alert-on bucket by less.
- Arm B's gamma file is the copy downloaded on 2026-11-15. Revisions are not visible. Its session dates match
  the pinned calendar on all 2,169 days both cover; before 2018-04-02 the dates are the file's own.
- The FOMC table lists meetings as they happened.
- Thresholds were not varied, so nothing here says whether other thresholds would do better.

## Reproduce

```bash
python scripts/waterfall_score_study.py inventory --state state.json --out inventory.json --last-decision 2026-12-10 --squeezemetrics-csv DIX.csv
```

```bash
python scripts/waterfall_score_study.py outcomes --state state.json --state-sha256 <from inventory> --out results.json --prices-through 2026-12-16 --squeezemetrics-csv DIX.csv
```

Both open a read-only connection and refuse to run otherwise. Tests: `tests/test_waterfall_score_study.py`.
