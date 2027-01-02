# Net-call paper record, version 1: rules set before its first entry

GRID says up or down on SPY and QQQ every day. This record writes down its one net call per ticker, with how strongly it leans, before
the close it is judged from. After a fixed number of sessions it answers once: does following the call win? No order is made, on paper or
for real, and nothing here changes the Oracle. It replaces a paper-trade table that last got a row on 2026-04-17.

A pass is evidence for the owner's decision. It starts no trading.

## Fixed now, in `net-call-record-v1.json`
- **Tickers:** SPY and QQQ. On the 14 sessions from 2026-12-09 to 2026-12-29 the Oracle gave a direction on no others, always for one calendar day ahead
  (counted read-only on 2026-12-29, no result looked at). A ticker added to the Oracle later needs its own record.
- **The call:** the Oracle's `oracle_forward_v2` one-day forecasts made that New York day, up to 30 minutes before the close (15:30, or 12:30 on a half day),
  netted by `oracle/net_calls.py`, the rule the daily layout shows. Each model's newest forecast is one vote, equal forecasts are one vote, and a side needs more than
  two thirds. Otherwise the call is NONE, which is a real answer: stay out.
- **Conviction:** votes for the called side minus votes against, over all votes. It runs from one third to 1. It is not a chance of being right. The number of votes and
  the lowest, middle and highest confidence stated on the called side are saved beside it.
- **Strong call:** conviction of at least 2/3 (five votes to one) from at least three votes.
- **Missing quotes:** an abstention because no usable quote was there is not a vote and does not cancel a model's earlier call. The daily layout does count it, so on such a day this
  record's call can differ from the one the layout shows.
- **Impossible numbers:** a model with a price at or below zero, a confidence outside 0 to 1, or a value that is not a number in any row of the day has no vote. It is named in the entry.
- **Calendar:** the sessions and half days are the list in the registration, 2026-12-01 to 2028-12-31, not GRID's live calendar. The list never changes. If the exchange closes a session
  or shortens it after this is written, and GRID's live calendar shows it before the cutoff, no call is logged that day and the session counts as missed. That is the only amendment:
  it can drop a session before its call, never add one, move one or touch an entry. A change GRID's calendar learns too late leaves the entry as it is, and is to be said beside the result.
- **Logged in time:** the entry is written between 30 and 10 minutes before the close. Later than that, the session is marked missed and stays empty.
- **The moment of the call** is when the entry is written, not the cutoff. The cutoff only picks forecasts by the time the Oracle stamped on them. The Oracle stamps a batch before
  saving it and GRID keeps no time of saving, so a forecast stamped just before the cutoff may have been saved just after it. It counts when the read found it. Both the read and the
  entry are timed in the record, and everything the call is judged on comes after both.
- **Judged on:** the stock's move from that session's close to the next session's close. All of it lies after the entry. Closes are GRID's settled closes under the grading rule
  `oracle_expiry_close_v3`, on one share basis. Dividends are left out, for the calls and for what they are compared with.
- **Sessions judged:** those followed by another session on the next calendar day, because the Oracle's call is for the next calendar day. Fridays and the day before a holiday are
  logged and not judged: their forecast ends at a close that is minutes away.
- **Cost:** 0.02 % for each call, in and out together.

## The one look
It comes when the first **250 judged sessions** after the opening each have a result or are marked missed: about 15 months. Nothing is scored before that, and `status` shows counts only.

Two rules are judged: **all calls**, and **strong calls only**. Each is long, short or out, and SPY and QQQ are averaged into one figure a day, because they move together. A rule is a **WINNER** when both hold:
1. **Timing.** What it earned beyond holding its own average position every day is above zero: one-sided Newey-West t with 5 lags, 5 % after Holm over the two rules. A rule that
   always says up scores nothing here, however much the market rose.
2. **Money.** Its mean result after cost is above zero.

Otherwise the reading is NOT SHOWN TO WIN. If a rule's daily results do not vary, or their spread is only rounding, there is nothing to test: p is set to 1 and the reading is CANNOT TELL. If a rule left its usual side on fewer than 40 sessions, the reading is CANNOT TELL: the record then holds the market's result and not GRID's.
If fewer than 90 % of the 250 sessions have a call and both closes, the result is INCOMPLETE and no score is given. There is no second look at these sessions.

Reported beside it and not judged: how often each rule was right, and what always saying up did on the same days.

## What 250 sessions can and cannot show
From a simulation with made-up returns (4,000 runs a cell, daily moves with fat tails, the stricter 2.5 % bar of the first Holm step):

| GRID's true rate of right calls | A call every session | No call on 4 sessions in 10 |
|---|---|---|
| 50 % (no skill) | passes 3 % | passes 3 % |
| 55 % | passes 21 % | passes 15 % |
| 60 % | passes 63 % | passes 44 % |
| 62 % | passes 78 % | passes 59 % |
| 65 % | passes 92 % | passes 77 % |

So it can prove a strong winner and will usually miss a modest one. At 55 % right, even 1,000 sessions pass only 61 % of the time. NOT SHOWN TO WIN is therefore not proof of no edge. What would shorten the wait is
forecasts on many stocks that do not move together, not more days of these two.

## What makes it checkable
- Each entry carries the time it was logged, the commit, the ids of every forecast behind it and a hash of every field the call rests on, the reason for an abstention included.
- The file is append-only and each line carries the hash of the one before, so an edited, removed or reordered line shows. Cut lines and a rebuilt file show only against a copy of the
  small anchor file kept on another machine; `status --anchor` checks one. The record can't be opened without saying where those copies go, and the place is written in its first
  line. A copy is made at least every 7 days, and holds only counts and hashes. The dates of the copies kept are to be said beside the result: a stretch without one is not proven.
- There is one record, in the registered folder. `open`, `run` and `status` refuse any other folder, and files that anyone but their owner can read.
- This page, the numbers, the script and every piece of GRID's code that the calls, closes and score rest on are pinned by hash, helpers in other files included, one hash for each function
  or constant. If one changes, the record stops, and going on needs a version 2 with its own file. An unrelated edit in the same files changes nothing. What is left out, and why, is
  under `not_pinned` in the registration.

## Limits
- The Oracle's own target is measured from its morning quote. This record starts at the close, so what the call earned during its first day is not in it.
- The Oracle stores a model's side once a day. A model that goes from up to down and back to up is kept as down.
- The Oracle's models change over time. This judges the call GRID gave, whatever produced it.
- The clock and the file are on GRID's server.
- One 15-month stretch is one kind of market.
- The forecasts behind it are marked private-use, so the record is the owner's alone: files only the `grid` user can read, and no route serves it.

## Not started by merging
Merging adds files. Opening the record and turning on its timer are separate steps on the server that need the owner's yes. The steps are in
`deploy/systemd/grid-net-call-record.service.template`.
