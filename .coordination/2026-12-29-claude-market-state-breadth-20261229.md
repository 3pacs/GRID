- 2026-12-29 — claude (milestone driver) — branch `claude/market-state-breadth-20261229`, base `ffa8e3ea` (origin/main)
  - What changed (#1311, the last of its three variables):
    - `intelligence/regime/market_state.py`: variable `breadth`, record version market-state/8. Member closes
      (`YF:<T>:adj_close`, TIINGO) read known-at per ticker, put on the pinned XNYS sessions, then
      `features/true_breadth.py`. One receipt for the panel in `source_lineage.member_panel`. `breadth` leaves `pending`.
    - `features/true_breadth.py`: `compute_true_breadth_panel(sessions=...)` puts the panel on the given sessions
      before any rolling window (drops rows on closed days, keeps an empty row for a session with no close).
    - `docs/reference/MARKET_STATE_RECORD.md`: "Breadth" section, table row, cutoff row.
    - Share basis (basis-break/1), added after the first independent review: a stored member close keeps the basis
      of its first pull, so the first session after a recorded split or a close outside 0.7 to 1.4 times the previous
      one is removed and the ticker is not observed until 50 sessions on one basis follow. The receipt lists them.
  - Verified: `tests/test_market_state_breadth.py` (new, 25 tests, 26 cases) and the existing market-state, breadth
    and desk-brief tests pass locally. Read-only on production for the record dated 2026-12-28: 281 sessions with a
    value, the newest 0.5259 for 2026-12-24 with 502 of 503 members observed; 25 sessions removed as basis breaks
    (15 recorded splits, 10 price jumps); no stored row on a closed day in the window.
  - Not verified: a nightly row with the variable (needs the deploy and the next writer run). The read takes about
    35 seconds warm and about 5 minutes cold, for every record computed.
  - Left: a schedule for the member-file builder is the owner's decision; without it breadth reads stale from the
    third session after the last manual run.
