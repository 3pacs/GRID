- 2026-12-29 — claude (milestone driver) — branch `claude/market-state-breadth-20261229`, base `ffa8e3ea` (origin/main)
  - What changed (#1311, the last of its three variables):
    - `intelligence/regime/market_state.py`: variable `breadth`, record version market-state/8. Member closes
      (`YF:<T>:adj_close`, TIINGO) read known-at per ticker, put on the pinned XNYS sessions, then
      `features/true_breadth.py`. One receipt for the panel in `source_lineage.member_panel`. `breadth` leaves `pending`.
    - `features/true_breadth.py`: `compute_true_breadth_panel(sessions=...)` puts the panel on the given sessions
      before any rolling window (drops rows on closed days, keeps an empty row for a session with no close).
    - `docs/reference/MARKET_STATE_RECORD.md`: "Breadth" section, table row, cutoff row.
  - Verified: `tests/test_market_state_breadth.py` (new, 17 tests) and the existing market-state, breadth and desk-brief
    tests pass locally. Read-only on production: 281 sessions with a value, first 2025-11-12; in the record dated
    2026-12-28 the newest is 0.5249 for 2026-12-24, with 503 of 503 members observed; no stored row on a closed day
    in the window.
  - Not verified: a nightly row with the variable (needs the deploy and the next writer run). The read takes about
    32 seconds warm and about 5 minutes cold.
  - Left: a schedule for the member-file builder is the owner's decision; without it breadth goes stale two sessions
    after the last manual run.
