- 2026-12-30 claude, branch `claude/spy-panel-closing-capture-20261230`, base origin/main 9648e3e3. Offline panel only; no live reader, capture or table changes.
  - Why: the first real longer expiry (2026-12-30, #1979) was stored correctly, but the panel would not have used it.
    Another job finished a SPY capture two minutes after the closing run, and the panel took the last capture of the day.
    That happened on 4 of the 12 sessions since 12-14.
  - Change: `spy-vol-panel/4` measures the closing run's own capture, and the last capture only in a session without one.
    An unreadable expiry in a companion refuses that companion instead of raising (left open by the review of #2026).
  - Verified: `tests/test_spy_vol_panel.py`, and on local PostgreSQL 16 `tests/test_spy_vol_panel_reader_pg.py`.
  - Left: a new manifest once enough sessions hold a longer expiry; dividend amounts; contract symbol and multiplier.
