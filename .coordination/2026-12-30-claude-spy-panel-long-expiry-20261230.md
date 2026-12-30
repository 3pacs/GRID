- 2026-12-30 claude, branch `claude/spy-panel-long-expiry-20261230`, base origin/main 763f9ddc. Offline panel only; no live reader, capture or table changes.
  - Why: #1979 stores one SPY expiry at least 35 days out beside the closing capture, but the panel (#1970) did not read
    it, so 30-day volatility and 21-session windows stayed mostly empty (#1132, D2).
  - Change: `spy-vol-panel/3`. The companion batch that names the chosen capture is measured with it when its clocks,
    spot and provider match; `features_known_at` is the later registration; a bad one is left out and named; it is
    never a session's capture. The reader loads its contracts under the same visibility rule. Reference page updated.
  - Verified: `tests/test_spy_vol_panel.py` and, on local PostgreSQL 16, `tests/test_spy_vol_panel_reader_pg.py`; the
    version 2 builder and this one give equal rows on the same test inputs without a companion.
  - Review of dc585f62 (right): two companions were refused before either was checked, so a late or bad second row could
    undo a good one. Each is now checked by itself, refusals are counted apart, and a companion must hold calls and
    puts of one expiry at least 35 days out.
  - Not verified: a real companion batch. The first is due 2026-12-30 at 15:54 New York.
  - Left: a new manifest once enough sessions hold one; dividend amounts; contract symbol and multiplier.
