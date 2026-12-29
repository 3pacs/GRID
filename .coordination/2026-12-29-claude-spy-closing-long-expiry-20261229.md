- 2026-12-29 claude, branch `claude/spy-closing-long-expiry-20261229`, base origin/main 4613775b.
  - Why: #1132 (D2). SPY's closing capture keeps 12 expiries, ending 23 to 35 days out, so 30-day volatility and
    21-session windows can't be measured, and a missed day can't be recovered.
  - Change: `ingestion/options_long_expiry.py` keeps the nearest expiry at least 35 days out from the response the closing
    run already downloads, as a separate batch that never ranks as the day's latest. `scripts/run_options_closing.py`
    calls it after the closing batch commits. `ingestion/options.py`: the two INSERT statements and the row shape moved
    to module level so both writers share them; no behaviour change.
  - Verified: `tests/test_options_long_expiry.py`, and `tests/test_options_long_expiry_pg.py` on local PostgreSQL 16 (the
    real runner and writer; the day's chain and signals are equal with and without it). Added to the append-only CI step.
  - Review of e497a9f2 (2026-12-29): the writer-policy count now leaves the extra batch out; the live selectors and the
    #1583 backfill read are tested against it; one per closing batch, a repeat answers ALREADY_STORED or CONFLICT; the
    ordinal read and the write have time limits.
  - Not verified: a live run. Nothing was run against Schwab or written on grid-svr.
  - Activation: `grid-options-closing.service` is a oneshot run by its timer from the release tree, so the first 15:54
    New York run after a deploy uses it. No restart, unit change or migration.
  - Left: the SPY panel (GRID#1970) has to read the companion batch, once both are merged.
