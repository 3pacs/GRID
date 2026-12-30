- 2026-12-29 claude, branch `claude/spy-vol-panel-20261229`, base origin/main dc62c6b. New files, one CI line; no live reader changes.
  - Why: #1132 (D2) had a diagnostic reader of one capture, but no definitions, no panel, no manifest and no replay examples.
  - Change: `analysis/spy_vol_panel.py` (definitions, admission checks, builder, manifest), `scripts/spy_vol_panel.py`
    (read-only capture of the inputs, and the build), tests, `docs/reference/SPY_VOL_PANEL.md`, the first manifest.
  - Verified: tests in `tests/test_spy_vol_panel.py` and, on local PostgreSQL 16, `tests/test_spy_vol_panel_reader_pg.py`.
    One read-only run on griddb for 2026-10-01 to 2026-12-29: 11 of 62 sessions measured; a second build from the same
    inputs gave the same hashes. Inputs and panel hold private-use quotes and stay on the owner's machine.
  - Review of 9b150d0 (three clock findings, all right), fixed in e6d942d as `spy-vol-panel/2`: the rate is read per
    capture as held at `registered_at`; open, close, split and dividend keep their own receipts and the starting close
    counts toward availability; an impossible quote time drops one contract. Inputs were read again (read-only, same
    as-of) and the manifest rebuilt: every exclusion, rate and variance is unchanged, no rate is stale, replay matches.
  - Not verified: an independent reviewer's rebuild (an acceptance item of #1132).
  - Left: the three capture gaps in the reference page, each needing its own approval; intraday, breadth, level and event
    coverage in the issue's addenda.
