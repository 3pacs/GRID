- 2026-12-29 — claude — branch `claude/gracious-germain-077233`, base `84cfa9b6` (origin/main)
  - What changed (#1311: a daily refresh of the S&P 500 member list, so breadth does not go stale):
    - `ingestion/sp500_membership.py` (new): which member file a live reader opens. The runtime file named by
      `GRID_SP500_MEMBERSHIP_PATH` when it is there, passes its checks, extends the committed file's history and is
      not older; the committed `config/sp500_membership.json` otherwise, with the reason. A problem with the runtime
      file never raises.
    - `scripts/build_sp500_membership.py --runtime`: the refresh. Starts from the file a reader would use, downloads
      the source, appends and confirms, checks the result, replaces the runtime file in one step. Never writes the
      committed file, never takes a local file or `--rebuild`. Exit 0 current, 2 not configured or write failed,
      3 source unreachable, 4 source or result refused; on 2, 3 and 4 the runtime file is untouched. A result whose
      `checked_through` would be before the stored file's is refused.
    - Readers: breadth switches (`intelligence/regime/market_state.py`, `features/true_breadth.sp500_members_on`).
      The receipt (`source_lineage.member_panel.membership`) gains `origin`, `runtime` and `committed_sha256`.
      The DIX writer, the Tiingo routine list and backfill, and the edge-stream universes are unchanged: they read
      the committed file. Reasons in `docs/reference/MARKET_STATE_RECORD.md`, "Member file".
    - `deploy/systemd/grid-sp500-membership.{service,timer}.template`: every day at 21:05Z and 22:35Z (after the
      close, before the 21:15Z provisional and 23:15Z decision records). Templates only.
    - `config.py`, `.env.example`, `api/settings_exposure.py`: the setting, blank by default.
    - Docs: `docs/reference/MARKET_STATE_RECORD.md` ("Member file", Members, Receipt), `docs/SERVER-SERVICES.md`.
  - Verified: `tests/test_sp500_membership.py` (new, 38 tests, 79 cases; the download is given as text and
    `urlopen` fails any test that reaches it) and the existing builder, breadth, DIX, Tiingo-coverage, edge-stream,
    market-state, settings and systemd-template tests pass locally. One run of `--runtime` against the live public
    source into a scratch directory: exit 0, `written`, no change appended, `checked_through` 2026-12-29; a second
    run `already_current`; the committed file byte-identical before and after.
  - Not verified: the unit on the server (not installed), and a nightly record that names the runtime file.
  - Left for the owner: the merge; then the install (a directory outside the release trees, the setting in the
    server's env file, the two units; lines in the service template's header). Until the install nothing changes:
    with the setting blank every reader opens the committed file as before.
  - Left open: the DIX writer and the Tiingo routine list still read the committed file, so a member the runtime
    file adds gets a nightly close only if another list requests it or once the committed file has it; breadth
    counts it as not observed until then (about 25 such names fit above the 95 % floor). Moving either reader is
    the owner's decision. `docs/MODULE_INVENTORY.md` was not regenerated (generated 2026-11-08 on main).
