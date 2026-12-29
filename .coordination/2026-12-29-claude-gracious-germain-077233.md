- 2026-12-29 — claude — branch `claude/gracious-germain-077233`, base `84cfa9b6` (origin/main); main `ca456d47`
  merged in before the third push (no shared files)
  - What changed (#1311: a daily refresh of the S&P 500 member list, so breadth does not go stale):
    - `ingestion/sp500_membership.py` (new): which member file a live reader opens. The runtime file named by
      `GRID_SP500_MEMBERSHIP_PATH` when it is there, passes its checks, extends the committed file's history and is
      not older; the committed `config/sp500_membership.json` otherwise, with the reason. A problem with the runtime
      file never raises.
    - `scripts/build_sp500_membership.py --runtime`: the refresh. Starts from the file a reader would use, downloads
      the change history and works out any new change, then downloads the current list of members (one page
      revision, MediaWiki API). Only when the current list equals the history's last member set does it append,
      move `checked_through`, check the result and replace the runtime file in one step. Never writes the
      committed file, never takes a local file or `--rebuild`. Exit 0 current, 2 not configured or write failed,
      3 a source unreachable, 4 a source or the result refused, 5 unconfirmed (the two sources differ); on 2 to 5
      the runtime file is untouched. A result whose `checked_through` would be before the stored file's is refused.
      A path in a release tree, the releases directory or a checkout is refused.
    - Second head, after the focused review on the PR (an unchanged, reachable but stale history would have moved
      `checked_through` every day): the corroboration above; both reads recorded in the file's `checked` note and
      in the run's JSON line (history sha256 and last row; list revision, revision time, sha256); the wider path
      guard; `membership.checked` and a receipt-only `unconfirmed_estimate` in the market-state member-panel
      receipt (breadth with the last known members carried past the last known day; the variable never takes it).
      A hand run (the committed file) still confirms from the history alone; its note has no `current_list`.
    - Third commit, after the reviewer's recheck: a change appended by a later run on a day already confirmed
      kept the earlier run's hashes in `checked`. The note is now rewritten with the appending run's reads; a
      same-day repeat with nothing new still writes nothing.
    - Readers: breadth switches (`intelligence/regime/market_state.py`, `features/true_breadth.sp500_members_on`).
      The receipt (`source_lineage.member_panel.membership`) gains `origin`, `runtime`, `committed_sha256` and
      `checked`; the panel receipt gains `unconfirmed_estimate`.
      The DIX writer, the Tiingo routine list and backfill, and the edge-stream universes are unchanged: they read
      the committed file. Reasons in `docs/reference/MARKET_STATE_RECORD.md`, "Member file".
    - `deploy/systemd/grid-sp500-membership.{service,timer}.template`: every day at 21:05Z and 22:35Z (after the
      close, before the 21:15Z provisional and 23:15Z decision records). Templates only.
    - `config.py`, `.env.example`, `api/settings_exposure.py`: the setting, blank by default.
    - Docs: `docs/reference/MARKET_STATE_RECORD.md` ("Member file", Members, Receipt), `docs/SERVER-SERVICES.md`.
  - Verified: `tests/test_sp500_membership.py` (new, 49 tests, 97 cases; both downloads are given as text and
    `urlopen` fails any test that reaches it). It covers the review's cases: an unchanged history with a current
    list that lost or gained a name never moves the day; with a matching list it moves; a new dated change is
    appended only with the list behind it, in one replace; an unreachable list keeps the file and names the
    reason; a list that cannot be read whole is refused; the temp release layout for the path guard. The verify
    run over the 209 test files that name the changed modules: 6,317 passed, 364 skipped, 1 failed
    (`tests/test_astrogrid_engine_runs.py`, a Node module-loading error on the development machine, the same
    alone, none of the changed code). Guards: gating ruff selection clean, no literal secrets, 59 guard tests.
    One run of `--runtime` against both live public sources into a scratch directory: exit 0, `written`, no
    change appended, history last row 2026-12-21 (503 members), current list revision of 2026-12-23 (503
    members, equal), `checked_through` 2026-12-29; a second run `already_current`; a path beside the checkout
    refused (exit 2); the committed file byte-identical before and after.
  - Not verified: the unit on the server (not installed), and a nightly record that names the runtime file.
  - Left for the owner: the merge; then the install (a directory outside the release trees, the setting in the
    server's env file, the two units; lines in the service template's header). Until the install nothing changes:
    with the setting blank every reader opens the committed file as before.
  - Left open: the DIX writer and the Tiingo routine list still read the committed file, so a member the runtime
    file adds gets a nightly close only if another list requests it or once the committed file has it; breadth
    counts it as not observed until then (about 25 such names fit above the 95 % floor). Moving either reader is
    the owner's decision. A hand run of the builder is not corroborated by the current list. Nothing alerts on
    several `unconfirmed` days in a row beyond the failed unit and `stale` breadth. Both sources are kept by hand
    and can be late together. `docs/MODULE_INVENTORY.md` was not regenerated (generated 2026-11-08 on main).
