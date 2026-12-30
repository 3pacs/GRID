# 2026-12-30: D1 reconcile catches up a day whose SEC index came late

- Agent: Claude (project thread "Build GRID's permanent company list")
- Branch: `claude/d1-reconcile-late-index-20261230`, on main `32b4ba813` (GRID #1129)
- What happened: `grid-d1-edgar-reconcile` ended `FAILED` on 2026-12-30 at 11:15 UTC (HTTP 403), because the SEC had
  not published its daily form index for 2026-12-29. It was still missing at 17:50 UTC. `grid-d1-morning-check` then
  read red, rightly. The unit only asks for yesterday, so no later run would have come back to 2026-12-29.
- What changed: `ingestion/d1_forward/reconcile_owed.py` lists the days with no `OK` reconcile. The unit's template
  runs yesterday, then those of the last 14 days. The morning check is red while any day is owed, and names the older
  ones, which need a hand run. No file of
  `docs/research/d1-qualified-versions.json` changed.
- What was verified: see the pull request. The server was only read.
- What is left: review and merge. After the deploy the owner installs the changed unit (copy the service template,
  `daemon-reload`). Until then a hand run of 2026-12-29 is possible once the index is out (runbook §7).
