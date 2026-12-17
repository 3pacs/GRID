# QuiverQuant and Twelve Data retired (2026-12-06)

Owner decision 2026-12-06 (Anik): "cut quiver, turn off both pullers, make sure
to cancel the services". The code side is `ingestion/retired_feeds.py` and the
callers it names. This directory holds the unit side. Nothing here is installed
by a deploy: `scripts/check_systemd_unit_drift.sh` reads only the top level of
`deploy/systemd/` and never touches drop-ins. The operator runs the block below.

## What changes on grid-svr

| Unit | Before | After |
|---|---|---|
| `grid-td-backfill.timer` (04:30Z) | Twelve Data closes for gem tickers | **disabled**; its gem cohort moved into `grid-td-universe-backfill` |
| `grid-td-backfill.service` | `td_backfill_gem_tickers.py` called Twelve Data | the script only delegates to `close_backfill_universe.py gem` (no paid call) if anything still starts it |
| `grid-td-universe-backfill.timer` (22:00Z) | universe cohort | universe, then gem cohort, both from stored Tiingo closes; description drop-in |
| `grid-gem-watchlist-coverage.timer` (hourly) | Polygon news + Twelve Data prices | Polygon news only; description drop-in |
| SmartScheduler `quiverquant`, `congressional` (grid-hermes) | pulled every 12 h / daily | held (`hold_reason`); takes effect on the push deploy's grid-hermes restart |
| grid-scheduler `Congress_Trading` | registered | held via `hold_reason_for("congressional")`; takes effect only after `activate_scheduler` |

There was no QuiverQuant-only timer. `grid-causal-links`, `grid-dollar-flows` and
the flow materializer also read Form 4 and other live sources, so they stay; they
read QuiverQuant history and report the feed as retired.

## Operator commands (after the PR is merged and deployed)

Not during the generation-Z window (Sun 2026-12-06 17:05Z freeze, 18:15Z–00:00Z).

```bash
ssh grid-svr
```

```bash
sudo systemctl disable --now grid-td-backfill.timer
```

```bash
R=/data/grid_v4/grid_release/deploy/systemd/retired-20261206; for u in grid-td-universe-backfill grid-gem-watchlist-coverage; do for f in "$R/$u.service.d/"*.conf; do sudo install -D -m 0644 "$f" "/etc/systemd/system/$u.service.d/$(basename "$f")"; done; done; sudo systemctl daemon-reload
```

```bash
systemctl is-enabled grid-td-backfill.timer; systemctl list-timers --all --no-pager | grep -E 'grid-td-|gem-watchlist'
```

Expected: `disabled`, then only `grid-td-universe-backfill.timer` and
`grid-gem-watchlist-coverage.timer` listed.

`sudo systemctl disable --now grid-td-backfill.timer` is safe to run before the
merge too: until then the timer's script still calls Twelve Data, and disabling
it only stops that.

### grid-scheduler (Anik's step)

grid-scheduler runs from a pinned release, so the `Congress_Trading` hold reaches
it only through the deploy workflow's one-time activation
(`activate_scheduler=true`, `acknowledge_scheduler_interruption=true`) or, since
2026-12-17, the weekly automatic activation (Sunday 02:00 UTC). Until then
it keeps calling QuiverQuant's congresstrading endpoint once a day, and gets an
auth error once the subscription ends.

### After the subscriptions end

Remove the `QUIVERQUANT_API_KEY` and `TWELVEDATA_API_KEY` lines from
`/etc/grid/grid.env`, `/home/grid/grid_v4/grid_repo/.env` and
`/data/grid_v4/astrogrid_dedup/.env` (all three carry them). Nothing in GRID reads
them any more except the manual, hash-pinned VS1 price-admission probe, which
fails closed without the Twelve Data key. Services pick the change up at their
next restart.

## Bringing a feed back

Remove it from `RETIRED_FEEDS` in `ingestion/retired_feeds.py`, lift the
registry holds, restore the callers in a reviewed change, and re-enable the units.
