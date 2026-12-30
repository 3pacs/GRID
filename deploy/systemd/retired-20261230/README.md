# Twelve Data price bridge retired (2026-12-30)

`grid-resolved-series-backfill.timer` runs
`scripts/backfill_resolved_series_from_ticker_metrics.sql` from the live release every
day at 06:30 UTC. That file now writes nothing (the reasons are in its header, and in
`docs/reference/PRICE_PANEL_BASIS.md`), so the unit succeeds and does no work.

Nothing here is installed by a deploy. Once the change is live, the operator can disable
the timer on grid-svr:

```bash
sudo systemctl disable --now grid-resolved-series-backfill.timer
```

```bash
systemctl is-enabled grid-resolved-series-backfill.timer
```

Expected: `disabled`. `grid-analytics-snapshots.service` names the service in `After=`.
That only orders two jobs started together, so it keeps working with the timer off.

When the timer is off, a later change can delete the SQL file, its test and the entry in
`tests/postgres_ci_manifest.json`, and drop the `After=` name from
`deploy/systemd/grid-analytics-snapshots.service.template`.
