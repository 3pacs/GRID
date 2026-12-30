-- backfill_resolved_series_from_ticker_metrics.sql -- RETIRED 2026-12-30 (R1, #1084)
--
-- This file writes nothing. It used to copy Twelve Data closes from
-- `ticker_metrics_daily` into the `<ticker>_full` price panels of
-- `resolved_series` (added 2026-05-17, while Tiingo was paused).
--
-- Why it is retired
-- -----------------
-- * Wrong basis. Every equity `_full` panel holds the split- and
--   dividend-adjusted close, fed by one series, `YF:<T>:adj_close`
--   (docs/reference/PRICE_PANEL_BASIS.md). The copied closes are not
--   adjusted. hon_full and mmm_full hold 285 such rows (read-only count,
--   2026-12-30). The panels that do hold raw closes
--   (normalization/entity_map.py RAW_CLOSE_FULL_FEATURES) were already
--   excluded, so no panel was left that this copy could correctly feed.
-- * No source. Twelve Data was dropped on 2026-11-23 and its last callers were
--   cut on 2026-12-06 (ingestion/retired_feeds.py).
-- * Still armed. It copied every stored close newer than a panel's last day, so
--   a new `_full` feature, or a panel that fell behind, would have received the
--   old unadjusted closes at the next daily run.
--
-- Prices reach the panels through raw_series and normalization/resolver.py. A
-- panel with a gap needs its adj_close feed repaired, not a copy from here.
--
-- Why the file still exists: grid-resolved-series-backfill.service on grid-svr
-- runs it by name every day at 06:30 UTC and would fail without it. Once the
-- operator has disabled that timer (deploy/systemd/retired-20261230/README.md)
-- the file can be deleted. Rows it wrote earlier are not touched here.
-- tests/test_ticker_metrics_bridge_sql_pg.py checks that it stays read-only.

BEGIN TRANSACTION READ ONLY;

SELECT 'retired 2026-12-30: no rows copied into resolved_series' AS ticker_metrics_bridge;

COMMIT;
