-- G15 retained evidence (contract d0-contract-v0 §5.1, §9 G15; issue #1129), receipt g15_vintage_vs_held.
-- READ ONLY. Prices only: no outcome, no D1 event, no row with obs_date outside 2026-01-01..2026-11-19
-- (2026-11-19 is the last day of the named Tiingo vintage). Same source, series and clocks as
-- g15_tiingo_same_evening.sql: raw_series rows written by ingestion/tiingo_pull.py (source id 524, TIINGO),
-- as-traded close series YF:<TICKER>:close only. O = obs_date 16:00 America/New_York (no NYSE early close
-- falls in the window), D = obs_date 20:00 America/New_York.
-- One output line per (ticker, obs_date) session key, tab-separated:
--   ticker, obs_date, class, value_at_d, first_value, latest_value
-- class: same_evening (first pull after O and at or before D), after_deadline (first pull after D),
-- before_close (first pull before O). value_at_d = the latest SUCCESS row pulled at or before D (empty if none).
-- Run once per batch of series with default_transaction_read_only=on and a statement_timeout:
--   psql -v series=YF:AAA:close,YF:BBB:close,... -f <this file>   (runner g15_vintage_vs_held_run.sh, which
--   names the close series of every ticker the store's companies with 2026 rows carry, 500 per batch).
-- Read by series through the (series_id, obs_date, pull_timestamp) SUCCESS index: a read by obs_date month
-- (first form of this receipt) hit the 600 s statement_timeout on January 2026 under a load average of 27
-- on 2026-12-11 (20:06Z; one day alone took 169 s), so the series form is the one run.
-- The rows go straight into g15_vintage_vs_held_combine.py on the same host and are not kept; only the
-- combine's aggregate JSON is retained.
SELECT split_part(r.series_id, ':', 2) AS ticker,
       r.obs_date,
       CASE WHEN min(r.pull_timestamp) < ((r.obs_date + TIME '16:00') AT TIME ZONE 'America/New_York') THEN 'before_close'
            WHEN min(r.pull_timestamp) <= ((r.obs_date + TIME '20:00') AT TIME ZONE 'America/New_York') THEN 'same_evening'
            ELSE 'after_deadline' END AS klass,
       (array_agg(r.value ORDER BY r.pull_timestamp DESC, r.id DESC)
          FILTER (WHERE r.pull_timestamp <= ((r.obs_date + TIME '20:00') AT TIME ZONE 'America/New_York')))[1] AS value_at_d,
       (array_agg(r.value ORDER BY r.pull_timestamp, r.id))[1] AS first_value,
       (array_agg(r.value ORDER BY r.pull_timestamp DESC, r.id DESC))[1] AS latest_value
FROM raw_series r
WHERE r.source_id = 524
  AND r.pull_status = 'SUCCESS'
  AND r.obs_date BETWEEN DATE '2026-01-01' AND DATE '2026-11-19'   -- hard outer bound
  AND r.series_id = ANY (string_to_array(:'series', ','))           -- this batch
  AND extract(isodow FROM r.obs_date) NOT IN (6, 7)
  AND r.obs_date NOT IN (DATE '2026-01-01', DATE '2026-01-19', DATE '2026-02-16', DATE '2026-04-03',
                         DATE '2026-05-25', DATE '2026-06-19', DATE '2026-07-03', DATE '2026-09-07')
  AND r.series_id LIKE 'YF:%'
  AND r.series_id ~ '^YF:[^:=]+:close$'
GROUP BY r.series_id, r.obs_date;
