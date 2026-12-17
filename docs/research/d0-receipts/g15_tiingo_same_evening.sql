-- G15 retained evidence (contract d0-contract-v0 §5.1, §9 G15), receipt g15_tiingo_same_evening.
-- READ ONLY. Prices only: no outcome, no D1 event, no row with obs_date outside 2026-01-01..2026-11-25.
-- Source: raw_series rows written by ingestion/tiingo_pull.py (source_catalog.name = 'TIINGO'),
-- series YF:<TICKER>:close (as-traded close) and YF:<TICKER>:adj_close (Tiingo adjClose).
-- Per (series, obs_date) key: O = the session's actual close (16:00 America/New_York; no NYSE
-- early close falls in the window per ingestion/market_calendar.py), D = 20:00 America/New_York
-- on obs_date. value_at_D = the latest SUCCESS row pulled at or before D (what GRID held at D);
-- latest = the latest SUCCESS row today. Run with default_transaction_read_only=on and a
-- statement_timeout. Output: one JSON object.
-- Run once per calendar-month chunk: psql -v lo=YYYY-MM-DD -v hi=YYYY-MM-DD -f <this file>.
-- The whole window in one statement hit the 900 s statement_timeout twice on 2026-12-08
-- (21:37Z and 22:01Z, nothing returned); g15_tiingo_same_evening_combine.py merges the chunks.
-- source_id is a literal: a join on source_catalog.name made the planner bitmap-scan every
-- TIINGO row and the statement hit its 900 s timeout (2026-12-08 21:37Z, nothing returned).
WITH keyed AS (
  -- One pass over raw_series (one reference, so the scan can run in parallel), one row per key.
  SELECT split_part(r.series_id, ':', 3) AS basis,
         split_part(r.series_id, ':', 2) AS ticker,
         r.series_id, r.obs_date,
         (extract(isodow FROM r.obs_date) IN (6, 7)
          OR r.obs_date IN (DATE '2026-01-01', DATE '2026-01-19', DATE '2026-02-16', DATE '2026-04-03',
                            DATE '2026-05-25', DATE '2026-06-19', DATE '2026-07-03', DATE '2026-09-07'))
           AS non_session,
         count(*) FILTER (WHERE r.pull_status <> 'SUCCESS') AS n_nonsuccess,
         count(*) FILTER (WHERE r.pull_status = 'SUCCESS') AS n_rows,
         min(r.pull_timestamp) FILTER (WHERE r.pull_status = 'SUCCESS') AS first_ts,
         (array_agg(r.value ORDER BY r.pull_timestamp, r.id) FILTER (WHERE r.pull_status = 'SUCCESS'))[1] AS first_value,
         (array_agg(r.value ORDER BY r.pull_timestamp DESC, r.id DESC) FILTER (WHERE r.pull_status = 'SUCCESS'))[1] AS latest_value,
         max(r.pull_timestamp) FILTER (WHERE r.pull_status = 'SUCCESS') AS latest_ts,
         (array_agg(r.value ORDER BY r.pull_timestamp DESC, r.id DESC)
            FILTER (WHERE r.pull_status = 'SUCCESS'
                      AND r.pull_timestamp <= ((r.obs_date + TIME '20:00') AT TIME ZONE 'America/New_York')))[1] AS value_at_d,
         max(r.pull_timestamp) FILTER (WHERE r.pull_status = 'SUCCESS'
                      AND r.pull_timestamp <= ((r.obs_date + TIME '20:00') AT TIME ZONE 'America/New_York')) AS ts_at_d,
         ((r.obs_date + TIME '16:00') AT TIME ZONE 'America/New_York') AS o_ts,
         ((r.obs_date + TIME '20:00') AT TIME ZONE 'America/New_York') AS d_ts
  FROM raw_series r
  WHERE r.source_id = 524  -- source_catalog id of 'TIINGO'; the output echoes the name for this id
    AND r.obs_date BETWEEN DATE '2026-01-01' AND DATE '2026-11-25'   -- hard outer bound
    AND r.obs_date BETWEEN CAST(:'lo' AS date) AND CAST(:'hi' AS date) -- this chunk
    AND r.series_id LIKE 'YF:%'
    AND r.series_id ~ '^YF:[^:]+:(close|adj_close)$'
  GROUP BY r.series_id, r.obs_date
),
nonsuccess AS (
  SELECT basis, sum(n_nonsuccess) AS n FROM keyed GROUP BY basis
),
cls AS (
  SELECT *,
         CASE WHEN n_rows = 0 THEN 'no_success_row'
              WHEN non_session THEN 'non_session_obs_date'
              WHEN first_ts < o_ts THEN 'first_pull_before_close'
              WHEN first_ts <= d_ts THEN 'same_evening'
              ELSE 'first_pull_after_deadline' END AS klass,
         CASE WHEN value_at_d IS NULL OR value_at_d = 0 THEN NULL
              ELSE abs(latest_value / value_at_d - 1) END AS rel_rev
  FROM keyed
),
se AS (
  SELECT * FROM cls WHERE klass = 'same_evening'
),
by_basis AS (
  SELECT basis,
    json_build_object(
      'keys_total', count(*),
      'tickers_total', count(DISTINCT ticker),
      'keys_by_class', (SELECT json_object_agg(klass, n) FROM (
           SELECT klass, count(*) AS n FROM cls c2 WHERE c2.basis = c.basis GROUP BY klass) q),
      'keys_with_more_than_one_success_row', count(*) FILTER (WHERE n_rows > 1),
      'keys_latest_differs_from_first', count(*) FILTER (WHERE n_rows > 1 AND latest_value <> first_value),
      'keys_latest_differs_from_first_rel_gt_1e-4', count(*) FILTER (WHERE n_rows > 1 AND first_value <> 0
                                                     AND abs(latest_value / first_value - 1) > 1e-4),
      'keys_latest_differs_from_first_rel_gt_1e-2', count(*) FILTER (WHERE n_rows > 1 AND first_value <> 0
                                                     AND abs(latest_value / first_value - 1) > 1e-2)
    ) AS j
  FROM cls c GROUP BY basis
),
se_stats AS (
  SELECT basis,
    json_build_object(
      'keys', count(*),
      'tickers', count(DISTINCT ticker),
      'sessions', count(DISTINCT obs_date),
      'agree_exact', count(*) FILTER (WHERE latest_value = value_at_d),
      'revised', count(*) FILTER (WHERE latest_value <> value_at_d),
      'revised_rel_gt_1e-9', count(*) FILTER (WHERE rel_rev > 1e-9),
      'revised_rel_gt_1e-4', count(*) FILTER (WHERE rel_rev > 1e-4),
      'revised_rel_gt_1e-2', count(*) FILTER (WHERE rel_rev > 1e-2),
      'revision_rel_max', max(rel_rev),
      'revision_rel_p50_among_revised', percentile_cont(0.5) WITHIN GROUP (ORDER BY rel_rev)
                                         FILTER (WHERE latest_value <> value_at_d),
      'keys_with_more_than_one_success_row', count(*) FILTER (WHERE n_rows > 1),
      'keys_with_rows_after_deadline', count(*) FILTER (WHERE latest_ts > d_ts),
      'first_pull_minutes_after_close_p10', percentile_cont(0.1) WITHIN GROUP (ORDER BY extract(epoch FROM first_ts - o_ts) / 60),
      'first_pull_minutes_after_close_p50', percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM first_ts - o_ts) / 60),
      'first_pull_minutes_after_close_p90', percentile_cont(0.9) WITHIN GROUP (ORDER BY extract(epoch FROM first_ts - o_ts) / 60)
    ) AS j
  FROM se GROUP BY basis
),
before_close AS (
  SELECT basis, json_build_object(
      'keys', count(*),
      'sessions', count(DISTINCT obs_date),
      'latest_differs_from_first', count(*) FILTER (WHERE latest_value <> first_value),
      'minutes_before_close_p50', percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM o_ts - first_ts) / 60),
      'sample', (SELECT json_agg(x) FROM (
          SELECT json_build_object('series_id', b.series_id, 'obs_date', b.obs_date, 'first_ts', b.first_ts,
                                   'first_value', b.first_value, 'latest_value', b.latest_value, 'n_rows', b.n_rows) AS x
          FROM cls b WHERE b.basis = c.basis AND b.klass = 'first_pull_before_close'
          ORDER BY b.obs_date, b.series_id LIMIT 25) s)
    ) AS j
  FROM cls c WHERE klass = 'first_pull_before_close' GROUP BY basis
),
revised_list AS (
  SELECT basis, json_agg(json_build_object(
           'series_id', series_id, 'obs_date', obs_date, 'value_at_d', value_at_d, 'ts_at_d', ts_at_d,
           'latest_value', latest_value, 'latest_ts', latest_ts, 'n_rows', n_rows, 'rel', rel_rev)
           ORDER BY rel_rev DESC NULLS LAST, series_id, obs_date) AS j
  FROM (SELECT * FROM se WHERE latest_value <> value_at_d ORDER BY rel_rev DESC NULLS LAST, series_id, obs_date LIMIT 400) q
  GROUP BY basis
)
SELECT json_build_object(
  'receipt', 'g15_tiingo_same_evening',
  'window', json_build_object('obs_date_from', '2026-01-01', 'obs_date_to', '2026-11-25'),
  'chunk', json_build_object('lo', CAST(:'lo' AS date), 'hi', CAST(:'hi' AS date)),
  'source_id', 524,
  'source_name', (SELECT name FROM source_catalog WHERE id = 524),
  'deadline_rule', 'D = obs_date 20:00 America/New_York; O = obs_date 16:00 America/New_York',
  'nonsuccess_rows', (SELECT json_object_agg(basis, n) FROM nonsuccess),
  'by_basis', (SELECT json_object_agg(basis, j) FROM by_basis),
  'same_evening', (SELECT json_object_agg(basis, j) FROM se_stats),
  'first_pull_before_close', (SELECT json_object_agg(basis, j) FROM before_close),
  'same_evening_revised_top400', (SELECT json_object_agg(basis, j) FROM revised_list)
);
