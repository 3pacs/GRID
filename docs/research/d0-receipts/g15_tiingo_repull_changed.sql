-- G15 retained evidence, receipt g15_tiingo_repull_changed (answers review finding 2 on #1584).
-- READ ONLY. Prices only: no outcome, no D1 event, obs_date 2026-01-01..2026-11-25 only.
-- Lists every TIINGO (source_catalog id 524) as-traded close key YF:<T>:close with more than one
-- SUCCESS row whose latest value differs from its first value: the 106 keys counted by
-- g15_tiingo_same_evening (keys_latest_differs_from_first). One JSON object per chunk:
-- psql -v lo=YYYY-MM-DD -v hi=YYYY-MM-DD -f <this file>, run by g15_tiingo_same_evening_run.sh.
WITH keyed AS (
  SELECT r.series_id, r.obs_date,
         count(*) AS n_rows,
         min(r.pull_timestamp) AS first_ts,
         max(r.pull_timestamp) AS latest_ts,
         (array_agg(r.value ORDER BY r.pull_timestamp, r.id))[1] AS first_value,
         (array_agg(r.value ORDER BY r.pull_timestamp DESC, r.id DESC))[1] AS latest_value,
         count(DISTINCT r.value) AS distinct_values
  FROM raw_series r
  WHERE r.source_id = 524  -- source_catalog id of 'TIINGO'; the output echoes the name for this id
    AND r.obs_date BETWEEN DATE '2026-01-01' AND DATE '2026-11-25'   -- hard outer bound
    AND r.obs_date BETWEEN CAST(:'lo' AS date) AND CAST(:'hi' AS date) -- this chunk
    AND r.series_id LIKE 'YF:%'
    AND r.series_id ~ '^YF:[^:]+:close$'
    AND r.pull_status = 'SUCCESS'
  GROUP BY r.series_id, r.obs_date
)
SELECT json_build_object(
  'receipt', 'g15_tiingo_repull_changed',
  'source_name', (SELECT name FROM source_catalog WHERE id = 524),
  'chunk', json_build_object('lo', CAST(:'lo' AS date), 'hi', CAST(:'hi' AS date)),
  'keys', (SELECT coalesce(json_agg(json_build_object(
              'series_id', series_id, 'obs_date', obs_date, 'n_rows', n_rows, 'distinct_values', distinct_values,
              'first_ts', first_ts, 'first_value', first_value, 'latest_ts', latest_ts, 'latest_value', latest_value)
              ORDER BY series_id, obs_date), '[]'::json)
           FROM keyed WHERE n_rows > 1 AND latest_value <> first_value)
);
