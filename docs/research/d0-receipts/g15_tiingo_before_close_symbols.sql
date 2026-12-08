-- G15 retained evidence, receipt g15_tiingo_before_close_symbols. READ ONLY, prices only.
-- Which TIINGO close series (source_catalog id 524) have a SUCCESS row pulled before the 16:00
-- America/New_York close of its own obs_date, obs_date 2026-01-01..2026-11-25 only. Follows up
-- g15_tiingo_same_evening (433 keys whose first pull was before the close; its sample showed FX only).
SELECT json_build_object(
  'receipt', 'g15_tiingo_before_close_symbols',
  'source_name', (SELECT name FROM source_catalog WHERE id = 524),
  'series', (SELECT json_object_agg(series_id, json_build_object('keys', keys, 'sessions_from', d0, 'sessions_to', d1))
             FROM (
               SELECT r.series_id, count(DISTINCT r.obs_date) AS keys, min(r.obs_date) AS d0, max(r.obs_date) AS d1
               FROM raw_series r
               WHERE r.source_id = 524
                 AND r.obs_date BETWEEN DATE '2026-01-01' AND DATE '2026-11-25'
                 AND r.series_id LIKE 'YF:%'
                 AND r.series_id ~ '^YF:[^:]+:close$'
                 AND r.pull_status = 'SUCCESS'
                 AND r.pull_timestamp < ((r.obs_date + TIME '16:00') AT TIME ZONE 'America/New_York')
               GROUP BY r.series_id) q)
);
