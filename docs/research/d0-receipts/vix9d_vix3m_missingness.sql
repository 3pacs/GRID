-- Every stored row of the two series, any source and any status, as pulled by the cutoff. No index value is read.
SELECT r.series_id,
       r.source_id,
       sc.name AS source_name,
       r.pull_status,
       r.obs_date,
       count(*) AS n_rows,
       count(DISTINCT r.value) AS n_values,
       count(*) FILTER (WHERE r.obs_date > (r.pull_timestamp AT TIME ZONE 'America/New_York')::date) AS n_dated_after_pull,
       (min(r.pull_timestamp) AT TIME ZONE 'UTC')::date AS first_pull_utc_date
FROM raw_series r
LEFT JOIN source_catalog sc ON sc.id = r.source_id
WHERE r.series_id IN ('CBOE:VIX9D', 'CBOE:VIX3M')
  AND r.obs_date <= DATE '2026-12-28'
  AND r.pull_timestamp <= TIMESTAMPTZ '2026-12-29 22:00:00+00'
GROUP BY 1, 2, 3, 4, 5
ORDER BY 1, 5, 2, 4
