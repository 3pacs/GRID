SELECT r.obs_date, count(*) AS n_rows, count(DISTINCT r.value) AS n_values,
       (array_agg(r.value ORDER BY r.pull_timestamp DESC))[1] AS latest_value,
       min(r.value) AS min_value, max(r.value) AS max_value,
       min(r.pull_timestamp) AS first_pull, max(r.pull_timestamp) AS last_pull,
       string_agg(DISTINCT r.source_id::text, ',') AS source_ids
FROM raw_series r
WHERE r.series_id = :'sid' AND r.pull_status = 'SUCCESS'
GROUP BY r.obs_date
ORDER BY r.obs_date
