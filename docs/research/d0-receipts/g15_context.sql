-- G15 retained evidence (contract d0-contract-v0 §5.1, §9 G15; issue #1129), receipt g15_context (SQL part).
-- READ ONLY. For the tickers whose generation close differed from GRID's held close in g15_vintage_vs_held
-- (SUPN, KPTI, DYNR, FNMA, FMCC, CSBB): when GRID first and last pulled each 2026 close key, and how many rows
-- it holds. obs_date 2026-09-01..2026-11-19 only; prices are not selected. Source id 524 (TIINGO).
SELECT split_part(series_id, ':', 2) AS ticker, obs_date, count(*) AS rows,
       min(pull_timestamp) AS first_pull, max(pull_timestamp) AS last_pull
FROM raw_series
WHERE source_id = 524 AND pull_status = 'SUCCESS'
  AND series_id IN ('YF:SUPN:close', 'YF:KPTI:close', 'YF:DYNR:close', 'YF:FNMA:close', 'YF:FMCC:close', 'YF:CSBB:close')
  AND obs_date BETWEEN DATE '2026-09-01' AND DATE '2026-11-19'
GROUP BY 1, 2 ORDER BY 1, 2;
