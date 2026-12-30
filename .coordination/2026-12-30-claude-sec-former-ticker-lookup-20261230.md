# 2026-12-30: SEC data for companies that left SEC's ticker file

- Agent: Claude (project thread "Close GRID milestones M2 and R2")
- Branch: `claude/sec-former-ticker-lookup-20261230`
- Base: `622ab9b`
- Issue: #1959

## What changed

- `ingestion/altdata/sec_issuer_lookup.py` (new) finds a ticker's SEC company
  number from, in order: the reviewed file, the recorded successor of a renamed
  ticker, SEC's ticker file, the CIK of the company's stored snapshot. SEC's
  file alone is no proof for a ticker recorded as renamed, acquired, delisted or
  a foreign listing: tickers get reused. Without other proof it is not pulled
  (`UNPROVEN_ISSUER`).
- `store/sec_financial_snapshots.py` refuses a snapshot for another CIK than the
  stored one, checked under the company's lock.
- `ingestion/altdata/sec_former_tickers.yaml` (new) holds 26 companies, each with
  the Form 4 that ties its ticker to its CIK in SEC's own quarterly tables.
- `ingestion/altdata/sec_xbrl_financials.py` uses it. `_stored_snapshot_actors`
  became `_stored_snapshot_ciks`. The "CIK lost" failure is gone, because that
  company is now pulled. The run summary has `found_without_sec_file` in place of
  `cik_lost`, and each success row names its `cik_basis`.

## Effect after a merge

The next pulls store verified snapshots for the recovered companies, and those
replace their older, unverified rows in what GRID serves. The old rows stay in
the table. This change writes nothing by itself.

## Left

- BITF: no filing read yet that ties the ticker to a CIK.
- BEP, BN and SYY: SEC's file names a new holding company without financial
  facts yet, so their pulls fail. Once it has facts, the writer will refuse
  them until a person decides how the two histories join.
- DD and HON are not in SECTOR_MAP; ASC and MT are refused by the period check.
