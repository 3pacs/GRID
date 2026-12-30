- 2026-12-29 claude, branch `claude/hyperliquid-funding-20261229`, base origin/main 8380e3585. Source and tests. Nothing was written to griddb; the public API was read once from a workstation with a fake database.
  - `ingestion/altdata/hyperliquid_puller.py` (rewritten): perpetual funding per completed UTC day (sum of 24 hourly settlements, the hours in the payload) and an open-interest snapshot, 20 coins, into `raw_series`. Source `hyperliquid`.
  - Why a rewrite: the old class never ran (its constructor and method did not fit any runner). It also read the venue's hourly rate as an 8-hour rate, so its "extreme" threshold was crossed in 0 of 2,880 hours for BTC, SOL and kPEPE (120 days to 2026-12-29). It asked for PEPE, which the venue lists as kPEPE, and it wrote BUY/SELL rows to `signal_sources` from an untested rule.
  - Now it only measures. No `signal_sources` rows. The public API has no liquidation feed, so liquidations are not covered.
  - Point in time: known from `pull_timestamp` (database clock after the lock and the download). History from the first run is not evidence of what was known then, so `pit_available` is false.
  - `ingestion/smart_scheduler.py`: one entry, every 4 h. `scripts/hermes_operator.py`: the matching `skip_runtime` stub is removed. Both tail pins in `tests/test_hermes_sec_only.py` moved for that and need reviewer acceptance.
  - `normalization/entity_map.py`: BTC, ETH and SOL mapped, NEEDS_REGISTRY, so nothing resolves until a registration migration. `oracle/feature_polarity.py`: polarity 0.
  - Merging starts this feed: grid-hermes runs `PULLER_REGISTRY` and every push deploy restarts it.
  - Left: independent review; the owner's word to merge; then one check that the first run stored 20 days per coin. A 130-day history (`pull_all(days_back=130)`, about six minutes, by hand) would give the one-year baseline its minimum of 120 days.
- Red team at 1228c2f1 (ACCEPT_WITH_NOTES), fixed in the next commit:
  - a bad settlement spoils its own day only (it blocked the coin's whole window);
  - downloads run with no transaction or lock open; the stored days are checked again under the lock;
  - the run stops at the scheduler's deadline (`should_continue`) and a dropped database session costs one step;
  - older gaps are named in the result; more than 4 of 20 tracked coins gone is an error; errors with nothing
    stored is FAILED.
- Second pass at 07bb6386 (ACCEPT_WITH_NOTES), its three cheap notes fixed: every open-interest snapshot is stored
  before the first download; a missing rate spoils its day only; a database error names its type, never the connection.
- Source review at 04842d26, both points taken: each settlement is stored as [epoch ms, rate]; retries respect the
  scheduler's deadline and the venue's Retry-After, and nothing is written once the run is out of time.
- Review at 6f3c4843 (accepted with two notes), both taken: a 4xx other than 408 and 429 is not repeated, and a long
  Retry-After wait checks the deadline every 5 seconds.
