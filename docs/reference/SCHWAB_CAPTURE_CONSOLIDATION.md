# Schwab call consolidation: preserve coverage before reducing calls

## Dec 1 incident evidence

Both refusals received by the `gex-watch/quote` client were **chain** GETs (15:31:13.785Z and 15:45:17.566Z), not quote GETs. The label covers both endpoints. One quote-client process appears in each preceding 60-second window, with 7/8 quotes and 7/8 chains respectively. Visible combined traffic was 21/28 calls inclusive of the refusal in those windows. This is not the complete provider view, proof of the application limit, or proof that this process caused it. The refusals triggered the existing shared cooldown that Oracle later honored. Do not weaken the cooldown or change credentials.

## Call ownership and required coverage

| Reader | Inputs to preserve | First safe reuse candidate |
|---|---|---|
| GEX live leg | Fresh regular quote, ring-specific short chain with original receipt and exchange clocks | Keep quote cadence independent of chain; warm chain must still pass existing age/coverage gates. Never call it complete wide-chain coverage. |
| GEX wide fallback | Five fully validated seven-day, all-strike windows; no holes | Reuse only a fully covering source with equivalent field/identity/expiry policy. A truncated live ring is not that source. |
| Gamma recorder and Oracle | Recorder: pinned same-day strike-by-time scope, including SPX-specific OI checks. Oracle: fresh cohort captures with existing custody and admission. | Keep separate until exact expiry, strike, freshness, source-rights, and timestamp equivalence is proven. Never use a public/delayed substitute. |
| Native volume and SPY band watcher | Volume: quote total, extended-hours 1m bars and prior sessions. Bands: completed cash-session 1m bars, incl. bounded recovery. | One authorized private wide SPY history capture can cover the watcher's normal window after cash-session filtering, per-consumer completeness checks and exact cutoff verification. Keep recovery separate outside covered windows. Compare quote totals independently. |

## Cutover order

1. Use the existing read-only call ledger to replay one complete session with endpoint, per-client and 1/5/60-second burst counts. Compare a no-429 session too. Do not infer quota or pick a retry cap from two observations.
2. Prove private 1m history parity first. Start with one process and memory-only projected data; no raw disk cache, public route, new entitlement, or provider call from tests. Confirm the producer request parameters against the pinned runtime, and compare watcher OHLCV, missing latest-minute behavior, pre-open/early-close, retries, and recovery against existing consumers. Preserve all timestamps. The included receipt predicate checks identity, explicit window and age only, not bar completeness.
3. Run chain pacing as a separate reviewed change. Stagger wide/recorder work only where its timing contract allows. Reduce ring chain requests only if replay shows unchanged quote continuity, valid ring coverage, and chain age under the existing live gate; otherwise withhold rather than reuse stale. A failed request is not a fresh receipt. Do not broaden fields or windows merely to reduce request count.
4. Validate against a normal session using status/counts, not raw values: all required paths still qualify, no missing completed 1m bar relative to baseline, bounded request budget, no new 429s, and Oracle capture separate from a new forecast receipt. Archive/publish no raw Schwab payload. Coordinate one reviewed release and rollback; only the owner applies.

Source anchors: GRID `7927871d` (`ingestion/options_schwab.py`, `api/gamma_board_schwab.py`, `api/gamma_board_intraday.py`, `scripts/record_gamma_time.py`, `scripts/gex_native_volume_snapshot.py`, `scripts/watch_spy_bands.py`); GEX `20ed5d74` (`src/gex-watch/schwab_leg.py`, `schwab_chain.py`). This PR stages a contract only. It changes no polling or release.

### Private minute-history replay

The existing band parser rejects any response with more than 1,500 rows even
before applying its date filter. The replay reproduces that failure with the
native volume request's multi-session response. The projection sends only the
requested cash-session slice, preserving identities, timestamps and conflicting
rows for the watcher's existing parser. Real native-volume compute and watcher
cycle match the separate-request baseline on a full session and an early close,
including healthy, missing latest, internal gap and conflicting duplicate cases.
The injected history call count goes from two to one; the independent quote
asked for by the volume lane is unchanged.

The replay uses synthetic replies whose shared bars agree by construction. It
proves consumer behavior, not Schwab equivalence between the two parameter sets
or readiness at the different scheduler offsets. Before cutover, compare exact
provider query shapes, cash-window OHLCV and last completed candle publication,
and measure retries at the pinned offsets; use only approved private evidence.
The watcher's normal and recovery calls stay unchanged until then. The new
projection is not called by live code.
