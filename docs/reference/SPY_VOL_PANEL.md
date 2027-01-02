# SPY volatility panel (`spy-vol-panel/4`)

One row per NYSE session: what SPY options implied at that close, and what SPY then did. Issue #1132, milestone D2.
It is a measurement for diagnostics. It holds no fills, no strategy returns, no forecast and no dealer positions.

| Part | Where |
|---|---|
| Definitions, checks, builder, manifest (pure) | `analysis/spy_vol_panel.py` |
| Reader and command | `scripts/spy_vol_panel.py` |
| Replay examples and known answers | `tests/test_spy_vol_panel.py`, `tests/test_spy_vol_panel_reader_pg.py` |
| Manifest of the first run (version 2) | `docs/research/d2-spy-vol-panel/manifest-20261229.json` |

The rules live in `DEFINITIONS` in the module, with a hash in every manifest. Changing one is a new version.

## What GRID held on 2026-12-29

Measured read-only for 2026-10-01 to 2026-12-29, 62 sessions.

| Input | Held | What it can't show |
|---|---|---|
| SPY option captures, 10-01 to 11-19 | 35 sessions, public feeds (Cboe, Yahoo) | No quote time per contract; no spot time before 11-10; from 11-10 the Cboe spot is about 15 minutes old |
| 2026-11-20 | nothing stored | Can't be recovered from GRID's own captures |
| SPY option captures, 11-23 to 12-29 | 26 sessions with a private-use capture | Private to the owner. Quote time per contract is stored; half the quotes are 3 to 5 seconds old |
| Closing capture (about 6 minutes before the close) | since 12-14 | Before it, the last capture was usually 17 to 96 minutes before the close |
| Expiries per capture | the nearest 12 | They end 15 to 35 days out, so a 30-day or 21-session window often has no expiry behind it |
| SPY daily open and close (Tiingo) | every finished session to 12-28 | Received the same evening |
| SPY cash dividends | none stored | The adjusted close is stored once, the same evening, so it never shows a later dividend |
| 3-month bill rate (`DTB3`) | daily | A discount-basis quote, used as the rate; at these maturities the difference is far below the quote spread |
| Contract symbol, multiplier, open-interest publication time | not stored | Multiplier 100 is an assumption; open interest is labelled the previous session's |

**Result: 11 of 62 sessions can be measured (12-14 to 12-29).** The public cohort alone gives none.

| Window after the close | Implied | Realized | Both |
|---|---|---|---|
| 1 session | 11 | 59 | 8 |
| 5 sessions | 11 | 51 | 1 |
| 21 sessions | 2 | 34 | 0 |

The other sessions are listed by day and reason in the manifest. Eleven sessions support no conclusion about volatility.

## Rules, and why

- **One capture per session**: the closing run's own (`options_closing`), completed at or before the cash close and at
  most 10 minutes before it. In a session without one, the last capture of any job completed by then. The choice looks
  at clocks and the kind of capture only. Up to version 3 it was always the last capture: on four of the twelve
  sessions from 12-14 to 12-30 another job finished after the closing run, which moved the measuring time by up to four
  minutes and, on 12-30, lost the longer expiry.
- **Longer expiry** (version 3): since 2026-12-30 the closing run also stores one expiry at least 35 days out, from the
  same provider response, as its own batch (`ingestion/options_long_expiry.py`). The panel adds it to the capture it
  names in `companion_of`, when clocks, spot and provider match and it holds calls and puts of exactly one expiry, 35
  or more days out, that the capture lacks. It never stands in for a session's capture. Each batch is checked by itself:
  one that fails, or was registered after the close, is left out and counted by reason under `long_expiry_refused`, and
  doesn't displace a good one. Two good ones are both left out. The capture is measured either way. Open interest stays the closing capture's own. A session without a longer
  expiry is measured exactly as in version 2.
- **Clocks**: features are known at the capture's `registered_at`, or the longer expiry's when that is used and later.
  Both must be at or before the close. The target window opens at the close.
- **Price receipts**: each open and close keeps its own. A close counts only when received at or after its session's
  close, an open at or after its open. The target is available at the latest receipt of anything it uses: the starting
  close, every later open and close, and any split or dividend. A price or action without a receipt is refused, and the
  reason says so.
- **Rate**: read once per capture, as GRID held it at `registered_at`, so a later revision neither replaces nor hides
  the value a capture could have used. The row states the rate's day, receipt and age. Over 7 days old it is still used,
  labelled `stale`, and counted in the manifest.
- **Quotes**: a bid above zero, an ask at or above it, a spread of at most 50 % of the mid (or five cents), and a
  provider quote time within 60 seconds of the capture. A capture without quote times is excluded, not assumed fresh.
  An unreadable or impossible quote time drops that contract only.
- **Expiry**: ends at the cash close of its session, 13:00 on an early close. The forward comes from put-call parity at
  the strikes nearest the money. It must agree across strikes (0.2 %) and with the spot (1 %), which catches a chain
  and a spot from different moments, or an unadjusted split.
- **Arbitrage**: checked at the quoted bid and ask. An expiry with a vertical or butterfly that pays to hold is refused.
  Mids that break convexity inside the spread are noise and are left alone.
- **Volatility**: out-of-the-money mids, Black on the forward, ACT/365. At-the-money is at strike = forward. 25-delta
  uses each strike's own volatility. Between expiries, total variance is linear in time. Nothing is extrapolated.
- **Realized**: squared close-to-close log returns, dividends and splits included, with overnight and intraday parts
  apart. The two parts differ from the total by the cross term. Annualized with 252 sessions.
- **Comparing them**: implied and realized *total* variance, neither annualized, which avoids mixing the 365-day and
  252-session conventions. The windows are near-matched, not the same: both end at the same close, but the implied side
  starts at the capture, up to 10 minutes before the close where the realized side starts. `lead_seconds` states the gap.
- **Dividends**: SPY goes ex on the third Friday of March, June, September and December (the session before when that
  Friday is closed). A window holding that session is withheld until the amount is given.
- **Only SPY**: SPX, SPXW, XSP and QQQ are refused by name.

SPY options are American and settle in shares. The European model is close for the out-of-the-money, short-dated
contracts used here; it is not exact around a dividend.

## Hard-coded assumptions elsewhere in GRID (reviewed, not changed)

| Where | Assumption | Effect |
|---|---|---|
| `analysis/vol_surface.py` | rate 5 %, no dividend | With bills near 4.3 % and SPY yielding about 1.2 %, its 30-day forward is about 0.15 % too high |
| `analysis/vol_surface.py`, `detect_arbitrage` | total variance must be convex in strike; calls and puts mixed; strike gaps ignored | That is not the no-arbitrage condition, which is on option prices. Its flags are not used here |
| `physics/dealer_gamma.py` | rate 5 %; assumed dealer sign | Not an input of this panel |
| `analysis/factory_options.py` | rate 4 %, yield 1.2 % | Only its volatility solver is used here, with this panel's own forward and rate |
| `store/options_iv.py` wings | fixed 90 % and 110 % strikes | A different measure from 25-delta. Never joined to this panel's skew |

## What to capture from now on

1. Each SPY dividend amount, dated by its ex-dividend session.
2. The OCC symbol and multiplier with each contract, and when open interest was published.

An expiry at least 35 days out was on this list; the closing run stores one since 2026-12-30 (GRID 1979).

Each changes a live capture or a table, so each needs its own approval. For a claim about fills, bid and ask *sizes* and
quotes at the decision minute are also needed; this panel makes no such claim.

## Run it

```bash
python scripts/spy_vol_panel.py capture --start 2026-10-01 --end 2026-12-29 --as-of 2026-12-29T22:30:00Z --out inputs.json
python scripts/spy_vol_panel.py build --inputs inputs.json --out panel.json --manifest manifest.json
```

`capture` is one read-only transaction. It reads public captures only; `--owner-private` adds the owner's private-use
ones. The inputs and the panel hold quotes, so the command writes them owner-only and refuses a path inside a git
checkout. The manifest holds counts, days and hashes, and can be shared.

To check a run, build again from the same inputs file at the same commit: `inputs_sha256` and `rows_sha256` must match.
