# GRID email alert inventory

## Scope and delivery boundary

This inventory covers repository-defined outbound email templates. A source scan
found two Python SMTP transports: `alerts/email.py` and `scripts/notify.py`.
The draft changes add a short, source-specific recap and a prominent count,
metric, or recorded status before full detail in every template listed below.
They do not change schedules, recipients, enablement flags, triggering thresholds,
SMTP configuration, or historical scoring. They do not establish which templates
are deployed or prove mailbox delivery. No production email was sent to validate
these changes.

## Shared transport and core templates

`alerts/email.py` owns the shared renderer and `_send`, `_send_sync`, and
`_send_in_thread` entry points. Custom report senders below retain their own
summaries rather than receiving a duplicate generic one. HTML-only sections get
readable plain text; explicit plain text and code blocks retain their source.

| Template | Headline and recap | Main callers / scope |
| --- | --- | --- |
| `send_alert` | Alert title and extractive first-line status/numbers, with complete detail | Health alerter, fleet heartbeat, Robinhood operational notifications |
| `alert_on_failure` | Failed source and complete failure context | Ingestion scheduler and realtime flusher |
| `alert_on_failure_with_fix` | Failed source, diagnosis and repair availability; full commands/error below | Ingestion and self-healing alerts |
| `alert_on_regime_change` | Recorded regime transition and supplied confidence | Contract alert handler and pipeline |
| `alert_on_100x_opportunity` | Supplied composite score, direction, heuristic confidence and thesis; not a return claim | Options opportunity events |
| `send_insight` | Insight title and short extractive summary | LLM logger / generated insights |
| `send_agent_report` | Agent status and substantive report summary | Agent runner |
| `send_weekly_review` | Review title and extractive findings | Insight scanner |
| `daily_digest` | Collected decision/source counts, freshness-gated regime and short summaries of available research | Alert scheduler / research digest |
| `alert_on_transition_leaders` | Leader count and leading names; full supplied candidates retained | Training and pipeline reports |
| `alert_on_discovery_insight` | Discovery title and extractive findings | Associations API and pipeline |
| `send_test_email` | Explicit synthetic test status | Manual configuration check |

## Specialized reports using the shared transport

| Template | Headline and recap | Important scope / freshness caveats |
| --- | --- | --- |
| `oracle/report.py` | New prediction rows, model votes and update operations distinguished | Historical signed price-move sums use percentage points, not P/L or portfolio returns. Incomplete counts remain unknown. Cycle time and expiry status are shown. Historical model records remain unreconciled. |
| `scripts/daily_digest.py` | Exact historical issue-record count in a bounded 24-hour window, severity and operational recap | Full totals are queried before the 100-record detail sample; shown sample is labeled. Historical records are not current open incidents. Saved Long Plays age and expired catalysts are explicit. |
| `alerts/hundredx_digest.py` | Selected/eligible/evaluated option counts, cap and leading candidate | Quote/source dates, hypothetical historical results and bounded samples remain distinct from executable prices or realized returns. |
| `alerts/supply_chain_alerts.py` | Detector finding count, structural risk and largest supplied changes | Findings can overlap and are not unique incidents. Missing/failed detector coverage is not all-clear. Source/baseline timestamps are shown when available; acquisition announcements are not closed transactions. Preview and send use the same sections. |
| `alerts/waterfall_watch.py` | Tripped conditions over the four independent checks with usable inputs; "cleared" when an alerted count falls back under 2 | Sent on a change only (new, worse than the last one sent, cleared), decided from the stored briefings by `intelligence.forced_flow_monitor.decide_alert`; a stale chain or unknown regime sends nothing. The briefing is stored as `pending` before the send and marked with the relay's answer after it (`_send_sync`, not the threaded sender); a `pending` or `uncertain` row is not sent again, and nothing is sent when the table cannot be read or written. The compound check is shown on its own line and not counted. Missing inputs are separate from checked-clear. The count is not a probability and is untested against outcomes. The subject and body name the options chain's day, and the body the close the regime was computed at. Built from the owner's Schwab captures: owner's mailbox only. All supplied calendar events are retained with dated/unconfirmed status and snapshot age. |

## Legacy transport and formatters

`scripts/notify.py` retains its existing SMTP selection and notification gates.

- `send_insight_email`: generic notifications, including chat capability-gap/build
  requests and the CLI test, gain an extractive recap above the complete body.
  Plain and HTML MIME parts are both supplied. Already summarized internal
  formatters opt out of a duplicate recap.
- `format_backtest_summary` / `notify_on_pass`: simulated Sharpe, recorded verdict,
  baseline and supplied era coverage lead the full hypothesis, metrics, features
  and era detail. Fractional return/drawdown values render as percentages and are
  explicitly simulation outputs, not a live investment track record.
- `format_daily_digest`: bounded 24-hour historical journal, recorded-PASSED
  hypothesis and drift-record counts precede full detail. Unavailable collectors
  stay unknown instead of becoming zero. Source timestamps are preserved. The PASSED count retains main's creation-date cutoff and legacy-label exclusions; it is not a count of all recorded historical PASSED rows.

## Existing dormant notification paths, deliberately not activated

This pre-existing wiring issue is outside a presentation-only change. Fixing
it would activate notifications, so it requires a separate delivery review.

1. `scripts/autoresearch.py` passes a raw attempt to `notify_on_pass`, but that
   function's existing gate requires the full run result's `passed` flag. The raw
   attempt lacks the flag. Rendering now supports either shape, but the gate is
   unchanged and covered by a regression test.

## Activated since

- `trading/circuit_breaker.py` (2026-12-30): a strategy breaker that opens, or
  opens again on probation, queues one `send_alert` e-mail with severity `error`.
  It names the error's type, not its text.
  It used to import a function that did not exist and hid the error, so no such
  alert was ever sent. An alert that cannot be queued is logged as a warning;
  whether the mail server took it is in the `alerts.email` log lines.

## Verification strategy

Tests use synthetic payloads, mocked SMTP, and SQLite where SQL behavior matters.
Outbound sockets are blocked in the combined local verification harness. Checks
cover unavailable/non-finite values, sample-versus-total labels, preserved long
text, escaping, exact repair-command plain text, stale saved boards, past dates,
and unchanged notification gating. Synthetic local HTML previews supplement
source tests; they do not prove production data quality, email-client rendering,
or delivery. CI results and exact local test counts are recorded in the PR.
