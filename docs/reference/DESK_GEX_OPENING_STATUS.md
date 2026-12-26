# Owner-only SPY GEX opening status (#1164)

The existing 09:00 ET brief stays immutable and continues reading the filtered
public-compatible surface. Missing private GEX in that brief is not an outage
diagnosis. This card is a separate **status-only** manual preview. It does not
replace the brief, write a file, schedule a job, or call a broker.

```sh
python3 -B -m unittest discover -s tests -p test_desk_gex_opening_status.py -v
python3 -B -O -m unittest discover -s tests -p test_desk_gex_opening_status.py -v
python3 -B -m scripts.desk_gex_opening_status --json
```

The last command never fetches anything and reports `disabled`. This draft
does not install or invoke any command on a host.

## Owner-only smoke after scoped review

Claude verifies the exact kit, rights/custody, and authenticated owner access.
After Anik approves the smoke scope, the operator can use the reviewed source
in the existing private, grid-svr-local terminal during the first five minutes
of a pinned XNYS session, including a known private-source-ready interval:

```sh
timeout -k 1s 5s python3 -B -m scripts.desk_gex_opening_status --check-private-loopback --json
```

One invocation, zero retries. Do not publish, email, or tee output into a public
surface. The literal loopback route does not accept URL overrides, credentials,
proxies, redirects or falling back to delayed/public data. If no qualifying
snapshot is present, `unavailable` and a bounded reason is the correct result;
a command timeout is not fresh. For the private card, only after-open SPY
chain + receipt + model clocks within the producer limit qualify. The
timestamped output is point-in-time; never present a retained card as live.
This is not evidence for backtests, trading, or real-time level custody.

Release gate: review the fixed route against its installed owner-only scope,
confirm the existing public / Muse projection stays filtered, verify the clock
provenance in one scoped real observation, and capture the exact kit/release
identity. Do not activate a timer or change either public or pre-open routes as
part of this change. No rollback action is needed for a local smoke; stop after
one command. Any later deployment is a separate Claude-verified, Anik-applied
release decision.
