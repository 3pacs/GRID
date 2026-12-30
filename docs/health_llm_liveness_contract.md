# What GRID's health check says about the local language model

`GET /api/v1/system/health` reports what a background check in grid-api last
saw. The request itself contacts no model, builds no client and changes no
provider cache or cooldown, so a dead node cannot slow it down.

Until 2026-12-30 it read grid-api's own client cache. That cache is empty after
every restart until something in grid-api uses the model, so
`checks.llm_available` was false after deploys whether the model was up or not,
and it did not change when gridz4's GPU locked up on 2026-12-29.

## The check

`llm/liveness.py` starts one thread in grid-api. Every
`LLM_LIVENESS_INTERVAL_SECONDS` (300; 0 switches it off) it asks each enabled
llama-server:

1. `GET /slots`, 5 s. No reply means the main loop is stuck. `/health` can't
   show this: it stays 200 while the GPU is locked.
2. Every slot generating: `busy`. Nothing more is sent.
3. A free slot: one token through `/v1/chat/completions`, 10 s.

A server started without `--slots` (501) is `unsure`: busy and stuck look the
same from outside, and a request that is given up on would count as a stall in
the host's GPU watch. grid-svr's 3090 (127.0.0.1:18081) is in this state.

## Response

`status` and `degraded_reasons` do not depend on the model. It is optional.

| Field | Meaning |
| --- | --- |
| `checks.llm_available` | Boolean. True only if `checks.llm.state` is `available` |
| `checks.llm.state` | `available`, `unavailable`, `not_checked` (no check has finished), `unknown` (last check too old or `unsure`, or the primary is not a llama-server) |
| `checks.llm.provider` | The configured LOCAL primary |
| `checks.llm.scope` | Always `configured_local_primary`; a fallback that answers does not make it available |
| `checks.llm.source` | Always `liveness_monitor` |
| `checks.llm.fresh` | True if the last check is at most three intervals old |
| `checks.llm.checked_at` | UTC time of the last check |
| `checks.llm.nodes` | State per enabled provider: `answering`, `busy`, `unsure`, `not_answering` |

The deploy smoke test lists `llm_available` under "not-ok subsystems" when it is
false. The first check starts with grid-api and takes at most about 20 seconds.

## The same check in the router

After a request to a llama-server hangs, `llamacpp/client.py` backs off for 300 s
as before. It then runs steps 1 to 3 before it trusts the server again, so a
locked GPU costs seconds per retry, not a full 120 to 300 s timeout. `unsure`
counts as before: `/health` decides.

`LLAMACPP_SAME_GPU_URLS` names addresses that lead to one GPU. When one hangs, the
others must pass the check before their next use. They get no backoff, because the
route itself may be what failed.

Each process still waits out one full timeout the first time it meets a locked GPU.

Tests: `tests/test_llm_liveness.py`, `tests/test_system_health_cached_llm.py`.
