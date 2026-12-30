- 2026-12-30 claude, branch `claude/llm-liveness-20261230`, base origin/main 622ab9b4. The health check and the router believed a model server that could no longer answer.
  - Seen live: gridz4's GPU locked up at 2026-12-29 21:48:55Z (Xid 119, then "GPU Reset Required"). llama-server's `/health` kept answering 200 in 4 ms; `/slots` and generations got no reply. Hermes and intelligence waited out full 300 s timeouts, again after every cooldown, on both routes to the same GPU. `fleet_heartbeats` read "1 cards ok" throughout.
  - Separate and older: `llm_available` was false in every deploy smoke log sampled, back to 2026-12-10, because health read grid-api's own client cache, which is empty after each restart.
  - `llm/liveness.py` (new): `/slots`, then one token if a slot is free. grid-api runs it every 300 s in a thread; health reports the stored result and opens no connection. `docs/health_llm_liveness_contract.md` replaces the cached-provider contract.
  - `llamacpp/client.py`: after a hang the server must pass that check before it is used again, and so must the other addresses of the same GPU (`LLAMACPP_SAME_GPU_URLS`).
  - `intelligence/fleet_heartbeat.py`: a card whose temperature cannot be read is down, and `--heal` leaves a card that needs a reset alone.
  - Verified: the tests in the LLM, health, fleet, publication, chat, API and guard files pass; a loopback llama-server reproduces the hang.
  - Not covered: each process still waits one full timeout the first time it meets a locked GPU. The 3090's server runs without `--slots`, so health reads `unsure` for it.
  - After the first review: only a written token clears a server that hung; odd `/slots` or chat replies prove nothing; addresses of one GPU are checked in turn; the interval is always finite; the monitor stops with grid-api; an unreadable temperature is `degraded`, not `down`, and never healed.
  - Left: CI, Codex review, Anik's word for the merge. `grid-fleet-heartbeat` runs from an older release (2316256c) and needs to move to one that has this change.

After the first hosted run: the two new settings were not classified in
`api/settings_exposure.py` (`tests/test_settings_exposure.py` failed). Both are listed as visible,
like the other model addresses and timeouts; URL credentials stay masked.
