# Compute coordinator sign-in: design

Status: proposed (2026-12-22). The code in this PR is inert until an operator
turns it on: `COMPUTE_COORDINATOR_AUTH_MODE` defaults to `off`, and `off`
skips every check.

The compute coordinator (`scripts/compute_coordinator.py`, FastAPI on :8100,
unit `grid-coordinator`) has no sign-in on any endpoint. It binds `0.0.0.0`
(`server_setup/grid-coordinator.service`), so anything that can route to its
host can register a worker, submit jobs, claim them and write results.

This page covers the endpoints and their callers, what a forged call could do,
the scheme this PR adds, how to roll it out and rotate keys without stopping
running workers, and the tests any implementation must pass.

Out of scope: `subnet/distributed_compute.py` (`/api/v1/compute/*` inside
grid-api). That is a different system, the volunteer "miner" API, with its own
bearer-key identity and sybil controls. It does not talk to :8100.

## 1. Endpoint inventory

Callers, from the repo (`scripts/`, `server_setup/`, `scripts/fleet/`):

| Caller | Runs on | Reaches :8100 via |
|---|---|---|
| `scripts/worker.py` (`grid-worker`) | coordinator host | `localhost` |
| `scripts/worker.py` (GPU node) | gridz4 | tailnet address |
| `scripts/worker.py` (`grid-worker@N`) | CPU nodes (`scripts/fleet/cpu_worker/`) | tailnet address |
| `scripts/edge_ui.py` (human answers `HUMAN_LLM_QUERY`) | operator desktop | tailnet address |
| `scripts/compute_job_producer.py` (`grid-compute-producer` timer) | coordinator host | `localhost` |
| `scripts/assimilator.py` (`grid-assimilator`) | coordinator host | `localhost` |
| `scripts/compute_job_cancel.py` (operator CLI) | coordinator host or operator | either |
| `scripts/fleet_audit.py`, `scripts/fleet/*.sh` | operator workstation | tailnet address |

`scripts/compute_job_reaper.py` uses the database directly, not HTTP.

| Endpoint | Called by | A forged call could | Role |
|---|---|---|---|
| `GET /health` | probes | nothing (static) | public |
| `POST /workers/register` | worker, edge_ui | create a worker, or re-register a real hostname: that zeroes `active_jobs` and restamps `registered_at`, so the reaper requeues the real worker's running jobs | worker, own hostnames |
| `POST /workers/{id}/heartbeat` | worker, edge_ui | keep a dead worker "alive"; set any `active_jobs` (starve or overcommit it) | worker, own rows |
| `POST /jobs/claim` | worker, edge_ui | take queued jobs that then never run (until the reaper) | worker, own rows |
| `POST /jobs/{id}/start` | worker, edge_ui | move a job to `IN_PROGRESS` for any worker | worker, own jobs |
| `POST /jobs/{id}/complete` | worker, edge_ui | **write any result, or a failure, for any in-progress job**; nothing checks that the caller claimed it | worker, own jobs |
| `POST /jobs` | producer | **queue any job at any priority**; workers run it with their database credentials (below) | producer |
| `POST /jobs/dry-run` | Boogerbots contract checks | no queue write, but the kill-switch check reports whether a named file exists and an environment variable is set on the coordinator host | producer |
| `POST /jobs/{id}/cancel` | operator CLI | cancel queued work | operator |
| `POST /jobs/{id}/validate`, `/assimilate` | assimilator | mark results accepted, or skip the assimilator so a real insight is never stored | operator |
| `GET /jobs`, `/jobs/{id}` | worker, edge_ui, assimilator, cancel CLI | read every job's params (prompts, research parameters) | reader |
| `GET /workers` | producer, fleet audit | read the fleet: hostnames, tailnet addresses, GPUs | reader |
| `GET /stats`, `/stats/queue` | producer, fleet audit | a full-table scan (cached 30 s) | reader |
| `GET /metadata/compute-inputs` | producer | read model and feature ids | reader |
| `GET /auth/report` (new) | operator | read sign-in counts | reader |

FastAPI's own `/docs` and `/openapi.json` stay open: they show the API's shape,
no data. Turning them off is a follow-up.

## 2. Threat model

**Where forged work lands.**

- *Results.* Today `compute_results` has one reader: the assimilator. It takes
  completed `HUMAN_LLM_QUERY` results, has Hermes parse them, and stores them
  in `analytical_snapshots` (category `human_llm_insight`). There they read as
  research input. A forged `/complete` on such a job, or a forged job plus a
  forged claim and completion, puts made-up "external model" analysis into
  GRID's research store. It also puts attacker text in front of the parsing
  model. Any future reader of `compute_results` (for example the
  null-calibration farm's `SIMULATION` route) would trust results the same way.
- *Jobs.* This path is shorter. Workers run job handlers with database
  credentials. `KILL_PREDICTOR_SCORE` writes `hypothesis_asic_decisions` for
  any hypothesis named in the params, with caller-chosen `source` and
  `predictor_version` labels. `EMBEDDING_BATCH` writes `embedding_queue`.
  `DATA_PULL` runs only scripts named in the worker's allowlist (§7). A forged
  `POST /jobs` still reaches research state without touching `/complete`.
- *Availability.* Re-registration, claims, priorities and cancels can all
  stop real work.

**Adversaries.**

| | Who | This design |
|---|---|---|
| A1 | A device that can route to the coordinator host but is not a caller: something on the same LAN, or any tailnet node that is not one of the callers above | Stopped. Off-tailnet sources are refused, and without a key a request is refused. |
| A2 | Someone who can watch or replay traffic | Stopped. The secret never crosses the wire, a signature covers the body, and a timestamp window plus a nonce stop replay. The tailnet already encrypts traffic between hosts. |
| A3 | A compromised worker host (it holds one worker key) | Contained to that host's own worker rows and jobs. It cannot register other hostnames, claim as another worker, submit jobs, or complete jobs it did not claim. **It still holds that host's database credentials** (§7). |
| A4 | A compromised coordinator host | Not addressed. It holds the keyring and the database. |
| A5 | An honest worker that went stale (its job was requeued and re-claimed by another worker) | Stopped. Its late `/complete` is refused, where today it would overwrite the new run's result. Since 2026-12-29 the worker also sends its claim's `dispatched_at` as `claimed_at`, and a start or result for an earlier claim is refused (409) in every mode, also when the same worker claimed the job again. |

## 3. Scheme

**Per-key HMAC-signed requests, role-limited, bound to worker hostnames, from
loopback or the tailnet only.** The code is in `utils/coordinator_auth.py`, and
the coordinator's guard is `coordinator_auth_guard` in
`scripts/compute_coordinator.py`.

- **Keys.** Each caller process has a key id and a secret, read from its
  environment through `config.py` (`COMPUTE_COORDINATOR_KEY_ID`,
  `COMPUTE_COORDINATOR_SECRET`). Generate a secret with
  `python -c "import secrets; print(secrets.token_hex(32))"`. The minimum
  length is 32 characters.
- **Signature.** HMAC-SHA256 over the following, one per line:
  `GRID-COORD-HMAC-V1`, the method, the exact path and query sent, a Unix
  timestamp, a random nonce, the key id, and the SHA-256 of the body. These are
  sent as `X-Grid-Key-Id`, `X-Grid-Timestamp`, `X-Grid-Nonce` and
  `X-Grid-Signature`. Clients sign the bytes `requests` actually sends
  (`PreparedRequest.path_url` and body). The server checks against the raw path
  and query string, so no re-encoding can make the two sides disagree.
- **Freshness.** A timestamp more than `COMPUTE_COORDINATOR_MAX_SKEW_SECONDS`
  (60) from the coordinator's clock is refused. Nonces are remembered for twice
  that window. A nonce is stored only after its signature verifies, so a caller
  without a key cannot fill the store. If the store is ever full, requests are
  refused (503) rather than accepted unchecked.
- **Keyring.** This is a JSON file on the coordinator host, at the path in
  `COMPUTE_COORDINATOR_KEYRING`, owned by `grid` with mode 0600, never in the
  repo:

  ```json
  {"keys": [
    {"key_id": "<host>", "roles": ["worker"], "hosts": ["<host>", "<host>-w*"], "secrets": ["<64 hex>"]},
    {"key_id": "<coordinator host>", "roles": ["worker", "producer", "operator"],
     "hosts": ["<coordinator host>"], "secrets": ["<64 hex>"]},
    {"key_id": "fleet-audit", "roles": ["reader"], "secrets": ["<64 hex>"]}
  ]}
  ```

  The file is re-read when it changes, so adding, rotating or revoking a key
  needs no restart. A malformed file is refused as a whole: every signed
  request gets 503 until the file is fixed. The error names the field, never a
  secret.
- **Roles.** `reader` may call the GET endpoints. `worker` adds register,
  heartbeat, claim, start and complete. `producer` adds `POST /jobs` and
  `/jobs/dry-run`. `operator` adds cancel, validate and assimilate. These are
  the "Role" column in §1. A test fails if an endpoint has no role.
- **Worker binding.** For register, heartbeat, claim, start and complete, the
  key's `hosts` patterns must match the hostname being registered, or the
  hostname of the worker row named by `worker_id`. Start and complete also need
  the job's `assigned_worker` to be that worker, and the result's `job_id` must
  match the path. These are two indexed lookups before the endpoint runs.
  Start and complete then repeat the owner check inside their own
  transaction, after `SELECT ... FOR UPDATE` on the job row, and answer 409
  if the job is no longer that worker's (see §7).
  The CPU-node units register `<host>-w<N>`, so one key per host covers all of
  its instances.
- **Network.** Once sign-in is on, a request must come from
  `COMPUTE_COORDINATOR_ALLOWED_NETWORKS`. The default is loopback plus
  Tailscale's ranges, `100.64.0.0/10` and `fd7a:115c:a1e0::/48`. The
  coordinator keeps binding `0.0.0.0`. Local callers use `localhost`, and
  binding only the tailnet address would fail at boot whenever `tailscaled`
  starts late. A spoofed tailnet source cannot complete a TCP handshake from
  the LAN, because the replies leave through the tailnet interface.
  Narrowing the range to the callers' addresses, a host firewall rule for
  :8100, or a Tailscale ACL are operator steps (§5) that strengthen this
  control; none of them replaces the keys.
- **Modes.** `off` (default) returns before reading anything. `report` checks
  everything, counts the outcomes at `GET /auth/report`, logs each new kind of
  failure once per 10 minutes, and refuses nothing. `enforce` refuses with
  401 (unsigned, bad signature, stale, replayed), 403 (network, role, binding)
  or 503 (no keyring, worker lookup failed). An unrecognised mode value counts
  as `enforce`. `/health` stays public in every mode.

**Why this and not the alternatives.**

- *Bearer tokens.* Simpler, but :8100 is plain HTTP. One request sent to a LAN
  address, or captured once, gives away a token that works on every endpoint
  until it is rotated. A token also does not bind the body. HMAC costs one
  stdlib call per request and has none of these problems.
- *The grid-api JWTs (`api/auth.py`).* Those are user sessions (master password,
  users table, expiry). Machines would need an issuer and a refresh flow, and
  the bearer weaknesses would remain. This design reuses that module's
  patterns instead: secrets from env through `config.py`, `hmac.compare_digest`,
  and fail closed.
- *mTLS.* Strong, but it needs a CA, certificates on every node with renewal,
  TLS in uvicorn, and every local caller moved to https. That is too heavy for
  eight callers on a tailnet that already encrypts.
- *Tailscale identity alone (ACLs, `whois`).* A good extra layer at the network
  edge, but `localhost` callers skip it, and it cannot tell apart two processes
  on one host or limit what a worker may complete.

## 4. Rotation and revocation

1. Add the new secret as a second entry in the key's `secrets` (two at most).
   The coordinator picks it up on its next request.
2. Put the new secret in the caller's env file and restart that caller. A
   restarted worker re-registers, and the reaper requeues anything its old
   process left behind.
3. Check `GET /auth/report`: that key's requests still show `allowed` /
   `signed`.
4. Remove the old secret from the keyring.

Revoke a key by deleting its entry; this takes effect on the next request. In
an emergency, set the mode to `off` and restart `grid-coordinator`.

## 5. Rollout

Every step that changes a running service is Anik's (`AGENTS.md`).

0. **Merge.** Nothing changes: the mode is `off`, and callers without a key
   send unsigned requests exactly as before.
1. **Finish the callers.** Done 2026-12-28: `scripts/edge_ui.py` signs every
   call, like the worker, producer, cancel CLI and fleet audit.
   `scripts/assimilator.py` does not sign: its service was retired on
   2026-11-19. Anyone who brings it back must add `**COORDINATOR_AUTH` to its
   calls first, or `enforce` refuses them. A caller signs only once it runs a
   release that has the signing code (#1868), so check each host's release
   before issuing its key. The CPU nodes run the tree that
   `scripts/fleet/cpu_worker/install_release.sh` installed, not the deployed one.
2. **Issue keys.** `scripts/coordinator_keys.py` does this without showing a
   secret, and sets the mode in steps 3 and 4. By hand: write the keyring on the coordinator host and set
   `COMPUTE_COORDINATOR_KEYRING` in its `.env`. Put each caller's key in its
   environment: the coordinator host's `.env`, the GPU node's worker
   environment, `/etc/grid/grid-worker.env` (root 0600) on CPU nodes, and the
   operator's shell for fleet audit and edge_ui. Restart the callers. Signing
   is harmless while the coordinator is `off`.
3. **Report.** Set `COMPUTE_COORDINATOR_AUTH_MODE=report` and restart
   `grid-coordinator`. Watch `GET /auth/report` across at least a few days of
   producer, assimilator and edge_ui cycles. Every expected caller should show
   only `allowed` rows. Any `would_refuse` row names the key or source to fix.
4. **Enforce.** Set `enforce` and restart `grid-coordinator`. A worker that
   lost its key now fails to register, exits and is restarted by systemd,
   which shows up in its unit status. A result refused at the moment of the
   switch is retried by the worker; if every retry is refused, the job stays
   `IN_PROGRESS` until `compute_job_reaper` requeues it, so the work is redone,
   not lost. Roll back with `report` or `off` and a restart.
5. **Narrow the network.** Optionally add a host firewall rule or a Tailscale
   ACL so only the callers reach :8100.

## 6. Tests an implementation must pass

The tests below are in `tests/test_coordinator_auth.py` (unit) and
`tests/test_compute_coordinator_auth.py` (through the FastAPI app, with a fake
database).

- `off`: no signature needed from any source, the keyring is never read, and
  the endpoint runs unchanged. The default mode is `off`.
- `report`: unsigned requests pass and are counted as `would_refuse`; signed
  ones are counted as `allowed`. A missing keyring refuses nothing.
- Signature: a changed body, path, method or key id fails. Unsigned, malformed,
  unknown-key, stale and future timestamps fail. A replay fails. Bad
  signatures do not fill the nonce store. A full store fails closed.
- Network: loopback, IPv4-mapped loopback and both tailnet ranges pass. LAN,
  public and non-IP sources fail. `/health` passes from anywhere.
- Roles: each role's allowed and refused endpoints. Every route on the app has
  a role or is public.
- Binding: a worker key registers only its own hostnames, acts only as its own
  worker rows, and completes or starts only jobs assigned to that worker. A
  result whose `job_id` differs from the path fails. A job re-claimed between
  the guard and the endpoint gets 409 on start and complete, with nothing
  written. `report` counts it and `off` skips the lock. A database error in
  the guard's worker lookup gives 503 in `enforce` and is not let through.
- Through the app in `enforce`: an unsigned or LAN result is refused before any
  database statement; a tampered result body is refused; a result for another
  worker's job writes nothing; a replayed job submission is refused; no
  keyring gives 503; an unknown mode enforces.
- A replay later in the 60 s window is still refused. The key id is part of
  the signed string: two keys that share a secret cannot sign for each other.
  The signature covers the raw path as sent (`/jobs/%37/start`), not the
  decoded one.
- Settings writes in tests go to a temp file (`env_file_path` patched), never
  the checkout's `.env`.
- Rotation: either of two secrets verifies. The keyring reloads on change. A
  bad edit fails closed, and its error shows no secret.
- Client: the `requests` hook signs exactly what is sent (query with an encoded
  comma). With no key configured, no auth is added; a half-set key fails at
  start.

- edge_ui (`tests/test_edge_ui_signing.py`): every call it makes verifies
  against a real keyring, and a refused result is not shown as submitted.
- A retry of a result already recorded for another worker gets 409 in
  `enforce`, not `already_recorded`. The job's own worker still gets the ack.

Still to add: a PostgreSQL-backed binding test against real `compute_workers` /
`compute_jobs` rows in the PostgreSQL CI job.

## 7. Known limits and follow-ups

- **Worker database credentials.** Workers hold the same database role as the
  rest of GRID, so a compromised worker host can write to the database
  without the coordinator. Give workers a least-privilege role (read the
  research inputs, write only their outputs).
- **`DATA_PULL` scripts (closed 2026-12-28).** The handler runs only the names in
  `DATA_PULL_SCRIPTS` (`scripts/worker.py`), which is empty: nothing in GRID
  submits this job type. A worker keeps the old behaviour until it runs a
  release with this change.
- **`/jobs/dry-run` probes.** The file and environment-variable checks run for
  any caller. With sign-in on, only producer keys reach them; an allowlist of
  kill-switch paths and variable names would close the rest.
- **Single process.** The nonce store is in memory, which is correct for the
  single uvicorn process the unit runs. Running `--workers N` would need a
  shared store (the `grid_rate_limits` table pattern).
- **The guard's binding check runs before the endpoint's transaction.** Between
  the two, the reaper can requeue a job and another worker can claim it. A
  stale `/start` would then move the new claim to the old worker, and a stale
  `/complete` would write over it or mark it FAILED. (An earlier version of
  this page said the gap could not be used; review of #1868 showed it can.)
  So `start_job` and `complete_job` repeat the check under the job row's
  `FOR UPDATE` lock in their own transaction (`enforce_job_owner`). They
  answer 409 in `enforce`, and in `report` they count the mismatch. In `off`
  they skip the check. `start_job` now runs as one transaction rather than
  statement by statement, so the lock holds until the transition commits.
  This must be in place before anyone switches to `enforce`.
- **`/docs` and `/openapi.json`** stay open (no data). Set `docs_url=None` once
  sign-in is enforced.
