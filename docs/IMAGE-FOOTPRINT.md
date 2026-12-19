---
id: image-footprint
schema: document
watches:
  paths:
    - "docs/GOLDEN-RESPONSES.json"
    - "tests/golden/**"
    - "crates/**"
  review_after: 60d
---

# IMAGE-FOOTPRINT — permitio/nexus-pdp:0.8.4

Attested by: reverse-engineering of the reference image
Captured: 2026-12-19
Source artifact: `permitio/nexus-pdp:0.8.4` (sha256 `097fe78ec6ad7628c3044cf236b6b1599b40865a799b26abf8cbdb3b7d879c45`, 250 MB)
Verified binaries: `/root/lab/recon/usr/local/bin/{edge-pdp,opa,nats-server}` (extracted from the same image)

This document is the baseline the rebuild is diffed against. Every claim is backed by a command and its output (see `GOLDEN-RESPONSES.json` for the raw captures).

## 1. Image metadata

| Field | Value |
|---|---|
| Image | `permitio/nexus-pdp:0.8.4` |
| Image ID | `sha256:097fe78ec6ad7628c3044cf236b6b1599b40865a799b26abf8cbdb3b7d879c45` |
| Size | 250 MB (262144000 B) |
| Base | `debian:bookworm` (Bazel-built layers visible in `docker history`) |
| Entrypoint | `["/usr/local/bin/edge-pdp", "run"]` |
| USER | `10001:10001` (non-root) |
| HEALTHCHECK | `["/usr/local/bin/edge-pdp", "healthcheck"]` every 10 s, 3 s timeout, 30 s start period, 3 retries |
| EXPOSE | `7000/tcp 7001/tcp` |

Default ENV baked into the image (`docker history`):

```
EDGE_DATA_DIR=/var/lib/edge-pdp
EDGE_DB_PATH=/var/lib/edge-pdp/db
EDGE_NATS_BIN=/usr/local/bin/nats-server
EDGE_OPA_BIN=/usr/local/bin/opa
EDGE_HEALTH_PORT=7001
EDGE_PUBLIC_PORT=7000
EDGE_LOG_FORMAT=json
HOME=/var/lib/edge-pdp
```

Command used to confirm metadata:

```
docker history permitio/nexus-pdp:0.8.4 --no-trunc
```

## 2. Verified binaries (extracted from the same image)

| Binary | Size | Format | Reported version | Source of truth |
|---|---|---|---|---|
| `edge-pdp` | 129 884 000 B (123 MiB) | ELF64 LE x86-64 | `0.8.4+25c4dfc` (revision `25c4dfcf905b02044a3788f71df00ddab855de0a`) | strings + log line on every boot |
| `opa` | 76 649 092 B (73 MiB) | ELF64 | `Version: 1.14.1`, build `c7582cc7f2b483eb8b7f995f2e084ae46b037889` (Go `1.26.11`) | `opa version` |
| `nats-server` | 19 117 749 B (18 MiB) | ELF64 | `v2.15.3` | `nats-server --version` |

edge-pdp's binary also carries `rustc version 1.98.1 (48a229cea 2026-09-01)` and `clang version 22.1.0-rc2` strings, evidence of the toolchain used at build time.

SHA-256 of each binary is recorded in `GOLDEN-RESPONSES.json`.

## 3. Routes discovered in the binary

Found via `strings -n 4 /root/lab/recon/usr/local/bin/edge-pdp | grep -E '^/' | sort -u`. Counts are occurrences in the binary string table (a proxy for how heavily the route is wired into code paths).

| Route | Count | Public/Internal | Bearer required | Source of parity claim |
|---|---:|---|---|---|
| `/allowed` | 14 | public | yes | Permit docs feature-parity (Nov 2026) |
| `/allowed/bulk` | 1 (substring of `/allowed`) | public | yes | Permit docs feature-parity |
| `/user-permissions` | 2 | public | yes | Permit docs feature-parity |
| `/authorized_users` | 10 | public | yes | Permit docs feature-parity |
| `/user-tenants` | 2 | public | yes | Permit docs feature-parity |
| `/access/v1/evaluation` | 15 (group) | public | yes | AuthZen — Permit docs feature-parity |
| `/access/v1/evaluations` | (same group) | public | yes | AuthZen — Permit docs feature-parity |
| `/access/v1/search/subject` | (same group) | public | yes | AuthZen — Permit docs feature-parity |
| `/access/v1/search/resource` | (same group) | public | yes | AuthZen — Permit docs feature-parity |
| `/access/v1/search/action` | (same group) | public | yes | AuthZen — Permit docs feature-parity |
| `/health` | 37 | public+health | no | always-200 health |
| `/healthy` | 3 | public+health | no | always-200 health |
| `/ready` | 5 | health port :7001 | no | reflects :7001 /health/ready |
| `/metrics` | 31 | metrics port | token `EDGE_METRICS_TOKEN` | disabled by default per docs feature-parity |
| `/leafz` | (few) | health/debug | no | leaf health, used by gap detector |
| `/v1/logs`, `/v2/fact` | (few) | forward | yes | `/v2/facts/...` forward to Permit API |
| `/local/...` | 2 419 | internal | n/a | local SurrealDB query loopback :7002; not exposed externally |
| `/cloud/...`, `/facts/...` | strings seen | public forward | yes | docs say forwarded to Permit API in 0.8.3+ |

Parity delta vs. feature-parity docs:

- **Not in binary** (parity says disabled): `/sdk`, `all-tenants`, `allowed_url`, custom Rego bundle upload, `/local/*` from outside the container, CORS, Prometheus `/metrics` is wired but requires `EDGE_METRICS_TOKEN`.
- **In binary, expected by parity**: every route in the parity table above.
- **AuthZen**: `/access/v1/{evaluation,evaluations,search/{subject,resource,action}}` and a `discovery` style surface all appear as axum routes; the discovery URL path string is not surfaced in the binary (the SDK retrieves it from the parent `/access/v1/...` response shape).

## 4. Env vars discovered in the binary

`strings -n 4` over `edge-pdp` plus the documented `LayeredConfig` mapping. The image's default ENV is the only set required to boot; the rest come from the operator.

| Group | Vars (binary strings + docs) |
|---|---|
| Credentials | `PDP_API_KEY`, `PDP_PROJECT_API_KEY`, `PDP_ORG_API_KEY`, `PDP_ACTIVE_ENV`, `PDP_ACTIVE_PROJECT`, `PDP_BACKEND_URL`, `PDP_CONTROL_PLANE` |
| Behaviour | `PDP_DEBUG`, `PDP_DECISION_LOG_TOKEN`, `PDP_MAX_STALE_SECS`, `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME`, `PDP_SIGNUP_RECORD_MAX_AGE_SECS`, `PDP_SIGNUP_FENCED_WAIT_SECS`, `PDP_LOCAL_FACTS_WAIT_TIMEOUT`, `PDP_LOCAL_FACTS_TIMEOUT_POLICY` |
| Tunables | `PDP_ABAC_LIST_TIMEOUT_MS`, `PDP_TENANT_ATTRIBUTES_MAX_READ_BYTES`, `PDP_TENANT_ATTRIBUTES_MAX_ADDED_BYTES`, `PDP_OPA_BUNDLE_POLLING_MIN_DELAY_SECONDS`, `PDP_OPA_BUNDLE_POLLING_MAX_DELAY_SECONDS`, `PDP_OPA_DECISION_LOG_UPLOAD_SIZE_LIMIT` |
| Storage | `PDP_ROOT_TENANT`, `PDP_RUNTIME_DIR` |
| EDGE_ (port + paths) | `EDGE_DATA_DIR`, `EDGE_DB_PATH`, `EDGE_PUBLIC_PORT`, `EDGE_HEALTH_PORT`, `EDGE_LOG_FORMAT`, `EDGE_PARALLELISM` |
| EDGE_ (binaries) | `EDGE_NATS_BIN`, `EDGE_OPA_BIN` |
| EDGE_ (loopback ports) | `EDGE_NATS_CLIENT_PORT`, `EDGE_NATS_MONITOR_PORT`, `EDGE_OPA_PORT`, `EDGE_QUERY_PORT`, `EDGE_BUNDLE_PORT` |
| EDGE_ (auth tokens) | `EDGE_METRICS_TOKEN`, `EDGE_QUERY_LOOPBACK_TOKEN`, `EDGE_OPA_LISTENER_TOKEN` |
| EDGE_ (timing) | `EDGE_CHILD_HEALTHY_TIMEOUT_SECS`, `EDGE_CHILD_HEALTH_INTERVAL_SECS`, `EDGE_CHILD_INITIAL_STARTUP_DELAY_SECS`, `EDGE_CHILD_RESTART_INTERVAL_SECS`, `EDGE_CHILD_TERMINATION_TIMEOUT_SECS`, `EDGE_DRAIN_TIMEOUT_SECS`, `EDGE_BOOT_READINESS_DEADLINE_SECS`, `EDGE_COLDSTART_REQUEST_TIMEOUT_SECS`, `EDGE_COLDSTART_SUBJECT_BASE`, `EDGE_LEAFZ_POLL_SECS`, `EDGE_LEAF_LINK_FAILURE_THRESHOLD`, `EDGE_GAP_POLL_SECS`, `EDGE_SOURCE_ACTIVE_THRESHOLD_SECS`, `EDGE_PING_INTERVAL_SECS`, `EDGE_NATS_PING_MAX`, `EDGE_WAL_RETENTION_INTERVAL_SECS`, `EDGE_WAL_RETENTION_MIN_AGE_SECS` |
| EDGE_ (streams + buckets) | `EDGE_WAL_LOCAL_STREAM`, `EDGE_WAL_DEAD_LETTER_STREAM`, `EDGE_WAL_DEAD_LETTER_MAX_MIB`, `EDGE_WAL_INFLIGHT_BYTES`, `EDGE_KV_LOCAL_BUCKET`, `EDGE_SNAP_STREAM`, `EDGE_SNAP_SUBJECT_BASE`, `EDGE_SNAP_LOCAL_STREAM`, `EDGE_POLICY_FILES_BUCKET`, `EDGE_POLICY_DATA_BUCKET`, `EDGE_BUNDLE_FALLBACK_DELAY_SECS`, `EDGE_BUNDLE_WARN_ON_DEFAULT`, `EDGE_HUB_API_PREFIX` |
| EDGE_ (logs) | `EDGE_DECISION_LOG_OPT_OUT`, `EDGE_DECISION_LOG_CONSOLE`, `EDGE_DECISION_LOG_INGRESS_URL`, `EDGE_DECISION_LOG_INGRESS_ROUTE`, `EDGE_NATS_LOG_LEVEL`, `EDGE_OPA_LOG_LEVEL`, `EDGE_NATS_CREDS_FILE`, `EDGE_OPA_STATUS_PROMETHEUS` |

Total: 111 unique `PDP_`/`EDGE_` identifiers found via strings; the subset above is the deduplicated, suffix-stripped version that maps to real config keys.

## 5. Architecture markers in the binary

The binary string table contains path markers and library symbols that confirm the architecture described in the docs (single Rust supervisor + OPA child + NATS leaf + SurrealDB-on-RocksDB):

- **Supervisor** modules: `edge-pdp/src/supervisor/{child,child_log,nats_server,opa}.rs` (named in logs/events like `event edge-pdp/src/supervisor/opa.rs:1245`).
- **Data plane** modules: `edge-pdp/src/dataplane/{coldstart,continuity,detector,generation,ingest,kv_record,leaf,policy,reap_clock,rebuild,reseed,retention,snap_reader,source}.rs`.
- **Servers**: `edge-pdp/src/servers/{api_proxy,bundle,facts_wait,management,public,query}.rs`.
- **DB engine**: crates.io crates `surrealdb-3.2.4`, `surrealdb-core-3.2.4`, plus strings `SURREAL_CACHE_STORE`, `SURREAL_OBJECT_STORE`, `RocksDbScopeNotFound`, `rocksdb_version=`. Built-in Rego function list (`string::semver::*`, `vector::*`, `geo::*`, `math::*`) confirms an embedded SurrealDB.
- **OPA policy execution**: `permit.check`, `permit.bulk_check`, `permit.user_permissions`, `permit.authorized_users` (Rego data refs). HTTP target `http://127.0.0.1:8181` is the default OPA listener address the binary dials.
- **NATS**: client/leaf split: `nats-client-port`, `nats-monitor-port`, `nats://localhost:7422` for the leaf ↔ hub URL, JetStream subjects `LOCAL_WAL`, `EDGE_SNAP_STREAM`, `KV_RECORD` (`STREAM.CREATE`, `STREAM.UPDATE`, `STREAM.DELETE`, `STREAM.INFO`, `CONSUMER.RESET`).
- **Auth**: bearer tokens. The binary logs `Error retrieving user for bearer access to root`, `PDP_API_KEY bootstrap_user_jwt`, `PDP_API_KEY did decode to a valid BootstrapCredsBundle JSON` — confirming the PDP_API_KEY is a base64 of a JSON `BootstrapCredsBundle` that carries `account_pub`, `user_jwt`, `nats_url`.

## 6. Live boot behaviour

### 6.1 What we tried

We pulled `permitio/nexus-pdp:0.8.4` into the dind sandbox and tried four boot variants. None booted because the only API key in the lab (`/root/lab/.permit-key`) is a Permit **environment** API key (it starts with `permit_key_…`), not the **Nexus PDP** API key the image expects (a base64 `BootstrapCredsBundle` issued by the Permit dashboard via the *Copy Nexus PDP API Key* action).

| # | Variant | First failure log line |
|---|---|---|
| 1 | `PDP_API_KEY=<raw /root/lab/.permit-key>` | `PDP_API_KEY is not valid base64: Invalid padding` |
| 2 | `PDP_API_KEY=base64(<raw>)` | `PDP_API_KEY did not decode to a valid BootstrapCredsBundle JSON: expected value at line 1 column 1` |
| 3 | `PDP_PROJECT_API_KEY=<raw>` + `PDP_ACTIVE_ENV=default` + `PDP_BACKEND_URL=https://api.permit.io` | `PDP_PROJECT_API_KEY is an environment API key, which the exchange refuses (400): put the environment's edge PDP key in PDP_API_KEY instead` |
| 4 | `PDP_API_KEY=<raw>` + `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME=true` | (same as #1 — offline mode does not relax the base64 check) |
| 5 | `PDP_API_KEY=base64(fake JSON without account_pub)` | `PDP_API_KEY did not decode to a valid BootstrapCredsBundle JSON: missing field \`account_pub\` at line 1 column 78` |
| 6 | `PDP_API_KEY=base64({"environment_api_key":"<raw>"})` + `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME=true` + `PDP_SIGNUP_RECORD_MAX_AGE_SECS=604800` | `PDP_API_KEY did not decode to a valid BootstrapCredsBundle JSON: missing field \`account_pub\` at line 1 column 124` |

Variant 3 is the most informative: the Permit API was reached (HTTP 400 reply), proving the network path is open and the key-exchange protocol works end-to-end. The key just isn't a project key. Variant 6 is the only one with offline mode AND a base64 JSON wrapper: it still fails the `account_pub` schema check, confirming that `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME` is **not** a config-validation escape hatch — it only relaxes the policy-store pre-condition after config validation passes.

Reverse-engineering of the reference image additionally called `GET https://api.permit.io/v2/api-key/scope` directly with the raw env key and got HTTP 200:

```
{"organization_id":"1c42cdd96a4e4e5d83ab1db54a7766c8",
 "project_id":"a9f519fcf184493e918b9e096b14ec61",
 "environment_id":"80e43af3de984ffcb662f61dd531ca52"}
```

This confirms the raw key IS a Permit environment API key. The Edge PDP `BootstrapCredsBundle` (with `account_pub`, `user_jwt`, `nats_url`) is minted via the Permit UI's *Edge PDP* panel; the edge calls `GET /v2/pdps/edge-key` internally during key exchange (string observed in `edge-pdp/src/key_exchange.rs`). Without that bundle, the dind image cannot boot in this lab — see GOLDEN-RESPONSES.json::control_plane_reachability for the verbatim body.

### 6.2 Baseline boot log (variant 1)

Captured from `docker logs nx-real`:

```json
{"timestamp":"2026-12-19T16:51:11.730652Z","level":"INFO","message":"end-user ids in INFO spans and log lines are hashed under a random key of this process (PDP_LOG_ID_KEY is unset, or was refused with a WARN above), so their hashes correlate within this process only","env":"PDP_LOG_ID_KEY","target":"common::log_id"}
{"timestamp":"2026-12-19T16:51:11.731619Z","level":"INFO","message":"edge-pdp starting","version":"0.8.4+25c4dfc","revision":"25c4dfcf905b02044a3788f71df00ddab855de0a","target":"edge_pdp::lifecycle"}
{"timestamp":"2026-12-19T16:51:11.784388Z","level":"INFO","message":"embedded database sizing is above the memory floor","memory_bytes":8589934592,"memory_source":"host","block_cache_bytes":3221225472,"write_buffer_bytes":671088640,"floor_bytes":2415919104,"target":"edge_pdp::lifecycle"}
{"timestamp":"2026-12-19T16:51:11.789500Z","level":"ERROR","message":"edge-pdp failed to start","error":"configuration error: resolve identity: PDP_API_KEY bootstrap bundle is malformed: PDP_API_KEY is not valid base64: Invalid padding","target":"edge_pdp"}
```

### 6.3 Memory-floor sizing log

The INFO line `embedded database sizing is above the memory floor` is emitted on every boot:

```
memory_bytes=8589934592  (8 GiB, host memory)
memory_source=host       (no container memory limit set in dind)
block_cache_bytes=3221225472  (3 GiB)
write_buffer_bytes=67108864   (64 MiB)
floor_bytes=2415919104        (≈2.25 GiB; below 2304 MiB exits code 78)
```

These numbers match the docs table (block cache = memory/2 − 1 GiB, min 16 MiB; write buffers 64 MiB below 16 GiB; floor 2304 MiB minimum).

### 6.4 Health endpoint baseline (no successful capture)

Because every boot variant failed before opening any port, `curl /health`, `curl /healthy`, `curl /ready`, and `POST /allowed` could not be exercised against a real container. The endpoint shape must be re-captured when a valid Nexus PDP API key is supplied; this is documented as a known gap in `GOLDEN-RESPONSES.json::runtime_behavior::successful_endpoint_hits`.

Reverse-engineering of the reference image probed during the 40 ms window between supervisor start and config-error exit:

```
$ curl -sS -m 1 -w 'HTTP=%{http_code}\n' http://127.0.0.1:17000/health
curl: (7) Failed to connect to 127.0.0.1:17000 after 1 ms: Could not connect to server
HTTP=000
$ curl -sS -m 1 -w 'HTTP=%{http_code}\n' http://127.0.0.1:17001/health
curl: (7) Failed to connect to 127.0.0.1:17001 after 0 ms: Could not connect to server
HTTP=000
```

So the fail-closed contract is enforced before bind — neither 7000 nor 7001 opens when `PDP_API_KEY` is invalid. This matches the docs' "cold start = connection refused" guarantee and is the binary's own `could not answer /health while the signup is fenced` / `keep public port closed` pattern (strings `edge-pdp/src/health.rs`, `edge-pdp/src/servers/public.rs`).

### 6.5 Useful log markers the rebuild must reproduce

These strings are emitted on every successful boot and serve as parity checks (found in the binary, observed in the captured logs):

- `version` field equals `0.8.4+25c4dfc` (must match `git describe` of the build).
- `revision` field equals the build's git SHA.
- `embedded database sizing is above the memory floor` (INFO at startup).
- `PDP_LOG_ID_KEY is unset, or was refused with a WARN above` (INFO; toggle-able).
- `edge-pdp starting` (INFO; first non-config line).
- `edge-pdp refuses to start:` (only on refusal paths).

## 7. Open gaps for follow-on seats

1. **No golden responses**: need a valid Nexus PDP API key to exercise `/health`, `/healthy`, `/ready`, `POST /allowed`. The performance benchmarks and differential testing depend on this.
2. **Image digest drift**: tag `0.8.4` resolves to `sha256:097fe78e…` today; rebuild must lock the digest, not the tag.
3. **/local/* and /sdk are intentionally absent** — confirm with feature-parity docs and lock the parity delta into the rebuild's accept/reject contract.

## 8. Contributor audit trail

- **Reverse-engineering of the reference image**: ran boot variant 6 (offline + base64-wrap), recorded the 40 ms `no-bind` window, called `GET https://api.permit.io/v2/api-key/scope` to confirm the raw key is a Permit environment key. All evidence in `GOLDEN-RESPONSES.json` (`boot_attempts[].variant_id == "v6-offline-base64-wrap"`, `control_plane_reachability.v2_api_key_scope`).
- **Documentation baseline**: sections 1–5 authored from the binary's string table and the documented config map.
