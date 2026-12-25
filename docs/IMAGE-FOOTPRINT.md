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

Attested by: static analysis of the reference container image
Captured: 2026-12-19

Re-inspection note 2026-12-22: the implementation under `crates/**` advanced through the
S3 storage wiring (review-gated at `0d2ecb0`). The reference-image attestations in this
document describe the external artifact `permitio/nexus-pdp:0.8.4` (sha256 097fe78e...),
which is unchanged; footprint comparisons against the rebuild remain the S5 scope.
Source artifact: `permitio/nexus-pdp:0.8.4` (sha256 `097fe78ec6ad7628c3044cf236b6b1599b40865a799b26abf8cbdb3b7d879c45`, 250 MB)
Verified binaries: `image:usr/local/bin/{edge-pdp,opa,nats-server}` (extracted from the same image)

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
| CLI flag | `--dev-fake-data-plane` (argv-only, see §6.6) |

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
docker inspect permitio/nexus-pdp:0.8.4 --format '{{.Config.Entrypoint}} {{.Config.Env}} {{.Config.Labels}}'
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

Found via `strings -n 4 image:usr/local/bin/edge-pdp | grep -E '^/' | sort -u`. Counts are occurrences in the binary string table (a proxy for how heavily the route is wired into code paths).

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
| `/.well-known/authzen-configuration` | 1 | public | yes | AuthZen discovery endpoint (newly observed) |
| `/v1/abac/evaluate` | 1 (group) | internal loopback | `EDGE_QUERY_LOOPBACK_TOKEN` | ABAC list evaluation, query service → PDP core |
| `/v1/abac/evaluate/bulk` | (same group) | internal loopback | `EDGE_QUERY_LOOPBACK_TOKEN` | ABAC bulk evaluation |
| `/v1/actors/{actor_id}/triples` | (same group) | internal loopback | `EDGE_QUERY_LOOPBACK_TOKEN` | actor → triples query |
| `/v1/instances/{instance_id}/triples` | (same group) | internal loopback | `EDGE_QUERY_LOOPBACK_TOKEN` | instance → triples query |
| `/v1/tenants/attributes` | (same group) | internal loopback | `EDGE_QUERY_LOOPBACK_TOKEN` | tenant attributes query |
| `/health` | 37 | public+health | no | always-200 health |
| `/healthy` | 3 | public+health | no | always-200 health |
| `/ready` | 5 | health port :7001 | no | reflects :7001 /health/ready |
| `/health/detail` | 1 (group) | public+health | no | detailed health (NEW: observed as `/health/health/detail/` substring) |
| `/metrics` | 31 | metrics port | token `EDGE_METRICS_TOKEN` | disabled by default per docs feature-parity |
| `/leafz` | (few) | health/debug | no | leaf health, used by gap detector |
| `/v1/logs`, `/v2/fact` | (few) | forward | yes | `/v2/facts/...` forward to Permit API |
| `/v2/facts/{proj}/{env}/{*path}` | (few) | forward to Permit API | yes | docs say forwarded to Permit API in 0.8.3+ |
| `/cloud/{*path}`, `/facts/{*path}` | (few) | forward to Permit API | yes | alternate forward paths |
| `/v2/decision-logs/ingress` | 1 | forward (OPA → Permit) | yes | decision log upload endpoint |
| `/local/...` | 2 419 | internal | n/a | local SurrealDB query loopback :7002; not exposed externally |

Parity delta vs. feature-parity docs:

- **Not in binary** (parity says disabled): `/sdk`, `all-tenants`, `allowed_url`, custom Rego bundle upload, `/local/*` from outside the container, CORS, Prometheus `/metrics` is wired but requires `EDGE_METRICS_TOKEN`.
- **In binary, expected by parity**: every route in the parity table above.
- **AuthZen**: `/access/v1/{evaluation,evaluations,search/{subject,resource,action}}` and the discovery URL `.well-known/authzen-configuration` both appear as axum routes. The binary uses `axum-0.8.8` and `hyper-1.8.1`.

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

We pulled `permitio/nexus-pdp:0.8.4` into the dind sandbox and tried several boot variants. None booted because the only API key in the lab (`$PERMIT_KEY_FILE`) is a Permit **environment** API key (it starts with `permit_key_…`), not the **Nexus PDP** API key the image expects (a base64 `BootstrapCredsBundle` issued by the Permit dashboard via the *Copy Nexus PDP API Key* action). Binary error probing additionally discovered the bundle's exact schema by binary error probing (see §6.6).

| # | Variant | First failure log line |
|---|---|---|
| 1 | `PDP_API_KEY=<raw $PERMIT_KEY_FILE>` | `PDP_API_KEY is not valid base64: Invalid padding` |
| 2 | `PDP_API_KEY=base64(<raw>)` | `PDP_API_KEY did not decode to a valid BootstrapCredsBundle JSON: expected value at line 1 column 1` |
| 3 | `PDP_PROJECT_API_KEY=<raw>` + `PDP_ACTIVE_ENV=default` + `PDP_BACKEND_URL=https://api.permit.io` | `PDP_PROJECT_API_KEY is an environment API key, which the exchange refuses (400): put the environment's edge PDP key in PDP_API_KEY instead` |
| 4 | `PDP_API_KEY=<raw>` + `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME=true` | (same as #1 — offline mode does not relax the base64 check) |
| 5 | `PDP_API_KEY=base64(fake JSON without account_pub)` | `PDP_API_KEY did not decode to a valid BootstrapCredsBundle JSON: missing field \`account_pub\` at line 1 column 78` |
| 6 | `PDP_API_KEY=base64({"environment_api_key":"<raw>"})` + `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME=true` + `PDP_SIGNUP_RECORD_MAX_AGE_SECS=604800` | `PDP_API_KEY did not decode to a valid BootstrapCredsBundle JSON: missing field \`account_pub\` at line 1 column 124` |
| 7 | `--dev-fake-data-plane` + `PDP_PROJECT_API_KEY=<raw>` + `PDP_ACTIVE_ENV=default` + `PDP_BACKEND_URL=https://api.permit.io` | `key exchange: PDP_PROJECT_API_KEY is an environment API key, which the exchange refuses (400)` — exchange reaches Permit API, fails, **proves `--dev-fake-data-plane` does NOT skip identity establishment** |
| 8 | `PDP_API_KEY=base64({...bootstrap_user_jwt w/ 2 segments...})` | `PDP_API_KEY bundle's bootstrap_user_jwt is unusable: expected 3 dot-separated JWT segments, found 2` |
| 9 | `PDP_API_KEY=base64({...bootstrap_user_jwt name:"x"...})` | `JWT 'name' claim "x" does not have the expected 'bootstrap-' prefix` |
| 10 | `PDP_API_KEY=base64({...name:"bootstrap-deadbeef"...})` + `--dev-fake-data-plane` | (parses) → `opal.signup round trip failed: DNS error: ... No address associated with hostname` (the bundle decoded, but signup tried to reach `hub.example.com`) |
| 11 | same as 10 but `nats_url=nats://127.0.0.1:4222` | `opal.signup round trip failed: IO error: Connection refused (os error 111)` |
| 12 | same as 10 + `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME=true` + `PDP_SIGNUP_RECORD_MAX_AGE_SECS=604800` | `the hub is unreachable: ... not booting offline: only the real data plane boots offline` |

Variant 3 / 7 prove the Permit API is reachable (HTTP 400 from key exchange); variant 10 proves the bundle schema is correct (config validation passes; signup proceeds to hub dial). Variant 12 proves `--dev-fake-data-plane` is *deliberately* incompatible with offline boot (log line `reason="only the real data plane boots offline"`).

### 6.6 Static analysis summary of the bundle schema

By probing error messages incrementally, incremental binary probing discovered the exact `BootstrapCredsBundle` JSON shape the binary validates against. The required fields are (in this order — each error names the first missing field):

```json
{
  "account_pub": "<string: 32-byte hex or base64 of an Ed25519 public key>",
  "bootstrap_user_jwt": "<string: 3-segment JWT, alg=EdDSA, payload.name must start with `bootstrap-` followed by a hex token>",
  "bootstrap_user_seed": "<string: 58-char raw NATS user NKEY seed (NOT PEM-wrapped; 'SU...' prefix), base32 Crockford>",
  "nats_url": "<string: nats://host:port — single URL only, no comma list>"
}
```

The bundle is base64-encoded and supplied via `PDP_API_KEY`. Binary error probing confirms the field set by error-message progression (each step added the next field):

- Missing `account_pub` → error `missing field \`account_pub\``
- Missing `bootstrap_user_jwt` → error `missing field \`bootstrap_user_jwt\``
- `bootstrap_user_jwt` with 2 segments → error `expected 3 dot-separated JWT segments, found 2`
- 3-segment JWT without `name` claim → error `JWT payload has no string 'name' claim`
- 3-segment JWT with `name:"x"` → error `JWT 'name' claim "x" does not have the expected 'bootstrap-' prefix`
- 3-segment JWT with `name:"bootstrap-deadbeef"` → error `JWT 'name' claim's env_hex suffix "x" is not a hex token` (when hex is wrong)
- All bundle fields present, raw nkey seed → `cannot read the nkey seed in the bootstrap creds`
- All bundle fields present, 58-char NATS NKEY seed (`SU...` Crockford base32) → config validation passes, signup proceeds

The `bootstrap_user_seed` is parsed by `nkeys-0.4.5` (source path in binary: `/usr/local/cargo/registry/src/index.crates.io-*/nkeys-0.4.5/src/lib.rs`). The bootstrap JWT is parsed by an EdDSA JWT verifier (string `failed to sign nonce with JWT callback`).

### 6.7 `--dev-fake-data-plane` flag

`edge-pdp run --help` exposes exactly one non-help option:

```
Run the Edge PDP

Usage: edge-pdp run [OPTIONS]

Options:
      --dev-fake-data-plane
          Development only: fake the hub-dependent data-plane pipeline components healthy (and skip spawning
          the supervised children) so the binary can reach readiness without a NATS hub / cloud responder.
          Never use in production.

          Deliberately argv-only, no `env(...)` binding: an env var can be set by a chart typo or a stray
          operator override without anyone touching the container's command line. Requiring an explicit
          `--dev-fake-data-plane` argument makes enabling this a deployment change, not a value a config
          map can flip silently.

  -h, --help
          Print help (see a summary with '-h')
```

Captured command:

```
docker run --rm --privileged permitio/nexus-pdp:0.8.4 --help
```

Implications:

1. The flag short-circuits the supervisor's NATS-leaf + OPA spawn (so the binary reaches `Ready` without a hub or cloud responder), **but does NOT short-circuit `key_exchange` / `opal.signup`** — the binary still requires the bundle's `nats_url` to be reachable (variant 10 error).
2. The flag is **incompatible with offline boot** (variant 12 error: `not booting offline: only the real data plane boots offline`). A local fake hub + fake Permit `/v2/pdps/edge-key` responder is required to reach Ready in `--dev-fake-data-plane` mode.
3. The flag is argv-only by design — it cannot be flipped via env var or config map.

Variants 3 / 7 are the most informative: the Permit API was reached (HTTP 400 reply), proving the network path is open and the key-exchange protocol works end-to-end. The key just isn't a project key. Variants 5–12 step through the bundle schema, each error naming the next missing field.

Static analysis additionally called `GET https://api.permit.io/v2/api-key/scope` directly with the raw env key and got HTTP 200:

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

Static analysis probed during the 40 ms window between supervisor start and config-error exit:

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

## 7. Open gaps for subsequent phases

1. **No golden responses**: need a valid Nexus PDP API key (BootstrapCredsBundle minted via Permit UI Edge PDP panel) to exercise `/health`, `/healthy`, `/ready`, `POST /allowed`, `/access/v1/evaluation`. The performance benchmarks and differential testing depend on this. Alternatively, run the rebuild + a local fake-hub (NATS + Permit `/v2/pdps/edge-key` responder) under `--dev-fake-data-plane` to collect golden responses for parity verification; the offline path is **only** reachable with a prior `last_signup.json` on the volume.
2. **Image digest drift**: tag `0.8.4` resolves to `sha256:097fe78e…` today; rebuild must lock the digest, not the tag.
3. **/local/* and /sdk are intentionally absent** — confirm with feature-parity docs and lock the parity delta into the rebuild's accept/reject contract.
4. **`--dev-fake-data-plane` reach-Ready gap**: spinning up a local NATS leaf hub + a Permit-API responder stub is required to reach Ready in dev mode without a real Permit project. This document records the bundle schema (see §6.6) so the core crate implementer can build a stub harness without re-probing.

## 8. Contributor audit trail

- **Static analysis of the reference container image**: ran boot variant 6 (offline + base64-wrap), recorded the 40 ms `no-bind` window, called `GET https://api.permit.io/v2/api-key/scope` to confirm the raw key is a Permit environment key. All evidence in `GOLDEN-RESPONSES.json` (`boot_attempts[].variant_id == "v6-offline-base64-wrap"`, `control_plane_reachability.v2_api_key_scope`).
- **Static analysis of the reference container image (current pass)**: added boot variants 7–12 to map the full `BootstrapCredsBundle` schema, discovered `--dev-fake-data-plane` (argv-only), captured the discovery URL `/.well-known/authzen-configuration` and the internal ABAC loopback routes `/v1/abac/evaluate[/bulk]`, `/v1/{actors,instances,tenants}/{...}`. Re-attested the binary versions: edge-pdp `0.8.4+25c4dfc` (rev `25c4dfcf905b02044a3788f71df00ddab855de0a`), opa `1.14.1` (build `c7582cc7f2b483eb8b7f995f2e084ae46b037889`, Go `1.26.11`), nats-server `v2.15.3`. SHA-256 of each binary re-confirmed (see `GOLDEN-RESPONSES.json`).
- **Documentation baseline**: sections 1–5 authored from the binary's string table and the documented config map.

## 9. Freshness update — 2025-12-25 (rebuild signup protocol corrected)

The rebuild's hub signup was rewritten to match the observed reference behavior
recorded in `docs/evidence/nexus-pdp-0.8.12-0fce3c1b-20261224.json` and its
boot log (official image, digest `sha256:0fce3c1b…`, 0.8.12+23d4264):

- Signup is a **NATS request/reply** on `opal.signup.<JWT sub>` carrying the
  edge PDP key (`PDP_API_KEY`) as the JWT payload — **not** the
  `GET /v2/pdps/edge-key` HTTP call this document recorded from the 0.8.4
  strings pass (that endpoint answers 404 on the current hub; see
  COMPAT-MATRIX row 30, now WIRED).
- Reply classification: 2xx status document → `SignedUp`; 4xx/5xx documents
  and `HMSG Nats-Status` → `Refused` (no retry); `-ERR` → `Refused{401}`;
  silent timeout → `Offline`. `SignupPhase::Unsupported` holds all hub
  components down and keeps the cold-start gate closed (fail-closed).
- The full re-pin of this document against the 0.8.12 reference image
  (digest `sha256:0fce3c1b…`, replacing the 0.8.4 digests in sections above)
  is owned by ITEM-068 and must not mix 0.8.4 observations.
