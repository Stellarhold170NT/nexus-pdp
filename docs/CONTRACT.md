---
id: contract
schema: document
watches:
  paths:
    - "crates/**"
    - "tests/**"
  review_after: 30d
---

# Nexus PDP I/O contract

Contract for the Nexus PDP rebuild in this repo. Baseline: `permitio/nexus-pdp:0.8.4`.

Terms used throughout:

- **PDP**: policy decision point; the service that answers authorization queries.
- **Control plane** (Nexus logs call it the **hub**): the Permit cloud service that stores policy and data and pushes changes to PDPs.
- **Stale episode**: the period in which the PDP serves data that may be behind the control plane.
- **Nexus PDP API key**: the environment-scoped key the container accepts as its bearer token. It is not the ordinary environment API key.

Every claim cites a source from the list below. A question the sources do not settle is marked `docs-silent` and must be settled by differential testing against 0.8.4 before the rebuild hard-codes a behavior.

## Sources

Concept pages:

- [A1] https://docs.permit.io/concepts/pdp/nexus-pdp-architecture/
- [A2] https://docs.permit.io/concepts/pdp/nexus-pdp-how-it-works/
- [A3] https://docs.permit.io/concepts/pdp/nexus-pdp-feature-parity/ (states: as of November 2026)
- [A4] https://docs.permit.io/concepts/pdp/nexus-pdp-configuration/
- [A5] https://docs.permit.io/concepts/pdp/nexus-pdp-deployment/
- [A6] https://docs.permit.io/concepts/pdp/nexus-pdp-offline-mode/
- [A7] https://docs.permit.io/concepts/pdp/nexus-pdp-benchmarks/
- [A8] https://docs.permit.io/concepts/pdp/nexus-pdp/
- [A9] https://docs.permit.io/concepts/pdp/overview/

Enforce pages:

- [B1] https://docs.permit.io/how-to/enforce-permissions/check/
- [B2] https://docs.permit.io/how-to/enforce-permissions/bulk-check/
- [B3] https://docs.permit.io/how-to/enforce-permissions/user-permissions/
- [B4] https://docs.permit.io/how-to/enforce-permissions/authorized-users/
- [B5] https://docs.permit.io/how-to/enforce-permissions/data-filtering/

API reference:

- [C1] https://docs.permit.io/api/pdp-api-reference/

Live reference captures (differential evidence; protocol in `docs/COPYBARA-PLAN.md`):

- [D1] `copybara/reference.json` — live observations of the `0.8.4` reference instance over the corpus in `copybara/corpus/`, two runs per scenario.

`POST /user-tenants` has no dedicated enforce page; it is covered by [A3] and by the old PDP code (see `docs/OLD-PDP-MAP.md`).

## 1. Process and port model

- One Rust process supervises two child processes: OPA and a NATS leaf node. [A1]
- The embedded database is SurrealDB on RocksDB, stored on local disk. [A1] [A4]
- Request path: client -> :7000 -> OPA (loopback) -> query loopback :7002 -> embedded database. [A1]
- Sync path: NATS leaf -> change ingest -> gap detector -> rebuild orchestrator -> embedded database. [A1]
- The two paths meet only at the embedded database; sync never blocks a decision. [A1]
- The PDP never contacts the control plane to authenticate a request or to answer one; the NATS link carries data updates only. [A1]

Ports [A1]:

| Port | Bind | Purpose |
| --- | --- | --- |
| 7000 | all interfaces | Authorization API; the only port services call |
| 7001 | all interfaces | Health and readiness; the port orchestrators probe |
| 7002 | loopback | Query loopback: serves OPA relationship data |
| 7003 | loopback | Bundle loopback: serves OPA the Rego bundle |
| 8181 | loopback | OPA |
| 4222, 8222 | loopback | NATS leaf client and monitoring |

The image exposes only 7000 and 7001. [A1]

## 2. Authentication

- Authorization API: `Authorization: Bearer <Nexus PDP API key>`, compared in constant time, no network call. [A5]
- Any other token is rejected with 401; this includes the environment API key and the project or organization key the container may have been started with. [A5] [A4]
- The scheme is accepted only as `Bearer` or `bearer`; any other capitalization gets 401 even with the right key. The container PDP accepts any capitalization. [A9]
- Nexus error semantics differ from the container PDP [A9]:
  - 401 is a JSON body `{"message": "Unauthorized"}` (the container PDP answers plain text).
  - Body failures and the token check answer in a pinned order. With a bearer token presented, Nexus parses the request body first: a body that is not valid JSON gets 400 plain text, a missing or wrong-typed required field gets 422 plain text, a missing `Content-Type: application/json` gets 415 plain text, and a body over 2 MB gets 413 plain text, and only then a wrong token gets the 401 JSON body. With no bearer token at all, the rebuild answers the 401 JSON body before any body parsing on `POST /allowed`; the reference answers 401 `application/json` to a missing bearer ([D1] observation `010-err-missing-bearer`).
- `GET /health` and `GET /health/ready` on :7001 need no authentication. [A5] [A6]
- `GET /health/detail` requires the same bearer. [A5]
- Forwarded routes require the same bearer; without it the PDP answers 401 with no body and forwards nothing. [A4]

## 3. Authorization endpoints

Compatibility rule: Nexus PDP accepts the same paths, request bodies, and response bodies as the container PDP (`permitio/pdp-v2`) on the endpoints it implements. [A3] Where a shape below is defined by the container PDP, the source is a B-page plus the old PDP code mapped in `docs/OLD-PDP-MAP.md`.

### 3.1 POST /allowed

Request body:

- `user`: user key string, or object with `key` and optional `attributes`. [B1]
- `action`: action key string. [B1]
- `tenant`: optional tenant key string at the top level of the body, between `action` and `resource`. Not in [B1]; carried by the captured request shape ([D1] corpus `001-allowed.json`) and accepted by the rebuild, which omits it from the policy input when unset.
- `resource`: resource type string (`document`), instance string (`document:123`), or object with `type`, optional `key`, optional `tenant`, optional `attributes`. [B1]
- `context`: optional object passed to policy evaluation. [B1]

Response 200: body contains `allow`: true or false. [B1]

- The container PDP response also carries `query`, `debug`, and a legacy `result` field; whether 0.8.4 keeps them is `docs-silent`. Verify.
- A bare-string `user` is accepted by the B1 curl example; the container PDP request schema requires a user object (`docs/OLD-PDP-MAP.md`, Rust shapes). Measured against the reference: a bare-string `user` gets 422 plain text ([D1] observation `001-allowed`), so 0.8.4 requires the user object.

Headers: `X-Permit-Stale-Seconds` on 2xx answers of authenticated requests while stale (Section 7).

Timeout semantics: a data query that runs past `QUERY_DEFAULT_TIMEOUT_MS` fails, and the check returns the normal deny answer; the only distinguishing signal is a `Failed to query` warning in the PDP log. [A4]

Errors: Section 2 applies here with the pinned order of §2: on `POST /allowed` a request with no bearer token gets the 401 JSON body before the body is parsed, and with a token presented a bad body gets 400, 422, 415, or 413 plain text before a wrong token gets the 401 JSON body. The 5xx body is `docs-silent`; the container PDP baseline is `401`/`403` plain text on credentials and `{"detail": "<message>"}` on internal errors (`pdp-server/src/api/authn_middleware.rs:12-70`, `pdp-server/src/errors.rs:33-41`). Verify.

### 3.2 POST /allowed/bulk

- Request: a JSON array of `/allowed` check objects, same item schema. [B2]
- Response: one decision per item, in request order; SDKs flatten it to an array of booleans. [B2]
- The container PDP body is `{"allow": [<decision objects>]}`; whether 0.8.4 keeps this shape is `docs-silent`. Verify.
- On the container PDP, a bulk check that exceeds `PDP_OPA_CLIENT_QUERY_TIMEOUT` (default 1 s) returns a timeout error instead of decisions. [B2] On Nexus the equivalent knob is `QUERY_DEFAULT_TIMEOUT_MS`, whose documented failure mode is the normal deny with a `Failed to query` warning [A4]; the bulk-specific 0.8.4 behavior is `docs-silent`. Verify.

### 3.3 POST /user-permissions

Request body: `user` (object), optional `tenants` (list of tenant keys), optional `resources` (list of `type:key`), optional `resource_types` (list of type keys), optional `context`. [B3]

Response: an object keyed by `__tenant:<tenant_key>` for tenant entries and `<type>:<key>` for instances. Each value has:

- `tenant`: tenant key and attributes, for a tenant entry. [B3]
- `resource`: type, key, attributes, for an instance entry. [B3]
- `permissions`: list of `resource:action` strings. [B3]
- `roles`: list of granting roles. [B3]

An empty object means the user has no permissions in the environment. [B3]

Context flag `enable_abac_user_permissions: true` adds ABAC-derived permissions on the container PDP and requires `resource_types`; on Nexus, ABAC is never evaluated (Section 9), so the flag cannot add results. [B3] [A3]

Deadline: this endpoint runs on its own longer deadline (`PDP_ABAC_LIST_TIMEOUT_MS`), not `OPA_TIMEOUT_MS`. [A4]

### 3.4 POST /authorized_users

Request body: `action` (string), `resource` (type string, instance string `type:key`, or object with `type` and optional `key`, `tenant`, `attributes`), optional `context`. [B4]

Response:

- `resource`: `type:*` for a type query, `type:key` for an instance query. [B4]
- `tenant`: the tenant the result is about. [B4]
- `users`: object keyed by user key; each value is the list of role assignments that grant the action, each with `user`, `tenant`, `resource`, `role`. [B4]

Role formats: instance roles are `type#role`; a tenant-level assignment carries resource `__tenant:<tenant_key>` and the bare role key on the container PDP, while the Cloud PDP prints `__tenant#<role>`. [B4] The 0.8.4 tenant-level role string is `docs-silent`. Verify.

Context flag `enable_abac_authorized_users: true` adds ABAC-derived users on the container PDP only (Section 9). [B4]

Deadline: same list-endpoint deadline as 3.3. [A4]

### 3.5 POST /user-tenants

- Request body: `user` (object), optional `context`. Source: old PDP schema (`docs/OLD-PDP-MAP.md` Section 4).
- Response: list of tenant entries `{key, attributes}`. Source: old PDP schema.
- Nexus implements the endpoint. [A3]
- The 0.8.4 request and response bodies are `docs-silent`. Verify.

### 3.6 AuthZen endpoints

Implemented routes [A3]:

- `POST /access/v1/evaluation`
- `POST /access/v1/evaluations`
- `POST /access/v1/search/subject`
- `POST /access/v1/search/resource`
- `POST /access/v1/search/action`
- `GET /.well-known/authzen-configuration`

Nuances [A3]:

- No pagination: a search returns all results in one response, and `page.next_token` is always empty.
- Resource search does not filter by the requested action; it returns every resource of the requested type on which the subject has any permission.
- Action search matches a `tenant` set in the resource's `properties` and returns that tenant's actions; the container PDP returns none in that case.

Required body fields and equivalence, per [A9]:

| Operation | Path | Required body fields | Answered like |
| --- | --- | --- | --- |
| Access evaluation | `/access/v1/evaluation` | `subject`, `action`, `resource` | `POST /allowed` |
| Access evaluations | `/access/v1/evaluations` | `evaluations`, with `subject`, `action`, `resource` at top level or per item | `POST /allowed/bulk` |
| Subject search | `/access/v1/search/subject` | `subject` (with `type`), `action`, `resource` | `POST /authorized_users` |
| Resource search | `/access/v1/search/resource` | `subject`, `action`, `resource` (with `type`) | `POST /user-permissions` |
| Action search | `/access/v1/search/action` | `subject`, `resource` | `POST /user-permissions` |
| Discovery | `/.well-known/authzen-configuration` | none | lists the endpoints above |

- AuthZen errors carry an HTTP status and a description, not an AuthZen error code. [A9]
- Discovery answers without a token; every other AuthZen endpoint requires the bearer. [A9]
- On `/access/v1/evaluations`: an item without `subject`, `action`, or `resource` and no top-level value gets 400 plain text; an empty `evaluations` array gets 400 with JSON body `{"evaluations": []}` on Nexus; both checks run after the token check. [A9]
- Deadline: the searches run on `PDP_ABAC_LIST_TIMEOUT_MS`. [A4]

### 3.7 Endpoints Nexus does not implement

- `POST /allowed/all-tenants` [A3]
- `POST /allowed_url` [A3]
- `/local/*` local enforcement APIs [A3]
- `GET /metrics` [A3]
- Policy as code and custom Rego bundles [A3]
- CORS headers on locally served routes [A3]
- Kong, NGINX, Envoy integrations; custom data sources [A3]
- ABAC policies: denied, not an error (Section 9) [A3]

`Cache-Control`: the container PDP honors `no-cache` and `no-store` and parses but ignores `max-age=` on the decision endpoints (old code `pdp-server/src/headers.rs:196-215`). The Nexus configuration reference lists no cache settings [A4]. The rebuild accepts and ignores `Cache-Control` on the decision endpoints; the 0.8.4 behavior is `docs-silent`. Verify.

### 3.8 Unknown paths

The behavior for a path outside the implemented set (status, body) is `docs-silent`. Verify.

## 4. Forwarding to the Permit API

Routes [A4]:

| Request to PDP | Forwarded to |
| --- | --- |
| `/cloud/{path}` | `{Permit API}/v1/{path}` |
| `/facts/{path}` | `{Permit API}/v2/facts/{project}/{environment}/{path}` with the PDP's own project and environment |
| `/v2/facts/{project}/{environment}/{path}` | same target; the PDP substitutes its own project and environment |

- In 0.8.3 and 0.8.4 the forward target is `PDP_BACKEND_URL`. From 0.8.5 it is the URL the control plane names at signup; until then the PDP answers `503 API_URL_UNKNOWN` and sends nothing. [A4]
- Methods: GET, HEAD, OPTIONS, POST, PUT, PATCH, DELETE. Any other method gets 405 with no body. [A4]
- Forwarded: method, path, query string, body. Headers: only `Authorization` and `Content-Type`. [A4]
- Response: the Permit API's answer unchanged, except removed connection (hop-by-hop) headers, `Set-Cookie`, and `Strict-Transport-Security`. The Permit API's own `Access-Control-*` headers pass through; the PDP adds no CORS headers of its own. [A4]
- The legacy `/sdk` routes are not forwarded. [A4]

Self-answered errors, JSON body with `error_code` and `message` [A4]:

| Condition | Answer |
| --- | --- |
| No forward target named (0.8.5+) | `503 API_URL_UNKNOWN` |
| Permit API has not started its answer within 75 seconds | `504 API_TIMEOUT`; if an answer started, the connection is closed, except on a waiting write |
| Request body over 10 MiB | `413 BODY_TOO_LARGE` |
| 64 requests already being forwarded | `503 PROXY_BUSY` |
| Permit API unreachable | `502 API_UNREACHABLE` |
| `/facts` before the project is read; read fails or exceeds 10 seconds | `503 PROJECT_UNAVAILABLE`; the next `/facts` request retries |
| Path escapes its route via `.` or `..` segments, or contains `%2F`, `%5C`, `%2E` | `400 PATH_OUTSIDE_ROUTE` |

### 4.1 Writes that wait for local application (read-your-own-writes, 0.8.4+)

Waiting routes [A4]: `POST users`, `PUT users/{id}`, `PATCH users/{id}`, `POST tenants`, `POST users/{id}/roles`, `DELETE users/{id}/roles`, `POST role_assignments`, `DELETE role_assignments`, `POST resource_instances`, `PATCH resource_instances/{id}`, `POST relationship_tuples`; the same routes under `/v2/facts/...`.

- The PDP returns only after it has applied the change locally, or when the wait ends. The write itself is always made by the Permit API. [A4]
- `X-Wait-timeout` (request header): seconds to wait. Default: `PDP_LOCAL_FACTS_WAIT_TIMEOUT` (10). `0` disables waiting. A negative value or `inf` waits without its own limit; any wait ends after about 600 seconds. [A4]
- `X-Timeout-Policy` (request header): answer when the wait ends before application. `ignore` (default) returns the Permit API's answer; `fail` answers 424. [A4]
- Invalid value in either header: 400 (`INVALID_WAIT_TIMEOUT` or `INVALID_TIMEOUT_POLICY`), and nothing is forwarded. [A4]
- A 424 does not mean the write failed; the change still arrives through the control plane. [A4]
- If the Permit API refuses the write, the answer returns at once. If the answer does not state a change count, or 1024 waits are already in flight, the PDP answers at once under the timeout policy. [A4]
- The PDP reads the Permit API's whole answer before waiting: no answer within 75 seconds gives `504 API_ANSWER_TIMEOUT`; broken connection gives `502 API_ANSWER_BROKEN`; answer over 10 MiB gives `502 API_ANSWER_TOO_LARGE`. The wait adds to the 75 seconds. [A4]
- Outbound additions: `X-Request-ID` (generated), `X-Permit-Count-Changes: true` unless `X-Wait-timeout` is `0`; `DELETE users/{id}/roles` and `DELETE role_assignments` get `return_deleted=true` in the query. [A4]
- Other forwarded requests ignore both headers. 0.8.3 forwards these writes without waiting. [A4]

## 5. Environment variables

### 5.1 Credentials [A4]

| Variable | Default | Role |
| --- | --- | --- |
| `PDP_API_KEY` | required | Nexus PDP API key of the one environment served |
| `PDP_PROJECT_API_KEY` | none | Project key; requires `PDP_ACTIVE_ENV` (0.8.3+) |
| `PDP_ORG_API_KEY` | none | Organization key; requires `PDP_ACTIVE_PROJECT` and `PDP_ACTIVE_ENV` (0.8.3+) |
| `PDP_ACTIVE_PROJECT` | none | Project id or key, with `PDP_ORG_API_KEY` |
| `PDP_ACTIVE_ENV` | none | Environment id or key, with a project or org key |
| `PDP_BACKEND_URL` | `https://api.permit.io` | Permit API for the key fetch; must be https except localhost and loopback; validated at startup even when `PDP_API_KEY` is set |
| `PDP_CONTROL_PLANE` | unset | Overrides the control-plane address carried in the key; leave unset unless support asks |

Precedence: `PDP_API_KEY` wins over a project or org key (warning logged); a project key beats an organization key; every key used for the fetch needs write access to the environment; a read-only key stops the startup. [A4]

Startup fetch errors [A4]: `401` invalid or revoked key; `400` an environment key instead of project/org key; `403 KEY_SCOPE` no access to the environment; `403 FORBIDDEN_ACCESS` value is not an API key; `404` no such project or environment; `404 NOT_PROVISIONED` Nexus not activated for the environment.

### 5.2 Storage and ports [A4]

| Variable | Default | Role |
| --- | --- | --- |
| `EDGE_DB_PATH` | `/var/lib/edge-pdp/db` | Embedded database directory; must be persistent |
| `EDGE_DATA_DIR` | `/var/lib/edge-pdp` | Event store and generated configuration; must be persistent; never holds NATS credentials |
| `PDP_RUNTIME_DIR` | `/tmp/edge-pdp` | NATS credentials directory; absolute, writable by uid 10001, owned by that user or root, no symlink, not on the persistent volume, not under `EDGE_DATA_DIR` or `EDGE_DB_PATH`; one PDP per directory |
| `EDGE_PUBLIC_PORT` | `7000` | Authorization API port |
| `EDGE_HEALTH_PORT` | `7001` | Health and readiness port |

Ports 7002, 7003, 8181, 4222, 8222 are loopback-only and are not set by these variables. [A4]

### 5.3 Behavior and tuning [A4]

| Variable | Default | Role |
| --- | --- | --- |
| `RUST_LOG` | `info` | Log level; `info,edge_pdp=debug` adds PDP debug logs |
| `PDP_DEBUG` | unset (off) | Adds debug information to policy evaluation requests |
| `OPA_TIMEOUT_MS` | `2000` | Whole-decision OPA deadline, except list endpoints and AuthZen searches |
| `QUERY_DEFAULT_TIMEOUT_MS` | `1000` | Per data-query deadline; an exceeded query denies the check (3.1) |
| `PDP_ABAC_LIST_TIMEOUT_MS` | not published | Deadline for `/user-permissions`, `/user-tenants`, `/authorized_users`, AuthZen searches |
| `EDGE_PARALLELISM` | `4` | Concurrent change transactions |
| `EDGE_DECISION_LOG_OPT_OUT` | `false` | `true` stops sending decision logs to Permit |
| `EDGE_DRAIN_TIMEOUT_SECS` | `10` | In-flight request drain budget on shutdown |
| `EDGE_CHILD_TERMINATION_TIMEOUT_SECS` | `30` | SIGTERM-to-SIGKILL budget for OPA and NATS |
| `EDGE_WAL_RETENTION_INTERVAL_SECS` | `300` | Seconds between event-store cleanup passes |
| `EDGE_WAL_RETENTION_MIN_AGE_SECS` | `3600` | Minimum age of a removable change |
| `PDP_LOCAL_FACTS_WAIT_TIMEOUT` | `10` | Default wait for a waiting write; container environment only; a non-number stops startup |
| `PDP_LOCAL_FACTS_TIMEOUT_POLICY` | `ignore` | Default policy for a waiting write; any other value stops startup |

Keep `OPA_TIMEOUT_MS` above `QUERY_DEFAULT_TIMEOUT_MS` (the PDP warns at startup otherwise) and below the client's own timeout. [A4]

Set Kubernetes `terminationGracePeriodSeconds` to at least `EDGE_DRAIN_TIMEOUT_SECS` + `EDGE_CHILD_TERMINATION_TIMEOUT_SECS` (40 seconds at the defaults). [A4]

### 5.4 Child process logging [A4]

| Variable | Default | Role |
| --- | --- | --- |
| `EDGE_NATS_LOG_LEVEL` | follows `RUST_LOG` | NATS leaf level: `info`, `debug`, `trace` |
| `EDGE_OPA_LOG_LEVEL` | follows `RUST_LOG` | OPA level: `debug`, `info`, `error` |

`trace` logs raw NATS payloads and OPA `debug` logs request and response bodies; both expose authorization data. [A4]

### 5.5 Offline and stale [A4]

| Variable | Default | Role |
| --- | --- | --- |
| `PDP_MAX_STALE_SECS` | unset (no limit) | Stale-episode limit before not-ready; at least 1; `0` fails startup |
| `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME` | `false` | Allows an offline start; container environment only |
| `PDP_SIGNUP_RECORD_MAX_AGE_SECS` | `604800` (7 days) | Cap on offline start, post-outage serving, and heal; at least 1; `0` fails startup |

### 5.6 Image-baked environment (not in the docs pages)

The 0.8.4 image sets `EDGE_DATA_DIR`, `EDGE_DB_PATH`, `EDGE_NATS_BIN`, `EDGE_OPA_BIN`, `EDGE_HEALTH_PORT`, `EDGE_PUBLIC_PORT`, `EDGE_LOG_FORMAT=json`. Evidence owner: static analysis of the reference container image, `docs/IMAGE-FOOTPRINT.md`. The three variables `EDGE_NATS_BIN`, `EDGE_OPA_BIN`, `EDGE_LOG_FORMAT` appear in no page cited here.

### 5.7 Storage engine sizing (no environment control) [A4]

- Block cache: half the memory limit minus 1 GiB, at least 16 MiB.
- Write buffer: 32 MiB under a 1 GiB limit, 64 MiB under 16 GiB, 128 MiB from 16 GiB.
- Write buffers in memory: 2 under 4 GiB, 4 under 16 GiB, 8 under 64 GiB, 32 from 64 GiB.
- Below 2304 MiB the PDP refuses to start and exits with code 78 (0.8.0+). [A4] [A5]
- The `SURREAL_ROCKSDB_*` variables do not change the serving database's memory; only the cold-start load step reads them, and the startup logs a warning listing any that are set. [A4]

## 6. Health and readiness

Port 7001 [A5] [A6]:

- `GET /health`: no authentication; always 200; per-component status; answers from process start, including during a cold start.
- `GET /health/ready`: no authentication; 200 only when every gating component is up; 503 otherwise; stays 200 with `"state": "serving_stale"` while stale (0.8.1+).
- `GET /health/detail`: bearer required; full detail: child restart counts and exit codes, change-stream position versus the oldest retained change, staleness fields, decision-log shipping status.
- Gating components in 0.8.1+ (ten): `nats_leaf`, `hub_link`, `wal_mirror`, `kv_source`, `policy_files_source`, `policy_data_source`, `embedded_db`, `opa`, `query_loopback`, `bundle_server`. In 0.8.0: the same list without `hub_link`. [A5]
- After the PDP has served: `hub_link`, `wal_mirror`, or `kv_source` going down keeps readiness at 200 with `"state": "serving_stale"`; any other gating component going down gives 503; `hub_link` reading `rejected` gives 503. [A5]
- `state` values: `starting`, `stalled` (starting, no component status change for 60 seconds), `ready`, `serving_stale`, `not_ready`, `shutting_down`. [A6]
- Staleness fields in `/health/detail`: `state`, `stale_on`, `stale_seconds`, `stale_limit_exceeded`; `components.hub_link` reads `up`, `down`, or `rejected`; `components.cold_rebuild` detail carries `rebuilding`, `healing`, `refused`, `ceiling_at`, `last_error`, `rebuild_blocked`. [A6]

Port 7000 [A3] [A5]:

- `GET /health` and `GET /healthy` always return 200 (kept for container-PDP tooling).
- `GET /ready` returns the same status code as `:7001 /health/ready` with a body of only `{"status": "ok"}` or `{"status": "error"}`.
- Port 7000 opens only once the PDP first reports ready; before that, connections are refused (cold start; also an offline start that is already past `PDP_MAX_STALE_SECS`). [A3] [A6]
- Probe 7001, never 7000: 7000 has no `/health/ready` (404) and is closed during cold start. [A5]

Stall reporting [A2]:

- Every 30 seconds the PDP writes one heartbeat row to its own namespace. Three consecutive writes that do not finish within 10 seconds mark `ingest` down (never affects readiness), add `stalled: true`, `stalled_since` (UTC, RFC 3339), and `stalled_seconds` under `ingest` in `/health/detail`, log `embedded database writes are stalled` at ERROR, and increment the OpenTelemetry counter `edge_pdp.embedded_db.write_stalls` when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
- The next successful write returns `ingest` to `up` with a WARN log.

## 7. Stale serving and offline mode (0.8.1+)

### 7.1 Stale episode and X-Permit-Stale-Seconds

- Episode start [A6]: the first loss of the control plane (including credential refusal), a serving rebuild, or, for an offline start, the `FRESH` time of the served data. Episode end: the PDP is current again.
- While stale [A6]: `:7001 /health/ready` keeps 200 with `"state": "serving_stale"`; port 7000 keeps answering; changes stop arriving.
- `X-Permit-Stale-Seconds` [A6]:
  - Added to every 2xx answer of an authenticated request while the PDP is behind the control plane; value is the whole number of seconds since the episode began, read once when the request starts.
  - Never on GET or HEAD, never on 401 or any other 4xx or 5xx.
  - Present in every readiness state while stale: serving stale, past `PDP_MAX_STALE_SECS`, refused by the control plane, not ready for a local reason, shutting down.
  - Missing header on a 2xx answer to an authenticated request means the PDP was current.
  - The same value reaches OPA as `input.stale_seconds`, outside `input.context`; a caller cannot set it. [A6]

### 7.2 PDP_MAX_STALE_SECS

Past the limit [A6]: `:7001 /health/ready` returns 503 with `"state": "not_ready"`; `:7000 /ready` returns 503 with `{"status": "error"}`; `/health/detail` reports `"stale_limit_exceeded": true`; Kubernetes stops routing; the PDP still answers any caller that reaches it, with the header.

### 7.3 Offline start

- Default: every start signs up with the control plane; an unreachable control plane fails the start with WARN `the hub is unreachable, and offline serving is off` and error `establish identity: the hub is unreachable`. [A6]
- Unreachable means: the host name does not resolve, or no resolved address sends a byte before it is refused, reset, timed out after 5 seconds, or closed. Any answer, including a refusal, means reachable; a start that got an answer and failed removes the signup record. [A6]
- With `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME=true`, an offline start serves the volume's data only when all hold [A6]:
  1. A signup record at `EDGE_DATA_DIR/identity/last_signup.json` for the same environment and account, no older than `PDP_SIGNUP_RECORD_MAX_AGE_SECS`, and no more than 5 seconds ahead of the container clock. While connected and current, the PDP rewrites its timestamp about every hour, or every quarter of the max age when shorter.
  2. `ACTIVE` in `EDGE_DB_PATH` names a database this PDP built or served for the same environment and account, with no lost or owed change.
  3. `FRESH` in `EDGE_DB_PATH` proves the data was current; the PDP writes it every 30 seconds while serving and current; a `FRESH` time ahead of the container clock does not count.
  4. The policy-data store still holds every schema key the database recorded.
  5. Nothing on the volume indicates it is a copy of another PDP's volume.
- Otherwise the start logs ERROR `the hub is unreachable, and this boot may not serve this volume without it` with a `reason`, and exits, removing nothing. [A6]
- What it does [A6]: logs WARN `the hub is unreachable: booting offline` with `serves_offline_for_secs`; starts the NATS leaf with its link held; serves stale from the `FRESH` time (`hub_link` reads `down` with `"local_only": true`); opens port 7000 when the local components are up.
- With `PDP_MAX_STALE_SECS` set and the data already older than it: `not_ready`, port 7000 never opens, exit at the startup readiness deadline (120 seconds by default). [A6]
- An offline start requires `PDP_API_KEY`: a container started with a project or organization key retries the Permit API for up to two minutes, then fails with an error ending `offline boot needs PDP_API_KEY (an environment key)`, regardless of `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME`. [A4] [A6]
- Accepted risks when set [A6]: an incomplete policy store on the volume is served as it is; a copied volume started elsewhere with the same key also serves (once both reach the control plane, that volume never starts offline again); changes made during the downtime, including credential revocation, take effect only after reconnect and catch-up.

### 7.4 Serve cap, reconnect, heal

- Serve cap [A6]: when the signup record ages past `PDP_SIGNUP_RECORD_MAX_AGE_SECS` without catch-up, the PDP logs ERROR `this edge booted offline and has not caught up with the hub since`, shuts down as on SIGTERM (port 7000 closes first, 7001 last), and exits with code 1, removing nothing. Only catching up lifts the cap; both the monotonic and the wall clock are checked.
- Reconnect after an offline start [A6]: retries in place with a random backoff, ceiling starting at 2 seconds and doubling to 60 seconds. A successful signup links the running NATS leaf without a restart.
  - Warm: the change stream was last active less than 540 seconds before the reconnect and the volume shows no copy; changes resume from the held position; log `reconnected to the hub in place and resumed warm`.
  - Cold otherwise: a new database is built from a snapshot beside the served one and swapped in; the rebuild starts at once, or after about 10.5 minutes when the control plane may still hold the old position. A rebuild lacking disk space keeps serving stale and retries.
- Policy waits for data [A6]: until caught up, OPA keeps the policy served offline; a cold rebuild swaps data, policy, and schema together; a warm resume can briefly mix a newer policy with older data.
- A reconnect that reaches the control plane and then fails (for example a refusal) logs WARN `a reconnect reached the hub but failed`, keeps the record and data, and retries with the same backoff. [A6]
- Online heal [A6]: when the change stream has not been live over the link for 540 seconds (9 minutes), the PDP logs WARN `LOCAL_WAL's source has not been live over the hub link`, holds the policy, and stops applying changes. If the stream is live again on the same position within 30 more seconds, it resumes warm with no signup and no rebuild; otherwise it signs up again with backoff and rebuilds while serving stale.
- Heal ceiling [A6]: `PDP_SIGNUP_RECORD_MAX_AGE_SECS` after the control plane last accepted the PDP. At the ceiling: ERROR `this edge was healing a cut past the WAL consumer reap...`, shutdown, exit code 1, nothing removed. Catch-up disarms the ceiling unless the control plane denied the PDP after its signup.
- Refused heal signup [A6]: retries with backoff, removes nothing, keeps serving the held policy until the ceiling; `cold_rebuild` reports `"refused": true` with `ceiling_at`; the first refusal logs WARN `the hub refuses this edge's signup while it heals`.

### 7.5 Log lines to watch (match on the prefix) [A6]

| Level | Message starts with | Meaning |
| --- | --- | --- |
| WARN | `serving stale: answering from data that may be behind the hub` | Stale episode began; the PDP stays ready |
| INFO | `no longer serving stale` | Current again, or `still_behind=true` readiness drop |
| WARN | `serving stale past the WAL consumer reap` | Episode passed 600 seconds; repeats every 10 minutes |
| WARN | `behind the hub past PDP_MAX_STALE_SECS` | Readiness dropped at the limit |
| WARN | `the hub is unreachable: booting offline` | Offline start began |
| ERROR | `the hub is unreachable, and this boot may not serve this volume without it` | Offline start refused; `reason` says why |
| INFO | `reconnected to the hub in place and resumed warm` | Reconnect resumed the stream |
| ERROR | `this edge booted offline and has not caught up with the hub since` | Serve cap stopped an offline start |
| WARN | `LOCAL_WAL's source has not been live over the hub link` | Online heal began |
| WARN | `the hub refuses this edge's signup while it heals` | Control plane refuses a heal signup |
| ERROR | `this edge was healing a cut past the WAL consumer reap` | Heal ceiling stopped the PDP |

## 8. Sync, consistency, storage

- Four sync planes [A2]: change stream, policy files (Rego bundle), policy schema, snapshot.
- Each change arrives as one transaction: ordered operations with a timestamp and a transaction ID; the message carries the data, so nothing is fetched afterwards. [A2]
- The control plane keeps each PDP's unacknowledged changes; a reconnecting PDP resumes from its last position without re-fetching. [A2]
- Consistency model: eventual, with convergent merge [A2]:
  - Order-independent application: a write applies when its (version, transaction id) pair sorts after the stored one — the nanosecond version decides first, and an equal version is broken by the transaction ULID; each stored record carries the id of the transaction that produced it.
  - One identity, one row: the record keys follow the two observed record-id forms — the scalar numeric id style for actors (`actor:42`) and the composite id of type plus id for instances (`instance:[document,123]`). Every accepted spelling of either form (digit padding, outer whitespace, quoting of the composite parts) normalizes to one canonical key, and the reads, the applies, the settled-version classification, and the snapshot imports resolve each key through it, so one identity lands on one row whatever spelling carried it. Keys outside the two observed forms pass through verbatim.
  - Atomic transactions: a decision never reads half of a multi-part change.
  - Replayed changes have no effect; two PDPs that applied the same set of changes hold the same state.
- The PDP never applies a write itself; writes made through the Permit API become visible after the change arrives through the control plane. Waiting `/facts` writes give read-your-own-writes (4.1). [A2]
- Embedded storage shape: on every boot the store defines the `actor` and `instance` facts tables additively beside the sync tables — SCHEMAFULL, one row per authorization actor and one per resource instance, each carrying the flexible attribute bag and the convergence columns (`is_deleted` defaulting false, the nanosecond change version, the settling transaction ULID) the reference binary's embedded migrations define. Beside them boot the SCHEMAFULL relation tables `assigned` (`TYPE RELATION FROM actor TO instance`) and `related` (`TYPE RELATION FROM instance TO instance`), each carrying the relation key and the same convergence columns and no unique index: the composite edge id — resolved through the same record-identity normalization as the endpoints — is the row identity, only a strictly newer (`last_changed_ns`, transaction ULID) settlement moves an edge row, the endpoints of an existing edge never move, and the deletion flag marks the tombstone in place. Every statement is `IF NOT EXISTS` and defines only new tables, so an existing database keeps its tables, its fields and its rows; the sync tables stay SCHEMALESS and the change-ingest apply path keeps writing them.
- Gap detector and rebuild [A2]: if the PDP's position is older than the oldest retained change, the stream cannot close the gap and the rebuild orchestrator builds a new database in a separate directory, then swaps it in atomically. Serving continues; the health endpoint reports serving stale; a rebuild without disk headroom reports `rebuild_blocked`. [A6]
- Cold start [A2]: a snapshot with pre-built database files arrives in chunks, verified by SHA-256 over the assembled payload, and carries the Rego bundle, the schema, and the stream position. A failed checksum, a missing chunk, or an empty snapshot means no serving from a partial data set.
- During cold start, port 7001 answers and port 7000 stays closed. [A2] [A3]
- Event-store retention [A2] [A4]: removes changes that are applied, covered by the served database, and at least `EDGE_WAL_RETENTION_MIN_AGE_SECS` old, checking every `EDGE_WAL_RETENTION_INTERVAL_SECS`; always keeps the newest change; never removes an unapplied change.
- Disk sizing [A2]: 0.8.1+ needs about 3.2x the snapshot on the volume (2.2x when `EDGE_DB_PATH` is on a volume of its own); 0.8.0 and earlier need at least 4x. Measured point: about 20 million facts reached a 7.44 GiB data directory.

## 9. ABAC on Nexus PDP

- A check against a policy that uses condition sets, user sets, or resource sets returns a deny, not an error. [A3]
- Consequence: the `enable_abac_user_permissions` and `enable_abac_authorized_users` context flags cannot add ABAC-derived results on Nexus, and the ABAC parts of bulk checks deny. [A3] [B2] [B3] [B4]

## 10. Normative rules for the rebuild

Each rule binds the implementation; the citation is the section above.

- R1: `:7001 /health` must answer 200 from process start, including during cold start. (6)
- R2: `:7000` must open only after the first ready report. (6)
- R3: `:7000 /health` and `/healthy` must return 200 unconditionally once the port is open. (6)
- R4: `:7000 /ready` must mirror `:7001 /health/ready` with the two-value body. (6)
- R5: Authentication must compare the bearer to the Nexus PDP API key in constant time, with no network call. (2)
- R6: Forwarded routes must answer 401 with no body and forward nothing when the bearer is missing or wrong. (2, 4)
- R7: Forwarded requests must carry only `Authorization` and `Content-Type` extra; forwarded responses must drop hop-by-hop headers, `Set-Cookie`, and `Strict-Transport-Security`. (4)
- R8: Forwarding must enforce the 75-second, 10 MiB, and 64-concurrent limits with the enumerated error codes. (4)
- R9: Locally served routes must send no CORS headers. (3.7)
- R10: ABAC-shaped checks must return a deny. (9)
- R11: `X-Permit-Stale-Seconds` must follow the rules in 7.1 exactly. (7.1)
- R12: Waiting `/facts` writes must implement 4.1, including the 400, 424, 504, and 502 answers. (4.1)
- R13: Stale serving must keep readiness at 200 by default; `PDP_MAX_STALE_SECS` must gate it. (7.2)
- R14: An offline start must enforce the five conditions, the serve cap, and the documented log lines. (7.3, 7.4)
- R15: A query past `QUERY_DEFAULT_TIMEOUT_MS` must return the normal deny, distinguishable only in logs. (3.1)


## Verification status addendum (2026-12-22)

Storage-path wiring (R12 facts/relations, snapshot/replay/restart, query loopback,
readiness with real storage) is implemented in `edge-pdp` and review-gated at
`0d2ecb0` (edge-pdp 23/23 tests including boot persistence and storage live; clippy
`-D warnings` clean). This addendum records verification progress only; requirement
text is unchanged.