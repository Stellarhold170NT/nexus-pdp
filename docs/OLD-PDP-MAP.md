---
id: old-pdp-map
schema: document
watches:
  paths:
    - "pdp-server/**"
    - "watchdog/**"
    - "README.md"
  review_after: 90d
---

# Old PDP map: permitio/PDP -> Nexus PDP

Repo: the upstream working copy (clone of `permitio/PDP`, the container PDP image `permitio/pdp-v2`). Target: `permitio/nexus-pdp:0.8.4`, contract in [CONTRACT.md](CONTRACT.md).

This map reads the real code. Every code claim cites `file:line` inside the upstream working copy; doc claims cite [S1]-[S4] (Sources).

## Language, entrypoint, process model

- Languages: Rust crate `pdp-server` (Axum HTTP server) plus Python package `horizon` (FastAPI), with OPA as a bundled binary. `pdp-server/Cargo.toml`, `pyproject.toml` ("The Python side of the Permit.io PDP: OPAL client, policy-store sync and the PDP API").
- Entrypoint: `Dockerfile:481` -> `CMD ["/app/pdp"]` (the Rust binary).
- The Rust process supervises the Python child and uses an inline OPA: `PDP_HORIZON_PYTHON_PATH` default `python3` (`pdp-server/src/config/horizon.rs:19`), `OPAL_INLINE_OPA_EXEC_PATH=/app/bin/opa` (`Dockerfile:377`).
- Ports at runtime (`Dockerfile:469-471,478`): Rust API on `PDP_PORT=7000`, Python horizon on `PDP_HORIZON_PORT=7001` (host `0.0.0.0`, `horizon.rs:7-11`), OPA on 8181; `EXPOSE 7000 7001 8181`.
- Split of duties: the Rust server answers the fast path (authz, AuthZen, health) and forwards every unmatched path to horizon (`pdp-server/src/api/horizon_fallback.rs:15-22`, wired in `pdp-server/src/api/mod.rs:36-40`); horizon carries the OPAL sync, the legacy enforcer routes, `/cloud` `/facts` proxying, `/local/*`, and system routes (`horizon/pdp.py:656-735`).
- Config: `PDP_API_KEY` required (`pdp-server/src/config/mod.rs:17`); `PDP_CONTROL_PLANE=https://api.permit.io` (`Dockerfile:442`); `PDP_BACKEND_SERVICE_URL` is horizon's proxy target (`horizon/proxy/api.py:107`, defined in `horizon/config.py:124`); OPA query timeout `PDP_OPA_CLIENT_QUERY_TIMEOUT` default 1 s (`pdp-server/src/config/opa.rs:11`); no persistent volume required [S1].

## Endpoints in code

### Rust (pdp-server), port 7000

| Method and path | Code | Notes |
|---|---|---|
| `GET /health`, `GET /ready`, `GET /healthy` | `pdp-server/src/api/health/handlers.rs:191-195` | `check_cache` query flag (`models.rs:20-26`); body `{"status":"ok"\|"error","components":{"horizon":...,"opa":...,"cache":...}}` (`models.rs:28-58`); 503 when a component is down [S3] |
| `POST /allowed` | `pdp-server/src/api/authz/mod.rs:13` | shape `AllowedQuery`/`AllowedResult`, `pdp-server/src/opa_client/allowed.rs:91-121`; honors `Cache-Control` (`headers.rs:196-215`) |
| `POST /allowed/bulk` | `pdp-server/src/api/authz/mod.rs:14` | request is a bare array `Vec<AllowedQuery>` (`api/authz/allowed_bulk.rs:31`); response `{"allow":[<AllowedResult>]}` (`opa_client/allowed_bulk.rs:15-19`) |
| `POST /authorized_users` | `pdp-server/src/api/authz/mod.rs:16-18` | shape `authorized_users.rs:87-121`: `{"resource","tenant","users":{"<user_key>":[{"user","tenant","resource","role"}]}}` |
| `POST /user-permissions` | `pdp-server/src/api/authz/mod.rs:19-22` | shape `user_permissions.rs:76-130`: request `{user, tenants?, resources?, resource_types?, context?}`; response map keyed `__tenant:<key>` or `<type>:<key>` |
| `GET /.well-known/authzen-configuration` | `pdp-server/src/api/authzen/mod.rs:15-19` | bearer required [S3]; body fields `metadata.rs:10-15` |
| `POST /access/v1/evaluation` | `pdp-server/src/api/authzen/mod.rs:20-24` | AuthZen single check |
| `POST /access/v1/evaluations` | `pdp-server/src/api/authzen/mod.rs:25-29` | AuthZen bulk |
| `POST /access/v1/search/subject` | `pdp-server/src/api/authzen/mod.rs:30-34` | subject search |
| `POST /access/v1/search/resource` | `pdp-server/src/api/authzen/mod.rs:35-39` | resource search |
| `POST /access/v1/search/action` | `pdp-server/src/api/authzen/mod.rs` (router, last entry) | action search |
| Trino routes | `pdp-server/src/api/mod.rs:18-19,31-32` | enabled by `PDP_TRINO_AUTHZ_CONFIG_PATH` / `PDP_ALLOW_UNAUTHENTICATED_TRINO` (`config/mod.rs:37-46`) |

- Auth middleware (`pdp-server/src/api/authn_middleware.rs:12-73`): missing header -> `401` plain text; header without `Bearer ` prefix or wrong key -> `403` plain text; any scheme capitalization accepted; constant-time compare (`subtle::ConstantTimeEq`, lines 66-69); no key yet -> `503` `NO_KEY_YET`.
- Error shape for internal failures: `{"detail": "<message>"}` (`pdp-server/src/errors.rs:33-41`).

### Python (horizon), port 7001, reached through the Rust fallback on 7000

| Method and path | Code | Notes |
|---|---|---|
| `POST /allowed` | `horizon/enforcer/api.py:542-579` | v1 body -> `421 MISDIRECTED_REQUEST` (lines 553-559); response `{"allow","result","query","debug"}` |
| `POST /allowed/bulk` | `horizon/enforcer/api.py:515-540` | response `{"allow": [...]}` |
| `POST /allowed/all-tenants` | `horizon/enforcer/api.py:491-513` | response `{"allowed_tenants": [...]}` |
| `POST /allowed_url` | `horizon/enforcer/api.py:367-434` | URL enforcement via OPA `mapping_rules` |
| `POST /nginx_allowed` | `horizon/enforcer/api.py:581+` | NGINX integration |
| `/kong` | `horizon/enforcer/api.py:336-342`, `schemas_kong.py` | Kong integration, gated by `KONG_INTEGRATION` |
| `POST /user-permissions` | `horizon/enforcer/api.py:436-457` | list endpoint |
| `POST /user-tenants` | `horizon/enforcer/api.py:459-489` | response: list of tenant details (`horizon/enforcer/schemas.py:294-296`) |
| `POST /authorized_users` | `horizon/enforcer/api.py:344-365` | list endpoint |
| `GET /local/role_assignments` | `horizon/local/api.py:29+`, mounted at prefix `/local` (`horizon/pdp.py:677-682`) | filters `user`, `role`, `tenant`, `resource`; pagination `page` (>=1), `per_page` (1..100) |
| `/cloud/{path}` (all methods) | `horizon/proxy/api.py:84-112` | forwards to `BACKEND_SERVICE_URL`; write routes (`PUT users`, `DELETE users/{id}`, `POST role_assignments`, `DELETE role_assignments`) send `X-Include-Patch: true` (set at `proxy/api.py:102`) and patch the local store from the response `patch` (patch handler `proxy/api.py:46-82`) |
| `/sdk/{path}` (all methods) | `horizon/proxy/api.py:160-172` | legacy proxy |
| `/healthchecks/opa/ready\|healthy\|system` | `horizon/proxy/api.py:117-160` | proxy to OPA |
| `/facts/*` and `/v2/facts/{proj_id}/{env_id}/*` | `horizon/facts/router.py:35,62,177,220,259,315,440`, mounted `horizon/pdp.py:692-704` | `POST users`, `POST tenants`, `POST/DELETE users/{id}/roles`, `POST/DELETE role_assignments`, `POST resource_instances`, `PATCH resource_instances/{id}`, `POST relationship_tuples`; read-your-own-writes wait (`facts/dependencies.py:45-62`: `X-Wait-timeout`, default `LOCAL_FACTS_WAIT_TIMEOUT`; `X-Timeout-Policy`) |
| `GET /health` | `horizon/enforcer/api.py:311-329` | 200 `{"status":"ok"}` or 503 `{"status":"unavailable"}` |
| `GET /version` | `horizon/system/api.py:15-23` | bearer |
| `POST /_exit` | `horizon/system/api.py:24-35` | control key, exits the app |
| `POST /policy-updater/trigger`, `POST /data-updater/trigger`, legacy `POST /update_policy`, `POST /update_policy_data` | `horizon/pdp.py:737-744` | debounced forced reloads |
| `GET /scalar`, `GET /openapi.json` | `horizon/pdp.py:726-731` | API docs UI |
| `GET /metrics` | OPAL layer toggle `ALLOW_METRICS_UNAUTHENTICATED` (`horizon/config.py:360-364`) | provided by the opal-client dependency, not by this repo's code |

- CORS: no CORS middleware in `horizon/pdp.py` or `pdp-server/src`; the container PDP's allow-any-origin behavior comes from the OPAL layer [S3].
- OPA direct access: OPA is exposed on 8181 (`Dockerfile:478`), so SDKs can call it (`getUserPermissionsFromOPA`, Compile API) [S3].

## Mapping old -> Nexus (keep / change / drop)

### Keep (same method, path, and I/O)

| Old | Nexus | Where |
|---|---|---|
| `POST /allowed` | native | CONTRACT.md "POST /allowed" |
| `POST /allowed/bulk` (bare array in, `{"allow":[...]}` out) | native | CONTRACT.md "POST /allowed/bulk" |
| `POST /user-permissions` | native | CONTRACT.md "POST /user-permissions" |
| `POST /authorized_users` | native | CONTRACT.md "POST /authorized_users" |
| `POST /user-tenants` (horizon-only) | native | CONTRACT.md "POST /user-tenants" |
| AuthZen 5 POST routes + discovery | native | CONTRACT.md "AuthZen endpoints" |
| `GET /health`, `GET /healthy`, `GET /ready` on 7000 | kept with new semantics | CONTRACT.md "Health and readiness" |
| `/cloud/{path}`, `/facts/*`, `/v2/facts/*` forwarding | native (Rust, new error contract) | CONTRACT.md "Forwarding" |
| Read-your-own-writes headers `X-Wait-timeout`, `X-Timeout-Policy` | kept, new defaults and error codes | CONTRACT.md "Writes that wait" |

### Change

| Aspect | Old (code) | Nexus 0.8.4 (docs) |
|---|---|---|
| Auth failure | `401`/`403` plain text; any scheme capitalization; token checked before body (`authn_middleware.rs:12-73`) [S3] | `401` JSON `{"message":"Unauthorized"}`; only `Bearer`/`bearer`; AuthZen body parsed before token [S4] |
| AuthZen discovery | bearer required [S3] | no token [S4] |
| Health | `{horizon, opa, cache}` components on 7000; horizon `/health` on 7001 (`health/handlers.rs`, `enforcer/api.py:311`) | 10 sync components + `ingest`; `state` machine; `/health/detail` needs bearer; probes on 7001 [S3] |
| Cold start | none (in-memory OPA data) | volume-based; port 7000 closed until first ready -> connection refused [S3] |
| `/ready` | Rust component check on 7000 (`health/handlers.rs:164`) | mirrors `:7001 /health/ready`, body `{"status":"ok"\|"error"}` [S3] |
| Forwarding target | horizon -> `PDP_BACKEND_SERVICE_URL` (`proxy/api.py:107`) | Rust -> `PDP_BACKEND_URL` (0.8.4), with `error_code` bodies, path-traversal rejection, method allowlist [S1] |
| Facts wait | `X-Permit-Update-Id` (`facts/opal_forwarder.py:49`), store patch | Nexus never applies writes; waits for the control-plane change, ~600 s ceiling, 1024-wait cap [S1] |
| ABAC | evaluated (OPA with condition sets) [S3] | deny, never an error [S3] |
| OPA exposure | 8181 exposed; direct SDK access works [S3] | loopback only; direct access impossible [S3] |

### Drop (no Nexus counterpart)

| Old | Evidence | CONTRACT.md position |
|---|---|---|
| `POST /allowed/all-tenants` | `enforcer/api.py:491` | not implemented [S3] |
| `POST /allowed_url` | `enforcer/api.py:367` | not implemented [S3] |
| `POST /nginx_allowed`, `/kong` | `enforcer/api.py:581`, `:336` | not implemented (integrations row) [S3] |
| `/local/role_assignments` | `local/api.py:29` | `/local/*` not implemented [S3] |
| `/sdk/{path}` legacy proxy | `proxy/api.py:131` | not forwarded [S1] |
| `/metrics` | `horizon/config.py:360` | no metrics [S3] |
| CORS | [S3] (OPAL layer) | no CORS headers of Nexus's own [S3] |
| `/healthchecks/opa/*` | `proxy/api.py:117` | OPA is loopback-only; no counterpart |
| `/version`, `/_exit`, `/scalar`, `/openapi.json` | `system/api.py:15-35`, `pdp.py:726` | no counterpart documented; `VERIFY` against the real image |
| `/policy-updater/trigger`, `/data-updater/trigger`, `/update_policy*` | `pdp.py:737` | no counterpart (sync is NATS-driven); `VERIFY` |
| Trino routes | `pdp-server/src/api/mod.rs:18` | no counterpart documented; `VERIFY` |
| OPAL client, Python runtime | `pyproject.toml:13`, `Dockerfile:311,429-437` | Nexus has no Python runtime [S2] |
| `Cache-Control` handling on decision endpoints | `headers.rs:196-215` | accept and ignore (CONTRACT.md 3.7) |

### Process-model mapping for the rebuild

| Old process | Nexus replacement |
|---|---|
| Rust `pdp-server` (Axum) | one Rust supervisor process: authorization API on 7000, health on 7001, query loopback 7002, bundle loopback 7003 [S2] |
| Python horizon (OPAL client) | NATS leaf node child process [S2] |
| horizon change-sync duties | in-process tasks: change ingest, gap detector, rebuild orchestrator [S2] |
| OPA (inline, exposed 8181) | OPA child process, loopback 8181 only [S2] |
| OPA in-memory JSON data | SurrealDB on RocksDB at `EDGE_DB_PATH`, cache sized from the memory limit [S1], [S2] |

## Sources

- [S1] https://docs.permit.io/concepts/pdp/nexus-pdp-configuration/ and https://docs.permit.io/concepts/pdp/nexus-pdp-deployment/
- [S2] https://docs.permit.io/concepts/pdp/nexus-pdp-architecture/
- [S3] https://docs.permit.io/concepts/pdp/nexus-pdp-feature-parity/
- [S4] https://docs.permit.io/concepts/pdp/overview/
