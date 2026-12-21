---
id: compat-matrix
schema: document
watches:
  paths:
    - "crates/**"
    - "copybara/**"
    - "tests/**"
  review_after: 30d
---

# Compat & Quality Matrix

Live feature-parity and quality status for the Nexus PDP rebuild, watched by `vanguard` against `crates/**`, `copybara/**`, and `tests/**`. Whenever implementation or test code merges to `main`, this matrix goes stale and must be updated with real command evidence before attestation.

## Rules

- One row per crate/area (Section 1) and one row per endpoint or behavior (Section 2). Never merge rows.
- Cell values: `yes <ref>` (presence verified against the cited source), `no <ref>` (absence verified by grep or cited doc), `pending` (not yet measured against a live service).
- Status is the rebuild-vs-reference verdict:
  - `PASS` — live differential (`copybara compare`) or conformance run matched reference.
  - `WIRED` — implemented, unit-tested, and mounted in `edge-pdp` (awaiting live `copybara compare`).
  - `IMPL-UNWIRED` — library crate implemented and unit-tested, not yet wired into `edge-pdp`.
  - `DIFF` — measured difference against reference (cite fingerprint id in evidence).
  - `NOT-IMPL` — not built or intentionally absent.
- Every status change must carry real run evidence in the evidence cell. A fact-pack citation or claim alone never lifts a row to `PASS`.

The S3 storage gate verifies ordering and requires live integration tests.
The unit counts below do not establish schema or storage equivalence. Keep storage
parity pending until the reviewer records the observations in COPYBARA-PLAN.md.

## 1. Workspace Crates & Quality Gates

| Crate / Area | Build (`--locked`) | Unit Tests | Wired in `edge-pdp` | Copybara Parity | QA / Pentest (`S6`) |
| --- | --- | --- | --- | --- | --- |
| `edge-config` | green | pass | yes | pending | pending |
| `edge-supervisor` | green | pass | yes | pending | pending |
| `edge-health` | green | 15/15 pass | yes | pending | pending |
| `edge-query` | green | pass | no | pending | pending |
| `edge-sync` | green | 38/38 pass | no | pending | pending |
| `edge-store` | green | 36/36 pass | no | pending | pending |
| `edge-authz` | green | 54/54 pass | yes | pending | pending |
| `edge-auth` | green | workspace CI 8406a01 | yes | pending | pending |
| `edge-forward` | green | workspace CI 8406a01 | no | pending | pending |
| `edge-pdp` | green | 18/18 pass | health, supervisor, bearer, decision routes | pending | pending |
| `copybara/` | verifier installed | 3 adapters / 35 corpus | n/a | NOT-RUN | pending |
| `tests/` | `.gitkeep` only | 0 conformance tests | n/a | NOT-RUN | pending |

## 2. Endpoint & Behavior Parity Matrix

| # | Endpoint / feature | old PDP | reference 0.8.4 | rebuild | status | evidence |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | POST /allowed | yes `authz/mod.rs:13` | yes fact-pack | yes `crates/edge-authz/src/allowed.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 2 | POST /allowed/bulk | yes `authz/mod.rs:14` | yes fact-pack | yes `crates/edge-authz/src/allowed.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 3 | POST /user-permissions | yes `authz/mod.rs:20` | yes fact-pack | yes `crates/edge-authz/src/lists.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 4 | POST /authorized_users | yes `authz/mod.rs:16` | yes fact-pack | yes `crates/edge-authz/src/lists.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 5 | POST /user-tenants | yes `enforcer/api.py:460` | yes fact-pack | yes `crates/edge-authz/src/lists.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 6 | POST /allowed/all-tenants | yes `enforcer/api.py:492` | no fact-pack | no | NOT-IMPL (divergence) | - |
| 7 | POST /allowed_url | yes `enforcer/api.py:368` | no fact-pack | no | NOT-IMPL (divergence) | - |
| 8 | v1 body on /allowed -> 421 | yes `enforcer/api.py:542,555` | no live 013 (422 text/plain, not 421; `copybara/reference.json`) | no | NOT-IMPL | reference divergence from the old PDP's 421 measured by observation `013-err-v1-body-allowed` (2 runs) |
| 9 | GET /.well-known/authzen-configuration | yes `authzen/mod.rs:19` | yes fact-pack | yes `crates/edge-authz/src/authzen/metadata.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 10 | POST /access/v1/evaluation | yes `authzen/mod.rs:23` | yes fact-pack | yes `crates/edge-authz/src/authzen/evaluation.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 11 | POST /access/v1/evaluations | yes `authzen/mod.rs:27` | yes fact-pack | yes `crates/edge-authz/src/authzen/evaluations.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 12 | POST /access/v1/search/subject | yes `authzen/mod.rs:31` | yes fact-pack | yes `crates/edge-authz/src/authzen/search.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 13 | POST /access/v1/search/resource | yes `authzen/mod.rs:35` | yes fact-pack | yes `crates/edge-authz/src/authzen/search.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 14 | POST /access/v1/search/action | yes `authzen/mod.rs:39` | yes fact-pack | yes `crates/edge-authz/src/authzen/search.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 15 | GET /health, /healthy (:7000 always 200) | yes `health/handlers.rs:134,174` (503 when unhealthy) | yes fact-pack (always 200) | yes `crates/edge-health`, `crates/edge-pdp` | WIRED | `edge-health` 15/15 pass; mounted in `edge-pdp` |
| 16 | GET /ready semantics | yes `health/handlers.rs:154` (alias of full health check) | yes fact-pack (mirrors :7001 /health/ready) | yes `crates/edge-health`, `crates/edge-pdp` | WIRED | `edge-health` 15/15 pass; mounted in `edge-pdp` |
| 17 | ABAC request -> DENY, no error | pending | yes fact-pack | pending | NOT-IMPL | - |
| 18 | Stale serving: X-Permit-Stale-Seconds + PDP_MAX_STALE_SECS | no (grep: 0 matches) | yes fact-pack | yes `crates/edge-health`, `crates/edge-authz` | IMPL-UNWIRED | `edge-health` 15/15 + `edge-authz` stale header test pass |
| 19 | Offline boot (PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME, PDP_SIGNUP_RECORD_MAX_AGE_SECS) | yes `test_offline_mode/` | yes fact-pack | yes `crates/edge-sync`, `crates/edge-store` | IMPL-UNWIRED | `edge-sync` 38/38 + `edge-store` 31/31 pass; not wired in `edge-pdp` |
| 20 | POST /trino/allowed | yes `trino/mod.rs:14` | no live 026 (404; `copybara/reference.json`) | no | NOT-IMPL (expected divergence) | - |
| 21 | POST /trino/row-filter | yes `trino/mod.rs:15` | no live 027-trino-row-filter (404; `copybara/reference.json`) | no | NOT-IMPL (expected divergence) | - |
| 22 | POST /trino/batch-column-masking | yes `trino/mod.rs:17` | no live 028 (404; `copybara/reference.json`) | no | NOT-IMPL (expected divergence) | - |
| 23 | /local/* cache API | yes `pdp.py:679` | no fact-pack | no | NOT-IMPL (divergence) | - |
| 24 | /facts, /v2/facts/{proj}/{env} | yes `pdp.py:694,700` | pending | route resolver only | IMPL-UNWIRED | `edge-forward/src/routes.rs`, workspace CI 8406a01 |
| 25 | /cloud/{path} proxy | yes `proxy/api.py:85` | pending | route resolver only | IMPL-UNWIRED | `edge-forward/src/routes.rs`, workspace CI 8406a01 |
| 26 | POST /policy-updater/trigger, /data-updater/trigger | yes `pdp.py:834,866` | no live 033/034 (404; `copybara/reference.json`) | no | NOT-IMPL | - |
| 27 | Sync transport | no NATS (OPAL websocket; grep: 0 matches) | yes fact-pack (NATS leaf 4222/8222) | yes `crates/edge-supervisor`, `crates/edge-sync` | IMPL-UNWIRED | `edge-sync` 38/38 pass; `edge-store` 36/36 pass; not wired in `edge-pdp` |
| 28 | Metrics endpoint | no (`grep -rin metrics pdp-server/src`: test fixture only) | no fact-pack | no | NOT-IMPL (divergence) | - |
| 29 | CORS | no (`grep -rin cors pdp-server/src`: 0 matches) | no fact-pack | no | NOT-IMPL (divergence) | - |
