---
id: compat-matrix
schema: document
watches:
  paths:
    - "copybara/**"
    - "docs/CONTRACT.md"
  review_after: 30d
---

# Compat Matrix

Template owned by the migration tooling; rows are filled in subsequent phases.

## Rules

- One row per endpoint or feature. Never merge rows.
- Cell values: `yes <ref>` (presence verified against the cited source), `no <ref>` (absence verified by grep or cited doc), `pending` (not yet measured against a live service).
- Status is the rebuild-vs-reference verdict: `PASS` (differential run matched), `DIFF` (measured difference; put the fingerprint id in evidence), `NOT-IMPL` (not built or intentionally absent).
- Every status change must carry run evidence in the evidence cell. A fact-pack citation alone never lifts a row to `PASS`.
- All rows are `NOT-IMPL` at template time because `crates/` is empty (verified `ls crates`, 2026-12-19); evidence cells read `-` until a row leaves `NOT-IMPL`.
- `fact-pack` marks a pre-provisioned input; replace it with a live command before the row can reach `PASS`.

## Matrix

| # | Endpoint / feature | old PDP | reference 0.8.4 | rebuild | status | evidence |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | POST /allowed | yes `authz/mod.rs:13` | yes fact-pack | no | NOT-IMPL | - |
| 2 | POST /allowed/bulk | yes `authz/mod.rs:14` | yes fact-pack | no | NOT-IMPL | - |
| 3 | POST /user-permissions | yes `authz/mod.rs:20` | yes fact-pack | no | NOT-IMPL | - |
| 4 | POST /authorized_users | yes `authz/mod.rs:16` | yes fact-pack | no | NOT-IMPL | - |
| 5 | POST /user-tenants | yes `enforcer/api.py:460` | yes fact-pack | no | NOT-IMPL | - |
| 6 | POST /allowed/all-tenants | yes `enforcer/api.py:492` | no fact-pack | no | NOT-IMPL (divergence) | - |
| 7 | POST /allowed_url | yes `enforcer/api.py:368` | no fact-pack | no | NOT-IMPL (divergence) | - |
| 8 | v1 body on /allowed -> 421 | yes `enforcer/api.py:542,555` | pending | no | NOT-IMPL | - |
| 9 | GET /.well-known/authzen-configuration | yes `authzen/mod.rs:19` | yes fact-pack | no | NOT-IMPL | - |
| 10 | POST /access/v1/evaluation | yes `authzen/mod.rs:23` | yes fact-pack | no | NOT-IMPL | - |
| 11 | POST /access/v1/evaluations | yes `authzen/mod.rs:27` | yes fact-pack | no | NOT-IMPL | - |
| 12 | POST /access/v1/search/subject | yes `authzen/mod.rs:31` | yes fact-pack | no | NOT-IMPL | - |
| 13 | POST /access/v1/search/resource | yes `authzen/mod.rs:35` | yes fact-pack | no | NOT-IMPL | - |
| 14 | POST /access/v1/search/action | yes `authzen/mod.rs:39` | yes fact-pack | no | NOT-IMPL | - |
| 15 | GET /health, /healthy (:7000 always 200) | yes `health/handlers.rs:134,174` (503 when unhealthy) | yes fact-pack (always 200) | no | NOT-IMPL | - |
| 16 | GET /ready semantics | yes `health/handlers.rs:154` (alias of full health check) | yes fact-pack (mirrors :7001 /health/ready) | no | NOT-IMPL | - |
| 17 | ABAC request -> DENY, no error | pending | yes fact-pack | no | NOT-IMPL | - |
| 18 | Stale serving: X-Permit-Stale-Seconds + PDP_MAX_STALE_SECS | no (grep: 0 matches) | yes fact-pack | no | NOT-IMPL | - |
| 19 | Offline boot (PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME, PDP_SIGNUP_RECORD_MAX_AGE_SECS) | yes `test_offline_mode/` | yes fact-pack | no | NOT-IMPL | - |
| 20 | POST /trino/allowed | yes `trino/mod.rs:14` | pending | no | NOT-IMPL (expected divergence) | - |
| 21 | POST /trino/row-filter | yes `trino/mod.rs:15` | pending | no | NOT-IMPL (expected divergence) | - |
| 22 | POST /trino/batch-column-masking | yes `trino/mod.rs:17` | pending | no | NOT-IMPL (expected divergence) | - |
| 23 | /local/* cache API | yes `pdp.py:679` | no fact-pack | no | NOT-IMPL (divergence) | - |
| 24 | /facts, /v2/facts/{proj}/{env} | yes `pdp.py:694,700` | pending | no | NOT-IMPL | - |
| 25 | /cloud/{path} proxy | yes `proxy/api.py:85` | pending | no | NOT-IMPL | - |
| 26 | POST /policy-updater/trigger, /data-updater/trigger | yes `pdp.py:834,866` | pending | no | NOT-IMPL | - |
| 27 | Sync transport | no NATS (OPAL websocket; grep: 0 matches) | yes fact-pack (NATS leaf 4222/8222) | no | NOT-IMPL | - |
| 28 | Metrics endpoint | no (`grep -rin metrics pdp-server/src`: test fixture only) | no fact-pack | no | NOT-IMPL (divergence) | - |
| 29 | CORS | no (`grep -rin cors pdp-server/src`: 0 matches) | no fact-pack | no | NOT-IMPL (divergence) | - |
