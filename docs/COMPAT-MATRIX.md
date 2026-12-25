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
| `edge-pdp` | green | 23/23 pass (21 unit + 2 live storage) | health, supervisor, bearer, decision routes, store, sync, query | pending | pending |
| `copybara/` | verifier installed | 3 adapters / 40 corpus | n/a | NOT-RUN | pending |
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
| 8 | v1 body on /allowed -> 421 | yes `enforcer/api.py:542,555` | no live 013 (422 text/plain, not 421; `copybara/reference.json`) | no | NOT-IMPL | reference divergence from the old PDP's 421 measured by observation `013-err-v1-body-allowed` (2 runs) Live real-plane run 2026-12-24 (ITEM-057): v1 flat body answers 200 deny (supersedes row 32).|
| 9 | GET /.well-known/authzen-configuration | yes `authzen/mod.rs:19` | yes fact-pack | yes `crates/edge-authz/src/authzen/metadata.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 10 | POST /access/v1/evaluation | yes `authzen/mod.rs:23` | yes fact-pack | yes `crates/edge-authz/src/authzen/evaluation.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 11 | POST /access/v1/evaluations | yes `authzen/mod.rs:27` | yes fact-pack | yes `crates/edge-authz/src/authzen/evaluations.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 12 | POST /access/v1/search/subject | yes `authzen/mod.rs:31` | yes fact-pack | yes `crates/edge-authz/src/authzen/search.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 13 | POST /access/v1/search/resource | yes `authzen/mod.rs:35` | yes fact-pack | yes `crates/edge-authz/src/authzen/search.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 14 | POST /access/v1/search/action | yes `authzen/mod.rs:39` | yes fact-pack | yes `crates/edge-authz/src/authzen/search.rs` | WIRED | `edge-pdp/src/wiring.rs` mounts the public router, [workspace run](https://github.com/Stellarhold170NT/nexus-pdp/actions/runs/50698909924) |
| 15 | GET /health, /healthy (:7000 always 200) | yes `health/handlers.rs:134,174` (503 when unhealthy) | yes fact-pack (always 200) | yes `crates/edge-health`, `crates/edge-pdp` | WIRED | `edge-health` 15/15 pass; mounted in `edge-pdp` |
| 16 | GET /ready semantics | yes `health/handlers.rs:154` (alias of full health check) | yes fact-pack (mirrors :7001 /health/ready) | yes `crates/edge-health`, `crates/edge-pdp` | WIRED | `edge-health` 15/15 pass; mounted in `edge-pdp` |
| 17 | ABAC request -> DENY, no error | pending | yes fact-pack | pending | NOT-IMPL | - |
| 18 | Stale serving: X-Permit-Stale-Seconds + PDP_MAX_STALE_SECS | no (grep: 0 matches) | yes fact-pack | yes `crates/edge-health`, `crates/edge-authz` | DIFF | Live real-plane run 2026-12-24 (ITEM-057): `edge-pdp run` without `--dev-fake-data-plane` against real Permit.io, `PDP_MAX_STALE_SECS=180`; three controlled nats-server child kills — `/allowed` keeps answering 200 through every window, `hub_link` flips down at the next poll tick and back up after the supervisor restart, but `X-Permit-Stale-Seconds` never appears and `/health` never reports `serving_stale`: `mark_served` has no production call site, so `served_once` stays false and the stale episode never begins (`edge-health/src/state.rs` `set_component` gates on `inner.served_once`) |
| 19 | Offline boot (PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME, PDP_SIGNUP_RECORD_MAX_AGE_SECS) | yes `test_offline_mode/` | yes fact-pack | yes `crates/edge-sync`, `crates/edge-store` | IMPL-UNWIRED | `edge-sync` 38/38 + `edge-store` 31/31 pass; not wired in `edge-pdp` |
| 20 | POST /trino/allowed | yes `trino/mod.rs:14` | no live 020-route (404; `copybara/reference.json`) | no | NOT-IMPL (expected divergence) | - |
| 21 | POST /trino/row-filter | yes `trino/mod.rs:15` | no live 021-route (404; `copybara/reference.json`) | no | NOT-IMPL (expected divergence) | - |
| 22 | POST /trino/batch-column-masking | yes `trino/mod.rs:17` | no live 022-route (404; `copybara/reference.json`) | no | NOT-IMPL (expected divergence) | - |
| 23 | /local/* cache API | yes `pdp.py:679` | no fact-pack | no | NOT-IMPL (divergence) | - |
| 24 | /facts, /v2/facts/{proj}/{env} | yes `pdp.py:694,700` | pending | yes `crates/edge-forward` + read-your-own-writes wait | WIRED | Live real-plane run 2026-12-24 (ITEM-057): `GET /facts/users` 200 through the PDP with the served identity substituted; `POST /facts/users/{id}/roles` 201 in ~0.5 s under `X-Wait-timeout: 5` with both `ignore` and `fail` timeout policies — the Permit API answer states no change count, so the wait ends at once (CONTRACT §4.1) |
| 25 | /cloud/{path} proxy | yes `proxy/api.py:85` | pending | route resolver only | IMPL-UNWIRED | `edge-forward/src/routes.rs`, workspace CI 8406a01 |
| 26 | POST /policy-updater/trigger, /data-updater/trigger | yes `pdp.py:834,866` | pending | no | NOT-IMPL | - |
| 27 | Sync transport | no NATS (OPAL websocket; grep: 0 matches) | yes fact-pack (NATS leaf 4222/8222) | yes `crates/edge-pdp/src/main.rs` (`boot_hub_side`), `crates/edge-supervisor`, `crates/edge-sync` | WIRED | Real mode wires the five hub-dependent components (`hub_link`, `wal_mirror`, `kv_source`, `policy_files_source`, `policy_data_source` — `edge-sync/src/hub.rs` `HUB_COMPONENTS`) through the signup/hub pipeline: `crates/edge-pdp/src/main.rs` `boot_hub_side` decodes the `PDP_API_KEY` bundle, writes the leaf credentials and leafnodes config (`edge-sync/src/leaf.rs`), arms the nats child `--config`, and spawns the `edge-supervisor` children plus `edge_sync::run_pipeline` (signup in `edge-sync/src/signup.rs`). The cold-start gate (c9d40b7) opens only when every gate-set component is up and `SignupPhase::Unsupported` holds the five hub components down — fail-closed. Three `edge-pdp` wiring tests drive `boot_hub_side` in real mode against a live stub signup hub and `/leafz` monitor: the five components come up off the live hub link and the gate opens only with the whole gate set up; a boot without a decodable bundle is refused with every hub component held down; an unreachable hub keeps the gate closed and the components down. `edge-pdp` 54 pass (43 bin incl. the three wiring tests + 1 doc + 10), `edge-sync` 92 pass + 1 ignored live probe. Live real-plane run 2026-12-24 (ITEM-057) still holds: the leaf links to `wss://control-plane.permit.io:443` (JetStream domains local `""` remote `cloud`) but a live pull of hub streams into the store is not yet evidenced — `ACTIVE` stays `position: 0, generation: gen-boot` and the OPA bundle loopback answers 404 "no bundle assembled"; the live wss signup stays dependency-gated per row 30 |
| 28 | Metrics endpoint | no (`grep -rin metrics pdp-server/src`: test fixture only) | no fact-pack | no | NOT-IMPL (divergence) | - |
| 29 | CORS | no (`grep -rin cors pdp-server/src`: 0 matches) | no fact-pack | no | NOT-IMPL (divergence) | - |
| 30 | Hub signup against the current Permit hub (NATS request/reply on `opal.signup.<user_pub>`) | yes (key exchange at boot) | yes fact-pack | yes `crates/edge-sync/src/signup.rs` | WIRED | The pinned 0.8.4 image's HTTP `GET /v2/pdps/edge-key` no longer exists on the current hub — the live real-plane run 2026-12-24 (ITEM-057) answered 404 for it and the boot sat in `SignupPhase::Refused` — so the signup follows the reference images' wire instead (0.8.12 official trial, `docs/evidence/nexus-pdp-0.8.12-0fce3c1b-20261224.json`: booted with only `PDP_API_KEY`, the signup provisioned the NATS user and the source consumers): `CONNECT` carrying the bundle's bootstrap user JWT as the auth token, a `_INBOX` reply subscription, the JWT published on `opal.signup.<the JWT's sub claim>`, and the hub's status document as the reply. Unit-tested with `cargo test -p edge-sync --locked` (91 pass, 1 ignored live probe): the wire request shape, the 404/400/401 status documents, the `Nats-Status` 503 no-responders refusal, the `-ERR` credential refusal, the 5-second silence, and the NKEY nonce greeting; mounted in `edge-pdp` through the signup phase. The live real-hub signup is pending two dependencies the frozen workspace lock does not carry — the `wss://` TLS transport (the live hub serves WebSocket NATS on 443) and the ed25519 NKEY nonce proof — so a real boot lands in the deterministic `SignupPhase::Unsupported` naming the missing dependency instead of a wrong signup; no live 200 evidence yet |
| 31 | Decision parity with real environment data (RBAC/ReBAC/ABAC) | yes | yes fact-pack | yes `crates/edge-authz` | WIRED | The ingestion leg (ITEM-063) closes the empty-store gap the 2026-12-24 live run exposed: `EdgeStore::apply` (`edge-store/src/ingest_map.rs`) settles every cloud change operation onto the facts-graph rows the decision path reads — actor/instance facts with their attribute bags, the `assigned` edges (key = role) and the `related` edges — beside the verbatim record rows, under the same convergent-merge guards and the one store lock; the hub data feed (`edge-sync/src/hub_source.rs`, plain-NATS wire on `opal.data.<sub>`) buffers what the hub publishes as change transactions, and `boot_hub` spawns the ingest leg (`edge-pdp/src/main.rs` `spawn_ingest_leg`) that holds until the online cold-start gate opens (no ingestion before the gate; the fail-closed semantics of c9d40b7 preserved) and stops with the boot's stop signal (ADR-008). The parity integration test (`the_real_pipeline_ingests_the_cloud_data_and_the_decision_path_reads_it`) drives the real pipeline path end to end against a live dual-exchange TCP stub hub (the signup exchange plus the data feed replaying the seeded cloud change set): every stream position settles, the granted principal reads its assignment, relation and attribute bag off the exact decision-path reads the query loopback serves OPA, and a revoked and a never-granted principal read no grant (deny posture). The live-Permit `POST /allowed` roundtrip stays unverified from this box — the live hub serves WebSocket NATS on 443 and the frozen workspace lock carries no TLS transport (row 30); the OPA evaluation itself is unchanged `crates/edge-authz` over the loopback that serves exactly these reads |
| 32 | v1 flat body on POST /allowed -> 421 | yes `enforcer/api.py:542,555` | no live 013 (422 text/plain; `copybara/reference.json`) | no 421 mapping | NOT-IMPL | Live real-plane run 2026-12-24 (ITEM-057): a v1 flat body (`"user": "..."`) on `/allowed` deserializes and answers 200 `{"allow":false,"result":false}` — neither the old PDP's 421 nor the reference's 422 Superseded by row 8 (live evidence merged there, 2026-12-24).|

## 3. Known runtime limitations

### 3.1 Real data plane, cold start (reference image 0.8.4 vs the current Permit hub): BROKEN — hub-side snapshot format drift

The hub exports `schema_version: 2` cold-start snapshots: a single zstd-compressed tar chunk plus a manifest declaring `storage: surrealkv/SurrealDB 4.0.1`, `migration_version: 6`, `unpacked_bytes`, and `entry_count`. The pinned 0.8.4 image has no snapshot-layer zstd support (its only zstd strings are RocksDB compression settings), its snapshot manifest schema knows only `snapshot_id/wal_seq/chunk_count/total_bytes/sha256/status/error`, and it embeds SurrealDB 3.2.4, predating that snapshot schema entirely. The image feeds the chunk payload straight into the tar iterator, the tar header check rejects the zstd frame magic, and the boot fails with `cold-start snapshot rebuild failed: failed to iterate over archive`, exits 1, and never opens the public port — fail-closed by design.

Measured on five fresh-volume boots of the real data plane (three harness runs 07:38–07:45 and two diagnostic reruns from 08:51 onward, 2026-12-21; the diagnostic rerun exits 1):

- Every boot clears config validation, key exchange, `opal.signup` (NATS user plus wal/kv/data/snap source consumers), NATS leaf spawn, and the leaf link, then fails at the identical cold-start stage quoted above.
- The transport is intact: the sha256 of the received chunk payload equals the hub manifest's `sha256` in both captured boots, ruling out truncation, chunk loss, timeouts, and corruption.
- No environment knob selects the snapshot archive format or schema version — the `EDGE_SNAP_*` and `EDGE_COLDSTART_*` variables name streams, subjects, and timeouts only — so no boot recipe reaches real-plane serving; warm or offline restarts cannot bypass the cold start because every fresh volume dies before the embedded database is populated, and an offline boot additionally refuses a never-signed-up volume.
- Affected corpus rows: `010-allow`, `010-deny`, `011-mixed`. Real-plane decision observations are not producible until a reference image matching the hub's `schema_version: 2` protocol is pinned; these rows stay on `--dev-fake-data-plane`, which skips spawning the supervised children entirely and answers 500/502 on the decision endpoints.
- Evidence retained with the diagnostics: the five boot logs, the captured LOCAL_SNAP chunk and manifest from two boots, the decoded tar listing, and the raw zstd frame.

The rebuild's own cold-start path closes this gap for the rebuild: `edge-sync` ingests the hub's `schema_version: 2` snapshots — zstd frame decompression ahead of tar iteration, and the manifest's `unpacked_bytes`, `entry_count`, and `migration_version: 6` fields parsed with the digest verified over the compressed payload — and the workspace pins the exact hub-writer storage stack: `surrealdb =4.0.1` with the full internal `surrealdb-*` chain locked to exactly 4.0.1 and `surrealkv 1.2.0` in `Cargo.lock`, the engine pair the hub snapshots are written with. A stack pinned at SurrealDB 3.3.5 (`surrealkv 0.21.4`) reads manifest V1 files only and cannot open the hub's files, so the pin follows the hub writer rather than the 3.2.4 embedding of the reference image. Real-plane serving on a fresh volume additionally requires the rebuilt hub-dependent wiring to pass the live smoke against the current hub. Docker Hub publishes `permitio/nexus-pdp` tags beyond the pinned 0.8.4 (`0.8.12-beta` exists, updated 2026-12-22); a reference-image refresh is the natural follow-up for the reference rows above, which stay on `--dev-fake-data-plane` until one is pinned.
