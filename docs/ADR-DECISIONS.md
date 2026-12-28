---
id: adr-decisions
schema: document
watches:
  paths:
    - "crates/**"
    - "tests/**"
  review_after: 30d
---

# Architecture decision records

Invariant decisions for the rebuild; the crate layout that implements them is [ARCH-BLUEPRINT.md](ARCH-BLUEPRINT.md). Every record is accepted. Rule numbers R1-R15 refer to CONTRACT.md "Normative rules for the rebuild".

## ADR-001 One cargo workspace, one product binary

- Context: the product is one supervising process with cooperating modules (CONTRACT §1; ARCH-BLUEPRINT §2), and the reference image ships exactly one product binary next to the OPA and NATS executables (IMAGE-FOOTPRINT §1, §2).
- Decision: the repository is one cargo workspace. Members are the `crates/edge-*` libraries, the `crates/edge-pdp` binary, and the `tests/` conformance member. The workspace builds exactly one product binary, `edge-pdp`.
- Consequences: build, tests, and the repository gates run once over the tree; internal crates carry no API promise beyond the workspace and are not published; a new member requires a change to this blueprint in the same commit.
- Anchors: CONTRACT §1; IMAGE-FOOTPRINT §1; OLD-PDP-MAP "Process-model mapping for the rebuild".

## ADR-002 axum 0.8 for every HTTP surface

- Context: four HTTP listeners serve the product (7000, 7001, 7002, 7003), including the forwarding routes of CONTRACT §4 on port 7000, with exact per-route status codes and body shapes (CONTRACT §2, §3, §4).
- Decision: every server is written in axum 0.8 on hyper 1 and tokio. No server is written against raw hyper.
- Consequences: one framework cadence constrains upgrades workspace-wide; streaming proxy needs are met through axum's service stack rather than a second framework; the pinned ordering of CONTRACT §2 lives in the router: on `POST /allowed` a bearer-presence gate runs ahead of the body extractor so a request with no token answers 401 before the body is read, and a presented token keeps body-before-token ordering.
- Anchors: the reference build embeds axum 0.8.8 and hyper 1.8.1 (IMAGE-FOOTPRINT §3, verified by `strings` on the extracted binary); the replaced Rust server already used axum (`axum = "0.8.3"` at `pdp-server/Cargo.toml:15` in the old clone, mapped in OLD-PDP-MAP); error semantics in CONTRACT §2.

## ADR-003 One error model, handlers never format error bodies

- Context: CONTRACT fixes the failure bodies: plain-text 400, 413, 415, and 422 on malformed requests when a token is presented — a request with no token on `POST /allowed` answers the 401 JSON body before the body is read (CONTRACT §2) — plus JSON `{"message": "Unauthorized"}` on 401, `{"detail": "<message>"}` on internal errors of locally served routes, and `error_code` with `message` on forwarded routes (CONTRACT §2, §4; old-code baseline `pdp-server/src/errors.rs:33-41` and `pdp-server/src/api/authn_middleware.rs:12-73` in OLD-PDP-MAP).
- Decision: each crate exposes one error enum; the workspace has one conversion from those enums to the wire shapes. Handlers return typed results and no handler writes an error body itself.
- Consequences: a status or body change is a one-module change; the enumerated error codes of the forwarding contract (`API_URL_UNKNOWN`, `API_TIMEOUT`, `BODY_TOO_LARGE`, `PROXY_BUSY`, `API_UNREACHABLE`, `PROJECT_UNAVAILABLE`, `PATH_OUTSIDE_ROUTE`, CONTRACT §4) are values of the `edge-forward` enum, so a missing code is a compile error, not a review finding.
- Anchors: CONTRACT §2, §3 (5xx body docs-silent), §4.

## ADR-004 Environment-only configuration, fail-closed at startup

- Context: the documented configuration surface is environment variables (CONTRACT §5) with image-baked defaults (CONTRACT §5.6, IMAGE-FOOTPRINT §1); several variables have startup-fatal validation (CONTRACT §5.1, §5.3, §5.5, §5.7); the docs describe no configuration file.
- Decision: `edge-config` reads the process environment over the image-baked defaults into one typed configuration, and the documented fatal validations stop the start:
  1. `PDP_BACKEND_URL` must be https, except localhost and loopback (CONTRACT §5.1).
  2. `0` for `PDP_MAX_STALE_SECS` or `PDP_SIGNUP_RECORD_MAX_AGE_SECS` fails startup; each must be at least 1 when set (CONTRACT §5.5).
  3. A non-numeric `PDP_LOCAL_FACTS_WAIT_TIMEOUT` or any value other than `ignore` for `PDP_LOCAL_FACTS_TIMEOUT_POLICY` stops startup (CONTRACT §5.3).
  4. An embedded database memory floor below 2304 MiB exits with code 78 (CONTRACT §5.7).
- Consequences: no configuration file reader exists to drift from the contract; an undocumented fallback default can never mask a misconfiguration; adding a variable means a change to `edge-config` and CONTRACT §5 together.
- Anchors: CONTRACT §5; IMAGE-FOOTPRINT §1, §4.

## ADR-005 No feature gates on the parity surface

- Context: the parity surface of CONTRACT §3 must be identical in every build, or a differential run could pass a build a deployment cannot reproduce; the only documented runtime mode switches are the offline-start variables (CONTRACT §7.3) and the argv-only development flag (IMAGE-FOOTPRINT §6.7).
- Decision: no cargo feature gates any parity endpoint; the workspace ships its default feature set only. Development-only behavior is reachable solely through the argv flag `--dev-fake-data-plane`, never through an environment variable, and it never combines with offline boot (IMAGE-FOOTPRINT §6.7). Runtime behavior switches come only from the variables of CONTRACT §5.
- Consequences: one build artifact serves all deployments; the test matrix has no feature dimension, so a differential run tests the same surface a deployment ships.
- Anchors: CONTRACT §3, §5, §7.3; IMAGE-FOOTPRINT §6.7.

## ADR-006 One writer to the embedded database

- Context: the embedded database is SurrealDB on RocksDB at `EDGE_DB_PATH` (CONTRACT §1, §5.2); the PDP never applies a write itself, and writes become visible only when the change arrives through the control plane (CONTRACT §8); offline boot reads the `ACTIVE` and `FRESH` markers from the database (CONTRACT §7.3); memory sizing rules bind the serving database (CONTRACT §5.7).
- Decision: `edge-store` is the only crate that opens the database, and the change-ingest path is the only writer; it writes through `edge-store`. The workspace pins the storage stack to the hub writer: `surrealdb =4.0.1` with the full internal `surrealdb-*` chain locked to exactly 4.0.1 and `surrealkv 1.2.0` in `Cargo.lock`, because the hub exports cold-start snapshots written by SurrealDB 4.0.1 on `surrealkv 1.2.0` and a 3.x stack reads only manifest V1 files; the facade's caret requirements are held at the locked versions by lockfile pinning, so an internal minor bump cannot silently drift the on-disk format away from the hub's. The crate opens the embedded database; no other crate touches it. The request path and the health probes are readers. `edge-store` maintains the `ACTIVE` and `FRESH` markers on behalf of `edge-sync` and runs the write-stall heartbeat of CONTRACT §6. On every open, `edge-store` defines the SCHEMAFULL `actor` and `instance` facts tables and the `assigned` and `related` SCHEMAFULL relation tables (`TYPE RELATION FROM actor TO instance`, `TYPE RELATION FROM instance TO instance`) additively beside the sync tables — every statement `IF NOT EXISTS`, new tables only — and resolves every record key through the composite record identity: the scalar numeric actor form (`actor:42`) and the composite instance form (`instance:[document,123]`) normalize to one canonical key per identity, and keys outside the two observed forms pass through verbatim.
- Consequences: the convergent-merge rules of CONTRACT §8 (version-then-transaction-ULID writes, atomic transactions, idempotent replay) are enforced in one place; the same place resolves record keys, so one identity lands on one row whatever spelling carried it; the relation edges carry the same discipline at the composite edge id with no unique index — a strictly newer (`last_changed_ns`, transaction ULID) settlement moves the row, the endpoints never move, and the deletion flag marks the tombstone in place, so replay stays idempotent; an existing database keeps its tables, its fields and its rows across the additive boot; sizing lives in `edge-store` startup and nowhere else; replacing the storage engine is bounded to one crate; moving the engine pin — either side of the hub-writer pair — is a compat-matrix change riding the same commit.
- Anchors: CONTRACT §1, §5.7, §6, §7.3, §8; engine versions in IMAGE-FOOTPRINT §5.

## ADR-007 One owner for readiness and staleness state

- Context: both ports expose health, port 7000 opens only after the first ready report, and `/ready` mirrors `:7001 /health/ready` (CONTRACT §6, R2, R4); the stale header binds every 2xx answer of an authenticated request (CONTRACT §7.1, R11); ten gating components feed readiness (CONTRACT §6).
- Decision: readiness and staleness have exactly one state owner inside `edge-health`, holding the component table and the stale-episode clock. `edge-supervisor`, `edge-sync`, and `edge-store` report component and currency changes into it through one interface; every server only reads. The state values are exactly the six of CONTRACT §6.
- Consequences: R1, R3, R4, R11, and R13 read one clock and cannot disagree between ports; a component flapping cannot produce different answers on 7000 and 7001; adding a gating component is a change to `edge-health` and CONTRACT §6 together.
- Anchors: CONTRACT §6, §7.1, §7.2.

## ADR-008 Fixed shutdown order on every exit path

- Context: the drain and child-termination budgets are documented (CONTRACT §5.3), the serve-cap shutdown fixes the port order (CONTRACT §7.4: port 7000 closes first, 7001 last), and the Kubernetes sizing advice depends on the sum of both budgets (CONTRACT §5.3).
- Decision: on SIGTERM, and on every shutdown path including the serve-cap and heal-ceiling exits of CONTRACT §7.4, `edge-pdp` stops accepting on port 7000, drains in-flight requests for `EDGE_DRAIN_TIMEOUT_SECS`, closes port 7000, terminates OPA and the NATS leaf with the `EDGE_CHILD_TERMINATION_TIMEOUT_SECS` SIGTERM-to-SIGKILL budget, and closes port 7001 last.
- Consequences: in-flight decisions drain before the public port closes; the health port outlives the public port, so an orchestrator sees the transition; a shutdown exceeding the budgets is a defect in `edge-supervisor`, not a configuration matter.
- Anchors: CONTRACT §5.3, §6, §7.4.

## ADR-009 Bundle the close-path handles into one struct

- Context: the serve-cap exit path passes store, heartbeat, supervisor, health-close and health-task handles as seven function parameters, which required an `allow(clippy::too_many_arguments)` (CONTRACT §7.4, ADR-008).
- Decision: `edge-pdp` bundles all teardown-path handles into a single `ClosePathHandles` struct and threads it through the teardown path; the allow attribute is removed (ADR-008 order unchanged).
- Consequences: the teardown path has one owner per handle; adding a teardown-path resource touches the struct, not a parameter list; lint gates stay at `-D warnings` without exceptions.
- Anchors: CONTRACT §7.4; ADR-008.

## ADR-010 Wire GapDetector, RebuildOrchestrator, SnapshotImporter, and Retention in `edge-pdp`

- **Decision:** Wire `edge_sync::GapDetector`, `edge_sync::RebuildOrchestrator`, `edge_sync::SnapshotImporter`, and `edge_sync::Retention` directly into `edge-pdp` (`crates/edge-pdp/src/rebuild.rs` and `crates/edge-pdp/src/main.rs`) rather than leaving unwired cold-start modules in `edge-sync`. `HubChangeSource` implements `WalPurge` for settled local buffered WAL entries (never removing unacknowledged or failing entries), and `RebuildCoordinator` consumes both `GapDetector` verdicts and `HubChangeSource::unapplicable()` signals to surface `cold_rebuild.rebuild_blocked` and keep serving stale until a verified snapshot archive heals the generation. Test-only helpers (`MemoryGenerations`, `RecordingReporter`, `NoopReporter`) are gated behind `#[cfg(test)]`.
- **Why:** `CONTRACT §8` requires gap detection, rebuild headroom/swap reporting, snapshot integrity gates, and WAL retention, and an unapplicable WAL entry can only be cured by a snapshot rebuild. Wiring all three into `edge-pdp` ensures every public sync subsystem has a live production caller and reports truthfully into `/health/detail`.
- **Trade-off:** Live hub snapshot-stream fetching over `EDGE_COLDSTART_SUBJECT_BASE` still depends on a hub responder exporting compatible snapshot chunks; until one delivers an archive, a triggered rebuild surfaces `rebuild_blocked: true` and keeps serving stale rather than silently skipping or advancing past unapplicable entries.

## ADR-011 Isolate `permit/user_permissions` in a dedicated second OPA child

- **Decision:** Route all `permit/user_permissions` queries (`POST /user-permissions`, `POST /user-tenants`, `POST /allowed/all-tenants`, `POST /access/v1/search/resource`, and `POST /access/v1/search/action` — all flowing through `edge_authz::evaluate::run_user_permissions`) to a dedicated, independently supervised second OPA child process on a separate loopback port. Primary OPA (`EDGE_OPA_PORT`) handles `/allowed`, `/allowed/bulk`, `/authorized_users`, `/access/v1/evaluation`, `/access/v1/evaluations`, and `/access/v1/search/subject` exclusively.
- **Why:** The bundled vendor OPA 0.8.12 built-in `permitio.query_engine.all_user_roles` (invoked by `policies/user_permissions/utils.rego`) can hit a nil-pointer dereference (`permit-opa/pkg/graph/walker.go:91`, `GrantingBlock.WithRelationship`) inside a background goroutine on ordinary diamond graphs, terminating the entire Go process with SIGSEGV. `user_roles` (used by `/allowed`) and `linked_users` (used by `/authorized_users`) are unaffected. No newer vendor binary is currently bundled in the lab environment.
- **Trade-off:** Running a second OPA process adds one extra OPA child's memory footprint and restarts that child independently on crash (returning 5xx only for the crashing `user_permissions` call while it restarts), in exchange for guaranteeing that no `all_user_roles` crash can ever interrupt primary `/allowed` checks or readiness.
