---
id: arch-blueprint
schema: document
watches:
  paths:
    - "crates/**"
    - "tests/**"
  review_after: 30d
---

# Architecture blueprint: Nexus PDP rebuild

The rebuild reproduces `permitio/nexus-pdp:0.8.4` as a Rust workspace in this repository. Behavior is bound by [CONTRACT.md](CONTRACT.md); the reference image is measured in [IMAGE-FOOTPRINT.md](IMAGE-FOOTPRINT.md); the replaced code base is mapped in [OLD-PDP-MAP.md](OLD-PDP-MAP.md).

Terms carry the definitions from CONTRACT.md Terms: **PDP**, **control plane** (the docs also call it the **hub**), **stale episode**, **Nexus PDP API key**, **docs-silent**. Rule numbers R1-R15 refer to CONTRACT.md "Normative rules for the rebuild".

## 1. Workspace layout

One cargo workspace: nine library crates, one binary crate, one conformance member. Crate boundaries follow the module layout observed in the reference binary (IMAGE-FOOTPRINT §5: `supervisor/`, `dataplane/`, `servers/`).

| Crate | Owns | Anchors |
|---|---|---|
| `edge-config` | environment parsing, precedence | CONTRACT §5 |
| `edge-supervisor` | OPA and NATS child processes | CONTRACT §1 |
| `edge-auth` | bearer comparison, API error semantics | CONTRACT §2 |
| `edge-authz` | decision and AuthZen endpoints | CONTRACT §3, §9 |
| `edge-forward` | `/cloud`, `/facts`, `/v2/facts` proxy | CONTRACT §4 |
| `edge-health` | health surface on 7000 and 7001 | CONTRACT §6, §7 |
| `edge-query` | query loopback 7002, bundle loopback 7003 | CONTRACT §1 |
| `edge-store` | embedded SurrealDB on SurrealKv | CONTRACT §5.2, §8 |
| `edge-sync` | change ingest, gap detector, rebuild, offline boot | CONTRACT §7, §8 |
| `edge-pdp` | binary `edge-pdp`; wiring, startup and shutdown order | CONTRACT §6, §7.4 |

`crates/edge-pdp` is the only binary. It depends on every library crate and contains no logic beyond wiring. `tests/` is the conformance member (Section 8).

Status 2026-12-22: the storage path (store, sync, query) is wired into the binary;
close-path handles are bundled in one `ClosePathHandles` struct (`crates/edge-pdp/src/main.rs`,
ADR-009) preserving the ADR-008 order; storage integration lives in `src/storage.rs` +
`src/wiring.rs` with live tests `tests/boot_persistence.rs` and `tests/storage_live.rs`.

## 2. Process model

- The binary runs as one process (`edge-pdp run`) supervising exactly two child processes: OPA and a NATS leaf node (CONTRACT §1). Image entrypoint and bundled binary paths: IMAGE-FOOTPRINT §1, §2.
- `edge-supervisor` spawns each child from `EDGE_OPA_BIN` and `EDGE_NATS_BIN` (CONTRACT §5.6), restarts a child that exits, and applies `EDGE_CHILD_TERMINATION_TIMEOUT_SECS` as the SIGTERM-to-SIGKILL budget (CONTRACT §5.3).
- Shutdown order is fixed in ADR-008.
- `--dev-fake-data-plane` skips child spawn for development only, stays argv-only, and never combines with offline boot (IMAGE-FOOTPRINT §6.7).

## 3. Request path

Topology (CONTRACT §1): client → :7000 → OPA (loopback) → query loopback :7002 → embedded database.

1. The client reaches the public API on `EDGE_PUBLIC_PORT` (7000). The image exposes 7000 and 7001 only; every other port binds loopback (CONTRACT §1, IMAGE-FOOTPRINT §1).
2. `edge-auth` validates `Authorization: Bearer <Nexus PDP API key>` with a constant-time comparison and no network call (R5). The Nexus error semantics of CONTRACT §2 apply in the pinned order: only `Bearer` or `bearer` capitalization, JSON body `{"message": "Unauthorized"}` on 401; on `POST /allowed` a request with no bearer answers the 401 JSON body before any body parsing, and a presented token keeps body-before-token ordering — a malformed body answers plain-text 400, 422, 415, or 413 first, and a wrong token answers 401 after the body failures.
3. `edge-authz` maps the request to a Rego query and evaluates it against OPA on loopback 8181 (CONTRACT §1). The bundle refers to the data functions `permit.check`, `permit.bulk_check`, `permit.user_permissions`, `permit.authorized_users`, and `permit.abac` (IMAGE-FOOTPRINT §5; verified by `strings` on the extracted binary).
4. OPA fetches the bundle served by `edge-query` on loopback 7003 and resolves relationship data by calling the query loopback on 7002, which reads the embedded database through `edge-store` (CONTRACT §1). The reference binary dials `http://127.0.0.1:8181` (IMAGE-FOOTPRINT §5).
5. The query loopback authenticates OPA's data calls with `EDGE_QUERY_LOOPBACK_TOKEN` (IMAGE-FOOTPRINT §3). Authentication on the bundle loopback is docs-silent (CONTRACT §1 lists no credential for it) and settles by differential testing.
6. Deadlines (CONTRACT §5.3): `OPA_TIMEOUT_MS` bounds the whole decision except list endpoints and AuthZen searches; `QUERY_DEFAULT_TIMEOUT_MS` bounds one data query, and an exceeded query returns the normal deny with a `Failed to query` warning (R15); `PDP_ABAC_LIST_TIMEOUT_MS` bounds `/user-permissions`, `/user-tenants`, `/authorized_users`, and the AuthZen searches.
7. ABAC-shaped checks return a deny, never an error (R10, CONTRACT §9).
8. While a stale episode is active, the answer carries `X-Permit-Stale-Seconds` under the rules of CONTRACT §7.1 (R11).

The request path and the sync path meet only at the embedded database; sync never blocks a decision (CONTRACT §1).

## 4. Sync path

Topology (CONTRACT §1): NATS leaf → change ingest → gap detector → rebuild orchestrator → embedded database. `edge-sync` owns the path; `edge-store` executes writes.

1. The NATS leaf child links to the control plane at the NATS URL carried in the Nexus PDP API key bundle (IMAGE-FOOTPRINT §5, §6.6). The link carries data updates only; the PDP never contacts the control plane to authenticate or answer a request (CONTRACT §1).
2. `LOCAL_WAL` is the durable local change stream. Changes arrive as ordered transactions with a timestamp and a transaction id; the message carries the data, and nothing is fetched afterwards (CONTRACT §8; stream names `LOCAL_WAL` and `EDGE_SNAP_STREAM` verified by `strings` on the extracted binary).
3. Change ingest applies each transaction with convergent merge: a write applies when its (version, transaction id) pair sorts after the stored one — the nanosecond version decides first, an equal version is broken by the transaction ULID — transactions are atomic, and replays have no effect (CONTRACT §8). Every record key resolves through the composite record identity — the scalar numeric actor form (`actor:42`) and the composite instance form (`instance:[document,123]`) normalize to one canonical key per identity — so the reads, the applies, the settled-version classification, and the snapshot import land on one row whatever spelling carried the key (CONTRACT §8). Concurrency is bounded by `EDGE_PARALLELISM` (CONTRACT §5.3).
4. On every boot the store defines the `actor` and `instance` facts tables additively beside the sync tables: SCHEMAFULL tables — one row per authorization actor, one per resource instance — each taking the flexible attribute bag and the convergence columns (`is_deleted` defaulting false, the nanosecond change version, the settling transaction ULID) the reference binary's embedded migrations define. Beside them boot the SCHEMAFULL relation tables `assigned` (`TYPE RELATION FROM actor TO instance`) and `related` (`TYPE RELATION FROM instance TO instance`) with the relation key, the deletion flag and the same convergence columns, and no unique index — the composite edge id is the row identity, so a recreated edge lands on the row it deleted. A settlement moves its row only when it is the strictly newer (`last_changed_ns`, transaction ULID) write, the endpoints never move, and the deletion flag marks the tombstone in place, so stale settlements and replays have no effect. Every statement is `IF NOT EXISTS` and defines only new tables, so an existing database keeps its tables, its fields and its rows; the sync tables stay SCHEMALESS and the apply path keeps writing them. A facts handle bound to the record-data namespace serves the schema reads and the facts queries of the diagnostics, mirroring the heartbeat handle (CONTRACT §8).
5. The gap detector compares the applied position with the oldest retained change. When the stream cannot close the gap, the rebuild orchestrator builds a new database in a separate directory and swaps it in atomically while serving continues stale; without disk headroom it reports `rebuild_blocked` (CONTRACT §8, §6).
6. Cold start consumes a snapshot delivered in chunks and verified by SHA-256 over the assembled payload; the snapshot carries the Rego bundle, the schema, and the stream position. A failed checksum, a missing chunk, or an empty snapshot means no serving from a partial data set (CONTRACT §8).
7. Retention removes changes that are applied, covered by the served database, and at least `EDGE_WAL_RETENTION_MIN_AGE_SECS` old, checking every `EDGE_WAL_RETENTION_INTERVAL_SECS`; it always keeps the newest change and never removes an unapplied one (CONTRACT §8). In `edge-pdp`, `boot_hub` spawns `GapDetector`, `Retention` (backed by `EdgeStore`'s `RetentionView` and `HubChangeSource`'s `WalPurge`), and `RebuildCoordinator` (`crates/edge-pdp/src/rebuild.rs`, wrapping `RebuildOrchestrator` and `SnapshotImporter` and consuming both `GapDetector` verdicts and `HubChangeSource::unapplicable()`).
8. Offline boot, serve cap, reconnect, and heal implement CONTRACT §7.3 and §7.4: the five volume conditions, the `PDP_SIGNUP_RECORD_MAX_AGE_SECS` cap, the 540-second heal trigger with its 30-second warm window, the documented log lines of CONTRACT §7.5, and the exit code 1 on the serve cap and heal ceiling.
9. Decision logs ship to the control plane unless `EDGE_DECISION_LOG_OPT_OUT` is true; shipping status appears in `/health/detail` (CONTRACT §5.3, §6; upload route in IMAGE-FOOTPRINT §3). Owner: `edge-sync`.

## 5. Health model

`edge-health` owns both health surfaces and the shared state behind them (ADR-007).

Port 7001, the orchestrator port (CONTRACT §6):

| Route | Auth | Answer |
|---|---|---|
| `/health` | none | 200 from process start, per-component status (R1) |
| `/health/ready` | none | 200 when every gating component is up, 503 otherwise (R13) |
| `/health/detail` | bearer | child restarts, stream position, staleness fields, decision-log shipping |

Port 7000 (CONTRACT §6):

| Route | Answer |
|---|---|
| `/health`, `/healthy` | 200 unconditionally once the port is open (R3) |
| `/ready` | mirrors `:7001 /health/ready`; body only `{"status": "ok"}` or `{"status": "error"}` (R4) |

- Port 7000 opens only after the first ready report; before that, connections are refused (R2). An offline start already past `PDP_MAX_STALE_SECS` never opens it (CONTRACT §6, §7.3).
- Gating components: `nats_leaf`, `hub_link`, `wal_mirror`, `kv_source`, `policy_files_source`, `policy_data_source`, `embedded_db`, `opa`, `query_loopback`, `bundle_server` (CONTRACT §6). After the PDP has served, `hub_link`, `wal_mirror`, or `kv_source` going down keeps readiness at 200 with `"state": "serving_stale"`; any other gating component going down gives 503.
- State values: `starting`, `stalled`, `ready`, `serving_stale`, `not_ready`, `shutting_down` (CONTRACT §6).
- Stale header (R11, CONTRACT §7.1): `X-Permit-Stale-Seconds` is added to every 2xx answer of an authenticated request while the stale episode is active; the value is the whole seconds since the episode began, read once when the request starts; never on GET or HEAD, never on a 4xx or 5xx. The same value reaches OPA as `input.stale_seconds`, outside `input.context`, and a caller cannot set it.
- `PDP_MAX_STALE_SECS` turns readiness to 503 `"not_ready"` past the limit (R13, CONTRACT §7.2).
- The write-stall detector of CONTRACT §6 (one heartbeat row every 30 seconds; three consecutive writes slower than 10 seconds mark `ingest` down) runs in `edge-store` and reports into the shared state.
- `/health/detail` reports the staleness fields and the `cold_rebuild` detail keys listed in CONTRACT §6.

## 6. Environment configuration

`edge-config` parses every `EDGE_*` and `PDP_*` variable of CONTRACT §5 into one typed configuration. Variable groups and their anchors:

- Credentials — CONTRACT §5.1
- Storage and ports — CONTRACT §5.2
- Behavior and tuning — CONTRACT §5.3
- Child logging — CONTRACT §5.4
- Offline and stale — CONTRACT §5.5
- Image-baked defaults — CONTRACT §5.6

The variables of each group are exactly the ones the anchored section lists; this blueprint adds none and drops none.

- Layering: image-baked defaults (CONTRACT §5.6) form the base; operator environment overrides the base. Credential precedence is `PDP_API_KEY` over a project key over an organization key, with a warning for the loser (CONTRACT §5.1). Startup-fatal validations are enumerated in ADR-004.
- The loopback ports 7002, 7003, 8181, 4222, and 8222 bind loopback only (CONTRACT §1); the loopback `EDGE_*` variables observed in the reference binary set them, never `EDGE_PUBLIC_PORT` or `EDGE_HEALTH_PORT` (CONTRACT §5.2, IMAGE-FOOTPRINT §4).
- IMAGE-FOOTPRINT §4 is the inventory of variables the reference binary reads beyond the documented set; `edge-config` covers that inventory so a variable the reference reads is not silently dropped.
- `SURREAL_ROCKSDB_*` variables change nothing for the serving database; when set, startup logs a warning (CONTRACT §5.7).

## 7. Trino

The rebuild serves no Trino routes.

- The replaced PDP serves `/trino/allowed`, `/trino/row-filter`, and `/trino/batch-column-masking` behind `PDP_TRINO_AUTHZ_CONFIG_PATH` and `PDP_ALLOW_UNAUTHENTICATED_TRINO` (OLD-PDP-MAP "Endpoints in code").
- The reference binary carries no Trino routes: the case-insensitive scan `strings -n 4 edge-pdp | grep -iE '/trino|trino_|TRINO'` returns one hit, the substring `tRiNo` inside the HTML entity name `tRiNotSudcaron`; IMAGE-FOOTPRINT §3 lists no Trino route.
- The workspace therefore declares no `edge-trino` crate, and `edge-config` parses no Trino variables. Position: COMPAT-MATRIX rows 20-22 (old PDP yes, reference pending, rebuild no, expected divergence).

## 8. Test layout

`tests/` is a workspace member package holding the cross-crate suites; unit tests live beside the code in each crate.

| Suite | Content | Anchor |
|---|---|---|
| `tests/golden/` | recorded request and response fixtures from the reference image | docs/GOLDEN-RESPONSES.json, IMAGE-FOOTPRINT §7 |
| differential | rebuild against reference 0.8.4, per endpoint and error path | COMPAT-MATRIX Rules |
| per-rule | one test per contract rule R1-R15 | CONTRACT §10 |

- A behavior CONTRACT marks docs-silent settles by differential testing before the rebuild hard-codes it (CONTRACT preamble).
- A COMPAT-MATRIX row leaves `NOT-IMPL` only with run evidence in its evidence cell (COMPAT-MATRIX Rules).

## 9. Rule ownership

Every rule R1-R15 of CONTRACT §10 is implemented in exactly one crate:

| Crate | Rules |
|---|---|
| `edge-health` | R1, R3, R4, R13 |
| `edge-pdp` | R2, R9 |
| `edge-auth` | R5, R6, R11 |
| `edge-forward` | R7, R8, R12 |
| `edge-authz` | R10, R15 |
| `edge-sync` | R14 |

`edge-query`, `edge-store`, `edge-supervisor`, and `edge-config` implement no R-rule on their own; they are the substrate the rules run on.
