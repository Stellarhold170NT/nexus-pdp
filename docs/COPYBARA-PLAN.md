---
id: copybara-plan
schema: document
watches:
  paths:
    - "copybara/**"
    - "docs/COMPAT-MATRIX.md"
    - "docs/GOLDEN-RESPONSES.json"
    - "docs/CONTRACT.md"
    - "docs/IMAGE-FOOTPRINT.md"
    - "tests/**"
    - "crates/**"
    - ".github/workflows/ci.yml"
    - ".vanguard/vanguard.yaml"
  review_after: 30d
bindings: [copybara-coverage]
---

# Copybara Plan

Verification-first porting plan: behavior is mapped and copied from the old PDP into the rebuild, and compatibility is proven against the reference image, not asserted from code reading.

## Terms

- **old PDP** — `permitio/pdp-v2`, source at the upstream working copy: Rust axum API on :7000, Horizon (Python FastAPI) on :7001, OPA on :8181. Verified against `pdp-server/Cargo.toml:15` (axum), `pyproject.toml:23` (fastapi), `Dockerfile:470-478` (ports 7000, 7001, 8181).
- **reference** — the real `permitio/nexus-pdp:0.8.12` image, pinned by digest `sha256:0fce3c1b32479badd008dc8e99183ec5d255723e61c248cc31c640657f95d544` (version `0.8.12+23d4264`), run natively on the capture host from the umoci-unpacked rootfs bundle.
- **rebuild** — the Rust workspace in this repository under `crates/`.
- **corpus** — one recorded HTTP request per file under `copybara/corpus/`.
- **dind** — the Docker-in-Docker daemon on this machine; `docker` commands run against it.
- **phase N** — implementation stage in this plan: 2 = architecture docs plus the `.vanguard` lock, 3 = implementation, 5 = differential verification.
- **fingerprint** — the copybara triage group id assigned to identical shape-only diffs.

## Goals

1. **Map and port** — every old-PDP behavior gets an explicit rebuild decision: port, drop, or defer. The decision lives in its `docs/COMPAT-MATRIX.md` row.
2. **Control divergence** — every measured difference becomes a shape-only diff record, grouped by fingerprint, and closes only as `resolved` or human-approved `intentional`.
3. **Prove compatibility** — parity claims come from differential runs of rebuild vs reference. A claim without a run is not parity.

## Precedence rule

- When old PDP and the reference disagree, the reference wins.
- Record the old-PDP-only behavior as an intentional-divergence row in `docs/COMPAT-MATRIX.md`; do not port it into `crates/`.
- Example: old PDP serves `POST /allowed/all-tenants` (`horizon/enforcer/api.py:492`); the reference does not (team fact pack). Re-verify with a live run before closing the row.

## Mapping rules

| Old PDP component | Evidence | Rebuild destination | Owner |
| --- | --- | --- | --- |
| Authz routes (4) | `pdp-server/src/api/authz/mod.rs:13-20` | authz crate | the authz crate implementer |
| AuthZen routes (6) | `pdp-server/src/api/authzen/mod.rs:18-40` | authz crate | the authz crate implementer |
| Horizon local/facts/cloud routes | `horizon/pdp.py:677-697`, `horizon/proxy/api.py:85` | sync crate, only rows the reference serves | the sync crate implementer |
| Trino routes (3) | `pdp-server/src/api/trino/mod.rs:14-17` | none | none (maintainer review approves the divergence) |
| OPAL websocket policy sync | `opal_client` in `horizon/facts/update_subscriber.py:9`; no NATS (grep: 0 matches) | NATS leaf + LOCAL_WAL + ingest + gap detector + rebuild | the sync crate implementer |
| Health handlers | `pdp-server/src/api/health/handlers.rs:134-174` | supervisor core + health model | the supervisor core implementer |

## Divergence control

- Diff records are shape-only: stage, piece, kind, first differing byte offset, length delta, 16-hex fingerprint. Raw payloads never enter records, logs, or prompts.
- `copybara triage ingest .copybara/records.jsonl` groups diffs; exit 2 means new or reopened bug kinds.
- Only a human may mark a fingerprint `intentional` or `wontfix`. The implementer running the phase escalates to the maintainer and waits for the reply.
- `copybara gate --min-rate 1.0` exits 0 only when `vanguard check` is clean, no fingerprint is `open`, `in_progress`, `reopened`, or `needs_human`, and the latest build match rate reaches the threshold.

## Verification contract for a closed reference image

The image is the behavioral oracle. Treat CLI help, legacy source, strings, route lists and boot attempts as leads. The 2026-12-25 recapture of GOLDEN-RESPONSES.json holds live boots against the real hub and 40 deterministic endpoint hits from runs r11/r12 on the pinned 0.8.12 digest; a successful build, identical failures or matching route counts still cannot establish parity by themselves.

### Discovery and independent review

1. The implementation team boots the pinned reference in an isolated test environment. Record the digest, fixture revision, policy revision, configuration profile, clock control, initial state and run identifier. Use synthetic data. Exercise documented public behavior only. Check readiness and a known working request before measuring absence or errors.
2. Reconcile every numbered matrix row with actual observations. Measure negative rows as well. Split grouped routes into separate scenarios. For an unavailable dependency or ambiguous result keep the row pending and block acceptance. Record newly observed behavior in the matrix and extend the manifest before implementing it. The initial scenario names, methods and paths are discovery targets. Resolve discrepancies through independent review with evidence.
3. Design cases by outcome, input shape, empty and mixed collections, ordering, policy revision and boundary values. For each time limit sample before, at and after it. Exercise cold start, disconnect, stale service, reconnect, persistence and restart with controlled fixtures. Measure public effects such as readiness, headers, follow-up decisions and durable state through read-back. Do not invent internal checkpoints that the reference cannot expose.
4. Capture the reference before examining rebuild output. Repeat each scenario from a clean state twice. Investigate unstable values and document only narrowly scoped normalization with tests. Preserve array order, missing versus null, status, meaningful header values and decision semantics. Require independent approval of manifest, normalization, reference observations, adapter and gate changes. The reviewer adds unseen cases for high-risk behavior before final acceptance.
5. The implementation team supplies the corpus, observations, two independent live adapters and a tests/conformance.sh entry point that fails on zero executed tests. The reviewer starts separate instances from the approved digest and candidate commit and sets REFERENCE_DIGEST and REBUILD_SHA from those deployments. Reject fixture replay, shared endpoints, placeholder responses or observation files used as adapter output. Check request traces against both instances. Environment variables identify the run but cannot prove where a request went.

### Storage evidence for the closed image

The pinned reference image is `permitio/nexus-pdp:0.8.12` with config digest
`sha256:0fce3c1b32479badd008dc8e99183ec5d255723e61c248cc31c640657f95d544`
(version `0.8.12+23d4264`, revision `23d426487999b0fd75cd31e79571873a0e1dc247`,
edge-pdp binary 190995696 bytes, sha256 `a033618cb4d1411ea9f06823d030cff74d2c2ab7e85e270d34440cd3fb1d48cc`).
The static byte-offset observations below were measured on the retired 0.8.4
binary (129884000 bytes, config digest `sha256:097fe78ec6ad7628c3044cf236b6b1599b40865a799b26abf8cbdb3b7d879c45`)
and are kept as historical leads only; the 0.8.12 binary embeds the hub-writer
stack itself (surrealdb-4.0.1), so the live storage contract now rests on the
live boot evidence and the LIVE test suite below. Those offsets describe
embedded migrations of the retired binary. The reviewer verifies the applied
version and active indexes from a running test database or records the missing
observation as unresolved.

* 9370228 through 9371645 describe actor and instance facts, assigned edges from actor
  to instance and related edges between instances. Preserve composite identities,
  direction, relation key, distinct tenants and deletion state. Reopen the database
  and verify the same triples through the production query service.
* Around 9372130, equal nanosecond timestamps are ordered by transaction ULID.
  Exercise both arrival orders, replay, delete, revival and a one-nanosecond step.
  The independent probe supplies nanoseconds in the legacy version field. If the
  ingest API changes, the reviewer must adapt the fixture encoding and preserve
  all four expected outcomes before accepting the change.
* Around 9379410 the forward migration removes the redundant unique indexes
  on assigned and related. The later CREATE statements belong to rollback.
  Verify identity by recreating a deleted edge, repeated writes and distinct keys.
  Do not infer the active index set by counting DDL strings.
* Around 9381970 and 9383785 the attribute bag is flexible and the index
  declarations have their own state. Verify absent input preserves a bag, an
  empty object clears it and a supplied object replaces it. Observe index build
  and removal with unchanged query results. Record actual plans and active indexes.
* Compare snapshot import, replay across process restart and data read-back through
  the query loopback. Record any differences in engine, precision, migration or
  snapshot format against the reference. Require explicit maintainer review of
  any alternative representation and evidence it preserves observable behavior.

The implementation team supplies crates/edge-pdp/tests/storage_live.rs. Use the ten
top-level test names in copybara/storage_gate.py LIVE. Each must assert its named
behavior against real components. The readiness test starts the candidate executable
using a fresh disk directory and requires a successful read after restart. Use
synthetic local fixtures. The independent reviewer inspects assertions, deployment
identity and run logs. Empty tests, fixed responses and self-reported status are
grounds for rejection even when the test process exits successfully.

Status 2026-12-22: the S3 storage gate itself (`python3 -B copybara/storage_gate.py verify`)
is wired and review-gated against the storage-path wiring at `0d2ecb0`; the corpus
and adapters of the S4/S5 scenarios remain the open Copybara scope.

### Acceptance

Push and pull request checks enforce document freshness and test the verifier itself.
For S4, the reviewer selects the candidate ref in the GitHub Actions ci workflow,
runs the S4 dispatch and checks that the S4 reference coverage step succeeded.
Record the run URL and its resolved commit in the work item. A skipped step, stale
revision, cancelled run or absent result blocks S4. Restart review after any change.
S5 requires the separate live run below on the same revision.

Run from a clean, full-history Linux checkout with Python 3.11+ (python and python3 on PATH), Node 22, Copybara 0.2.1 and Vanguard 0.5.2. Keep runtime credentials out of Git. Use an isolated runner with no unrelated state.

- Run `python3 -B copybara/test_verify.py` and `vanguard check copybara-plan --strict --run-bindings`. Structural validation checks the complete matrix, coverage, evidence and expected checkpoint shapes. A green structural check alone grants no parity.
- Run `bash copybara/accept.sh` on the trusted runner with both deployments live. The wrapper validates each side separately, checks reference drift, compares the exact captured checkpoints through Copybara, ingests the new build and requires strict Vanguard and full match. Keep .copybara/builds.yaml and .copybara/fingerprints.yaml across trusted runs. Retain the build label, summary, sanitized diff records and test evidence against the candidate SHA. No skipped inputs, unresolved differences or invalid runs. Re-run the entire gate after changes.
- Only a reviewer can approve completion with that exact SHA and evidence. Require the acceptance status in repository protection and in the external work coordinator. A local script cannot enforce server permissions. An unrelated green CI job, stale evidence or a manually changed status never authorizes closure.
- Keep unresolved rows open. For each discrepancy add a regression scenario, correct the implementation and rerun. Only a human can approve an intentional divergence. The strict gate still blocks unmatched mandatory cases.

Coverage claims apply to the reviewed manifest and observed environment only. Expand the inventory whenever the image, contract or assumptions change.


## Non-goals

- No code-level transcription of old-PDP Python or Rust into `crates/`; porting is behavior-level and decided row by row.
- No `/local/*`, metrics, CORS, `/allowed/all-tenants`, or `/allowed_url` in the rebuild. Reopen a row only when a differential run shows the reference serving it.

## File map

| File | Purpose | Activation owner |
| --- | --- | --- |
| `docs/COMPAT-MATRIX.md` | Matrix template with prefilled rows | the differential testing implementer fills rows from phase 2 |
| `copybara/vanguard.yaml` | Inactive legacy draft. Use .vanguard/vanguard.yaml | the architecture implementer wires it into `.vanguard/` |
| `copybara/migration-plan.md` | Copybara-format plan (six schema sections) | the architecture implementer |
| `copybara/autopilot-policy.yaml` | Draft policy | human approval required |
| `copybara/adapters/README.md` | Adapter contract | the differential testing implementer |
| `copybara/corpus/README.md` | Corpus format and minimum coverage | the migration tooling fills |
