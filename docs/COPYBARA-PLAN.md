---
id: copybara-plan
schema: document
watches:
  paths:
    - "copybara/**"
  review_after: 30d
---

# Copybara Plan

Verification-first porting plan: behavior is mapped and copied from the old PDP into the rebuild, and compatibility is proven against the reference image, not asserted from code reading.

## Terms

- **old PDP** — `permitio/pdp-v2`, source at `/root/lab/src/PDP`: Rust axum API on :7000, Horizon (Python FastAPI) on :7001, OPA on :8181. Verified against `pdp-server/Cargo.toml:15` (axum), `pyproject.toml:23` (fastapi), `Dockerfile:470-478` (ports 7000, 7001, 8181).
- **reference** — the real `permitio/nexus-pdp:0.8.4` image in dind (present, 250MB; verified `docker images`, 2026-12-19).
- **rebuild** — the Rust workspace in this repository under `crates/` (empty at plan time; verified `ls crates`, 2026-12-19).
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

## Verify workflow

Prerequisites (owner: the implementer running the step):

1. Install the harness CLI: `npm install -g /root/lab/src/copybara/npm/copybara`. Confirm with `copybara --help` exiting 0.
2. Confirm the spec CLI: `vanguard --version` prints `0.5.1` (verified on this machine, 2026-12-19).
3. Boot the reference with the recipe from `docs/IMAGE-FOOTPRINT.md` (owner: reverse-engineering of the reference image). Do not invent boot flags.

Steps (owner: the differential testing implementer; corpus and adapters owned by the migration tooling):

1. **Corpus** — fill `copybara/corpus/` per its README. Done when the file count covers every matrix row whose reference column is `yes`, plus the four error-path requests.
2. **Adapters** — implement `copybara/adapters/golden.sh` and `copybara/adapters/rebuild.sh` per the contract in `copybara/adapters/README.md`. Done when both adapters print valid checkpoint JSON for every corpus file.
3. **Compare** — run `copybara compare --old-cmd "copybara/adapters/golden.sh" --new-cmd "copybara/adapters/rebuild.sh" --corpus copybara/corpus --out .copybara/records.jsonl --build b<N>` with a fresh build label each run.
4. **Triage** — run `copybara triage ingest .copybara/records.jsonl`, then `copybara triage status`. Fix one fingerprint per change; update the matching matrix row status and evidence.
5. **Gate** — run `copybara gate --min-rate 1.0` and `vanguard check --format json`.

Done signal for the workflow: both gate commands exit 0 and `docs/COMPAT-MATRIX.md` has no row with status `DIFF` and no cell with value `pending`.

## Failure handling

- Reference unreachable: the run is void. Fix booting first; never record partial parity.
- Adapter crash on one corpus file: the file is not parity evidence. Fix the adapter and rerun the build with a new label.
- Empty corpus: do not run compare; a match rate over zero requests proves nothing.

## Non-goals

- No code-level transcription of old-PDP Python or Rust into `crates/`; porting is behavior-level and decided row by row.
- No `/local/*`, metrics, CORS, `/allowed/all-tenants`, or `/allowed_url` in the rebuild. Reopen a row only when a differential run shows the reference serving it.

## File map

| File | Purpose | Activation owner |
| --- | --- | --- |
| `docs/COMPAT-MATRIX.md` | Matrix template with prefilled rows | the differential testing implementer fills rows from phase 2 |
| `copybara/vanguard.yaml` | Draft store config | the architecture implementer wires it into `.vanguard/` |
| `copybara/migration-plan.md` | Copybara-format plan (six schema sections) | the architecture implementer |
| `copybara/autopilot-policy.yaml` | Draft policy | human approval required |
| `copybara/adapters/README.md` | Adapter contract | the differential testing implementer |
| `copybara/corpus/README.md` | Corpus format and minimum coverage | the migration tooling fills |
