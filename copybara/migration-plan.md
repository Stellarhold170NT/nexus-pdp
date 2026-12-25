---
id: migration-plan
schema: migration-plan
watches:
  paths:
    - "copybara/**/*"
  review_after: 30d
---

# Migration Plan

## Scope

- **Mode**: Mode A (service rewrite across frameworks).
- **Source (porting oracle)**: the upstream working copy (old PDP).
- **Target**: this workspace (rebuild).
- **Compatibility oracle**: `permitio/nexus-pdp:0.8.12` pinned by digest `sha256:0fce3c1b32479badd008dc8e99183ec5d255723e61c248cc31c640657f95d544`, run natively from the umoci-unpacked rootfs bundle; boot recipe in `docs/IMAGE-FOOTPRINT.md`, capture metadata in `copybara/reference.json`.
- **Live traffic**: none; offline corpus only.
- **Moving target**: no. The old PDP is a pinned checkout and the reference is a pinned image tag.
- **Side effects**: authorization decisions only; adapters write nothing outside `.copybara/`.
- **Nondeterminism**: timestamps and trace ids are excluded from pieces; adapters emit shape-only values.
- **Sensitive data**: corpus holds synthetic ids only; bearer tokens come from the environment at run time and never enter records.

## Oracle and Correctness

1. Structure: this document is bound by the `migration-plan` schema (six sections, fixed order); repository invariants are checked by `vanguard check`.
2. Differential runs: rebuild adapter vs golden adapter over `copybara/corpus/`, compared by `copybara compare` into shape-only records.
3. Behavioral precedence: old PDP decides what to port; the reference decides what is correct; the rule and its example live in `docs/COPYBARA-PLAN.md`.

## Pipeline Checkpoints

1. `parse`: method, path, validated body-key shape.
2. `authorize`: decision outcome class (allow, deny, ABAC-deny).
3. `serialize`: status code, header names, top-level body keys, 16-hex body fingerprint.

## Success Criteria

- Match rate 1.0 over the full corpus in the final build.
- Zero fingerprints in an active status (`open`, `in_progress`, `reopened`, `needs_human`; `lib/triage.js:20`).
- `vanguard check` exits 0 with human attestation in `.vanguard/vanguard.lock`.
- `docs/COMPAT-MATRIX.md` has no `pending` cell and no `DIFF` row.

## Intentional Divergences

Provisional list; each row needs maintainer review before its fingerprint is marked `intentional`:

1. Trino routes (`/trino/allowed`, `/trino/row-filter`, `/trino/batch-column-masking`): present in old PDP, expected absent in the reference.
2. `/local/*` cache API: present in old PDP, expected absent in the reference.
3. `/allowed/all-tenants` and `/allowed_url`: present in old PDP, expected absent in the reference.
4. OPAL websocket sync: old-PDP transport, replaced by NATS leaf + LOCAL_WAL in the reference.

## Cutover and Rollback

1. Verify `copybara gate --min-rate 1.0` exits 0.
2. Point the differential verification harness at the rebuild instead of the reference; keep the golden responses captured during static analysis of the reference container image for one release cycle.
3. Rollback: a retired reference pin comes back only from git history with maintainer re-approval; the live oracle is the pinned 0.8.12 digest and the harness runs against it.
