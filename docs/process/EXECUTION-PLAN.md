---
id: execution-plan
schema: document
watches:
  paths:
    - "Cargo.toml"
    - "crates/**"
    - "copybara/**"
    - "tests/**"
  review_after: 60d
bindings: [storage-preflight]
---

# EXECUTION PLAN — Multi-Squad Delivery via Coordination Ledger

This plan maps the Nexus PDP rebuild onto concrete, non-overlapping squads and a hard dependency graph (`blocked_by` + `owned_paths`) enforced by the coordination ledger. CLI syntax lives in the installed tool skills (`.agents/skills/`); this document defines how those tools apply to this repository.

## 1. Squad topology (separation of powers)

Run the coordination ledger in separation-of-powers mode so no single role holds both implementation and approval authority:

| Role (by function) | Responsibility | Allowed actions |
| --- | --- | --- |
| **Scope steward** | Maintains the dependency graph (`blocked_by`, `owned_paths`) and validates acceptance criteria | Add/edit work items, vote on room closure; never edits `crates/` |
| **Implementation squads** | Build isolated crate slices in dedicated git worktrees | Claim unblocked items, edit only assigned `owned_paths`, run local `clippy` + `test`, post evidence |
| **Review gate** | Independent verification in a clean gate worktree | Checkout branch, run `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace`, issue approve/veto verdict; never authors product code |
| **Parity verifier** | Differential and conformance verification | Build `copybara/corpus/` + `copybara/adapters/` + `tests/`, run `copybara compare` against the reference image |
| **Quality & bug-hunt squad** | Deep fault discovery across layers (build, DB, concurrency, lifecycle, error handling) | Read-only audit + reproduction tests; opens defect items with `file:line` and failing commands; never fixes its own findings |
| **Security & pentest squad** | Adversarial security testing across authn/authz, proxy/SSRF, injection, race, crypto, supply chain | Read-only recon & exploit proofs; grades findings S0–S4 (`docs/GOVERNANCE.md`); independently re-verifies fixes (`REAL_OPEN` / `REAL_FIXED` / `FALSE_POSITIVE`) |
| **Hygiene & anti-sloppiness auditor** | Audits for incomplete work, unwired dead code, weak tests, swallowed errors, doc-code drift, bloat | Read-only sweep over git diff, traces, and artifacts; blocks closure if unverified claims, stubs, or unused dependencies remain |
| **Coordinator** | Keeps worktrees healthy, merges approved branches, pushes, refreshes attestations | Merge only after an explicit review-gate approval; never edits `crates/` directly on `main` |

Room closure requires quorum approval from **Scope steward + Review gate** and cannot occur until every active work item (including final parity verification) reaches `done`.

## 2. Worktree and `owned_paths` partition

Every parallel squad owns disjoint paths so concurrent worktrees never collide:

| Squad | Worktree branch | `owned_paths` | Governing contract |
| --- | --- | --- | --- |
| **Baseline & store** | `feat/edge-store` | `crates/edge-store/` | `docs/CONTRACT.md` §5.2, §6, §8 |
| **Auth** | `feat/edge-auth` | `crates/edge-auth/` | `docs/CONTRACT.md` §2 |
| **Forward proxy** | `feat/edge-forward` | `crates/edge-forward/` | `docs/CONTRACT.md` §4 |
| **Binary wiring** | `feat/edge-pdp-wiring` | `crates/edge-pdp/` | `docs/ARCH-BLUEPRINT.md` §1–§3 |
| **Parity harness** | `feat/copybara-parity` | `copybara/` | `docs/COPYBARA-PLAN.md`, `docs/GOLDEN-RESPONSES.json` |
| **Conformance** | `feat/conformance` | `tests/` | `docs/ARCH-BLUEPRINT.md` §8, `docs/COMPAT-MATRIX.md` |

Completed library crates (`edge-config`, `edge-supervisor`, `edge-health`, `edge-query`, `edge-sync`, `edge-store`, `edge-authz`, `edge-auth`, `edge-forward`) are modified only via targeted bug-fix items with explicit `owned_paths`.

## Storage acceptance

The reviewer runs the S3 dispatch on the candidate commit. Record the run URL, commit,
migration version, active index inventory, engine and reference image digest in the
work item. A missing, skipped, cancelled or failing check blocks completion. Keep
the item open on any discrepancy. Re-run on the final commit before release.
See ../COPYBARA-PLAN.md for the observable storage contract.

Status 2026-12-24: storage-path wiring of `edge-store`, `edge-sync` and `edge-query`
into `edge-pdp` is implemented, review-gated and merged to `main` through `274f1b5`
(ITEM-041, ITEM-042 closed). ITEM-056 remediation round 2 is complete: bounded storage
close with a dedicated engine task runtime (`274f1b5`) and restored stale-limit readiness
drop (`3957784`, both independently review-approved). ITEM-058 is complete: the
edge-forward fact plane is wired into the edge-pdp real-mode public router -
`POST /facts`, `/v2/facts/{proj}/{env}` and `/cloud/{path}` serve bearer-guarded
requests (`5c710c9`, independently review-approved `lr_01MAKDMGW9QX12QP0TJ4XF8WBH`). Independent
verification at `5c710c9` default stack: edge-pdp 40 unit + boot_persistence 1 +
storage_live 10 unfiltered (including `index_lifecycle`), edge-forward 47, edge-health
17, edge-sync 79 passed/1 ignored, clippy `-D warnings` clean across six crates,
storage gate exit 0. Remaining for the S3 gate: the storage acceptance dispatch of
this section and `vanguard check execution-plan --strict --run-bindings`; the
CONTRACT 4.1 waiting-write semantics are tracked as ITEM-060.

## 3. Dependency graph (`blocked_by`) and stage gates

Encode the following DAG in the coordination ledger. No squad may claim or start a downstream item until every upstream dependency is `done` and merged to `main`:

| Stage | Deliverable | `blocked_by` | Done gate (real command output required) |
| --- | --- | --- | --- |
| **S1** | Green `main` (`edge-store` compile/logic/tests + harness hooks/CI) | *(none)* | `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `vanguard check --strict`, all required CI jobs green |
| **S2a** | `edge-auth` implementation + unit tests | `[S1]` | Review-gate verdict + green CI |
| **S2b** | `edge-forward` implementation + unit tests | `[S1]` | Review-gate verdict + green CI |
| **S3** | `edge-pdp` binary wiring of all 9 library crates | `[S1, S2a, S2b]` | Require the S3 workflow on this commit, including the storage acceptance above, a live boot smoke test and independent approval |
| **S4** | `copybara/corpus/*.json` + `copybara/adapters/{golden,rebuild}.sh` + `crates/edge-sync` signup/hub wire state per COMPAT-MATRIX rows 27/30/31 | `[S3]` | All matrix rows resolved with independent live observations, scenario coverage and ordered checkpoints; a decision-dependent row the pinned reference image cannot serve — the real data plane, cold start (COMPAT-MATRIX §3.1) — is resolved by its documented limitation entry. Require a successful S4 dispatch with binding evidence for this SHA |
| **S5** | Full `copybara compare` + `tests/` conformance suite | `[S3, S4]` | Require bash copybara/accept.sh plus independent review of deployment evidence and conformance tests for this SHA per docs/COPYBARA-PLAN.md. No skipped scenarios |
| **S6a** | Bug-hunt & QA sweep (DB, concurrency, lifecycle, edge cases, test strength) | `[S3, S5]` | Read-only report with `file:line` + repro commands; all S0/S1 defects fixed and re-verified |
| **S6b** | Security & pentest sweep (bearer auth, authz bypass, proxy SSRF, race, deps) + living `docs/THREAT-MODEL.md` (using `vanguard-spec` `resources/assurance/threat-model.md` lifecycle table: `OPEN`/`MITIGATED`/`ACCEPTED`/`OUT-OF-SCOPE`) | `[S3, S5]` | Evidence-backed findings graded S0–S4 recorded in `docs/THREAT-MODEL.md`; zero `OPEN` S0/S1 rows after independent re-verification |
| **S6c** | Repo hygiene, anti-sloppiness & footprint audit (dead code, swallowed errors, bloat vs `docs/IMAGE-FOOTPRINT.md`) | `[S3, S5]` | Zero unwired crates, zero unverified claims, zero `TODO`/stub leftovers, footprint within budget |
| **S7** | Final release readiness, product `docs/RUNBOOK.md` (using `vanguard-spec` `resources/operations/runbook.md`), and room closure | `[S5, S6a, S6b, S6c]` | all required CI jobs green, `vanguard check --strict` exit `0`, zero `OPEN` S0/S1 rows in `docs/THREAT-MODEL.md`, `docs/RUNBOOK.md` attested, quorum closure vote |

`S2a` and `S2b` run in parallel once `S1` lands. `S6a`, `S6b`, and `S6c` run in parallel as independent **read-only** adversarial squads once `S5` passes — any S0/S1 finding spawns a dedicated fix item owned by the relevant implementation squad, followed by independent re-verification before `S7` can close.

## 4. Session reset and anti-drift rules

- **Short turns, external memory:** Do not keep one orchestrator session running across dozens of compactions. On every fresh session start, read the coordination ledger first and inspect which `S1`–`S7` items are currently unblocked.
- **Spawn only for unblocked work:** Launch implementation or audit squads strictly for items whose `blocked_by` list is 100% `done`.
- **Meta-work cap:** Do not add new process documentation while any `S1`–`S7` product or verification item is open. If two consecutive commits touch only docs or tooling without closing a product blocker, halt meta-work and resume the highest-priority unblocked stage.
- **No direct hot-patching on `main`:** If a merge breaks `main`, revert the merge commit cleanly and return the failure output to the owning squad's branch.
