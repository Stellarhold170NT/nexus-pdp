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

Completed library crates (`edge-config`, `edge-supervisor`, `edge-health`, `edge-query`, `edge-sync`, `edge-authz`) are modified only via targeted bug-fix items with explicit `owned_paths`.

## 3. Dependency graph (`blocked_by`) and stage gates

Encode the following DAG in the coordination ledger. No squad may claim or start a downstream item until every upstream dependency is `done` and merged to `main`:

| Stage | Deliverable | `blocked_by` | Done gate (real command output required) |
| --- | --- | --- | --- |
| **S1** | Green `main` (`edge-store` compile/logic/tests + harness hooks/CI) | *(none)* | `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `vanguard check --strict`, 6/6 CI green |
| **S2a** | `edge-auth` implementation + unit tests | `[S1]` | Review-gate verdict + green CI |
| **S2b** | `edge-forward` implementation + unit tests | `[S1]` | Review-gate verdict + green CI |
| **S3** | `edge-pdp` binary wiring of all 9 library crates | `[S1, S2a, S2b]` | Binary boots cleanly; integration smoke test green; review-gate verdict |
| **S4** | `copybara/corpus/*.json` + `copybara/adapters/{golden,rebuild}.sh` | `[S3]` | Corpus covers all reference `yes` rows + 4 error paths; adapters emit valid wire JSON |
| **S5** | Full `copybara compare` + `tests/` conformance suite | `[S3, S4]` | 100% parity pass on `docs/GOLDEN-RESPONSES.json` + `cargo test --workspace` green + quorum closure vote |

`S2a` and `S2b` run in parallel once `S1` lands. `S5` is the mandatory final gate before closing the project.

## 4. Session reset and anti-drift rules

- **Short turns, external memory:** Do not keep one orchestrator session running across dozens of compactions. On every fresh session start, read the coordination ledger first and inspect which `S1`–`S5` items are currently unblocked.
- **Spawn only for unblocked work:** Launch implementation squads strictly for items whose `blocked_by` list is 100% `done`.
- **Meta-work cap:** Do not add new process documentation while any `S1`–`S5` product item is open. If two consecutive commits touch only docs or tooling without closing a product blocker, halt meta-work and resume the highest-priority unblocked stage.
- **No direct hot-patching on `main`:** If a merge breaks `main`, revert the merge commit cleanly and return the failure output to the owning squad's branch.
