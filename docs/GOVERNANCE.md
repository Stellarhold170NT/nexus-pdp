---
id: governance
schema: document
watches:
  paths:
    - ".gitleaks.toml"
    - ".github/workflows/**"
  review_after: 90d
---

# GOVERNANCE — Quality Gates

This repository enforces fail-closed quality gates on every push. A change that fails any gate does not land.

## Gates

| Gate | Tool | Scope | Failure mode |
|------|------|-------|--------------|
| G1 Secrets | gitleaks + `.gitleaks.toml` | full history + worktree (hook + CI) | block |
| G2 Hygiene | hook + CI | no logs, dumps, scratch files | block |
| G3 Doc staleness | vanguard check (`--strict`) | contracts vs implementation drift (hook + CI) | block |
| G4 Traceability | commit trailer `Ledger-Item` | every commit maps to a tracked task (hook + CI) | block |
| G5 Process isolation | hook + CI | internal task-state paths never enter the repo | block |
| G6 Purity | `scripts/check-purity.sh` | internal process vocabulary stays out of tracked files (hook + CI) | block |
| Build & Lint | `cargo check` + `cargo clippy -D warnings` (hook + CI); `cargo test` (CI + review gate) | workspace compilation, lints, and tests | block |

## Rules

1. **No secrets, ever.** Tokens live outside the repository; documentation refers to keys in masked form only.
2. **No process logs.** Runtime logs, task state, and coordination messages are working artifacts, not product.
3. **Traceability.** Each commit carries `Ledger-Item: R-NXxx` linking it to the task it fulfills.
4. **Review before merge.** Changes to `docs/CONTRACT.md` and `crates/` require an independent review pass (adversarial review team, tracked as task items).
5. **Documentation-first.** `docs/CONTRACT.md` and `docs/ARCH-BLUEPRINT.md` are locked before implementation begins; behavioral changes update contracts first.

## Red-team loop

Findings are triaged by severity (S0–S4). S0/S1 block any release. Each fix is re-hunted; the loop runs at least three rounds before a phase closes.
