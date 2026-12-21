# AGENTS.md

Nexus PDP is a policy decision point exposing AuthZen-compatible authorization APIs with offline-first sync and NATS-backed distribution. This file is the operating contract for anyone (human or automated worker) changing this repository.

Normative contracts live under `docs/`; freshness is enforced by the `.vanguard/` store (`vanguard check`), and file-change rules are defined per-path in the store.

## Plan before dispatch

Every coordinator, implementer and independent reviewer follows this section at
startup, handoff, retry and context reset. Read the shared room, inbox, active
seats and assigned item before editing. Use the repository Ledger skill for
commands and docs/process/EXECUTION-PLAN.md for stage prerequisites.

1. **Plan first.** The coordinator records all known deliverables before launching
   work. Split out anything independently assignable, reviewable or blocked.
   Keep routine steps in the item's acceptance checklist. Use parent_id for
   grouping and blocked_by for prerequisites. A parent link alone imposes no order.
   Each item needs an outcome, scope, test command and expected result.
2. **Check the plan.** Read it back. Resolve missing prerequisites, dependency
   cycles, obsolete assignments and overlapping write scopes. During recovery,
   convert unfinished work found only in notes or prompts into linked items,
   reusing existing items where possible. Preserve completed evidence.
3. **Dispatch ready work.** List ready, active and blocked items with reasons.
   Start each implementation session with one ready item, a dedicated worktree
   and disjoint owned_paths. Require every predecessor done and its required
   changes merged. Recheck dependents when a prerequisite reopens. Pause affected
   work and preserve its diff until the dependency clears.
4. **Claim before editing.** The implementer joins or renews the assigned seat,
   confirms ownership and doing status in the room, and checks the assigned paths.
   On missing access, conflicting ownership or a failed claim, stop and report
   the blocker. The coordinator delegates implementation and environment fixes.
5. **Verify and close.** The implementer records the tested SHA, command, result
   and evidence location. An independent reviewer checks the applicable stage
   gates and records a verdict for that SHA. The coordinator verifies the same
   SHA before merge, records merge and CI evidence, then closes the item.
   Changed code requires renewed review. Close a group only after its required
   children finish.

Use notes for decisions, evidence and blockers. Give each new executable
follow-up an item code before dispatch. A replacement coordinator must be able
to reconstruct the remaining work and next assignments from the room and repo.

## Prerequisites (run before starting work)

Run the one-command idempotent bootstrap script first (installs any missing `vanguard`, `ledger`, `copybara`, squad CLI, `gitleaks`, and configures `scripts/hooks`):

```sh
./scripts/bootstrap.sh
```

Before claiming or editing any file, read the repository-tracked skills under `.agents/skills/` (`ledger`, `copybara`, `vanguard-spec`, `agent-giveup-audit`, `bug-taxonomy`, `artex-pentest`, `security-bug-taxonomy`, `repo-hygiene-audit`), and inspect the active work items and dependency graph.

## Read on demand

- Architecture & I/O contract: `docs/ARCH-BLUEPRINT.md`, `docs/CONTRACT.md`, `docs/ADR-DECISIONS.md`
- Differential parity plan & corpus: `docs/COPYBARA-PLAN.md`, `docs/GOLDEN-RESPONSES.json`, `copybara/`
- Governance & multi-squad execution: `docs/GOVERNANCE.md`, `docs/process/README.md`, `docs/process/EXECUTION-PLAN.md`, `docs/process/HARNESS-RUNBOOK.md`, `docs/process/LOOP-ENGINEERING.md`

## Commands

- Check repository hygiene end to end: `gitleaks detect --source . --config .gitleaks.toml --redact --exit-code 1 --no-banner`
- Check documentation freshness: `vanguard check --format text`
- Attest a reviewed document: `vanguard observe DOC-ID` (see invariants)
- Before changing a module, reverse-look-up its watchers: `vanguard check --path crates/AUTHOR-CRATE --format json` — if a stale document watches that path, review the document first, commit the doc update in the same change.
- Build and test (once the workspace lands): `cargo build --workspace` / `cargo test --workspace`

## Invariants

- Never hand-edit `.vanguard/vanguard.lock`; attestations are produced only by `vanguard observe` after a real review, and each invocation needs an explicit approval for that exact run. Prior approval never carries over.
- Never commit secrets, private endpoints, or internal operational logs. `gitleaks` runs fail-closed locally (pre-push) and in CI. Install the hook once per clone: git config core.hooksPath scripts/hooks (repository-owned hooks then enforce the secret scan, the trace trailer and the content purity scan on every push).
- Every commit carries a traceability trailer linking it to a work item (`Ledger-Item: item-id`); the CI `trace` job enforces it from the governance baseline onward.
- Documentation changes accompany behavior changes in the same commit; the vanguard watches will flag drift otherwise.
- Internal-process vocabulary (worker roles, work-item codes, phase nicknames, orchestration commands) must never appear in tracked files. The CI `purity` job enforces this.
- Copybara transform configs under `copybara/` define the old-to-new migration map; compat-matrix rows may be marked intentional or wontfix only by a human reviewer.


## Branch and merge discipline
Writers do not commit to main. Each writer owns a worktree under wt/ on its own wip branch (wip-core, wip-authz, wip-sync); the shared checkout belongs to the coordination role and the reviewer has a separate gate worktree. A writer finishes a wave by committing on its branch and requesting review through the ledger; the independent reviewer verifies the branch compiles and tests clean in the gate worktree before issuing a merge verdict. The coordination role merges to main only on an explicit merge verdict and never adopts a writer uncommitted state to unblock a build; if main breaks, the offending change is reverted whole, not patched in place.
