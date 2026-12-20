# AGENTS.md

Nexus PDP is a policy decision point exposing AuthZen-compatible authorization APIs with offline-first sync and NATS-backed distribution. This file is the operating contract for anyone (human or automated worker) changing this repository.

Normative contracts live under `docs/`; freshness is enforced by the `.vanguard/` store (`vanguard check`), and file-change rules are defined per-path in the store.

## Prerequisites (run before starting work)

Verify the three governance CLIs are installed; install any missing tool before making changes:

1. **vanguard** (documentation freshness guard):
   ```sh
   vanguard --version || {
     curl -fSL -o /usr/local/bin/vanguard \
       https://github.com/vanguard-lint/vanguard-spec/releases/download/v0.5.2/vanguard-0.5.2-linux-amd64
     chmod +x /usr/local/bin/vanguard
   }
   ```
2. **ledger** (work coordination & dependency gates):
   ```sh
   ledger --version || npm install -g @vanguard-lint/ledger@latest
   ledger skill check || ledger skill install
   ```
3. **copybara** (differential parity verification):
   ```sh
   copybara --version || npm install -g @vanguard-lint/copybara@latest
   copybara skill check || copybara skill install
   ```

Before claiming or editing any file, read the repository-tracked skills under `.agents/skills/` (`ledger`, `copybara`, `vanguard-spec`, `agent-giveup-audit`, `bug-taxonomy`, `artex-pentest`, `security-bug-taxonomy`, `repo-hygiene-audit`), install the repository hooks (`git config core.hooksPath scripts/hooks`), and inspect the active work items and dependency graph.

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
