# AGENTS.md

Nexus PDP is a policy decision point exposing AuthZen-compatible authorization APIs with offline-first sync and NATS-backed distribution. This file is the operating contract for anyone (human or automated worker) changing this repository.

Normative contracts live under `docs/`; freshness is enforced by the `.vanguard/` store (`vanguard check`), and file-change rules are defined per-path in the store.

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
