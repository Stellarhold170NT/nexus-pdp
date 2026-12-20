---
name: copybara
description: Verification-first migration harness orchestrated by vanguard-spec. Use when migrating code across languages or frameworks, extracting a module into an independent repo or package, or porting logic from a reference repo while proving behavioral parity via checkpoints, shape-only fingerprints, three nested feedback loops, and vanguard-managed state.
---

# copybara

## What it is

Copybara separates deterministic verification from agent judgment. Source code and repository files form the harness (`copybara` CLI); `vanguard-spec` manages the migration plan, module contracts, state schemas, staleness checks, and human attestation lock.

## Roles

- **Human**: defines correctness and oracle, approves intentional divergences, reviews PRs at the inner/outer seam, promotes review rules, and runs `vanguard observe`.
- **Copybara CLI**: runs checkpoint adapters (`compare`), groups shape-only diffs by fingerprint and tracks build match rates (`triage`), assembles context and dispatches workers (`dispatch`), records review memory (`memory`), and gates cutover (`gate`, `merge-check`).
- **Vanguard CLI**: validates `.vanguard/schemas/`, detects stale specs (`vanguard check`), and records commit-anchored human attestations (`vanguard observe`).
- **Agent**: inspects oracle and target code for one fingerprint, authors a synthetic reproducer, fixes the target, writes a regression test, and opens a PR.

## Workflow

1. **Scope and plan**: fill `.vanguard/docs/design/migration-plan.md` (bound by `migration-plan.schema.json`) with mode (A rewrite, B extract, C port), oracle, pipeline checkpoints, success criteria, and rollback plan.
2. **Audit tests**: count assertions before porting and move checks to language-independent boundaries (CLI, HTTP, file I/O).
3. **Build checkpoint adapters**: implement `<old-cmd>` and `<new-cmd>` printing `{"steps":[{"name":...,"pieces":{...}}]}` to stdout. Execute nondeterministic calls once and replay; mock side effects.
4. **Baseline parity**: run `copybara compare` then `copybara triage ingest`. Inspect `.vanguard/docs/state/fingerprints.yaml` and `.vanguard/docs/state/builds.yaml`.
5. **Inner loop**: run `copybara dispatch --inner-check "<cmd>"` (dry-run by default; pass `--execute` to invoke `--runner`). Fix one fingerprint per PR.
6. **Outer loop**: after PR review and merge, re-run `copybara compare` with a new `--build` label and `copybara triage ingest`. Mark consistently absent fingerprints `resolved`; any recurrence automatically flips to `reopened`.
7. **Memory loop**: on every rejected fix, run `copybara memory add`, scan the codebase for sibling occurrences, and promote the rule into `AGENTS.md` and CI tests.
8. **Cutover gate**: run `copybara gate --min-rate <target>` and `vanguard check --format json`. Cut over traffic in stages and retain the oracle for one release cycle.

## Guardrails

- Never run `vanguard observe` or hand-edit `.vanguard/vanguard.lock`.
- Never weaken assertions or hardcode corpus outputs.
- Never inspect raw production customer data; rely on shape-only diff records and synthetic reproducers.
- Never report parity as proven without a representative corpus or oracle run; state explicitly what ran and what did not.

## Quick reference

```sh
copybara init --target ../real-repo --mode A
copybara compare --old-cmd "<old>" --new-cmd "<new>" --corpus <dir> --build b1
copybara triage ingest .copybara/records.jsonl
copybara triage status
copybara dispatch --inner-check "<fast-cmd>"
copybara memory add --title "..." --decision "..." --reason "..." --correct "..." --fp <fp>
copybara gate --min-rate 0.99
copybara verify-diff
copybara autopilot --old-cmd "<old>" --new-cmd "<new>" --corpus <dir> --holdout-corpus <dir>
copybara merge-check --source legacy/ --target next/
vanguard check --format json
```
