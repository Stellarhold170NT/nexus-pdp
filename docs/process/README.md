---
id: process-readme
schema: document
watches:
  paths:
    - ".vanguard/vanguard.yaml"
    - "scripts/hooks/pre-push"
  review_after: 90d
---

# PROCESS LIBRARY

This directory is the home of the repository's operating processes and
plans. The product lives in the crates; the way the product is built,
reviewed, and kept healthy lives here — as ordinary tracked files, so a
process change is an ordinary traceable commit. Read together, these
documents are a complete manual: an operator or a new agent should be
able to run, recover, and improve the whole development loop from this
directory alone.

## Index

| Document | Governs |
| --- | --- |
| [LOOP-ENGINEERING.md](./LOOP-ENGINEERING.md) | The development loop's design: roles, work branches, the review gate, coordination, stop triggers — mapped to the nine principles of loop engineering |
| [HARNESS-RUNBOOK.md](./HARNESS-RUNBOOK.md) | The operating manual: runtime map, seat lifecycle, message protocol, the coordination sweep, gate inventory, recovery procedures, and the meta-loop for improving the harness itself |
| [EXECUTION-PLAN.md](./EXECUTION-PLAN.md) | Multi-squad delivery plan for this repository: role topology, `owned_paths` partition, `blocked_by` dependency graph (`S1`–`S7`, including QA, pentest, and anti-sloppiness squads), and anti-drift rules |

## Verification scope

For routine integration, follow HARNESS-RUNBOOK.md. The storage-preflight binding checks S3 prerequisites. The copybara-coverage
binding is invoked explicitly for stage acceptance. See EXECUTION-PLAN.md
for prerequisites and ../COPYBARA-PLAN.md for evidence requirements.

## Planned additions

New documents are added as the processes they describe stabilise; each
becomes part of the attestation gate on arrival:

- `DECISION-LOG.md` — how architectural decisions are recorded, verdicts
  stored, and superseded entries retired.
- `SEAT-ONBOARDING.md` — the contract a new implementation seat signs:
  scope table entry, worktree, lease renewal, review etiquette.
- `PLAN-TEMPLATE.md` — the skeleton for plan documents (goal, DoD,
  evidence, rollback) so plans and processes stay uniform.

## Rules for a document here

1. Frontmatter declares an `id` and the `watches` paths — the code or
   config this document describes. A document that watches nothing cannot
   be attested, and a document may not watch another document; watch the
   thing it governs, not its neighbours.
2. When a watched path changes, the document goes stale and must be
   re-attested before it is trusted again (the freshness gate is
   blocking in CI).
3. Public vocabulary only: roles are described by function; internal
   shorthand, seat names and command syntax stay out of tracked files.
4. Every commit carries the work-item trailer, like every other change.
