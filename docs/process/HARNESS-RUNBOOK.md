---
id: harness-runbook
schema: document
watches:
  paths:
    - "scripts/hooks/**"
    - "scripts/check-purity.sh"
    - ".github/workflows/**"
    - ".vanguard/vanguard.yaml"
  review_after: 60d
---

# HARNESS RUNBOOK — how to operate and improve the loop

Where LOOP-ENGINEERING.md records the *why* (the nine principles and their
mapping), this runbook records the *how* at operating depth: every moving
part, its knobs, its failure mode, and its recovery. It exists so the
harness can be picked up, run, and improved by reading the repository
alone — the codebase is the harness, and this file is its manual.

## Runtime map

- **Repository checkouts**: one shared checkout (kept clean — it is the
  coordination role's working tree and the surface the freshness gate
  inspects) plus one worktree per implementation seat and one for the
  review gate, each on its own work branch. Shared checkout hygiene is a
  hard rule: dirty files there block attestation.
- **Build cache**: one shared target directory guarded by a build lock, so
  concurrent compiles queue instead of clobbering. Seats may opt into an
  isolated target directory when a build needs exclusivity.
- **The work ledger**: a small database holding rooms (message boards per
  role), work items (goal, status, evidence), and seat leases. Every
  ledger call is bounded by a short timeout; a hung call is killed and
  retried, never waited on forever.
- **The coordination loop**: a single-instance background process (it
  refuses to start while another copy lives) that renews its own lease,
  relaunches dead seats, watches for review requests, applies merge
  verdicts, and prunes hung subprocesses. A sentinel file named `STOP`
  halts it cleanly on the next pass.

## Seat lifecycle

1. **Spawn**: a seat is launched in its worktree with its role prompt, a
   model identifier, and an isolated environment (git identity, build
   target). The role prompt travels with the seat, not with the machine.
2. **Lease**: on start the seat joins with a TTL and must renew before it
   expires. An unrenewed lease ends the seat — expiry, not a ghost, is the
   failure mode.
3. **State migration**: before a seat is relaunched, its uncommitted work
   is moved from the old location into its worktree — tracked files are
   restored, untracked files are moved — so a new session resumes rather
   than restarts. Migration only runs when the seat's previous session
   has fully exited, child processes included.
4. **Exit**: a seat ends its turn by posting evidence and a review
   request. A seat that dies without posting is relaunched; one that dies
   twice in minutes is left dead until its log has been read.

## Message and item protocol

- Message kinds: decisions (verdicts, directives), questions (gate bugs,
  blockers), review requests, status notes.
- Every work item closes with evidence = the real command and its real
  output. A claim without a command is not evidence.
- A stalled item older than forty-five minutes earns a nudge message; a
  review request waits on the review gate, never on the author.
- Items are updated in the same breath as the work they describe — commit
  and item update are one motion, not two.

## The coordination sweep (fixed cadence)

1. Liveness: which seats run, which are dead; revive the dead after
   reading their logs.
2. Tree hygiene: the shared checkout must be clean; stranded work moves
   to its owner's worktree.
3. Secret scan: must pass on the whole tree.
4. CI state: a red run is triaged — space-facing causes are fixed by the
   coordination role and pushed; content causes are routed back to a seat
   through the ledger.
5. Inboxes: stalled items get nudges; unanswered review requests get
   reminders.
6. Attestation: stale documents are queued for re-observation; a moved
   lock is committed.
7. Backups: the ledger database is exported and pushed to its private
   backup repository.
8. Notes: anything generalisable is written into this directory.

## Gate inventory

| Gate | Where it lives | Refuses |
| --- | --- | --- |
| G1 secrets | push hook + CI | any leaked credential (fail-closed scan) |
| G2/G5 hygiene | push hook + CI | forbidden internal-process paths (`.ledger`, `logs/`, `*.log`, `*.out`) |
| G3 freshness | push hook (`main` only) + CI (blocking) | a stale or unattested document under `docs/` (feature branches batch commits and attest once on merge to `main`) |
| G4 trace | push hook + CI | a pushed commit without the work-item trailer |
| G6 vocabulary | push hook + CI, one shared script | internal role shorthand in tracked files outside `.agents/skills/` |
| Build & lint | push hook (`cargo check` + `clippy --lib --bins -- -D clippy::unwrap_used`) + CI (adds `cargo test`) | compile errors, denied clippy lints (e.g. `unwrap_used`), and failing tests |

Single-source rule: a gate's logic lives in exactly one file. The push
hook and CI both invoke the same script; nobody maintains a second copy.

## Recovery procedures

- **Red `main` after a merge**: revert the whole commit. Never patch
  forward inside another role's ownership; the reverted branch returns to
  its author with the failure text.
- **Red G3** — Inspect drift with `vanguard check --strict --show-drift`.
  Review and commit any document fixes. Obtain explicit approval for each
  observation before running `vanguard observe <doc-id>`. Commit the generated
  lock and check freshness again.
- **S3 storage failure** — Run `python -B copybara/storage_gate.py preflight`
  for the runtime dependency graph and test target. Then run `python -B copybara/storage_gate.py verify`
  on Linux. Review the live step on the S3 dispatch even if an earlier push skipped it.
- **S4 coverage failure** — Inspect binding stderr in the JSON result.
  Bit 16 means a binding failed. Bit 18 includes stale documents as well.
  Resolve missing evidence and rerun the S4 dispatch per ../COPYBARA-PLAN.md.
  Attestation alone cannot satisfy the coverage check.
- **Dead coordination loop**: check for a stray `STOP` sentinel, read the
  loop log (a silent crash is usually a missing import or a swallowed
  stderr), fix, remove the sentinel, restart. Verify the fix by calling
  the changed function directly — a syntax check does not catch runtime
  errors.
- **Dirty shared checkout with live seats**: never migrate over a live
  session. Kill the session first, children included, then migrate.

## How to improve the harness (the meta-loop)

The harness is improved the same way the product is: through reviewed,
traceable commits.

1. **Incident**: something went wrong or was slower than it needed to be.
2. **Lesson**: write down what happened in one paragraph — the failure,
   the fix, the reusable shape. Keep the working note outside the repo if
   it cannot pass the vocabulary gate.
3. **Generalise**: if the lesson fixes a *class* of problems, not an
   instance, it belongs here. A bug fix fixes one bug; a harness fix
   fixes every change after it.
4. **Edit**: change the smallest harness file that fixes the class — a
   hook rule, a CI step, a paragraph in this directory.
5. **Evidence**: the commit message states the class and the incident
   that motivated it; the trailer ties it to a work item.
6. **Sunset**: every gate and rule states when it should be deleted.
   Each model or tool change moves the mistakes around; a hook that was
   essential last quarter is noise this quarter. Deleting a gate that no
   longer earns its keep is a first-class improvement.

## Bar for harness changes

- Fixes a class, carries evidence, is traceable, and is deletable.
- Does not create a second source of truth for a gate.
- Does not widen any role's write scope.
- Passes every gate it enforces (the harness obeys its own rules).
