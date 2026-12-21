---
id: loop-engineering
schema: document
watches:
  paths:
    - "scripts/hooks/**"
    - "scripts/check-purity.sh"
    - ".github/workflows/**"
  review_after: 60d
---

# LOOP ENGINEERING — the development loop this repo runs on

Development on this repository is driven by autonomous agents arranged in
separation-of-duties loops, coordinated through a work ledger (a small
message-and-item database with rooms, inboxes, work items and expiring
seats). This document is process-as-code: the loop's rules live in the repo
next to the code they govern, so improving the process is an ordinary,
traceable commit.

The design follows the nine principles of loop engineering
(https://jonathannen.com/principles-of-loop-engineering/). Each principle
below is mapped to the concrete mechanism that enforces it here.

## The cast, described by function

- **Implementation seats** — one per domain area of the tree. Each owns an
  isolated git worktree on its own branch, never `main`.
- **The review gate** — reviews a work branch in its own throwaway worktree,
  runs compile and tests, and issues a verdict: approve (merge) or
  change-request (return to the author). It never writes what it reviews.
- **The coordination role** — keeps the space healthy: relaunches dead
  sessions, merges only on an approving verdict, pushes, answers infra
  questions. It never edits product code.
- **The documentation attestation role** — runs the spec-staleness guard
  (`.vanguard/`): every design document declares which paths it describes
  and must be re-attested when those paths move.
- **The planning seat** — decomposes goals into work items with a
  definition-of-done and an evidence field; verdicts on closure.

## The loop, in one pass

1. The planning seat opens a work item (goal, DoD, evidence).
2. An implementation seat picks it up, works in its worktree, and commits
   to its branch — each commit carrying a work-item trailer.
3. On completion the seat posts a review request and marks the item done
   with real command output as evidence.
4. The review gate checks out the branch, compiles, tests, and posts a
   verdict. On approval the coordination role merges to `main` and pushes;
   on rejection the item returns to the seat with the failure text.
5. CI (`.github/workflows/ci.yml`) checks integration on push. The reviewer verifies coverage and live parity at their respective stages.

## Principle 1 — Backpressure

- One work item in flight per implementation seat; the coordination loop
  relaunches a seat only when its previous session has exited, so a seat
  cannot queue work for itself.
- Builds share one lock-guarded target directory: when a compile is
  running, a second build waits — the slow end tells the fast end to wait.
- The coordination sweep runs on a fixed cadence and applies at most one
  merge per verdict, so review capacity, not production, sets the rate.

## Principle 2 — Avoid cycles

- Every tracked path has exactly one writing owner (the per-seat scope
  table); two seats never edit the same file, so the write graph is a DAG:
  implementation, then review, then coordination — never backwards.
- The coordination role's exclusions are explicit: it must not stage
  seat-owned paths or adopt a seat's unfinished work to fix a red gate.
  When a merge breaks `main`, the whole commit is reverted — nobody fixes
  forward inside someone else's ownership.
- Merge conflicts are the cycle detector: repeated conflicts between two
  branches mean the ownership line is drawn in the wrong place and the
  scope table changes.

## Principle 3 — Close the loop

- Every merge lands on `main` and CI runs integration checks on every push.
  Storage path changes also require the real store and binary checks.
  A failed stage check keeps the corresponding work item open. For integration,
  a red run pages the coordination sweep, which either fixes the
  space-facing cause itself or routes the content bug back through the
  ledger to a fix seat — never silent.
- Behaviour parity is checked against a golden-response corpus, so shipped
  endpoints are measured against the reference, not just compiled.
- Review verdicts are stored as ledger decisions — the reason a change
  merged (or bounced) is queryable later.

## Principle 4 — Give loops a purpose

- One work item, one purpose, one seat. Cross-cutting concerns (hardening,
  performance, test differentials) are separate items for separate seats,
  not tags on the end of a feature item.
- Documentation attestation is its own loop with its own measure — a
  freshness timestamp per document — and it reads only what changed in the
  watched paths, so it has no stake in any feature.

## Principle 5 — The codebase is the harness

- The harness lives here: push gates in `scripts/hooks/pre-push`
  (secrets, trace trailers, vocabulary), the vocabulary gate in
  `scripts/check-purity.sh`, CI in `.github/workflows/`, and process
  documents in `docs/process/` — all ordinary tracked files.
- Every incident ends with a lesson, and lessons that generalise become
  changes to these files (a hook rule, a CI gate, a paragraph here). A bug
  fix fixes one bug; a harness fix fixes every future change.
- Harness commits are traceable like any other: trailer, gates, push.

## Principle 6 — A loop has to be able to subtract

- Breakage on `main` is answered by reverting the whole commit — the loop
  removes rather than patches.
- Gates and hooks are deleted when they stop earning their keep; the trace
  gate, for example, bounds its scan to the commits a push actually adds
  rather than scanning history forever.
- Stale artefacts are garbage-collected (the attestation store prunes lock
  entries whose documents no longer exist).

## Principle 7 — Slow feedback makes a loop unstable

- Feedback is ordered fastest-first: a seat builds and tests in its own
  worktree before requesting review; the review gate is the second, still
  private, check; CI on `main` is the last, public one. By the time a
  change reaches `main` it has already passed two local gates.
- The coordination sweep runs every fifteen minutes, so a dead session or
  a stalled verdict is noticed within one sweep, not after a workday.
- A seat whose build times out re-runs incrementally — each round resumes
  a warm cache, so slow feedback degrades to slower progress, never to a
  reset loop.

## Principle 8 — The loop cannot rewrite its own instructions

- Implementation seats may not edit CI workflows or gate scripts; they
  report suspected gate bugs as questions through the ledger.
- The review gate reviews work it did not author and issues verdicts it
  cannot apply (merging is the coordination role's move).
- Instruction changes are their own commits by the coordination role —
  visibly separate from the work they govern.

## Principle 9 — Stop triggers and a kill switch

- A `STOP` sentinel checked by the coordination loop halts relaunching;
  the loop also refuses to start twice (single-instance guard).
- Seats expire: every seat holds a TTL-bounded lease it must renew; an
  unrenewed lease ends the seat quietly instead of leaving a ghost.
- Numeric stop triggers: a stalled item older than forty-five minutes gets
  a nudge message; a session that dies twice within minutes is not
  relaunched until its log has been read (crash-loops are not progress).
- `main` must stay deployable: reverts are cheap and expected, and pushes
  run the secret scan first, so the worst case of any loop is a clean
  revert.

## Traceability contract

Every commit on a pushed branch carries a work-item trailer; the push gate
refuses commits without one (scoped to what the push adds). Secrets are
scanned on every push. The vocabulary gate keeps internal role names out
of tracked files so public artefacts read by function, not by team
shorthand. Together: anyone can reconstruct who did what, reviewed by
whom, and why it merged — from the repo alone.
