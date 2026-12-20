---
name: ledger
description: Event-sourced SQLite work ledger for coordinating multi-agent workflows. Use when multiple agents or workflow nodes share a structured task list requiring idempotent writes, optimistic concurrency (`expected_version`), typed custom columns (`ext`), node-level permissions, and deterministic event replay.
---

# ledger

## What it is

Ledger replaces ad-hoc markdown task lists with a 10-table event-sourced SQLite store (`ledger`, `ledger_grant`, `ledger_seat`, `ledger_column`, `ledger_item`, `ledger_request`, `ledger_event`, `ledger_message`, `ledger_message_ack`, `ledger_close_vote`). Agents interact through **7 CLI command groups** (`room`, `seat`, `item`, `col`, `msg`, `watch`, `skill`). All mutations append immutable rows to `ledger_event` and `ledger_request`.

## Roles and Room Modes

Choose one of three room modes when calling `ledger room create --room-mode <mode>`:

- **`orchestrator`**: 1 `leader` seat (infinite TTL, full grants) + N `worker` seats (bounded TTL, `update_scope = 'assigned'`, atomic self-claim).
- **`team`**: N equal `worker` (peer) seats (bounded TTL, `can_add_item = 1`, `can_add_column = 1`, broadcast `*`). Any peer can close once all active items are `done`.
- **`council` (Separation of Powers)**: No single god-seat. Defaults to 4 preset roles (`planner`, `auditor`, `steward`, `worker`) with `close_quorum: ["planner","auditor"]`, or accepts fully custom capability-based roles via `--roles <json>` and `--close-quorum <json>`.

### Customizing `council` Roles

Pass either count overrides on the default preset (`{"planner":1,"auditor":2,"steward":0,"worker":4}`) or custom role definitions using the 12 atomic capabilities (`add_item`, `add_column`, `owner_column`, `update_assigned`, `update_all`, `self_claim`, `note_any`, `reopen`, `unassign`, `release_worker`, `broadcast`, `close_vote`):

```sh
ledger room create --workflow wf_sec --run r1 --room-mode council \
  --roles '{
    "architect": {"max": 1, "ttl": "infinite", "caps": ["add_item", "add_column", "broadcast", "close_vote"]},
    "security":  {"max": 1, "ttl": "infinite", "caps": ["owner_column", "reopen", "note_any", "broadcast", "close_vote"]},
    "coder":     {"max": 4, "ttl": "bounded",  "caps": ["self_claim", "update_assigned"]}
  }' \
  --close-quorum '["architect", "security"]' \
  --columns-json '[{"key":"dod_evidence","label":"DoD","type":"text","description":"Verification command and output","required_for_done":true}]'
```

When an agent bootstraps a room on behalf of a human, always pre-seed `dod_evidence` (`required_for_done: true`) via `--columns-json` so quality gates exist before any worker joins.

## Workflow

1. **Read current state first**: run `ledger room read --ledger <id>` to inspect active columns, item codes, `version` numbers, and `required_for_done` columns before writing.
2. **Respect idempotency keys**: supply a deterministic `--key <idempotency_key>` per logical action and increment `--attempt` only on a new node execution attempt, never on a network retry of the same attempt.
3. **Pass `expected_version` on field edits**: every `ledger item update` that sets `status`, `ext`, `refs`, `title`, `description`, `assignee_node_id`, `position`, or `archive` must include the item's current `expected_version`. On `version_conflict`, re-read the item and retry with the new version.
4. **Provide required notes**: transitioning into `blocked` or `concern`, or reopening from `done` or `concern` back to `doing`, requires a non-empty `note` (<= 4,000 chars).
5. **Satisfy completion gates**: before transitioning an item to `done` or `concern`, populate every active custom column marked `required_for_done: true`.
6. **Use `--file` for long or UTF-8 payloads**: write JSON to a file (or pipe to `--file -`) instead of escaping long text or diacritics inside bash `--json '...'`.
7. **Resume & renew cleanly**: on restart, run `ledger room read`, `ledger msg inbox`, and `ledger seat list` before mutating so you do not duplicate columns or items. On tasks running longer than 20 minutes, call `ledger seat renew` periodically before committing `done`.
8. **Verify replay**: run `ledger room replay --ledger <id>` after workflow completion to confirm `ledger_event` reproduces `ledger_item` identically.

## Guardrails

- Never write undeclared keys into `ext`; declare the column via `ledger col add` first.
- Never combine `archive: true` with `set` fields in the same `ledger item update` call.
- Never read or mutate `.ledger/ledger.db` directly with ad-hoc SQLite scripts; use CLI commands (`ledger watch --until-items-done` replaces custom polling scripts).
- Never coerce or fabricate evidence `refs`; pass only real file paths, line numbers, or `http://`/`https://` URLs.

## Quick reference (7 groups)

```sh
# 1. room — lifecycle, snapshots, voting, export
ledger room init --db .ledger/ledger.db
ledger room create --workflow <wf> --run <run> --room-mode council \
  --columns-json '[{"key":"dod_evidence","label":"DoD","type":"text","description":"Verification output","required_for_done":true}]'
ledger room read --ledger <id>
ledger room vote --ledger <id> --secret <lsec_...> --vote approve|veto --reason "..."
ledger room close --ledger <id> [--secret <lsec_...>]
ledger room replay --ledger <id>
ledger room export --ledger <id> --format markdown|csv [--out ledger.md]

# 2. seat — leases, TTL, roster, append-only sweep, grants
ledger seat join --ledger <id> --node <node> --role planner|auditor|steward|worker --ttl 300
ledger seat renew --ledger <id> --secret <lsec_...> --ttl 300
ledger seat release --ledger <id> --secret <lsec_...> [--target <node>]
ledger seat list --ledger <id>
ledger seat sweep --ledger <id>
ledger seat grant --ledger <id> --node <node> [--can-add-item] [--update-scope assigned|all] [--can-add-column]

# 3. item — work items (get single item, or mutate via --json / --file <path|->)
ledger item get --ledger <id> --item <item_id|code> [--include-events]
ledger item add --ledger <id> --secret <lsec_...> --key <key> --json '<items_array>'
ledger item update --ledger <id> --secret <lsec_...> --key <key> --item <item_id> --json '<patch>'

# 4. col — typed custom columns
ledger col add --ledger <id> --secret <lsec_...> --key <key> --json '<col_obj>'
ledger col update --ledger <id> --secret <lsec_...> --key <key> --json '<patch>'

# 5. msg — append-only coordination mailbox
ledger msg send --ledger <id> --secret <lsec_...> --to <node|*> --kind info|question|conflict|decision --body "..."
ledger msg inbox --ledger <id> --secret <lsec_...> --since-seq 0
ledger msg ack --ledger <id> --secret <lsec_...> --ids <lm_1,lm_2>

# 6. watch — wake on new messages, items done, or ledger closed
ledger watch --ledger <id> --secret <lsec_...> --since-seq 0 --until-items-done '*' --once --timeout 300

# 7. skill — print, check, install, or sync agent skill from GitHub
ledger skill [--principles]
ledger skill check [--global]
ledger skill install [--global] [--agents auto|all|agents|claude|gemini]
ledger skill update [--global]
```
