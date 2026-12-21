# Live adapter interface

Implement golden.sh for the reference and rebuild.sh for the candidate. Each receives one corpus path as its last argument. Run every action and probe against the assigned instance. Exit nonzero on transport, fixture or observation failure. Never read expected results as observations. Emit exactly one JSON object on stdout with steps, an ordered list of objects with name and pieces. No raw payloads, credentials or private identifiers.

Use one step per observable phase. Each pieces map has string values for status, header_names (canonical sorted names), content_type and body_sha16 (first 16 lowercase hex digits of SHA-256 over canonical response bytes). For successful responses add all fields in coverage.json. For multi-phase cases also include ready and state_sha16 from an external read-back. Encode meaningful absence explicitly, for example absent. Preserve ordered decisions, semantic headers and timing boundaries. Include more fields in the manifest before asserting additional claims. Record normalization rules and their tests. Unknown, missing, duplicate or reordered phases and undeclared pieces fail.

Capture each live adapter independently. The compare step consumes the validated snapshots from this same run, without repeating side effects. The reviewer must inspect instance provenance and fixture isolation.
- Invocation: the compare runner appends the corpus file path as the last argument (`copybara/lib/compare.js` spawns `argv[0] argv[1..] <inputPath>`).
- Output: exactly one JSON object on stdout, copybara wire format: `{"steps":[{"name":"...","pieces":{...}}]}`.
- Pieces are strings and shape-only: status code, header names, top-level body keys, 16-hex body fingerprint. Never print raw bodies, tokens, or keys.

## Steps

1. `parse`: pieces `method`, `path`, `body_keys`.
2. `authorize`: pieces `decision` (allow, deny, abac-deny).
3. `serialize`: pieces `status`, `header_names`, `body_sha16`.

## Well-known origin normalization

`/.well-known/*` response bodies embed the instance origin (e.g. `policy_decision_point`), which differs per instance only by its address (one side boots on port 17000, the other on 7000). Before hashing `body_sha16`, the adapter rewrites the origin it actually called (`<scheme>://<netloc>` of its base URL) to the neutral string `BASE_URL_PLACEHOLDER`. Both sides apply the same rule, so equivalent content yields identical fingerprints; every other endpoint keeps the raw-body hash.

## The two adapters

- `golden.sh` — runs the recorded request against the reference instance; boot recipe in `docs/IMAGE-FOOTPRINT.md`.
- `rebuild.sh` — runs the same request against the rebuild instance.

## Run

Run the compare command from `docs/COPYBARA-PLAN.md` § Verify workflow, step 3; keep the build label fresh on every rerun.

