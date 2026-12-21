# Adapters

Contract for the differential adapters. Implementation owner: the differential testing implementer.

## Interface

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
