# Adapters

Contract for the differential adapters. Implementation owner: writer-test (R-NX11).

## Interface

- Invocation: the compare runner appends the corpus file path as the last argument (`copybara/lib/compare.js` spawns `argv[0] argv[1..] <inputPath>`).
- Output: exactly one JSON object on stdout, copybara wire format: `{"steps":[{"name":"...","pieces":{...}}]}`.
- Pieces are strings and shape-only: status code, header names, top-level body keys, 16-hex body fingerprint. Never print raw bodies, tokens, or keys.

## Steps

1. `parse`: pieces `method`, `path`, `body_keys`.
2. `authorize`: pieces `decision` (allow, deny, abac-deny).
3. `serialize`: pieces `status`, `header_names`, `body_sha16`.

## The two adapters

- `golden.sh` — runs the recorded request against the reference instance; boot recipe in `docs/IMAGE-FOOTPRINT.md` (R-NX2).
- `rebuild.sh` — runs the same request against the rebuild instance.

## Run

```sh
copybara compare \
  --old-cmd "copybara/adapters/golden.sh" \
  --new-cmd "copybara/adapters/rebuild.sh" \
  --corpus copybara/corpus \
  --out .copybara/records.jsonl \
  --build b1
```
