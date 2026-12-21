#!/usr/bin/env bash
set -euo pipefail
python3 -B copybara/test_verify.py
python3 -B copybara/test_storage_gate.py
vanguard check execution-plan --strict --run-bindings
python3 -B copybara/storage_gate.py verify
vanguard check copybara-plan --strict --run-bindings
vanguard check --strict
cargo test --workspace --locked
# The implementation team provides this live suite, with a nonzero test count.
test -s tests/conformance.sh
bash tests/conformance.sh
python3 -B copybara/verify.py verify
