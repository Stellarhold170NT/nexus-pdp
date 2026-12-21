#!/usr/bin/env bash
set -euo pipefail
python3 -B copybara/test_verify.py
vanguard check copybara-plan --strict --run-bindings
vanguard check --strict
cargo test --workspace --locked
# The implementation team provides this live suite, with a nonzero test count.
test -s tests/conformance.sh
bash tests/conformance.sh
python3 -B copybara/verify.py verify
