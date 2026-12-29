#!/usr/bin/env bash
set -euo pipefail

# Conformance suite for Nexus PDP (S5): runs real-OPA and real-NATS integration
# tests alongside storage, authz, query, sync, and forward-proxy contract tests.
export CARGO_PROFILE_DEV_DEBUG="${CARGO_PROFILE_DEV_DEBUG:-0}"
export CARGO_PROFILE_TEST_DEBUG="${CARGO_PROFILE_TEST_DEBUG:-0}"
export CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}"

if [ -z "${NEXUS_TEST_OPA_BIN:-}" ] && [ -x /lab/vendor/opa-permit-0.8.12 ]; then
  export NEXUS_TEST_OPA_BIN=/lab/vendor/opa-permit-0.8.12
fi
if [ -z "${NEXUS_TEST_NATS_BIN:-}" ] && command -v nats-server >/dev/null 2>&1; then
  export NEXUS_TEST_NATS_BIN="$(command -v nats-server)"
fi

echo "=== conformance: edge-authz (unit + opa_isolation + vendor_opa) ==="
cargo test --locked -p edge-authz

echo "=== conformance: edge-forward (SSRF/escape + proxy shaping) ==="
cargo test --locked -p edge-forward

echo "=== conformance: edge-query (unit + vendor_opa graph parity) ==="
cargo test --locked -p edge-query

echo "=== conformance: edge-pdp (boot_persistence + storage_live + real_policy) ==="
cargo test --locked -p edge-pdp --test boot_persistence
cargo test --locked -p edge-pdp --test storage_live
cargo test --locked -p edge-pdp --test real_policy

echo "conformance suite passed"
