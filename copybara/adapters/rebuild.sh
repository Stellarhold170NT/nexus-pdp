#!/usr/bin/env bash
# rebuild.sh — checkpoint adapter for the rebuild instance (crates/ workspace, edge-pdp).
# Invocation: rebuild.sh <corpus-file> (the corpus path is the LAST argument; see copybara/adapters/README.md).
# Env: REBUILD_URL (default http://127.0.0.1:7000, EDGE_PUBLIC_PORT) and REBUILD_BEARER
#      (bearer token supplied at run time only, never stored in the repository).
# Output: exactly one JSON object {"steps":[...]} on stdout, shape-only pieces (_common.sh).
set -uo pipefail
ADAPTER_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=_common.sh
. "$ADAPTER_HERE/_common.sh"
adapter_main rebuild "$@"
