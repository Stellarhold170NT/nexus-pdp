#!/usr/bin/env bash
# golden.sh — checkpoint adapter for the reference instance (docs/IMAGE-FOOTPRINT.md).
# Invocation: golden.sh <corpus-file> (the corpus path is the LAST argument; see copybara/adapters/README.md).
# Env: GOLDEN_URL (default http://127.0.0.1:17000, the documented host mapping of the
#      reference container's public port 7000) and GOLDEN_BEARER (bearer token supplied
#      at run time only, never stored in the repository).
# Output: exactly one JSON object {"steps":[...]} on stdout, shape-only pieces (_common.sh).
set -uo pipefail
ADAPTER_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=_common.sh
. "$ADAPTER_HERE/_common.sh"
adapter_main golden "$@"
