# _common.sh — shared core for the two checkpoint adapters (golden.sh, rebuild.sh).
# Contract: copybara/adapters/README.md
# - The compare runner appends the corpus file path as the LAST argument.
# - stdout: exactly one JSON object, copybara wire format
#   {"steps":[{"name":"...","pieces":{...}}]}.
# - Pieces are shape-only strings: no raw request/response bodies, no tokens, no keys.
# - Base URL and bearer token come from the environment at run time and are
#   never stored in this repository. On failure the adapter prints one
#   controlled {"error":{...}} JSON object and exits 1 (it never crashes).

adapter_emit_error() {
  # $1 = machine-readable kind, $2 = short detail (no payload content)
  printf '{"error":{"kind":"%s","detail":"%s"}}\n' "$1" "$2"
}

adapter_main() {
  local stage="$1"
  if [ "$#" -lt 1 ]; then
    adapter_emit_error "bad-invocation" "expected corpus file path as last argument"
    return 2
  fi
  local input_path="${!#}"
  if [ -z "$input_path" ] || [ ! -f "$input_path" ]; then
    adapter_emit_error "corpus-file-not-found" "${input_path:-<empty>}"
    return 2
  fi

  ADAPTER_STAGE="$stage" ADAPTER_INPUT_PATH="$input_path" python3 - <<'PY'
import hashlib
import json
import os
import sys
import urllib.error
import urllib.request
from urllib.parse import urlparse


def emit(obj, code):
    sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
    sys.exit(code)


def fail(kind, detail):
    emit({"error": {"kind": kind, "detail": detail}}, 1)


stage = os.environ["ADAPTER_STAGE"]
input_path = os.environ["ADAPTER_INPUT_PATH"]

url_env = "GOLDEN_URL" if stage == "golden" else "REBUILD_URL"
tok_env = "GOLDEN_BEARER" if stage == "golden" else "REBUILD_BEARER"
default_url = "http://127.0.0.1:17000" if stage == "golden" else "http://127.0.0.1:7000"
base_url = os.environ.get(url_env) or default_url
token = os.environ.get(tok_env) or ""

try:
    with open(input_path, encoding="utf-8") as fh:
        corpus = json.load(fh)
except Exception as exc:
    fail("corpus-unreadable", type(exc).__name__)

method = str(corpus.get("method", "")).upper()
path = str(corpus.get("path", ""))
header_names = corpus.get("header_names") or []
body = corpus.get("body")

if isinstance(body, dict):
    body_keys = ",".join(sorted(body.keys()))
elif body is None:
    body_keys = ""
else:
    body_keys = "<non-json>"

headers = {}
if "Authorization" in header_names and token:
    headers["Authorization"] = "Bearer " + token
if "Content-Type" in header_names:
    headers["Content-Type"] = "application/json"

data = None
if isinstance(body, (dict, list)):
    data = json.dumps(body).encode("utf-8")
elif isinstance(body, str):
    data = body.encode("utf-8")

req = urllib.request.Request(
    base_url.rstrip("/") + path, data=data, headers=headers, method=method
)

status = None
resp_header_names = []
resp_body = b""
try:
    # ProxyHandler({}) keeps loopback runs deterministic regardless of env proxies.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=10) as resp:
        status = str(resp.status)
        resp_header_names = sorted({k for k, _ in resp.getheaders()})
        resp_body = resp.read()
except urllib.error.HTTPError as exc:
    status = str(exc.code)
    resp_header_names = sorted({k for k, _ in exc.headers.items()})
    resp_body = exc.read()
except urllib.error.URLError:
    origin = urlparse(base_url)
    fail("instance-unreachable", origin.scheme + "://" + origin.netloc)
except Exception as exc:
    fail("adapter-request-failed", type(exc).__name__)

decision = "n/a"
try:
    resp_json = json.loads(resp_body.decode("utf-8"))
    if isinstance(resp_json, dict) and "decision" in resp_json:
        decision = str(resp_json["decision"])
except Exception:
    pass

normalized_body = resp_body
if path.startswith("/.well-known/"):
    origin = urlparse(base_url)
    normalized_body = resp_body.replace(
        (origin.scheme + "://" + origin.netloc).encode("utf-8"),
        b"BASE_URL_PLACEHOLDER",
    )
body_sha16 = hashlib.sha256(normalized_body).hexdigest()[:16]

emit(
    {
        "steps": [
            {
                "name": "parse",
                "pieces": {"method": method, "path": path, "body_keys": body_keys},
            },
            {"name": "authorize", "pieces": {"decision": decision}},
            {
                "name": "serialize",
                "pieces": {
                    "status": status,
                    "header_names": ",".join(resp_header_names),
                    "body_sha16": body_sha16,
                },
            },
        ]
    },
    0,
)
PY
}
