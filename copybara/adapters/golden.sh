#!/usr/bin/env bash
# golden.sh — checkpoint adapter for the reference instance (docs/IMAGE-FOOTPRINT.md).
# Invocation: golden.sh <corpus-file> (the corpus path is the LAST argument; see copybara/adapters/README.md).
# Env: GOLDEN_URL (default http://127.0.0.1:17000, the documented host mapping of the
#      reference container's public port 7000) and GOLDEN_BEARER (bearer token supplied
#      at run time only, never stored in the repository).
# Output: exactly one JSON object {"steps":[{"name":"...","pieces":{...}}]} on stdout,
# shape-only pieces. One step per observable phase; every step carries the base
# pieces (status, header_names, content_type, body_sha16); successful steps on rows
# that declare fields add decision / decisions_sha16 / stale_seconds; multi-phase
# cases add ready and state_sha16 from an external /ready read-back. On transport,
# fixture or observation failure the adapter prints one controlled {"error":{...}}
# JSON object and exits nonzero (it never crashes and never fabricates output).
set -uo pipefail
ADAPTER_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ "$#" -lt 1 ] || [ -z "${!#}" ] || [ ! -f "${!#}" ]; then
  printf '{"error":{"kind":"bad-invocation","detail":"expected corpus file path as last argument"}}\n'
  exit 2
fi
ADAPTER_STAGE="golden" ADAPTER_INPUT_PATH="${!#}" ADAPTER_HERE="$ADAPTER_HERE" python3 - <<'PY'
import hashlib
import json
import os
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

STAGE = os.environ["ADAPTER_STAGE"]
INPUT_PATH = os.environ["ADAPTER_INPUT_PATH"]
HERE = Path(os.environ["ADAPTER_HERE"])
URL_ENV = "GOLDEN_URL" if STAGE == "golden" else "REBUILD_URL"
TOK_ENV = "GOLDEN_BEARER" if STAGE == "golden" else "REBUILD_BEARER"
DEFAULT_URL = "http://127.0.0.1:17000" if STAGE == "golden" else "http://127.0.0.1:7000"


def emit(obj, code):
    sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
    sys.exit(code)


def fail(kind, detail):
    emit({"error": {"kind": kind, "detail": detail}}, 1)


# Corpus stem -> (coverage row, scenario). The corpus numbering predates the
# matrix renumbering, so the stem number is not the row number; this table
# mirrors the corpus provenance recorded in the corpus commit subjects
# (git log --format=%s -- copybara/corpus).
CASE_MAP = {
    "001-allowed": ("1", "allow"),
    "002-allowed-bulk": ("2", "mixed"),
    "003-user-permissions": ("3", "populated"),
    "004-authorized-users": ("4", "populated"),
    "005-user-tenants": ("5", "populated"),
    "006-allowed-all-tenants": ("6", "absence"),
    "007-allowed-url": ("7", "absence"),
    "010-err-missing-bearer": ("1", "missing-bearer"),
    "011-err-malformed-json": ("1", "malformed-json"),
    "012-err-unknown-route": ("1", "unknown-route"),
    "013-err-v1-body-allowed": ("8", "legacy-v1"),
    "014-well-known-authzen-configuration": ("9", "discovery"),
    "015-access-v1-evaluation": ("10", "allow"),
    "016-access-v1-evaluations": ("11", "mixed"),
    "017-access-v1-search-subject": ("12", "populated"),
    "018-access-v1-search-resource": ("13", "populated"),
    "019-access-v1-search-action": ("14", "populated"),
    "020-health": ("15", "health"),
    "021-healthy": ("15", "healthy"),
    "022-ready": ("16", "startup"),
    "023-allowed-abac-deny": ("17", "abac-deny"),
    "024-allowed-stale-header": ("18", "stale"),
    "025-offline-mode-allowed": ("19", "offline"),
    "026-trino-allowed": ("20", "route"),
    "027-sync": ("27", "sync"),
    "027-trino-row-filter": ("21", "route"),
    "028-trino-batch-column-masking": ("22", "route"),
    "029-local-cache": ("23", "absence"),
    "030-facts": ("24", "facts"),
    "031-facts-v2": ("24", "v2"),
    "032-cloud-route": ("25", "route"),
    "033-policy-updater-trigger": ("26", "policy"),
    "034-data-updater-trigger": ("26", "data"),
    "035-metrics-absence": ("28", "absence"),
    "036-allowed-cors": ("29", "cors"),
}


def opener():
    # ProxyHandler({}) keeps loopback runs deterministic regardless of env proxies.
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def perform(method, path, data, headers, timeout=10):
    req = urllib.request.Request(base_url.rstrip("/") + path, data=data, headers=headers, method=method)
    try:
        with opener().open(req, timeout=timeout) as resp:
            return str(resp.status), resp.getheaders(), resp.read()
    except urllib.error.HTTPError as exc:
        return str(exc.code), list(exc.headers.items()), exc.read()
    except urllib.error.URLError:
        origin = urlparse(base_url)
        fail("instance-unreachable", origin.scheme + "://" + origin.netloc)
    except Exception as exc:
        fail("adapter-request-failed", type(exc).__name__)


def header_value(headers, name):
    lowered = name.lower()
    for key, value in headers:
        if key.lower() == lowered:
            return value
    return None


def parse_json(raw):
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def stringify(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def sha16(raw):
    return hashlib.sha256(raw).hexdigest()[:16]


def self_check(steps):
    for step in steps:
        if set(step) != {"name", "pieces"} or not step["name"]:
            fail("observation-invalid", "step shape")
        for key, value in step["pieces"].items():
            if not isinstance(value, str) or not value.strip():
                fail("observation-invalid", key)
            if key.endswith("_sha16") and not re.fullmatch("[0-9a-f]{16}", value):
                fail("observation-invalid", key)
            if key == "ready" and value not in ("true", "false"):
                fail("observation-invalid", key)
            if key == "stale_seconds" and not re.fullmatch(r"absent|[0-9]+", value):
                fail("observation-invalid", key)


base_url = os.environ.get(URL_ENV) or DEFAULT_URL
token = os.environ.get(TOK_ENV) or ""

try:
    with open(INPUT_PATH, encoding="utf-8") as fh:
        case = json.load(fh)
except Exception as exc:
    fail("corpus-unreadable", type(exc).__name__)

stem = Path(INPUT_PATH).stem
if stem not in CASE_MAP:
    fail("case-not-mapped", stem)
row_key, scenario = CASE_MAP[stem]

try:
    with open(HERE.parent / "coverage.json", encoding="utf-8") as fh:
        entry = json.load(fh)[row_key]
except Exception as exc:
    fail("manifest-unreadable", type(exc).__name__)

method = str(case.get("method", "")).upper()
path = str(case.get("path", ""))
declared_headers = case.get("header_names") or []
body = case.get("body")

headers = {}
if "Authorization" in declared_headers and token:
    headers["Authorization"] = "Bearer " + token
if "Content-Type" in declared_headers:
    headers["Content-Type"] = "application/json"

data = None
if isinstance(body, (dict, list)):
    data = json.dumps(body).encode("utf-8")
elif isinstance(body, str):
    data = body.encode("utf-8")

expect = case.get("expect")
if isinstance(expect, list) and expect:
    phase_names = [str(item["name"]) for item in expect]
else:
    declared_phases = (entry.get("phases") or {}).get(scenario)
    phase_names = [str(name) for name in declared_phases] if declared_phases else ["request"]
extra_fields = set(entry.get("fields") or [])
multi_phase = len(phase_names) > 1

steps = []
for name in phase_names:
    status, resp_headers, resp_body = perform(method, path, data, headers)
    origin = urlparse(base_url)
    normalized = resp_body
    if path.startswith("/.well-known/"):
        normalized = resp_body.replace(
            (origin.scheme + "://" + origin.netloc).encode("utf-8"),
            b"BASE_URL_PLACEHOLDER",
        )
    content_type = header_value(resp_headers, "content-type")
    media_type = content_type.split(";")[0].strip() if content_type else "absent"
    pieces = {
        "status": status,
        "header_names": ",".join(sorted({key for key, _ in resp_headers})),
        "content_type": media_type or "absent",
        "body_sha16": sha16(normalized),
    }
    if int(status) < 400:
        resp_json = parse_json(resp_body)
        if "decision" in extra_fields:
            raw_decision = resp_json.get("decision")
            pieces["decision"] = stringify(raw_decision) if raw_decision is not None else "absent"
        if "decisions_sha16" in extra_fields:
            pieces["decisions_sha16"] = sha16(canonical(resp_json.get("decisions")))
        if "stale_seconds" in extra_fields:
            stale = header_value(resp_headers, "x-permit-stale-seconds")
            pieces["stale_seconds"] = stale.strip() if stale and re.fullmatch(r"[0-9]+", stale.strip()) else "absent"
    if multi_phase:
        read_status, _, read_body = perform("GET", "/ready", None, {}, timeout=3)
        read_json = parse_json(read_body) if read_status is not None else {}
        pieces["ready"] = "true" if read_status is not None and int(read_status) < 400 else "false"
        pieces["state_sha16"] = sha16(canonical({
            "ready": read_json.get("ready"),
            "state": read_json.get("state"),
        }))
    steps.append({"name": name, "pieces": pieces})

self_check(steps)
emit({"steps": steps}, 0)
PY
