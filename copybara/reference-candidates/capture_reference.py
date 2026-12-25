#!/usr/bin/env python3
"""Live reference capture harness (rebuilt for the 0.8.12 native run).

Drives every scenario in copybara/corpus through the live reference instance
and records request/response pairs plus shape-only wire checkpoints.

Run from the repository root:

  python3 copybara/reference-candidates/capture_reference.py <run-id> [--restart]

Credentials come from the environment (GOLDEN_BEARER, falling back to
PDP_API_KEY) and are never written to disk. Raw sanitized pairs land in
copybara/reference-candidates/<run-id>/, the wire summary in
/tmp/capture-<run-id>.json for aggregation into copybara/reference.json.

Piece recipes (docs/COPYBARA-PLAN.md capture protocol):
- status: response status code as a string.
- header_names: response header names, lowercased, sorted, deduplicated,
  comma-joined.
- content_type: response Content-Type media type without parameters, or
  "absent".
- body_sha16: sha256 over the response body, first 16 hex digits;
  /.well-known/* bodies are normalized by replacing the called origin with
  BASE_URL_PLACEHOLDER first, and any body that parses as a JSON object or
  array hashes its canonical JSON form (sorted keys, compact separators)
  because the 0.8.12 reference serializes decision context maps in
  non-deterministic key order; every other body keeps the raw bytes.
- decision: "allow" or "deny" from the response body's decision or allow
  key (boolean normalized), "absent" when the body carries neither.
- decisions_sha16: sha256 over the canonical JSON (sorted keys, compact) of
  the response decision values in response order, first 16 hex digits.
- stale_seconds: response X-Permit-Stale-Seconds header value when numeric,
  else "absent" (recorded only for requests declaring the header).
- ready / state_sha16: multi-phase rows read the health plane; ready is the
  stringified ready key and state_sha16 the first 16 hex digits of sha256
  over the canonical JSON of the ready/state pair.
"""
from __future__ import annotations

import hashlib
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
CORPUS = REPO / "copybara" / "corpus"
CANDIDATES = REPO / "copybara" / "reference-candidates"

BASE_URL = os.environ.get("GOLDEN_URL", "http://127.0.0.1:7000").rstrip("/")
HEALTH_URL = os.environ.get("HEALTH_URL", "http://127.0.0.1:7001").rstrip("/")
# Rootfs of the unpacked reference image; override with NX_REF_ROOTFS when
# the bundle is unpacked at another location.
REF_ROOTFS = os.environ.get("NX_REF_ROOTFS", "/opt/nxref/bundle/rootfs")
BEARER = os.environ.get("GOLDEN_BEARER") or os.environ.get("PDP_API_KEY") or ""
SECRETS = [s for s in (os.environ.get("GOLDEN_BEARER"), os.environ.get("PDP_API_KEY"),
                       os.environ.get("PERMIT_ENV_KEY")) if s]

# Multi-phase corpus cases: stem -> ordered step names (coverage.json phases).
MULTI_PHASE = {
    "016-startup": ["cold", "ready", "shutdown"],
    "019-offline": ["online", "offline_restart", "expired_record", "reconnected"],
    "027-sync": ["initial", "update", "gap", "replay", "recovered"],
}

# Row fields by request shape (coverage.json "fields"), applied to every file
# whose stimulus hits the row's route family.
ROUTE_FIELDS = [
    (lambda m, p, c: m == "POST" and p == "/allowed/bulk", ["decisions_sha16"]),
    (lambda m, p, c: m == "POST" and p == "/access/v1/evaluations", ["decisions_sha16"]),
    (lambda m, p, c: m == "POST" and p == "/allowed", ["decision"]),
    (lambda m, p, c: m == "POST" and p == "/access/v1/evaluation", ["decision"]),
]


def canonical(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def scrub(text: str) -> str:
    for secret in SECRETS:
        text = text.replace(secret, "<redacted>")
    return text


def http(method: str, url: str, body: bytes | None, headers: dict, timeout: float = 10.0):
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.getheaders()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()


def request_headers(case: dict) -> dict:
    declared = set(case.get("header_names") or [])
    headers = {}
    if "Authorization" in declared:
        if not BEARER:
            raise SystemExit("scenario needs a bearer token: set GOLDEN_BEARER")
        headers["Authorization"] = "Bearer " + BEARER
    if "Content-Type" in declared:
        headers["Content-Type"] = "application/json"
    if "X-Permit-Stale-Seconds" in declared:
        headers["X-Permit-Stale-Seconds"] = "120"
    if "Origin" in declared:
        headers["Origin"] = "https://synthetic.invalid"
        headers["Access-Control-Request-Method"] = "POST"
    return headers


def encode_body(case: dict) -> bytes | None:
    body = case.get("body")
    if isinstance(body, (dict, list)):
        return json.dumps(body).encode("utf-8")
    if isinstance(body, str):
        return body.encode("utf-8")
    return None


def pieces_for(case: dict, status: int, resp_headers: dict, resp_body: bytes) -> tuple[dict, dict]:
    """Wire pieces plus the extra raw-pair bookkeeping (decision values)."""
    path = str(case.get("path", ""))
    header_names = ",".join(sorted(set(resp_headers)))
    ctype = (resp_headers.get("content-type") or "absent").split(";")[0].strip() or "absent"
    normalized = resp_body
    if path.startswith("/.well-known/"):
        origin = urllib.parse.urlparse(BASE_URL)
        normalized = resp_body.replace(
            (origin.scheme + "://" + origin.netloc).encode(), b"BASE_URL_PLACEHOLDER")
    try:
        parsed = json.loads(normalized.decode("utf-8"))
    except Exception:
        parsed = None
    else:
        if isinstance(parsed, (dict, list)):
            # Narrowly scoped normalization: the 0.8.12 reference serializes
            # decision context maps in non-deterministic key order, so JSON
            # bodies hash their canonical form (sorted keys, compact).
            normalized = canonical(parsed).encode("utf-8")
    pieces = {
        "status": str(status),
        "header_names": header_names,
        "content_type": ctype,
        "body_sha16": hashlib.sha256(normalized).hexdigest()[:16],
    }
    decision_values = None
    if isinstance(parsed, dict):
        for key in ("decision", "allow"):
            if key in parsed:
                value = parsed[key]
                if isinstance(value, bool):
                    pieces["decision"] = "allow" if value else "deny"
                elif isinstance(value, str) and value in ("allow", "deny"):
                    pieces["decision"] = value
                break
        if path == "/allowed/bulk" and isinstance(parsed.get("allow"), list):
            decision_values = [
                item.get("allow") if isinstance(item, dict) else item
                for item in parsed["allow"]]
        if path == "/access/v1/evaluations" and isinstance(parsed.get("evaluations"), list):
            decision_values = [
                item.get("decision") if isinstance(item, dict) else item
                for item in parsed["evaluations"]]
        if "X-Permit-Stale-Seconds" in set(case.get("header_names") or []):
            raw = resp_headers.get("x-permit-stale-seconds", "")
            pieces["stale_seconds"] = raw if raw.isdigit() else "absent"
    if decision_values is not None:
        pieces["decisions_sha16"] = hashlib.sha256(
            canonical(decision_values).encode()).hexdigest()[:16]
    return pieces, decision_values


def health_readback() -> dict:
    status, _, body = http("GET", HEALTH_URL + "/health", None, {})
    if status != 200:
        raise SystemExit(f"health plane read-back failed: {status}")
    parsed = json.loads(body)
    return {"ready": parsed.get("ready"), "state": parsed.get("state")}


def state_pieces() -> dict:
    pair = health_readback()
    return {
        "ready": str(pair.get("ready")).lower(),
        "state_sha16": hashlib.sha256(canonical(pair).encode()).hexdigest()[:16],
    }


def relaunch_reference() -> subprocess.Popen:
    env = dict(os.environ)
    env.update({
        "SSL_CERT_FILE": f"{REF_ROOTFS}/etc/ssl/certs/ca-certificates.crt",
        "EDGE_DATA_DIR": "/tmp/refdata", "EDGE_DB_PATH": "/tmp/refdata/db",
        "EDGE_NATS_BIN": f"{REF_ROOTFS}/usr/local/bin/nats-server",
        "EDGE_OPA_BIN": f"{REF_ROOTFS}/usr/local/bin/opa",
        "EDGE_HEALTH_PORT": "7001", "EDGE_PUBLIC_PORT": "7000",
        "EDGE_LOG_FORMAT": "json",
    })
    log = open("/tmp/nx-ref-restart.log", "a")
    return subprocess.Popen(
        [f"{REF_ROOTFS}/usr/local/bin/edge-pdp", "run"],
        stdout=log, stderr=subprocess.STDOUT, env=env)


def wait_ready(deadline_s: float = 180.0) -> None:
    deadline = time.time() + deadline_s
    while time.time() < deadline:
        try:
            status, _, _ = http("GET", BASE_URL + "/ready", None, {}, timeout=1.0)
            if status == 200:
                return
        except Exception:
            pass
        time.sleep(0.1)
    raise SystemExit("reference instance never became reachable")


def reference_pid() -> int:
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if cmdline and cmdline[0].endswith(b"/edge-pdp") and b"run" in cmdline[1:]:
            return int(entry.name)
    raise SystemExit("no running edge-pdp process found")


def capture() -> dict:
    run_id = sys.argv[1] if len(sys.argv) > 1 else ""
    restart = "--restart" in sys.argv[2:]
    if not run_id or not all(c.isalnum() or c in "-_" for c in run_id):
        raise SystemExit("usage: capture_reference.py <run-id> [--restart]")
    out_dir = CANDIDATES / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in CORPUS.iterdir()
                   if p.suffix == ".json" and not p.is_symlink())
    if not files:
        raise SystemExit("corpus is empty")

    shutdown_record: dict | None = None
    if restart:
        pid = reference_pid()
        st, rh, rb = http("GET", BASE_URL + "/ready", None,
                          {"Authorization": "Bearer " + BEARER}, timeout=3.0)
        shutdown_record = {"status": st, "headers": rh, "body": rb}
        os.kill(pid, signal.SIGTERM)
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                os.kill(pid, 0)
                time.sleep(0.05)
            except ProcessLookupError:
                break
        proc = relaunch_reference()
        t0 = time.time()
        wait_ready()
        cold_after = time.time() - t0
        print(f"restart: pid {pid} -> {proc.pid}, port closed {cold_after:.1f}s")

    results: dict[str, dict] = {}
    for path in files:
        stem = path.stem
        case = json.loads(path.read_text(encoding="utf-8"))
        method, req_path = str(case["method"]).upper(), str(case["path"])
        headers = request_headers(case)
        body = encode_body(case)
        steps = []
        raw_extra = {}

        if stem == "016-startup" and restart and shutdown_record is not None:
            # cold: first reachable response after the relaunch
            st, rh, rb = http("GET", BASE_URL + req_path, None, headers)
            pieces, _ = pieces_for(case, st, rh, rb)
            pieces.update(state_pieces())
            steps.append({"name": "cold", "pieces": pieces})
            time.sleep(0.5)
            st, rh, rb = http("GET", BASE_URL + req_path, None, headers)
            pieces, _ = pieces_for(case, st, rh, rb)
            pieces.update(state_pieces())
            steps.append({"name": "ready", "pieces": pieces})
            sp, _ = pieces_for(case, shutdown_record["status"],
                               shutdown_record["headers"], shutdown_record["body"])
            sp.update(state_pieces())
            steps.append({"name": "shutdown", "pieces": sp})
        elif stem in MULTI_PHASE:
            names = MULTI_PHASE[stem]
            for idx, name in enumerate(names):
                st, rh, rb = http("GET", BASE_URL + req_path, None, headers)
                pieces, _ = pieces_for(case, st, rh, rb)
                pieces.update(state_pieces())
                steps.append({"name": name, "pieces": pieces})
                if idx < len(names) - 1:
                    time.sleep(0.2)
        else:
            st, rh, rb = http(method, BASE_URL + req_path, body, headers)
            pieces, decision_values = pieces_for(case, st, rh, rb)
            steps.append({"name": "request", "pieces": pieces})
            if decision_values is not None:
                raw_extra["decision_values"] = decision_values

        results[stem] = {"input_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                         "wire": {"steps": steps}}
        pair = {
            "run": run_id,
            "instance": BASE_URL,
            "captured_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "request": {"method": method, "path": req_path,
                        "headers": {k: ("<redacted>" if k.lower() == "authorization" else v)
                                    for k, v in headers.items()},
                        "body": case.get("body")},
            "response": {"status": steps[-1]["pieces"]["status"],
                         "body_sha16": steps[-1]["pieces"]["body_sha16"],
                         **raw_extra},
        }
        serialized = scrub(json.dumps(pair, indent=1))
        for secret in SECRETS:
            if secret and secret in serialized:
                raise SystemExit(f"secret material would leak into {out_dir / stem}")
        (out_dir / f"{stem}.json").write_text(serialized + "\n", encoding="utf-8")
        print(f"{stem:42} {steps[-1]['pieces']['status']:>3} "
              f"{','.join(k for k in steps[-1]['pieces'] if k not in ('status',))[:80]}")

    summary = {"run": run_id, "captured_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
               "base_url": BASE_URL, "results": results,
               "restart": restart}
    out = Path(f"/tmp/capture-{run_id}.json")
    out.write_text(json.dumps(summary, indent=1), encoding="utf-8")
    print(f"wrote {out} with {len(results)} observations")
    return results


if __name__ == "__main__":
    capture()
