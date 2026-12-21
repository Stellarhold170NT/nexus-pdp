"""Run from the repository root with Python 3.11+ on Linux."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import uuid

ROOT = Path("copybara")
CORPUS = ROOT / "corpus"
BASE = {"status", "header_names", "content_type", "body_sha16"}
STATE = {"ready", "state_sha16"}
BAD = {"", "unknown", "pending", "skip", "skipped", "todo", "null", "n/a"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate JSON key")
    return obj


def read(path):
    return json.loads(path.read_text(encoding="utf8"), object_pairs_hook=unique)


def inventory(matrix, manifest, files):
    rows = {}
    for line in matrix.splitlines():
        if re.match(r"^\|\s*\d+\s*\|", line):
            cells = [v.strip() for v in line.split("|")]
            key = cells[1]
            require(key not in rows, "duplicate matrix row")
            rows[key] = cells[4].split()[0]
    require(set(rows) == set(manifest) and set(map(str, range(1, 30))) <= set(rows),
            "matrix and manifest must cover all rows")
    required = {}
    for key, entry in manifest.items():
        require(entry["scenarios"] and len(set(entry["scenarios"])) == len(entry["scenarios"]),
                "empty or duplicate scenarios")
        for scenario in entry["scenarios"]:
            required[f"{int(key):03}-{scenario}"] = (entry, scenario)
    missing = sorted(required.keys() - files.keys())
    pending = [k for k, v in rows.items() if v not in ("yes", "no")]
    require(not missing and not pending,
            f"missing {len(missing)} cases {missing[:6]}, unresolved reference rows {pending}")
    return required


def check_case(case, entry, scenario):
    require(case["scenario"] == scenario and case["path"] == entry["routes"].get(scenario, entry["path"])
            and case["method"] == entry["method"], "wrong route or scenario")
    require("body" in case and case["auth"] in ("provided", "absent"),
            "missing body or auth mode")
    if scenario == "missing-bearer":
        require(case["auth"] == "absent", "expected absent credentials")
    if scenario == "malformed-json":
        require(isinstance(case["body"], str) and case.get("raw") is True, "need raw body")
        try:
            json.loads(case["body"])
        except json.JSONDecodeError:
            pass
        else:
            raise ValueError("body is valid JSON")
    if entry.get("phases"):
        require(case.get("setup"), "missing lifecycle setup")
    if scenario != "missing-bearer":
        require(case["auth"] == "provided", "missing auth fixture")
    phases = entry.get("phases", {}).get(scenario, ["request"])
    expected = case["expect"]
    require(isinstance(expected, list) and [x["name"] for x in expected] == phases,
            "missing, duplicated or reordered phase")
    for item in expected:
        require(type(item["status"]) is int and 100 <= item["status"] < 600,
                "expected HTTP status required")
        if scenario in ("allow", "deny", "abac-deny", "health", "healthy", "discovery", "mixed", "populated"):
            require(200 <= item["status"] < 300, "expected success")
        if scenario in ("allow", "deny", "abac-deny"):
            require(item.get("decision") == scenario, "wrong expected decision")
        if scenario == "absence":
            require(item["status"] in (404, 405), "absence requires a route-level observation")
        if scenario in ("missing-bearer", "malformed-json", "unknown-route", "legacy-v1"):
            require(400 <= item["status"] < 500, "expected client error")
    return expected


def validate(output, case, entry):
    expected = check_case(case, entry, case["scenario"])
    require(set(output) == {"steps"}, "unexpected adapter metadata")
    steps = output["steps"]
    require([s["name"] for s in steps] == [x["name"] for x in expected], "phase mismatch")
    for step, want in zip(steps, expected):
        require(set(step) == {"name", "pieces"}, "unexpected step metadata")
        pieces = step["pieces"]
        fields = BASE | (set(entry["fields"]) if want["status"] < 400 else set()) | (STATE if len(expected) > 1 else set())
        require(isinstance(pieces, dict) and fields <= pieces.keys(), "missing checkpoint")
        require(set(pieces) == fields, "undeclared piece")
        for key, value in pieces.items():
            require(isinstance(value, str) and value.strip().lower() not in BAD, "empty piece")
            if key.endswith("_sha16"):
                require(re.fullmatch("[0-9a-f]{16}", value), "invalid fingerprint")
        if "ready" in pieces:
            require(pieces["ready"] in ("true", "false"), "invalid readiness")
        if "stale_seconds" in pieces:
            require(re.fullmatch(r"absent|[0-9]+", pieces["stale_seconds"]), "invalid stale age")
        for key, value in want.items():
            if key != "name":
                require(pieces.get(key) == str(value), "unexpected " + key)


def run():
    manifest = read(ROOT / "coverage.json")
    paths = [p for p in CORPUS.iterdir() if p.name != "README.md"]
    require(all(p.is_file() and not p.is_symlink() and p.suffix == ".json" for p in paths),
            "flat JSON corpus only")
    files = {p.stem: p for p in paths}
    required = inventory(Path("docs/COMPAT-MATRIX.md").read_text(encoding="utf8"), manifest, files)
    seen = set()
    require(not (ROOT / "adapters/golden.sh").is_symlink() and
            not (ROOT / "adapters/rebuild.sh").is_symlink(), "adapter must be a regular file")
    reference = read(ROOT / "reference.json")
    require(re.fullmatch("sha256:[0-9a-f]{64}", reference["digest"]), "pin the image digest")
    require(set(reference["observations"]) == set(files), "reference inventory mismatch")
    for key, path in files.items():
        case = read(path)
        require(key in required, "register additional cases in coverage.json: " + key)
        entry, scenario = required[key]
        check_case(case, entry, scenario)
        obs = reference["observations"][key]
        require(obs["input_sha256"] == hashlib.sha256(path.read_bytes()).hexdigest(),
                "reference input changed: " + key)
        validate(obs["wire"], case, entry)
        runs = obs["evidence"]
        require(isinstance(runs, list) and len(set(runs)) >= 2 and
                all(isinstance(x, str) and x.strip().lower() not in BAD for x in runs),
                "need two independent reference run IDs: " + key)
        identity = json.dumps({k: case.get(k) for k in ("method", "path", "body", "auth", "setup", "raw")},
                              sort_keys=True)
        require(identity not in seen, "duplicate stimulus: " + key)
        seen.add(identity)
    for side in ("golden", "rebuild"):
        require((ROOT / "adapters" / (side + ".sh")).is_file(), "missing adapter " + side)
    require((ROOT / "adapters/golden.sh").read_bytes().strip() and
            (ROOT / "adapters/rebuild.sh").read_bytes().strip() and
            (ROOT / "adapters/golden.sh").read_bytes() != (ROOT / "adapters/rebuild.sh").read_bytes(),
            "empty or identical adapters")
    if sys.argv[1:] == ["check"]:
        print("Corpus structure only. No parity verdict.")
        return
    require(sys.argv[1:] == ["verify"], "use check or verify")
    require(Path("tests/conformance.sh").is_file() and Path("tests/conformance.sh").stat().st_size > 0,
            "missing conformance suite")
    build = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    require(os.environ.get("REFERENCE_DIGEST") == reference["digest"], "runner image mismatch")
    require(os.environ.get("REBUILD_SHA") == build, "runner checkout mismatch")
    require(not subprocess.check_output(["git", "status", "--porcelain"]), "dirty checkout")
    build += "-" + uuid.uuid4().hex
    output = Path(".copybara") / build / "records.jsonl"
    output.parent.mkdir(parents=True)
    print("Evidence:", output, flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        for side in ("golden", "rebuild"):
            dest = Path(tmp) / side
            dest.mkdir()
            for key, path in sorted(files.items()):
                case = read(path)
                result = subprocess.run(["bash", str(ROOT / "adapters" / (side + ".sh")), str(path)],
                                        capture_output=True, timeout=180, check=True)
                data = json.loads(result.stdout, object_pairs_hook=unique)
                validate(data, case, manifest[str(int(key.split("-")[0]))])
                if side == "golden":
                    require(data == reference["observations"][key]["wire"], "reference drift: " + key)
                (dest / path.name).write_text(json.dumps(data), encoding="utf8")
        env = dict(os.environ, CHECKPOINT_DIR=tmp)
        subprocess.run(["copybara", "compare", "--old-cmd", "python3 copybara/verify.py golden",
                        "--new-cmd", "python3 copybara/verify.py rebuild", "--corpus", str(CORPUS),
                        "--out", str(output), "--build", build], env=env, check=True)
    ledgers = ["--fp-ledger", ".copybara/fingerprints.yaml", "--build-ledger", ".copybara/builds.yaml"]
    subprocess.run(["copybara", "triage", "ingest", str(output), *ledgers], check=True)
    summary = read(Path(str(output) + ".summary.json"))
    require(summary["build"] == build and summary["matched_inputs"] == summary["total_inputs"] == len(files)
            and summary["match_rate"] == 1 and summary["diff_records"] == 0
            and output.read_bytes() == b"", "incomplete or unequal comparison")
    subprocess.run(["copybara", "gate", "--strict-vanguard", "--min-rate", "1.0", *ledgers], check=True)
    print("Differential comparison passed:", len(files), build)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] in ("golden", "rebuild"):
        print((Path(os.environ["CHECKPOINT_DIR"]) / sys.argv[1] / Path(sys.argv[2]).name).read_text())
    else:
        try:
            run()
        except (ValueError, KeyError, OSError, subprocess.SubprocessError) as error:
            sys.exit(f"Copybara blocked: {error}")
