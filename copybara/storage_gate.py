"""Storage acceptance for a trusted Linux checkout. Run from the repository root."""
import json
from pathlib import Path
import re
import subprocess
import sys

ORDER = {"equal_ns_ulid_wins", "equal_ns_delete_wins", "equal_ns_newer_set_revives",
         "nanosecond_precedes_ulid"}
LIVE = {"actor_instance_schema", "assignment_roundtrip", "related_roundtrip",
        "attributes_preserve_clear_replace", "relation_recreate_after_delete",
        "migration_reopen", "index_lifecycle", "snapshot_replay_restart",
        "query_loopback_reads_store", "binary_readiness_with_store"}


def require_passes(output, required):
    results = re.findall(r"^test (\w+) \.\.\. ok\s*$", output, re.M)
    if len(results) != len(set(results)) or set(results) != required:
        raise ValueError(f"wrong test inventory, missing {sorted(required - set(results))}")
    expected = f"test result: ok. {len(required)} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out"
    if expected not in output:
        raise ValueError("incomplete test summary")


def missing_runtime(metadata):
    packages = {p["name"]: p["id"] for p in metadata["packages"] if p["id"] in metadata["workspace_members"]}
    graph = {n["id"]: n["deps"] for n in metadata["resolve"]["nodes"]}
    seen = set()
    todo = [packages["edge-pdp"]]
    while todo:
        node = todo.pop()
        if node in seen:
            continue
        seen.add(node)
        todo.extend(d["pkg"] for d in graph[node]
                    if any(k["kind"] is None for k in d["dep_kinds"]))
    return sorted(k for k in ("edge-store", "edge-query", "edge-sync") if packages.get(k) not in seen)


def suite(package, target, names):
    proc = subprocess.run(["cargo", "test", "--locked", "-p", package, "--test", target,
                           "--", "--format", "pretty", "--color", "never", "--test-threads=1"],
                          stdout=subprocess.PIPE, text=True, timeout=1800)
    print(proc.stdout, flush=True)
    proc.check_returncode()
    require_passes(proc.stdout, names)


def main():
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--format-version", "1"], timeout=180))
    errors = []
    missing = missing_runtime(metadata)
    if missing:
        errors.append("missing runtime dependencies: " + ", ".join(missing))
    live = Path("crates/edge-pdp/tests/storage_live.rs")
    if not live.is_file() or live.is_symlink() or not live.stat().st_size:
        errors.append(f"missing {live} with {len(LIVE)} live tests")
    if errors:
        raise ValueError(" / ".join(errors))
    if sys.argv[1:] == ["preflight"]:
        return
    if sys.argv[1:] != ["verify"]:
        raise ValueError("use preflight or verify")
    probe = Path("crates/edge-store/tests/storage_order.rs")
    probe.parent.mkdir(exist_ok=True)
    with probe.open("xb") as f:
        try:
            f.write(Path("copybara/storage_order.rs").read_bytes())
        except Exception:
            f.close()
            probe.unlink()
            raise
    try:
        suite("edge-store", "storage_order", ORDER)
    finally:
        probe.unlink()
    suite("edge-pdp", "storage_live", LIVE)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f"Storage acceptance blocked: {error}")
