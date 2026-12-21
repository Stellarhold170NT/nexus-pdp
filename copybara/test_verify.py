import json
import unittest
from pathlib import Path
from verify import inventory, validate, check_case, read

manifest = read(Path("copybara/coverage.json"))
entry = manifest["1"]
case = dict(method="POST", path="/allowed", body={}, auth="provided", scenario="allow",
            expect=[dict(name="request", status=200, decision="allow")])
pieces = dict(status="200", header_names="content-type", content_type="application/json",
              body_sha16="1234567890abcdef", decision="allow")


def wire(**updates):
    return {"steps": [{"name": "request", "pieces": dict(pieces, **updates)}]}


class Gate(unittest.TestCase):
    def test_coverage_floor(self):
        required = {
            "1": [
                "allow",
                "deny",
                "missing-bearer",
                "malformed-json",
                "unknown-route"
            ],
            "2": [
                "mixed",
                "empty"
            ],
            "3": [
                "populated",
                "empty"
            ],
            "4": [
                "populated",
                "empty"
            ],
            "5": [
                "populated",
                "empty"
            ],
            "6": [
                "absence"
            ],
            "7": [
                "absence"
            ],
            "8": [
                "legacy-v1"
            ],
            "9": [
                "discovery"
            ],
            "10": [
                "allow",
                "deny"
            ],
            "11": [
                "mixed",
                "empty"
            ],
            "12": [
                "populated",
                "empty"
            ],
            "13": [
                "populated",
                "empty"
            ],
            "14": [
                "populated",
                "empty"
            ],
            "15": [
                "health",
                "healthy"
            ],
            "16": [
                "startup"
            ],
            "17": [
                "abac-deny"
            ],
            "18": [
                "stale"
            ],
            "19": [
                "offline"
            ],
            "20": [
                "route"
            ],
            "21": [
                "route"
            ],
            "22": [
                "route"
            ],
            "23": [
                "absence"
            ],
            "24": [
                "facts",
                "v2"
            ],
            "25": [
                "route"
            ],
            "26": [
                "policy",
                "data"
            ],
            "27": [
                "sync"
            ],
            "28": [
                "absence"
            ],
            "29": [
                "cors"
            ]
        }
        for row, scenarios in required.items():
            self.assertTrue(set(scenarios) <= set(manifest[row]["scenarios"]))
        for row in ("16", "18", "19", "27"):
            for scenario in required[row]:
                self.assertGreaterEqual(len(manifest[row]["phases"][scenario]), 3)
        self.assertIn("stale_seconds", manifest["18"]["fields"])

    def test_control(self):
        validate(wire(), case, entry)

    def test_both_adapters_omit_same_field(self):
        for field in pieces:
            data = wire()
            del data["steps"][0]["pieces"][field]
            with self.assertRaises(ValueError):
                validate(data, case, entry)

    def test_matching_but_wrong(self):
        for data in [wire(status="500"), wire(decision="deny"), wire(body_sha16=""),
                     {"steps": []}, {"steps": wire()["steps"] * 2}]:
            with self.assertRaises(ValueError):
                validate(data, case, entry)

    def test_bad_mapping(self):
        for changes in [dict(path="/unknown-route"), dict(method="GET"), dict(scenario="deny")]:
            with self.assertRaises(ValueError):
                check_case(dict(case, **changes), entry, "allow")

    def test_missing_transition(self):
        with self.assertRaises(ValueError):
            check_case(dict(case, scenario="stale", setup="controlled clock"), manifest["18"], "stale")

    def test_multiphase_state_pieces(self):
        entry = manifest["27"]
        phases = entry["phases"]["sync"]
        case = dict(method="GET", path="/ready", body=None, auth="provided", scenario="sync",
                    setup="controlled sync transitions",
                    expect=[dict(name=name, status=200) for name in phases])

        def phase_wire(**updates):
            steps = []
            for item in case["expect"]:
                piece = dict(status="200", header_names="content-type",
                             content_type="application/json", body_sha16="1234567890abcdef",
                             ready="true", state_sha16="1234567890abcdef")
                piece.update(updates)
                steps.append(dict(name=item["name"], pieces=piece))
            return {"steps": steps}

        validate(phase_wire(), case, entry)
        for field in ("status", "content_type", "body_sha16", "ready", "state_sha16"):
            data = phase_wire()
            del data["steps"][1]["pieces"][field]
            with self.assertRaises(ValueError):
                validate(data, case, entry)
        with self.assertRaises(ValueError):
            validate(phase_wire(ready="yes"), case, entry)
        with self.assertRaises(ValueError):
            validate(phase_wire(state_sha16="nothex"), case, entry)

    def test_state_pieces_absent_on_single_phase(self):
        with self.assertRaises(ValueError):
            validate(wire(ready="true", state_sha16="1234567890abcdef"), case, entry)

    def test_decisions_sha16_on_bulk_rows(self):
        entry = manifest["2"]
        case = dict(method="POST", path="/allowed/bulk", body={"requests": []}, auth="provided",
                    scenario="mixed", expect=[dict(name="request", status=200)])
        base = dict(status="200", header_names="content-type", content_type="application/json",
                    body_sha16="1234567890abcdef", decisions_sha16="1234567890abcdef")
        validate({"steps": [dict(name="request", pieces=dict(base))]}, case, entry)
        with self.assertRaises(ValueError):
            validate({"steps": [dict(name="request", pieces={
                k: v for k, v in base.items() if k != "decisions_sha16"})]}, case, entry)
        with self.assertRaises(ValueError):
            validate({"steps": [dict(name="request", pieces=dict(base, decision="allow"))]}, case, entry)

    def test_stale_seconds_shape(self):
        entry = manifest["18"]
        phases = entry["phases"]["stale"]
        case = dict(method="POST", path="/allowed", body={}, auth="provided", scenario="stale",
                    setup="controlled clock",
                    expect=[dict(name=name, status=200, decision="deny") for name in phases])

        def stale_wire(**updates):
            steps = []
            for item in case["expect"]:
                piece = dict(status="200", header_names="content-type",
                             content_type="application/json", body_sha16="1234567890abcdef",
                             decision="deny", stale_seconds="absent",
                             ready="true", state_sha16="1234567890abcdef")
                piece.update(updates)
                steps.append(dict(name=item["name"], pieces=piece))
            return {"steps": steps}

        validate(stale_wire(), case, entry)
        validate(stale_wire(stale_seconds="120"), case, entry)
        with self.assertRaises(ValueError):
            validate(stale_wire(stale_seconds="-1"), case, entry)
        with self.assertRaises(ValueError):
            validate(stale_wire(stale_seconds="soon"), case, entry)

    def test_missing_case_at_same_count(self):
        matrix = "\n".join(f"| {k} | route | old | yes |" for k in manifest)
        files = {f"{int(k):03}-{s}": 1 for k, row in manifest.items() for s in row["scenarios"]}
        inventory(matrix, manifest, files)
        with self.assertRaises(ValueError):
            inventory(matrix.replace("yes", "pending", 1), manifest, files)
        files["001-copy"] = files.pop("001-deny")
        with self.assertRaises(ValueError):
            inventory(matrix, manifest, files)


if __name__ == "__main__":
    unittest.main()
