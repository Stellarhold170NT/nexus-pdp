import unittest
from storage_gate import missing_runtime, require_passes


class GateTests(unittest.TestCase):
    def test_real_result_required(self):
        output = "test example ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out"
        require_passes(output, {"example"})
        for bad in ("", output.replace("example", "other"), output.replace("0 ignored", "1 ignored"),
                    output.replace("0 filtered", "2 filtered"), output + "\ntest example ... ok"):
            with self.assertRaises(ValueError):
                require_passes(bad, {"example"})

    def test_dev_dependency_does_not_count(self):
        names = ("edge-pdp", "edge-store", "edge-query", "edge-sync")
        nodes = [{"id": n, "deps": []} for n in names]
        nodes[0]["deps"] = [{"pkg": n, "dep_kinds": [{"kind": None}]} for n in names[1:]]
        data = {"workspace_members": names, "packages": [{"id": n, "name": n} for n in names],
                "resolve": {"nodes": nodes}}
        self.assertEqual(missing_runtime(data), [])
        nodes[0]["deps"][0]["dep_kinds"][0]["kind"] = "dev"
        self.assertEqual(missing_runtime(data), ["edge-store"])


if __name__ == "__main__":
    unittest.main()
