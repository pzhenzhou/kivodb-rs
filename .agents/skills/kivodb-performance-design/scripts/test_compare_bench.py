"""Regression checks for compatibility warnings and measurement scopes."""
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import compare_bench as bench


class ComparisonTests(unittest.TestCase):
    def test_normalization_matches_rust_engine_hash_fixture(self):
        config = {
            "wal": {"dir": "tmp/a/wal"}, "s3": {"prefix": "bench/a/"},
            "query": {"spill": {"dir": "spill"}, "cache": {"disk_io_threads": 2, "disk_dir": "cache"}},
            "checkpoint": {"directory": "tmp/a/checkpoints"},
        }
        normalized = bench.normalized_engine_config(dict(engine_config=config, run_id="a"))
        data = json.dumps(normalized, separators=(",", ":"), sort_keys=True).encode()
        self.assertEqual(hashlib.sha256(data).hexdigest(),
                         "9903e22c53bb89c22e8cc5ddaa1c13733ad394c0455d4fd97cb3ef4420053569")
        self.assertEqual(config["s3"]["prefix"], "bench/a/")

    def test_paths_and_namespace(self):
        before = dict(run_id="one", engine_config={
            "wal": {"dir": "a"}, "checkpoint": {"directory": "b"},
            "query": {"cache": {"disk_dir": "c"}, "spill": {"dir": "d"}},
            "s3": {"prefix": "test/one/", "force_path_style": False}},
            settings=dict(output="foo", engine_config="one.toml", queries=["a", "b"]))
        after = copy.deepcopy(before)
        after["run_id"] = "two"
        after["engine_config"]["s3"]["prefix"] = "test/two/"
        after["engine_config"]["wal"]["dir"] = "other"
        after["settings"].update(output="bar", engine_config="two.toml")
        self.assertEqual(bench.check_compatibility(before, after), [])
        after["engine_config"]["s3"].update(prefix="other/two/", force_path_style=0)
        after["settings"].update(queries=["b", "a"], extra=None)
        warnings = bench.check_compatibility(before, after)
        for key in ("s3.prefix", "s3.force_path_style", "settings.queries", "settings.extra"):
            self.assertTrue(any(key in w for w in warnings), warnings)

    def test_missing_and_invalid_residual(self):
        r = {"start": {}, "after_drain": {}}
        self.assertIsNone(bench.boundary_delta(r, "checkpoint_sort_other_us"))
        for k, delta in (("sort_winners", 60), ("prepare_columns", 50),
                         ("cut_endpoint", 20), ("overlay_rebase", 10)):
            r["start"][f"checkpoint_{k}_us"] = 100
            r["after_drain"][f"checkpoint_{k}_us"] = 100 + delta
        self.assertIsNone(bench.boundary_delta(r, "checkpoint_sort_other_us"))
        r["after_drain"]["checkpoint_sort_winners_us"] = 200
        self.assertEqual(bench.boundary_delta(r, "checkpoint_sort_other_us"), 30)

    def test_independent_pools_and_delivery_sources(self):
        def sample(n):
            return {"s3_transport": {"read": {"get": 2**55 + n}, "write": {"get": n}},
                    "cache_delivery_bytes": {"sql": [n, 0, 0, 2*n], "mutation": [1, 0, 0, n]}}
        r = {"start": sample(3), "after_drain": sample(4)}
        self.assertEqual(bench.boundary_delta(r, "s3_get"), 2)
        self.assertEqual(bench.boundary_delta(r, "cache_delivery_ram_bytes"), 1)
        self.assertEqual(bench.boundary_delta(r, "cache_delivery_origin_bytes"), 3)
        self.assertIsNone(bench.boundary_delta(r, "s3_put"))

    def test_cli_reports_drift_before_aggregates_and_deltas(self):
        def sample(n):
            return {"checkpoint_sort_winners_us": 11*n, "checkpoint_prepare_columns_us": 7*n,
                    "checkpoint_cut_endpoint_us": n, "query_read_retry_attempts": n,
                    "s3_transport": {"read": {"get_body_bytes": 10*n, "http_429": n}},
                    "cache_delivery_bytes": {"sql": [4*n, 0, 0, 6*n]}}
        dist = {"samples": 57, "p50_us": 4, "p90_us": 5, "p95_us": 6, "p99_us": 7}
        measurement = dict(round_id=1, start=sample(1), after_drain=sample(3),
                           query_aggregates={"dense": {"latency": dist}})
        with tempfile.TemporaryDirectory() as tmp:
            paths = [Path(tmp) / f"{rate}.json" for rate in (5, 6)]
            for path in paths:
                path.write_text(json.dumps(dict(engine_config={}, settings={"rate": int(path.stem)},
                                                rounds=[measurement])))
            result = subprocess.run([sys.executable, bench.__file__, *paths],
                                    text=True, capture_output=True, check=True)
        self.assertIn("settings.rate differs", result.stderr)
        self.assertLess(result.stdout.index("settings.rate differs"), result.stdout.index("### Round"))
        for text in ("| dense | 57 -> 57", "p90_us | p95_us", "checkpoint_sort_other_us | 6 -> 6",
                     "s3_get_body_bytes | 20 -> 20", "s3_http_429 | 2 -> 2",
                     "query_read_retry_attempts | 2 -> 2", "cache_delivery_origin_bytes | 12 -> 12"):
            self.assertIn(text, result.stdout)


if __name__ == "__main__":
    unittest.main()
