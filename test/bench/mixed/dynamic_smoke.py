"""Exercise Dynamic queries, mutations and cache isolation on loopback S3."""
from pathlib import Path
import sys

from smoke import assert_round_accounting, run_bench


QUERIES = ("dense", "sparse", "missing", "mixed", "multi", "dynamic-in", "whole")
POLICIES = ("real_time", "indexed", "wait_indexed")
DENSE_BYTES = 16


def run(binary, output, *args):
    proc, directory, report = run_bench([
        binary, "--run-kind", "smoke", "--output", str(output),
        "--schema", "test/bench/workloads/dynamic-focus.sql",
        "--workload", "test/bench/workloads/dynamic-focus.toml",
        "--hot-window-percent", "100", *args,
    ])
    assert proc.returncode == 0, (report.get("failure"), [r["findings"] for r in report["rounds"]])
    assert report["status"] == report["checks"]["status"] == "pass"
    assert report["checks"]["templates"] == 9 and report["physical_columns"] == 6
    assert report["capacity_verdict"] == "not_applicable"
    assert report["preload"]["base_vortex_bytes"] > 0
    assert_round_accounting(directory, report)
    for measurement in report["rounds"]:
        for name, stats in measurement["operations"].items():
            if name.startswith("query/"):
                assert stats["rows"] == 4 * stats["completed"] > 0, (name, stats)
    return report


def patch_bytes(measurement):
    diag = measurement["diagnostics"]
    return (diag["after_drain"]["upload_attempt_bytes"]["patch"]
            - diag["before"]["upload_attempt_bytes"]["patch"])


def mixed(binary, output):
    report = run(
        binary, output / "mixed", "--mode", "mixed",
        "--preload-rows", "16384", "--preload-batch-rows", "1000",
        "--rows-per-event-hour", "8192", "--active-rows", "8192", "--batch-rows", "16",
        "--warmup-seconds", "2", "--round-seconds", "3", "--steps", "0.5,1",
        "--read-qps", "24", "--write-batches-per-sec", "16", "--policies", ",".join(POLICIES),
        "--insert-weight", "40", "--update-weight", "25", "--correct-weight", "20",
        "--delete-weight", "15",
    )
    assert report["warmup"]["completed"] == report["warmup"]["planned"] == 48
    assert report["checks"]["round_id"] == 2
    first, second, third = report["rounds"]
    expected = {f"query/{q}/{p}" for q in QUERIES for p in POLICIES}
    assert set(first["operations"]) == expected
    assert first["start"]["c"] == first["after_drain"]["c"]
    assert first["generated_attributes"]["distinct_generated_paths"] == 72
    assert second["path_activation"] == {"write_batch_ordinal": 12, "elapsed_us": 1500000}
    assert third["generated_attributes"]["distinct_generated_paths"] == 136
    for r, rate in zip(report["rounds"], (0, 8, 16), strict=True):
        ops = r["operations"]
        assert expected <= ops.keys() and r["write_batches_per_sec"] == rate
        assert sum(ops[k]["completed"] for k in expected) == 72
        if rate:
            assert all(ops["write/" + op]["completed"] > 0
                       for op in ("insert", "update", "correct", "delete"))
            assert patch_bytes(r) > 0
        print("round", r["round_id"], "buckets", len(expected), "Patch bytes", patch_bytes(r),
              "C=Q=I", r["after_drain"]["c"])


def row_steps(binary, output):
    report = run(
        binary, output / "row-steps", "--mode", "mixed", "--row-steps", "4096,8192,16384",
        "--steps", "1", "--rows-per-event-hour", "2048", "--batch-rows", "16",
        "--preload-batch-rows", "1024", "--read-qps", "24", "--write-batches-per-sec", "4",
        "--round-seconds", "1",
    )
    for r, target in zip(report["rounds"], (4096, 8192, 16384), strict=True):
        assert r["target_rows"] == r["start_workload_rows"] == target
        if r["round_id"] > 1:
            assert r["topup"]["added_rows"] > 0


def write(binary, output):
    report = run(
        binary, output / "patch", "--mode", "write", "--preload-rows", "16384",
        "--preload-batch-rows", "8192", "--rows-per-event-hour", "8192",
        "--insert-weight", "0", "--update-weight", "100", "--correct-weight", "0",
        "--delete-weight", "0", "--write-batches-per-sec", "8", "--batch-rows", "16",
        "--round-seconds", "1",
    )
    r, = report["rounds"]
    assert list(r["operations"]) == ["write/update"] and not r["query_aggregates"]
    assert patch_bytes(r) > 0 and r["after_drain"]["c"] > r["start"]["c"]
    assert r["after_drain"]["checkpoint_prepare_columns_us"] > r["start"]["checkpoint_prepare_columns_us"]
    print("Patch bytes", patch_bytes(r), "updates", r["operations"]["write/update"]["rows"])


def measure(binary, output, rows, mode, query):
    report = run(
        binary, output / str(rows) / query / mode, "--mode", mode,
        "--policies", "indexed", "--preload-rows", str(rows), "--rows-per-event-hour", str(rows // 2),
        "--preload-batch-rows", "8192", "--round-seconds", "1", "--queries", query,
        "--read-qps", "1", "--warmup-seconds", "1" if mode == "warm-read" else "0",
    )
    assert report["settings"]["mode"] == mode
    r, = report["rounds"]
    start, end = r["start"], r["after_drain"]
    base = report["preload"]["base_vortex_bytes"]
    assert report["preload"]["confirmed_rows"] == rows
    assert report["preload"]["end"]["c"] == report["post_recovery"]["c"] == start["c"] == end["c"]
    assert start["write_put_requests"] == end["write_put_requests"] == 0
    assert start["write_mutation_requests"] == end["write_mutation_requests"] == 0
    assert list(r["operations"]) == [f"query/{query}/indexed"]
    stats = r["operations"][f"query/{query}/indexed"]
    assert stats["completed"] == r["query_aggregates"][query]["latency"]["samples"] == 1
    before, after = [b["s3_transport"]["read"] for b in (start, end)]
    remote = after["get_body_bytes"] - before["get_body_bytes"]
    if mode == "cold-read":
        assert "warmup" not in report
        assert remote > 0 and after["get"] > before["get"]
    else:
        warmup = report["warmup"]
        assert warmup["completed"] == warmup["planned"] == 1
        assert warmup["errors"] == warmup["timeouts"] == 0
        assert remote == 0 and after["get"] == before["get"]
    ratio = base / (DENSE_BYTES * rows)
    print(rows, query, mode, "GET bytes", remote, "Base bytes", base, "ratio", ratio, flush=True)
    return remote, ratio, r["first_result_sha256"], report["engine_config_sha256"], r["event_clock_start_us"]


if __name__ == "__main__":
    executable, destination = sys.argv[1:]
    root = Path(destination)
    mixed(executable, root)
    row_steps(executable, root)
    write(executable, root)
    failures = []
    for size, queries in [(16384, QUERIES), (65536, ("dense", "whole"))]:
        cold_bytes = {}
        for name in queries:
            cold = measure(executable, root, size, "cold-read", name)
            warm = measure(executable, root, size, "warm-read", name)
            assert cold[2:] == warm[2:], (name, cold, warm)
            cold_bytes[name] = cold[0]
            for mode, ratio in (("cold", cold[1]), ("warm", warm[1])):
                if not 10 <= ratio <= 30:
                    failures.append((size, name, mode, "Base ratio", ratio))
        print(size, "independent-run whole/dense GET ratio", cold_bytes["whole"] / cold_bytes["dense"])
    # Collect both sizes before evaluating the persisted-size requirement.
    assert not failures, failures
