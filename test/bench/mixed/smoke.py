"""Exercise the benchmark binary and validate its reports against a local S3 fixture."""
import json
import os
from pathlib import Path
import subprocess
import sys


def run_bench(args):
    proc = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=os.environ)
    print(proc.stdout, end="", flush=True)
    if proc.stderr:
        print(proc.stderr, end="", file=sys.stderr, flush=True)
    assert "Report directory: " in proc.stdout, f"benchmark failed before reporting (exit {proc.returncode})"
    directory = Path(proc.stdout.split("Report directory: ")[-1].strip())
    report = json.loads((directory / "report.json").read_text())
    return proc, directory, report


def assert_round_accounting(directory, report):
    intervals = [json.loads(line) for line in (directory / "intervals.jsonl").read_text().splitlines()]
    assert intervals and all(i["run_id"] == report["run_id"] for i in intervals)
    assert report["run_id"] in (directory / "summary.md").read_text()
    for r in report["rounds"]:
        after = r["after_drain"]
        assert after["c"] == after["q"] == after["i"]
        for key, count in r["operations"].items():
            assert count["planned"] == count["submitted"] == count["completed"]
            assert count["completed"] == count["latency"]["samples"]
            assert count["completed"] == count["engine_latency"]["samples"]
            if key.startswith("write/"):
                assert count["completed"] == count["preparation"]["samples"]
            assert count["completed"] == sum(i["operations"].get(key, {}).get("completed", 0)
                                             for i in intervals if i["round_id"] == r["round_id"])
            assert count["submitted"] == sum(i["operations"].get(key, {}).get("submitted", 0)
                                             for i in intervals if i["round_id"] == r["round_id"])


def check_device_rich(binary, output):
    args = [
        binary, "--run-kind", "smoke", "--output", str(output / "device-rich"),
        "--preload-rows", "128", "--batch-rows", "4", "--read-qps", "16",
        "--write-batches-per-sec", "8", "--warmup-seconds", "1", "--round-seconds", "3",
        "--insert-weight", "40", "--update-weight", "25",
        "--correct-weight", "20", "--delete-weight", "15",
    ]
    proc, directory, report = run_bench(args)
    assert proc.returncode == 0, (report.get("failure"), [r["findings"] for r in report["rounds"]])
    assert report["schema_version"] == 1 and report["capacity_verdict"] == "not_applicable"
    assert report["status"] == report["checks"]["status"] == "pass"
    assert report["preload"]["confirmed_rows"] == 128 and len(report["rounds"]) == 2
    preload_end = report["preload"]["end"]
    assert preload_end["data_files"] > 0, preload_end
    assert preload_end["shredded_data_files"] == preload_end["data_files"], preload_end
    assert preload_end["shred_workspace_skips"] == 0, preload_end
    assert report["warmup"]["completed"] > 0 and report["warmup"]["errors"] == 0, report["warmup"]
    assert "warmed for 1s" in report["cache_state"], report["cache_state"]
    assert_round_accounting(directory, report)
    intervals = [json.loads(line) for line in (directory / "intervals.jsonl").read_text().splitlines()]
    assert all(i["round_id"] >= 1 for i in intervals), "warmup must not emit interval records"
    mixed_ops = report["rounds"][1]["operations"]
    assert all(mixed_ops.get(f"write/{op}", {}).get("completed", 0) > 0
               for op in ("insert", "update", "correct", "delete")), mixed_ops.keys()
    expected_queries = (
        "fault-distribution",
        "distinct-devices",
        "experiment-version",
        "error-prefix-scan",
        "device-timeline",
        "pk-point-lookup",
        "wide-site-summary",
    )
    for qid in expected_queries:
        assert any(
            k.startswith(f"query/{qid}/") and v["completed"] > 0
            for k, v in mixed_ops.items()
        ), f"missing completed samples for {qid}: {list(mixed_ops.keys())}"
    mixed_end = report["rounds"][1]["after_drain"]
    assert mixed_end["write_put_requests"] > 0, mixed_end
    assert mixed_end["write_mutation_requests"] > 0, mixed_end
    assert "write_mutation_relookups" in mixed_end, mixed_end
    assert mixed_end["write_mutation_base_files"] > 0, mixed_end
    assert mixed_end["write_mutation_base_rows"] > 0, mixed_end
    assert mixed_end["write_wal_append_us"] > 0, mixed_end
    assert mixed_end["index_publications"] > 0, mixed_end
    assert mixed_end["checkpoint_exact_prepare_us"] > 0, mixed_end
    assert "Stage & thread CPU probe" in (directory / "summary.md").read_text()


def check_row_steps(binary, output):
    args = [
        binary, "--run-kind", "smoke", "--output", str(output / "row-steps"),
        "--row-steps", "128,256", "--steps", "1", "--batch-rows", "4",
        "--read-qps", "16", "--write-batches-per-sec", "4", "--round-seconds", "2",
    ]
    proc, directory, report = run_bench(args)
    assert proc.returncode == 0, (report.get("failure"), [r["findings"] for r in report["rounds"]])
    assert report["status"] == report["checks"]["status"] == "pass"
    assert report["preload"]["confirmed_rows"] == 128
    assert len(report["rounds"]) == 2
    assert_round_accounting(directory, report)
    assert report["rounds"][0]["target_rows"] == 128
    assert report["rounds"][0]["start_workload_rows"] == 128
    assert report["rounds"][1]["target_rows"] == 256
    assert report["rounds"][1]["start_workload_rows"] == 256
    assert report["rounds"][1]["topup"]["target_rows"] == 256
    assert report["rounds"][1]["topup"]["added_rows"] > 0


def check(binary, output, name, schema, workload):
    args = [
        binary, "--run-kind", "smoke", "--output", str(output / name),
        "--schema", f"test/bench/workloads/{schema}.sql",
        "--workload", f"test/bench/workloads/{workload}.toml",
        "--preload-rows", "128", "--batch-rows", "4", "--read-qps", "4",
        "--write-batches-per-sec", "2", "--round-seconds", "3",
        "--insert-weight", "75", "--update-weight", "0",
        "--correct-weight", "14", "--delete-weight", "11",
    ]
    proc, directory, report = run_bench(args)
    assert proc.returncode == 0, (report.get("failure"), [r["findings"] for r in report["rounds"]])
    assert report["schema_version"] == 1 and report["capacity_verdict"] == "not_applicable"
    assert report["status"] == report["checks"]["status"] == "pass"
    assert report["preload"]["confirmed_rows"] == 128 and len(report["rounds"]) == 2
    assert_round_accounting(directory, report)
    assert all(report["rounds"][1]["operations"][f"write/{op}"]["completed"] for op in ("insert", "correct", "delete"))
    if workload == "behavior":
        assert report["physical_columns"] == (650 if name == "wide" else 10)
        assert report["rounds"][1]["path_activation"] is not None
        assert report["checks"]["history_check"] is True
        dist = report["preload"]["generated_attributes"]["generated_rows_by_field_count"]
        assert sum(dist[5:]) > 0, f"expected multi-attribute behavior rows, got {dist}"
        assert report["preload"]["generated_attributes"]["configured_experiment_variants"] == 8
    return [(r["planned_trace_sha256"], r["window"], r["end_workload_rows"], r["generated_attributes"]) for r in report["rounds"]]


if __name__ == "__main__":
    executable, destination = sys.argv[1:]
    output = Path(destination)
    check_device_rich(executable, output)
    check_row_steps(executable, output)
    dynamic = check(executable, output, "behavior", "behavior", "behavior")
    physical = check(executable, output, "wide", "behavior-wide", "behavior")
    assert dynamic == physical, "paired arms scheduled different logical traffic"

    # A missed arrival must survive reporting and fail the run.
    failed = subprocess.run([
        executable, "--output", str(output / "overload"), "--preload-rows", "16",
        "--read-qps", "10000", "--read-concurrency", "1", "--queue-slots", "1",
        "--round-seconds", "1", "--deadline-seconds", "10",
    ], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    print(failed.stdout, end="")
    assert failed.returncode != 0 and "Report directory: " in failed.stdout
    root = Path(failed.stdout.split("Report directory: ")[-1].strip())
    rejected = json.loads((root / "report.json").read_text())
    assert rejected["run_kind"] == "smoke" and rejected["capacity_verdict"] == "not_applicable"
    assert rejected["status"] == "fail" and rejected["first_failing_round"] == 1
    assert any(f["code"] == "unsent" for f in rejected["rounds"][0]["findings"])
