"""Exercise the benchmark binary and validate its reports against a local S3 fixture."""
import json
import os
from pathlib import Path
import subprocess
import sys


def check(binary, output, name, schema, workload):
    args = [
        binary, "--run-kind", "smoke", "--output", str(output / name),
        "--schema", f"test/bench/workloads/{schema}.sql",
        "--workload", f"test/bench/workloads/{workload}.toml",
        "--preload-rows", "128", "--batch-rows", "4", "--read-qps", "4",
        "--write-batches-per-sec", "2", "--round-seconds", "3",
        "--insert-weight", "75", "--correct-weight", "14", "--delete-weight", "11",
    ]
    proc = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=os.environ)
    print(proc.stdout, end="", flush=True)
    if proc.stderr:
        print(proc.stderr, end="", file=sys.stderr, flush=True)
    assert "Report directory: " in proc.stdout, f"benchmark failed before reporting (exit {proc.returncode})"
    directory = Path(proc.stdout.split("Report directory: ")[-1].strip())
    report = json.loads((directory / "report.json").read_text())
    assert proc.returncode == 0, (report.get("failure"), [r["findings"] for r in report["rounds"]])
    assert report["schema_version"] == 1 and report["capacity_verdict"] == "not_applicable"
    assert report["status"] == report["checks"]["status"] == "pass"
    assert report["preload"]["confirmed_rows"] == 128 and len(report["rounds"]) == 2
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
    check(executable, output, "fault", "device", "fault")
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
