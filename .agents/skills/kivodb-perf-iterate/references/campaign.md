# Campaign instruments and record formats

## Instrument Profiles

Pick the profile matching the campaign's measurement level ([measurement guide](../../kivodb-performance-design/references/measurement.md) §1–§2):

| Level | Contract lock | Inspect / Compare | Tier 2 standard | Ledger |
| --- | --- | --- | --- | --- |
| System capacity (`kivodb-bench --run-kind performance`) | `run_kind`, `schema_sha256`, `workload_sha256`, `planned_trace_sha256`, `seed`, `instance_type`, `allocator`, verdict thresholds | `bench_ledger.py inspect` + `compare_bench.py` | Real-environment `kivodb-bench --run-kind performance` | `bench_ledger.py record` |
| Local integrated smoke (`kivodb-bench --run-kind smoke`, `profile_*`) | Exact command, release profile, feature flags, fixture size, SeaweedFS/memory backend | `bench_ledger.py inspect` + `compare_bench.py` or `compare_logs.py` | Sequential release run (5+ samples for noisy timings, or label `"one sample"`, `M5`) | `bench_ledger.py record` or generic `results.tsv` |
| Component profile (`wal_prepare`, `f3_directory_cost`, hash probe) | Exact bench/test target, env vars (`F3_*`), release profile, host, CPU isolation | `compare_logs.py` + `sample`/`perf` | Sequential release run (5+ samples, median and spread) | Generic `results.tsv` |
| Deterministic model (`compaction_matrix`) | Fixture seed, matrix inputs, fidelity check (`M7`) | `compare_matrix.py` | Deterministic zero-tolerance counter comparison (`M5`) | Generic `results.tsv` |

### `kivodb-bench` Adapter Commands

Replace angle-bracket placeholders before running commands. Verify command,
environment, sample count, profile, fixture changes, and any other settings
outside the script's lock keys separately. The preflight checks workload files,
round thresholds, Cargo default and mimalloc configuration, and probe markers.
Use `--base-ref` to include changes since a campaign baseline.

```sh
# 1. Preflight check before Tier 1 tests or Tier 2 runs
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py preflight --mode optimize

# 2. Inspect stage costs, normalized per-unit work, lag, and spike intervals
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  inspect tmp/<task-name>/<run-id>/report.json --intervals tmp/<task-name>/<run-id>/intervals.jsonl

# 3. Verify locked contract before trusting Tier 2 numbers
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  check-contract tmp/<task-name>/<baseline-run-id>/report.json tmp/<task-name>/<run-id>/report.json

# 4. Compare baseline and candidate stage deltas
python3 .agents/skills/kivodb-performance-design/scripts/compare_bench.py \
  tmp/<task-name>/<baseline-run-id>/report.json tmp/<task-name>/<run-id>/report.json

# 5. Append a validated ledger row (--evidence required unless status=baseline)
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  record tmp/<task-name>/results.tsv tmp/<task-name>/<run-id>/report.json \
  --baseline tmp/<task-name>/<baseline-run-id>/report.json \
  --iter <N> --ref <commit-or-tag> --layer <mechanism|layout|local|probe|cleanup> \
  --status <keep|discard|probe> --evidence tmp/<task-name>/<prev-best-run-id>/report.json \
  --hypothesis "<short hypothesis>"
```

For a failed Tier 1 with no report, omit the report argument. Use the
actual failure log as evidence. The ledger records unavailable fields as
`-`. This mode only accepts `discard`, `invalid`, and `crash`. For a contract
mismatch, use `invalid` with the mismatch log and retain both reports.

```sh
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  record tmp/<task-name>/results.tsv --iter <N> --ref <patch-tag> \
  --layer local --status discard --evidence tmp/<task-name>/logs/iter-<N>-tier1.log \
  --hypothesis "<hypothesis and failed check>"
```

### Generic `results.tsv` Schema (Non-`kivodb-bench` Campaigns)

Use these tab-separated columns for component profiles, `profile_*` tests, or deterministic models:

```text
iter	ref	run_id	primary_metric	key_counter	bg_or_shift_metric	rss_mib	cpu_s	layer	status	evidence	hypothesis
```

## Cost budget example

```markdown
| Stage | Semantic lower bound | Current architecture estimate | Key assumptions |
| --- | --- | --- | --- |
| Write WAL (`I`) | 1 sequential append + 1 `fsync` per group | +1 encode copy, +1 commit-queue handoff | 100 rows/batch, 10 batches/group |
| Query scan | 1 footer (cached) + 1 pruned segment (~64 KiB) | +1 CRC pass on cached bytes, +tail merge | 1% selectivity, warm cache |
```

## Handoff format

```markdown
# Handoff: <task-name>
- Workload & completion point: <data size, R/W ratio, concurrency, working set; completion at I/Q/C/batch/EOS>
- Target: <primary metric, passing bounds, resource limits>
- Execution: <mode, approved runner and budget, iteration cap, consecutive-discard limit>
- Locked baseline: <run_id or log path> (<contract hashes/env/profile/samples>)
- Current best: iter=<N>, ref=<commit/tag>, run_id=<id>, primary=<val>, bg_or_drain=<val>, rss_mib=<M>
- Scope: editable=<paths>; immutable=<thresholds, TOMLs, fixtures, Cargo.toml defaults>
- Cost budget vs actual gaps: <1-3 bullets: stage, expected vs actual, measured share, gap type (extra work / unit cost / wait)>
- Dead ends (do not retry): <1-5 bullets with iter/run_id and why discarded>
- Next hypothesis & layer: <evidence path + Amdahl ceiling, layer (mechanism/layout/local/probe/cleanup), falsifiable hypothesis, generalization check, predicted counter + metric delta, blast radius>
```
