---
name: kivodb-perf-iterate
description: Run multi-round performance optimization loops grounded in expected-vs-actual cost modeling, gap attribution, layered modifications, two-tier gating, experiment ledgers (`results.tsv`), and cross-session `HANDOFF.md`. Use for any multi-iteration tuning campaign across `kivodb-bench` (`performance` or `smoke`), component profiles (`wal_prepare`, `f3_directory_cost`, `profile_*`), or deterministic models (`compaction_matrix`).
---

# KivoDB Iterative Performance Optimization Loop

This skill governs multi-round performance optimization campaigns across all KivoDB measurement levels. It follows one core principle from *Understanding Software Dynamics*:

> First define what the system should pay to finish the work, then measure what it actually pays, and explain the gap before changing code.

Use [`kivodb-performance-design`](../kivodb-performance-design/SKILL.md) for the 10 performance coding practices, `M1`–`M10` measurement discipline, instrument catalogs (`references/measurement.md`), and comparison scripts (`compare_bench.py`, `compare_logs.py`, `compare_matrix.py`). Use [`kivodb-rust-style`](../kivodb-rust-style/SKILL.md) for all Rust code and concurrency edits. This skill owns the six-step iteration loop, cost-budget discipline, modification-layer selection, two-tier gating, work-shift checks, experiment ledger, and cross-session handoff.

## 1. Define Workload, Completion Point, and Contract Lock

Create a task directory `tmp/<task-name>/` with `logs/`, `cost-budget.md`, `results.tsv`, and `HANDOFF.md`. Never place loose experiment files directly under `tmp/`.

Before editing code, fix six items in `HANDOFF.md`:

1. **Useful work and workload shape**: Record the data volume, read/write ratio, concurrency, and active working set size.
2. **Primary metric and completion point**: Name one primary metric (such as worst `p99` latency, passing capacity round, throughput, or bytes read per query) and the exact completion point — ingested (`I`), indexed (`Q`), checkpointed (`C`), first result batch, or end of stream.
3. **Immutable baseline**: Record the baseline artifact path and log it as iteration `0` (`status = baseline`) in `tmp/<task-name>/results.tsv`. Never overwrite baseline files (`M3`).
4. **Evaluator contract**: Lock the exact benchmark command, host/environment, release profile, seed, sample count, and verdict thresholds (see [Instrument Profiles](#instrument-profiles)).
5. **Editable vs immutable scope**:
   - **Editable**: Target `src/` modules and their unit or structural tests.
   - **Immutable**: Verdict thresholds (such as `test/bench/mixed/round.rs`), workload and engine TOML files, schema SQL files, benchmark fixtures, and `Cargo.toml` default features or allocator settings.
   - **Exception for probes**: A dedicated `probe` iteration may add lock-free diagnostic counters to `src/` and export them in benchmark runners, provided it never weakens any correctness or verdict check.
6. **Target, stop cap, and execution mode**:
   - State the numeric target outcome, maximum iterations, and consecutive-discard stop limit (default: `3`).
   - **Semi-autonomous (default)**: Complete cost modeling, diagnosis, implementation, and Tier 1 local gates, then pause when Tier 2 requires user-triggered cloud runs or external resources.
   - **Autonomous (opt-in only)**: Allowed only after the user approves a dedicated `git worktree` and experiment branch, the exact runner command, round cap, and spend or time limit. Never run `git reset --hard` on the main checkout or a dirty working tree.

## 2. Establish Expected Cost

Before changing code, write a stage-by-stage cost budget in `tmp/<task-name>/cost-budget.md`. State every assumption and order of magnitude explicitly (`M1`).

Split the budget into two columns for each stage:

1. **Semantic lower bound**: The minimum work required to satisfy the completion point — rows and bytes that must be read or written, required durable flushes or remote requests (`GET`/`PUT`), and mandatory serial dependencies.
2. **Current architecture cost**: Extra scans, copies, encodings, checksums, serialization passes, and thread handoffs added by the current design.

Keep the budget compact (one Markdown table per hot path):

```markdown
| Stage | Semantic lower bound | Current architecture estimate | Key assumptions |
| --- | --- | --- | --- |
| Write WAL (`I`) | 1 sequential append + 1 `fsync` per group | +1 encode copy, +1 commit-queue handoff | 100 rows/batch, 10 batches/group |
| Query scan | 1 footer (cached) + 1 pruned segment (~64 KiB) | +1 CRC pass on cached bytes, +tail merge | 1% selectivity, warm cache |
```

Update `cost-budget.md` only when the workload contract changes or a kept iteration alters the architecture.

## 3. Measure Actual Execution

Never dump raw multi-megabyte `intervals.jsonl` files or verbose test logs into context. Extract compact digests with the matching instrument script instead.

Collect three complementary views for every measured run:

1. **Stage cost**: CPU-seconds or stage microsecond deltas (`thread_cpu_seconds`, `WriteTable::{write_totals, index_sample, checkpoint_sample, read_sample}`, `Database::cache_sample()`, and `sample`/`perf` profiles).
2. **Normalized work counters**: Actual operations and bytes per unit of useful work (for example, `scan_files`, `scan_opens`, `scan_bytes`, and `scan_crc_bytes` per query; `write_wal_sync_calls`, `write_mutation_base_files`, and `upload_attempt_bytes` per write batch or written row).
3. **Critical-request timeline**: Where slow requests spend wall time and whom they wait on — open-loop scheduling (`latency - engine_latency`, `scheduling`), admission or write credits (`W_wait`), lock or blocking queues (`read_blocking_queue_us`, `put_prepare_queue_us`, `put_commit_queue_us`), watermark waits (`index_wait`, `I - Q` or `Q - C` lag), or remote I/O.

If existing counters cannot separate two candidate causes or cannot quantify unit work, run a dedicated `probe` iteration first instead of guessing.

## 4. Explain the Gap Between Expected and Actual

Rank findings in strict priority order:

1. **Correctness and hard failures**: `checks.status != "pass"`, engine errors (such as `engine resource exhausted: query memory`), `admission_timeouts`, `timeouts`, and `unsent`.
2. **Capacity wall**: The first failing round (`first_failing_round`) and its `findings`, or the first load point that misses the target.
3. **Expected-vs-actual gap**: Compare Step 3 measurements against `cost-budget.md` and classify the dominant gap into one primary category:
   - **Extra work**: Actual counts or bytes exceed the expected budget (redundant scans, relookups, re-hashing, extra copies, excess remote requests).
   - **High unit cost**: CPU-seconds or allocations per unit of work exceed expectation.
   - **Critical-path wait**: Requests stall on serial dependencies, queues, permits, locks, watermarks, or background work (`M8`).

Quantify whole-system impact before picking a target: estimate the maximum improvement on the primary metric if this gap closes. Do not spend an iteration on a gap that moves the primary metric only within noise.

Write **one falsifiable hypothesis** per iteration:
- Name the gap category, trigger condition, and exact code location.
- Predict which normalized work counter or wait counter will drop, by roughly how much, and how the primary metric should respond.

## 5. Choose the Modification Layer

Before writing code, evaluate candidate fixes in strict leverage order and select the highest layer that removes the confirmed gap:

1. **Execution mechanism (`mechanism`)**: Change scheduling, batching, protocol boundaries, retry retention, or critical sections to eliminate whole classes of work or serial waits.
2. **Data layout (`layout`)**: Change physical layout, pruning metadata, column projection, or columnar encoding to read, write, or decode fewer bytes.
3. **Local implementation (`local`)**: Lower per-unit CPU or allocation cost for unavoidable work (`kivodb-performance-design/references/rust-practices.md`).

Record a concrete 4-line plan in `HANDOFF.md` before editing:
- **Layer**: `mechanism` | `layout` | `local` | `probe` | `cleanup`.
- **Expected gain**: Quantified target delta on the dominant counter and primary metric.
- **Blast radius**: Coupled paths, producer/reader pairs, and shared resource partitions (`M_maint`, `M_write`, `W_wait`, `M_query`, `M_cache`).
- **Verification counters**: Exact counters and structural guard assertions (`M9`) that must move.

## 6. Re-Measure, Check Work Shifting, and Advance

Run changes through the two-tier gate ratchet. Never spend an expensive Tier 2 run on an unverified edit.

### Tier 1: Local Fast Preflight (Required Every Iteration)

Redirect verbose Cargo and benchmark output to `tmp/<task-name>/logs/iter-<N>-*.log` and inspect only summary lines or the last 50 lines on failure.

1. Run `cargo fmt --check`, `cargo build --locked`, and `deslop-please --allow .agents/deslop-allow`.
2. Run focused unit tests for the touched modules.
3. Add or update a deterministic structural guard test (`M9`) that proves the target work disappeared (for example, zero redundant CRC bytes, bounded scans, or bounded memory). Confirm that the test fails without the fix.
4. When changes touch cross-path scheduling, caching, write/index/checkpoint coupling, or read/write contention, run a local integrated check (`kivodb-bench --run-kind smoke` against SeaweedFS via `make e2e-up` ... `make e2e-clean`, or the relevant `profile_*` test) and confirm the predicted counter shift locally.
5. Run `git diff --name-only` to verify that edits stayed inside the declared scope and left evaluator thresholds untouched.

Failure handling in Tier 1:
- **Typo, import, or trivial test mistake**: Fix and re-run once.
- **Broken hypothesis or failed structural guard**: Undo only this iteration's edits, record a `discard` row in `results.tsv`, log the dead end in `HANDOFF.md`, and form a new hypothesis without running Tier 2.

### Tier 2: Authoritative Benchmark Run

Run Tier 2 only after Tier 1 passes. When results arrive:

1. Verify evaluator contract compatibility against the locked baseline before trusting any number (`bench_ledger.py check-contract` for `kivodb-bench`, or exact command/env/fixture/sample parity for profiles). If drift occurs, mark the run `invalid` and stop until it is resolved.
2. Compare against both the baseline and the current best run (`compare_bench.py`, `compare_logs.py`, or `compare_matrix.py`).
3. Append one row to `tmp/<task-name>/results.tsv`.

### Keep, Discard, or Simplify Decision

Evaluate every Tier 2 run in strict lexicographic order against the current best run:

1. **Hard integrity gate**: Discard immediately if correctness fails (`checks.status != "pass"`), if any contract hash or threshold drifted, or if any boundary check was weakened.
2. **Capacity and error gate**:
   - Strictly higher passing capacity (for example, higher `highest_passing_round` or `capacity_verdict == "passed"` when current best failed) with no earlier-round regressions -> **keep**.
   - Same passing capacity, zero earlier regressions, and strictly fewer hard failures (`errors + timeouts + unsent`) -> **keep**.
3. **Counter-backed metric and work-shift gate**:
   - Verify that the predicted counter moved in the predicted direction and that the primary metric improved clearly above run-to-run noise.
   - **Check for work shifting**: Inspect background and deferred-cost indicators — `drain_ms`, background thread CPU, `I - Q` / `Q - C` lag, `index_backlog_bytes`, `uncheckpointed_bytes`, `upload_attempt_bytes`, `scan_bytes`, `peak_rss_bytes`, and `peak_disk_bytes`. Reject changes that improve foreground latency only by hiding unpaid debt in background queues, drain time, memory, or write/read amplification unless the user explicitly approves that trade-off.
   - If the primary metric is equal or worse, or gain sits within noise with no counter explanation -> **discard** and revert this iteration's edits cleanly.
4. **Simplicity tie-breaker**:
   - Equivalent metrics with fewer lines or simpler structure -> **keep** (`layer = cleanup`).
   - Complex hack yielding marginal or noise-level gain -> **discard**.

Report every regression separately with its number and cause (`M10`). Never hide a per-operation, background, or earlier-round regression behind an average.

### Close the Loop

After every kept or informative Tier 2 run, update the measured actuals in `tmp/<task-name>/cost-budget.md` and refresh `HANDOFF.md`. Start the next iteration from the new remaining gap between expected and actual cost.

## Instrument Profiles

Pick the profile that matches the campaign's measurement level (`kivodb-performance-design/references/measurement.md` §1–§2):

| Level | Contract lock | Inspect / Compare | Tier 2 standard | Ledger |
| --- | --- | --- | --- | --- |
| System capacity (`kivodb-bench --run-kind performance`) | `run_kind`, `schema_sha256`, `workload_sha256`, `planned_trace_sha256`, `seed`, `instance_type`, `allocator`, verdict thresholds | `bench_ledger.py inspect` + `compare_bench.py` | Real-environment `kivodb-bench --run-kind performance` | `bench_ledger.py record` |
| Local integrated smoke (`kivodb-bench --run-kind smoke`, `profile_*`) | Exact command, release profile, feature flags, fixture size, SeaweedFS/memory backend | `bench_ledger.py inspect` + `compare_bench.py` or `compare_logs.py` | Sequential release run (5+ samples for noisy timings, or label `"one sample"`, `M5`) | `bench_ledger.py record` or generic `results.tsv` |
| Component profile (`wal_prepare`, `f3_directory_cost`, hash probe) | Exact bench/test target, env vars (`F3_*`), release profile, host, CPU governor/isolation | `compare_logs.py` + `sample`/`perf` | Sequential release run (5+ samples, median and spread) | Generic `results.tsv` |
| Deterministic model (`compaction_matrix`) | Fixture seed, matrix inputs, fidelity check against write path (`M7`) | `compare_matrix.py` | Deterministic zero-tolerance counter comparison (`M5`) | Generic `results.tsv` |

### `kivodb-bench` Adapter Commands

```sh
# 1. Inspect stage costs, normalized per-unit work, lag, and spike intervals
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  inspect tmp/<run-id>/report.json --intervals tmp/<run-id>/intervals.jsonl

# 2. Verify locked contract before trusting Tier 2 numbers
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  check-contract tmp/<baseline-run-id>/report.json tmp/<run-id>/report.json

# 3. Compare baseline and candidate stage deltas
python3 .agents/skills/kivodb-performance-design/scripts/compare_bench.py \
  tmp/<baseline-run-id>/report.json tmp/<run-id>/report.json

# 4. Append a validated ledger row
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  record tmp/<task-name>/results.tsv tmp/<run-id>/report.json \
  --baseline tmp/<baseline-run-id>/report.json \
  --iter <N> --ref <commit-or-tag> --layer <mechanism|layout|local|probe|cleanup> \
  --status <keep|discard|probe> --hypothesis "<short hypothesis>"
```

### Generic `results.tsv` Schema (Non-`kivodb-bench` Campaigns)

Use these tab-separated columns when the campaign runs component profiles, `profile_*` tests, or deterministic models:

```text
iter	ref	run_id	primary_metric	key_counter	bg_or_shift_metric	rss_mib	cpu_s	layer	status	hypothesis
```

## Stop Conditions and `HANDOFF.md`

Stop the campaign and report to the user when any condition triggers:

- The target outcome passes on Tier 2 with zero unexplained regressions or hidden work shifts.
- The configured iteration cap is reached.
- Consecutive Tier 2 or Tier 1 `discard` iterations hit the stop limit (default: `3`) without a new confirmed probe.
- Contract verification detects evaluator or workload drift.
- An external blocker (environment failure, missing credentials, or required contract change) appears.

Refresh `tmp/<task-name>/HANDOFF.md` (keep under 35 lines) after every Tier 2 evaluation and before starting a fresh session instead of compacting mid-campaign:

```markdown
# Handoff: <task-name>
- Workload & completion point: <data size, R/W ratio, concurrency, working set; completion at I/Q/C/batch/EOS>
- Target: <primary metric, passing bounds, resource limits>
- Locked baseline: <run_id or log path> (<contract hashes/env/profile/samples>)
- Current best: iter=<N>, ref=<commit/tag>, run_id=<id>, primary=<val>, bg_or_drain=<val>, rss_mib=<M>
- Scope: editable=<paths>; immutable=<thresholds, TOMLs, fixtures, Cargo.toml defaults>
- Cost budget vs actual gaps: <1-3 bullets: stage, expected vs actual, gap type (extra work / unit cost / wait)>
- Dead ends (do not retry): <1-5 bullets with iter/run_id and why discarded>
- Next hypothesis & layer: <layer (mechanism/layout/local/probe), falsifiable hypothesis, predicted counter + metric delta, blast radius>
```

## Final Delivery and Cleanup

When stopping:

1. Run final repository verification gates matching the changed scope (`cargo fmt --check`, `cargo build --locked`, `cargo clippy --locked --all-targets -- -D warnings`, `deslop-please --allow .agents/deslop-allow`, `cargo test --locked`, and `make e2e` if object-store or upload paths changed).
2. Present: baseline vs final best comparison (`compare_bench.py` / `compare_logs.py` / `compare_matrix.py`), remaining expected-vs-actual gaps from `cost-budget.md`, full `tmp/<task-name>/results.tsv`, `git diff --stat`, top 3 contributing wins by modification layer, any regressions or work shifts, and unrun checks.
3. Clean up disposable local fixtures (`make e2e-clean`, temporary smoke output directories) while keeping `tmp/<task-name>/cost-budget.md`, `results.tsv`, `HANDOFF.md`, `progress.md`, and baseline/best artifact directories.
