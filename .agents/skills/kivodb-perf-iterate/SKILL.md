---
name: kivodb-perf-iterate
description: Run multi-round performance optimization loops grounded in expected-vs-actual cost modeling, fresh measurement evidence, anti-overfitting generalization checks, layered modifications, two-tier gating, experiment ledgers (`results.tsv`), and cross-session `HANDOFF.md`. Use for any multi-iteration tuning campaign across `kivodb-bench` (`performance` or `smoke`), component profiles (`wal_prepare`, `f3_directory_cost`, `profile_*`), or deterministic models (`compaction_matrix`).
---

# KivoDB Iterative Performance Optimization Loop

This skill governs multi-round performance optimization campaigns across all KivoDB measurement levels. It follows one core principle from *Understanding Software Dynamics*:

> First define what the system should pay to finish the work, then measure what it actually pays, and explain the gap before changing code.

This skill owns the **campaign loop**: contract locking, expected-cost budgeting, fresh-evidence gating, anti-overfitting and anti-sprawl guardrails, modification-layer selection, two-tier gating, work-shift checks, `results.tsv`, and cross-session `HANDOFF.md`.
Use [`kivodb-performance-design`](../kivodb-performance-design/SKILL.md) for the 10 coding practices, `M1`–`M10` measurement discipline, counter definitions (`references/measurement.md`), and comparison scripts (`compare_bench.py`, `compare_logs.py`, `compare_matrix.py`).
Use [`kivodb-rust-style`](../kivodb-rust-style/SKILL.md) for Rust code, module boundaries, and concurrency rules.

## 1. Define Workload, Contract Lock, and Anti-Overfitting Rules

Create a task directory `tmp/<task-name>/` with `logs/`, `cost-budget.md`, `results.tsv`, and `HANDOFF.md`. Never place loose experiment files directly under `tmp/`.

Before editing code, fix six items in `HANDOFF.md`:

1. **Useful work and workload shape**: Record data volume, read/write ratio, concurrency, and active working set size.
2. **Primary metric and completion point**: Name one primary metric (such as worst `p99` latency, passing capacity round, throughput, or bytes read per query) and its completion point (`I`, `Q`, `C`, first result batch, or end of stream).
3. **Immutable baseline**: Record the baseline artifact path and log iteration `0` (`status = baseline`) in `tmp/<task-name>/results.tsv`. Never overwrite baseline files (`M3`).
4. **Evaluator contract**: Lock the benchmark command, host/environment, release profile, seed, sample count, and verdict thresholds (see [Instrument Profiles](#instrument-profiles)).
5. **Editable vs immutable scope**:
   - **Editable**: General-purpose `src/` modules and their unit or structural guard tests.
   - **Immutable**: Verdict thresholds (`test/bench/mixed/round.rs`), workload and engine TOML/SQL files (`test/bench/workloads/`), benchmark fixtures, and `Cargo.toml` default features or allocator settings.
   - **Strict `probe` isolation**: A `probe` iteration may add lock-free diagnostic counters to `src/` only to close a confirmed measurement blind spot. Never mix a `probe` with an optimization edit in the same iteration. Mark every temporary probe block with `// PERF_PROBE: <reason>`, record its run with `--layer probe --status probe`, and remove all `PERF_PROBE:` code before starting the next optimization iteration (unless explicitly reviewed and promoted to permanent telemetry without the marker).
6. **Target, stop cap, and execution mode**:
   - State the numeric target outcome, maximum iterations, and consecutive-discard stop limit (default: `3`).
   - **Semi-autonomous (default)**: Complete cost modeling, diagnosis, implementation, and Tier 1 local gates, then pause when Tier 2 requires user-triggered cloud runs or external resources.
   - **Autonomous (opt-in only)**: Allowed only after the user approves a dedicated `git worktree` and experiment branch, the exact runner command, round cap, and spend or time limit. Never run `git reset --hard` on the main checkout or a dirty working tree.

### Anti-Overfitting and Anti-Sprawl Guardrails (Binding Every Iteration)

- **No benchmark-specific shortcuts**: Never branch on or tune magic constants for a specific benchmark's table name, column name, SQL query text, dynamic attribute path, fixed batch size, fixed round count, or synthetic key distribution. Every optimization must reflect a general database cost property.
- **No band-aid patch sprawl**: Do not layer ad-hoc local `if` bypasses around a slow path when the mechanism itself can be simplified or fixed. Do not introduce a new configuration knob unless operators have a cross-workload reason to tune it (`kivodb-rust-style`, `references/module-design.md` §1.6).
- **No wheel-reinvention outside adopted frameworks**: Use an adopted framework or library's native capabilities, extension interfaces, and configuration before writing custom logic. Respect upstream invariants and best practices. Build a custom mechanism or generic data structure outside the framework only when fresh measurements prove that the native path cannot satisfy a required contract.
- **One bottleneck, one layer per iteration**: Never bundle multiple speculative changes into one iteration. Keep each edit minimal, localized to the owning module, and cleanly revertible.

## 2. Establish Expected Cost

Before changing code, write a stage-by-stage cost budget in `tmp/<task-name>/cost-budget.md`. State every assumption and order of magnitude explicitly (`M1`).

Split the budget into two columns for each stage:

1. **Semantic lower bound**: Minimum work required to satisfy the completion point — rows and bytes that must be read or written, required durable flushes or remote requests (`GET`/`PUT`), and mandatory serial dependencies.
2. **Current architecture cost**: Extra scans, copies, encodings, checksums, serialization passes, and thread handoffs added by the current design.

Keep the budget compact (one Markdown table per hot path):

```markdown
| Stage | Semantic lower bound | Current architecture estimate | Key assumptions |
| --- | --- | --- | --- |
| Write WAL (`I`) | 1 sequential append + 1 `fsync` per group | +1 encode copy, +1 commit-queue handoff | 100 rows/batch, 10 batches/group |
| Query scan | 1 footer (cached) + 1 pruned segment (~64 KiB) | +1 CRC pass on cached bytes, +tail merge | 1% selectivity, warm cache |
```

Update `cost-budget.md` only when the workload contract changes or a kept iteration alters the architecture.

## 3. Measure Actual Execution (Fresh Evidence Gate)

Never dump raw multi-megabyte `intervals.jsonl` files or verbose test logs into context. Extract compact digests with `bench_ledger.py inspect` or the matching comparison script instead.

**Hard pre-edit rule — no fresh measurement, no `src/` edit:**
- Every optimization iteration must start from a **fresh measurement of the current best revision** (not an earlier iteration's profile from before the last `keep` changed the bottleneck profile).
- Never chain two speculative `src/` edits back-to-back without re-measuring the current best revision first.

Collect three complementary views using the counters and profilers defined in [`kivodb-performance-design/references/measurement.md`](../kivodb-performance-design/references/measurement.md) (§5–§6):

1. **Stage cost**: Per-thread CPU seconds, stage microsecond deltas, and `sample`/`perf` stack shares.
2. **Normalized work counters**: Actual operations and bytes per unit of useful work (files, opens, scanned/CRC bytes, WAL syncs, base files per mutation, upload bytes).
3. **Critical-request timeline**: Where slow requests spend wall time and whom they wait on (scheduling wait, `W_wait` admission, lock/blocking queues, `I - Q` / `Q - C` watermark lag, or remote I/O).

If existing counters cannot separate two candidate causes or quantify unit work, run a dedicated `probe` iteration first instead of guessing.

## 4. Explain the Gap Between Expected and Actual

Rank findings from the fresh measurement in strict priority order:

1. **Correctness and hard failures**: `checks.status != "pass"`, engine errors (such as query memory exhaustion), `admission_timeouts`, `timeouts`, and `unsent`.
2. **Capacity wall**: `first_failing_round` and its `findings`, or the first load point that misses the target.
3. **Expected-vs-actual gap**: Compare Step 3 measurements against `cost-budget.md` and classify the dominant gap into one primary category:
   - **Extra work**: Actual counts or bytes exceed the expected budget (redundant scans, relookups, re-hashing, extra copies, excess remote requests).
   - **High unit cost**: CPU-seconds or allocations per unit of work exceed expectation.
   - **Critical-path wait**: Requests stall on serial dependencies, queues, permits, locks, watermarks, or background work (`M8`).

**Amdahl ceiling check**: Compute the measured share of the candidate bottleneck in the primary metric or total CPU, and state the theoretical upper bound if that gap closed completely. Do not start an iteration on a gap whose Amdahl ceiling sits inside run-to-run noise unless it resolves a hard failure.

Write **one falsifiable hypothesis** per iteration citing the exact evidence artifact path, measured share, trigger condition, code location, and predicted counter + metric delta.

## 5. Choose the Modification Layer

Evaluate candidate fixes in strict leverage order and select the highest layer that removes the confirmed gap cleanly:

1. **Execution mechanism (`mechanism`)**: Change scheduling, batching, protocol boundaries, retry retention, or critical sections to eliminate whole classes of work or serial waits.
2. **Data layout (`layout`)**: Change physical layout, pruning metadata, column projection, or columnar encoding to read, write, or decode fewer bytes.
3. **Local implementation (`local`)**: Lower per-unit CPU or allocation cost for unavoidable work (`kivodb-performance-design/references/rust-practices.md`).

Record a concrete 7-line plan in `HANDOFF.md` before editing:
- **Evidence**: Exact artifact path (`tmp/<task-name>/...`) from the current best revision + measured counter/CPU share.
- **Amdahl ceiling**: Maximum theoretical gain on the primary metric if this gap closes.
- **Layer**: `mechanism` | `layout` | `local` | `probe` | `cleanup`.
- **Framework & library fit**: Name the adopted framework or crate that owns this responsibility. State which native interface or capability the change uses, or cite the measurement proving why the native path cannot work.
- **Generalization check**: Why the change improves general KivoDB workloads rather than only the locked benchmark, and which cross-workload smoke cases will verify it.
- **Blast radius**: Coupled paths, producer/reader pairs, and shared resource partitions (`M_maint`, `M_write`, `W_wait`, `M_query`, `M_cache`).
- **Verification counters**: Exact counters and `M9` structural guard assertions that must move.

## 6. Re-Measure, Check Generalization & Work Shifting, and Advance

Run changes through the two-tier gate ratchet. Never spend an expensive Tier 2 run on an unverified edit.

### Tier 1: Local Fast Preflight (Required Every Iteration)

Redirect verbose Cargo and benchmark output to `tmp/<task-name>/logs/iter-<N>-*.log` and inspect only summary lines or the last 50 lines on failure.

1. Run `bench_ledger.py preflight` (`--mode optimize`, or `--mode probe` during a probe iteration) to confirm immutable evaluator files are untouched and zero `PERF_PROBE:` markers remain in optimize mode.
2. Run the repository gates from `AGENTS.md` (`cargo fmt --check`, `cargo build --locked`, `deslop-please --allow .agents/deslop-allow`, `python3 scripts/check-repo-invariants.py`).
3. Run focused unit tests for the touched modules.
4. Add or update a deterministic `M9` structural guard test proving the target work disappeared, and confirm it fails without the fix.
5. **Local integrated & cross-workload generalization check**: When changes touch general read, write, cache, index, or scheduling paths, run local integrated verification — including multiple distinct scenarios via `test/bench/mixed/smoke.py` (against SeaweedFS via `make e2e-up` ... `make e2e-clean`) or the relevant `profile_*` tests — to confirm the predicted counter shift locally and verify no overfitting to one schema or query family.

Failure handling in Tier 1:
- **Typo, import, or trivial test mistake**: Fix and re-run once.
- **Broken hypothesis, failed preflight/invariant gate, or failed generalization check**: Undo only this iteration's edits, record a `discard` row in `results.tsv` (with `--evidence`), log the dead end in `HANDOFF.md`, and form a new hypothesis without running Tier 2.

### Tier 2: Authoritative Benchmark Run

Run Tier 2 only after Tier 1 passes. When results arrive:

1. Verify evaluator contract compatibility against the locked baseline (`bench_ledger.py check-contract` for `kivodb-bench`, or exact command/env/fixture/sample parity for profiles). If drift occurs, mark the run `invalid` and stop until resolved.
2. Compare against both the baseline and the current best run (`compare_bench.py`, `compare_logs.py`, or `compare_matrix.py`).
3. Append one row to `tmp/<task-name>/results.tsv` with `--evidence` pointing to the motivating measurement artifact from Step 3.

### Keep, Discard, or Simplify Decision

Evaluate every Tier 2 run in strict lexicographic order against the current best run:

1. **Hard integrity gate**: Discard immediately if correctness fails (`checks.status != "pass"`), any contract hash or threshold drifted, or any boundary verification was weakened.
2. **Generalization and cleanliness gate**: Discard immediately if the diff introduces benchmark-specific special cases, bypasses an adopted framework or hand-rolls a generic data structure without recorded proof, leaves any `PERF_PROBE:` marker in optimize mode, fails `deslop-please` or `check-repo-invariants.py`, or regresses non-target workloads in `smoke.py`.
3. **Capacity and error gate**:
   - Strictly higher passing capacity (`highest_passing_round` or `capacity_verdict == "passed"` when current best failed) with zero earlier-round regressions -> **keep**.
   - Same passing capacity, zero earlier regressions, and strictly fewer hard failures (`errors + timeouts + unsent`) -> **keep**.
4. **Counter-backed metric and work-shift gate**:
   - Verify the predicted counter moved in the predicted direction and the primary metric improved clearly above run-to-run noise.
   - **Check for work shifting**: Inspect `drain_ms`, background thread CPU, `I - Q` / `Q - C` lag, `index_backlog_bytes`, `uncheckpointed_bytes`, `upload_attempt_bytes`, `scan_bytes`, `peak_rss_bytes`, and `peak_disk_bytes`. Reject changes that improve foreground latency only by hiding unpaid debt in background queues, drain time, memory, or amplification unless the user explicitly approves that trade-off.
   - If the primary metric is equal or worse, or gain sits within noise with no counter explanation -> **discard** and revert this iteration's edits cleanly.
5. **Simplicity tie-breaker**:
   - Equivalent metrics with fewer lines or simpler structure -> **keep** (`layer = cleanup`).
   - Complex local hack yielding marginal or noise-level gain -> **discard**.

Report every regression separately with its number and cause (`M10`). Never hide a per-operation, background, or earlier-round regression behind an average.

### Close the Loop and Periodic Convergence

- After every kept or informative Tier 2 run, update measured actuals in `tmp/<task-name>/cost-budget.md` and refresh `HANDOFF.md`. Start the next iteration from a **fresh measurement** of the new current best.
- **Anti-sprawl convergence pass**: After every 2–3 consecutive `keep` iterations (and before final delivery), review cumulative `git diff --stat` against the campaign start. If overlapping fast paths, dead branches, or duplicated helpers accumulated, run a dedicated `layer = cleanup` iteration before adding further optimizations.

## Instrument Profiles

Pick the profile matching the campaign's measurement level (`kivodb-performance-design/references/measurement.md` §1–§2):

| Level | Contract lock | Inspect / Compare | Tier 2 standard | Ledger |
| --- | --- | --- | --- | --- |
| System capacity (`kivodb-bench --run-kind performance`) | `run_kind`, `schema_sha256`, `workload_sha256`, `planned_trace_sha256`, `seed`, `instance_type`, `allocator`, verdict thresholds | `bench_ledger.py inspect` + `compare_bench.py` | Real-environment `kivodb-bench --run-kind performance` | `bench_ledger.py record` |
| Local integrated smoke (`kivodb-bench --run-kind smoke`, `profile_*`) | Exact command, release profile, feature flags, fixture size, SeaweedFS/memory backend | `bench_ledger.py inspect` + `compare_bench.py` or `compare_logs.py` | Sequential release run (5+ samples for noisy timings, or label `"one sample"`, `M5`) | `bench_ledger.py record` or generic `results.tsv` |
| Component profile (`wal_prepare`, `f3_directory_cost`, hash probe) | Exact bench/test target, env vars (`F3_*`), release profile, host, CPU isolation | `compare_logs.py` + `sample`/`perf` | Sequential release run (5+ samples, median and spread) | Generic `results.tsv` |
| Deterministic model (`compaction_matrix`) | Fixture seed, matrix inputs, fidelity check (`M7`) | `compare_matrix.py` | Deterministic zero-tolerance counter comparison (`M5`) | Generic `results.tsv` |

### `kivodb-bench` Adapter Commands

```sh
# 1. Preflight check before Tier 1 tests or Tier 2 runs
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py preflight --mode optimize

# 2. Inspect stage costs, normalized per-unit work, lag, and spike intervals
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  inspect tmp/<run-id>/report.json --intervals tmp/<run-id>/intervals.jsonl

# 3. Verify locked contract before trusting Tier 2 numbers
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  check-contract tmp/<baseline-run-id>/report.json tmp/<run-id>/report.json

# 4. Compare baseline and candidate stage deltas
python3 .agents/skills/kivodb-performance-design/scripts/compare_bench.py \
  tmp/<baseline-run-id>/report.json tmp/<run-id>/report.json

# 5. Append a validated ledger row (--evidence required unless status=baseline)
python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py \
  record tmp/<task-name>/results.tsv tmp/<run-id>/report.json \
  --baseline tmp/<baseline-run-id>/report.json \
  --iter <N> --ref <commit-or-tag> --layer <mechanism|layout|local|probe|cleanup> \
  --status <keep|discard|probe> --evidence tmp/<prev-best-run-id>/report.json \
  --hypothesis "<short hypothesis>"
```

### Generic `results.tsv` Schema (Non-`kivodb-bench` Campaigns)

Use these tab-separated columns for component profiles, `profile_*` tests, or deterministic models:

```text
iter	ref	run_id	primary_metric	key_counter	bg_or_shift_metric	rss_mib	cpu_s	layer	status	evidence	hypothesis
```

## Stop Conditions and `HANDOFF.md`

Stop the campaign and report to the user when any condition triggers:

- The target outcome passes on Tier 2 with zero unexplained regressions, benchmark-specific shortcuts, or hidden work shifts.
- The configured iteration cap is reached.
- Consecutive Tier 2 or Tier 1 `discard` iterations hit the stop limit (default: `3`) without a new confirmed probe.
- Contract verification detects evaluator or workload drift.
- An external blocker (environment failure, missing credentials, or required contract change) appears.

Refresh `tmp/<task-name>/HANDOFF.md` (keep under 40 lines) after every Tier 2 evaluation and before starting a fresh session instead of compacting mid-campaign:

```markdown
# Handoff: <task-name>
- Workload & completion point: <data size, R/W ratio, concurrency, working set; completion at I/Q/C/batch/EOS>
- Target: <primary metric, passing bounds, resource limits>
- Locked baseline: <run_id or log path> (<contract hashes/env/profile/samples>)
- Current best: iter=<N>, ref=<commit/tag>, run_id=<id>, primary=<val>, bg_or_drain=<val>, rss_mib=<M>
- Scope: editable=<paths>; immutable=<thresholds, TOMLs, fixtures, Cargo.toml defaults>
- Cost budget vs actual gaps: <1-3 bullets: stage, expected vs actual, measured share, gap type (extra work / unit cost / wait)>
- Dead ends (do not retry): <1-5 bullets with iter/run_id and why discarded>
- Next hypothesis & layer: <evidence path + Amdahl ceiling, layer (mechanism/layout/local/probe/cleanup), falsifiable hypothesis, generalization check, predicted counter + metric delta, blast radius>
```

## Final Delivery and Cleanup

When stopping:

1. Run `bench_ledger.py preflight --mode optimize` (confirming zero leftover `PERF_PROBE:` markers and intact evaluator files) plus all applicable repository verification gates from `AGENTS.md` (including `cargo test --locked`, `cargo clippy --locked --all-targets -- -D warnings`, and `make e2e` if object-store or upload paths changed).
2. Present: baseline vs final best comparison (`compare_bench.py` / `compare_logs.py` / `compare_matrix.py`), remaining expected-vs-actual gaps from `cost-budget.md`, full `tmp/<task-name>/results.tsv`, `git diff --stat`, top 3 contributing wins by modification layer, cross-workload generalization checks run, any regressions or work shifts, and unrun checks.
3. Clean up disposable local fixtures (`make e2e-clean`, temporary smoke output directories) while keeping `tmp/<task-name>/cost-budget.md`, `results.tsv`, `HANDOFF.md`, `progress.md`, and baseline/best artifact directories.
