---
name: kivodb-perf-iterate
description: Run multi-round KivoDB performance optimization with expected and measured costs, controlled experiments, two-tier gates, an experiment ledger, and cross-session handoff.
---

# KivoDB Iterative Performance Optimization Loop

Follow steps 1–6 in order. Choose implementations within the engineering
contracts and the measured cost model. Do not change the workload or
acceptance criteria to fit an implementation.

Use [`kivodb-performance-design`](../kivodb-performance-design/SKILL.md) for the 10 coding practices, `M1`–`M10` measurement discipline, [counter definitions](../kivodb-performance-design/references/measurement.md), and comparison scripts (`compare_bench.py`, `compare_logs.py`, `compare_matrix.py`).
Use [`kivodb-rust-style`](../kivodb-rust-style/SKILL.md) for Rust code, module boundaries, and concurrency rules.

## 1. Define Workload, Contract Lock, and Anti-Overfitting Rules

Use `tmp/<task-name>/`. Keep evidence in `logs/`, the cost model and measured
gaps in `cost-budget.md`, one decision per experiment in `results.tsv`,
and current state in `HANDOFF.md`. Use `progress.md` for milestones, checks,
and cleanup. Link records instead of copying them. Before the first run,
select the applicable [instrument and record formats](references/campaign.md).

Before editing code, fix six items in `HANDOFF.md`:

1. **Useful work and workload shape**: Record data volume, read/write ratio, concurrency, and active working set size.
2. **Primary metric and completion point**: Name one primary metric (such as worst `p99` latency, passing capacity round, throughput, or bytes read per query) and its completion point (`I`, `Q`, `C`, first result batch, or end of stream).
3. **Immutable baseline**: Record the baseline artifact path and log iteration `0` (`status = baseline`) in `tmp/<task-name>/results.tsv`. Never overwrite baseline files (`M3`).
4. **Evaluator contract**: Lock the benchmark command, host/environment, release profile, seed, sample count, and verdict thresholds.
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

Use one [table per hot path](references/campaign.md#cost-budget-example).
Update the lower bound only when requirements or workload change. Update
the architecture estimate when the workload or retained design changes.
Track actuals and gaps separately after each informative run.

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

Within the performance design order (remove work, reduce unit cost, then
consider bounded parallelism), evaluate layers in this order. Select the
highest layer that cleanly removes the confirmed gap:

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
2. Run the applicable [repository gates](../../repository-guide.md#verification-gates), including focused unit tests for touched modules.
3. For optimizations, add or update a deterministic `M9` guard for the predicted work reduction and confirm it fails without the fix. For a probe, verify counter accuracy, isolation, and unchanged results. For cleanup, verify equivalent structure costs and unchanged behavior. Keep all existing guards.
4. **Local integrated & cross-workload generalization check**: When changes touch general read, write, cache, index, or scheduling paths, run local integrated verification — including multiple distinct scenarios via `test/bench/mixed/smoke.py` (against SeaweedFS via `make e2e-up` ... `make e2e-clean`) or the relevant `profile_*` tests — to verify the predicted counters and rule out specialization to one schema or query family.

Failure handling in Tier 1:
- **Typo, import, or trivial test mistake**: Fix and re-run once.
- **Evaluator drift**: Record `invalid` and stop.
- **Broken hypothesis, other failed preflight/invariant gate, or failed generalization check**: Undo only this iteration's edits, record a `discard` row with the failure log as `--evidence` and no fabricated report, log the dead end in `HANDOFF.md`, and form a new hypothesis without running Tier 2.

### Tier 2: Authoritative Benchmark Run

Run Tier 2 only after Tier 1 passes. When results arrive:

1. Verify the locked baseline with `bench_ledger.py check-contract` for `kivodb-bench` or exact command, environment, fixture, and sample parity for profiles. Check any lock fields outside the script separately. Missing required evidence or drift makes the run `invalid`. Record it and stop.
2. Compare against both the baseline and the current best using the matching comparison script. A capacity run may stop early. Compare every common round and report unmatched rounds.
3. Record diagnostics as `probe` only. Remove temporary markers before optimization. For candidates apply the following decision rules. Append one row with the motivating Step 3 evidence and link the run artifacts.

### Keep, discard, or simplify

Every candidate must pass all three gates before any `keep` decision.
Discard a candidate that fails a gate.

1. **Integrity.** Require correct results (`checks.status == "pass"` for `kivodb-bench`), intact boundary verification, and all applicable architecture and repository checks.
2. **Generalization.** Reject benchmark-specific shortcuts, unproven framework bypasses or custom generic structures, remaining probe markers, and regressions in other smoke workloads or earlier rounds.
3. **Attribution and work shifting.** Verify predicted counter movement for optimizations. Inspect `drain_ms`, background CPU, `I - Q` and `Q - C` lag, `index_backlog_bytes`, `uncheckpointed_bytes`, `upload_attempt_bytes`, `scan_bytes`, `peak_rss_bytes`, and `peak_disk_bytes`. Reject gains that hide costs in queued work, drain time, memory or amplification unless the user explicitly approves that trade-off.

Then decide in order against the current best. Skip inapplicable metrics.

1. Keep strictly higher passing capacity (`highest_passing_round` or a transition from failed to `highest_tested_passed`).
2. With the same capacity, keep strictly fewer hard failures (`errors + timeouts + unsent`).
3. Discard lower capacity or more failures at the same capacity. With equal higher-priority results, keep a counter-backed primary gain clearly above noise. Discard regressions and complex changes for marginal gains.
4. For equivalent measurements, keep only a demonstrably simpler implementation (`layer = cleanup`). Discard unexplained noise-level gains and all remaining candidates.

Undo only the current iteration's edits on discard. Record the reason.

Report every regression separately with its number and cause (`M10`). Never hide a per-operation, background, or earlier-round regression behind an average.

### Close the Loop and Periodic Convergence

- After every kept or informative Tier 2 run, update measured actuals in `tmp/<task-name>/cost-budget.md` and refresh `HANDOFF.md`. Start the next iteration from a **fresh measurement** of the new current best.
- **Anti-sprawl convergence pass**: After every 2–3 consecutive `keep` iterations (and before final delivery), review cumulative `git diff --stat` against the campaign start. If overlapping fast paths, dead branches, or duplicated helpers accumulated, run a dedicated `layer = cleanup` iteration before adding further optimizations.

## Stop Conditions and `HANDOFF.md`

Stop the campaign and report to the user when any condition triggers:

- The target outcome passes on Tier 2 with zero unexplained regressions, benchmark-specific shortcuts, or hidden work shifts.
- The configured iteration cap is reached.
- Consecutive Tier 2 or Tier 1 `discard` iterations hit the stop limit (default: `3`) without a new confirmed probe.
- Contract verification detects evaluator or workload drift.
- An external blocker (environment failure, missing credentials, or required contract change) appears.

Refresh [the handoff](references/campaign.md#handoff-format) after every Tier 2
evaluation and before starting a fresh session. Keep it under 40 lines.
Include all lock, scope, evidence, dead-end, and next-hypothesis fields.

## Final Delivery and Cleanup

When stopping:

1. Run `bench_ledger.py preflight --mode optimize` and the [final repository gates](../../repository-guide.md#verification-gates).
2. Report the baseline vs final best comparison (`compare_bench.py` / `compare_logs.py` / `compare_matrix.py`), remaining expected-vs-actual gaps from `cost-budget.md`, full `tmp/<task-name>/results.tsv`, `git diff --stat`, up to three contributing wins by modification layer, cross-workload generalization checks run, any regressions or work shifts, and unrun checks.
3. Clean up disposable local fixtures (`make e2e-clean`, temporary smoke output directories) while keeping `tmp/<task-name>/cost-budget.md`, `results.tsv`, `HANDOFF.md`, `progress.md`, and baseline/best artifact directories.
