---
name: kivodb-bench-iterate
description: Run multi-round iterative optimization loops grounded in real-environment `kivodb-bench` results (`tmp/<run-id>/` `report.json`, `summary.md`, `intervals.jsonl`). Use when analyzing a `kivodb-bench` run to plan the next optimization round, driving a benchmark workload to pass all rounds or latency targets, maintaining a `results.tsv` experiment ledger and `HANDOFF.md`, or resuming a multi-session benchmark tuning campaign.
---

# KivoDB `kivodb-bench` Iterative Optimization Loop

This skill governs multi-round optimization campaigns driven by real-environment `kivodb-bench` runs (such as EC2 + AWS S3 `--run-kind performance` campaigns).

Use [`kivodb-performance-design`](../kivodb-performance-design/SKILL.md) for performance coding practices, `M1`–`M10` measurement discipline, stage-counter meanings, and `compare_bench.py`. Use [`kivodb-rust-style`](../kivodb-rust-style/SKILL.md) for all Rust code and concurrency edits. This skill owns only the multi-round iteration loop, evaluator lock, two-tier gating, experiment ledger, and cross-session handoff.

## 1. Lock the Contract Before Editing

Create a task directory `tmp/<task-name>/` with `logs/`, `results.tsv`, and `HANDOFF.md`. Never place loose experiment files directly under `tmp/`.

Before changing code, fix five items in `HANDOFF.md`:

1. **Baseline run**: Record the immutable baseline `report.json` path and `run_id`, and log it as iteration `0` (`status = baseline`) in `tmp/<task-name>/results.tsv`.
2. **Evaluator contract**: Lock `run_kind`, `schema_sha256`, `workload_sha256`, per-round `planned_trace_sha256`, `seed`, `instance_type`, `allocator`, and verdict thresholds (`query_p99_ms`, `write_p99_ms`, `min_completion_percent`, `rss_limit_mib`, `local_disk_limit_mib`).
3. **Editable vs immutable scope**:
   - **Editable**: Target `src/` modules and their unit/structural tests.
   - **Immutable**: `test/bench/mixed/round.rs` verdict thresholds, workload and engine TOML files, schema SQL files, and `Cargo.toml` default features or allocator settings.
   - **Exception for probes**: A dedicated `probe` iteration may add lock-free diagnostic counters to `src/` and export them in `test/bench/mixed/`, provided it never weakens any verdict check or threshold.
4. **Target and stop cap**: State the target outcome (for example, all rounds pass with `findings = []`, `errors = 0`, and all operations `p99 <= 650 ms`), maximum iterations, and consecutive-discard stop limit (default: `3`).
5. **Execution mode**:
   - **Semi-autonomous (default)**: Complete diagnosis, implementation, and Tier 1 local gates, then pause for the user to run Tier 2 `kivodb-bench --run-kind performance` and supply the resulting `tmp/<run-id>/` directory.
   - **Autonomous (opt-in only)**: Allowed only after the user approves a dedicated `git worktree` and experiment branch, the exact runner command, round cap, and spend or time limit. Never run `git reset --hard` on the main checkout or a dirty working tree.

## 2. Diagnose Before Changing Code

Never dump raw multi-megabyte `intervals.jsonl` files or verbose test logs into context. Extract compact summaries instead:

```sh
python3 .agents/skills/kivodb-bench-iterate/scripts/bench_ledger.py \
  inspect tmp/<run-id>/report.json --intervals tmp/<run-id>/intervals.jsonl

python3 .agents/skills/kivodb-performance-design/scripts/compare_bench.py \
  tmp/<baseline-run-id>/report.json tmp/<run-id>/report.json
```

Rank findings in strict priority order:

1. **Correctness and hard failures**: `checks.status != "pass"`, `errors` (such as `engine resource exhausted: query memory`), `admission_timeouts`, `timeouts`, and `unsent`.
2. **Capacity wall**: The first failing round (`first_failing_round`) and its `findings`.
3. **Wait vs service attribution (`M8`)**: Separate open-loop queueing (`latency` vs `engine_latency`, `scheduling`, `index_wait`, `read_blocking_queue_us`, `put_prepare_queue_us`) from active CPU and I/O (`thread_cpu_seconds`, stage deltas, `scan_crc_bytes`, `tail_*`, `checkpoint_*`, `write_mutation_*`).

Write **one falsifiable hypothesis** per iteration:
- Name the exact trigger condition and code location.
- Predict which stage counter or resource metric will move and in which direction.
- If existing probes cannot separate two candidate causes, run an explicit `probe` iteration first instead of guessing.

## 3. Run the Two-Tier Gate Ratchet

Real-environment `kivodb-bench --run-kind performance` runs take minutes and consume cloud resources. Never spend a Tier 2 run on an unverified change.

### Tier 1: Local Fast Preflight (Required Every Iteration)

Redirect verbose Cargo and benchmark output to `tmp/<task-name>/logs/iter-<N>-*.log` and inspect only summary lines or the last 50 lines on failure.

1. Run `cargo fmt --check`, `cargo build --locked`, and `deslop-please --allow .agents/deslop-allow`.
2. Run focused unit tests for the touched modules.
3. Add or update a deterministic structural guard test (`M9`) that confirms the target work disappeared (for example, zero redundant CRC bytes, bounded scans, or bounded query memory). Confirm that the test fails without the fix.
4. When changes affect cross-path scheduling, caching, write/index/checkpoint coupling, or read/write contention, run local `kivodb-bench --run-kind smoke` (or `test/bench/mixed/smoke.py`) against SeaweedFS (`make e2e-up` ... `make e2e-clean`) and verify the expected probe delta locally.
5. Run `git diff --name-only` to verify that edits stayed inside the declared scope and left verdict thresholds untouched.

Failure handling in Tier 1:
- **Typo, import, or trivial test mistake**: Fix and re-run once.
- **Broken hypothesis or failed structural guard**: Undo only this iteration's edits, record a `discard` row in `results.tsv`, update `HANDOFF.md` dead ends, and form a new hypothesis without running Tier 2.

### Tier 2: Real-Environment `kivodb-bench` Run

Run Tier 2 only after Tier 1 passes. When the new `tmp/<run-id>/report.json` arrives:

1. Verify contract compatibility against the locked baseline before trusting any number:

   ```sh
   python3 .agents/skills/kivodb-bench-iterate/scripts/bench_ledger.py \
     check-contract tmp/<baseline-run-id>/report.json tmp/<run-id>/report.json
   ```

   If the contract check fails, mark the run invalid (`status = invalid`) and stop until the drift is resolved.
2. Compare against both the baseline and the current best run using `compare_bench.py`.
3. Record the result in `tmp/<task-name>/results.tsv`:

   ```sh
   python3 .agents/skills/kivodb-bench-iterate/scripts/bench_ledger.py \
     record tmp/<task-name>/results.tsv tmp/<run-id>/report.json \
     --baseline tmp/<baseline-run-id>/report.json \
     --iter <N> --ref <commit-or-tag> --status <keep|discard|probe> \
     --hypothesis "<short hypothesis>"
   ```

## 4. Keep, Discard, or Simplify Decision

Evaluate every Tier 2 run in strict lexicographic order against the current best run:

1. **Hard integrity gate**: Discard immediately if `checks.status != "pass"`, if any contract hash or threshold changed unexpectedly, or if any correctness/boundary check was weakened.
2. **Capacity and error gate**:
   - Strictly higher `highest_passing_round` (or `capacity_verdict == "passed"` when the current best failed) -> **keep**.
   - Same `highest_passing_round`, zero regressions on earlier passing rounds, and strictly fewer total failures (`errors + timeouts + unsent`) on the failing round -> **keep**.
3. **Target metric gate**:
   - Same passing rounds and failure counts, zero regressions on earlier passing rounds or RSS/disk limits, and a clear improvement above run-to-run noise on the target metric (worst `p99_us`, `drain_ms`, `peak_rss_bytes`, or dominant stage CPU/wait) confirmed by the predicted stage-counter shift -> **keep**.
   - Equal or worse, or gain within noise with no stage-counter explanation -> **discard** and revert this iteration's edits cleanly.
4. **Simplicity tie-breaker**:
   - Equivalent metrics with fewer lines or simpler structure -> **keep** (cleanup win).
   - Complex hack yielding marginal or noise-level gain -> **discard**.

Report every regression separately with its number and cause (`M10`). Never hide a per-operation or earlier-round regression behind an average.

## 5. Stop Conditions and `HANDOFF.md`

Stop the campaign and report to the user when any condition triggers:

- The target outcome passes on Tier 2 (`capacity_verdict == "passed"` and target latency/resource bounds met).
- The configured iteration cap is reached.
- Consecutive Tier 2 or Tier 1 `discard` iterations hit the stop limit (default: `3`) without a new confirmed probe.
- `check-contract` detects evaluator or workload drift.
- An external blocker (environment failure, missing credentials, or needed contract change) appears.

Refresh `tmp/<task-name>/HANDOFF.md` (keep under 30 lines) after every Tier 2 evaluation and before starting a fresh session instead of compacting mid-campaign:

```markdown
# Handoff: <task-name>
- Target: <passing rounds, p99/error/RSS limits>
- Locked baseline: <run_id> (schema=<8-char>, workload=<8-char>, seed=<N>, instance=<type>, allocator=<name>)
- Current best: iter=<N>, ref=<commit/tag>, run_id=<id>, pass_round=<R>, worst_p99_ms=<X>, errors=<E>, rss_mib=<M>
- Scope: editable=<paths>; immutable=<round.rs limits, TOMLs, Cargo.toml defaults>
- Confirmed bottlenecks: <1-3 bullet facts with stage counter numbers>
- Dead ends (do not retry): <1-5 bullets with iter/run_id and why discarded>
- Next single hypothesis: <1 falsifiable hypothesis + predicted counter delta>
```

## 6. Final Delivery and Cleanup

When stopping:

1. Run final repository verification gates matching the changed scope (`cargo fmt --check`, `cargo build --locked`, `cargo clippy --locked --all-targets -- -D warnings`, `deslop-please --allow .agents/deslop-allow`, `cargo test --locked`, and `make e2e` if object-store or upload paths changed).
2. Present: baseline vs final best comparison (`compare_bench.py`), full `tmp/<task-name>/results.tsv`, `git diff --stat`, top 3 contributing wins, any remaining regressions or blockers, and unrun checks.
3. Clean up disposable local fixtures (`make e2e-clean`, temporary smoke output directories) while keeping `tmp/<task-name>/results.tsv`, `HANDOFF.md`, `progress.md`, and baseline/best `report.json` directories.
