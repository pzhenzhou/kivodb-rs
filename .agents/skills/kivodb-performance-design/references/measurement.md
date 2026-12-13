# Measuring kivodb-rs performance changes

This file is Part 2 of the skill (measurement method). It explains how to
produce, compare, and report evidence. Part 1 in [SKILL.md](../SKILL.md)
defines the coding practices.

## Contents

1. Measurement levels
2. Select evidence by operation
3. Running the F3 directory profile
4. Running the compaction matrix and fidelity check
5. Counters and what they explain
6. Attribution with stage probes and profilers
7. Allocations, partitions, and memory
8. Comparing runs
9. Tests that guard a fix
10. System-level claims and `kivodb-bench`
11. Report checklist
12. Performance review format

## 1. Measurement levels

Each result belongs to one level. State the level in every report. A result at
one level does not prove a claim at a higher level.

| Level | What it measures | Instruments | Claims it supports |
|---|---|---|---|
| Component profile | Production code of one component over a controlled fixture or sink | F3 profiles, hash probe, `wal_prepare` bench | Work and time of that component on that workload |
| Deterministic model | A policy or algorithm over a data model after a fidelity check against the real path | Compaction matrix and fidelity check | Structural effects of a policy: layout, rewritten rows, selection cost |
| Structural test | Work performed by a real access path on a known fixture | SQL result, pruning, `Dynamic` extraction, and I/O assertions | Correct results and structural operation counts under tested conditions |
| Integrated smoke | Open-loop mixed read/write traffic and maintenance against loopback S3 or memory fixtures | `kivodb-bench --run-kind smoke`, `profile_automatic_backlog_delivery`, `profile_checkpoint_maintenance` | Stage counters, end-to-end regressions, and watermark behavior on local fixtures (`capacity_verdict = "not_applicable"`) |
| System capacity | Sustained open-loop mixed traffic against AWS S3 with publication, backlog, and compaction enabled | `kivodb-bench --run-kind performance` | Sustained throughput, completion rate, resource bounds, and `p99` latency for the tested hardware and workload |

## 2. Select evidence by operation

Pick the instruments that match every affected operation. For example, a change
to checkpoint file sizing affects both artifact bytes at `C` and the files a
later SQL scan opens. Choose enough rows to cross the file-size targets, and
scan the resulting files at the same revision with identical predicates and
projections. Use §10 when paths contend for shared permits, credits, or
watermarks.

| Operation and completion point | Existing instrument | Evidence and limits |
|---|---|---|
| Write-ahead log (WAL) grouping and `Put` completion at `I` | `fixed_oldest_deadline_and_immediate_default`, `profile_automatic_backlog_delivery`, `wal_prepare` | The unit test checks grouping deadlines. The profile measures ticket latency through durable WAL and ingestion publication. Run `cargo bench --locked --bench wal_prepare` for WAL preparation and append phases. |
| Indexed visibility when `Q` reaches a revision | `fixed_capture_coalescing_fairness_stale_and_retained_view` | Checks coalescing, publication, and retention of pinned views. Use `profile_automatic_backlog_delivery` or `kivodb-bench` for `I - Q` lag under load. |
| Checkpoint publication and local installation at `C` | `profile_checkpoint_maintenance` | Reports artifact bytes, write amplification, build time, and elapsed time across `Put`, `Q` wait, and checkpoint installation. |
| Automatic maintenance and write-credit backpressure | `profile_automatic_backlog_delivery`, `resource_backpressure_tests` | The profile reports paused submissions, `Put` percentiles, and backlog watermarks on a delayed memory store. The backpressure tests check floating write credits, `W_wait` queueing, urgent checkpoints, and `EngineError::AdmissionTimeout`. |
| SQL primary-key (PK) lookup | `pk_io_counts_follow_the_footer_model_and_not_file_count` | Compares cold footer/segment reads and warm cache hits, then adds unrelated files to verify the `BbtreeDirectory` and footer I/O model. |
| SQL scan pruning and cache reuse | `t1_statistics_prune_files_and_reads_follow_the_model`, `t4_bloom_equality_in_and_cache_follow_model` | Compares result rows, opened files, and observed reads against the fixture model. Keep predicates and projections identical across runs. |
| `Dynamic` shredding and typed-column reads | `complete_shredded_try_variant_get_skips_unshredding_and_preserves_pushdown`, `narrow_physical_paths_read_typed_values_only` | Verifies that complete-shredded `Dynamic` paths read typed columns without `unshred_variant` and preserve ZoneMap and block pushdown. |
| Indexed and `RealTime` visibility | `t1_realtime_base_tail_and_delta_match_last_mutation_model` | Checks visible rows across base, indexed tail, and `(Q, I]` delta captures. |
| Original-operation directory lookup or update | F3 (`f3_directory_cost`, §3) | Exercises the copy-on-write (COW) page tree and codec on a synthetic base (`F3_VARIANT=operation`). SQL PK lookups use `BbtreeDirectory`, not this tree. |
| Compaction selection and layout | `compaction_matrix` and `analytics_compaction_layout_model_matches_write_path` (§4) | Compares deterministic structural costs after validating model fidelity against the write path. |
| Simultaneous `Query` and `Put`/`Update`/`Delete` | `kivodb-bench` (§10), `kivodb_bench_tests` | Open-loop driver supporting `real_time`, `indexed`, and `wait_indexed` policies, read warmup, stage probes, and per-thread CPU sampling. |

Run structural tests normally. Run `#[ignore]`d profiles one at a time in
release mode, and verify that Cargo executed at least one test:

```sh
cargo test --release --locked --lib -- --list
cargo test --release --locked --lib t1_statistics_prune_files_and_reads_follow_the_model -- --nocapture
cargo test --release --locked --lib profile_automatic_backlog_delivery -- --ignored --nocapture
```

**Non-blocking profile submissions.** `profile_put_to_i`,
`profile_index_publication`, and `profile_integrated_delivery` submit batches
with `try_submit_put`, which rejects immediately when `write.index_workspace_bytes`
or write credits fill (unlike `submit_*`, which waits in `W_wait` up to
`write.admission_timeout`). Always confirm that the test binary exits with
`ok` before using a profile log as a baseline.

**Engine stage and resource samples.** Take differences of cumulative counters
around the measured window:

- `Database::capacity_profile()` reports derived static memory and local-disk
  partitions (`M_maint`, `M_write`, `W_wait`, `M_query`, `M_cache`) and worker
  bounds. `Database::cache_sample()` reports `hit_bytes` and `miss_bytes` per
  cache tier.
- `WriteTable::write_totals()` reports lock-free cumulative stage counters:
  `put_groups`, `put_requests`, `put_prepare_queue_us`, `put_prepare_cpu_us`,
  `put_commit_queue_us`, `commit_decide_us`, `wal_append_us`, `wal_sync_us`,
  `wal_sync_calls`, `mutation_requests`, `mutation_queue_us`,
  `mutation_prepare_us`, `mutation_lookup_us`, `mutation_merge_us`,
  `mutation_relookups`, `mutation_base_files`, and `mutation_base_rows`.
- `WriteTable::index_sample()` reports `publications`, `cpu`, `dispatch`,
  `base_lookup`, `exact_work_wait`, `publication`, `backlog_bytes`, and
  `oldest_unindexed_age`.
- `WriteTable::checkpoint_sample()` reports `builds`, `build_queue`,
  `sort_winners`, `data_encode`, `upload_files`, `freeze`, `overlay_rebase`,
  `exact_prepare`, `exact_shard_upload`, `exact_install`, `data_files`,
  `shredded_data_files`, and `shred_workspace_skips`.
- `WriteTable::read_sample()` reports `scan_files` (files first opened per
  query), `scan_bytes` (verified segment and whole-object bytes from cache or
  origin, excluding footers), `scan_opens`, `scan_segment_requests`,
  `scan_crc_bytes`, `tail_chunks`, `tail_stage1_survivor_rows`,
  `tail_dynamic_extract_rows`, `tail_poll_max_us`,
  `read_async_spawn_to_poll_us`, and `read_blocking_queue_us`. For caller
  latency, measure submission to first batch and to end of stream separately.

## 3. Running the F3 directory profile

Store logs in a per-task directory under `tmp/<task-name>/`. The active variant
is `operation`:

```sh
mkdir -p tmp/<task-name>
F3_VARIANT=operation F3_ROWS=32000 F3_DISTRIBUTION=unique F3_DELTA=1 \
  cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture \
  > tmp/<task-name>/f3-base.log
```

Expect `F3_BASE`, cold and warm `F3_LOOKUP` records, and one `F3_BUILD` line.
Choose one distribution per run so join keys remain unique. Supported deltas
are `1`, `1000`, and `32000`. `F3_CHUNK` sets keys per chunk, and
`F3_LOOKUP=skip` skips lookup passes. See `test/bench/README.md` for fixture
limits.

## 4. Running the compaction matrix and fidelity check

`scripts/cp-d-measure.sh` supports `fidelity`, `matrix`, `real`, and `s3` modes
when given a fresh output directory under `tmp/<task-name>/`. For a direct
model check:

```sh
mkdir -p tmp/<task-name>
cargo test --release --locked --lib analytics_compaction_layout_model_matches_write_path \
  -- --ignored --nocapture
cargo test --release --locked --lib compaction_matrix -- --ignored --nocapture \
  > tmp/<task-name>/matrix-base.log
```

Rules:

- Run the fidelity check first (`M7`). If it fails, fix the model or stop.
- The matrix uses fixed seeds. Compare `MATRIX,` lines across runs of one
  version before evaluating variants.
- `off` disables compaction; `policy` runs the production selector. Change one
  mechanism per variant (`M6`), write a new log file under `tmp/<task-name>/`,
  and compare with `.agents/skills/kivodb-performance-design/scripts/compare_matrix.py` (§8).
- The fidelity test covers 30 flushes × 64 rows on put-only workloads, whereas
  the matrix runs 200 flushes × 1,024 rows including deletes. State that scope
  in every model report.

## 5. Counters and what they explain

### `kivodb-bench` and engine stage probes

| Counter or field | Meaning | Typical diagnosis |
|---|---|---|
| `unsent`, `timeouts`, `admission_timeouts` | Client queue drops, total timeouts, and `EngineError::AdmissionTimeout` count | High `admission_timeouts` indicates `M_write` / `W_wait` credit exhaustion or slow checkpoint drain. |
| `latency`, `engine_latency`, `scheduling`, `first_batch`, `index_wait` | Open-loop arrival-to-finish, in-engine time, driver queue wait, time to first batch, and `wait_indexed` `Q` wait | `latency >> engine_latency` means open-loop queueing behind concurrency caps; high `index_wait` means `Q` lag. |
| `latency_by_index_lag` (`0`, `1-16`, `17-256`, `257+`) | `RealTime` query latency grouped by observed `I - Q` revision lag | Rising latency in higher lag buckets points to `(Q, I]` delta resolution cost. |
| `write_put_prepare_queue_us` vs `write_put_prepare_cpu_us`; `write_put_commit_queue_us` vs `write_wal_append_us` / `write_wal_sync_us` | Write preparation and commit queue waits vs active CPU and WAL sync service time | Separates worker contention or serial commit blocking from encoding or `fsync` cost (`M8`). |
| `write_mutation_lookup_us`, `write_mutation_relookups`, `write_mutation_base_files`, `write_mutation_base_rows` | `Update`/`Delete` base lookup time, concurrent `(I0, I1]` conflict retries, and touched base files/rows | High `base_files` or `relookups` exposes read amplification or hot-key contention on mutations. |
| `index_cpu_us`, `index_base_lookup_us`, `index_exact_work_wait_us` | Indexer CPU time, base PK resolution time, and wait for exact-directory permits | High `exact_work_wait_us` or `base_lookup_us` explains `I - Q` lag growth. |
| `checkpoint_sort_winners_us`, `checkpoint_data_encode_us`, `checkpoint_upload_files_us`, `checkpoint_overlay_rebase_us`, `checkpoint_exact_*` | Per-stage checkpoint build, upload, tail rebase, and `BbtreeDirectory` shard times | Pinpoints which stage limits `C` advancement and credit release. |
| `data_files`, `shredded_data_files`, `shred_workspace_skips` | Written `Vortex` files, files with `Dynamic` shredding, and files that skipped shredding for budget | Non-zero `shred_workspace_skips` means scratch budget caps prevented `Dynamic` shredding. |
| `scan_files`, `scan_segment_requests`, `scan_bytes`, `cache_hit_bytes`, `cache_miss_bytes` | Opened base files, segment reads, scanned bytes, and cache tier deltas | Checks pruning effectiveness, column projection width, and cache hit ratio. |
| `tail_chunks`, `tail_stage1_survivor_rows`, `tail_dynamic_extract_rows`, `read_blocking_queue_us` | In-memory tail scan work, two-phase `Dynamic` extraction rows, and blocking-pool queue delay | Isolates tail scan CPU or blocking-pool saturation from base S3 reads. |

### F3 profiles

| Counter (`F3_BUILD` / `F3_LOOKUP`) | Meaning | Typical diagnosis |
| --- | --- | --- |
| `build_us`, `pack_us`, `cpu_us`, `elapsed_us` | Build, pack, process CPU, and lookup wall times | Compare CPU with wall time, then sample stacks to locate hot functions. |
| `gets`, `cache_hits`, `hits`, `verify_decode_us` | Source block fetches, fixture cache hits, and digest + IPC admission time | Compare fetches with distinct pages; high `verify_decode_us` reflects re-verification on encoded hits. |
| `hash_bytes`, `hash_calls`, `hash_ns` | SHA-256 bytes, calls, and span duration | Divide `hash_bytes` by uploaded or read bytes to count digest passes per byte. |
| `allocated_nodes` | Logical node constructions | Values near `m × height` instead of touched nodes indicate per-mutation path copying. |
| `puts`, `upload_bytes` | Pack uploads and total bytes | Many small `puts` indicate poor level grouping. |
| `retained`, `metadata_retained`, `final_chunk_workspace` | Ledger charges | Large ratios over actual payload bytes indicate conservative accounting. |
| `leaves`, `old_leaves`, `leaf_splits`, `max_leaf_bytes`, `root_entries` | Leaf turnover, fill, and tree fanout | Early splits with small leaves indicate cap-inflated bounds. |

### Compaction matrix

Scopes: `final` is the layout after the last flush and drain; `average` is the
mean across flushes; `write` summarizes cumulative rewrite costs; `stop` and
`rejected` report drain and rejection diagnostics.

| Metric | Meaning |
| --- | --- |
| `files`, `small_files`, `dead_rows` | Data file count, files below target rows, and superseded or deleted stored rows |
| `average_fanout`, `max_fanout` | Files whose key range covers a live row (`1` means disjoint ranges) |
| `w1_amplification` (`w1_merge`, `w1_purge`, `w1_reorder`) | Compaction output rows ÷ flushed rows, total and split by reason (excludes WAL, checkpoint, and index writes) |
| `w2_rewrite_p99`, `w2_rewrite_max`, `w2_version_p99`, `w2_version_max` | Cumulative rewrites per key and per stored version |
| `w4_rejected_ratio` | Share of built compaction jobs not published |
| `examined_mean`, `examined_max` | Candidate sets evaluated per selector check |
| `published_jobs`, `checks` | Context counts (mark with `--info`, not gated costs) |

### Remote requests

Match the observation layer to the claim: F3 counts fixture sink calls, SQL
tests count origin reads behind `ReadCache`, and `test/e2e/ranges.rs` inspects
wire HTTP requests through a proxy. Count requests by method, retries, bytes,
and dependent round trips.

## 6. Attribution with stage probes and profilers

Separate waiting from active work first (`M8`) using `WriteTotals`,
`IndexSample`, `CheckpointSample`, `ReadSample`, and `kivodb-bench` latency
breakdowns. On Linux, `kivodb-bench` samples `/proc/self/task/<tid>/stat` to
report `thread_cpu_seconds` per runtime thread group (`bench-driver`, tokio
workers, blocking threads) in `intervals.jsonl`, `report.json`, and
`summary.md`. For stack-level CPU attribution, sample the release process with
`sample` on macOS or `perf` on Linux over the phase of interest.

## 7. Allocations, partitions, and memory

`profile_put_to_i`, `profile_integrated_delivery`, and `wal_prepare` use the
opt-in counting allocator in `test/bench/allocation.rs` (run in isolation).
Allocation counts do not measure peak live memory. For memory claims, report:

1. Derived static budgets from `Database::capacity_profile()` (`M_maint`,
   `M_write`, `W_wait`, `M_query`, `M_cache`).
2. Observed engine ledger charges (`retained_view_bytes`, `uncheckpointed_bytes`,
   `pending_bytes`, `index_backlog_bytes`).
3. Process peak resident set size (RSS): `peak_rss_bytes` and
   `end_lifetime_peak_rss_bytes` in `kivodb-bench`, `/usr/bin/time -l` on
   macOS, or `/usr/bin/time -v` on Linux.

## 8. Comparing runs

Select the comparison script that matches the output format (`M5`):

**1. `kivodb-bench` `report.json` files (`.agents/skills/kivodb-performance-design/scripts/compare_bench.py`).**
Compares matching rounds across two `report.json` files (or report directories),
printing round throughput (`queries_per_s`, `write_rows_per_s`, higher is
better), resource peaks (`peak_rss_bytes`, `process_cpu_seconds`, `drain_ms`,
lower is better), per-operation `p50`/`p99` latencies and failure counts, and
`after_drain - start` engine stage deltas:

```sh
python3 .agents/skills/kivodb-performance-design/scripts/compare_bench.py \
  tmp/<task-name>/base/report.json tmp/<task-name>/candidate/report.json
```

**2. Space-separated `KIND key=value` logs (`.agents/skills/kivodb-performance-design/scripts/compare_logs.py`).**
Joins two logs on `--key` fields and prints `before -> after` with ratios. By
default `ratio = before / after` (`> 1.0x` means the candidate reduced cost);
pass `--higher-is-better` for throughput fields so `ratio = after / before`
(`> 1.0x` means higher throughput):

```sh
python3 .agents/skills/kivodb-performance-design/scripts/compare_logs.py \
  --kind F3_BUILD --key distribution,delta \
  --fields build_us,cpu_us,hash_bytes,puts,allocated_nodes,retained \
  tmp/<task-name>/f3-base.log tmp/<task-name>/f3-candidate.log
```

**3. Deterministic `MATRIX` logs (`.agents/skills/kivodb-performance-design/scripts/compare_matrix.py`).**
Compares every metric of one arm with zero tolerance and exits `1` if any gated
cost metric increases or disappears:

```sh
python3 .agents/skills/kivodb-performance-design/scripts/compare_matrix.py \
  --arm policy --info published_jobs,checks \
  tmp/<task-name>/matrix-base.log tmp/<task-name>/matrix-candidate.log
```

Before trusting any comparison, verify that both runs used identical workload
parameters (for example matching `planned_trace_sha256`, `schema_sha256`, and
`workload_sha256` in `report.json`, or identical `F3_BASE` lines), and collect
five or more samples when timing differences are small relative to run-to-run
spread.

## 9. Tests that guard a fix

Assert deterministic structural invariants (`M9`), not wall-clock duration:

- `indexing::resolve_base` probes only `O(delta)` newly inserted keys.
- `Visibility::RealTime` queries with `I > Q` perform zero covered base-file PK
  column scans.
- `CompleteShredded` `Dynamic` queries execute zero `unshred_variant` calls and
  project only typed value columns.
- Foreground exact lookups complete while background `exact_work` permits are
  held.
- COW tree node constructions do not exceed reachable new nodes, and a halved
  chunk retains loaded path pages.
- Published compaction jobs strictly decrease progress potential without
  increasing file count.

Temporarily revert the fix to confirm the guard test fails, then restore it.

## 10. System-level claims and `kivodb-bench`

For shared budgets, trace every path that acquires the same permits or credits.
`S3Store::sibling` separates connection pools while sharing `ObjectLimits`
(`siblings_have_separate_clients_and_global_budgets` verifies that contract).

Use `kivodb-bench` (`test/bench/mixed/`, `test/bench/workloads/`) for mixed
open-loop `Query` and `Put`/`Update`/`Delete` workloads:

- **Local smoke and regression checks** run against the loopback SeaweedFS
  fixture (`--run-kind smoke`):

  ```sh
  mkdir -p tmp/<task-name>
  make e2e-up
  cargo bench --locked --bench kivodb-bench -- \
    --run-kind smoke --output tmp/<task-name>/bench \
    --preload-rows 128 --batch-rows 4 --read-qps 16 --write-batches-per-sec 8 \
    --warmup-seconds 1 --round-seconds 3
  make e2e-clean
  ```

  `test/bench/mixed/smoke.py` exercises five smoke scenarios across `device-rich`,
  `row-steps`, `behavior`, `behavior-wide`, and overload handling. Clean up
  containers and disposable run artifacts when finished (`AGENTS.md`).
- **Sustained capacity and `p99` claims** require `--run-kind performance`
  against AWS S3 with checkpoint publication, backlog control, and compaction
  enabled (`main.rs` rejects loopback endpoints in `performance` mode). When
  AWS S3 or target cloud hardware is unavailable, report local probe and `smoke`
  evidence and state explicitly that the `performance` gate was not run.

Each `kivodb-bench` run writes `report.json`, `intervals.jsonl`, and
`summary.md` under `<output>/<run_id>/`. A system-level report must state:

| Dimension | Requirement |
|---|---|
| Workload | Schema, workload TOML, key distribution, batch size, concurrency, row count, warmup and round durations, and cache state |
| Throughput | Completed queries/s and committed write rows/s within the load window |
| Latency | `p50`, `p95`, and `p99` with sample counts, separating open-loop `latency` from `engine_latency` and `first_batch` |
| CPU | Process CPU per accepted row and `thread_cpu_seconds` by thread group where available |
| Memory and disk | Peak RSS (`peak_rss_bytes`, `end_lifetime_peak_rss_bytes`), peak local disk, and engine ledger bytes (§7) |
| Waiting | Driver scheduling wait, `EngineError::AdmissionTimeout` / `W_wait` waits, and stage queue waits vs service time |
| Maintenance | `I - Q` and `Q - C` progress, `checkpoint_advances`, and `after_drain` convergence (`c == q == i`) |
| Remote I/O | Requests, segment reads, upload bytes, cache hit/miss bytes, and retries (§5) |

Cover cold start, warmed steady state (`--warmup-seconds`), hot vs uniform keys,
checkpoint/compaction interference, overload (`unsent` / `AdmissionTimeout`),
and slow consumers or stores — or state explicitly which scenarios were omitted.

## 11. Report checklist

[example-compaction-ablation.md](example-compaction-ablation.md) shows a complete
model-level report. Every performance report must include:

- Conclusion first (2–5 lines), separating confirmed probe facts, analytic
  estimates, and proposals.
- Measurement level (§1), host, toolchain, git revision, release profile, and
  sample count.
- Analytic model (`M1`), probe confirmation status, and model fidelity check
  (`M7`) when reporting simulator results.
- `before → after` tables with directional ratios, stage/resource counters next
  to times, and baselines stored under `tmp/<task-name>/`.
- Every regression listed separately with its number and cause (`M10`).
- [Repository gates](../../../repository-guide.md#verification-gates) actually run and cleanup of disposable fixtures.
- Explicit scope statement naming what the measurement level does not prove and
  any unrun target-environment checks.

## 12. Performance review format

Use this template so findings stay comparable and hypotheses stay distinct from confirmed causes:

```markdown
Conclusion: <2–5 lines: bottleneck, confirmed or hypothesized cause, and expected effect>

| Practice | Trigger (code location) | Consequence | Status (confirmed probe / hypothesis) | Evidence (counter, profile, or model) |
| --- | --- | --- | --- | --- |

Required probes: <minimal probe or reproducer needed for each unverified hypothesis; omit if all findings are confirmed>
Proposals: <ordered by expected gain; label each effect as measured fact or analytic estimate>
Measurement plan: <analytic model (M1), isolated and mixed workloads, stage/resource counters, tmp/<task-name>/ baselines, A/B variants, and M9 structural guard tests>
Trade-offs and scope: <metrics or workloads that may regress, how they will be measured, and what environment checks remain unrun>
```
