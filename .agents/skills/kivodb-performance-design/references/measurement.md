# Measuring kivodb-rs performance changes

This file is Part 2 of the skill (measurement method). It says how to produce
and report evidence. It does not say how to write code; that is Part 1.

## Contents

1. Measurement levels
2. Select evidence by operation
3. Running the F3 directory profile
4. Running the compaction matrix and fidelity check
5. Counters and what they explain
6. Attribution with a sampling profiler
7. Allocations and memory
8. Comparing runs
9. Tests that guard a fix
10. System-level claims
11. Report checklist

## 1. Measurement levels

Each result belongs to one level. State the level in every report. A result at
one level is not evidence for a claim at a higher level.

| Level | What it measures | Instruments | Claims it supports |
|---|---|---|---|
| Component profile | Production code of one component over a controlled fixture or sink | F3 profiles, hash probe, WAL bench | Work and time of that component on that workload |
| Deterministic model | A policy or algorithm over a model of the data, after a fidelity check against the real path | Compaction matrix and fidelity check | Structural effects of a policy: layout, rewritten rows, selection cost |
| Structural test | Work performed by a real access path on a known fixture | SQL result and I/O assertions | Correct results and operation counts under the tested conditions |
| Integrated workload | Foreground completion and background progress across engine components | Put and maintained delivery profiles | Latency and throughput for the specified fixture, completion point and duration |

## 2. Select evidence by operation

Pick the entries that match the affected operations. For example, a change in
checkpoint file sizing can change both artifact bytes at publication and the
files a later scan opens. Choose enough rows to cross the file-size targets.
Scan the files produced by each variant at the same revision with the same
query and projection.
Use §10 if the claim also concerns simultaneous access.

| Operation and completion point | Existing instrument | Evidence and limits |
|---|---|---|
| WAL grouping and Put completion at `I` | `fixed_oldest_deadline_and_immediate_default`, `profile_automatic_backlog_delivery` | The test checks grouping deadlines. The profile times successful submission through the Put ticket, including durable WAL and ingestion publication. Its latency excludes earlier backlog rejections. For WAL preparation and append costs, run `cargo bench --locked --bench wal_prepare`. |
| Indexed visibility when `Q` reaches a revision | `fixed_capture_coalescing_fairness_stale_and_retained_view` | Checks coalescing, publication and retention of the old view. Use the automatic backlog profile for observed Q lag under writes. |
| Checkpoint publication and local installation at `C` | `profile_checkpoint_maintenance` | Reports artifact bytes, write amplification, build time and elapsed time for a round with Put, a Q wait and checkpoint. |
| Automatic maintenance under backlog pressure | `profile_automatic_backlog_delivery` | Reports paused submissions, Put percentiles, and peak and final backlog with a retained view and a delayed memory store. Its throughput window includes the final checkpoint drain. |
| SQL primary-key lookup | `pk_io_counts_follow_the_footer_model_and_not_file_count` | Compares cold footer/segment reads and hot reads, then adds unrelated files and checks the per-query I/O model. |
| SQL scan pruning and cache reuse | `t1_statistics_prune_files_and_reads_follow_the_model`, `t4_bloom_equality_in_and_cache_follow_model` | Compare result rows, opened files and observed reads with the fixture model. Use the same predicates and projection for the baseline. |
| Indexed and real-time results | `t1_realtime_base_tail_and_delta_match_last_mutation_model` | Tests visible rows against a model. Indexed queries pin the view at `Q`. Real-time queries also pin the delta `(Q, I]` from the same capture. |
| Original-operation directory lookup or update | F3 (§3) | Production tree and codec on a synthetic base, with a fixture cache and sink. SQL lookup and the write-side bbtree primary-key directory have separate paths. |
| Compaction selection and layout | Matrix and real-path fidelity check (§4) | Compare structural costs for the selected workloads after checking model fidelity. |

Run structural tests normally. Run ignored profiles individually in release mode.
Use the test list to resolve a filter to one test. Check the executed test count
and the expected assertion or output record, since Cargo accepts an empty match.

```sh
cargo test --release --locked --lib -- --list
cargo test --release --locked --lib t1_statistics_prune_files_and_reads_follow_the_model -- --nocapture
cargo test --release --locked --lib profile_automatic_backlog_delivery -- --ignored --nocapture
```

**Write profiles with incomplete runs.** At engine revision `6395562`, the
following fixtures hit the 64 MiB Q workspace limit during submission. Check
each fixture’s final test result before using its output as a baseline.

| Profile | Intended evidence | First rejected case at that revision |
|---|---|---|
| `profile_put_to_i` | Put preparation, grouping, WAL and ingestion phase percentiles | `wide_unique` warmup after the tiny case |
| `profile_index_publication` | Time to drain the index, publications and peak backlog | The 2,048-row unique case after the tiny and small cases |
| `profile_integrated_delivery` | Per-ticket latency and per-round throughput including checkpoint on a memory store | Initial Put for the medium case after both small cases |

**Query metrics.** `WriteTable::read_sample()` returns cumulative per-table
metrics. Take differences around the workload. `scan_files` counts files first
opened per query. `scan_bytes` includes verified segment and whole-object
bytes supplied by cache or origin and excludes footer bytes. Database cache
samples count bytes per cache tier. Use origin observations for remote I/O (§5).
The admission and duration histograms cover different intervals. Duration
runs from registration to release. For caller latency, time submission to the
first batch and to successful end of stream separately. Record empty results,
errors and cancellation explicitly. A slow consumer can extend the lifetime.

## 3. Running the F3 directory profile

The current variant is `operation`. A small reproducible run is:

```sh
F3_VARIANT=operation F3_ROWS=32000 F3_DISTRIBUTION=unique F3_DELTA=1 \
  cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture
```

Expect `F3_BASE`, cold and warm `F3_LOOKUP` records, and one `F3_BUILD` for
this case. The fixture skips `hot` and reports `random` as `unique`. Choose
one distribution per run to keep join keys unique. The supported deltas are
1, 1000 and 32000. `F3_CHUNK` sets keys per chunk. `F3_LOOKUP=skip` runs
only the build experiment after setup. See `test/bench/README.md` for fixture
boundaries. The S5 primary-directory results and Q-owner profile apply to
the revisions in the historical case study.

## 4. Running the compaction matrix and fidelity check

For a recorded run, `scripts/cp-d-measure.sh` accepts `fidelity`, `matrix`,
`real`, and `s3` modes. Use a fresh output directory. The last two modes
measure traffic on the actual compaction path with a controlled store or an
isolated S3 fixture. Their candidate-file counts describe layout. Use a SQL
workload to measure the time to consume results. For a direct model check:

```sh
cargo test --release --locked --lib analytics_compaction_layout_model_matches_write_path \
  -- --ignored --nocapture                            # first: the model must match the real path
cargo test --release --locked --lib compaction_matrix -- --ignored --nocapture > base.log
```

Rules:

- Run the fidelity check first (method M7). If it fails, the matrix results
  describe the model, not the engine. Fix the model or stop.
- The matrix uses fixed seeds. Compare the emitted `MATRIX,` records for
  identical configurations. The Cargo harness also prints elapsed time.
  Investigate any difference in the records before comparing variants.
- The `off` arm disables compaction; the `policy` arm runs the selector. To
  evaluate one mechanism, change only that mechanism, run the matrix under a
  new log name, and compare with `scripts/compare_matrix.py` (§8).
- The fidelity check covers 30 flushes × 64 rows on put-only workloads.
  The matrix uses 200 flushes × 1,024 rows and includes deletes. State
  the limits of that validation when reporting a model result.

## 5. Counters and what they explain

### F3 profiles

| Counter (`F3_BUILD`) | Meaning | Typical diagnosis |
| --- | --- | --- |
| `build_us`, `pack_us`, `cpu_us` | Wall time of build and pack; process user+system CPU | Compare CPU with wall time and use a profile to locate CPU work. |
| `gets`, `cache_hits` | Page blocks fetched from the source; fixture cache hits | Compare loads and hits with distinct pages. Inspect retries if repeated requests exceed the model. |
| `hash_bytes`, `hash_calls`, `hash_ns` | SHA-256 bytes, calls and span time | Divide `hash_bytes` by upload or read bytes to get passes per byte. |
| `allocated_nodes` | Logical node constructions | Compare with touched nodes; m × path length means per-mutation copying. |
| `puts`, `upload_bytes` | Pack uploads to the fixture sink and their bytes | Upload bytes ≈ touched pages × page size is structural; many small PUTs is grouping. |
| `retained`, `metadata_retained`, `final_chunk_workspace` | Ledger charges | Compare with real sizes; large ratios mean conservative accounting. |
| `leaves`, `old_leaves`, `leaf_splits`, `max_leaf_bytes` | Leaf turnover and fill | Many splits with small leaves means bounds are too conservative. |
| `F3_BASE level`, `root_entries` | Tree height and root fanout | Height above the expectation means fanout is bound-limited. |

| Counter (`F3_LOOKUP`) | Meaning |
| --- | --- |
| `elapsed_us`, `gets`, `hits` | Lookup pass time, fetched blocks and cache hits |
| `verify_decode_us` | Digest verification plus IPC admission, including re-decoding encoded-cache hits |

### Compaction matrix

Scopes: `final` is the layout after the last flush and drain; `average` is the
mean over all flushes. `write` summarizes costs and counts across the run.
`stop` reports final drain diagnostics and `rejected` reports rejection counts.
Identify which metrics represent costs for the comparison before applying a gate.

| Metric | Meaning |
| --- | --- |
| `files`, `small_files` | Data files; files below the target row count |
| `dead_rows` | Rows deleted or superseded but still stored |
| `average_fanout`, `max_fanout` | Number of files whose key range covers a live row (average over live rows, and maximum); 1 means no overlap |
| `w1_amplification` | Compaction output rows ÷ flushed rows. It is not total system write amplification |
| `w1_merge`, `w1_purge`, `w1_reorder` | The same ratio split by reason: overlap merge, dead-row purge, reorder only |
| `w2_rewrite_p99`, `w2_rewrite_max` | Rewrites of one key, cumulative across its versions |
| `w2_version_p99`, `w2_version_max` | Rewrites of one stored version |
| `w4_rejected_ratio` | Share of built jobs that were not published |
| `examined_mean`, `examined_max` | Candidates the selector evaluated per check (selection cost) |
| `published_jobs`, `checks` | Counts that give context; not costs by themselves |

### Remote requests

Choose the observation point for the claim. F3 counts fixture requests.
The SQL fixtures can count origin reads behind the cache. The S3 range test in
`test/e2e/ranges.rs` uses an HTTP proxy to check attempts on the wire.
If the workload needs more coverage, instrument the relevant boundary. Count
requests by method, retries, transferred bytes and dependent round trips where
latency matters.

## 6. Attribution with a sampling profiler

Sample the running release test process with `sample` on macOS or `perf` on
Linux. Match the sampling interval to the phase of interest. Compare active
CPU stacks with queue and I/O waits. F3's test-only hash probe counts SHA-256
calls, bytes and elapsed hashing time during a capture. Concurrent spans can
overlap.

## 7. Allocations and memory

The write profiles and WAL benchmark use the opt-in allocator in
`test/bench/allocation.rs`. `profile_put_to_i` counts allocations on the
measuring thread for selected phases. `profile_integrated_delivery` counts
process-wide allocations during the maintained loop. Run it in isolation.
Neither counter measures peak live bytes. For a memory claim, report the
relevant ledger charges alongside process peak RSS. On macOS use
`/usr/bin/time -l` on the compiled test executable. On Linux use
`/usr/bin/time -v`. Record the workload and observation interval for each value.

## 8. Comparing runs

Choose the comparison by the kind of value (method M5).

**Timing and counters in space-separated `KIND key=value` logs.**
`scripts/compare_logs.py` joins two logs on key fields and prints a table with
before → after and the ratio (baseline divided by candidate). A ratio above
one means the candidate value decreased. This favors lower cost. For
throughput, a larger candidate value is better. CSV profiles such as
`put_sample` need a CSV comparison.

```sh
python3 .agents/skills/kivodb-performance-design/scripts/compare_logs.py \
  --kind F3_BUILD --key distribution,delta \
  --fields build_us,cpu_us,hash_bytes,puts,allocated_nodes,retained \
  baseline.log candidate.log
```

The script fails on a repeated join key or when either input has no matching
records. Missing individual rows or fields appear as dashes. Older logs can hold one row per
variant (for example S5 lookups per filter); add a key field or a `--where`
filter such as `--where filter=none`. A missing filter field passes for
compatibility with older logs.

**Deterministic `MATRIX` logs.** `scripts/compare_matrix.py` compares every
reported baseline value of one arm with its candidate value. The script
assumes lower is better for gated metrics. It fails on a missing baseline
row in the candidate or an increased gated value. Mark context metrics with
`--info`. For example, when comparing the historical matrix:

```sh
python3 .agents/skills/kivodb-performance-design/scripts/compare_matrix.py \
  --arm policy --info published_jobs,checks base.log candidate.log
```

Do not add a tolerance to a deterministic comparison. If a metric gets worse,
the change has a measured cost on that workload. Report it (M10); do not round
it away.

Before comparing, check:

- Both logs come from the same case parameters (`F3_BASE` line, variant, rows,
  matrix scale).
- Fields that were renamed or removed between versions are excluded.
- Small absolute timing differences (tens of milliseconds) need repeated
  samples; run the case five or more times and compare medians and spread.

Check every result against an analytic model first (M1). For uniform random
updates over L leaves, k updates touch about L·(1 − e^(−k/L)) leaves. A
measurement that matches the model is structural.

## 9. Tests that guard a fix

Guard structural invariants that the fix creates, not wall time:

- Node constructions equal reachable new nodes for a put-only batch.
- One pack per level when each level fits one budget.
- No page reference is requested twice by one scheduler run.
- A halved chunk keeps exactly the present pages of its paths.
- The shape a reader observes equals the shape the writer sized.
- Each published compaction job strictly decreases the progress potential and
  does not increase the file count.

For each guard, temporarily remove the fix and confirm the test fails, then
restore the fix. Use temporary probes (for example an `eprintln!` in a shrink
path) to confirm a test exercises the intended branch; remove the probe before
committing.

## 10. System-level claims

For a shared budget, trace which requests acquire the same permits.
`RuntimeObjects` supplies sibling clients. S3 siblings share request and byte
limits even when their connection pools are independent.
`siblings_have_separate_clients_and_global_budgets` checks that contract.
To measure interference,
compare reads alone, writes alone, and both together with the same per-path
offered load, backend, initial layout and cache state. Record the query latency
and Put latency together with `I − Q`, `Q − C` and final backlog. The existing
profiles above exercise individual parts. A sustained simultaneous Query/Put
capacity or p99 claim still needs an executable workload that measures both.

A system-level report must give:

| Dimension | Requirement |
|---|---|
| Workload | Schema, key distribution, batch size, concurrency, data size, duration, and cold or hot state |
| Throughput | Completed queries and committed operations or rows per second at `I`, as applicable |
| Latency | p50 and p99 with sample counts and endpoints. Report maximum if captured separately |
| CPU | User and system CPU per accepted row |
| Memory | Peak RSS and ledger charges, side by side (§7) |
| Waiting | Time in admission and in queues, separate from service time |
| Maintenance | Progress of `Q` and `C` during the run, and the backlog at the end |
| Remote I/O | Requests by kind and bytes, including retries (§5) |

It must cover these scenarios, or state which ones it omits:

- A cold start and a hot steady state.
- A hot key range and a uniform key distribution.
- Interference: Put latency while checkpoint and compaction run.
- Overload: offered load above capacity. Admission must reject or delay
  predictably, and memory must stay within the configured budgets.
- A slow consumer or a slow object store.

## 11. Report checklist

[example-compaction-ablation.md](example-compaction-ablation.md) is a complete
example.

- Conclusion first, 2–5 lines.
- Level (§1), environment, versions, profile, sample count.
- Model (M1) and, for a model-level result, the fidelity check (M7).
- Before → after table with ratios; counters next to times.
- Regressions listed separately with numbers and causes.
- Correctness checks actually run (`cargo test --locked`, `make e2e` when the
  object-store path changed, clippy).
- Scope statement: what the level does not show (for example, a component
  measurement is not Query latency or production capacity).
