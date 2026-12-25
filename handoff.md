# Candidate E review and AGREE v2 handoff

## 1. Status and context

**HOLD Tier-2 performance acceptance.** Retain `convergence-compaction` for diagnosis.
E improved the worst query p99 in R1 and R2. Both R3 physical builds published.
R3 foreground p99 rose from 98.05 ms in D to 170.24 ms in E.
The benchmark passed its configured checks. The separate performance target remains unmet.

The reviewed branch tip and parent of this handoff is `1ea38072e1fbfd7564e07ceb82ad5d563cfd0c9a`
(Compaction Closure v2.1). Local `main` was `a5aaf85`. All source lines refer to this parent.

| Run | Role | Local artifact directory | `report.json` lines for R1 / R2 / R3 |
| --- | --- | --- | --- |
| C | Earlier baseline | `tmp/7eb3ff31-aecc-43b6-a936-97b18c520e7e/` | 420–2555 / 2587–5419 / 5451–8321 |
| D | Locked baseline | `tmp/f363a457-9072-439b-b3c0-f94b6d57a722/` | 420–2661 / 2693–5520 / 5552–8414 |
| E | Candidate | `tmp/ad1d0cb6-b6a8-4573-973b-1fe44c0ff097/` | 420–2567 / 2599–5396 / 5428–8519 |

Each run used one `m5.xlarge` host and one sample. The ledger returned `CONTRACT OK` for C and E against D.
The planned trace hashes matched in all three rounds. Each run completed 60,480/60,480 measured operations
(5,760 + 20,160 + 34,560). Each had zero errors, timeouts and unsent operations.
Use the run labels above to resolve artifact citations. One sample cannot establish repeatability.

## 2. Verified Cloud Tier-2 comparison

Worst p99 is the largest query family and visibility policy p99 from planned arrival to end of stream.
The two named columns show `distinct-devices/wait_indexed` and `wide-site-summary/indexed`.
Peak resident set size (RSS) uses `peak_rss_bytes`. Counts use `compaction.through_drain`.
Builds and publications count separate events. A build can start before the round. A dash means unavailable.

| Round | Run | Worst p99 ms | Distinct p99 ms | Wide p99 ms | Peak RSS bytes | Drain ms | Physical builds / publications | Encoder yields | Terminal rejections |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R1 | C | 39.935 | 39.935 | 14.743 | 2,127,613,952 | 9 | 0 / 0 | — | 0 |
| R1 | D | 61.439 | 60.639 | 19.791 | 3,837,390,848 | 9 | 4 / 5 | — | 0 |
| R1 | E | 40.447 | 40.447 | 15.255 | 2,146,156,544 | 9 | 0 / 0 | 0 | 0 |
| R2 | C | 81.343 | 74.367 | 66.687 | 4,623,474,688 | 4,411 | 4 / 4 | — | 0 |
| R2 | D | 76.927 | 60.575 | 41.087 | 6,079,397,888 | 3,924 | 3 / 3 | — | 0 |
| R2 | E | 68.479 | 56.895 | 43.999 | 3,857,682,432 | 5,917 | 0 / 0 | 0 | 0 |
| R3 | C | 156.927 | 156.927 | 118.527 | 7,892,209,664 | 6,676 | 10 / 1 | — | 18 |
| R3 | D | 98.047 | 98.047 | 44.959 | 9,029,099,520 | 4,744 | 11 / 0 | — | 19 |
| R3 | E | 170.239 | 154.367 | 170.239 | 7,054,053,376 | 7,990 | 2 / 2 | 4 | 0 |

R3 C had nine admission-capacity and nine commit-no-benefit rejections.
D had eight admission-capacity and eleven encode-capacity rejections.
E reduced peak RSS by 1.84 GiB relative to D. R2 and R3 took longer to drain.
All runs ended R3 at `C = Q = I = 46203`.

### R3 work through drain

Subtract `start` from `after_drain` for engine counters. For scan execution and column work,
subtract `diagnostics.before` from `diagnostics.after_drain`. The Base row gives absolute file counts.
The relevant `report.json` sections begin at C lines 5858 and 5895, D lines 5959 and 5996,
and E lines 6030 and 6069.

| Metric | C | D | E |
| --- | ---: | ---: | ---: |
| `base_files` at start / end of load / after drain | 81 / 121 / 123 | 45 / 87 / 89 | 90 / 128 / 131 |
| `checkpoint_freeze_us` | 85,407,106 | 68,568,494 | 89,656,484 |
| `checkpoint_exact_prepare_us` | 8,766,856 | 6,570,269 | 11,601,024 |
| `checkpoint_exact_shards_rewritten` | 18 | 10 | 20 |
| `checkpoint_overlay_rebase_us` | 694,886 | 1,115,673 | 4,174,041 |
| `local_switch_us` | 139 | 257 | 300 |
| `scan_executed_files` | 39,401 | 39,459 | 42,056 |
| `scan_bytes` | 1,167,648,960 | 1,102,099,094 | 1,259,381,184 |
| `column_fills` | 9,968 | 10,040 | 10,997 |
| `column_joins` | 4 | 0 | 27 |
| `wait_us` | [0, 0, 5081] | [0, 0, 0] | [0, 33146, 26980] |
| `fill_us` | [0, 892016, 3739967] | [0, 732506, 3103818] | [0, 914853, 3942036] |
| `scan_footer_inits` | 0 | 0 | 0 |
| `cache_miss_bytes` | [0, 0] | [0, 0] | [0, 0] |
| Physical `index_pause_count` | 0 | 0 | 0 |

`checkpoint_overlay_rebase_us` measures cut-time predecessor lookup in
`src/engine/write/maintenance_coord/checkpoint_build/cut.rs:171-181`.
It cannot time the final Q pause. Freeze includes asynchronous upload work.
See `src/engine/write/maintenance_coord/checkpoint_build/mod.rs:549-558` and
`src/engine/write/maintenance_coord/checkpoint_build/freeze.rs:164-173`.
Do not add overlapping wall times or interpret them as CPU time.

## 3. Architectural and code review findings

### Problem 1 — Advancing checkpoints can pause Q

**Verified protocol.** I is the committed sequence, Q the published indexed prefix and C the locally
installed remote checkpoint. `C < Q` is normal. The indexed tail covers `(C, Q]`.
See `docs/architecture.md:91-139` and `docs/write-path.md:367-380`.

The publisher pre-resolves survivors against the proposed directory. After remote compare-and-swap (CAS)
confirmation, it extends a private index to the live Q. The atomic switch requires equal Q,
the expected view generation and matching anchors. This protects readers from missing or duplicate rows.
See `src/engine/write/maintenance_coord/publication/analytics.rs:300-338,463-518`,
`src/engine/write/maintenance_coord/publication/current.rs:19-40,77-102` and
`src/engine/write/maintenance_coord/publication/install.rs:106-179`.

If Q keeps moving, priority prevents repeated switch losses. With three configured retries, the fourth
race permits priority. Handoff pool pressure can permit it after one race. The installer sets `p.index.pause`.
The indexer then skips new turns and rejects in-flight publication. I can still advance.
See `src/engine/write/maintenance_coord/publication/continuation.rs:283-333` and
`src/engine/write/foreground/indexing.rs:24-34,445-458`.

**Verified engine observability defect.** `src/engine/write/state/lanes.rs:145-150` consumes the pause
but filters its duration with `.filter(|p| p.physical_rewrite)`. The benchmark sees only physical pauses.
Advancing priority and legacy same-C installation can both set the flag to false.
See `src/engine/write/maintenance_coord/publication/analytics.rs:339-364`.

**Verified critical-section defect.** During priority, `src/engine/write/maintenance_coord/publication/catch_up.rs:113-115`
awaits `super::release_roots(table, done)` before the equal-Q check. This waits for `checkpoint_cpu`
and a blocking drop while Q remains paused. See `src/engine/write/maintenance_coord/publication/mod.rs:318-325`.
The code proves the ordering. The measurements do not establish the cost of this wait.

**Observed timing.** For each R3 load interval, take the largest query `index_wait.p99_us`.
`c_adv` means C rose since the previous sample. `prev_c_adv` means it rose in the preceding interval.
All ten intervals above 40 ms fell in one of these two groups. E's five intervals span four advances.

| Run | Wait p99 values above 40 ms, in time order (ms) | Max sampled I−Q | `intervals.jsonl` lines |
| --- | --- | ---: | --- |
| C | 57.0, 172.0 | 2 | 624, 649 |
| D | 79.5, 107.6, 112.1 | 1 | 546, 612, 689 |
| E | 88.4, 220.9, 115.2, 168.2, 162.8 | 20 | 504, 603, 604, 634, 679 |

At E `intervals.jsonl:677-679`, C rose from 38165 to 39476. I reached 40346 while Q was 40326.
The oldest unindexed mutation reached 169.842 ms. The next sample showed Q equal to I.
E `slow_queries.jsonl:753,843` records waits of 220.877 and 162.812 ms within total latencies
of 284.903 and 281.923 ms. These are individual waits. The interval table uses histogram percentiles.

**Unverified causes.** The 170–221 ms stalls do not identify the duration of priority.
Separate early pool pressure from the four-race fallback. Measure suffix size, predecessor lookup,
rebind, CPU queue time, retirement, stale foreground builds and Q restart after release.
If deletion roots differ, `reuse_unmoved` can miss. Replay can then call synchronous `exact.lookup_batch`.
See `src/engine/index/update_segment.rs:507-535,579-598`,
`src/engine/index/assignment_replay.rs:190-215` and `src/engine/write/foreground/indexing.rs:217-229`.

### Problem 2 — Slow reads at zero index lag

**Verified observations.** Removing explicit Q waits alone cannot bring R3 p99 below 100 ms.
Only `wait_indexed` calls `await_indexed`. An `indexed` read pins Q even when I is ahead.
See `test/bench/mixed/operation.rs:163-180`. The lag bucket uses the submission watermark.
The compaction flag and opens belong to the interval. They cannot identify work by one query.

| E `intervals.jsonl` line | Elapsed s | Query and policy | Interval p99 ms | Lag bucket | Observation |
| --- | ---: | --- | ---: | --- | --- |
| 540 | 730.1 | `wide-site-summary/indexed` | 198.8 | 0 | `c_adv`, compaction active, 44 opens |
| 583 | 773.2 | `distinct-devices/real_time` | 156.9 | 0 | `prev_c_adv`, compaction active, 31 opens |
| 601 | 791.2 | `distinct-devices/wait_indexed` | 167.2 | 0 | Seven primary-key (PK) shard rewrites and 1,098,501 µs of exact preparation |
| 679 | 869.3 | `wide-site-summary/indexed` | 170.2 | 17–256 | `prev_c_adv`, compaction inactive, 39 opens |

Across R3, `distinct-devices/wait_indexed` reached 151.167 ms p99 at zero lag.
See E `report.json:6795-6841,7880-7942`. Each run had 21 observed C advances.
For each advance, sum the increase in `scan_opens` over that interval and the next.
The median was 56 in D and 60 in E. Base file count rose by two per advance in both runs.
See D `intervals.jsonl:486-725` and E `intervals.jsonl:488-727`.

**Verified cache behavior.** The reviewed path has no wholesale Base invalidation on a checkpoint.
Clean column keys use immutable object and projection identity. They omit checkpoint generation and deletion roots.
A dense patch changes the source digest. A sparse patch adds its source digest and span to the resolved key.
A checkpoint can replace packs on existing files. See `src/engine/query/source/decoded.rs:311-348`,
`src/engine/query/source/decoded/resolved.rs:27-55` and
`src/engine/write/maintenance_coord/checkpoint_build/columns.rs:930-957`.

Patch uploads use the Data warmer. It can admit verified segments and footers.
Queries still fill decoded columns on demand. See `src/engine/write/maintenance_coord/checkpoint_build/mod.rs:209-216,268-281`,
`src/engine/storage/analytics/file_write/upload.rs:375-408` and `src/engine/query/cache/mod.rs:436-462,506-552`.
`scan_opens` counts Base and patch opens before footer lookup. Segment requests also count cache hits.
See `src/engine/query/source/mod.rs:426-479`, `src/engine/query/source/patches/columns.rs:197-245`
and `src/engine/query/cache/mod.rs:640-675,717-723`. Zero reported misses and footer initializations
are consistent with warm objects.

**Missing attribution.** `fill_rows`, `fill_us` and `wait_us` use execution phase
(0 legacy, 1 Predicate, 2 Output). The fill count combines physical and resolved fills.
See `src/engine/query/cache/observation.rs:8-13,66-83,98-119` and
`src/engine/query/source/decoded/load.rs:119-124,252-254`.

**Unverified causes.** The data cannot apportion the regression among 90 versus 45 initial Base files,
20 versus 10 PK shard rewrites, two E physical publications and resolved column refills.
The timing overlaps justify measurement. They do not prove causation.

## 4. Agreed implementation plan (AGREE v2)

**Pending approval.** The Architect and Worker agree on this plan. Obtain user and Supervisor authorization
for implementation and the reporting-only exception in `test/bench/mixed/metrics.rs` before editing.
This handoff implements no engine or benchmark changes.

### A2 — Retire completed work after priority

Return completed `InProgress` ownership from `catch_up::advance`. Retain at most one completed owner per attempt.
After `_priority` drops, await `release_roots` on success, Race, Busy and error exits that have a completed owner.
Keep incomplete work in `CatchUp` for retry. Preserve cancellation, leases and service ownership.
Do not detach cleanup or change the equal-Q switch.

### A1 — Measure advancing priority

Distinguish `AdvancingPriority`, `PhysicalRewrite` and legacy same-C pauses in `IndexPause`.
Count an advancing pause once at actual release in `install::switch` or `unpause`.
Keep `CompactionLifecycle.index_pause_*` strictly physical. Expose these cumulative measurements
through `CheckpointSample` and `metrics.rs::diagnostics()`.

- `advancing_index_pause_count`, `advancing_index_pause_total_us`, `advancing_index_pause_max_us`
- `catch_up_switch_races`, `priority_pool_pressure_count`
- `priority_delta_revisions_total`, `priority_delta_revisions_max`
- `priority_lookup_us`, `priority_rebind_us`, `priority_cpu_queue_us`, `priority_release_roots_us`

Time only priority attempts for the four stage counters. Attribute deferred retirement to its originating attempt.
Exclude that retirement from pause duration. Read existing `table.index_sample().stale_builds` directly in diagnostics.
Use before-to-after-drain deltas for totals. Treat maxima as lifetime high-water marks.
See `test/bench/mixed/main.rs:406-421` and `test/bench/mixed/metrics.rs:228-281`.

### B — Attribute opens and fills

Add `scan_base_opens` and `scan_patch_opens` to `ReadSample`.
Add `physical_column_fills` and `resolved_column_fills` to `CacheWork` and its sample.
Count dense physical replacements as physical fills. Count sparse resolutions separately from their clean dependencies.
Report both splits through `diagnostics()`. Preserve cursor lifetime and existing totals.

### Planned file scope

All entries are repository-relative. Only the last entry needs a benchmark reporting exception.

| Purpose | Files |
| --- | --- |
| Pause ownership and release | `src/engine/write/state/lanes.rs`, `src/engine/write/maintenance_coord/publication/analytics.rs`, `src/engine/write/maintenance_coord/publication/install.rs` |
| Attempt, timing and retirement | `src/engine/write/maintenance_coord/publication/catch_up.rs`, `src/engine/write/maintenance_coord/publication/continuation.rs`, `src/engine/write/maintenance_coord/publication/mod.rs` |
| Checkpoint samples | `src/engine/write/state/table_core.rs`, `src/engine/write/state/checkpoint/publication.rs`, `src/engine/write/state/checkpoint/stats.rs` |
| Read counters and ownership | `src/engine/query/sample.rs`, `src/engine/query/registry.rs`, `src/engine/query/cache/observation.rs` |
| Open and fill sites | `src/engine/query/source/mod.rs`, `src/engine/query/source/patches/columns.rs`, `src/engine/query/source/decoded/load.rs` |
| M9 hook and forced race | `src/engine/write/test_suites/maintenance/publication_tests.rs`, `src/engine/write/test_suites/maintenance/publication_tests/nonblocking.rs` |
| Read attribution assertions | `src/engine/write/test_suites/cache/resolved_block_tests.rs` |
| Reporting only | `test/bench/mixed/metrics.rs` |

### Acceptance checks

1. **Tier 1, debug first.** Extend `src/engine/write/test_suites/maintenance/publication_tests/nonblocking.rs:877-918`.
   Force a switch race under pool pressure. Hold completed-root retirement. First reproduce blocked Q on the parent.
   After A2, prove Q advances before retirement resumes. Check the advancing pause and priority breakdown,
   zero physical pauses, one CAS, correct installation and zero leaked leases after all readers drop.
2. Run the nonblocking, recovery and resolved-block suites. Cover busy switches, retry, cancellation and pinned readers.
   Verify that the two open counts sum to `scan_opens` and that both fill counts sum to `column_fills`
   at quiescent boundaries. Check deletion-only reuse, patch replacement and repeated warm reads.
3. Run `python3 .agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py preflight --mode optimize`,
   `python3 scripts/check-repo-invariants.py`, `cargo fmt --check`, `deslop-please --allow .agents/deslop-allow`
   and `cargo clippy --locked --all-targets -- -D warnings`. Run the final debug suite with `cargo test --locked`.
   Report baseline failures separately.
4. Only after Architect **KEEP**, build the release benchmark once with mimalloc per `docs/benchmark.md:247-248`.
   Run `test/bench/mixed/smoke.py` on isolated SeaweedFS. Require four normal workloads, eight rounds,
   260/260 operations, zero errors, timeouts or unsent operations, `C = Q = I` and the new diagnostics.
   Confirm the overload control fails as expected. Run `make e2e-clean` in a trap and verify no fixture resources remain.
5. **Tier 2, after separate approval.** Repeat the locked workload on the same host class and verify `CONTRACT OK`.
   Require 60,480/60,480 operations, zero errors, timeouts or unsent operations, and complete drain.
   Target R3 worst query p99 below 100 ms. Preserve E's R1/R2 gains, zero R1 physical rewrites,
   R3 physical progress (2/2 in E), zero terminal rejections and zero physical pauses.
   Compare RSS, write latency, CPU, I/O, backlog and drain with D and E. Reject cost shifts.
   Use priority timings and the read splits to decide whether further changes are justified.

## 5. Deferred follow-ups and operational guardrails

- Defer A3 transfer of the `ReadView` switch to `indexing::turn`. Leave `reuse_unmoved`, L3 packing,
  `ColumnCache` invalidation, eviction and prewarming, PK shard rollover and engine configuration unchanged.
- Track the pre-existing PR #22 scheduling expectation in
  `src/engine/write/test_suites/maintenance/maintenance_competition_tests.rs:110`
  (`ordinary_checkpoints_share_turns_with_due_selection`). Keep the scheduler and test unchanged this round.
- Investigate the two L2 Golden coverage misses in 14 fast release cases separately.
  See `tmp/compaction-closure/cost-budget.md:14`. Defer cleanup of two stale deslop allowances.
- Use incremental debug checks per iteration. Reuse root `./target` with `--locked`.
  Never run `cargo clean` or set a fresh `CARGO_TARGET_DIR`. Reserve the single `--release` build for final closure.
- Keep `test/bench/mixed/round.rs` immutable per `.agents/skills/kivodb-perf-iterate/scripts/bench_ledger.py:39`.
  Do not change `test/bench/workloads/*` or evaluator thresholds.
- Obtain explicit user authorization before editing `metrics.rs`, committing changes, pushing or running cloud jobs.
  Approval for this local documentation commit does not authorize those later actions.
