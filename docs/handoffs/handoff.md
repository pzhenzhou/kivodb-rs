# Phase 3 handoff | Three tiers of background maintenance

**Local implementation and verification are complete.** The Architect kept
Iteration 3 v3 with one user-approved pause exception. The next session owns
Cloud Tier-2 validation and PR preparation. Get separate authorization before
a cloud run or PR. Keep the deferred work below separate.

| Revision | Identity |
| --- | --- |
| Branch | `perf/dir2-compaction-convergence` |
| Stage 2B baseline | `6d91cff745d756c5f02b31077d0e38b2dd970295` |
| Phase 3 implementation | `baef588e9b45138ae4183c704d977f67c8c27ae7` |
| Commit date in Singapore | `2026-12-21T00:56:18+08:00` |
| Commit date in UTC | `2026-12-20T16:56:18Z` |

## Design principles

1. Isolate checkpoint, compaction and garbage collection (GC) from foreground
   reads and writes. Bound background resources and measure any remaining
   index pause.
2. Keep ownership column-oriented from updates through Arrow buffers and
   cache eviction. Compaction changes physical layout. Queries own
   `ColumnCache` admission. No external component preloads the cache.
3. Derive eligibility and ranking from structural data and configuration.
   Use no query counters, read heat or assumed query-distribution weights.
   Apply resource limits separately.
4. Count whole-system cost. Include primary key (PK) deltas, exact directory
   shard relocation, natural cache refill and work left at drain.

## Why the selector changed

The Stage 1 attribution probe disproved the patch-only hypothesis. All 14
round 3 (R3) physical installs were `OpenFiles`. Neither `Patches` nor
`DeadRows` produced an install. The 14 jobs accounted for 1,388.63 MB,
or 80.94% of attempted upload bytes. PK deltas and shards cost 1,016.45 MB,
2.808 times the 362.02 MB of physical Base data. Of 73 input appearances,
31 reused outputs from earlier R3 jobs. Inline work on files affected by
Tier 1 or Tier 2 accounted for less than 0.03% each, even when charged all
patch output on those files.

Repeated full-file rewrites changed cache identities. Against the historical
Stage 2B disabled run, the probe recorded 4.46 times the foreground scan
bytes in R3 and about 613 times in R1. These cross-run ratios indicate
refill risk. They do not isolate a per-job causal effect.

**Iteration 2, discard.** R3 uploads fell 11.49% and physical pause totaled
312.663 ms. Dividing a bounded fractional gain by a growing rewrite cost
favored small batches. Active selection could immediately rewrite full
outputs together with fresh flush files. The benchmark did not identify
the reason for each job.

**Iteration 3 v3, keep.** Within a table, rank eligible sets by estimated
excess bytes eliminated per rewrite byte. Break ties by greater total
benefit, then enumeration order. Compare packing and overlap on the same
inputs without adding their benefits. Keep normalized gain per byte for
the shared queue. Require the current fan-in threshold for `SmallFiles`.
Search contiguous windows in each size class during active work. Check
protected gaps against the entire catalog. Allow mixed sizes only when
quiet or when they relieve a catalog warning. Carry `quiet` explicitly
through selection and commit. Key exhaustion by layout, threshold and
quiet state so quiet work can resume even when the thresholds are equal.

## Contracts and code map

`I`, `Q` and `C` are the ingested, queryable and checkpointed revisions.
See [Architecture](../architecture.md) and [Write path](../write-path.md).

### Tier 1. Consolidate column patches

Repack when fewer than two of eight object slots remain or the next span
removal could break the half-live rule for a fragmented object or binding.
Prefer fragmented sources, then small compatible sources. Preserve column
domains, order and block representation. Keep advancing checkpoint safety
limits and bounded fallback. Batch compatible Tier 1 and Tier 2 work.
A physical rewrite takes precedence on its inputs.

- Classification and packing use `src/engine/checkpoint/compaction/ordinal.rs`
  and `src/engine/write/maintenance_coord/checkpoint_build/columns/packing.rs`.
- `src/engine/write/state/compaction_ordinal.rs` owns batch selection and admission.

### Tier 2. Materialize Fixed blocks

Promote a Fixed `SparseBlock` to a `DenseBlock` when payload, validity
and two offset bytes per changed row cost at least the dense buffers for
the block. Clip the last block to the file length. Fixed-width decisions
use span metadata. Bound variable-width classification after recovery and
reuse decisions while the span identity holds.

When maintenance is enabled, an advancing checkpoint can defer a partial
Fixed crossover within format and workspace limits. When disabled, it
keeps inline `prefer_dense`. Keep dense blocks dense. Build complete
replacements directly without projecting Base. Dynamic patches stay
sparse. Use the existing row fallback when sparse storage is infeasible.

- `src/engine/write/maintenance_coord/checkpoint_build/columns.rs` owns advancing decisions.
- `src/engine/write/maintenance_coord/checkpoint_build/columns/background.rs` builds background replacements using the Tier 1 classifier.

### Shared ordinal publication and recovery

`OrdinalMaintenance` keeps `C`, Base identities, row positions, masks
and the physical layout epoch. It moves zero rows, writes no PK delta or
shards and acquires no `IndexPause`. Check the parent and generation before
compare-and-swap. Fence uncertain publication. After confirmation, complete
local installation and switch atomically with the latest `Q`, roots, tail
and anchors. Keep old readers pinned.

- Proposal and freeze use `src/engine/write/state/proposal.rs` and
  `src/engine/write/maintenance_coord/checkpoint_build/freeze.rs`.
- Publication uses `src/engine/write/maintenance_coord/publication/analytics.rs`,
  `src/engine/write/maintenance_coord/publication/install.rs` and
  `src/engine/write/maintenance_coord/publication/continuation.rs`.

`persist::Remote::carried_generations` records coalesced inclusive ranges
above the exact snapshot. Absence means no carries. Recovery requires
exactly one carry or delta for every later generation. Reject gaps and
overlaps. A delta at generation `g` still names parent `g - 1`. A new
snapshot clears covered ranges. Carries add no GC object references.

- See `src/engine/directory/bbtree/directory.rs`,
  `src/engine/directory/bbtree/persist.rs` and
  `src/engine/directory/bbtree/recover.rs`.

### Tier 3. Rewrite physical layout

Admit dead-row purges, balanced small-file packing or material overlap
reduction. For overlap, require the selected peak threshold and minimum
gain. Require the live-row-weighted mean fanout to fall by the merge
factor unless the set relieves a catalog warning. Validate actual live
coverage during build and revalidate against the current head at commit.
Patch presence alone gives no physical benefit. An explicit request with
no eligible work completes without publication.

- `src/engine/checkpoint/compaction/catalog.rs` tracks structural debt.
  `src/engine/checkpoint/compaction/select.rs`,
  `src/engine/checkpoint/compaction/plan.rs` and
  `src/engine/checkpoint/compaction/fanout.rs` select and rank candidates.
- `src/engine/checkpoint/compaction/build.rs` and
  `src/engine/checkpoint/compaction/commit.rs` verify progress.
- `src/engine/write/state/compaction.rs` owns scheduling and exhaustion.
  `src/engine/write/state/compaction_lifecycle.rs` separates physical and ordinal counters.

## Local verification

Each mode used one matched pair on macOS with fresh SeaweedFS fixtures.
A is Stage 2B and B is the implementation above. The device-rich workload
used seed 47, one million preload rows and 180-second rounds. Each arm
completed 4,320 reads per round and 0, 10,800 and 21,600 write batches.
Traces and selected answer checks matched. Each round drained to
`C = Q = I` with zero backlog. One pair cannot measure run-to-run variance.
MB means one million bytes. Totals include drain.

### Enabled pair 2

R1 physical publications fell from three to zero. Scan bytes fell from
356.67 to 0.63 MB. R2 uploads fell from 785.29 to 536.55 MB and drain
fell from 8,117 to 4,396 ms.

| R3 metric | A | B | Change |
| --- | ---: | ---: | ---: |
| Attempted uploads, MB | 1,939.96 | 1,399.60 | −27.85% |
| Moved rows | 7,302,357 | 4,257,625 | −41.70% |
| Scan bytes, MB | 4,160.66 | 2,675.14 | −35.70% |
| Segment requests | 67,324 | 49,238 | −26.86% |
| Drain, ms | 4,763 | 4,072 | −14.51% |
| CPU, s | 235.174 | 196.575 | −16.41% |
| Sampled peak RSS, MiB | 7,407.3 | 6,966.1 | −5.96% |
| Peak disk, MiB | 803.3 | 688.5 | −14.29% |
| Worst write p99, ms | 8.199 | 6.231 | −24.00% |
| Total IndexPause, ms | 332.417 | 255.562 | −23.12% |

**User-approved exception.** B exceeded the unchanged 250.000 ms internal
pause target by 5.562 ms. The exception applies only to this local result.
Uploads cleared the 1.40 GB ceiling by 397,171 bytes and exceeded the
required 18% reduction.

B drained with 34 Base files against 31. Drain uploads rose from 81.52 to
128.08 MB, or 4.20% to 9.15% of R3 uploads. Peak `Q - C` rose from 1,935
to 2,062 revisions and peak uncheckpointed bytes from 57.53 to 61.80 MB.
Worst query p99 rose from 19.935 to 20.175 ms. The indexed wide-site-summary
p99 rose 2.752 ms.

### Disabled pair 1

Both arms recorded zero physical publications and pauses. R3 upload
attempts rose 0.01%, scan bytes fell 0.02% and both made 20,365 segment
requests. Both recorded 16 checkpoint advances and six exact shard rewrites.
Sampled peak RSS and peak disk matched at reported precision. Peak watermark
gaps matched. B had one more Base file after preload. R1 scan bytes rose
from 582,240 to 1,460,628. R3 indexed pk-point-lookup p99 rose 2.576 ms.
No sustained foreground amplification appeared across R2 and R3.

### Checks

- All seven fast gates passed. Zero probe markers remained.
- `cargo test --locked` passed 1,103 tests, including 32 new M9 cases
  above the 1,071 baseline. All 60 local golden reports passed.
- `make e2e` passed 24 of 24 cases. All six `golden::s3` reports passed.
  `test/bench/mixed/smoke.py` met all five expectations, including the
  expected overload rejection.
- The original 66 golden reports were restored. No test fixture remained.
  The untracked reference archive was absent at final audit. Its location
  is unresolved. The Supervisor cleared the tracked changes separately.

## Next session

### Cloud Tier-2 validation

1. Obtain authorization. Use the [benchmark command](../benchmark.md#d-benchmark-command-line)
   and the engine settings for PR #20, run `46532ae4-f9c4-4081-9031-7369d529ec4f`.
   Build the release benchmark with `mimalloc`. Use EC2 `m5.xlarge` and S3
   in `ap-southeast-2`. Keep GC disabled for this comparison. Isolate the
   S3 prefix, output and local data for each arm.
2. Match device-rich, seed 47, three million preload rows, 60 seconds of
   warmup and 24 queries/s. Run three 240-second rounds at 0, 6,000 and
   12,000 write rows/s. Preserve the workload, policies and resource caps.
3. Check traces, completed work, answers and backlog before comparing cost.
   Compare R3 `upload_attempt_bytes` from start through drain. Report load
   and drain separately. Require `scan_files < 2,976` and
   `scan_segment_requests < 101,122` beyond control variation. Verify
   counter semantics first. Local runs reported zero file scans despite
   nonzero segment requests.
4. Correlate `IndexPause` with `I - Q` and `wait_indexed` p99. Check
   sustained convergence of file count, overlap and outstanding maintenance.
   Check for repeated builds with no progress. Separate advancing checkpoint
   traffic from physical relocation before testing whether PK deltas and
   shards still dominate at about 2.8 times Base bytes. Retain refill costs,
   CPU, memory, disk and individual query tails in the comparison.
5. Review results before requesting PR approval. Keep the local pause
   exception separate from cloud acceptance.

### Deferred tracks after Direction 2

| Track | Work |
| --- | --- |
| P0-2 | Isolate advancing-checkpoint `PublicationUnknown` from local writes and old-Base reads. Preserve uncertainty barriers. |
| P1-1 | Account for memory-mapped L1 page-cache residency under the memory limit. Test Linux cgroup v2. |
| P1-2 | Move mutation lookup and consolidation off the read runtime and query memory budget. |
| P1-3 | Validate sustained cloud operation with GC enabled. |
| P1-4 | Retest cold and warm reads. Evaluate Fixed predicate pushdown, column cache identities and adaptive checkpoint placement. |
| P1-5 | Verify caller attribution before evaluating hardware SHA-256 off async workers. Then assess parallel table recovery. |

### Retired sessions

Never reuse, resume or message these nine sessions. Start fresh sessions.

| Stage | Session IDs |
| --- | --- |
| Stage 2B revision 1 | `6173e91a-229b-486d-ba13-c0931ec76836`, `851a51c3-8bdf-483b-8c6f-f9c8046bfabc`, `d79fdb3b-9eb2-4496-8b91-705d1ec4d949` |
| Stage 2B revision 2 | `4a0eabdb-cc96-4dfe-89c6-5f84e836310c`, `73b97323-1416-475c-993e-6618b0994ae3`, `401a8d5c-d6d0-4132-8bb7-0e5340922b0c` |
| Phase 3 | `6bf3101e-01a8-4d19-94d0-e8fbd808185e`, `9e1f7fcd-9434-44c7-bb13-790caf450c2d`, `b454e4fb-9067-4bf5-bafc-97ce3c6c0906` |
