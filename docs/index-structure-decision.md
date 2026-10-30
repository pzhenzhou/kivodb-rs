# Index structure decision

Decision: the exact PK directory uses bbtree sharded file maps on local SSD.
Date: 2026-10-28.
Supersedes: the 2026-10-18 decision to retain the COW B+tree (see
"Superseded decision" below).

Status: decided, not implemented. Implementation and acceptance belong to
stage S5 of the index refactor. The probe results below are component
measurements. They are not production performance acceptance.

## Terms

- Exact PK directory: the index that maps a typed PK to its live `FileRow`
  (`FileID`, ordinal). The background Q build uses it for batched old-location
  resolution. Its contract is in
  [index-read-write-design.md](../index-read-write-design.md) D05.3.
- Shard: one immutable bbtree file map that covers a disjoint PK range
  `[lo, hi)`. A shard holds at most 1,000,000 entries.
- Shard directory: the ordered list of shards for one table history.
- L0: the in-memory list of recent generation deltas. L0 holds at most three
  deltas.
- T: one in-memory cumulative tier. When L0 holds three deltas, a T rebuild
  merges them into T. T and L0 together hold all changes that are not yet in
  the shards.
- Shard rewrite: the merge of T and L0 into the shards that receive entries.
  A shard rewrite produces a new PK snapshot.
- PK snapshot: one shard directory and all shards that it references.
- PK delta run: the PK changes of one manifest generation, sorted by PK.

## Decision

1. The exact PK directory uses one data structure only: bbtree 0.1.6,
   revision `1c72bd27994ed0a38694b029618e80115e22644f`, with the `file`
   feature. The license is MIT OR Apache-2.0.
2. The base is a set of shards on local SSD. Kivo maps each shard with mmap
   and holds the mapping in an `Arc`.
3. A lookup reads at most four in-memory layers (three L0 deltas and T) and
   one shard.
4. The in-memory layer budget is global across tables. The default is 512 MB.
   The value is configurable. Usage is the sum of all T, plus the sum of all
   L0, plus the largest T (the rebuild peak). When usage exceeds the budget,
   the table with the largest T rewrites its shards first.
5. A shard rewrite reads only the shards that receive entries. Other shards
   keep their files and their S3 `ObjectRef`.
6. S3 stores the shards, the shard directory, and one PK delta run for each
   manifest generation. S3 is the recovery authority. Local shard bytes and
   S3 shard bytes are identical.
7. A directory view (shard directory, T, L0) is immutable. A new view
   replaces the old view as a whole. A pinned ReadView keeps its view.
8. A local persistent disk is a deployment requirement. Kivo does not support
   deployment without one.
9. During a full index recovery, Q waits and write admission stays closed.
10. The COW B+tree has no production role after S6. It is not a fallback.
    Bf-Tree is not a fallback.

The zonemap file directory and the `deletions` table do not use bbtree. They
are sharded Arrow arrays in memory and Arrow IPC objects on S3. Stage S3
implemented them (commit `c1e5dcb`).

## Measured evidence

All probes ran on one Apple M4 host (aarch64-apple-darwin), with
nightly-2026-06-21 and release builds. The bbtree fixtures use 16-byte PKs
and 44-byte values. The COW fixtures use 16-byte PKs and one file identity. Each value is a five-sample median unless the row states
otherwise. The logs are under `tmp/index-review/` on the probe host. That
directory is gitignored, so this table repeats the numbers.

| Case | Question | Result | Log |
| --- | --- | --- | --- |
| B1 | Does bbtree build on the project toolchain? | Pass. Build, clippy and fmt pass for the probe manifest. `cargo tree -d` reports no duplicates. | `bbtree-final-build.log`, `bbtree-final-clippy.log`, `bbtree-final-fmt.log`, `bbtree-duplicate-dependencies.log` |
| B2 | What does one file map cost to build? | 1M entries: peak RSS 68.70 MB. 10M entries: peak RSS 678.18 MB, file 646,536,192 bytes (64.65 bytes per entry), build 121.16 ms, write and sync 220.97 ms. Build memory grows linearly with entries. | `bbtree-writer-summary.json`, `bbtree-writer-rss-*.log` |
| B1b | Does a sequential read of an old shard copy it? | Pass. One 1M-entry shard: RSS growth 0 B (baseline and peak 67,289,088 B). All keys and values matched in order. | `bbtree-b1b-r2-summary.json`, `bbtree-b1b-r2-*.log` |
| B4 | What does a random/32K batched lookup cost with four layers? | Pass. Ten 1M-entry shards and 40 generations of 32K random mutations, merged into four tiers. Hot median 7.040916 ms (range 6.810750 to 7.560417 ms). | `bbtree-b4-r5-hot-summary.json`, `bbtree-b4-r5-hot-k40-random-*.log` |
| B4 control | Same shards and random/32K queries, with 0 and with 40 unmerged layers | 0 layers: hot median 3.223209 ms. 40 layers: hot median 30.251875 ms. | `bbtree-b4-r2-hot-summary.json` |
| B4 cold | Same workload, 0 layers, after a cache purge | Cold median 1544.661 ms. Cold random lookups depend on the OS page cache. | `bbtree-b4-r4-cold-summary.json` |
| COW control | random/32K on the 10M COW B+tree | Warm lookup median 1145.47 ms. Build plus pack median 10404 ms. | `bf-cow-random-{1..5}.log` (table in `probe-bf-tree.md`) |

The B2 result is the reason for sharding. One file map for 10M entries needs
a peak process RSS of 678.18 MB to build. A shard of 1M entries needs a
peak process RSS of about 68.70 MB. A rewrite processes one shard at a time.

The B4 four-tier result measures a static layout. It does not validate the
policy that keeps the layer count at four. S5 tests that policy.

## Excluded alternatives

Each row repeats one row of the exclusion table in the design proposal,
section 5.3 (`tmp/index-review/index-three-layer-design-proposal.md`).

| Alternative | Reason for exclusion | Evidence type | Evidence |
| --- | --- | --- | --- |
| A: COW B+tree on S3 (current prototype) | 32K random mutations replace 4,123 of 4,126 leaves and output 512.609 MiB for one batch on a 10M base. Two directory structures in one system are not acceptable. | Measured (one run) | Proposal 5.3 row A; `cow-review-20261026-short-10m.log`, `cow-review-20261026-summary.csv` |
| Bf-Tree 0.5.6 | A range scan after CPR recovery panics with `unreachable!` at `leaf_node.rs:284`. `dealloc_offset` is a no-op, so disk space is not reclaimed: after 100K inserts and 100K deletes the file was 9,113,600 B; after 100K inserts of different PKs it was 18,219,008 B. `StdVfs` does not check read and write lengths. Each issue needs a fork fix. | Measured (panic, reclaim); source inspection (`StdVfs`) | Proposal 5.3 row Bf-Tree; `bf-comparable-smoke-recovery.log`, `bf-comparable-smoke-cpr-only.log`, `bf-final-reclaim.log`, `probe-bf-tree.md` |
| C: file directory only, one side index per file | Each checkpoint must prove absence for 32K new PKs. With a 0.8% Bloom false-positive rate and 1,000 files, each PK has about 8 false candidate files, so about 256K S3 range reads. Read amplification grows with the file count. | Estimate. Not measured. | Proposal 5.3 row C |
| D: bucket index (Hudi) | The file count multiplies by the bucket count. Smaller files hurt the scan and compression of the main analytical workload. | Design reasoning. Not measured. | Proposal 5.3 row D |
| E: full in-memory directory (`BTreeMap`, ART) | Memory grows with the row count. | Prior decision | Proposal 5.3 row E; [index-read-write-design.md](../index-read-write-design.md) D02 |
| One bbtree file map for the whole base | Build memory is linear in entries: 678.18 MB for 10M entries. | Measured (B2) | Proposal 5.3 row "single file map"; `bbtree-writer-summary.json` |

## Not measured

These cases have no result yet. The 2026-10-28 task revision keeps only
the cases that guard a correctness contract or a resource limit. The mapping
is in `tmp/index-review/bbtree-usage-and-tests.md` section 4.

| Case | Content | Task |
| --- | --- | --- |
| B3 | Shard open time (`open` and `open_unchecked`) | Cancelled. It does not affect a decision. |
| B4c | Four-layer lookup with a cold cache | Cancelled. Cold lookups depend on the OS page cache. |
| B5 | L0 delta build | Cancelled. It does not affect a decision. |
| B6 | T rebuild peak | IX-S5-02, as a budget counter assertion |
| B7s | Shard rewrite workspace and time at about 3.72M entries in T | Workspace: IX-S5-06, as a counter assertion. Time: IX-S7-03 |
| B8 | Old view across a T rebuild and across a shard rewrite | IX-S5-02, IX-S5-06 |
| B9 | Cross-shard prefix scan against a model | Cancelled as a separate case. The IX-S5-02 component tests cover it. |
| B10 | Volume-loss recovery bytes and time | IX-S5-03, one run |
| B11 | Concurrency on Linux | Cancelled. Kivo publishes only immutable maps (see the issue #18 risk below). |
| B12 | Variable-length PK | Cancelled as a performance case. The IX-S5-02 component tests cover the function. |

The four-layer cold lookup is not measured. The dependency review of the
bbtree `vstd` and Verus support crates was completed and approved on
2026-10-28 (`tmp/index-review/ix-s5-02-dependency-review.md`).

## Recovery budget in effect

These values come from decision IX-S0-01 (b), revised on 2026-10-28. They
are analysis thresholds, not measured results and not product commitments.

- Scope: one table with 10M rows, 16-byte PK, one file identity. 100M rows is
  extrapolation only.
- Recovery download limit: 1 GiB. The recovery download is the actual bytes
  of the latest PK snapshot plus all PK delta runs after it.
- No separate snapshot limit and no separate delta limit. The 2026-10-28
  decision removed the earlier 512 MiB sub-limits, because the measured 10M
  shard set is 646,536,192 bytes (616.6 MiB).
- No fixed generation count. The generation limit derives from 1 GiB. For
  10M entries and random 32K mutations, the limit is about 305 generations.
  This is an estimate.
- A shard rewrite starts when one of these conditions occurs first: the
  global in-memory layer budget is exceeded; or the next PK delta run would
  make the recovery download exceed 1 GiB.
- The publisher completes the shard rewrite before it publishes the recovery
  chain. It does not publish a chain over the limit.
- If one PK snapshot alone exceeds 1 GiB, Kivo reports the budget as not met.
- Write admission closed time: at most 60 seconds, on the M4 host with the
  local SeaweedFS fixture. Real S3 needs a separate measurement.
- Revision rule: B10 (IX-S5-03) measures the actual bytes and time. If the
  result is inside the limit, the limit becomes 1.5 times the measured value.
  If the result is over the limit, reduce the shard rewrite interval first,
  then evaluate the recovery path. Do not increase the limit.

## Risk handling

The system has one directory structure. When an implementation problem
occurs, change the use of bbtree. Do not change the structure.

| Risk | Handling |
| --- | --- |
| The `vstd` or Verus support crate review fails | Pin a fork. Record the upstream revision, license, changes and maintenance owner, as AGENTS.md requires for source adaptation. |
| A layer-count or memory-budget acceptance fails | Adjust the shard size limit, the T rebuild trigger and the shard rewrite trigger. Do not add memory layers. |
| Random lookups slow down when the page cache is too small | Record this as a resource-accounting issue. Do not add a separate cache inside the directory. mmap pages are not charged to the Kivo ledger; Kivo records RSS. |
| bbtree issue #18 (open) reports overlapping non-atomic reads and writes in the concurrent map API | Use only completed immutable maps. This avoids the reported overlap. It does not prove the soundness of all immutable-map operations. Review again at integration. |
| `FileMap::open_unchecked` requires unchanged valid bytes | Keep each shard file immutable for the full lifetime of its mapping. Delete a shard file only after the last reference is released. |
| A bbtree version upgrade changes the file layout | The file map header carries a version and a layout fingerprint. An upgrade rewrites all shards. |

## Superseded decision

The 2026-10-18 decision retained the COW B+tree for the next stage. It used
the F3 component measurements
([F3 measurements](../tmp/index-refactor/evidence/f3-measurement.md), local
and gitignored). That decision did not have a target workload or an
alternative with measured results.

The 2026-10-26 review measured the COW cost again (exclusion row A). Random
32K updates replace almost all base leaves in each generation. The bbtree
probes then gave an alternative with measured lookup and build costs. The
user selected bbtree on 2026-10-28, after the Bf-Tree probe failed.

These contracts from the old decision stay in force: ordered upsert
semantics, exact historical PK resolution, original operation results,
immutable reader pins, and SHA-256 integrity. The old decision's limits on
production claims also stay in force: component measurements do not replace
a target workload, real reader integration, and measurements with checkpoint
progress and maintenance debt.
