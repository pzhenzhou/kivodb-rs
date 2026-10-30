# Exact directory contract and retained protocol trees

Status: the former data-directory tree contract is retired (S6, 2026-10-30).
The write-side exact PK directory is implemented with immutable bbtree shards
and memory layers. Primary, File and Selection IPC trees are removed. Operation,
Revision and GC retain IPC trees and packs under the approved S6 exception.
Query execution and DataFusion integration remain planned.

The [index design](../index-read-write-design.md#d05) owns business visibility.
The [persistence format](index-persistence-format.md) defines wire schemas.
This document defines ownership, failure and lifecycle boundaries. It does not
change publication authority or claim performance results.

## Exact-directory boundary

The consumer contract is
[`index/exact.rs`](../src/engine/index/exact.rs).
The implementation is
[`storage/analytics/exact/`](../src/engine/storage/analytics/exact/mod.rs).
Composition injects the implementation. The directory does not allocate logical
revisions, advance I/Q/C, CAS CURRENT or decide WAL reclamation.

A directory generation fixes one history and one immutable mapping. A live entry
maps a complete physical PK to VersionStamp and FileRow. The version stamp is
revision plus mutation ordinal. The location uses a stable file dictionary and
a UInt64 ordinal. The pinned zonemap and deletion state must validate the
returned location. Errors and uncovered files cannot become absent results.

The write-side resolver checks the Tail locator first. It then uses the fixed
base directory and resolves uncovered files. The real uncovered-file reader
charges and downloads the full encoded flat segment, then projects PK and
required system columns. It must finish all required files before proving
absence. It is not a query scan or a remote column-only reader.

| Operation | Contract |
| --- | --- |
| Batch lookup | Preserve request association; return live or proven absent for each key. |
| Prefix/export scan | Use one fixed comparator and generation; preserve order and propagate errors. |
| Batch upsert | Build a private candidate from sorted final changes; publish no partial batch. |
| Pin | Keep immutable shards, layers, file dictionary and leases alive for the view. |
| Rewrite | Produce a private candidate and reuse unaffected shard identities; publication remains with its owner. |

Kivo resolves ordered batch winners before constructing final changes. Sorting
PK changes does not change input mutation order or original operation results.
A component map insertion is not proof of batch atomicity.

## Immutable view and budgets

A view holds a shard list, at most three L0 maps and at most one cumulative T
map. Lookup checks newest L0 first, then T, then one routed shard. Tombstones
in memory suppress old shard entries. A T rebuild merges old memory layers
without changing an already published view.

Each shard has at most 1,000,000 live entries. A rewrite processes one shard
at a time. It merges changed entries with the old ordered iterator and omits
tombstones. It splits oversized output into balanced shards. Two adjacent
shards can merge only when both receive changes, one has fewer than 250,000
entries and the combined result fits the shard limit. A shard without changes
keeps its bytes and ObjectRef. Empty output removes that shard; adjacent routing
ranges extend without rewriting an unchanged neighbor.

The global `exact.memory_bytes` default is 512,000,000 B. Reservations include
retained memory layers and rebuild work. The rebuild allowance uses the measured
construction bound plus margin in `exact/layer.rs` and `exact/budget.rs`; it is not a proof based
on the earlier `2 * T + L0` estimate. Pressure selects the largest T for rewrite.
File-map pages use OS page cache and are outside that layer quota. The quota
is not a process RSS limit. Local disk charges use `exact.local_bytes`.

The owner admits CPU and blocking work before dispatch. Published maps never
have overlapping readers and writers. An observer's cancellation cannot release
buffers, files or permits still used by accepted work. File deletion failure
retains the path and disk charge for retry.

## Publication, recovery and lifecycle

Every manifest generation confirms a PK delta, even for no PK changes or
fixed-C compaction. A snapshot is a shard directory plus its referenced shards.
After a rewrite, `covered_delta` retains the delta already included in that
snapshot; recovery replays only later `deltas`. The current recovery-chain byte
cap is 775,926,618 B. It excludes covered evidence and includes the snapshot
and every replayed delta. Memory pressure can trigger an earlier rewrite.

The publication owner freezes child references, confirms the manifest CAS,
and then installs the coherent local generation. Upload failure leaves the
old view authoritative. Unknown CAS outcomes retain the original publication
identity and prepared state until resolved. Retrying does not create a new
logical publication. Compaction relocation must be complete in remote PK
artifacts before its manifest becomes authoritative.

Recovery validates table/history, generation continuity, object identities,
file-map layout and values. Normal restart reuses valid installed shards but
still reads remote snapshot metadata and deltas. Volume loss additionally
requires shard downloads. Q waits and write admission stays closed until full
recovery and installation succeed. A local file is a recoverable representation,
not the authority for an unpublished generation.

Close releases owner references, retains installed shard files and installation
metadata, and cleans unpublished temporary files. DROP retires local files.
Old pinned views retain their immutable mappings and leases until release.
Startup removes files absent from the installed record. Neither unlinking a
file nor dropping a request proves that all mapped consumers have finished.

## Upstream boundary and maintenance

The dependency is bbtree 0.1.6 at revision
`1c72bd27994ed0a38694b029618e80115e22644f`, licensed MIT OR Apache-2.0.
Kivo uses completed immutable maps and `FileWriter::from_ascending`.
It validates file bytes before `FileMap::open_unchecked`. The backing mmap must
remain unchanged for every borrowed lookup. A version or layout change needs
an explicit shard rewrite and compatibility decision.

The variable-key slot and heap adaptation is local to
[`variable.rs`](../src/engine/storage/analytics/exact/variable.rs) and
[`heap.rs`](../src/engine/storage/analytics/exact/heap.rs).
Those files record the upstream revision and safety obligations. The retained
license is
[`UPSTREAM-LICENSE.txt`](../src/engine/storage/analytics/exact/UPSTREAM-LICENSE.txt).
Kivo's exact-directory maintainer owns these adaptations, their regression
checks and compatibility review. This work does not fork or modify bbtree.

## Retained Operation, Revision and GC trees

These trees still use
[`tree/`](../src/engine/storage/analytics/tree/mod.rs),
[`pack/`](../src/engine/storage/analytics/pack.rs) and
[`schema.rs`](../src/engine/storage/analytics/schema.rs).
Their directory tags and IPC bindings are in persistence-format section 7.
They are not PK lookup fallbacks and do not contain File or Selection leaves.

The algorithm reference remains bbolt v1.4.3, revision
`68e6b96e6b74ebc396ac1aa7186c92e616960bd1`, MIT license, Copyright 2013
Ben Johnson. Kivo uses its algorithms and test scenarios as references; it does
not use bbolt native page bytes, mmap ownership or freelist reclamation.
The original reference record names `node.go`, `cursor.go`, `node_test.go`
and `bucket_test.go`. Kivo's protocol-tree maintainer owns the implementation
and checks applicable upstream fixes. No new source adaptation occurs here.

The retained contract has these six parts:

1. The async owner prefetches verified pages and reserves workspace. The
   synchronous builder does not perform I/O. Missing pages request a bounded
   retry; they do not mean absence.
2. Splits obey actual IPC encoded/decoded caps, complete keys and bounded
   references. There are no overflow pages or oversized-node exceptions.
3. Temporary merge state is charged before construction. Final pages obey
   minimum child counts and depth limits. Failure preserves the old root.
4. History-bound fill targets guide splits. Hard bounds take precedence.
   Reopen does not substitute process defaults.
5. Private candidates expose child-before-parent dependencies. Confirmed child
   pack identities precede parent encoding. Unchanged PageRefs retain their
   packs; GC candidates alone do not authorize deletion.
6. Logical-model, encoding-bound, publication and old-view tests protect
   separate contracts. A tree model alone cannot prove Unknown resolution,
   cancellation or recovery behavior.

Internal separators are complete lower bounds. The first bound inherits the
parent interval; null at the root means negative infinity. The next lower bound
is the current child's exclusive upper bound. Equality routes to the next
child. Internal pages have 2–128 children and at most 32 levels. A pack is
retained while any protected root references any page in it.

## Evidence boundary

S3/S5 and IX-S6-01 task records contain executed correctness checks. This prose
rewrite does not rerun them or establish new performance results. The S6
checklist validates source/schema correspondence and document scope. It does
not claim that all read-path or later crash/release acceptance is complete.
