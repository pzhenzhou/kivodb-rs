# Rust Write Path Index Design

Scope: This document describes the existing index model and its earlier design.
For the new format, the [index refactor](../index-read-write-design.md) supersedes
automatic secondary roots, resident base maps, and query-time version screening.
The [persistence format](index-persistence-format.md) defines the new page
contracts. The typed KeyCodec rules below remain applicable. These target
changes do not claim that the current implementation has been replaced.

Status: Typed KeyCodec, immutable memory index roots, and Q publication are
implemented. See [index publication](index-publication.md) for the executable
scope and limits. The current full checkpoint path persists indexes and installs confirmed bases.
The new paged directories and prepared visibility remain unimplemented. The [write design](write-path-design.md) defines Put, ownership,
and `C <= Q <= I`. The [checkpoint design](checkpoint-design.md) defines persistent
authority. Indexes never replace the [WAL](wal-log-design.md) as decided history.

## 1. Structure and library choices

Implement PK location first, ordered/timeline roots second, and field postings
third. Publish them together. Query execution and SQL planning remain separate.

| Structure | Representation | Purpose |
| --- | --- | --- |
| Tail PK locator | `imbl::OrdMap<EncodedKey, Arc<TailVersion>>` | Latest mutation for every PK in `(C,Q]`, including deletes and predicate-nonmatching updates. |
| Named ordered root | `imbl::OrdMap<OrderedKey, Arc<TailVersion>>` | Equality, left prefixes, ranges, and tuple order with PK tie breaking. |
| Timeline root | Same ordered map over `(partition, sort, PK)` | Ordered user timeline with a bounded sort window. |
| Field dictionary | `imbl::OrdMap<EncodedKey, Arc<FieldEntry>>` per stable FieldPath | Equality and ranges over a field, including non-prefix parts of composite keys. |
| Posting directory | `imbl::OrdMap<MemPageId, Arc<PostingPage>>` | Keep row domains separate; page-local membership. |
| Posting page | `Vec<u16>`, `Vec<Range<u32>>`, or `roaring::RoaringBitmap` | Sparse offsets, contiguous offsets, and dense membership. |
| Dirty-page cache | Private standard HashMap | Clone each changed page once per batch. Never publish the cache. |
| Access-path directory | Small immutable map from KeyID to physical root ID | Share identical field tuples without losing catalog identity. |

Use upstream [imbl ordered maps](https://docs.rs/imbl/latest/imbl/ordmap/index.html)
for structural sharing. Use [roaring](https://docs.rs/roaring/latest/roaring/bitmap/struct.RoaringBitmap.html)
for bitmap operations and portable payloads. Do not implement a balanced tree or
Roaring library. Pin versions after Send/Sync, compiler, feature, and dependency
checks. The [write dependency inventory](write-path-design.md#9-data-structures-and-dependency-decisions)
lists the remaining structures. No dependency is added by this design task.

## 2. KeyCodec and typed identity

KeyCodec lives under `engine::index`. Shared schema/path values live in `common`.
Preparation, replay, index construction, and checkpoint construction use the same
codec. The codec does not choose commit revisions or publish roots.

```rust
struct EncodedKey(Arc<[u8]>);
struct FieldPath(Arc<[FieldId]>);
struct BoundKeys<'a> { schema: &'a TableDef, batch: &'a RecordBatch }
struct PrimaryRow { key: EncodedKey, input_ordinal: u64 }
struct RowKeys {
    primary: EncodedKey,
    named: Vec<(KeyId, EncodedKey)>,
    fields: Vec<(FieldPath, EncodedKey)>,
    timeline: EncodedKey,
}

trait KeyCodec: Send + Sync {
    fn bind<'a>(&self, schema: &'a TableDef, batch: &'a RecordBatch)
        -> Result<BoundKeys<'a>, KeyError>;
    fn encode_primary(&self, bound: &BoundKeys<'_>)
        -> Result<Vec<PrimaryRow>, KeyError>;
    fn encode_row(&self, bound: &BoundKeys<'_>, ordinal: u64)
        -> Result<RowKeys, KeyError>;
}
```

These synchronous methods run in bounded CPU work. They borrow immutable input
only until return and produce owned bytes. Validate names, paths, declared types,
dictionary indices, parent validity, and ordinal bounds before access. No fallback
encoding exists for unsupported types. Errors distinguish invalid input, limits,
and unsupported types. Persisted invalid encodings are Corruption. Cancellation
of the owning build is checked between bounded row chunks; returned partial keys
cannot be published. The codec has no close state or retained request work.

Key encoding v1 starts with one version byte and then typed tuple components.
Schema determines each component's declared type. Byte order is unsigned lexical
order. Compare only keys under the same field/type/comparator specification.

The Rust v1 tags are bool=1, int32=2, int64=3, uint64=4, UTF8=5, binary=6,
timestamp=7, and decimal128=8. These tags are independent of the Go format.
Dictionary keys encode the referenced logical value with its scalar tag.
Timestamp keys require Arrow microseconds with timezone `UTC`.
Decimal keys require the declared precision and scale. Encoding checks that the
coefficient fits the declared precision.

| Logical component | Ordered encoding after type tag |
| --- | --- |
| bool | 0 or 1 |
| int32 / int64 | Big-endian two's-complement bits with sign bit inverted |
| uint64 | Big-endian unsigned bits |
| timestamp | Signed microsecond UTC count, sign bit inverted; validate declared unit/timezone |
| decimal128 | Fixed declared precision/scale; signed 128-bit coefficient, sign bit inverted, big-endian |
| UTF8 / binary | Raw bytes with `00` escaped as `00 FF`, followed by `00 00` terminator |

Types use distinct stable tags. Variable components have an unambiguous terminator;
concatenation cannot confuse tuple boundaries. UTF8 uses byte order, not locale
collation. Do not compare decimals across scales or timestamps across unbound
units. NULL leaves or parents, floating-point keys, Dynamic paths, and container
keys are unsupported. Normalize dictionary values to their logical scalar.
Check encoded length before growth and use checked arithmetic. Prefix intervals
use validated tuple boundaries, not arbitrary truncation of escaped bytes.
All upper/lower range endpoints carry explicit included/excluded bounds.

The concrete `KeyCodec::bind` method returns borrowed `BoundKeys`. Binding builds
one column-name map for each required struct level. It binds each stable field
once, even if several named keys use that field. `encode_primary` retains every
input ordinal. `encode_row` supplies named tuples, scalar-field tuples, and the
timeline tuple for write-side index construction. The codec does not validate or
convert the value column. Put preparation must perform those checks separately.
Query ranges, candidate cursors, and query execution remain reserved interfaces.

## 3. Batch duplicates and cross-batch upsert

Put is an ordered atomic batch of complete-row upserts. It preserves every input
row, including repeated full PKs. The last mutation for a PK wins. This deliberately
differs from Go's duplicate rejection and requires the proposed WAL v2 contract.
There is no foreground duplicate map, sorting, winner gathering, or base lookup.

| Input / mutation ordinal | PK | Partition | Sort | Value | Final visible state |
| --- | --- | --- | --- | --- | --- |
| 0 | 7 | A | 10 | old | Replaced privately by ordinal 2 |
| 1 | 9 | A | 11 | other | Remains at payload ordinal 1 |
| 2 | 7 | B | 12 | new | Remains at payload ordinal 2 |

The partition-changing example above is conceptual. The current TableDef requires
the partition key to be a PK subset. Native Put tests therefore change a named
field and sort field under the same PK, rather than violate that constraint.

This Put has one revision and `affected_rows = 3`. WAL retains all three mutations
and payload rows. Every row must satisfy the schema and codec rules. Invalid
values in ordinal 0 still reject the whole batch; ordered upsert is not a mechanism
for ignoring invalid writes. Intermediate states never become visible to readers.

The private index builder processes mutations in vector order. It compares the
same-history `VersionStamp { revision, mutation_ordinal }` lexicographically.
Later ordinals within the same batch are valid replacements, not revision errors.
A lower stamp or a repeated stamp with different content is corruption. The
ordinal is the mutation-vector index; payload ordinals and final file ordinals
are separate domains. Native Put happens to use matching input/payload/mutation
ordinals, but replay must not assume that for records containing deletes.

For each mutation, the builder uses the persistent map's ordinary insert/remove
operations on its private root:

1. Look up the previous tail version by full PK.
2. Remove that version's ordered memberships and field-page offsets if it is a Put.
3. Replace the PK locator with the new stamp and MemRef, or a tombstone.
4. Insert the new row's ordered memberships and field-page offsets for a Put.
5. After all complete revisions selected for this turn succeed, publish all roots
   and Q once. The minimum publication unit is one complete revision.

The map implements replacement and structural sharing. Kivo supplies row versions
and coordinates the secondary structures; a generic map cannot enforce that
cross-index transaction by itself. A private builder can mutate its exclusively
owned nodes across the whole batch. It does not clone a snapshot for every row.
This avoids a foreground deduplication stage. It can still perform intermediate
background index updates for repeated keys; no unmeasured throughput claim follows.

If the old row exists only in the base, leave its immutable objects unchanged.
The new tail locator screens the base row out at the new Q. A later checkpoint
physically omits that old row. Even when a key value is unchanged, replace its
row membership with the new location. Unrelated PKs with the same secondary value
remain in the posting page.

### Example across publication boundaries

Assume base C=10 contains PK 7 at `(A,10)` with value `old`. Put revision 11
changes it to `(B,12)` with value `new`.

| Snapshot | Locator and candidates | Visible result |
| --- | --- | --- |
| I=11, Q=10 | Q=10 has no PK 7 tail update. Raw revision 11 is ineligible. | Old base row remains visible. A filter for A still returns it. |
| New Q=11 view | Locator maps PK 7 to revision 11. New memberships contain B/12. | Old base row is screened out even for a filter that matches only A. |
| Retained Q=10 view | Its own old locator, base, and pins remain fixed. | Old row stays visible to this reader. |
| Installed C=11 | Winner written once at final FileID/ordinal. | New base holds revision 11; old base lives until old readers release it. |

### Database references and limits of reuse

[RocksDB WriteBatch](https://github.com/facebook/rocksdb/blob/main/include/rocksdb/write_batch.h)
provides the relevant ordered atomic-update contract. Its sequence-number model
is a reference for preserving mutation order. Kivo keeps one business revision
per batch and uses a mutation ordinal internally; it does not adopt RocksDB as a
second storage engine or treat raft-engine as a row KV index.

[MySQL upsert](https://dev.mysql.com/doc/refman/8.4/en/insert-on-duplicate.html)
applies update expressions on unique-key conflicts. Its constraints, triggers,
and affected-row rules are not Kivo native Put semantics.
[PostgreSQL ON CONFLICT](https://www.postgresql.org/docs/current/sql-insert.html)
rejects a statement that would affect the same row twice. Thus these systems do
not define one interchangeable bulk-upsert policy. Kivo adopts RocksDB's ordered
batch semantics while retaining its own Arrow, I/Q/C, and checkpoint contracts.

## 4. Immutable roots and private builders

```rust
struct TailVersion {
    stamp: VersionStamp,
    kind: MutationKind,
    location: Option<MemRef>,
    keys: Arc<RowKeys>,
}
struct OrderedKey { tuple: EncodedKey, primary: EncodedKey }
struct FieldEntry { pages: imbl::OrdMap<MemPageId, Arc<PostingPage>> }
struct MemPageId { run: RunId, page_no: u64 }
enum PostingPage {
    Array(Vec<u16>),
    Ranges(Vec<std::ops::Range<u32>>),
    Roaring(roaring::RoaringBitmap),
}
struct IndexSnapshot {
    identity: IndexIdentity,
    primary: imbl::OrdMap<EncodedKey, Arc<TailVersion>>,
    ordered: imbl::OrdMap<PhysicalIndexId, OrderedRoot>,
    fields: imbl::OrdMap<FieldPath, FieldRoot>,
}
struct IndexIdentity {
    history: LogIdentity,
    schema: SchemaIdentity,
    base: BaseIdentity,
    start_q: u64,
    target_q: u64,                        // Requested ceiling on input; completed prefix on output.
    root_epoch: u64,
}

struct IndexTurnBudget {
    max_revisions: usize,
    max_input_bytes: u64,
    max_cpu_work: Duration,               // Soft; checked at complete-revision boundaries.
}
trait IndexMaintainer: Send + Sync {
    fn empty(&self, definition: &TableDef, identity: IndexIdentity)
        -> Result<IndexSnapshot, IndexError>;
    fn build(&self, previous: &IndexSnapshot, records: &PinnedRecords,
        identity: IndexIdentity, budget: &IndexTurnBudget, stop: &BuildCancellation)
        -> Result<IndexSnapshot, IndexError>;
}
```

These methods borrow pins and roots for the full synchronous call and return one
owned private snapshot. They have no side effects on Q. Private failure/cancellation
drops the builder and owned new nodes. Stop checks occur between bounded work
chunks. The supervisor joins the CPU task before releasing its scratch permit.
`empty` establishes an independent tree generation. A checkpoint survivor rebase
uses empty plus replay, not clone of the old roots.

Cloning an imbl root shares tree nodes. Updating the private root copies affected
paths. Shared Arc values are immutable. A dirty-page cache makes a private page
copy before its first mutation in the batch. Never put mutable locks/cells inside
published values to bypass snapshot immutability. Finish replaces changed page
values and removes empty dictionary entries, then discards the dirty cache.
Old trees, rows, and pages release when their last owning root drops. Large root
destruction occurs outside publication locks and async worker critical paths.

This is persistent structural sharing. A full clone of a standard BTreeMap is
not this algorithm and must not be described as a persistent COW tree. Do not
copy Go's B-tree degree or promotion thresholds as measured Rust choices.

## 5. Ordered paths, timeline, and postings

Named roots order by `(declared tuple, full PK)`. Full PK is a deterministic tie
breaker, not an extra uniqueness constraint on the secondary tuple. Paths with
identical ordered stable fields and comparator share one physical root. Catalog
KeyIDs still map to that root individually.

The timeline orders by `(partition tuple, sort tuple, full PK)`. If no partition
key exists, use the empty partition tuple. Reuse an identical declared path;
otherwise reserve internal KeyID 0 and exclude it from user-assigned IDs. The
root supports a fixed partition and bounded sort interval. LIMIT optimization
still requires version screening and residual evaluation; this design does not
implement a query planner.

Each distinct indexed FieldPath has one dictionary, regardless of how many named
keys use it. A query for the second component of a composite key can use that
field's postings. Intersections only combine locations with matching RunID or
FileID domains. Postings provide membership, not tuple order. Bloom provides
optional negative pruning, not locations or complete predicates.

Split a row ordinal with `page_no = ordinal / 65536` and
`offset = ordinal % 65536`. Page numbers remain u64. Offset is u16. There is no
global 32-bit bitmap of row ordinals. For a final file page,
`page_span = min(65536, file_rows - page_no * 65536)`. Check multiplication,
subtraction, cardinality, and final-row bounds before use.

Use arrays for small sparse pages and the library bitmap when array storage would
exceed a full 65,536-bit page (8 KiB); this is an initial size rule, not a benchmark
claim. Private updates need not repeatedly select serialization formats. At
checkpoint, compare valid array, ranges, and portable Roaring payload sizes.
Choose smallest bytes with deterministic ties: array, ranges, then Roaring.
Ranges use u32 exclusive ends so 65,536 is representable. Published pages remain
immutable whichever representation is chosen.

## 6. Q publication and ReadView

```mermaid
flowchart TD
    A[Capture exact base, Q, epoch, and bounded revision prefix] --> B[Pin raw interval]
    B --> C[Build private PK, ordered, and posting roots]
    C --> D{Identity still matches and Q is not paused?}
    D -->|Yes| E[Swap complete roots and Q; increment epoch]
    D -->|No| F[Discard private roots and release pin]
    E --> G[Notify waiters; release previous owners outside lock]
```

The first implementation publishes bounded microbatches of complete revisions.
Schema/result-only records advance Q even when there are no row changes. A build
captures history, starting query-schema binding, full base identity (including
manifest object), base C, starting Q, root epoch, and an upper target no greater
than captured I. It pins that fixed raw interval. New ingestion cannot enlarge it.

Configure maximum revisions, logical input bytes, and CPU-work time per turn.
Count non-data revisions toward the record limit. Select a consecutive prefix;
stop before the next revision would exceed the count or byte budget. Always allow
one otherwise valid record to progress within hard workspace limits. Check time
and cancellation during row processing, but stop for publication only after a
whole revision. A large record can overrun the soft time/byte budget; report it.
A hard workspace failure preserves old Q and reports IndexFailed. Never split an
atomic Put to meet a fairness budget or repeatedly retry an impossible build.

Return the actual completed target, which can be smaller than the captured upper
target. Roots and query schema must describe exactly that completed prefix.
Transfer an exact (C,target] pin into the published snapshot; release any excess
private pin after the swap. Yield to the next ready table after one publication.
Waiters for any covered revision complete together; no individual intermediate Q
needs to be published. Requests beyond the target stay pending.

These budgets apply to normal Q turns. Checkpoint survivor rebase must finish the
entire frozen (T,Q] interval before PreparedInstallation is ready. It may yield
private work between turns, but cannot install a shortened survivor prefix.

At publication, compare every captured identity and require
old_Q < target <= captured_I <= I. An equal Q
with a different base or epoch is stale. Publication installs the complete index
snapshot and data coverage, advances Q, and increments the epoch under one lock.
For a Schema record, use the complete target definition from the record and
publish the new query schema with its roots. Do not attach the write schema at I
to an older Q view. The build identity checks the captured starting query schema;
the private output declares the resulting schema at its target.

| Event | State transition | Owner, reporting, and release |
| --- | --- | --- |
| Consecutive raw revisions available | Idle -> Building | Index worker holds old roots, run pin, and scratch. Q stays fixed. |
| Complete valid private roots | Building -> Published | Runtime swaps roots/Q atomically; releases old ownership outside lock. |
| Base/epoch changed or checkpoint pause set | Building -> Stale | Drop private output; reschedule against new state. This is not IndexFailed. |
| Key/codec/resource failure | Building -> Failed | Preserve I and old Q. Record cause and block new table admission; accepted Put still finishes. |
| Checkpoint handoff | Idle/Building -> Paused | Checkpoint owns pause identity; old builder is invalidated and joined outside lock. |
| Definite checkpoint discard or installed handoff | Paused -> Idle | Exact pause owner resumes Q and wakes worker. Unknown CAS cannot resume it. |
| Close/DROP | Any -> Stopped | Stop new builds, join running work, retain existing views. |

An Unknown checkpoint keeps the exact Q pause. Existing views and already
covered queryability barriers remain usable. Uncovered waiters receive
MaintenanceBlocked with the retained publication identity; this does not revoke
Put success at I. Only exact publication resolution/install or fenced recovery
can release that handoff. See the [checkpoint failure policy](checkpoint-design.md#6-cas-confirmation-and-unknown-outcomes).

### Optional private secondary-update reduction

The baseline applies every mutation to all private indexes in order. Measure this
before adding another structure. For duplicate-heavy microbatches, an optional
private `HashMap<EncodedKey, FinalMutation>` can retain the last mutation per PK
within a completed, schema-compatible span. It is bounded by that span's input
and background workspace. No new concurrent-map dependency is required.

First verify the full ordered input and advance logical revision/schema state.
Then remove each affected PK's starting tail memberships once, set its final
locator/tombstone, and add final memberships once. Immutable base screening still
uses the final locator. Never drop a tombstone that must hide an older base row.
Do not combine across Schema records unless equivalent typed interpretation is
proved; finish one private span and continue sequentially instead. If a CPU turn
ends early, apply only mutations through its actual completed target. No later
mutation can hide a row at that target.

This is a background optimization only. WAL, raw runs, digests, and original
results retain all mutations. Old roots/views remain immutable. Compare final
roots and query results with sequential mutation application, including deletes,
partition changes, nonmatching predicates, and early turn termination. Enable the
optimization only if duplicate workloads justify its workspace and map costs.

```rust
struct ReadView {
    history: LogIdentity,
    schema: Arc<TableDef>,
    base: Arc<BaseState>,
    checkpoint: u64,
    queryable: u64,
    roots: Arc<IndexSnapshot>,
    tail: RunPin,                          // Exactly (C,Q].
}
trait CandidateCursor: Send {
    fn next(&mut self) -> Result<Option<Candidate>, ReadError>;
}
```

Capture schema/base/roots/C/Q and register a tail pin coherently under the
publication lock. The RunStore lock follows publication in the fixed lock order.
Only short registration occurs there. Enumeration, decoding, and owner release
occur outside both locks. The view is immutable and can outlive Close or DROP.
An exclusive cursor owns its view and changes only iteration state. It returns
None only at successful completion; corruption/unsupported formats remain errors.
Dropping a cursor releases its owners. Delivered Arrow values can outlive it.

Candidate screening uses only this view:

1. A base candidate is suppressed if its PK has any newer tail mutation in this
   view's locator, even when that mutation no longer matches the predicate.
2. A tail candidate is valid only if the locator agrees with its full VersionStamp and
   MemRef and the kind is Put.
3. Verify residual predicates on the surviving complete row.

Never consult latest runtime PK state or raw `(Q,I]` while screening. The visible
relation is winning base rows plus winning tail rows through Q, not a union of
all historical candidates.

## 7. Persistent index contract

Rust owns an independently versioned format. Manifest/index/key/posting versions
are explicit, starting at Rust v1; no Go version-number compatibility is implied.
Actual Vortex container compatibility is pinned when the codec stage is proven.
Persist logical entries, not imbl or Rust memory layouts.

```rust
struct IndexObject {
    history: LogIdentity,
    checkpoint: u64,
    physical_index: PhysicalIndexId,
    kind: IndexArtifactKind,
    format_version: u32,
    key_codec_version: u32,
    object: ObjectIdentity,               // Key, opaque version, length, SHA-256.
    rows: u64,
    decoded_limit: u64,
    key_range: Option<InclusiveKeyRange>,
    domains: Vec<FileDomain>,
}
struct FileDomain { file: FileId, rows: u64 }
enum Visibility { AllVisible(FileDomain) }
```

Each object is a bounded read/checksum unit. Descriptors declare exact typed
schema, stable field paths, row domains, record ranges, versions, size, digest,
and decoded allocation limit. A reader pins the object version across retries.
Whole-object SHA-256 does not validate a partial range. Range reads require their
own verifiable units or a validated whole-object cache.

Use typed Vortex columns for entries and dictionaries. JSON is reserved for
control metadata and operation-result records, not row/index payloads.

| Artifact | Required columns and invariants |
| --- | --- |
| Ordered entries | Typed key/PK field columns, `key_tuple binary`, `pk_tuple binary`, `revision u64`, `mutation_ordinal u64`, `file_id utf8`, `row_ordinal u64`. Sort by tuple then PK. Re-encoding typed columns must equal stored tuples. |
| Primary entries | Same entry format for full PK. Exactly one final winning row per PK. Carries its original VersionStamp and final RowRef. |
| Field dictionary | Typed `value`, `value_key binary`, `value_id u64`, `cardinality u64`, versioned posting locator. Distinct values sorted by value_key. IDs are local to field plus checkpoint. |
| Postings | `value_id u64`, `file_id utf8`, `page_no u64`, `page_span u64`, `cardinality u64`, `encoding u32`, `payload_version u32`, `payload binary`. Sort by value ID, file, and page. |
| Locator overflow directory | Value ID, FileID, half-open page range, object identity reference, and half-open record range. Use only when direct locator exceeds configured entry bounds. |

A direct locator names one or more postings objects and bounded record ranges.
An overflow locator names bounded directory objects from the same manifest.
Neither may refer to undeclared objects. Validate counts and string lengths before
allocating. Implement exact physical schemas once under engine storage and share
them with writers/readers. Catalog display names do not define column positions.

Array payload v1 is a u64 count followed by strictly increasing u16 offsets.
Range payload v1 is a u64 count followed by sorted nonoverlapping u32 start/end
pairs. Project integer fields use big-endian encoding. Roaring payload uses the
library's standard portable format, restricted to offsets below page_span.
Check the Roaring header/container count and byte bound before library decoding;
then use checked decoding and verify cardinality, domain, and full input consumption.
Do not use unchecked deserialization for persisted data.

Artifact record counts, object bytes, single-entry bytes, and decoded capacities
have explicit limits derived in `common::config`. Split accepted objects before
exceeding them. A single entry that cannot fit is ResourceExhausted. Unknown
versions are UnsupportedVersion; bad ranges, duplicate primary entries, missing
required domains, tuple mismatch, truncated objects, and dangling locations are
Corruption. Equal secondary keys can span objects. Readers inspect every
overlapping descriptor; finding one match does not prove completeness.

Checkpoint chooses winners before final layout. Every persisted index uses final
FileID/ordinal, never input ordinal or MemRef. `AllVisible` explicitly covers
each winner-only file. Result-only checkpoints have empty data/index descriptors.
An optional Bloom must cover its full declared tuple/field domain with a fixed
hash/seed/version. Partial coverage cannot be used for negative pruning. The first
complete implementation may omit Bloom; it must reject `base_bloom=true` until
that configured capability is implemented, rather than silently ignoring it.

## 8. Verification scenarios

| ID | Trigger | Required result |
| --- | --- | --- |
| X1 | Encode signed extremes, decimals, timestamps, embedded zero bytes, dictionary values, and composite prefixes. | Lexical order agrees with typed order under one schema. Reject invalid/null/unsupported keys without panic. |
| X2 | Repeated PK inside one batch and across batches; change partition, sort, and indexed fields. | Last input row wins within the batch; later revision wins across batches. Remove only old membership for that PK; affected_rows counts all input mutations. No intermediate duplicate state is published. |
| X3 | Hold an old root while changing/removing a posting page. | Old iterator returns old membership; new root returns new membership; unchanged nodes can be shared safely. |
| X4 | Base row matches A; revision in `(Q,I]` changes it to B. | Q still returns A. New Q screens out A even when B is not a candidate for the filter. |
| X5 | Complete only PK or ordered work; fail remaining field build. | Q and all old roots stay unchanged. I remains successful; new admission reports index failure. |
| X6 | Same Q but changed base, manifest identity, schema, or epoch. | Reject private publication; release only private owners. |
| X7 | Non-prefix equality, repeated secondary values, absent partition, overlapping object bounds. | Complete domain-correct candidates and deterministic timeline order. No lost equal-key object. |
| X8 | Ordinals beyond 2^32, last short page, range end 65,536, malformed bitmap. | No truncation; checked bounds and counts; malformed input is error, never empty candidates. |
| X9 | Survivor rebase after T while I advances; keep old ReadView. | New roots cover exactly `(T,Q]` and share no old index nodes. Old view remains usable after install/Close. |
| X10 | Empty/result-only prefix and Schema records. | Q advances continuously with complete unchanged or schema-adjusted roots. |
| X11 | Restart from persisted PK/index files and ordered duplicate-PK Put WAL. | Same winners by VersionStamp, final positions, and original operation results; earlier same-batch mutations cannot reappear. |

Use Go logical fixtures from `internal/engine/index_publication_test.go`,
`internal/index/state_test.go`, `postings_test.go`, and key codec tests. Add Rust
fixtures for the explicit batch-upsert change. Do not use Go storage golden bytes.

Microbatch verification extends the scenarios above:

- X12: Many tiny Puts publish one complete prefix per turn. A second ready table
  gets its next turn. Test count, byte, and CPU cutoffs and a single large record.
- X13: Schema/result-only revisions within a microbatch advance Q continuously.
  A stale base/epoch or mid-build failure publishes no partial roots.
- X14: Compare optional final-mutation reduction against sequential application
  for duplicates, deletes, old views, and time-limited prefix publication.
