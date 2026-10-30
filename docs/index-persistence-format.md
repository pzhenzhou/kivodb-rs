# Index persistence format

Status: implemented write-side format at S6 (2026-10-30). Zonemap, deletions,
PK snapshot/delta, checkpoint publication, recovery and compaction use this
format. SQL reads, query candidate execution and DataFusion integration remain
planned. This document does not report performance acceptance.

The [index design](../index-read-write-design.md#d05) owns the object graph.
The [exact-directory contract](index-tree-contract.md) owns lookup and lifecycle
rules. Operation, Revision and GC retain IPC page trees and packs under the
approved S6 exception. Primary, File and Selection directory trees are retired.
They are not fallbacks. WAL encoding is unchanged.

## 1. Encoding and validation

JSON holds control metadata only. Records, index entries, deletion members and
original results use binary formats. Hex or string wrappers do not change that
rule. Every published object has an immutable key and a pinned backend version,
length and SHA-256 digest. Retries reuse frozen bytes and original identities.

| Object | Encoding | Source |
| --- | --- | --- |
| Data | Vortex | `storage/analytics/flat_probe.rs` |
| Zonemap index and shards | One-batch Arrow IPC files | `storage/analytics/zonemap/mod.rs` |
| Deletions table | One-batch Arrow IPC file | `storage/analytics/zonemap/mod.rs` |
| Per-file selection | One-batch Arrow IPC file with embedded binary selection pages | `storage/analytics/zonemap/selection.rs` |
| PK delta run and shard directory | One-batch Arrow IPC files | `storage/analytics/exact/persist.rs` |
| PK shard | Immutable bbtree file map | `storage/analytics/exact/shard.rs` |
| Operation, Revision and GC pages/packs | Arrow IPC, retained protocol/GC subset only | `storage/analytics/schema.rs`, `tree/`, `pack/` |
| Original results | Typed Arrow IPC | `storage/analytics/schema.rs`, `records.rs` |
| Sparse boundaries and Bloom | Arrow IPC and versioned binary Bloom bytes | `checkpoint/analytics/metadata.rs` |
| CURRENT, manifest, schema and object descriptors | Bounded control JSON | Publication and control codecs |

Source paths in the tables are relative to `src/engine/` unless stated otherwise.
The schemas below list fields in wire order. Nullable fields permit Arrow nulls;
all other fields reject nulls. IPC files are uncompressed and dictionary-free.
The reader authenticates whole-object bytes, checks the expected schema and
bounds, then constructs arrays. `zonemap/codec.rs` requires one RecordBatch and
preflights its shape before array decoding. Semantic checks then validate order,
domain, counts and references. Valid IPC alone is not proof of these contracts.

### Object reference

An IPC `ObjectRef` is the Struct returned by `schema::object()`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `key` | Utf8 | No |
| `version` | Utf8 | No |
| `length` | UInt64 | No |
| `sha256` | FixedSizeBinary(32) | No |
| `kind` | UInt8 | No |
| `format_version` | UInt64 | No |

Object kind tags are Data=1, DirectoryPack=2, Integrity=3, FileMetadata=4,
Selection=5, Results=6, Schema=7, Bloom=8, Sparse=9, Manifest=10, PkDelta=11,
PkShard=12 and PkIndex=13. The IPC format version is 1. The JSON ObjectRef
uses its serde representation; do not infer JSON fields or numeric encodings
from the IPC Struct. `refs.rs` defines both representations.

Object keys and backend versions have a 4 KiB UTF-8 cap. Table, history, file
and operation identities have a 256-byte cap. Control codecs apply their own
envelopes and allocation bounds. `history_format` uses the envelope in section
9; the manifest uses section 6. Unknown formats fail before payload use.
Missing objects, invalid digests and decoding errors are errors, never absence.

Each history fixes `AnalyticsFormatLimits`. Local resource limits must cover
those persisted caps. The reader rejects an unsupported budget with a resource
error. It never silently replaces stored caps with process defaults. The
correctness profile is an implementation configuration, not a measured optimum.

## 2. Zonemap and file metadata

`zonemap::Layout::new` binds the expected schema to the pinned table definition.
Each of its three schemas has `kivodb.format`, `kivodb.table` and
`kivodb.history` metadata. The caller supplies the statistics schema and the
ordered opt-in Bloom KeyIDs. Remote bytes cannot choose these bindings.

### Zonemap index

`kivodb.format=analytics-zonemap-index/1`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `shard_object` | ObjectRef | No |
| `envelope_min` | Binary | No |
| `envelope_max` | Binary | No |
| `file_count` | UInt64 | No |

Each row references one nonempty shard. Rows follow shard order. Each envelope
is `[min(cluster_min), max(cluster_max)]` for that shard. Data ranges can overlap.
Loading checks the envelope and file count against the shard contents. The
empty directory has an index with zero rows.

### Zonemap shard

`kivodb.format=analytics-zonemap-shard/1`. The first ten fields come from
`schema::data_file()`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `file_id` | Utf8 | No |
| `data` | ObjectRef | No |
| `row_count` | UInt64 | No |
| `schema` | FixedSizeBinary(32) | No |
| `layout_version` | UInt64 | No |
| `comparator` | FixedSizeBinary(32) | No |
| `cluster_min` | Binary | No |
| `cluster_max` | Binary | No |
| `integrity` | ObjectRef | No |
| `metadata` | ObjectRef | No |
| `sparse` | ObjectRef | No |
| `pk_covered` | Boolean | No |
| `bloom_<KeyID>` | ObjectRef | Yes |
| `min_<path>` | Declared Arrow scalar type | Yes |
| `max_<path>` | Declared Arrow scalar type | Yes |
| `nulls_<path>` | UInt64 | No |

The Bloom field repeats in configured KeyID order. The final three fields
repeat in schema traversal order for supported scalar fields. `<path>` is the
stable FieldID path joined with underscores. The supported types are Boolean,
Int32, Int64, UInt64, Utf8, Binary, Timestamp(Microsecond, UTC), and Decimal128
with the declared precision and scale. Struct traversal preserves parent-null
semantics. Float64, Dynamic and other unsupported types have no extrema fields.

`statistics_schema()` identifies its construction batch as
`kivodb.format=analytics-statistics/2`. It supplies the typed statistics columns
above; the shard has its own format metadata. The writer does not upload a
separate statistics object. Extrema can be null when comparison is unavailable;
null extrema do not prove absence. Null counts include null enclosing structs.
Counts and extrema describe physical rows, including rows later deleted.

Rows are strictly ordered by `(cluster_min, file_id)`. FileIDs are unique across
the directory. The default shard row limit is 4,096. Updating row metadata can
split or merge shards. Unchanged shards retain their ObjectRef. A change only
to deletion membership does not modify the file's zonemap row. Loading builds
one `HashMap<FileID, FilePosition>` entry per file. Shared arrays keep their
metadata lease until the final owner releases them.

After a manifest is fixed, file-metadata loading has two dependency layers:
index first, shards second. Bounded shard concurrency can require several
scheduling waves. GET count and bytes can grow with shard count. The deletions
table is a separate manifest reference; PK recovery and data reads are separate.

`pk_covered=false` requires exact PK resolution of the uncovered files before
absence can be proved. Compaction publishes complete remote PK relocation before
its manifest CAS. A later generation confirms coverage. The flag cannot excuse
an incomplete remote recovery chain.

The metadata ObjectRef points to a bounded JSON array of `(key_id, ObjectRef)`
pairs. The first pair has null key_id and references sparse boundaries. Later
pairs bind declared KeyIDs to Bloom objects. It contains references only.

Sparse boundaries use `kivodb.format=analytics-sparse/1`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `ordinal` | UInt64 | No |
| `cluster` | Binary | No |

Boundaries start at zero, occur every 8,192 rows, and end at physical row count.
Equal cluster tuples can cross boundaries. A future query reader must include
all intervals that can contain the requested tuple.

Bloom version 1 uses `KIVOBL01`, a little-endian UInt32 hash count, a little-endian
UInt64 word count, then that many little-endian UInt64 words. The writer uses
fastbloom 0.17.0, seed zero, 7 hashes and 10 bits per physical row, rounded to
512-bit blocks with at least one block. It hashes complete declared key tuples
with SHA-256 and uses the first 8 bytes as a little-endian UInt64 input hash.
Bloom is opt-in. It cannot replace exact visibility or PK resolution.

## 3. Exact PK snapshot and delta

The physical PK is the complete typed primary key in this order: partition
fields, PK-member sort fields, then remaining PK fields. Each group preserves
declaration order. Stable FieldID paths remove duplicates. This changes physical
order, not logical equality or WAL mutation encoding. All producers and consumers
use the same comparator and history binding.

`VersionStamp` contains revision and mutation ordinal. A live location contains
a `FileKey` (`cluster_min`, `file_id`) and a UInt64 ordinal. The pinned zonemap
and deletion state validate that location. A live PK cannot point to a deleted
row in the same base generation.

### PK delta run

`kivodb.format=analytics-pk-delta/1`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `key` | Binary | No |
| `deleted` | Boolean | No |
| `revision` | UInt64 | Yes |
| `mutation_ordinal` | UInt64 | Yes |
| `cluster_min` | Binary | Yes |
| `file_id` | Utf8 | Yes |
| `ordinal` | UInt64 | Yes |

Metadata also contains `kivodb.table`, `kivodb.history`, `kivodb.generation`,
`kivodb.checkpoint` and `kivodb.parent_generation`. The parent plus one equals
the generation. Keys are strictly increasing. A deletion has `deleted=true`
and null location/stamp columns. A live entry has all those columns present.
Every manifest publication writes a delta, including empty changes and fixed-C
compaction. A zero-row batch still carries generation evidence.

### PK shard directory

`kivodb.format=analytics-pk-index/1`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `shard` | ObjectRef | Yes |
| `lower` | Binary | Yes |
| `layout` | UInt64 | Yes |
| `file_number` | UInt64 | Yes |
| `cluster_min` | Binary | Yes |
| `file_id` | Utf8 | Yes |

Metadata contains `kivodb.table`, `kivodb.history`, `kivodb.generation` and
`kivodb.checkpoint`. Shard rows precede file-dictionary rows. A shard row has
non-null `shard`, `lower`, `layout` and null remaining fields. Lower bounds are
strictly increasing. Layout 1 means fixed 16-byte keys; layout 2 means variable
keys. The next lower bound supplies the exclusive upper routing bound; the
last shard has no upper bound. A key below the first lower bound is absent.

A dictionary row has null shard fields and non-null `file_number`, `cluster_min`
and `file_id`. Numbers start at zero and are contiguous. FileKeys are unique.
Numbering survives selective rewrites so reused shards retain valid locations.
There are no `entry_count` or `byte_count` columns in this schema. The ObjectRef
supplies byte length; the file map supplies its entry count.

A PK snapshot is this directory plus its referenced shards. Snapshot generation
is independent of C. The manifest lists only the deltas after the snapshot.
A rewrite also retains its generation's delta as `covered_delta`: publication
evidence already represented in the snapshot. Recovery does not replay it.
The recovery byte accounting excludes this redundant evidence object.

### PK shard bytes

A shard uses bbtree 0.1.6 revision
`1c72bd27994ed0a38694b029618e80115e22644f`, with at most 1,000,000 live entries.
It is not an Arrow IPC object and has no `kivodb.format` schema metadata.
The file-map header and layout fingerprint bind the upstream format. Local and
S3 shard bytes are identical. Kivo validates immutable bytes before using
`open_unchecked`; it never modifies a mapped shard in place.

The value is `[u8; 32]`, as defined in `exact/value.rs`:

| Byte range | Meaning |
| --- | --- |
| 0..8 | Revision, little-endian UInt64 |
| 8..16 | Mutation ordinal, little-endian UInt64 |
| 16..20 | File dictionary number, little-endian UInt32 |
| 20..28 | File ordinal, little-endian UInt64 |
| 28 | Deletion tag: 0 live, 1 tombstone |
| 29..32 | Reserved zero bytes |

L0 and T may hold tombstones. Shard rewrite removes tombstones. Fixed keys use
`[u8; 16]`; variable keys use the checked slot/heap representation in
`exact/variable.rs` and `exact/heap.rs`. That local adaptation records upstream
attribution and its license. A native pointer never enters persisted bytes.
The bbtree representation is not a portable Kivo Arrow format. Version/layout
changes require a deliberate rewrite and validation decision.

The immutable view contains shards, at most three L0 maps, and at most one
cumulative T map. A rebuild merges older memory layers into T. The global
`exact.memory_bytes` default is 512,000,000 B. Rebuild reservations and retained
layers remain charged. mmap pages belong to OS page cache and are not a Kivo
memory quota. Local shard disk bytes use `exact.local_bytes`, default 8 GiB.
Failed file deletion retains its charge for retry.

The current recovery-chain cap is 775,926,618 B (`exact/persist.rs`). It counts
the snapshot directory, all its shards and subsequent deltas, including
compaction. The publisher rewrites shards before the next delta would exceed
that cap. Memory pressure can request an earlier rewrite. The publisher checks
the resulting chain again; an oversized snapshot is a resource error.

Normal restart still fetches remote snapshot metadata and deltas. Valid installed
local shards need zero shard GETs. Volume-loss recovery downloads the shards
as well. Recovery checks history, generation continuity, duplicate identities,
layout and values before installation. Q waits and write admission stays closed
through full recovery. Close preserves installed files; DROP retires them.
Pinned views retain mappings and leases. Startup removes unreferenced local
files. `installed.json` contains local names and object identities, not PK rows.

## 4. Deletions and selection records

`kivodb.format=analytics-deletions/1`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `file_id` | Utf8 | No |
| `row_count` | UInt64 | No |
| `cardinality` | UInt64 | No |
| `mode` | UInt8 | No |
| `selection` | ObjectRef | Yes |

Rows are strictly ordered by FileID. Table and history come from schema metadata.
The table covers the manifest file set. Mode 1 is All (all rows deleted), mode 2
is None, and mode 4 is Flat. All and None have null selection references. Flat
has one Selection ObjectRef. Mode 3 (the retired paged tree) is rejected.
All has cardinality equal to row count; None has zero; Flat is strictly between.

`kivodb.format=analytics-file-selection/1`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `number` | UInt64 | No |
| `payload` | Binary | No |

This single-file object contains nonempty selection pages in strictly increasing
page-number order. Each Binary payload is a complete encoded selection-page
message, not a PageRef or a JSON wrapper. The decoder permits at most 65,536
rows and enforces encoded/decoded artifact caps. Updating a file's deletion
state writes a new complete file-selection object. Other files retain their
objects. The full deletions table is published with the new generation.

The embedded page schema uses `kivodb.format=analytics-selection/1`:

| Field | Arrow type | Nullable |
| --- | --- | --- |
| `table` | Utf8 | No |
| `history` | Utf8 | No |
| `file_id` | Utf8 | No |
| `row_count` | UInt64 | No |
| `page_number` | UInt64 | No |
| `span_start` | UInt64 | No |
| `span_end` | UInt64 | No |
| `cardinality` | UInt64 | No |
| `encoding` | UInt8 | No |
| `encoding_version` | UInt64 | No |
| `ranges` | List<Struct<start: UInt32, end: UInt32>> | Yes |
| `positions` | List<UInt16> | Yes |
| `bitmap` | Binary | Yes |

List items and Struct children are non-null. Each page contains one row with
a persistent domain (table, history, FileID, physical row count). Page number
is `ordinal / 65536`. Span is the absolute file interval, truncated on the last
page. Payload offsets are local to that interval. Memory-run identities cannot
enter this format. Checked arithmetic applies to span and cardinality.

| Encoding tag | Payload |
| --- | --- |
| All=1 | All payload columns null; cardinality equals span length |
| Ranges=2 | Ascending, disjoint, nonadjacent UInt32 half-open ranges; end 65536 is valid |
| Positions=3 | Strictly increasing UInt16 offsets |
| Bitmap=4 | Exactly 8,192 bytes, 65,536 bits; offset p uses bit p % 8 in byte p / 8, least-significant bit first |

Encoding version is 1. Unused payload columns are null. Bits outside the page
span are zero. The decoder validates payload length, span and cardinality.
The encoder chooses the smallest legal complete IPC encoding, with ties ordered
All, Ranges, Positions, Bitmap. Empty pages are omitted. A missing page number
in a successfully decoded complete file object means no deletion on that page;
a missing referenced object remains an error. Root cardinality equals the checked
sum of page cardinalities. Runtime bitmaps use Arrow buffers; per-file deletion
positions use sorted unique UInt64 values. Kivo has no direct Roaring dependency;
Vortex retains its approved transitive dependency.

## 5. Original results and continuous coverage

A result segment is an Arrow IPC file with typed revision records. Its bounded
control descriptor contains schema bindings and coverage summaries; it does not
embed result rows. The file's batches share one schema, with one row per record.
Each record contains `revision`, schema identity, and a `schema` or `data` tag.
Schema records reference the complete immutable schema object. Data records
contain operation ID, request digest, and the original outcome: status, affected
rows, revision, and observed C. Result-only Data revisions still have a record.
The operation directory points to that exact record by index, not by an inferred
byte offset. The revision directory has exactly one entry for every revision.
The WAL outcome fields retain their meanings and discriminants.
`schema::result_schema()` fixes the Arrow types and binary tags.
Binary request digests are not hex strings.

Each segment contains a nonempty consecutive interval of complete revision
records. A record is never split between segments. Check schema and result
representability before acceptance. Use schema ObjectRefs to avoid embedding
an unbounded definition in each result record. Splitting a segment occurs only
between revisions. All original records persist even if their rows lose to a
later PK mutation.

Coverage summary fields are `first`, `last`, `revision_count`, `data_count`, and
`schema_count`. Empty coverage is exactly `(0,0,0,0,0)`. For nonempty coverage,
`revision_count = last - first + 1` and
`data_count + schema_count = revision_count`. Validate these equalities with
checked arithmetic. Adjacent revision children compose only when
`left.last + 1 = right.first`. Sum their counts. Empty children are forbidden.
Duplicates, gaps, overlaps, and overflow fail publication or decoding.

The complete root covers `[1,C]`, or empty coverage at C=0. Its operation count
equals the revision summary's data_count. The writer also proves a bijection
between Data records and operation entries; equal counts alone are insufficient.
It checks every new segment, preserves authenticated old subtrees, and composes
the changed paths. A schema record contributes to revision coverage without
creating an operation entry. Operation trees are ordered by operation ID and
must not apply revision adjacency checks in that order.

Startup checks the authenticated root summary, immediate required metadata, and
schema bindings. It does not claim to audit unopened leaves. On later access,
child summaries and segment contents must match their parent descriptors.
Corruption then fails that operation. A root hash authenticates writer claims;
it does not independently prove that an untrusted writer produced correct data.
An explicit full metadata audit can check the whole graph with bounded cursors.

## 6. Manifest and identity freeze

`checkpoint/analytics/runtime/freeze.rs` writes the complete JSON manifest:
`format`, `table`, `history`, `generation`, `checkpoint`, `publication`, `parent`,
`retired`, `schema`, `pk`, `zonemap_index`, `deletions`, `operations`, `revisions`,
`coverage`, `operation_count`, and `limits`.
The discriminator is `kivodb.manifest/analytics-1`. There is no Primary or File
page-tree root. Operation and Revision roots remain PageRefs.

`pk` is the control descriptor from `exact::persist::Remote`. Its serialized
fields are `snapshot`, `snapshot_generation`, `deltas`, and `covered_delta`.
`shards` is runtime state and is skipped by serde. PK keys and locations occur
only in binary artifacts. A null snapshot represents the initial empty base;
its snapshot generation is 1. Subsequent deltas must cover the exact consecutive
generation interval through the manifest generation. Snapshot and delta metadata
checkpoints cannot exceed the pinned manifest checkpoint.

The parent records publication provenance. It is not an owning edge requiring
all ancestor manifests to remain live. `retired` contains candidate object
identities for this generation, not a cumulative history or deletion authority.
GC must check current roots, old ReadViews, pending publications and output pins
before deletion. Protocol packs remain live while any protected page uses them.

Freeze follows object dependencies: data before its integrity descriptor;
sparse/Bloom before their descriptor and zonemap shard; zonemap shards before
the index; per-file selections before deletions; PK shards before the snapshot
directory. Every generation also confirms its PK delta. Operation/Revision
child packs still precede their parent packs. Only after all required references
are confirmed can the writer freeze the manifest and CAS CURRENT.

A rewrite places its delta in `covered_delta`; other publications append to
`deltas`. A fixed-C compaction must include all relocation entries before CAS.
Unknown outcomes retain the original publication and frozen bytes. Only confirmed
publication and local installation advance C. Local candidate state is never a
remote ObjectRef and never makes a partial generation visible.

The complete manifest, including retirement candidates, must satisfy persisted
encoded/decoded caps and checkpoint `max_manifest_bytes`. An error cannot install
partial roots. The protection registry retains uploaded private artifacts until
the original publication resolves or normal orphan handling can reclaim them.

## 7. Retained protocol and GC page format

This exception covers only Operation, Revision and GC. It does not restore a
data-index tree. `schema.rs` has these DirectoryKind tags:
Operation=3, Revision=4, GcWork=6, GcSource=7, GcGraph=8, GcGraphJob=9, GcSweep=10.
Primary=1, File=2 and Selection=5 are retired and rejected.

Operation/Revision pages use `kivodb.format=analytics-ipc/1`. GC pages use
`gc-work-ipc/1`, `gc-source-ipc/1`, `gc-graph-ipc/1`, `gc-graph-job-ipc/1`, or
`gc-sweep-ipc/1`. Metadata also binds `kivodb.directory`, `kivodb.level`,
`kivodb.table`, `kivodb.history` and `kivodb.comparator`.

Level-zero Operation columns are `key: Binary`, `segment: ObjectRef`,
`record_index: UInt64`, `revision: UInt64`, all non-null. Revision columns are
`key: Binary`, `segment: ObjectRef`, `record_index: UInt64`,
`record_kind: UInt8`, `schema: FixedSizeBinary(32)`, all non-null. Operation keys
are operation-ID bytes; revision keys are fixed-width unsigned big-endian bytes.
GC leaf fields remain owned by `page/gc_*.rs` and the GC design.

Internal pages have `lower: Binary` (nullable) and `child: PageRef` (non-null).
The first lower bound inherits the parent interval; null at the root means
negative infinity. The next lower bound is the prior child's exclusive upper
bound. The last child inherits the upper bound. Bounds use complete keys.
Children partition the interval without gaps or overlaps. Empty roots have
null PageRefs. Nonempty internal pages have 2–128 children; depth is at most 32.

A PageRef contains an ObjectRef, authenticated footer offset/length/digest,
page offset/length/digest, schema digest, decoded bound, entry count and summary.
`schema::page_ref()` fixes their nested column order. A summary has count,
optional revision coverage and reserved cluster fields. There is no File tree
using cluster summaries. Page ranges must match authenticated IPC footer blocks.

Packs contain one schema, directory kind and level. They never contain a parent
and its child. Child packs obtain confirmed versions before parent encoding.
Unchanged PageRefs retain their old packs. This child-first rule and whole-pack
retention apply only to the retained protocol/GC trees.

## 8. Schema binding and admission

The shared constructors are in
[`schema.rs`](../src/engine/storage/analytics/schema.rs),
[`zonemap/mod.rs`](../src/engine/storage/analytics/zonemap/mod.rs) and
[`exact/persist.rs`](../src/engine/storage/analytics/exact/persist.rs).
Schema identity hashes the Arrow IPC schema stream including EOS. Arrow 59.3
sorts metadata keys before serialization. Field order, types, nullability and
metadata are part of the identity.

Results use `kivodb.format=analytics-results/1`. Result kind tags are Schema=1
and Data=2; status tags are Succeeded=1 and ConditionNotMet=2. Numeric result
fields are UInt64. Digests are FixedSizeBinary(32). Schema records have a schema
ObjectRef and null operation/outcome fields. Data records have the reverse
nullability. Outcome revision equals record revision; observed C cannot exceed
it. ConditionNotMet has zero affected rows. Section 5 defines coverage.

`IpcBounds` accounts for field nodes, descriptors, validity, offsets, values,
framing and padding. Preflight derives row and buffer shape from authenticated
bytes before array construction. Allocation bounds do not validate ordering or
publication. Those remain separate checks. Protocol page sizing uses actual
key/object maxima; per-value format caps remain admission limits. Freeze checks
confirmed references against planned bounds. PackBudget accounts for protocol
pack framing, footer and page counts separately.

A Comparator control record binds codec_version=1, schema fingerprint, unsigned
lexical order and ordered stable field paths/types. Its SHA-256 identity uses
`kivodb.analytics-comparator/1`, a zero byte, then struct-field-order JSON.
The record is schema metadata and contains no encoded keys. Different comparator
identities cannot share a directory generation without an explicit compatible
binding.

## 9. Immutable history format control

The `history_format` control envelope binds the exact table and history to the
schema fingerprint, layout version, ordered stable cluster and primary paths,
opt-in Bloom KeyIDs, both comparator identities, and AnalyticsFormatLimits.
Paths and KeyIDs use canonical decimal strings. The comparator record uses
explicit null precision and scale fields for non-decimal types. The record
contains no key values or index entries.

History control records have a 64 KiB format cap. The configured manifest encoded
cap can be lower. The decoder reserves a conservative allocation charge of
`32 * encoded_length + 4096` bytes against the manifest decoded cap before typed
deserialization. Encoding must satisfy the same caps. The bounded JSON parser
checks nesting before constructing the typed record. Unknown versions fail
before payload interpretation. Missing limits do not receive process defaults.
A reopen budget must cover every persisted hard limit. A lower budget returns
ResourceExhausted. Preferred fill targets do not replace the stored targets.

The initial restricted flat strategy also binds physical data depth and node
limits. The supported depth cap is 16 and the node cap is 4096. These count
physical Arrow children, including Variant storage. They are codec capability
limits, not performance targets. See the [flat-write accounting contract](index-flat-write-bound.md)
for the input restrictions and encoding charges. Catalog checks physical schema
shape and single-result capacity before accepting a HistoryFormat. Schema limits
also bound the minimum complete primary and cluster tuples.

A HistoryFormat value alone does not publish Catalog authority.
Composition must publish the schema, layout,
limits, and format discriminator as one coherent history before admitting its
writes. The current checkpoint validator accepts explicit compiled schema limits;
it must not replace them with fresh defaults during validation or recovery.

## 10. Integrity descriptors

An integrity descriptor is an uncompressed Arrow IPC file with one RecordBatch.
It has no dictionaries. Each row describes one consecutive raw data block.
The schema has two nonnullable columns, in this order:

| Column | Arrow type | Meaning |
| --- | --- | --- |
| `length` | UInt32 | Actual block length in bytes. |
| `sha256` | FixedSizeBinary(32) | SHA-256 of this complete raw block. |

Schema metadata has exactly these UTF-8 entries: `format=kivodb.integrity`,
`version=1`, `table_id`, `history`, `object_key`, `object_version`, `length`,
`whole_sha256`, and `block_bytes=262144`. Integer values use canonical decimal
strings. The whole digest uses lowercase hex as control metadata. Block hashes
remain binary column values. Table/history and object strings obey the existing
identity caps. The data object format is analytics version 1.

Every block except the last has 262144 bytes. The last block has 1 through 262144
bytes. The row count is `ceil(length / 262144)`. Length is positive and at most
268435456 bytes, so the table has at most 1024 rows. Sum all lengths with checked
arithmetic and require exact agreement with the pinned data length. There is no
empty trailing block at an exact block boundary. Local digest computation defines
empty input as zero blocks and standard SHA-256 of empty bytes, but the writer
must not publish an empty data object or its descriptor.

The encoded descriptor cap is 256 KiB. The two arrays contain at most 36864 bytes
of values. The nine bounded metadata entries and two-field schema occur in the
IPC header and footer. Together with framing and padding, they fit that cap.
Readers must enforce encoded and decoded bounds before allocation. They reject
extra batches, extra columns, wrong types/nullability, null values, unknown or
missing metadata, invalid block lengths and trailing content.

Freeze the descriptor only after the data ObjectRef is confirmed. Its key,
version, length and whole digest must match the data bytes used for the block
hashes. Freeze the IPC bytes once. All upload retries reuse those exact bytes;
metadata map iteration order is not an identity rule. Confirm the descriptor
receipt's kind, length and whole digest before using its ObjectRef. The file
descriptor retains that reference beside the exact data reference. The manifest
reaches both objects through its zonemap shards. A descriptor cannot use the
data object's key. Publication of the parent waits for both child identities.

This format does not require remote block retrieval in the write implementation.
The local writer's digest and receipt tests do not validate a remote reader.
