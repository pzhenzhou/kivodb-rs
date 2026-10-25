# Index persistence format

Status: Target contract for `rust-analytics-1`. No codec or remote reader for
this format is implemented by this document. The
[index design](../index-read-write-design.md#d05) owns the object graph.
The [task list](../index-read-write-tasks.md#p0) owns implementation gates.
This format does not change WAL encoding or the current v1 checkpoint codec.

## 1. Encoding and validation

JSON is permitted only for control metadata. Data and index contents must use
binary formats. A hex or string wrapper does not make a payload metadata.

| Object | Encoding |
| --- | --- |
| Business data files | Vortex. |
| COW directory leaf and internal pages | Arrow IPC; one RecordBatch per page. |
| Directory pack | An immutable Arrow IPC file with one schema. |
| Selection page payloads | Arrow IPC with typed ranges/positions or raw portable Roaring bytes in a Binary column. |
| Original operation-result segments | Arrow IPC with typed result and coverage fields. |
| Bloom payloads and sparse boundary entries | Binary payloads; no JSON or hex-wrapped entry arrays. |
| CURRENT, manifest roots, schema definitions, object descriptors, and selection root descriptors | Bounded control metadata; JSON is permitted. |

Use the Arrow library for IPC encoding and decoding. IPC is a page codec, not a
B+tree implementation. Selecting or adapting an upstream tree remains a separate
P0 gate. Do not introduce a second directory page codec as a fallback.

JSON metadata uses compact UTF-8 from `serde_json`. Objects use named fields.
Ordered metadata collections use arrays. Readers reject duplicate fields,
unknown fields, missing required fields, unknown enum values, trailing content,
and invalid UTF-8. Control descriptors may hold identity hashes and references,
but must not embed index entries or result records.

JSON control metadata uses these required envelope fields, except where the
CURRENT or manifest protocol defines its own envelope:

| Field | Meaning |
| --- | --- |
| `format` | Literal `kivodb.analytics-control`. |
| `version` | Decimal string `1`. |
| `kind` | Explicit metadata kind, such as `selection_root` or `file_descriptor`. |
| `table_id`, `history` | Exact nonempty identity strings. |
| `payload` | The kind-specific record described below. |

In JSON metadata, integer fields use canonical decimal strings. Zero is `"0"`. No plus sign,
leading zero, exponent, or decimal point is permitted. Counters, offsets, lengths,
revisions, and ordinals fit u64. Signed values use the declared signed width.
Boolean fields use JSON booleans. Metadata hashes use lowercase hex;
SHA-256 uses exactly 64 hex digits. Optional fields are required
fields with an explicit null value when absent. No reader default supplies a
missing field. Unknown format or version returns Unsupported before payload
interpretation. Malformed data in a supported format returns Corruption.

Arrow pages use Binary for encoded keys and separators, UInt64 for revisions,
ordinals, offsets and lengths, and FixedSizeBinary(32) for SHA-256. VersionStamp
is a Struct of revision and mutation ordinal. A PK location is a non-null
Struct. Nullability, enum values, column order,
schema identity, and all nested reference types are part of the versioned
format. Do not embed JSON values in Binary columns. The first format uses
uncompressed IPC with no Arrow dictionary messages. This keeps each page
independent of other batches' dictionary state. Library version changes do not
permit changes to persisted schema or interpretation without a format decision.

The writer freezes exact bytes before hashing. Retries reuse those bytes.
Readers hash received bytes, not a serialization of the decoded value. JSON
field ordering is not a cross-implementation identity rule. The writer and reader
must share fixed positive and negative fixtures before any production writer is
enabled. Fixtures freeze field names and enum spellings as well as values.

An ObjectRef contains `key`, opaque `version`, `length`, `sha256`, `kind`, and
`format_version`. A directory PageRef contains a pack reference, `offset`,
`length`, page `sha256`, schema identity, `decoded_bytes`, `entry_count`, and
the directory-specific subtree summary. The pack reference pins the full
ObjectRef and an authenticated footer byte range with its own length and digest.
The footer supplies the schema and the RecordBatch block directory. A page
range includes its IPC message framing, metadata, body, and padding. It must
match one footer block. References carry no native pointers.
New keys and backend version tokens each have a format cap of 4 KiB of UTF-8.
Table, history, file, and operation identities each have a 256-byte cap.
JSON escaping overhead applies only to JSON metadata size estimates. Adapters must
establish their version-token bound before activation; a returned oversized
token is an explicit capability failure, never a truncated token.

Directory and selection pages start with a 256 KiB encoded cap and a 1 MiB decoded
allocation cap for correctness prototypes. F3 must approve production limits
before the final format freeze. Result segments, file descriptors, schema objects,
and manifest roots have separate configured encoded and decoded caps. Packs also have caps
on total bytes, page count, footer bytes, and footer allocations. P0 defines
these parameters, their valid ranges, and test values in `common::config`.
F3 selects page byte caps, ordinary and right-edge fillPercent, and pack caps.
Record the selected values in each history before enabling its production writer.
These parameters are fixed for an active history. Reopen must provide enough
capacity for its persisted format limits. A lower process budget returns ResourceExhausted, not corruption.

Decoding first bounds the received length against both the reference and the
local kind limit. It then verifies identity and digest. For JSON, a bounded streaming
preflight checks nesting, token lengths, array counts, decoded binary lengths,
and total allocation charges before materialization. Do not deserialize an
unbounded `serde_json::Value` and check it afterward. Use checked arithmetic for
all products and sums. Charge container capacity, strings, arrays, and decoder
scratch. A payload's claimed decoded size never grants allocation permission.
Reject declared or actual sizes that exceed the format cap. Keep runtime budget
exhaustion distinct from a malformed payload.

For IPC, verify the footer digest before trusting its schema or offsets. Verify
the page digest before interpreting batch metadata. Preflight field counts,
nesting, row counts, buffer ranges, offsets, and allocation charges before
materialization. Use checked arithmetic and the library's validated decode
path. An IPC file being valid does not prove Kivo ordering or coverage rules.
Readers fetch only the bounded footer and required page ranges. Cached footer
and page bytes are keyed by full pack identity and remain charged while pinned.
Range verification does not claim to verify the whole pack digest.

Each pack groups pages by directory kind, leaf/internal role, level, and
comparator identity. Never mix schemas in one IPC file. Never put a parent and
its child in the same pack: its own backend version and whole-file digest would
otherwise be required before the parent can be encoded. Close and freeze each
child pack before obtaining its remote identity and encoding parent pages.
Changed pages go into new packs. Unchanged PageRefs keep the old packs alive;
updating one page does not copy the rest of its old pack. GC operates on packs
and must retain a pack while any protected root references one of its pages.

These choices follow the single-schema and random-access rules of the
[Arrow IPC format](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc).

## 2. Directory pages and comparators

Every page carries directory, level, comparator, count, and summary bindings
through its authenticated schema, batch, and PageRef. Level zero denotes a leaf.
Leaves contain ordered key/value columns. Internal pages contain one child per
row, with a separator column and typed PageRef and summary columns. They have
no leaf values. Only PK leaves have a deduplicated `file_keys` table. Encode
that table with typed Arrow fields in the same page; do not use JSON metadata
or a cross-page IPC dictionary. P0 must freeze its physical column layout and
allocation accounting in shared fixtures before enabling either reader or writer.
No optional siblings are required for traversal; the pinned root and search path
define the tree. A root with no entries is a null PageRef with zero counts.
There is no uploaded empty page. Other empty children are invalid.

An internal child record logically contains `lower`, `upper`, and `page`.
The physical separator column stores each child's lower bound. The first bound
comes from the parent interval and can be null for negative infinity. Each next
separator gives the previous child's exclusive upper bound. The last upper
bound comes from the parent interval and can be positive infinity. Bounds are
half-open. A root's interval is unbounded at both ends.
Children partition the parent's search interval without gaps or overlaps.
Separators use complete keys, not arbitrary byte prefixes. Each child has the
expected level and comparator. Internal pages have 2–128 children. Unary roots
collapse. Splitting, merging, and root growth must keep depth at most 32.

The comparator record fixes codec version, schema fingerprint, stable FieldID
paths, logical types, and ordering. Typed keys use the existing
[KeyCodec v1 rules](write-path-index-design.md#2-keycodec-and-typed-identity).
Compare decoded key bytes with unsigned lexical order under that comparator.
Do not compare keys from different comparators. Directory keys are:

| Directory | Ordered key | Leaf value |
| --- | --- | --- |
| PK | Deduplicated partition fields, PK-member sort fields, then remaining PK fields | VersionStamp and location. |
| File | Complete cluster minimum tuple, then FileID UTF-8 bytes | FileState. |
| Operation | Exact operation ID UTF-8 bytes | Result segment ObjectRef, record index, revision. |
| Revision | Numeric revision | Result segment ObjectRef, record index, record kind, schema identity. |
| Selection | Numeric page number | Selection page ObjectRef, page span, cardinality. |

The PK directory key is a permutation of the complete typed primary key.
Preserve declaration order within each of the three groups. Deduplicate by
stable FieldID path. Partition fields must belong to the primary key. Exclude
sort fields that do not belong to the primary key. Include each PK field exactly
once. This layout changes physical ordering, not logical PK equality or identity.
Exact lookup, delete, Q lookup, and recovery use the same layout mapping.
Do not change the original mutations or logical PK encoding in the WAL.

The comparator records this ordered field mapping for the history. A field rename
does not change its FieldID mapping. Reject a schema change that changes this
mapping for an active tree unless a separate rebuild protocol is specified.
This layout favors partition and sort locality. It does not guarantee append
locality for random keys, interleaved partitions, or late events. F3 must measure
these distributions with the actual comparator.

Revision and selection numeric keys use fixed-width unsigned big-endian bytes
in their Binary key columns, so lexical order is numeric order. Directory
values use typed Arrow Struct/List/scalar fields rather than serialized JSON.

File subtree summaries include a conservative cluster range envelope. Search
intervals partition directory keys; data cluster ranges may overlap. Visit every
child whose envelope overlaps a query. Other summaries contain checked counts.
Readers reject unordered or duplicate keys, wrong bounds, levels, histories,
out-of-domain positions, cycles, and repeated child references within one tree.
Sharing a page between distinct immutable roots is valid.

The effective key cap must fit both a minimal leaf and a four-child internal
page under encoded and decoded limits. Include every maximal lower/upper bound,
all reference fields, Arrow offsets/validity buffers, IPC metadata/padding,
and the PK file-key table. This
conservative bound permits a two-child root and splits that leave at least two
children on each side. Fitting only a two-child page is not a split guarantee. Check the complete
cluster tuple with its PK tie break as well as the standalone PK. The same
derived cap applies to preparation, replay validation, and page construction.
The existing 1 MiB schema key default is not the new page key cap. Overflow keys
are not supported. Reject unrepresentable input before a durable decision.

## 3. File and PK records

A VersionStamp contains `revision` and `mutation_ordinal`. The full pair orders
mutations within one history. A PK entry contains `key`, `stamp`, and
`location`. A persisted PK leaf contains only live entries. A deleted PK has no
entry. A location contains `file_key` (an index into the leaf's deduplicated
file-key table) and `ordinal`. A file key contains `cluster_min` and `file_id`.
It equals the ordered key of the file directory entry. It contains no object
references, statistics, or deletion state.

A DataFileRef contains `file_id`, data ObjectRef, `row_count`, schema identity,
`layout_version`, comparator identity, `cluster_min`, `cluster_max`, integrity
ObjectRef, and a metadata ObjectRef. The metadata object holds bounded
statistics descriptors and references to binary sparse-boundary and optional
Bloom artifacts. It must not embed their entry arrays or payload bytes in JSON.
PK leaves do not copy DataFileRef or its metadata. Empty data files are
not published. Bounds refer to the final sorted physical rows.

A FileState contains `data_file` and `deleted_selection`. A SelectionRoot records
the deletion state at the manifest's C. DataFileRef contains no deletion root or
manifest generation. Replacing a deletion root therefore does not rewrite the
PK pages for unaffected rows. Compaction creates new FileIDs and new DataFileRefs.

A point reader uses the entry's file key to find FileState in the same pinned
manifest. It checks FileID equality, schema, the ordinal against the DataFileRef
row count, and exclusion from the persistent deletion set. Missing members or conflicting live PK entries
are Corruption. Tail lookup takes precedence under the same ReadView. An old
ReadView never consults a newer FileState.

### 3.1 Incremental file metadata encoding

Physical data columns use `f_<FieldID>` for each top-level field. Arrays retain
their nested types and extension metadata. Two non-null UInt64 columns follow
the user columns: `__kivo_revision` and `__kivo_mutation_ordinal`. The complete
schema identity binds the nested field layout.

The FileMetadata control object is a JSON list of `(key_id, ObjectRef)` pairs.
The first pair has a null key ID and references the statistics IPC file. The
second has a null key ID and references the sparse IPC file. Later pairs have
a declared named-key ID and reference that key's Bloom file. This object holds
references only. The statistics object uses ObjectKind FileMetadata; its IPC
schema metadata identifies its binary format.

Statistics use one RecordBatch with `kivodb.format=analytics-statistics/1`:

| Column | Arrow type | Nullable | Meaning |
| --- | --- | --- | --- |
| `field_path` | Binary | No | FieldID path, each ID encoded as 8 little-endian bytes. |
| `physical_rows` | UInt64 | No | Final data-file row count. |
| `null_count` | UInt64 | No | Null rows, including null enclosing structs. |
| `minimum` | Binary | Yes | Minimum typed KeyCodec scalar bytes. |
| `maximum` | Binary | Yes | Maximum typed KeyCodec scalar bytes. |

A field without a comparable scalar encoding has null extrema. Such extrema
cannot authorize pruning. Other scalar fields retain their own statistics.

Sparse boundaries use one RecordBatch with
`kivodb.format=analytics-sparse/1`. Its non-null columns are `ordinal: UInt64`
and `cluster: Binary`. Boundaries start at zero and occur every 8,192 rows.
The final boundary has ordinal equal to the file row count and the last row's
complete cluster tuple. Equal tuples can cross boundaries. Readers must include
every interval that can contain the requested tuple.

Bloom version 1 uses the `fastbloom` 0.17.0 bit layout. Its bytes contain the
8-byte magic `KIVOBL01`, a little-endian UInt32 hash count, a little-endian UInt64
word count, and that many little-endian UInt64 words. The writer uses seed zero,
7 hashes, and 10 bits per physical row, rounded by the library to 512-bit blocks
with a minimum of one block. Each input is a complete declared named-key tuple
encoded by KeyCodec. SHA-256 hashes that tuple; its first 8 bytes, interpreted
as little-endian UInt64, are passed to `insert_hash` or `contains_hash`. A future
library change must preserve this layout or use a new Bloom format version.

## 4. Selection records

A SelectionRoot contains `domain`, `span`, `cardinality`, `mode`, and `pages`.
Persistent domain contains table, history, FileID, and physical row count. Span
is `[0,row_count)`. Memory run identities cannot enter this format.
Mode is `all`, `none`, or `paged`. All has cardinality equal to row count. None
has cardinality zero. Both have null `pages`. Paged has a selection directory
root and a cardinality strictly between zero and row count.

Page number is `ordinal / 65536`. A page starts at `page_number * 65536` and
ends at the smaller of its next page boundary and row count. Use checked u64
arithmetic, including the last page near u64 limits. Page values carry the same
domain, page number, local span, cardinality, encoding, encoding version, and
payload. Store a selection page as a one-row Arrow IPC RecordBatch with typed
domain, span, mode, cardinality, and payload columns. Numeric local offsets
never exceed 65535. Range end 65536 is valid.

| Encoding | Payload and validation |
| --- | --- |
| `all` | Null payload; cardinality equals page span. |
| `ranges` | List of UInt32 start/end Structs in ascending, disjoint, nonadjacent order. |
| `positions` | List of strictly increasing UInt16 local offsets. |
| `bitmap` | Binary containing portable Roaring bytes; validate framing, allocation bounds, offsets, cardinality, and trailing bytes. |

All page encodings use encoding version `1`. A Paged root may mix them. Empty
pages are omitted. Only an exact directory lookup that proves no page key means
None for that page. A missing referenced object is an error. Parent summaries
sum child cardinalities with checked arithmetic. Root cardinality must match
the sum. Changes copy only the affected pages and directory paths.

Choose the smallest legal encoded page. On equal size choose all, ranges,
positions, then bitmap. Exclude a representation that exceeds its allocation or
encoded cap. A full 65,536-position page cannot force an oversized positions
array: bitmap remains an available bounded representation. Query consumers do
not expand every representation to positions or Roaring.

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
The existing WAL outcome fields retain their meanings and discriminants; the
new codec must fix their Arrow types, nullability, and enum tags in shared
fixtures before writing data. Binary request digests are not hex strings.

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

The manifest root records its discriminator `kivodb.manifest/analytics-1`, table,
history, generation, C, schema reference, PK/file/operation/revision roots,
coverage summary, total counts, format limits, publication ID, and parent
manifest identity or null for the initial root. The parent identity records
publication provenance. It is not an owning graph edge and does not require
replaying or retaining all ancestor manifests. Pending publication pins protect
any parent still needed for resolution. The manifest is a complete snapshot.
Generation is independent of C. All roots and child objects belong to the same
history and compatible schema/comparator bindings.

The optional `retired` field is an array of `ObjectIdentity` values. Each value
contains `key`, `version`, `length`, and `sha256`. A writer emits this array for
each generation. A reader treats an absent field in an older manifest as an
empty array. A present field must be a valid array of exact object identities.

For compaction, the array records the removed input data, integrity, metadata,
statistics, sparse, Bloom, and selection payload objects. The writer uses the
commit head, including selections installed by a concurrent flush. For flush,
the array records only replaced selection payloads. If a selection becomes All,
all payloads reachable from its old paged root become retirement candidates.
The array excludes shared directory packs. Replacing a page does not retire
its whole pack.

The array contains candidates only. It is not a live root and does not authorize
deletion. GC must check current and retained roots, recovery state, and in-flight
output protection before it deletes an object. The array records changes in
this generation, not a cumulative retirement history.

The complete manifest, including `retired`, must fit the configured manifest
encoded cap, decoded cap, and checkpoint `max_manifest_bytes`. The writer bounds
the candidate list during construction and checks the complete serialized root
before manifest publication or CURRENT CAS. Capacity failure does not install
partial roots or a partial candidate list. Uploaded private artifacts remain
subject to the existing output-protection and orphan-recovery protocol.

LocalReady holds a local dependency graph. Local references are not ObjectRefs.
Freeze and upload child packs before encoding parent pages with their returned
opaque versions. Finish the IPC footer before freezing a pack's bytes. Freeze
the manifest only after all directory roots are confirmed.
Do not put the manifest's own version or digest into its bytes. CURRENT contains
the final manifest identity and is frozen separately before its original CAS.
See [publication and rebase](../index-read-write-design.md#d09).

P0 must supply independent fixtures for bounds, empty roots, complete key order,
unknown versions, malformed allocation fields, and coverage composition. It
must freeze all Arrow schemas, page-local reference-table layouts, authenticated
footer descriptors, and pack limits. Include mixed-schema rejection, page and
footer corruption, isolated page reads, exact IPC byte accounting, child-before-
parent freeze, and selection/result payloads with no JSON wrappers.
P2 and P3 must use those same fixtures for producers and consumer contracts.
These are implementation gates, not tests reported as completed by this document.

## 8. IPC schema binding and admission accounting

The shared schema constructors are in
[`storage::analytics`](../src/engine/storage/analytics/schema.rs).
They fix field order, nested types, nullability, and metadata for local format
fixtures. A schema digest hashes the Arrow IPC schema stream, including EOS.
Arrow 59.3 sorts metadata keys before serialization. The digest therefore does
not depend on HashMap insertion order. Changing a field or metadata binding
changes the schema identity.

Directory tags are Primary=1, File=2, Operation=3, Revision=4, Selection=5.
Persisted PK leaves have no kind column.
Object kind tags are Data=1, DirectoryPack=2, Integrity=3, FileMetadata=4,
Selection=5, Results=6, Schema=7, Bloom=8, Sparse=9, Manifest=10.
Manifest identifies a confirmed control root; it is not a directory payload.
Result kind tags are Schema=1 and Data=2. Result status tags are Succeeded=1
and ConditionNotMet=2. Reject unknown tags. These binary status tags retain the
WAL status meanings; they do not change the WAL JSON representation.

Result numeric fields use UInt64. Request and schema digests use
FixedSizeBinary(32). A Schema record has a non-null schema_object and null
operation/outcome fields. A Data record has a null schema_object and non-null
operation/outcome fields. The outcome revision equals its record revision.
Observed C must not exceed that revision. ConditionNotMet has zero affected rows.
A schema record contributes one schema revision and no operation entry.

The primary leaf's file_keys column is a nullable List of
Struct{cluster_min: Binary, file_id: Utf8}. The first row contains the complete
page-local file-key table. Later rows have null file_keys. A location uses a
UInt32 table index and a UInt64 row ordinal. The page codec checks that each
table index exists and that the table has no duplicate file keys. The point
reader checks the ordinal against the FileState row count.
Allocation-shape fixtures do not establish these semantic constraints. The page
codec must validate them before exposing a leaf.

`IpcBounds` counts field nodes, buffer descriptors, validity bitmaps, offsets,
values, message framing, and 64-byte buffer padding. A page shape records the
longest directory tuple (`key_bytes`) and the longest object key or version
string (`object_bytes`). Sizing charges each value of a column at that actual
maximum. It does not charge object strings at their 4 KiB format cap. Admission
still enforces each per-value format cap.

`preflight_page` verifies the page digest. It then observes the shape from the
IPC offsets and list lengths before Arrow constructs arrays. It checks UTF-8 at
each element boundary. The observed row count must equal the entry count of the
authenticated reference. The decoded bound of the observed shape must not exceed
the `decoded_bytes` value that the reference records. The caller does not
declare the shape. Passing preflight does not validate key ordering, leaf
semantics, child intervals, or root publication. Those checks remain separate
obligations of the directory codec.

A writer plans a parent page before its child packs have remote identities. It
sizes each local child reference with the fixed pack-key length and the
version-token bound of the uploading adapter (`ReferenceBound`). Freeze
recomputes the bounds from the confirmed references. Freeze rejects a page whose
actual bounds exceed its planned bounds.

`PackBudget` reserves header, footer, framing, page count, and page bytes
separately. A failed page reservation does not change its counters. The caller
must establish the header/footer bounds before constructing a writer. A budget
reservation is not an upload receipt and cannot produce a confirmed PageRef.

A Comparator control record fixes codec_version=1, the schema fingerprint,
unsigned lexical ascending order, and ordered stable paths with their logical
types. Its identity is SHA-256 over the UTF-8 domain separator
`kivodb.analytics-comparator/1`, a zero byte, and struct-field-order JSON.
This record contains schema metadata only. It never contains encoded key values.
A renamed field keeps its stable path. A changed schema fingerprint produces a
new comparator identity and requires an explicit compatible schema binding.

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

A HistoryFormat value does not publish Catalog authority or enable the new
storage format. The production composition must publish the schema, layout,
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
reaches both objects through its file directory. A descriptor cannot use the
data object's key. Publication of the parent waits for both child identities.

This format does not require remote block retrieval in the write implementation.
The local writer's digest and receipt tests do not validate a remote reader.
