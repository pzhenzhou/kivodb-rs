# Index structures and storage formats

Superseded for the current index redesign by
[the detailed index design](../index-refactor-detailed-design.md).
The local native-page store and remote IPC choices below are historical proposals,
not the current recommendation.

Status: detailed design draft for review. Date: 2026-10-26.

The design starts with the index operations and selects a structure for each
operation set. Storage layout and encoding follow that choice. The local PK
index does not inherit Arrow IPC merely because execution uses Arrow.

The recommended baseline is an ordered local B+tree with immutable read
versions and the component's native binary pages. The existing remote file
COW B+tree and its IPC packs remain in place. Ordered PK runs and snapshots
use Arrow IPC because their consumers read and write batches sequentially.

This is an index-only design. It specifies records, pages, objects, access
algorithms, retention, and the necessary connections to existing owners.
It does not redesign Put admission, WAL, ingestion, Q scheduling, checkpoint
publication, compaction policy, or SQL execution.

## 1 Structure and format decisions

| Index responsibility | Structure | Storage and encoding | Decision status |
| --- | --- | --- | --- |
| Exact base PK lookup and leading-prefix scan | Local ordered B+tree with immutable versions | SSD; backend-native pages; existing KeyCodec keys | Recommended structural baseline. Concrete backend needs the gate in section 10. |
| File-range pruning and file membership | Existing COW B+tree with range summaries | S3; existing Arrow IPC page packs | Retain. |
| Deletion selections | Existing paged selection representation and directory | Existing binary selection payloads and IPC directory pages | Retain. |
| Tail lookup and visibility | Existing in-memory locator, live selections, and overlay | Existing in-memory representation | Retain. |
| PK recovery changes | Ordered immutable runs | S3; bounded Arrow IPC batches and shards | Proposed new format. |
| PK recovery base | Complete ordered snapshot | S3; bounded Arrow IPC batches and shards | Proposed new format. |
| Original results and revision coverage | Existing operation/revision directories | Existing binary result payloads and COW directories | Outside the structure change. |

The decisive distinction is between a mutable working index, a published
immutable node, and a sequential recovery artifact. They need not share one
physical representation. An index node is not an analytical record batch
just because both contain typed values.

The current [repository contract](../AGENTS.md) and
[persistence format](index-persistence-format.md) specify IPC for COW pages.
The native local page choice is an explicit proposed revision for the new
local PK component. It does not change the encoding of an existing history,
replace existing remote pages, or authorize a silent format conversion.

## 2 Workload and evidence

The PK directory must support exact lookup, ordered prefix scans, sorted
batch updates, deletion, retained read versions, and larger-than-memory
storage. Updates occur during checkpoint and during physical row relocation.
The file directory changes at file granularity. Tail lookups remain in memory.

The [component review](../tmp/index-review/cow-btree-design-review-progress.md)
records 10M base entries and 32K random PK changes replacing 4,123 of 4,126
leaves, with 512.609 MiB of output. Its occupancy model predicts almost the
same touched-leaf count. The result demonstrates the rewrite cost of that
remote COW layout. It does not isolate the cost of Arrow IPC.

For L equally likely leaves and m independent updates, the expected touched
leaf count is:

```text
touched_leaves = L * (1 - (1 - 1/L)^m)
```

Changing the codec can reduce bytes per page, change fanout, and change L.
It does not eliminate path copying or the need to replace touched immutable
pages. Moving those pages to SSD and publishing logical PK changes separates
local page rewrite cost from remote upload cost. It transfers work; it does
not make local write amplification disappear.

The current source also distinguishes codec cost from implementation cost:

- [`VerifiedPage`](../src/engine/storage/analytics/page/mod.rs) borrows Arrow
  columns for read-only routing and materializes owned entries lazily.
- `Page::to_batch` in the same module builds arrays through cell values. Its
  allocations are an implementation characteristic, not an Arrow requirement.
- [`pack::encode_pack`](../src/engine/storage/analytics/pack.rs) writes several
  same-schema pages into one IPC file. It does not write a complete independent
  file header and footer for every node.

No native-page versus IPC codec comparison is available in this task. The
recommendation below follows the operations and ownership requirements; it
is not a measured speedup claim.

## 3 Local data structure selection

### 3.1 Recommended B+tree baseline

A B+tree provides one ordered access structure for exact and prefix lookup.
A snapshot-capable implementation can preserve an old root while it builds a
new version. This fits ReadView without adding a second index-specific
visibility engine. The implementation should reuse a storage component's
page allocator, node codec, split/merge rules, and version reclamation.

Published roots remain immutable. A build may mutate its own private nodes
and collect many changes before it freezes a version. One logical batch must
not copy the same hot path once for each mutation. Private mutation and
immutable publication are compatible requirements.

For this task, a disk-backed COW B+tree with native snapshots is the preferred
starting point. The remaining local random-write cost is a measured gate.
If it exceeds the budget, the next comparison is a buffered or delta-update
ordered tree with equivalent read-version support. Changing the storage
engine must not require rebuilding Kivo's write protocol.

### 3.2 Alternatives and exclusion conditions

| Alternative | Advantage for this workload | Required extra mechanism or cost | Disposition |
| --- | --- | --- | --- |
| Snapshot-capable native COW B+tree | Ordered access and immutable reader roots in one component | Local page rewriting and retained old pages | Preferred baseline. |
| Buffered or delta-update ordered tree | Can reduce writes for small random changes | Snapshot isolation, buffer eviction, and bounded replay/read work must fit | Compare if native snapshot support is sufficient. |
| LSM tree | Sequential writes and mature implementations can provide snapshots | Read merging and compaction add a different maintenance model | Comparison option if local COW cost fails; not introduced by default. |
| Hash index | Direct equality lookup | Separate ordered structure for required prefix scans | Not the sole PK structure. |
| In-memory B+tree plus ad hoc paging/versioning | Reuses some search algorithms | Kivo must implement storage, cache, versions, and reopen | Reject if the adapter becomes a new storage engine. |
| Current custom COW implementation on local disk | Reuses existing invariants and tests | A local page store and reopen path still need implementation | Fallback and comparison baseline. |

An LSM inside a local library is not the same thing as querying remote PK
recovery runs. Remote runs remain recovery-only under every candidate.
The initial baseline avoids adding another maintenance model without evidence.

### 3.3 Concrete component direction

The next component probe should start with a native snapshot-capable disk
B+tree. redb is a concrete candidate: its primary design documents COW B+trees,
read-transaction root retention, and delayed page reuse. That capability is
closer to the required ReadView ownership than a concurrent map alone.
This is a reason to probe redb, not a dependency selection or compatibility
claim. [redb design](https://github.com/cberner/redb/blob/master/docs/design.md)

Bf-Tree remains a candidate for the random-write comparison. Its documented
CPR snapshot supports consistent export and recovery. That feature alone
does not establish arbitrary old-version point and range reads during later
updates. The probe must demonstrate the actual reader contract without a
large custom version manager. [Bf-Tree documentation](https://github.com/microsoft/bf-tree)

The earlier bbtree candidate must identify an exact repository and revision.
A map API, an allocator hook, or a scan method does not by itself establish
bounded disk paging, crash reopen, or immutable read versions. Those are hard
capability checks before performance comparison.

No new dependency is added by this design task. Source revision, license,
platform support, and transitive dependencies must be recorded when the
component probe is performed. The links above are capability evidence, not
pinned implementation baselines.

## 4 Is Arrow suitable for index nodes

### 4.1 What Arrow provides

Arrow arrays support direct element access. IPC provides RecordBatch metadata
and buffers, and its file footer locates batches. Variable-width values use
offsets and byte buffers. The format favors scans and makes mutation more
expensive. These features make an immutable sorted batch usable as a tree
node; they do not supply tree update algorithms or version ownership. [Arrow format](https://arrow.apache.org/docs/format/Columnar.html)

A binary search can compare keys directly in a Binary array and read the
selected child or value. It need not decode every key into a Rust object.
The current VerifiedPage path already follows this approach. Rejecting Arrow
because it cannot support point lookup would be incorrect.

### 4.2 Where the trade-off appears

| Operation or property | IPC node consequence | Native page opportunity |
| --- | --- | --- |
| Search an immutable node | Borrow keys and selected fields after validation | Borrow offsets/keys from the backend's page representation. |
| Insert a variable-length key | Rebuild or modify the affected arrays and offsets in private state | Use the component's existing insert/free-space scheme. |
| Split or merge | Construct new batches and message metadata | Use existing native page split/merge logic. |
| Small internal node | Message and buffer overhead can be a large fraction of bytes | Compact routing-key and child-reference representation. |
| Prefix compression | Standard Binary buffers alone do not provide tree-specific prefix compression | Use the backend's compression scheme if it has one. |
| Reuse a complete tree library | Requiring IPC may force node/I/O changes in the library | Keep the native format and its tested ownership assumptions. |
| Sequential export and replay | Batch columns match the consumer's access pattern | A custom format needs a demonstrated gain to justify a new codec. |

The costs are workload hypotheses until measured. Native pages can also use
separate key/value arrays and offsets. This is not a choice between all-row
and all-column storage. The meaningful comparison is the work and bytes of
the complete node implementation.

For example, redb documents branch keys with child page numbers and checksums,
and leaves with key/value regions and optional offset arrays. It is an
example of compact binary pages that retain direct access without an IPC
schema/message layer. Kivo should consume the library API rather than copy
that layout into another codec. [redb page layout](https://github.com/cberner/redb/blob/master/docs/design.md#btree-pages)

### 4.3 Recommendation by artifact

- **New local PK nodes:** use the selected component's native format. Do not
  require an IPC conversion on each load, mutation, split, or flush.
- **Existing remote file-directory nodes:** retain IPC for this scope. Their
  immutable construction and bounded page reads are already integrated.
  This retention is a scope decision, not proof of optimal encoding.
- **PK runs and snapshots:** use IPC batches. Their consumers perform ordered
  export, bulk load, and replay. They do not update entries in place.
- **In-memory construction:** use the component's private working form.
  Convert to a remote batch at the artifact boundary, not at each mutation.

The local page format and the remote recovery format are deliberately
independent. A backend can change its local layout without changing the
logical PK run schema. The local store remains rebuildable from that schema.

### 4.4 What a fair codec comparison must hold constant

Compare the same logical keys, values, tree shape or explicitly reported
occupancy policy, checksum strength, integrity boundaries, and retained
versions. Report payload bytes, framing, references, offsets, padding,
allocations, lookup CPU, encode CPU, and bytes copied separately.

Do not compare a native page without validation against an IPC page that
performs digest and semantic checks. Do not charge a full IPC file footer
per node when the implementation shares a pack. Separate cold admission of
a page from repeated lookup on an already verified page.

The first comparison uses synthetic index fixtures; it does not change the
production tree. Page-size changes and codec changes are separate experiments.

## 5 Local records and page layout

### 5.1 Key representation

The key is the existing physical PK byte sequence produced by KeyCodec.
Its ordered fields remain partition, sort fields that belong to PK, and the
remaining PK fields, with duplicates removed by stable FieldID path.
Unsigned lexical order must equal the existing typed comparator order.

A comparator identity binds encoding version, stable paths, and types.
The adapter validates that identity when opening a local store. It does not
reinterpret keys using a library's default integer or string comparator.
A valid leading prefix defines a half-open key interval. A condition on a
non-leading field does not automatically define one interval.

### 5.2 Local value representation

The logical value retains the current PrimaryValue:

```text
VersionStamp { revision, mutation_ordinal }
FileKey      { cluster_min, file_id }
row_ordinal: u64
```

A simple proposed value codec for a byte-key/value backend is:

| Field | Encoding |
| --- | --- |
| Local value version | UInt8, value 1. |
| Revision | UInt64 little-endian. |
| Mutation ordinal | UInt64 little-endian. |
| Row ordinal | UInt64 little-endian. |
| Cluster-min length | UInt32 little-endian. |
| File-ID length | UInt32 little-endian. |
| Cluster minimum | Exactly the declared bytes, encoded by the existing cluster codec. |
| File ID | Exactly the declared UTF-8 bytes. |

The fixed header is 33 bytes. This is a record layout proposal, not a page
format or a measured space estimate. Checked length arithmetic, exact total
length, type constraints, existing identity/key caps, and format version are
validated before use. A deleted PK has no live entry. The value has no
nullable fields or persistent tombstone flag.

The first codec keeps the existing FileKey so callers can resolve the same
file directory. Replacing it with a short file number would require a new
versioned mapping. That extra mapping is outside the initial design. Repeated
FileKey bytes are included in the native-page versus current-leaf comparison.
The current IPC leaf deduplicates file keys, so ignoring this difference would
make that comparison misleading.

### 5.3 Native page ownership

The chosen backend owns page headers, routing entries, leaf slots/offsets,
free space, checksums, page sizes, split points, and allocation metadata.
Kivo does not prescribe a second native node format before choosing it.
Kivo owns logical key/value validation and the binding to a physical manifest.

The probe must establish these properties:

1. Lookup borrows page contents or returns a bounded owned value.
2. Prefix cursors retain one immutable version and return bounded batches.
3. Batch construction amortizes work over touched private nodes.
4. Old versions keep pages until their last reader releases them.
5. Local reads, dirty pages, and background writes have enforceable limits.
6. Reopen detects incomplete local state instead of returning partial data.

The first local page-size measurements should cover the backend's supported
small-page settings and one larger setting. They need not match remote pack
sizes. A remote object amortizes request cost; a local page controls cache
miss and rewrite granularity. One size cannot be assumed optimal for both.

## 6 Existing coarse directory

The file directory keeps its COW tree, FileState values, range summaries,
selection references, and IPC page packs. Column statistics, sparse boundaries,
and Bloom payloads keep their existing binary representations.

A file-range search descends only into subtrees whose envelopes can overlap.
A missing usable pruning summary means overlap. Missing referenced objects or
failed decoding are errors. The directory produces a bounded descriptor stream,
not a fully materialized list of every file.

FileRow candidates use the same captured FileState and deletion selection.
A local PK lookup therefore removes remote PK-page reads, but does not by
itself remove remote file-directory, deletion, or data reads. The design does
not duplicate FileState in each local PK entry to hide that distinction.

The existing sparse interval of 8,192 rows remains a logical boundary. It is
not assumed to be a Vortex chunk or compression block. The later query cost
adapter must verify that mapping against the locked Vortex version.

## 7 Remote PK storage and encoding

### 7.1 Object graph and identity

```mermaid
flowchart TD
    M[Manifest] --> F[Existing file and result roots]
    M --> R[PK recovery root]
    R --> S[Snapshot shard catalog]
    R --> D[Bounded ordered run descriptors]
    S --> SP[Snapshot IPC shards]
    D --> DC[Run shard catalogs]
    DC --> DP[Run IPC shards]
```

The recovery root is a bounded control object. It identifies history,
comparator, target state, one snapshot, and subsequent runs. PK keys, actions,
and catalog entries are binary. JSON contains references and control values
only. Existing exact ObjectRefs retain key, version, length, and digest.

An index state is identified by history, generation, publication ID, and C.
C alone is insufficient: compaction can move rows without increasing C.
Artifacts bind to that state before the final manifest digest exists. The
manifest supplies the final identity binding. No artifact includes a reference
to its own enclosing manifest and thereby creates a hash cycle.

### 7.2 Run semantics

Each physical publication contributes a final ordered PK change set. A normal
checkpoint emits Set for each live winner and Erase for each delete winner.
Set preserves the original VersionStamp and uses final file ordinals.
Compaction emits Set for accepted relocations after existing conditional
position/stamp checks. Skipped relocations do not overwrite newer entries.

A run contains one final action per PK in strict key order. Replay order
between runs is publication generation, not row revision. Replaying a run
uses resolved actions; it does not rerun compaction's old-position conditions.
The same resolved stream feeds the local build and remote writer. Count and
canonical action digest checks verify that the two consumers agree.

A run descriptor records parent and target state, parent manifest provenance,
action count, action digest, shard root, and byte totals. Adjacent states must
connect, generations must increase by one, and C must not decrease. A
schema-only or result-only publication uses an empty descriptor with no
payload shards. An initial empty snapshot explicitly represents generation
zero and C zero.

### 7.3 IPC payload schema

Each run shard contains homogeneous bounded RecordBatches with these fields:

| Field | Arrow type | Nullability |
| --- | --- | --- |
| `primary` | Binary | Non-null. |
| `action` | UInt8 | Non-null; Set=1, Erase=2. |
| `revision` | UInt64 | Present for Set only. |
| `mutation_ordinal` | UInt64 | Present for Set only. |
| `cluster_min` | Binary | Present for Set only. |
| `file_id` | Utf8 | Present for Set only. |
| `row_ordinal` | UInt64 | Present for Set only. |

Snapshot shards use the same value fields without `action`; every field is
non-null. They contain all live entries in strict PK order. A stored revision
cannot exceed the snapshot or run target C. Compaction preserves the stamp.

Use uncompressed IPC without dictionaries for the initial codec. The choice
keeps admission and allocation bounds explicit. Compression is a separate
measured format option. Schema metadata contains format, history, comparator,
artifact identity, and shard ordinal; it contains no encoded key values.

A batch or shard boundary occurs only between entries. Readers check key
order within and between batches/shards, action/null consistency, identity,
counts, length arithmetic, and allocation bounds. Duplicate keys and unknown
tags fail. UInt64 ordinals are never narrowed to UInt32.

The proposed flat FileKey fields trade repeated bytes for a simple independent
replay codec. Compare them with batch-local file-key deduplication before
freezing the format. Either representation must preserve logical records;
its result must not be inferred from the old tree's upload size.

### 7.4 Shard directory and bounds

Large runs and snapshots use a bounded-page shard catalog, not an unbounded
array in a manifest. Reuse the existing COW tree machinery with an artifact
entry schema. Its ordered key is a u64 shard ordinal. Its leaf value contains
payload ObjectRef, first and last PK, entry count, and encoded/decoded bounds.
PK bounds remain binary fields.

Catalog ordinals are consecutive. Key ranges are ordered and disjoint.
Summaries use checked counts and byte totals. An empty artifact has no catalog
root. These catalogs scale with shard count, not individual PK count.
Recovery consumes them through bounded cursors.

The recovery root limits run count, cumulative run bytes, and control-object
bytes. Shards fit the admitted whole-object read/decode budgets. Readers verify
the pinned shard digest before exposing decoded entries. Catalog pages and
payloads use the existing construction-proof and GC object graph.

### 7.5 Snapshot creation and recovery

A threshold on retained run count or bytes causes the next existing checkpoint
or compaction proposal to export its complete private PK version. The new
recovery root contains that snapshot and no subsequent runs. Export occurs
before the existing Q pause. This first policy needs no separate publisher.

The owner reserves space for the full export. It fails before CAS if the
snapshot cannot fit. It must not exceed hard replay limits or truncate history.
Replacing a snapshot only removes references from the new root; retained
readers and recovery/publication pins can still protect old objects.

Recovery confirms remote authority through the existing owner. It reuses a
complete local version only when that version has an exact identity binding.
An older local version can replay a suffix only if its state is on the current
retained sequence. Otherwise recovery bulk-loads the snapshot and applies
runs into a private local version. It exposes no partially replayed run.

An incomplete local rebuild may restart from a backend-proven complete state.
The initial adapter does not require a new per-shard recovery journal. Disk
loss rebuild reads index artifacts rather than historical Vortex data.
Normal restart can avoid downloading PK payloads; it still confirms remote
authority. Temporary SSD uses the same rebuild protocol.

## 8 Minimal write path connections

These are integration requirements imposed by the index structure. They do
not replace the existing write-path designs.

| Existing boundary | Index change |
| --- | --- |
| [`DirectorySnapshot`](../src/engine/index/base.rs) | Represent the PK access state as a format-specific fixed root or local view; keep a single capture owner. |
| `PkSnapshot::lookup_batch` in the same module | Inject the local adapter; preserve result association and same-manifest FileState/deletion validation. |
| [`ReadView` and `resolve_base`](../src/engine/write/indexing.rs) | Carry the captured local handle; retain Tail and overlay behavior. |
| [`Proposal::freeze` and `Frozen`](../src/engine/checkpoint/analytics/runtime.rs) | Carry completed local state and remote PK artifacts in the existing proposal. |
| [`freeze_inner`](../src/engine/checkpoint/analytics/runtime/freeze.rs) | Replace PK tree output only; keep file, selection, operation, and revision updates. |
| [`RecoverySource`](../src/engine/write/recovery.rs) | Restore the local handle for the authoritative recovery root. |
| Existing format and GC decoders | Add new index object kinds and owning edges. |

The local adapter owns storage mechanisms. The existing publication owner owns
when the new directory becomes visible. No independent mutable latest-index
field is added to Table. Q-only advancement shares the existing base handle.
Checkpoint and compaction create new base handles.

The adapter completes all allocation and required I/O before CURRENT CAS.
Existing survivor preparation uses the new handle. The existing install swaps
the complete prepared ReadView. Unknown CAS retains the same private handle
and original publication identity under the existing resolver.

A backend may commit local storage before remote publication. That commit is
not Kivo authority. Queries still use explicit captured handles. The adapter
must prove how it handles rejection, a changed parent, and reuse after crash.
If a backend requires a custom transaction coordinator to do this, it fails
the small-adapter gate.

New local native pages require a new explicit history/manifest format path.
Existing histories retain their old format. Online conversion, dual writing,
and rewriting existing index files are not part of this task. Numeric format
tags and byte bounds must be frozen in shared fixtures before implementation
writes the new objects.

## 9 Index correctness and resource checks

The structure must preserve ordered batch upsert semantics, exact old-position
resolution, immutable readers, and `C <= Q <= I`. It must distinguish absence
from unsupported capability, corruption, I/O failure, and capacity failure.

A point read first checks the pinned Tail locator. A visible tombstone hides
the base row. A mutation after Q does not hide that row. Base selections apply
both persistent deletions and the pinned overlay. Prefix and coarse candidates
must contain every visible match. OR includes uncovered branches as All; NOT
is residual-only in the initial candidate contract. A budget-limited prefix
scan broadens to a complete remaining domain instead of returning a partial
file set.

The index ledger includes unique live local pages, retained old versions,
private changed pages, backend cache/journal space, export/rebuild temporary
files, and in-flight buffers. Shared pages are charged once. Logical entry
bytes alone are not a physical disk bound.

Maintenance reserves index completion space before Q pause and CAS. Existing
admission/maintenance gates handle insufficient capacity. The design does not
change accepted Put completion ownership or reclaim pinned views to make
space. Backend-owned pools and buffers must fit existing service limits.
Cancellation ends observation, not accepted work; Close joins owned work.

## 10 Verification and selection gates

### 10.1 Structure and codec experiments

Use the same host, toolchain, release settings, keys, values, and workload seed.
Start with 10M base entries and 1, 1K, and 32K changes under random, ordered,
and hot distributions. Include deletes, relocated values, short/long keys,
and both one repeated FileKey and many distinct FileKeys.

| Comparison | Hold fixed | Measure |
| --- | --- | --- |
| IPC versus native node representation | Logical entries, integrity checks, reported occupancy | Encoded bytes, fanout, framing, copied bytes, decode/encode CPU, allocations. |
| Point and prefix lookup | Same result set and cache condition | Local page reads, remote metadata reads, CPU, cursor peak bytes. |
| Batch updates | Same mutations and retained versions | Touched pages, constructions, local write bytes, latency. |
| Old reader retention | Same updates with and without an old view | Extra allocated bytes and reclamation after release. |
| Run versus remote COW output | Same final changes | All payload/catalog/control PUTs and bytes, not payload alone. |
| Snapshot and disk-loss rebuild | Same complete logical index | Download/upload bytes, export/build time, peak memory and disk. |

For snapshot size S, interval k, and mean run size D, the simple remote payload
model is `D + S/k` per publication. Recovery payload is S plus retained runs.
Catalogs and retries add cost. A shorter interval reduces replay but does not
remove the full snapshot download. No production threshold follows without
an index-size and recovery budget.

Cold-page verification and hot lookup are separate cases. Small timing
differences need repeated samples. Deterministic counters compare exactly.
No timing or capacity result is claimed by this document task.

### 10.2 Required functional checks

| Scenario | Required outcome |
| --- | --- |
| Ordered updates, duplicate PKs, deletes | Exact equality with an independent ordered-map model. |
| Three versions with the oldest pinned | Old point and range reads remain stable; release allows reclamation. |
| Compaction with unchanged C | Recovery reproduces new positions while an old view keeps old positions. |
| Concurrent flush and compaction | Existing conditional relocation and skip checks still hold. |
| Failure before CAS or Unknown CAS | Existing outcome protocol preserves the correct root and identity. |
| Crash after remote confirmation | Recovery chooses remote authority, not the backend's latest pointer. |
| Local disk removed | Historical PK rebuild does not read data files. |
| Missing/corrupt shard or replay gap | Matchable failure, never empty results or successful EOF. |
| Snapshot replacement and GC | Retained views and pending work keep required objects and pages alive. |
| Capacity/cancellation/Close | Admitted bounds hold; accepted work retains leases until actual completion. |
| Candidate algebra and budget fallback | No visible match is omitted across base and Tail. |
| Old and new format discriminators | No reader mistakes a recovery root for a remote page root. |

These checks specify later implementation acceptance. They are not reported
as executed by the design task. Fault tests should use deterministic hooks.
Later code changes need the repository's build, formatting, and focused tests.

### 10.3 What can be fixed now

The design can fix the responsibilities, ordered logical records, native-page
preference, remote recovery layout, and existing-owner integration now.
The exact local backend and its page parameters remain dependent on the
capability and cost probes. The remote IPC schema requires bounds and codec
fixtures before its persisted version is frozen.

G1/G2/G3 remain read-path acceptance gates. Moving PK pages locally does not
prove constant remote dependency depth for the retained file tree, physical
read bytes proportional to every predicate, or zero S3 reads for cold data.
Measurements must separate PK entry lookup, file/deletion metadata, and data
retrieval. A gap in these gates is not permission to widen this task into a
write-path refactor.

## 11 References and implementation status

The source baseline inspected for integration is
`7b6243179e59e6d82fb1b39c3449f90cc959f3ce`. Current code establishes existing
behavior. This draft proposes new index behavior; it changes no Rust source,
dependency, or enabled history format.

- [Three layer proposal](../tmp/index-review/index-three-layer-design-proposal.md)
- [COW component review](../tmp/index-review/cow-btree-design-review-progress.md)
- [Index read and write design](../index-read-write-design.md)
- [Index refactor tasks](../index-read-write-tasks.md)
- [Index persistence format](index-persistence-format.md)
- [Index tree contract](index-tree-contract.md)
- [Index read boundaries](index-read-boundaries.md)
- [Checkpoint publication](checkpoint-publication.md)
- [Compaction design](../compaction-design.md)
- [Read path performance requirements](../kivodb-read-path-performance-requirements.md)
- [Design review and verification plan](../kivodb-rs-design-review-plan.md)
