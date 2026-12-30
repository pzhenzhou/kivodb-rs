# Read path

Every query reads one table history at one commit point. All references to
that table, including subqueries, share the same snapshot. KivoDB owns
visibility, pruning, and caching. DataFusion evaluates SQL. Vortex projects
columns and skips ranges within immutable remote files.

## Protocol choices and system boundaries

| Concern | Protocol choice | System boundary and why |
| --- | --- | --- |
| **Snapshot capture** | Pin schema, manifest, index, and memory runs under a brief lock, then release before I/O or decoding. | Long scans never block indexing or checkpoints. Queries read recent rows from memory, never from WAL. |
| **Visibility mode** | Default `RealTime` (pins `Q` + `(Q, I]` delta); optional `Indexed` (pins `Q`). | `RealTime` gives immediate read-your-writes freshness at delta-resolution cost; `Indexed` uses precomputed visibility (callers can use `await_indexed` to wait for a commit point). |
| **Visibility vs. SQL** | Resolve primary-key winners before SQL filters, aggregates, or limits. | Prevents updates that move a row out of a predicate from exposing stale versions, and avoids global SQL deduplication. |
| **Pruning safety** | Skip a file only when statistics or Bloom filters prove zero rows match. | Missing statistics, unsupported predicates, or unavailable filters leave files eligible to preserve completeness. |
| **Exact PK lookup** | Probe delta, indexed tail, then local `bbtree` directory; treat a miss as absent. | Publication and recovery enforce complete exact-key coverage across the base, avoiding per-file remote probes and full-table RAM indexes. |
| **Cache isolation** | Cache immutable physical representations separately from visibility and GC. | Updates never mutate cached blocks; cache eviction never breaks active snapshots or remote-object retention. |

## Visibility before SQL

Each key contributes at most one row. Apply Put, Delete and Patch in commit
sequence number (CSN) order, then by mutation ordinal within a commit.
Later patches replace only supplied fields. Because
indexing (`Q`) and checkpoints (`C`) already complete asynchronous
Merge-on-Write over Base and Indexed Tail, scans apply positional deletion and
live bitmaps directly and concatenate visible rows without global SQL
deduplication; `RealTime` mode performs bounded read-time resolution only over
the `(Q, I]` delta.

A scan opens only the column patches that supply requested fields or predicates.
Resolve the field and original 8,192-row block in the pinned shard.
An unmodified block keeps its Base key across checkpoints. For a sparse
block, the cache key also identifies the patch object and its row span.
A hit skips both source reads and the persisted merge. On a miss, one
reader borrows or fills the clean Base block, applies persisted positions
in original row order and publishes the complete block. Other readers
can join that fill. Clean fills never depend on resolved fills.

Use the Patch footer to project the local positions and the union of
requested paths. Share the validated positions across those paths.
A selected scalar leaf includes its residual unless this file proves
complete coverage. A path outside the layout needs the residual of its
nearest shredded ancestor. A legacy binary Variant requires both binary
columns. For a shredded Dynamic root, shred only the replacement rows into
the physical layout of this Base file. If the cache declines a block,
stream the original projection and apply persisted replacements once
to the remaining ordinals. Each file scan shares one open handle per
patch object and checks the footer cache before opening it. A Dynamic
patch handle may keep charged segments from the opening read. Check each
requested segment against its CRC before serving it or admitting it to the
shared cache. A checksum failure uses the ordinary origin retry path.

For a complete Fixed replacement, cache the packed block by object digest,
field and physical block slot. Group dense fills by digest and physical
block slot. Two fields in the same object can map one Base block to
different row ranges. Exclude padding from the last span of each field. Use the legacy file-wide source for older
bindings. Apply newer tiles last. Disable native Base
pushdown for predicates that can see a replacement.

Both visibility modes use immutable `UpdateSegment` tiles. In one stream,
overlay predicate columns before filtering and projected columns for the
survivors. Physical caches exclude runtime tiles and visibility masks.
Sparse records supply no Tail rows. Checkpoint bounds include patch extrema. Ignore uncertain
null counts and nested bounds. Checkpoints remove affected Bloom filters.
For in-memory changes combine single-field Bloom tests with patch hashes.
Keep independent pushed filters. Use original file ordinals to align
survivors and evaluate deferred filters before any limit. Exact fetches
use the same values. A Dynamic replacement masks every old path, including
when the new document omits the path.

Resolve Dynamic edits in order from Base through persisted streams,
indexed tiles and the captured real-time suffix. Compare CSN first and
matched ordinal second. Replay creation of proper object ancestors at the
last Set stamp. Apply the final Set or Unset at its own stamp.
A requested path depends on root replacements, matching members, ancestors
and descendants. The residual filter covers exact paths and proper prefixes.
Only a negative result for all relevant probes proves absence. A clean
path can keep Base statistics and native filters. Resolve affected values
before predicates. Render whole JSON only for surviving rows. Keep runtime
overlays and rendered JSON outside the shared physical cache.

**Why visibility precedes predicates**: Suppose a checkpoint holds an event for
account `A`, and a newer write updates it to account `B`. A query filtering for
`account = 'A'` must return neither version. Filtering before visibility would
drop the `B` row and resurface the stale `A` row.

For a non-empty real-time delta `(Q, I]`, replacement and deletion effects hide older versions in
both base and indexed tail even when the winning row fails the query predicate:
- When the local exact directory covers base files, delta resolution resolves
  superseded base ordinals locally in batches instead of scanning base PK
  columns or calling object storage (scanning PK columns is only the fallback
  for uncovered files).
- Concurrent real-time queries and mutation lookups share one incremental
  `(Q, I]` resolution chain so readers extend rather than repeat delta work,
  while idle tables retain no snapshot memory.

## Pruning, projection, and Dynamic fields

File pruning applies cheaper proofs before opening remote data files:

1. **Resident zone-map statistics**: Evaluate predicates against typed
   per-column min/max bounds and null counts.
2. **Optional Bloom filters**: On surviving files, test equality and membership
   predicates (negative proves absence; positive still scans).
3. **Column projection and sealed tail**: Read only columns needed for
   visibility, residual predicates, and output from surviving Vortex files. In
   `(C, Q]`, compact consecutive commits into immutable sealed blocks to
   avoid repeatedly re-parsing hot micro-batches.

Residual predicates run over visible rows. Physical file counts and extrema can
include deleted rows. An unfiltered `Indexed` view (or empty-delta `RealTime`
view) reports an exact count from surviving base positions plus live tail rows;
a non-empty real-time delta conservatively reports an inexact upper bound.

**Dynamic fields**: `Dynamic` carries logical Variant values where SQL `NULL`,
explicit Variant `null`, and missing object paths differ. Raw Variant bytes
cannot define equality or order because equal values can encode differently;
SQL uses typed extraction instead. When path shredding is enabled in
configuration, checkpoint construction extracts frequent scalar paths into
typed columns plus residual data so ingestion pays zero path-selection cost.
Complete shredded paths read typed leaves directly and support file pruning;
mixed types use residual data, and whole-value reads reconstruct empty
containers faithfully. For constant object paths, cache both untyped
Variant results and tolerant typed results. Keep failing casts in the
SQL expression when the caller requires strict conversion. A root
`IS NULL` check uses the validity of the document. A missing leaf is
SQL `NULL` even when its parent is present.

## Exact primary-key lookup

Complete primary-key equality (or a list of complete keys) resolves through
delta, indexed tail, and the local base directory; a winning delete stops the
search. Partial keys can narrow scans via statistics but cannot establish an
exact match.

The local `bbtree` directory uses disjoint SSD key-range shards plus bounded
in-memory layers so batched lookups need neither a remote probe per file nor a
RAM entry per row. Shard rewrites touch affected ranges, and remote checkpoints
store the artifacts needed to reconstruct the directory. Matching base rows are
grouped by file and fetched with normal visibility and residual predicates;
compaction publishes relocated positions in the same generation as replacement
files.

## Immutable read caching

- **Physical-only trade-off**: RAM caches immutable Arrow columns, sealed tail
  blocks, decoded metadata, and verified byte payloads under one shared budget.
  A Dynamic path caches its extracted Arrow block by immutable file,
  field, path and representation. Lossless widening may share a physical
  leaf. Whole-document requests retain the physical block and reconstruct
  logical Variant values on demand. A sparse replacement uses a separate
  resolved key that includes the patch object and span. Readers project
  each file from its own footer. A block shares validated positions across
  paths. Each position masks Base even when the replacement omits the path.
  Only independent coverage evidence can justify skipping residual bytes.
  Path pruning bounds remain invalid after a Dynamic replacement.
- **Externalized visibility**: Cached blocks hold immutable physical rows;
  visibility overlays apply at read time without mutating cached data.
- **Physical block fills** — Range scans and exact lookups acquire immutable
  8,192-row column blocks on first use. Foyer uses byte-weighted S3-FIFO for
  verified bytes, columns, Tail and metadata. Only verified bytes can spill
  to disk. A block can span multiple Vortex chunks or share a segment with
  other blocks. A cold point read can decode a full block for each leaf.
  Predicate inputs precede output-only columns. Empty selections skip output.
  A safe fetch stops the stream before the next block. If construction exceeds
  one eighth of cache capacity or fails a local resource bound, stream the
  unresolved input under the query budget. Future requests may try again.
- **Dual accounting and coalescing**: Borrowed cache buffers share a global
  query-retention reservation and count against each borrower's logical limit
  until the last consumer drops. Request coalescing deduplicates concurrent
  misses and isolates caller cancellation from in-flight loads.
- **Single-boundary verification**: Origin reads, local disk reads, and upload
  warm-up verify checksums or digests before RAM admission; verified RAM hits
  skip re-hashing. Disk corruption (evicting the entry) or cache backend errors
  fall back to the pinned remote object version.

## Bounded execution and failure boundaries

Static partitions separate query execution and read cache from writes and
maintenance so write bursts cannot starve queries and large scans cannot starve
checkpoints. Slow streaming queries retain pinned snapshot leases until their
cursors drop; write backpressure accounts for those retained bytes without
failing active queries.

The engine bounds planning concurrency and reserves execution memory before
scanning. DataFusion partitions pull file ranges and Tail groups from a shared
queue. The query's partition limit bounds scan concurrency independently of
file count. Scan and primary-key streams use DataFusion cooperative execution.
Tail scans also yield between chunks. Sorts and aggregates spill to bounded
local disk.

Remote reads share a bounded retry budget against pinned object versions.
Unrecoverable read or integrity errors fail the result stream rather than
returning truncated data; completeness is guaranteed only after successful end
of stream. Cancellation stops new work while in-flight reads retain their
reservations and snapshot until completion.
