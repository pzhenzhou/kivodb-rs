# Architecture

This document records KivoDB's design rationale, system boundaries, and
durable invariants. Exact configuration defaults, derivation formulas, and
implementation details live in `src/` and [kivodb.toml](../config/kivodb.toml).

## Product scope and system boundaries

KivoDB is an embedded, schema-first analytical database for mutable records
and events. It runs in the application process.
Records can arrive late, update in place, or be deleted. Aggregates count each
surviving record once, even when an update moves a record to another group.

Agent applications illustrate the workload that guides this design. An agent
can interleave ingestion and partial updates with analytical queries that are
hard to predict. Its next decision can depend on a query over recent records
and `Dynamic` attributes. Other applications can use the same capabilities.

KivoDB shares a constrained host with the application. The design goal is to
sustain useful mixed work at predictable latency within explicit CPU, memory,
disk, and I/O budgets. Leave headroom for the application. Measure this goal
on the target host before making performance claims.

A table schema declares a typed primary key and optional partition and sort
keys. Persisted tables use two value modes: `Dynamic` (schemaless Variant
attributes) or `Nested` (fixed `STRUCT` value), both alongside typed keys and
optional static columns. SQL DDL exposes these as `kv`, `hybrid`, and `nested`.

- **Partitions decoupled from files**: One logical partition can span multiple
  files, and one file can cover multiple partition values. This lets KivoDB
  size immutable columnar files for efficient object-store reads instead of
  creating small per-partition files.
- **Time is optional**: Time clusters data only when declared in table keys;
  queries without time filters still scan the whole table.
- **No append-only shortcut**: Analytical workloads still preserve batch
  atomicity and primary-key deduplication. Public point lookup by primary key
  is optional and is not a high-QPS OLTP target, though internal exact key
  resolution remains required for upsert visibility.
- **Single-writer deployment**: One engine instance exclusively owns its local
  directory and remote namespace. Conditional writes guard against stale
  publishers, while deployment isolation prevents competing engines from
  reclaiming each other's objects.

### Design principles

- Reduce total work over the life of a record. Avoid repeated computation
  and data movement. Use vectorized execution. Prune data only when no
  visible row in it can match the query.
- Isolate foreground and background resources. Use idle capacity for
  background work only while foreground latency stays within its target.
  State the resource and load assumptions under which the design must
  guarantee progress. Reserve enough capacity for required background work
  even during sustained foreground demand.
- Decouple compute from durable object storage. A local write-ahead log
  (WAL) keeps remote round trips out of the common commit path. Permanent
  loss of the local volume can destroy writes that a remote checkpoint
  does not yet cover.

Evaluate total cost across ingestion (`I`), indexing (`Q`), checkpointing
(`C`), queries, compaction, and drain. For the same useful work, measure
foreground tail latency and sustainable capacity. Check whether backlogs
stay bounded and how much KivoDB interferes with the host application.
Treat ideas from other engines, benchmark mixes, and proposed algorithms
as hypotheses to test. They do not define product invariants.

## Authority and ownership

Give each protocol one owner to prevent split-brain decisions and duplicate
retries.

| Decision | Owner | Why |
| --- | --- | --- |
| Table name to history | Catalog | Creating a table assigns a fresh history identity. Reusing a dropped name cannot make an old commit point valid in the new history. |
| Mutation winner | One commit sequence per history | Each atomic batch gets one commit sequence number (CSN). Input order breaks ties within a batch. |
| Authoritative checkpoint | Published table manifest | Uploads finish in any order; one conditional pointer swap publishes a complete generation. |
| Visible rows for SQL | KivoDB | The engine resolves visibility and deletions at one commit point before DataFusion evaluates SQL. |

Table creation prepares a fresh write-ahead log (WAL) and an empty checkpoint
before publishing the name. Table drop seals admission and retires the history,
preventing stale handles from writing into a recreated table with the same name.

## Durability, visibility, and watermarks

A `TableHistory` pairs a table ID with a unique history ID. A `CommitPoint`
pairs that history with an inclusive CSN (`CommitSeq`). Zero denotes the empty
prefix. Compare CSNs only within the same history.

`watermarks()` captures three monotonic commit points together. Each covers
a prefix of complete commits. Their order is always **C ≤ Q ≤ I**.

| Watermark | Guarantee through this CSN |
| --- | --- |
| **I** (committed) | The local WAL durably stores the batch and its original result. The writer publishes both in memory before it acknowledges the batch. |
| **Q** (indexed) | One published index view accounts for every mutation and all older rows they hide. |
| **C** (checkpointed) | Remote manifest covers this CSN and the engine has installed it locally. |

```text
CSNs:        0 ==================== C ==================== Q ============ I
             |<--- Base (<= C) ---->|<-- Indexed Tail ---->|<-- Delta --->|
             |                      |       (C, Q]         |    (Q, I]    |

Storage:     Remote object store    Local WAL + Arrow RAM (uncheckpointed)
             (Vortex + Manifest)    Local bbtree PK directory & read cache

Advancers:   Checkpointer (CAS) -> C   Indexer (atomic) -> Q   Writer -> I

Durability:  Survives local-volume  Survives process crash via WAL replay;
             loss                   lost if local volume is permanently lost

Queries:     |<=========== Indexed mode (pins Q) ==========>|
             |<========== Real-time mode (pins Q + delta through I) =====>|
```

Three independent generations identify changes outside commit order.
`ViewGeneration` advances when the engine publishes a new `ReadView`, including
during indexing. `ManifestGeneration` can advance at the same C during
compaction. `CatalogGeneration` tracks catalog changes such as table creation.

A Put establishes a full row and a Delete clears it. A Patch changes
specified columns of a live row at its existing location. The local WAL
records these sparse effects at I. Immutable column tiles accompany Q and
the real-time extension through I. Checkpoints consolidate changes through
their cut. A manifest can retain a Base file and publish immutable Fixed
and Dynamic column patches at the original ordinals. `Update` replaces
each supplied field, including the complete Dynamic value. `UpdatePaths`
changes named object members of one Dynamic field. The directory binds
each field or member in an 8,192-row Base block to the
original data, a sparse replacement over the original data, or a complete
Fixed block. An object can hold multiple blocks. Published views keep
their object references until the last reader releases them. Installation rebinds
later patches when rows move. Physical compaction at the same C
incorporates persisted patches and remaps later patches.

**Why three watermarks**:
- Separating `I` from `Q` and `C` keeps write latency independent of indexing
  and object-store uploads.
- Separating `Q` from `C` lets queries reuse precomputed visibility over recent
  in-memory mutations without forcing frequent small checkpoints.
- Crash recovery replays local WAL above `C` to restore acknowledged writes;
  permanent local-volume loss can lose writes in `(C, I]`.

### Base + Tail and asynchronous Merge-on-Write

KivoDB organizes each table as an immutable columnar **Base** (`<= C`) paired
with an in-memory **Indexed Tail** (`(C, Q]`) and a short unindexed **Delta**
(`(Q, I]`). Rather than pure Merge-on-Read (MoR) or synchronous Merge-on-Write
(MoW), KivoDB uses **asynchronous Merge-on-Write with bounded delta
resolution**:

- **Why not pure Merge-on-Read**: Pure MoR appends mutations cheaply, but every
  analytical scan must globally hash- or sort-deduplicate primary keys across
  overlapping files.
- **Why not synchronous Merge-on-Write**: Updating deletion bitmaps inside the
  foreground write commit pushes primary-key directory lookups onto `Put`
  latency.
- **KivoDB's hybrid trade-off**: Foreground `Put` advances `I` after local WAL
  durability alone. Background indexing (`Q`) performs in-memory MoW by
  resolving superseded base row positions against the local exact primary-key
  directory, and checkpoints (`C`) persist those positions as per-file deletion
  bitmaps. `Indexed` queries pay zero deduplication cost, while `RealTime`
  queries resolve only the bounded `(Q, I]` delta. Maintaining the local exact
  primary-key directory is therefore mandatory to power MoW deletion bitmaps,
  even though high-QPS public point reads are not a primary goal.

## Storage formats and object lifetime

Arrow holds uncheckpointed in-memory batches; Vortex stores immutable columnar
files on S3-compatible object storage. One manifest binds files, schema, exact
directory artifacts, pruning statistics, deletions, and original results into
one generation. JSON is restricted to small control metadata so pointers stay
inspectable, while records, indexes, selections, Bloom filters, and results use
binary formats. Object references pin immutable version, length, and digest.

A same-`C` publication can change column storage while preserving Base
file identities and row ordinals. This mode carries the exact directory
forward without moving keys or pausing indexing. A physical rewrite
publishes new PK locations with the relocated rows. See the
[exact directory generation contract](write-path.md#exact-directory-generation-coverage).

Queries pin one history, schema, generation, and required memory runs. Later
checkpoints or drops never reclaim objects held by active readers. Garbage
collection requires positive proof that no manifest, pending publication, or
pinned reader references an object; listing remote objects finds candidates but
never proves safety to delete.

## Resource isolation policy

Reads, writes, indexing, checkpoints, and maintenance share host CPU, memory,
and local disk. Foreground reads, writes, and indexing take priority. Advancing
checkpoints take priority over optional compaction.

- **CPU isolation**: Each of the five async runtimes has a bounded blocking
  pool. The OS schedules their workers. SQL scans reserve no CPU for
  checkpoints. On Linux, foreground workers inherit host priority. Checkpoint
  and maintenance workers target nice values of 2 and 10 above the runtime
  coordinator's initial nice value, respectively, capped at 19. This applies
  to async and blocking workers. A worker that already has lower priority
  keeps it. These preferences do not guarantee a CPU share.
- **Memory and local storage**. With `resources.memory_limit`, startup derives
  five memory partitions for maintenance, write buffers, wait queues, query
  execution and the read cache. With `resources.local_disk_space`, paths on
  the same device share a disk budget. The WAL protects its maximum size.
  Checkpoint workers, file writers and recovery have completion reserves.
  Local PK files, projections, spill files and compaction borrow from the
  remainder. The cache returns its space after device shutdown and truncation.
  Component limits still apply. Omitted settings retain subsystem defaults.
- **Cache receives the memory remainder**: Maintenance, write, wait, and query
  execution need bounded ceilings, whereas analytical latency scales directly
  with read-cache residency.
- **Write backpressure and retained-byte accounting**: A process-wide write
  credit pool pairs per-table floors with a shared floating pool, queueing
  overflow in bounded wait memory and triggering urgent checkpoints to reclaim
  credits. Admission tracks retained backing bytes until in-flight buffers and
  cancelled I/O actually finish.

See [write-path.md](write-path.md) for watermark progression and recovery, and
[read-path.md](read-path.md) for visibility, pruning, and caching.
