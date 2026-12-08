# Architecture

## Product scope

KivoDB embeds in an application that analyzes mutable records. A typical query filters events by a time range and groups them by a field such as account or region. An event can arrive late, change, or be deleted. An aggregate must count each surviving record once, even when an update moves the record into a different group.

The table schema declares the primary key that identifies a record, plus optional partition and sort keys that cluster records for scans. Each table selects one of three data models (`kv`, `hybrid`, or `nested`): typed key columns paired with a schemaless `Dynamic` value column, typed keys plus static columns plus a `Dynamic` column, or typed keys plus a fixed `STRUCT` value column. A logical partition can span files, and a file can cover multiple partition values. This lets the engine size files for columnar reads. Time participates in the layout when the application declares it. Queries that omit a time condition still cover the whole table.

## Authority and ownership

| Decision | Owner | Reason |
| --- | --- | --- |
| Which table a name denotes | Catalog | Creating a table assigns a fresh history identity. Reusing a name after a drop cannot make an old revision valid in the new history. |
| Which mutation wins | One commit sequence per table history | Each atomic batch receives a revision. Input order breaks ties within a revision. |
| Which files form a checkpoint | The table's published manifest | Uploads can complete in any order. Only one conditional change to the table's current pointer makes a complete set authoritative. |
| Which rows SQL can observe | KivoDB | The engine knows the data and deletion information for the selected revision. DataFusion can then plan and evaluate SQL over that relation. |

The deployment gives one engine exclusive ownership of its local store and remote namespace. Conditional writes protect publication against a stale parent or a delayed request. The deployment must also exclude competing engines that could reclaim each other's objects.

Creating a table prepares a fresh WAL and an empty checkpoint before the catalog publishes the name. Dropping a table closes admission and retires its history. These operations keep a caller that holds an old table handle from writing into a newly created table with the same name.

## Durability and visibility

Each history has three watermarks. Each watermark covers consecutive whole revisions.

| Watermark | Guarantee |
| --- | --- |
| **I**, ingested | The local write-ahead log (WAL) holds the decided batch and its result. Ingestion has published the complete batch in memory. Acknowledgment can return. |
| **Q**, indexed | A single published index view accounts for every mutation through this revision, including the older rows those mutations hide. |
| **C**, checkpointed | The remote manifest covers this revision and the engine has installed that manifest locally. |

The order is **C ≤ Q ≤ I**. It lets a write finish without waiting for index construction or object storage. A real-time query can include the in-memory interval above Q. An indexed query can avoid the cost of resolving that interval. If the process fails, the checkpoint and intact local WAL together recover acknowledged writes. Permanent loss of the local volume can lose writes beyond the published remote checkpoint.

## Storage and lifetime

Arrow holds typed batches for recent writes. Vortex stores immutable columnar files on S3-compatible object storage. A manifest binds files, schema, index data, deletions and operation results to the same generation. Control metadata can use JSON. Records, indexes, row selections and original results use binary formats. Object references pin an immutable version, its length and its digest.

A query pins one history, schema and generation plus the recent rows it needs. A new checkpoint or a table drop can change what later callers open. Existing readers keep the earlier objects until their work finishes. Garbage collection needs proof that an object has no remaining owner, including a pinned reader or a publication with an uncertain outcome. An object listing alone cannot supply that proof.

## Resource policy

Reads, writes and maintenance share the host's CPU, memory, disk and object-store bandwidth. Indexing needs capacity to advance Q. Checkpoints need capacity to advance C and release old WAL and memory. The engine isolates CPU across five dedicated runtimes (`read`, `write`, `index`, `checkpoint` and `maintenance`), bounds each runtime's blocking pool, and lowers OS scheduling priority for background checkpoint, maintenance and index threads on Linux so foreground queries retain CPU priority. The engine also reserves memory and disk capacity for indexing and checkpoints even during a large scan or compaction.

Operators configure two primary capacity knobs: `resources.memory_limit` and `resources.local_disk_space`. When omitted, the engine detects container or host memory and budgets 75% of it (minimum 512 MiB, fallback 4 GiB if detection is unavailable), and defaults local disk space to 32 GiB (minimum 2 GiB). From these two limits, the engine derives five static memory partitions and five local disk partitions at startup:

- **Maintenance (`M_maint`)**: Fixed floor for checkpoint encoding, sorting, uploads, compaction and garbage collection. Reads and writes cannot borrow from this partition.
- **Write buffer (`M_write`)**: Retained raw batches, indexed tail snapshots and in-memory primary-key directory layers.
- **Wait queue (`W_wait`)**: Bounded memory for pending write batches waiting under backpressure.
- **Query execution (`M_query`)**: Memory reserved for SQL planning, scanning, hashing and sorting. One shared retention reservation also covers each cache backing borrowed by queries. Each borrower counts that backing once against its per-query logical bound.
- **Read cache (`M_cache`)**: One foyer HybridCache for immutable Arrow columns, sealed Tail blocks, decoded metadata, and verified compressed bytes. This partition bounds indexed resident weight plus backend index and transient memory. Foyer owns S3-FIFO eviction and WriteOnEviction disk spill. Only compressed bytes can spill. Query retention leases keep borrowed allocations alive after eviction. Immutable obsolete entries leave through normal eviction; cache occupancy does not control snapshot lifetime or remote-object garbage collection.

The managed default assigns the remaining memory to the read cache after bounding the other owners. Let L be `resources.memory_limit`. Let M0 be `max(L / 10, 128 MiB)`. The original write, waiting-write and query shares W0, J0 and Q0 divide L minus M0 in proportions 30/90, 5/90 and 35/90, with floors of 64, 16 and 64 MiB. The engine computes integer bytes and applies these caps:

| Owner | Default capacity |
| --- | --- |
| Maintenance | `min(M0, 1 GiB)` |
| Write | `min(W0, 1280 MiB, 64 MiB + L / 9)` |
| Waiting writes | `min(J0, 128 MiB, 16 MiB + L / 128)` |
| Query | `min(Q0, max(192 MiB, L / 4), 3 GiB)` |
| Cache | L minus the effective capacities of the other owners |

The default per-query maximum is half the effective query capacity, with a 16 MiB floor. A 12 GiB managed limit gives queries 3,072 MiB and the cache 6,800 MiB. A 64 GiB limit gives the cache 60,032 MiB. Explicit leaf overrides take precedence. The cache receives the remainder only when its capacity is not explicit. Startup rejects `query.cache.memory_bytes` below 32 MiB, including zero, in standalone and managed configurations with or without local disk caching. Validation never rounds an invalid explicit cache capacity up.

Detailed subsystem settings remain optional overrides. Validation rejects overrides whose combined demand exceeds the configured memory or local disk limit. `Database::capacity_profile()` reports the derived partition sizes and effective concurrency bounds.

Within `M_write`, a process-wide credit pool manages write backpressure. Each active table receives an exclusive credit floor and borrows extra capacity from a shared floating pool. Released credits return to the floating pool first. When a table cannot fit a write batch, the engine triggers an urgent checkpoint on the table holding the most floating credits and queues the request within `W_wait` until credits are released or the write's admission timeout expires.

Admission accounts for retained bytes as well as task count. A small slice can keep a large buffer alive. A cancelled request can leave I/O in flight. In both cases, the work that holds the resource keeps its reservation until release. Budgets guide admission and leave headroom for dependency allocations and the operating system.

The [write path](write-path.md) defines how these watermarks advance. The [read path](read-path.md) defines the relation visible at each query boundary.
