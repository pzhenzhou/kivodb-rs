# Read path

A query reads one table history at one revision. Every reference to that table, including a subquery, shares the same snapshot. KivoDB constructs the visible rows. DataFusion evaluates SQL over those rows. Vortex projects columns and skips ranges within immutable files.

## Choose the visibility boundary

The **base** consists of checkpoint files through C. The **indexed tail** holds in-memory mutations after C through Q. The **delta** holds ingested mutations after Q through I. The [architecture](architecture.md) defines the guarantees at each watermark.

| Mode | Snapshot | Trade-off |
| --- | --- | --- |
| Real-time (default) | Capture the indexed view and its entire delta together. Read through the captured I. | A query started after write acknowledgment can see that write. The query pays the cost of resolving any delta. |
| Indexed | Pin the published view at Q. Mutations above Q cannot add rows or hide earlier rows. | The query uses precomputed visibility. A caller that needs a particular revision first waits for Q to cover it. |

Snapshot capture uses local published state. It pins the schema, manifest, index and in-memory rows together, then releases the publication lock. Decoding and object reads can take place later while indexing and checkpoint publication continue. The WAL is for recovery. Queries read recent rows from memory.

## Apply primary-key updates before SQL

Each primary key contributes at most one row. The latest visible mutation wins by revision, with input order as the tie-breaker. A winning delete contributes no row. The indexed tail already identifies live rows and the checkpoint positions it supersedes.

A real-time query resolves its delta in memory using the same winner rule. Each touched key hides older versions in both the base and indexed tail, even if its winning row fails the query predicate. When the local exact primary-key directory covers the base files, delta resolution resolves superseded base file positions locally in batches and attaches exact hidden row ordinals to each affected file without scanning base primary-key columns or performing remote lookups. Scanning a file's primary-key columns is only the fallback when uncovered files exist. When the delta is empty, no extra resolution runs.

Concurrent real-time queries and mutation lookups on the same table share a singleflight incremental resolution chain. Requests pinned to the same `(Q, I]` reuse the active resolved delta directly, and requests at a newer I extend incrementally from the previous resolved revision instead of rebuilding from Q. The coordinator holds only a weak reference so active snapshots own the memory and idle tables retain zero snapshots or reader leases. Immediately after delta resolution finishes and releases its temporary build workspace, the query shrinks its delta memory reservation to the actual retained delta bytes and wakes queued waiters.

For example, a checkpoint contains an event for account A. A later write changes the event to account B. A real-time query filtering for A must return neither version. Filtering the newer row first and then looking for replacements would incorrectly keep the old A row. The engine establishes visibility before evaluating user expressions, aggregates or a row limit. It can then concatenate the visible rows from files and memory without a global deduplication step.

## Prune files and project columns

Pruning skips a file only when the engine can prove that none of its rows can satisfy the predicate. The scan spends more work on a candidate only after cheaper tests leave it eligible.

1. Intersect predicates on the clustering key with file key ranges. Include every overlapping range, including files that share a boundary key.
2. Apply the predicate to resident file statistics. A zone map records typed lower and upper bounds and null counts. These can exclude files on other columns as well. Missing statistics or an unsupported expression leave the candidate eligible.
3. Consult an optional Bloom filter for equality or membership predicates on surviving files. A negative result proves absence. A positive result still requires the scan. An unavailable optional filter leaves the file eligible.
4. Read the required columns and eligible ranges from the remaining files. They include columns needed for visibility and residual predicates as well as the output projection. For the in-memory tail `(C, Q]`, compact consecutive revisions into immutable sealed blocks and cache extracted typed `Dynamic` virtual columns on demand inside the shared Arrow cache so repeated queries avoid re-extracting the same hot micro-batches.

The engine evaluates any residual predicate over the visible rows. Physical file counts and extrema can include deleted rows. For an unfiltered indexed view, the engine can report an exact count from the surviving file positions and live tail rows. A real-time delta that can hide base rows makes a physical count only an upper bound until those positions are known.

### Dynamic fields

A Dynamic field carries a logical Variant value. SQL NULL, an explicit Variant null and a missing object path have distinct meanings. Raw Variant bytes cannot define equality or order because equal values can have different encodings. SQL uses typed extraction for comparisons, grouping and sorting.

Each checkpoint file can store frequent scalar paths in separate typed columns and keep other values in residual data. This choice happens during file construction, so ingestion pays no path-selection cost. A query on one path can read its typed column alone when coverage is complete. Mixed types require the residual values. Pruning a path requires compatible types and complete statistics for that file. Whole-value reads reconstruct the original value, including empty containers.

## Accelerate complete primary-key predicates

Equality on every primary-key component, or a list of complete keys, permits exact lookup. Probe the real-time delta, then the indexed tail, then the base directory. A winning delete stops the search. A directory miss proves absence only when the directory covers all relevant files. Otherwise the reader must check the uncovered files. A failed lookup remains an error.

The base directory maps each typed key to an immutable file and row position. It uses disjoint key-range shards on local SSD and a bounded number of recent in-memory layers. This supports batched lookups without a remote probe per file or a memory entry for every stored row. Shard rewrites touch affected ranges. The remote checkpoint carries the shards and subsequent changes needed to reconstruct the directory.

Group matching positions by file and fetch the columns required by the query. Apply the same visibility and residual predicates as a scan. A partial key can still narrow a range, but it cannot establish an exact match. Compaction publishes relocated positions in the same generation as their files, so pinned readers always use matching positions.

## Cache immutable reads

RAM holds immutable Arrow column blocks and decoded read metadata under one `M_cache` budget. Each base block covers at most 8,192 physical rows and also has a byte bound. Its key binds the immutable object digest and length, schema identity, stable field, typed path and block ordinal. Slots cover declared scalar and composite columns, canonical whole Variant values, and typed Dynamic paths. Complete shredded paths read their typed leaf. Partial and unshredded paths preserve the ordinary extraction semantics. A resident whole Variant can supply a missing typed path without another storage read. Immutable sealed Tail fields share the same cache budget.

Snapshot visibility stays separate from cached physical rows. A 65,536-row deletion page spans eight Arrow blocks. The resident scan builds a block-local visibility bitmap of at most 1 KiB from persistent deletions, indexed overlays and real-time covered positions. This path does not build a file-wide vector of row ordinals. Updates and deletes never modify cached column data.

The first eligible scan keeps ordinary Vortex predicate pushdown. A repeated scan can admit complete blocks. Concurrent fills share per-key flights, and owners publish complete blocks before joining other fills. Safe `IN`, `LIKE` and comparison predicates can use resident blocks. Unsupported or strict fallible predicates retain the ordinary route and SQL residual evaluation. Sparse cold primary-key lookups use direct row selection without speculative block fills. Fully resident primary-key groups need no Vortex open. A scan with a pushed row limit does not trigger a speculative fill.

String slots use Arrow `Utf8View` internally. Scan filters and row selection use these views. Sparse results detach when their backing capacity is disproportionate to their live payload. SQL and parameters bind against the canonical catalog schema first. A positive whitelist of resolved operators and function implementations permits view propagation through proven filters, projections, grouping and sorting. Direct scan-to-sort plans keep canonical scan output because view input headroom is not proven under small query budgets. For aggregate-to-sort plans, a canonical string projection before sorting prevents small aggregate batches from retaining large view arenas in the sort reservation. Lower scans, filters and aggregates can still use views. Type observers, `EXPLAIN`, `UNION`, casts, strict Variant extraction and unproved functions use the canonical scan route. The producing query restores canonical output types, names, nullability and metadata before sending a batch to the cursor. Conversion owns a query-memory reservation until the result buffers are released. SQL that explicitly requests `Utf8View` keeps that output type.

The cache uses byte-weighted S3-FIFO eviction with a small probation queue, a protected queue and bounded ghost history. Retirement removes stale source entries. Each unique physical backing allocation has one `M_cache` lease. Active queries also count retained buffers against their per-query logical bound, without charging the same physical bytes again to the global query pool. Eviction unlinks an entry; its physical capacity becomes available only after the last backing owner drops. Escaped Arrow slices retain their lease.

Compressed Vortex segments and raw objects use a non-promoting local disk tier. Foyer storage writes and loads do not create resident compressed-data entries. The engine reserves bounded disk buffers and index space inside `M_cache`; disk-disabled mode reserves no disk staging. Confirmed uploads can warm this disk tier within the upload deadline. Footers, decoded Bloom filters and deletion metadata remain in the shared RAM budget. The operating system separately caches mapped directory shards.

The engine verifies integrity at each untrusted boundary. Origin reads, disk reads and upload warm-up verify segment CRC32C or whole-object SHA-256 before use. Verified Arrow hits need no repeated payload checksum or decode. Disk corruption or a cache backend error evicts the entry and retries the pinned origin version. A cache entry does not retain a remote object on its own. Snapshot ownership provides that protection.

## Bound execution and failure

Query execution (`M_query`) and the read cache (`M_cache`) occupy separate static memory partitions from writes (`M_write`) and maintenance (`M_maint`). A sustained write burst cannot starve query memory, and a large scan cannot consume maintenance memory needed by checkpoints. When a slow streaming query holds an older snapshot across checkpoints, its pinned view retains its memory leases until the cursor drops; write backpressure accounts for those retained bytes without forcing query out-of-memory failures.

The engine bounds requests waiting for planning and reserves execution memory before starting a scan. Workers take file ranges and groups of tail rows from a shared queue, balancing uneven files while keeping concurrency independent of the file count. A poll-level Least-Attained-Service (LAS) CPU scheduler prioritizes queries with the lowest accumulated service time so short point lookups and narrow filters do not queue behind long analytical scans. Sorts and aggregates can spill to bounded local disk. If work cannot fit, the query returns a resource error.

Remote reads share a retry budget and keep the same object version across attempts. Transient failures have an attempt limit and a deadline. If a required object remains unreadable or its integrity check fails again, the result stream reports the failure. A caller can rely on completeness only after successful end of stream. Cancellation stops new work. In-flight reads retain their reservations and snapshot until they finish.
