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

A real-time query resolves its delta in memory using the same winner rule. Each touched key hides older versions in both the base and indexed tail, even if its winning row fails the query predicate. During a base scan, the engine combines persisted deletions, positions hidden by the indexed tail, and rows whose keys the delta supersedes. A candidate file can supply its key columns during the scan. Resolving the delta itself requires no remote lookup. When the delta is empty, the scan needs no extra keys for this check.

For example, a checkpoint contains an event for account A. A later write changes the event to account B. A real-time query filtering for A must return neither version. Filtering the newer row first and then looking for replacements would incorrectly keep the old A row. The engine establishes visibility before evaluating user expressions, aggregates or a row limit. It can then concatenate the visible rows from files and memory without a global deduplication step.

## Prune files and project columns

Pruning skips a file only when the engine can prove that none of its rows can satisfy the predicate. The scan spends more work on a candidate only after cheaper tests leave it eligible.

1. Intersect predicates on the clustering key with file key ranges. Include every overlapping range, including files that share a boundary key.
2. Apply the predicate to resident file statistics. A zone map records typed lower and upper bounds and null counts. These can exclude files on other columns as well. Missing statistics or an unsupported expression leave the candidate eligible.
3. Consult an optional Bloom filter for equality or membership predicates on surviving files. A negative result proves absence. A positive result still requires the scan. An unavailable optional filter leaves the file eligible.
4. Read the required columns and eligible ranges from the remaining files. They include columns needed for visibility and residual predicates as well as the output projection. Filter live in-memory tail rows directly.

The engine evaluates any residual predicate over the visible rows. Physical file counts and extrema can include deleted rows. For an unfiltered indexed view, the engine can report an exact count from the surviving file positions and live tail rows. A real-time delta that can hide base rows makes a physical count only an upper bound until those positions are known.

### Dynamic fields

A Dynamic field carries a logical Variant value. SQL NULL, an explicit Variant null and a missing object path have distinct meanings. Raw Variant bytes cannot define equality or order because equal values can have different encodings. SQL uses typed extraction for comparisons, grouping and sorting.

Each checkpoint file can store frequent scalar paths in separate typed columns and keep other values in residual data. This choice happens during file construction, so ingestion pays no path-selection cost. A query on one path can read its typed column alone when coverage is complete. Mixed types require the residual values. Pruning a path requires compatible types and complete statistics for that file. Whole-value reads reconstruct the original value, including empty containers.

## Accelerate complete primary-key predicates

Equality on every primary-key component, or a list of complete keys, permits exact lookup. Probe the real-time delta, then the indexed tail, then the base directory. A winning delete stops the search. A directory miss proves absence only when the directory covers all relevant files. Otherwise the reader must check the uncovered files. A failed lookup remains an error.

The base directory maps each typed key to an immutable file and row position. It uses disjoint key-range shards on local SSD and a bounded number of recent in-memory layers. This supports batched lookups without a remote probe per file or a memory entry for every stored row. Shard rewrites touch affected ranges. The remote checkpoint carries the shards and subsequent changes needed to reconstruct the directory.

Group matching positions by file and fetch the columns required by the query. Apply the same visibility and residual predicates as a scan. A partial key can still narrow a range, but it cannot establish an exact match. Compaction publishes relocated positions in the same generation as their files, so pinned readers always use matching positions.

## Cache immutable reads

The cache stores compressed Vortex segments by immutable file identity and segment number. A narrow projection can reuse one column without fetching the whole file. Repeated reads can also reuse footers, deletion pages and Bloom filters. Footers stay in memory. Segment data can use both memory and local disk. The operating system caches mapped directory shards.

The cache accounts for bytes. Its S3-FIFO eviction policy admits new entries to a small queue so a large one-pass scan has limited impact on repeatedly used data. Concurrent misses for the same key share one fetch. Each waiter can cancel independently. Eviction frees cache capacity, while active readers retain their buffers until release.

On a cache miss or disk-cache failure, the reader fetches the pinned object version. It checks segment CRC32C checksums or whole-object SHA-256 digests before admitting the corresponding bytes. Cache entries confer no right to retain or delete a remote object. Snapshot ownership provides that protection.

## Bound execution and failure

Query execution (`M_query`) and the read cache (`M_cache`) occupy separate static memory partitions from writes (`M_write`) and maintenance (`M_maint`). A sustained write burst cannot starve query memory, and a large scan cannot consume maintenance memory needed by checkpoints. When a slow streaming query holds an older snapshot across checkpoints, its pinned view retains its memory leases until the cursor drops; write backpressure accounts for those retained bytes without forcing query out-of-memory failures.

The engine bounds requests waiting for planning and reserves execution memory before starting a scan. Workers take file ranges and groups of tail rows from a shared queue. This balances uneven files while keeping concurrency independent of the file count. Sorts and aggregates can spill to bounded local disk. If work cannot fit, the query returns a resource error.

Remote reads share a retry budget and keep the same object version across attempts. Transient failures have an attempt limit and a deadline. If a required object remains unreadable or its integrity check fails again, the result stream reports the failure. A caller can rely on completeness only after successful end of stream. Cancellation stops new work. In-flight reads retain their reservations and snapshot until they finish.
