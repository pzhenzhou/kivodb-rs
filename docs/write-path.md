# Write path, WAL and checkpoints

The [architecture](architecture.md) defines the ingested (I), indexed (Q) and checkpointed (C) watermarks. All three belong to one table history. The write path advances each watermark at the point where the engine can guarantee its meaning.

## One decision per batch

The writer validates every input row against the table schema, including rows that a later mutation will replace. It reserves space for preparation, the write-ahead log (WAL) and the retained batch. Independent batches can prepare concurrently. One commit owner decides their order within a history. For an `Update` or `Delete` that needs existing rows, the engine prefetches matching rows concurrently outside the serial commit loop through the committed prefix up to I, waiting in FIFO order on query memory (`M_query`) when memory is momentarily tight. When the prepared mutation reaches the commit owner, it revalidates only the concurrent interval committed since prefetch and re-runs the lookup only if an overlapping primary key changed.

Write requests (`Put`, `Update` and `Delete`) carry an optional `timeout` that defaults to `write.admission_timeout`. Asynchronous submission (`submit_*`) waits in the bounded write-credit queue when the process-wide write buffer is full. While waiting, the engine requests an urgent checkpoint on the table holding the largest floating credit share and wakes waiting tables in round-robin order as checkpoints release memory. If the deadline expires or the wait queue is full, submission returns `EngineError::AdmissionTimeout` or a resource exhaustion error before appending to the WAL or assigning a revision. Non-blocking callers can use `try_submit_*` to reject immediately instead of waiting.

An upsert replaces the entire row with the same primary key. A partial update preserves omitted columns and replaces each supplied non-key column, including an explicit SQL NULL. A delete removes the matching row. Updates and deletes skip absent keys. Within one batch, later occurrences of a key take precedence. A successful request that matches no keys still has a revision and an original result.

The WAL records the decided effects and original result together. Recovery can therefore reproduce a partial update without looking up old values again. Grouping several batches for one disk synchronization amortizes its cost. Each batch keeps its revision, input order and result. The writer publishes I only after durable append and complete ingestion. It acknowledges the batch at that point.

The same atomicity rule governs SQL ingestion. One INSERT statement maps to one ordered batch. All input must fit and pass validation before submission. If a later row fails, earlier rows from the statement cannot become visible.

Admission transfers completion responsibility to the engine. A caller that stops waiting can resolve the original operation by identity. Submitting the same data again requests another mutation. If the engine cannot determine the outcome of a WAL write, it stops advancing that history until recovery establishes the durable sequence.

## Publish an indexed prefix

The indexer takes a consecutive interval above Q. For each typed primary key it selects the last mutation by revision and then by position within the batch. It removes superseded in-memory rows from the live selection. For keys that replace a checkpointed row, it resolves the old file and row position in batches against the exact primary-key directory and records that position as hidden. Deletion-page verification during this lookup reuses the shared read cache and runs cold origin misses with bounded concurrency on the index object client so remote I/O does not stall Q. A delete can hide an old row without supplying a new one.

The indexer publishes the new keys, live rows and hidden positions together. Publishing the replacement before hiding its predecessor would let a scan count both. Publishing only the deletion would temporarily lose the record. Readers keep their previous complete view while the indexer builds the next one.

## Build a checkpoint

The indexer records bounded incremental checkpoint anchors whenever accumulated indexed bytes or rows cross `checkpoint.batch_bytes` or `checkpoint.batch_rows`. A single checkpoint round freezes one bounded anchor prefix so checkpoint memory, sort space and temporary disk stay independent of total uncheckpointed write backlog.

1. Pin the installed manifest and select the oldest bounded anchor target revision T with C < T ≤ Q. Later writes cannot change this input.
2. Resolve primary-key winners through T before sorting the surviving new rows by the declared clustering order. Sorting first could change the winner for a repeated key.
3. Write the new columnar files. Assign row positions in their final file order. Carry forward untouched files and record deletions against their original file identities.
4. Stream primary-key directory changes through a bounded external sorted run to update the exact primary-key directory, pruning statistics and original operation-result coverage. Even a revision with no surviving rows needs its result after WAL reclamation.
5. Upload encoded files with bounded concurrency (`checkpoint.upload_concurrency`), streaming immutable memory-mapped primary-key shards directly without a second temporary copy or double hashing. Delete each local temporary file as soon as object storage confirms it, and freeze one manifest with the complete set of references and one publication identity. Reserve encoding memory, temporary disk and upload capacity before producing the corresponding output. A build that exceeds its budget leaves the installed generation intact.

Before replacing the current manifest pointer, the engine prepares the surviving indexed tail above T by filtering and rebasing only the entries with revision greater than T instead of rebuilding from raw batches. If uncheckpointed revisions remain after local installation, the maintenance lane schedules the next incremental round immediately.

An incremental checkpoint reuses unaffected data files. Compaction handles larger rewrites independently. Compaction can publish a new generation at the same C because it changes physical positions while preserving the logical rows. It publishes relocated key entries and deletion information with the replacement files. A row position has meaning only in its own file.

## Publish, confirm and install

The publisher uploads immutable objects and conditionally replaces the table's current manifest pointer against the pinned parent. This compare-and-swap prevents an old publisher from overwriting a newer generation. Before that change, the engine prepares the replacement base and the indexed rows above T so that local installation preserves one continuous view.

| Outcome | Action |
| --- | --- |
| The store confirms the change, or the pointer identifies the exact proposal | Install the matching base, index and surviving tail together. Advance C to T. |
| The store definitively rejects the first attempt | Keep the installed generation. Resolve a stale parent before preparing another publication. |
| The response is lost and the outcome is unknown | Retain the original proposal, objects and publication identity. Read the pointer to confirm, or conditionally fence the original parent so the delayed write can no longer succeed. |

Reading the old pointer once cannot settle an unknown outcome. The original request can still arrive after the read. A replacement proposal or early cleanup could then leave the published manifest pointing at missing objects.

## Recover and reclaim

Startup fences prior publishers and reads the catalog and table pointers. It verifies the selected manifest, schema, exact-key coverage and original results before making the history available. It then replays the consecutive WAL suffix above the checkpoint into private state. A gap, corrupt object or missing active history fails recovery. Only complete recovery opens admission.

A crash before remote publication leaves the previous checkpoint authoritative. A crash after remote publication uses the new checkpoint, even if the previous process never installed it locally. During normal operation, WAL reclamation requires confirmed local installation and release by required WAL consumers. Remote object reclamation separately accounts for current manifests, pending publications and pinned readers. These separate rules keep an old query readable while the writer releases log space.
