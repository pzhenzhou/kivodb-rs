# Write-side index publication

Scope: This document describes the current full-checkpoint implementation.
For the new format, use the [protocol baseline](index-protocol-baseline.md)
and [index refactor](index-structure-decision.md). Existing behavior is not
proof that the replacement format or its readers are implemented.

The Engine publishes immutable indexes and ReadViews at Q. Native Put still
completes after durable WAL and I. [Checkpoint installation](checkpoint-publication.md)
advances C independently. This implementation
provides relation ownership and version screening. It does not execute queries.

## Scheduler and ownership

Each live or draining table owns one index slot and one checkpoint phase slot.
The lifecycle holds a `wal.max_open_logs` permit for each table. It releases that
owner only after Close joins its work. Thus the ready queue has at most one
entry per admitted history. Checkpoint turns use their own bounded lane and
explicit maintenance requests. A publication pause invalidates old index epochs
and prevents Q from advancing until resolution.

An I publication requests indexing after it releases the publication lock.
Activation also requests indexing. Notifications coalesce while a table is
queued or running. At most `write.index_workers` workers execute turns. A worker
moves an unfinished table to the back of the queue after one turn. Different
histories can run concurrently. One history has only one index owner.

The scheduler reserves a worker before it spawns blocking CPU work. A worker
awaits the actual blocking task, including panic completion. It then publishes
or records an index failure. The service owns this task independently of Put,
barrier, and Close observers. Close stops new turns, wakes uncovered waiters,
and waits for queued or entered work to finish. Existing ReadViews remain valid.

Queue state precedes publication state in the scheduler lock order. I producers
release publication before requesting a slot. The worker checks remaining debt
and clears or requeues its slot under the queue lock. This prevents a notification
from being lost between the last debt check and the transition to Idle.

## Complete private generations

The builder clones persistent imbl roots. It consumes complete consecutive raw
records from a fixed captured interval. Each Put row is interpreted by KeyCodec.
The PK locator compares the complete `(revision, mutation_ordinal)` stamp.
It removes old secondary memberships before it inserts new memberships.
Tombstones remain in the locator. All WAL rows and original operation results
remain unchanged.

Named indexes order by `(tuple, full PK)`. Identical ordered field paths share
one physical root. Each catalog KeyID retains its mapping. Internal KeyID 0
selects the timeline. The codec supplies its partition, sort, and PK tuple.
A field dictionary exists independently of composite-prefix order. Equal values
retain every surviving PK membership.

Memory postings use `(RunId, raw revision, page number)` within a history-bound root.
A memory reference uses `(RunId, raw revision, payload row)`. Each raw run has a
fresh UUID identity. WAL recovery allocates new memory identities. Screening
cannot accept a location from another run with the same revision and row.
These identities are not persisted file references. Page numbers are u64 and offsets are restricted to 0..65536.
A dirty-page cache copies each affected page once per turn. The builder installs
immutable pages only after all selected revisions succeed. Empty membership
pages and dictionary values are removed. Roaring supplies its adaptive in-memory
containers. Portable payload decoding retains the existing header, allocation,
cardinality, trailing-byte, and final-page checks. Array/range artifact selection
belongs to the later persistent-index format work.

The current TableDef requires a partition key to be a PK subset. A fixed full PK
therefore cannot change partition. Tests change named values and sort values
under the same PK. They also cover an absent partition. This restriction takes
precedence over conceptual partition-changing examples in the index design.

## Budgets and publication

| Setting | Default | Meaning |
| --- | --- | --- |
| `write.index_workers` | 1 | Maximum concurrent index turns. |
| `write.index_workspace_bytes` | 64 MiB | Per-worker logical workspace ceiling. |
| `write.index_max_revisions` | 64 | Maximum complete records per turn. |
| `write.index_max_input_bytes` | 4 MiB | Soft input-byte ceiling per turn. |
| `write.index_cpu_budget` | 5 ms | Soft elapsed build-time ceiling per turn. |

The previous 64 KiB workspace default was a preparation-stage placeholder.
The new default fits the existing 320 MiB maintenance reservation together with
the default 256 MiB checkpoint reservation. Configuration validates the aggregate
reservation before runtime construction.

The builder charges estimated resident roots, raw input, new versions, key bytes,
and changed pages. Aggregate row-key bytes are limited before tuple growth.
A turn checks count, bytes, and elapsed time at complete-revision boundaries.
The first valid record can exceed the soft byte or time ceiling. It cannot exceed
the logical workspace ceiling. Cancellation is checked every 256 mutations.
A failure drops all private changes. It does not repeatedly retry an impossible
record or publish part of a Put.

These estimates are project accounting units. They are not exact allocator or
RSS bounds. Old ReadViews retain shared nodes and Arrow buffers. Their additional
retention is not an admission credit system. Complete process memory limits,
checkpoint reclamation, and retirement remain later work.

A build captures history, exact schema, manifest object identity, starting Q,
root epoch, and I. C is zero in this runtime. New I cannot enlarge the capture.
Publication requires all captured identities to match and
`old Q < completed target <= captured I <= current I`. It replaces all index
roots, the exact visible tail interval, and Q under the same lock as I.
Old owners are released outside this lock; large replaced roots are released on
the blocking lane.

Schema records for the current immutable definition and result-only records
advance Q without inventing row mutations. Schema evolution remains unsupported
by the Catalog/Put runtime. No write schema from a later I is attached to an older
ReadView. A stale base or epoch discards private output and schedules a new turn.
A codec, resource, or task failure records index health and blocks new table
admission. Already accepted writes retain their completion responsibility at I.

## Observation and recovery

`WriteTable::read_view` captures schema, history, the confirmed C=0 manifest,
index roots, and a `(0,Q]` tail pin coherently. `contains_tail` checks the full
stamp and memory location. `screens_base` reports any newer tail locator entry,
including a tombstone. Both methods use the pinned generation only. Raw rows in
`(Q,I]` cannot change their answers. The underlying persistent run root can retain
additional nodes, but enumeration is restricted to the declared pin interval.

`await_queryable` subscribes before checking the predicate. It wakes all covered
waiters after publication. Caller cancellation releases only that observation.
Already covered barriers succeed after index failure or Close. Uncovered barriers
report the corresponding failure or Close. Write-service failure also wakes them.

C=0 startup validates and replays the existing WAL privately before activation.
Activation schedules that fixed ingested history through the same Q builder.
The real Rust S3/Catalog fixture verifies original results, duplicate-PK winners,
and the pinned manifest across Close and reopen. Nonzero checkpoints, persisted
index restoration, checkpoint installation, and DROP remain separate gates.

## Measurements and optimization policy

`index_sample` reports notifications, publications, stale builds, completed
revisions, mutations, logical input bytes, build elapsed time, blocking dispatch
delay, publication duration, microbatch size, soft overruns, and current debt.
Debt includes logical bytes and the oldest unindexed ingestion age. Build time
includes final field-page installation. It is elapsed time, not OS thread CPU
accounting. Publication duration includes lock acquisition and the root swap.

The builder validates every mutation of a complete revision. It applies the
last mutation for each primary key to the private index roots. Strictly
increasing keys use the sequential loop directly. Other key orders use a
temporary map of final input ordinals. The WAL retains every mutation in its
original order. Each winning entry carries its original ordinal and row
location. A reader can pin the earlier generation throughout publication.

Admission accounts for encoded input keys and preparation workspace for all
rows. It bounds persistent tree edits by the count of distinct primary keys.
For unordered input the estimator limits its temporary key set to a 64 KiB
budget. If the set fills, the number of adjacent key runs provides a safe upper
bound. Replay uses the same estimator. The sequential builder remains available
as a test oracle for identical raw revisions.
