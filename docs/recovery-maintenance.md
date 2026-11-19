# Recovery and automatic maintenance

## Analytics database startup

`Database::initialize` and `Database::open` require a `DataObjects` backend
that declares support for pinned Range reads. Both entry points check this
capability before creating a WAL, writing remote state, or fencing a history.
The database constructs the role-specific clients once. It installs checkpoint,
exact PK, operation result and compaction readers while the table is private.
The first compaction request loads its file catalog for the pinned generation.
A table can start with compaction disabled and enable it later.

For an existing table, startup fences its CURRENT pointer. Startup verifies
the selected manifest before it follows any reference. It authenticates the
schema, directory roots, zonemap shards and exact PK baseline. It checks that
every live file ordinal has one exact PK entry. Cold startup reads metadata
and required PK objects. It can leave business data files unopened.
The writer replays the local write-ahead log (WAL) after the checkpoint.
Catalog activates the table after the WAL confirms complete replay.

`initialize_metadata_only` and `open_metadata_only` support metadata backends.
A nonempty analytics checkpoint requires recovery readers. The
`*_with_analytics_recovery` entry points accept an explicit recovery source
for custom integrations. The following sections describe the full-checkpoint
protocol. The [analytics protocol](index-protocol-baseline.md) specifies the
current index format.

## Private recovery and activation

Startup fences Catalog and each active table CURRENT. It loads the exact manifest
and every required object through pinned identities. It checks lengths, digests,
physical schemas, full VersionStamp values, indexes, postings, and result coverage.
A missing active manifest or WAL is an error. Uploaded or LocalReady objects do
not define a recovery baseline.

The private RunStore first restores complete original operation IDs, digests, and
results from the checkpoint. It starts at I = Q = C with empty tail index roots.
The WAL baseline contains C, the manifest generation, and the supported schema.
The reader delivers only `(C,L]`, in order. Engine validates each delivered record
and appends it without executing Put or selecting PK winners again. Duplicate
operation IDs across the base and tail are corruption. Empty and result-only
checkpoints use the same path.

WAL checks `reclaimed_through <= C <= last_revision`. If all entries are compacted,
`first_index` and `last_index` must both be absent and the durable boundaries must
agree. An empty backend index is not a new history. A successful EOF does not
permit writes. Engine calls `finish_recovery` only after complete private replay.
All required histories finish before Catalog activation opens admission.

A crash after remote CAS uses the new remote baseline even if local installation
did not run. A crash before CAS uses the old baseline. Startup fencing excludes a
delayed old conditional write. Private replay or confirmation failure returns no
service handle. Restart always reconstructs state from authority and durable WAL.

## Building after reclaim

A checkpoint pins its resident base and complete `(C,T]` tail. The builder copies
base results and appends every tail result or schema position. It seeds PK winners
from the base and compares each tail mutation by full VersionStamp. Only then does
it sort surviving rows and assign new file ordinals. Tombstones remove earlier
base winners. Complete original results survive even when no data row survives.

This is a bounded full rewrite. Base size and complete result history both grow
its cost. Fixed-input capacity failures stop new admission. The implementation
does not expire results, add incremental compaction, or promise constant cost.

Installation and later ingestion release covered raw roots. A prepared Put can
span installation; its ingestion handoff applies the latest installed coverage.
RunPin selects an actual interval root, so current views do not secretly retain
covered records. Old views and raw pins keep their own immutable owners. Retained
raw-owner debt remains charged against the table's retained-memory estimate.
Resident base leases survive until the last owner releases them.

## Reclaim authorization and physical purge

The authorized boundary is `min(installed C, all consumer safe_through values)`.
With no additional consumer it is C. Normal ReadViews are memory/object consumers,
not WAL consumers. `retain_wal` registers a bounded runtime consumer before its
required prefix is authorized for release. `WalRetention::advance` accepts only
monotonic boundaries in the same history and within I. Dropping the handle removes
that runtime constraint. This API is not a persistent external consumer registry.
A future durable replication consumer needs its own startup/retention protocol.

The maintenance owner freezes a reclaim boundary before dispatch. A late consumer
cannot register below an already authorized boundary. Failure retains that exact
boundary. Retry does not publish CURRENT again or install a checkpoint twice.

WalStore requires Ready state and local durable coverage. One synchronized
LogBatch contains the compact command and updated `reclaimed_through` metadata.
The prefix never decreases. A repeated or older boundary is a no-op. Control
metadata survives complete compaction, and the next append uses `last_revision + 1`.
A possibly applied write error fails the shared WAL and write service. Restart
validates the durable command/metadata pair; in-memory guesses do not resume writes.

Physical purge uses only the selected history backend's live entries and metadata.
Backend suggestions to compact a group do not provide authorization. The Engine
ignores these suggestions. Physical byte observations cover that history,
including backend segment-span estimates. Logical reclaim is not a disk-space refund.
The backend purge threshold is twice the configured segment target. Reserved WAL
disk settings still do not enforce quotas. Executor buffer reservations are enforced.

## Scheduler and retry ownership

The WP4 scheduler has coalesced index, build, and maintenance lanes. Each live
history has at most one queued or active maintenance turn. A FIFO queue rotates
histories. A submitted WAL ticket has a service-owned completion task. Waiting
for it releases the maintenance execution slot. The executor still bounds accepted
WAL commands. WAL observation uses separate bounded blocking capacity, with at
most one sample per history and `checkpoint.workers` concurrent samples. Close
and DROP join those samples and accepted tickets. The open-history limit bounds
queue and timer ownership. Checkpoint CPU
and temporary reservations remain separate from maintenance execution slots.
Network waits and retry timers do not hold checkpoint CPU capacity.

`checkpoint.interval` and `checkpoint.trigger_bytes` enable automatic checkpoints.
`request_maintenance` coalesces a manual full-maintenance request through captured I.
Use `await_checkpoint` to observe that revision. Later requests retain a follow-up
target without changing an active checkpoint's fixed T. `request_checkpoint`
continues to expose local artifact construction for explicit callers.

A completed install triggers covered-memory release, reclaim, purge, and local
source cleanup. Checkpoint and reclaim retain separate failures, round counts,
and retry times. Queue saturation is a capacity wait, not a failed attempt.
WAL errors retain their typed source and default to terminal. Only a proven safe
pre-mutation transient failure can retry; store fail-stop remains authoritative.

`checkpoint.retry_attempts` is the maximum attempts per round (default 3,
range 1 through 128). `retry_round_timeout` bounds the round deadline. The
`retry_interval` minimum and `retry_backoff_max` cap control exponential backoff
with positive jitter. Defaults are correctness settings, not measured production
recommendations. Explicit maintenance requests may expedite a completed transient
round; they do not reset active budgets or clear terminal failures.

A round starts at most one full build. After a transient pre-CAS failure, the
owner joins local work and cleans its files before another round. It retains
bounded orphan diagnostics and aggregate possible-byte counters; these neither
authorize deletion nor gate progress. Temporary resident quota competition waits
for available quota. Static capacity, corruption, unknown source, and configuration
failures stop automatic retries. Failure remains visible until the failed work
succeeds. Old waiter results never change.

Pending CURRENT resolution runs before ordinary checkpoint and reclaim work.
It retains the exact proposal, prepared state, and Q pause across rounds. It
installs a confirmed proposal or conditionally fences only its original parent.
The attempted fence bytes and version remain fixed after a lost response.
Only installation or confirmed exclusion clears publication uncertainty. The
same owner handles explicit recovery and automatic recovery. Other histories
can use released workers; retained proposals still consume their reservations.

Close seals admission, wakes timers, stops new turns, and joins started build,
publication, reclaim, purge, and cleanup work. An observer cannot cancel ownership.
Unknown publication remains a named recovery obligation in the close report.

## Observations

`MaintenanceSample` reports:

- I minus Q and I minus C.
- Uncheckpointed logical bytes and oldest age.
- Unindexed logical bytes and oldest age.
- Original result count, conservative resident result bytes, and record capacity.
- Retained covered raw/base bytes and oldest retention age.
- Frozen reclaim target, completed boundary, attempts, failure, and retry exhaustion.
- Shared WAL bytes before and after physical purge.
- Maintenance queue duration and completed turn count.

Retained-view debt includes raw pins and other surviving owners of replaced state.
It is not a count of only query readers or a process RSS meter. A single debt
charge follows each raw or base buffer owner, including escaped Arrow slices.
The final owner releases that charge. Admission reads published I/Q/C byte
counters and result counters; it does not enumerate history. Diagnostics capture
immutable roots under the publication lock, then enumerate outside it. Automatic
diagnostics run on bounded blocking capacity. Resident reservations can exceed decoded byte
estimates. `CheckpointSample` adds cumulative build queue, upload CPU queue, and
PrepareInstall CPU queue duration. Publication and resolution have no separate
queued CPU stage. Existing index samples retain dispatch and build timing.

## Verification boundary

Project tests cover nonempty base/tail recovery, empty retained logs, result-only
recovery, repeated checkpoint construction after reclaim, consumer floors,
reclaim retry, physical purge with another live history, and old-view ownership.
An injected lost reclaim completion verifies the atomic durable metadata pair.
Automatic byte and interval triggers, manual request coalescing, bounded rounds,
automatic recovery, and unknown-owner fairness have scheduler tests.

Seven child-process exits bypass destructors before/after CAS, installation,
reclaim, and finish_recovery. Reopen checks the authoritative C, continuous I, and
original operation result. These are process-crash tests, not power-loss tests.
A persistent test object adapter supports this deterministic harness. Separate
real Rust S3 adapter tests cover conditional transport, lost replies, Close, and
fenced checkpoint reopen. The shell readiness fixture is not their substitute.
Corrupt remote content fails private startup. Existing independent artifact tests
cover typed keys, index/posting validation, and complete result coverage.
