# Checkpoint publication and installation

Scope: This document describes the current full-checkpoint implementation.
For the new format, use the [protocol baseline](index-protocol-baseline.md)
and [index refactor](../index-read-write-design.md). Existing behavior is not
proof that the replacement format or its readers are implemented.

The Engine can explicitly publish a LocalReady proposal and atomically install
its confirmed base. The shared scheduler also drives
[automatic maintenance and WAL reclaim](recovery-maintenance.md). Query execution remains out of scope. The [checkpoint design](checkpoint-design.md)
defines the broader protocol. This document states the implemented boundary.

## Public maintenance operations

1. Call `request_checkpoint` to capture T = Q and build a local proposal.
2. Wait for its `CheckpointTicket` to report LocalReady.
3. Call `publish_checkpoint` to upload and publish that same proposal.
4. Wait for its `PublicationTicket`, or use `await_checkpoint` for coverage.
5. Call `discard_local_checkpoint` to remove completed local upload sources.

A ticket is only an observer. Cancellation does not cancel accepted maintenance.
Close joins active maintenance and accepted writes. It reports unresolved
publication identity and retains unknown local sources. It cannot authorize
cleanup of an unknown proposal. A used proposal cannot be rebound to a new CAS
condition. Discard a definitely finished proposal before building another one.

The scheduler admits one publication owner per LocalReady reservation. Each
reservation uses one of the finite checkpoint temporary-space tokens. CPU work
uses a separate FIFO semaphore. Network waits hold no CPU permit. Published
bases and prepared installations reserve `checkpoint.memory_bytes` from the
global `checkpoint.resident_bytes` budget. Reserve base admission and handoff bytes
before any artifact upload. The total budget must cover at least two base charges.
At most `floor(resident_bytes / memory_bytes) - 1` histories can own resident bases.
The default 64 MiB supports three 16 MiB bases; four need at least 80 MiB.
Empty tables consume no base admission token. Replacement bases share their
history token. Recovery uses the same rule before opening admission.
ReadViews retain this reservation until their last base owner releases it.
These bounds cover project estimates and ownership, not process RSS.

## Frozen remote objects

The Engine uploads data, indexes, and results with create-only conditions. It
then uploads a version-1 remote manifest envelope. The envelope contains the
local proposal and a corresponding fixed `ObjectIdentity` for every artifact.
The identity includes key, opaque version, length, and whole-object SHA-256.
Startup checks descriptor order, artifact keys, identity, and complete coverage.
It uses pinned reads and the local format validator before decoding a base.

The original table CURRENT parent and version come from initialization or
fenced startup. The Engine never reads a newer parent and silently adopts it
for an old proposal. After installation preparation, the owner freezes CURRENT
bytes, target, publication ID, manifest identity, and the original IfVersion
condition. All publication retries reuse these exact values. Arrow metadata map
serialization order is not an identity: local format comparison uses structured
values. Once encoded for remote publication, the bytes themselves are retained.

Object I/O still belongs to the adapter. Catalog CURRENT and table CURRENT are
separate protocols. Checkpoint rounds use `checkpoint.retry_attempts` and an absolute
`checkpoint.retry_round_timeout`. Object calls also respect `catalog.io_timeout`.
The owner shares the remaining retry allowance and deadline across phases.
A started local worker retains its leases until it exits, even after the deadline.
Timers schedule later rounds with capped backoff. Transport retries remain disabled.

## Prepare, resolve, and install

Before CAS, the owner validates the local bundle and prepares resident data,
PK FileRow locations, result references, and fixed cold index identities. It
then pauses Q with a fresh identity and invalidates earlier index builders by
changing the epoch. It joins those builders outside locks. It constructs new
survivor roots from empty over `(T, frozen Q]` in bounded microbatches. These
roots do not share old index nodes. I and accepted membership remain independent.

A successful CAS or an exact CURRENT read confirms the proposal. A definite
first-attempt rejection releases its private handoff and pause. A stale parent
also blocks admission until fenced restart. After any uncertain attempt, an
old CURRENT read or retry precondition failure cannot prove rejection.

Unknown retains the original PendingPublication, prepared base, survivors,
local sources, and Q pause. New Put submissions fail before allocating an ID.
Already accepted Put operations still complete at I. Covered Q/C barriers
succeed; uncovered barriers return `PublicationUnknown` with the original ID.
Operation resolution continues to use the full healthy result root. Progress
and checkpoint samples expose phase, failure, target, ID, attempts, publication
age, and pause age.

`resume_publication(id)` resolves only the exact retained ID. It does not build
a new proposal. Automatic maintenance and `recover_publication(id)` share one
owner. They first read CURRENT and install an exact committed proposal. They may
conditionally fence only the validated original parent, while installation
ownership and lifecycle still permit recovery. Other authority requires database
recovery. A single old read never establishes rejection.

The fence preserves the authority pointer and changes only its fence token.
Its original condition and bytes survive lost responses and later rounds.
Resolve and fence share one round budget. Concurrent explicit calls join that
round. Confirmed exclusion returns `PublicationExcluded`, releases the old pause,
and schedules a new checkpoint; exclusion alone does not advance C. Unknown
fencing keeps the original publication blocked. Successful installation still
respects capacity, index health, Close, and DROP gates.

Install checks expected base, frozen Q, epoch, and pause ownership. Under the
publication lock it swaps the prepared ReadView and clears this publication's
pause and block. It leaves current I, all original results, and pending operation
IDs untouched. Only this swap advances C. Old owners release after unlocking.
Indexing then resumes against the new base. Close remains sealed throughout.
An impossible confirmed handoff blocks admission and requires fenced recovery.

A Put decision captures observed C with its ingestion snapshot. Later checkpoint
progress never changes that original result.

## Fenced base and tail recovery

`Database::open` fences Catalog and table CURRENT before activation. A nonzero
checkpoint loads the exact remote envelope and all required objects. Startup
validates Vortex data, indexes, visibility, full stamps, and complete results.
It restores original results and Q = I = C privately, then replays only `(C,L]`.
Successful private replay precedes `finish_recovery`. All histories finish before
Catalog activation. The scheduler subsequently advances Q toward I.

Recovery checks `reclaimed_through <= C <= last_revision`. An empty physical
entry range is valid only when durable metadata proves complete compaction.
Missing active WAL is an error. Permanent local-volume loss is not supported.
See [recovery and maintenance](recovery-maintenance.md) for restart evidence.

Repeated checkpoints combine the installed base with the fixed `(C,T]` tail.
They copy complete original results before selecting data winners by full stamp.
The builder does not require covered raw records. A C = Q request is a no-op.
Installed coverage authorizes memory release and consumer-constrained WAL reclaim.
Remote orphan collection remains out of scope.

## WAL adapter prerequisite

raft-engine 0.4.2 caches entry blocks in thread-local state keyed only by file
position. A reused caller thread can otherwise observe a different store's
cached block. The adapter uses one bounded read lane per open WAL store. That
lane owns a dedicated thread and never reads another store. Close joins it
before releasing the directory lock. A cross-store recovery test and real
fenced-reopen tests verify project-level identity and original-result isolation.

## Acceptance evidence

Deterministic runtime tests cover old CURRENT after committed response loss,
retry precondition failure, exact-ID resume, fenced exclusion of delayed CAS,
accepted completion during Unknown, independent survivors, retained views,
consecutive publications, and original observed C. They also cover pre-CAS
capacity failure, orphan rejection on restart, stale install epochs, and
observer cancellation with Close at Upload, PrepareInstall, Publish, and Install.

The real Rust S3 tests use an HTTP fault proxy in front of SeaweedFS. They cover
lost successful CAS responses, hidden confirmation reads, held successful
responses, canceled observers, Close, and fenced reopen with a newer WAL tail.
These are integrated adapter tests. Shell fixture probes are only readiness
checks. Process-kill timing, DROP, automatic reclamation, and remote GC are not
claimed by these tests.
