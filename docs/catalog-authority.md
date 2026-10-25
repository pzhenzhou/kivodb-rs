# Catalog authority and C=0 lifecycle

## Ownership

Catalog owns its immutable snapshots, DDL receipts, and CURRENT publication.
Engine owns table preparation, initial manifests, table CURRENT, and activation.
Composition owns exclusive local WAL startup and shutdown order. The S3 adapter
implements bounded I/O and atomic object conditions. It does not publish Catalog
or checkpoint authority.

`Database::initialize` explicitly creates a new local store and remote Catalog.
`Database::open` requires both to exist. Neither a missing active WAL history nor
a missing manifest authorizes initialization. Both paths run in an owned startup
task. If the observer disappears, the task closes any successfully opened service.

## Persistent identity

Objects use a Rust-specific namespace under the configured prefix:

- `rust-v1/catalog/CURRENT.json`
- `rust-v1/catalog/snapshots/<publication>.json`
- `rust-v1/tables/<table>/<history>/CURRENT.json`
- `rust-v1/tables/<table>/<history>/manifests/<publication>.json`

Each reference pins its key, opaque backend version, length, and SHA-256 digest.
Version tokens are not ordered revisions or content hashes. The S3 token binds
the configured endpoint, bucket, and prefix. Reopening requires the same scope.
Changing an endpoint requires an explicit identity migration; it is not an
ordinary recovery action.

CURRENT contains a logical generation and a fresh fencing nonce. A fence changes
the nonce with If-Match while retaining the logical authority. This invalidates
older conditional requests. If an older request wins first, startup rereads the
new authority and fences it. A read of old bytes alone never rejects an uncertain
write. Startup fails closed if it cannot confirm a fence within its limits.

## CREATE protocol

1. Validate and normalize TableSpec before queue admission.
2. Assign fresh table and history identities for a new table.
3. Build a bounded next snapshot and receipt.
4. Reserve a history permit, pending-work queue, and maintenance state slots.
5. Create the empty WAL history with its typed initial schema.
6. Publish the immutable C=0 manifest and create-only table CURRENT.
7. Publish the immutable Catalog snapshot.
8. Conditionally replace Catalog CURRENT with the frozen proposal.
9. Confirm the exact proposal and activate the prepared table.

Preparation never activates a table. The initial manifest declares C=0, an empty
data/index artifact set, and empty operation-result coverage. The prepared
[Put owner](put-ingestion.md) opens admission only at confirmed activation.
Query execution and checkpoint publication remain outside this lifecycle.

One bounded owner serializes accepted DDL. A caller supplies an operation ID
before awaiting CREATE. The receipt retains its normalized request digest,
original identity, publication, generation, created/no-op result, and expiry.
An exact retry returns the original receipt. Reusing an ID for another request
fails. CREATE rejects an existing name unless `if_not_exists` is set. A no-op
CREATE also publishes a receipt. Open never creates a missing name.

A definite first publication rejection permits abort of private preparation.
An unresolved preparation artifact has a separate PreparationUncertain error:
Catalog CURRENT was never submitted, so the CREATE did not commit.
Once a write is uncertain, a retry rejection cannot reject the original write.
The owner retains the original proposal and blocks new mutations until resolved
or restarted. A remote commit followed by activation failure requires recovery.
It never deletes or rolls back committed authority. Unreferenced immutable
artifacts and provably empty prepared WAL histories remain for later maintenance.
They are not automatically reclaimed by this implementation.

## Startup and shutdown

Startup acquires the exclusive WAL store before contacting remote authority.
It fences Catalog CURRENT, validates its pinned snapshot, and checks every local
history. Each active table requires an existing WAL history with the exact schema.
Only provably empty, typed orphan histories are tolerated. Nonempty or invalid
orphans fail startup.

For each active table, startup fences table CURRENT and validates its pinned
manifest. It accepts the initial C=0 manifest and privately replays the existing
WAL tail through complete runs, original results, and I. Nonzero checkpoints
use the bounded [base and tail recovery](recovery-maintenance.md) path, including
compacted WAL histories. All active histories validate before any table activates. Startup
failure closes prepared resources and the WAL without returning a service handle.

Explicit close seals the DDL queue and drains accepted commands. It then releases
table resources, joins blocking WAL close, and closes object I/O. Unknown DDL IDs
remain in the close report. Dropping an observer does not cancel this work. Drop
alone cannot perform async close. Remote requests may complete after a timeout;
only fencing and exact confirmation establish their publication outcome.

## Bounds and adapter behavior

`common::config` owns object bytes, concurrent requests, active I/O bytes, request
timeouts, resolution attempts, DDL queue capacity, and Catalog limits. Snapshot
encoding checks its byte limit during growth. Configuration requires enough
object capacity for Catalog snapshots and fixed-size pointer limits.

The adapter uses upstream `object_store` S3 support with transport retries set to
zero. It uses only atomic If-None-Match and If-Match writes. Pinned reads send the
backend condition and validate length and digest. File uploads reopen a bounded
source and check exact length and digest before one PUT. Multipart upload and
unbounded streaming are not implemented. The I/O budget is not a process RSS
limit and does not account for caller-retained outputs.

File reads and content hashing run on bounded blocking jobs. Their request and
byte leases stay with the actual job if the awaiting observer disappears. Close
waits for these jobs through the entered-call count.

Timeouts and ambiguous write failures return OutcomeUnknown. Errors distinguish
absence, failed conditions, invalid input, authorization, unsupported capability,
resource exhaustion, corruption, and transient reads. Logical retries belong to
the publication owner, preserve the original condition and bytes, and have both
attempt and duration limits.

## Evidence

See [the fixture guide](../test/e2e/README.md) for real Rust S3 condition and
response-loss tests. See [the implementation plan](write-path-implementation-plan.md)
for later Put, Q, checkpoint, and lifecycle gates. Passing C=0 authority tests
does not establish a complete write path.

The writer now exposes a coherent Q ReadView through the
[index publication runtime](index-publication.md). The lifecycle binds the exact
confirmed C=0 manifest before activation. Reopen rebuilds memory index roots
from the privately recovered WAL tail; it does not load persisted index artifacts.

## DROP and retirement

Catalog also owns durable DROP receipts and tombstones. See
[DROP and bounded admission](drop-and-backlog.md) for pending barriers, exact-ID
resolution, old-history completion, retention, and startup behavior.
