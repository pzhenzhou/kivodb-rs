# Rust Write Path Design

Status: The current write path implements WAL, Put/I, memory indexes/Q,
full checkpoint publication/install, and recovery. SQL remains Unsupported.
See [Put ingestion](put-ingestion.md), [index publication](index-publication.md),
[checkpoint publication](checkpoint-publication.md), and
[recovery](recovery-maintenance.md) for implemented boundaries.

For the new format, the [index refactor](index-structure-decision.md)
supersedes secondary-root requirements, resident-base storage, and per-row
query version screening. Q must publish a complete visible relation, including
Tail live selections and base deletion overlays. The new format has no v1
conversion. Compaction is independent of query correctness and flush.
The [protocol baseline](index-protocol-baseline.md) separates retained contracts
from replacements. WAL decisions, original results, Catalog authority, batch
upsert, and C <= Q <= I remain required.

## 1. Scope and authority

This design covers Engine capabilities, native Put, ownership, task lifetimes,
ingestion, operation resolution, recovery, and shutdown. The
[index design](write-path-index-design.md) owns queryable publication. The
[checkpoint design](checkpoint-design.md) owns remote publication and installation.
The [WAL design](wal-log-design.md) remains authoritative for synchronous storage.
Its ordered-mutation extension supplies WAL v2 for the Put semantics below.
The WAL accepts repeated PKs and retains their order. Engine Put preserves all rows.
The [implementation plan](write-path-implementation-plan.md) orders the work.
SQL Query and Exec return `Unsupported`. DataFusion integration is separate.

Keep the existing single crate and five source directories. The proposed modules
below describe responsibilities, not public SDK or crate boundaries.

| Owner | Responsibility and dependencies |
| --- | --- |
| `common::schema`, `common::identity` | Immutable table/schema/field/revision values. No Engine runtime, Catalog manager, or backend dependencies. |
| `common::config` | Defaults, parsing, validation, and derived component limits. Runtime handles and request options stay elsewhere. |
| `catalog` | TableSpec compilation, names, definitions, DDL receipts, tombstones, catalog CURRENT, and lifecycle coordination. |
| `engine::api`, `engine::runtime` | Identity-bound capabilities, admission, I/Q/C, accepted work, and immutable read state. |
| `engine::write`, `engine::memory` | Preparation, commit sequencing, WAL scheduling, raw runs, and buffer lifetime. |
| `engine::index`, `engine::storage` | KeyCodec, immutable roots, typed Vortex encoding, and row-domain validation. |
| `engine::manifest`, `engine::checkpoint` | Complete checkpoint authority, CAS resolution, installation, and reclaim authorization. |
| `engine::composition` | Construct adapters. Inject consumer-owned traits. Order startup, recovery, workers, and close. Initialize logging and metrics. |
| `object_store` | Backend-neutral keys/versions/conditions and bounded adapters. No catalog or checkpoint publication policy. |
| `cmd` | Parse arguments, call library operations, render output, and choose exit codes. |

One writable service owns a local WAL directory and remote namespace. The local
lock is not distributed leadership. Do not support concurrent writers on separate
machines for one namespace through this design.

### Reference decisions

The Go implementation of KivoDB supplies the business reference. Its current
write scheduler, index publication, checkpoint installation and Catalog code
establish actual behavior.

- Go's KivoEngine is a future facade. Rust connects Catalog and runtime before
  claiming that create/open work.
- Go Put comments say full validation precedes acceptance. Its scheduler accepts
  first and performs full validation in preparation. Rust follows that execution
  order and distinguishes accepted work from a durable decision.
- The Go Dynamic document mentions conversion reservation. Current preparation
  and the newer write design do not reserve foreground bytes. This design adds
  no foreground byte permit, tail quota, or predicted index-output credit.
- Go splits append and sync. Rust retains synchronous `WalStorage::append_group`.
- The user explicitly changes Go's duplicate-PK batch rejection. Rust Put follows
  RocksDB-style ordered batch upsert. WAL retains duplicate PK mutations in input
  order. The last mutation wins through the index builder's map replacement.
  This requires a versioned WAL extension, not foreground deduplication.
- Go storage versions and native dependencies are not Rust format requirements.
  Rust directories and object prefixes are independent.
- The latest index design, persistence format, task criteria, and review plan
  define the target contract. The retired migration plan is not a prerequisite.

## 2. Shared identities and publication state

All Rust declarations in this design set are interface sketches. Supporting
domain types omit routine derives and constructors. They are not executable
examples or declarations already available in the crate.

```rust
struct OperationId(String);
struct RunId(OperationId);
struct FileId(String);
struct MemRef { run: RunId, ordinal: u64 }
struct RowRef { file: FileId, ordinal: u64 }
struct VersionStamp { revision: u64, mutation_ordinal: u64 }

struct SchemaIdentity { history: LogIdentity, version: u64 }
struct BaseIdentity {
    history: LogIdentity,
    generation: u64,
    checkpoint: u64,
    publication_id: PublicationId,
    manifest: ObjectIdentity,
}

struct Progress {
    ingested: RevisionToken,
    queryable: RevisionToken,
    checkpoint: RevisionToken,
    health: HealthSnapshot,
    checkpoint_phase: CheckpointPhase,
}
```

Reuse WAL `LogIdentity`, `RevisionToken`, `OperationResult`, and decided record
semantics. Moving shared values to `common` later requires compatible WAL
re-exports and unchanged serialization. Do not introduce a competing revision
type with cross-history ordering. Compare the full identity before numbers.
RunID is unique within its history. FileID is unique within its history and is
assigned only after checkpoint layout. Neither row reference converts to the
other by a cast. Each containing run/base supplies the history domain.

`common::schema::TableDef` now provides an immutable validated definition.
`catalog::TableSpec::compile` normalizes names and allocates field/key IDs in
sorted declaration order. Catalog still owns fresh history allocation and DDL
publication. Compilation has no storage side effects. The definition format is
Rust format 1, independent of business schema and definition versions.

The compiler reserves the `value` column. Its mode is Dynamic by default or a
declared nested tree. Declared key columns must belong to at least one named key.
The partition key must be a subset of the primary key. An absent sort key uses
the primary key. Distinct names may declare the same ordered field tuple; their
KeyIDs remain distinct until write-side index construction shares a physical root.

SchemaLimits centralizes definition bytes, type depth, field/key counts, tuple
width, and encoded-key bytes. The schema JSON parser checks a derived wire-depth
bound before recursive decoding. This permits the declared type depth without
silently accepting an unbounded JSON tree. Compilation and decoding both validate
stable paths and ancestor nullability. No Dynamic value conversion is implied by
accepting a Dynamic table declaration.

| Prefix | Publication owner | Success evidence |
| --- | --- | --- |
| I, ingested | Single table commit owner | Synchronized WAL receipt; all raw records and original results published together. |
| Q, queryable | Table index publication | Complete roots and data coverage for the continuous prefix. |
| C, checkpoint | Table checkpoint installation | Exact remote publication confirmed and prepared base installed locally. |

Maintain `0 <= C <= Q <= I`. Schema records and result-only records also occupy
revisions. Put returns at I. Wait for Q before reading a returned revision.
Wait for C for remote coverage. Local acknowledgment alone does not cover
permanent local-volume loss.

The API has three independent dimensions:

| Dimension | Contract |
| --- | --- |
| Caller execution | Async `put(...).await` yields while waiting; CPU and fsync run on controlled execution resources. |
| Write success | Durable WAL plus complete raw data and original result publication at I. Index completion is not required. |
| Query visibility | Complete index publication at Q. Read-your-writes first awaits the returned revision, then acquires a new ReadView. |

`submit_put` returns only an acceptance receipt. `PutTicket::wait` and `put` use
the same I completion barrier. A later index/checkpoint fault cannot retroactively
turn a successful Put into a rejected write. This separation is unchanged by
the fault/admission policies below.

```rust
struct TableRuntime {
    identity: LogIdentity,                 // Immutable, never rebound by name.
    publication: Mutex<PublishedState>,    // Short synchronous critical sections.
    runs: Arc<RunStore>,
    commit: TableCommitQueue,
    changed: ProgressWatch,
}

struct PublishedState {
    lifecycle: LifecycleState,
    schema: Arc<TableDef>,                 // Write schema at I.
    query_schema: Arc<TableDef>,           // Schema published with Q roots.
    i: u64,
    q: u64,
    c: u64,
    base: Arc<BaseState>,
    roots: Arc<IndexSnapshot>,
    root_epoch: u64,
    q_pause: Option<PauseIdentity>,
    results: ResultIndex,
    pending: PendingOperations,
    health: HealthState,
}
```

Only the publication mutex can change this tuple. Index construction does not
own it. `Arc` alone is not atomic multi-field publication. Notifications carry a
monotonic change sequence; waiters subscribe before checking state and recheck
after each wake. This prevents a missed transition between checking and waiting.
Use checked counter increments. Exhausted revisions/epochs fail admission before
any new decision; they never wrap or reset.

Schema records can make the write schema newer than the query schema. Admission
binds the write schema. A ReadView captures query_schema with Q and its roots.
Indexing a Schema record publishes its new query schema in the same atomic Q
transition. Checkpoint installation preserves both current bindings; it cannot
replace a newer write schema with the schema captured at target T.

## 3. Capabilities and method contracts

Prefer static dispatch. Service futures must be `Send`; shared services are
`Send + Sync`. Exclusive cursor methods take `&mut self`. Constructors and
component assembly remain concrete methods. Box a `Send` future only at a
demonstrated dynamic injection boundary; do not require every trait to be dyn.

`engine::api` declares Writer, Reader, and the exclusive RecordCursor contract.
It reuses the WAL OperationResult and shared history values. PutTicket observes
a Tokio watch cell. Each wait owns a receiver clone. The service must publish
one terminal result and retain accepted work independently of receiver lifetime.
The ticket has no cancellation sender. Loss of the completion owner returns
OutcomeUnknown, not a rejection or an empty result. OperationTracker, QueryableTracker, CheckpointTracker, TableHandle, and
ServiceLifecycle now declare observation and close contracts with Send futures.
Progress validates one history and C <= Q <= I. It does not make a caller's
capture atomic. Composition, operation resolution, progress barriers, and close
supervision remain separate runtime work.

```rust
trait KivoEngine: Send + Sync {
    type Table: TableHandle;
    fn create_table(&self, request: CreateTable)
        -> impl Future<Output = Result<Self::Table, EngineError>> + Send;
    fn open_table(&self, name: TableName)
        -> impl Future<Output = Result<Self::Table, EngineError>> + Send;
    fn close(&self)
        -> impl Future<Output = Result<CloseReport, EngineError>> + Send;
}

trait TableHandle: Reader + Writer + OperationTracker
    + QueryableTracker + CheckpointTracker {
    fn identity(&self) -> &LogIdentity;
}

trait Writer: Send + Sync {
    fn submit_put(&self, input: Put) -> Result<PutTicket, EngineError>;
    fn put(&self, input: Put)
        -> impl Future<Output = Result<CommitResult, EngineError>> + Send;
    fn exec(&self, sql: String)
        -> impl Future<Output = Result<CommitResult, EngineError>> + Send;
}

trait Reader: Send + Sync {
    type Output: Send;
    fn query(&self, sql: String)
        -> impl Future<Output = Result<Self::Output, EngineError>> + Send;
}

trait OperationTracker: Send + Sync {
    fn resolve_operation(&self, id: OperationId)
        -> impl Future<Output = Result<OperationResolution, EngineError>> + Send;
}

trait QueryableTracker: Send + Sync {
    fn progress(&self) -> Result<Progress, EngineError>;
    fn await_queryable(&self, target: RevisionToken)
        -> impl Future<Output = Result<RevisionToken, EngineError>> + Send;
}

trait CheckpointTracker: Send + Sync {
    fn await_checkpoint(&self, target: RevisionToken)
        -> impl Future<Output = Result<RevisionToken, EngineError>> + Send;
}

struct Put { records: RecordBatch }
struct PutTicket {
    identity: LogIdentity,
    operation: OperationId,
    completion: Arc<CompletionCell>,
}
impl PutTicket {
    fn operation_id(&self) -> &OperationId;
    fn wait(&self)
        -> impl Future<Output = Result<CommitResult, EngineError>> + Send;
    fn wait_until(&self, deadline: Instant)
        -> impl Future<Output = Result<CommitResult, EngineError>> + Send;
}
struct CommitResult {
    identity: LogIdentity,
    operation: OperationId,
    original: OperationResult,
}
```

`submit_put` is deliberately synchronous and nonblocking. Queue insertion uses
reserved slots and `try_send`. Acceptance and ticket return occur in one call,
with no cancellation point between them. `put` performs that submission when
first polled, then waits on the ticket. An unpolled `put` owns its input but has
not accepted work. The standard cancelable/deadline call protocol uses `submit_put`.
No caller-supplied operation ID or automatic resubmission is part of native Put.

### Cancellation-safe observation protocol

Obtain and retain the ticket and its operation ID before starting a cancelable
wait. Then await `ticket.wait()` or `ticket.wait_until(deadline)`. After success,
await Q only if the next read needs that revision. A deadline on this second
barrier does not make the already successful Put uncertain.

```text
ticket = table.submit_put(batch)       // Acceptance only; caller now has ID.
id = ticket.operation_id              // Keep outside any cancelable wait.
result = await ticket.wait_until(deadline)
on OutcomeUnknown(id): resolve original id; do not submit a replacement Put
on success: optionally await_queryable(result.revision), then pin a new ReadView
```

`wait_until` returns an already completed outcome if available. Otherwise, an
expired deadline returns OutcomeUnknown with the original ID and deadline cause.
This describes uncertainty to the observer, not necessarily a failed WAL.
The completion cell and service-owned task remain intact. A completion racing
with the timeout can be resolved with the same ID. Dropping an outer timeout
Future around `ticket.wait()` still leaves the caller's ticket/ID available.

Plain `put` remains an asynchronous convenience for callers that retain their
wait to completion. `timeout(table.put(batch))` can discard the only local ID
after acceptance; it is not the supported protocol for cancelable/retryable
writes. No Rust Future can return an ID after it has been dropped. Do not claim
that plain put makes this misuse cancellation-safe. A future deadline-taking
convenience method must use a ticket internally and return the original ID on
timeout; external cancellation still requires caller-owned identity.

A future network writer must solve acceptance-response loss before release.
Server-generated IDs returned only after acceptance do not solve that window.
Use a client-known request identity bound to table/history and request digest,
with durable retry resolution and original barriers, or an equivalent recoverable
protocol. This capability is not present in native Put and is not supplied by
transport retries. Do not expose a retry-safe network Put until it is designed
and tested. Reusing a name after DROP must not redirect an old request identity.

| Method | Input and success | Failure and cancellation | After close or DROP |
| --- | --- | --- | --- |
| `create_table` | Owns TableSpec and Catalog operation identity/options. Success requires durable catalog publication and runtime activation. | Catalog retains accepted DDL and receipt; lost wait does not undo publication. Existing name is Conflict unless an explicit no-op option applies. | Closed; no new DDL acceptance. |
| `open_table` | Owns name; returns a handle for the currently active immutable identity. Does not create or pin a ReadView. | NotFound, recovery/authority error, or cancellation before return. No write side effects. | Closed or NotFound. |
| `submit_put` | Consumes a nonempty complete RecordBatch. Success means queue acceptance, not commit. | Immediate RateLimited/InvalidInput/ResourceExhausted/lifecycle error before acceptance; later outcome is on ticket. | Closed or NotFound; never rebind. |
| `put` | Same submission; success requires durable WAL and I. | Dropping Future stops observation only after acceptance. A deadline wrapper cannot assert rejection after acceptance. | A previously accepted call retains its ordinary outcome; new calls fail. |
| `PutTicket::wait` | Borrows ticket; returns original completion. Repeated waits observe the same result. | Drop cancels only this wait. Unknown WAL completion identifies the operation. | Accepted work still completes or reports its durability failure. |
| `PutTicket::wait_until` | Same I barrier, with a caller deadline. | Deadline returns OutcomeUnknown carrying the original ID unless completion is already available. Caller retains ticket after outer cancellation. | Accepted work keeps its outcome; deadline does not revoke it. |
| `resolve_operation` | Owns ID; reads pending and complete retained results through I. | Identity/health/coverage errors do not become NotCommitted. Dropped Future has no effect. | Closed or NotFound, never a negative commit verdict. |
| `progress` | Returns one coherent I/Q/C and health snapshot. | Reports failure causes in health while runtime exists. | Closed or NotFound. |
| `await_queryable`, `await_checkpoint` | Own same-history token; return a covering watermark. Future revisions may wait. | Wrong history is InvalidInput; terminal component failure is matchable. Drop cancels only wait. Check satisfied healthy coverage before a later index/checkpoint failure. | Close fails outstanding waits. Pending DROP waits for finish/abort; finished DROP is NotFound. |
| `query`, `exec` | Own SQL string; no execution or write acceptance in this scope. | Unsupported before any operation ID, limiter charge, or WAL work. | Closed/NotFound takes precedence when handle is unavailable. |
| `close` | Starts or joins one service-owned shutdown; returns after actual owned work ends. | Dropping the close waiter cannot abort shutdown. Report unresolved publication and WAL close failures. | Idempotent; all callers observe the same report. |

Match errors by variants: `InvalidInput`, `NotFound`, `Unsupported`,
`UnsupportedVersion`, `RateLimited`, `ResourceExhausted`, `Conflict`,
`Corruption`, `Io`, `Closed`, `RecoveryRequired`, `IndexFailed`,
`CheckpointFailed`, `MaintenanceBlocked { reason, publication }`,
`ResolutionOutOfCoverage`, and `OutcomeUnknown { operation, cause }`. Preserve sources.
An accepted preparation rejection includes its ID on the ticket but consumes no
revision. A failed read is never successful EOF or absence.

For a checkpoint maintenance block, an already covered Q/C target can still
succeed. An uncovered target returns the typed block with the exact publication
and current progress, as specified in the checkpoint design. This does not fail
an accepted Put waiting on I. `resolve_operation` remains available when only
checkpoint maintenance is blocked and the WAL/result coverage is healthy.

### Catalog lifecycle contract

Catalog defines this trait at its consumer. Engine implements it. Tokens are
opaque, non-reusable values bound to identity and DDL operation. Repeating a
method with the same token observes the same completed transition.

```rust
trait TableLifecycle: Send + Sync {
    type Prepared: Send + Sync;
    type DropBarrier: Send + Sync;
    fn prepare(&self, definition: Arc<TableDef>, ddl: DdlOperationId)
        -> impl Future<Output = Result<Self::Prepared, LifecycleError>> + Send;
    fn activate(&self, prepared: &Self::Prepared, proof: CatalogReceipt)
        -> impl Future<Output = Result<(), LifecycleError>> + Send;
    fn abort(&self, prepared: &Self::Prepared, proof: RejectedDdl)
        -> impl Future<Output = Result<(), LifecycleError>> + Send;
    fn begin_drop(&self, identity: LogIdentity, ddl: DdlOperationId)
        -> impl Future<Output = Result<Self::DropBarrier, LifecycleError>> + Send;
    fn finish_drop(&self, barrier: &Self::DropBarrier, proof: CatalogReceipt)
        -> impl Future<Output = Result<(), LifecycleError>> + Send;
    fn abort_drop(&self, barrier: &Self::DropBarrier, proof: RejectedDdl)
        -> impl Future<Output = Result<(), LifecycleError>> + Send;
}
```

| Transition | Executor, ownership, and publication | Failure and release |
| --- | --- | --- |
| Absent -> Prepared | Engine prepares initial manifest and WAL history at revision 0, closed admission; Catalog retains token. | Preparation failure closes private resources. Uncertain history creation requires recovery. No business Schema record for CREATE. |
| Prepared -> Active | Catalog confirms its CURRENT and calls activate with exact receipt. Engine publishes runtime and opens admission. | Failed activation after remote commit requires recovery, never rollback. |
| Prepared -> Aborted | Catalog supplies definite rejection proof. Engine joins preparation and detaches private runtime. | An unknown DDL cannot abort. Cleanup errors retain cleanup work. |
| Active -> DropPending | begin_drop seals new calls atomically with admission; accepted work keeps leases. | Unknown catalog CAS keeps barrier. Dropped waiter leaves Catalog as owner. |
| DropPending -> Dropped | Catalog tombstone/receipt commits; finish_drop detaches name immediately and schedules retirement. | Does not wait for accepted WAL calls. Old work targets the old history only. |
| DropPending -> Active | abort_drop requires confirmed rejection and the exact barrier. | Never reopen if Close or fatal failure intervened. |
| Any live state -> Closing -> Closed | Composition seals admission, drains and joins owned work, then closes shared WAL. | Retained views survive detachment. Close does not delete remote artifacts. |

Lifecycle methods keep service ownership after their work starts. Future drop
cannot lose tokens or reopen a barrier. The shared WalStore closes once at Engine
shutdown, not when one table drops. History retirement is a separate WAL method.

## 4. Put admission and preparation

```mermaid
flowchart TD
    A[Lifecycle and basic row checks] --> B[Shared governor check]
    B -->|Denied| X[RateLimited without operation ID]
    B -->|Allowed| C[Reserve queue slot and recheck lifecycle]
    C --> D[Transfer input and lease; assign ID; accept]
    D --> E[Bind schema; convert and check values; encode keys, digest, and IPC]
    E --> F[Try bounded table commit queue]
    F --> G[Single owner decides revisions and original results]
    G --> P[CPU worker finalizes decided envelope outside WAL lease]
    P --> H[Managed blocking executor: synchronous WAL append]
    H --> J[Publish complete raw records, results, and I]
    J --> K[Complete ticket]
    J --> L[Background index builds and publishes Q]
```

Composition constructs one `Arc`-shared governor direct limiter for the instance.
All tables call `check()` on that same state. `max_rps = 0` disables it. A positive
setting uses `Quota::per_second`; burst equals `max_rps`. Each batch costs one
unit. Do not call `check_n(rows)` or `until_ready()`. A failed check immediately
returns RateLimited before service ownership, operation ID, or WAL state.
Later schema, queue, or resource failures do not refund the rate unit. See the
[direct limiter API](https://docs.rs/governor/latest/governor/) and
[Quota contract](https://docs.rs/governor/latest/governor/struct.Quota.html).

Configuration stores `max_rps` as u64 and validates the range before any governor
construction. Positive rates must fit NonZeroU32 and retain a nonzero
replenishment interval. With the inspected governor
API this restricts positive values to at most 1,000,000,000 because its
[constructor divides a second into integer nanoseconds](https://docs.rs/governor/latest/src/governor/quota.rs.html).
Report InvalidInput at configuration load; never truncate, clamp, or panic.
Use an injected governor clock for boundary tests. This is rate admission, not
a throughput promise or memory ceiling.

Reserve preparation channel capacity without waiting. Then use a short admission
gate to recheck schema/lifecycle, register pending completion and the lease, assign
the ID, and transfer the request into the reserved slot. The worker cannot act
before registration. Close uses the same gate. A lost admission race returns a
definite rejection. No external ID escapes on a failed submission.

Preparation owns the immutable input. Bind declared columns once. Reject missing
or unknown fields, duplicate names, incompatible types, invalid array bounds,
NULL keys/parents, invalid values, and unsupported indexed values. Use column
validity metadata and vectorized validation where available. Combine compatible
row work with PK encoding; do not add a separate duplicate-detection scan.
Dynamic conversion is required for every submitted value when that mode applies.
Every input row must be valid, even when a later row overwrites its PK.

Validation does not mean an additional row-by-row pass over every field:

| Check | Execution point | Work that it does not require |
| --- | --- | --- |
| Required columns, types, lengths, and schema metadata | Bind Arrow schema/columns once during preparation. | No lookup of stored rows or per-value schema comparison. |
| Non-null constraints | Use trusted Arrow null counts/validity; inspect nested parent masks where required. | No repeated scan when validity already proves the constraint. |
| Key validity and encoded bounds | Check while binding/encoding PK; check secondary representability without constructing roots. | No duplicate detection or existence check against base/current PK index. |
| Dynamic type, nesting, lengths, and output limits | Check inside the conversion visitor. | No separate full semantic-validation walk before conversion. |
| WAL envelope, mutations, and size limits | Check in WAL encoding before backend write. | No second Engine encoding of the complete IPC payload merely for sizing. |

Arrow buffers supplied through safe APIs are immutable typed inputs. Persisted or
external encoded bytes still require checked decoding. Avoid redundant checks
across trusted internal boundaries, but do not bypass WAL integrity checks on
untrusted recovery data. The implementation must measure validation/conversion
costs instead of treating the word validation as a performance result.

Preserve input row order and all rows. Encode the full PK for each row, then emit
ordered mutations referring to the unchanged row ordinals. No foreground HashMap,
sort, winner selection, or duplicate-driven Arrow gather is required. Column
reordering can share arrays; Dynamic conversion and WAL encoding can still copy.
Input, conversion, and WAL limits apply to the complete batch. No step reserves
estimated secondary index output.

One batch receives one revision and one original result. `affected_rows` counts
input Put mutations, including repeated PKs and unchanged values. It is not the
number of distinct PKs or a MySQL insert/update weighted count. Within the batch,
the later mutation ordinal wins. It replaces the complete row, not selected
fields. Intermediate mutations are persisted but never separately published.
The [index design](write-path-index-design.md#3-batch-duplicates-and-cross-batch-upsert)
defines the builder's replacement operation. No foreground read of the current
PK index or checkpoint base is needed for unconditional Put.

Dynamic is a value mode, not JSON or UTF8. It does not change table definitions or
SchemaVersion when the observed field tree changes. The storage adapter uses
standard unshredded Variant with explicit physical metadata. The Vortex file
stores a Dynamic column as a plain struct of its `metadata` and `value` bytes;
the pinned Arrow schema carries the Variant extension. It preserves missing
object keys, logical NULL, container NULL, and empty containers separately.
The reference admitted scalar set is bool, signed integers, float32/64, UTF8,
binary, Decimal128 precision 9/18/38 with scale 0..precision, and micro/nanosecond
timestamps with UTC or no timezone. Struct, List, unions, and existing unshredded
Variant require lossless conversion. Typed nullable root NULL means container
NULL; Arrow Null and union NULL mean logical NULL; nested NULL means logical NULL.
Do not silently widen decimal precision or stringify unsupported values.
Reject unsupported unsigned Dynamic scalars, dictionaries, other extensions,
Decimal256, other units/timezones, and shredded input. Fixed schema dictionary
keys can still normalize to their declared scalar type.

The Arrow/Vortex/Variant compatibility proof is a prerequisite for admitting
Dynamic in the implementation. Bound conversion depth, value visits, lengths,
and output bytes as input/codec limits. Do not acquire foreground byte permits.
Create converted arrays before releasing replaced input arrays. Shared unchanged
columns retain their original buffers.

`storage::convert_dynamic_batch` normalizes the reserved value column. It keeps
all input ordinals and shares unchanged columns. It preserves batch and field
metadata. `convert_dynamic` supplies the column-level codec. Neither function
accepts work or assigns a revision. The future preparation owner must bind the
TableDef and enforce its constraints before calling the adapter.

The visitor binds field structure once. It rejects unsupported types in inactive
union branches and NULL containers too. It checks selected values as it encodes
them. Decimal conversion preserves its declared class, coefficient, and scale.
Microsecond timestamps must fit the pinned Variant decoder's chrono range.
External standard unshredded Variant can omit Kivo's encoding marker. Conversion
adds that marker; an explicit incompatible marker fails. Persisted artifacts
require the complete marker and physical schema.

DynamicLimits is loaded from the optional `dynamic` configuration section, with
`KIVODB_DYNAMIC__...` environment overrides. Defaults permit 1,048,576 rows,
64 MiB input, 64 MiB conservative output, depth 64, 4,096 schema fields or names,
1,048,576 batch node visits, 16 MiB per string/binary value, and 1 MiB dictionary
name bytes per value. Union wrapper visits also count. Output accounting reserves
maximum header/offset widths before builder growth. It can reject a value whose
exact encoding would fit. These limits are codec bounds, not byte permits or
an RSS guarantee. Persisted Variant validation bounds each value independently.

MaintenanceLimits derives per-worker workspace, total workspace, temporary
capacity, and per-file codec bounds from common::config. Combined index and
checkpoint workspace must fit write.maintenance_bytes. checkpoint.memory_bytes
and checkpoint.temp_bytes are per checkpoint worker. One file may use that
worker's temporary budget; the future bundle owner must account for all files
together. Derivation does not schedule work or enforce runtime reservations.
The configured Bloom setting still requires a capability check at checkpoint
construction; this codec does not implement Bloom or a checkpoint builder.

Preparation uses a bounded CPU pool shared across tables. Payload encoding and
input digest work run there before the prepared-queue handoff. It tries the table's bounded pending queue
without parking a shared worker behind a full table. A full table queue completes
the accepted ticket with ResourceExhausted before WAL. Preparation completion
order defines candidate commit order; concurrent caller order is not promised.

This also applies to successive `submit_put` calls from one thread. If A is
submitted before B but A prepares more slowly, B can receive revision r and A
revision r+1. If both replace the same PK, A is the later committed value. An
earlier ticket, queue acceptance, or returned operation ID does not establish
revision order. The design deliberately promises commit order, not admission
order; it does not introduce a reorder buffer or head-of-line preparation wait.

For causally ordered updates, await A's successful ticket before submitting B.
Awaiting A's Q is unnecessary for this write-to-write ordering. If A times out,
resolve/await the original operation before submitting dependent B. Merely
submitting A and B, then waiting for their tickets in order, is insufficient.
Independent pipelined updates can accept commit order. Batch-local row order
remains deterministic and does not change this cross-batch contract.

## 5. Accepted owners and commit protocol

```rust
struct AcceptedWrite {
    operation: OperationId,
    schema: Arc<TableDef>,
    input: RecordBatch,
    lifecycle: AcceptedLease,
    completion: Arc<CompletionCell>,
}
struct PreparedWrite {
    accepted: AcceptedWrite,              // Bound/converted columns; original row order.
    primary_keys: Vec<EncodedKey>,
    request_digest: [u8; 32],             // Logical input digest from preparation.
    wal_payload: PreparedWalPayload,     // Private checked IPC bytes; no revision yet.
    ready_at: Instant,                   // Fixed start for eligible batching delay.
}
struct CommitGroup {
    history: LogIdentity,
    first_revision: u64,
    last_revision: u64,
    append: Option<EncodedAppendGroup>,   // Sealed bytes moved into the WAL task once.
    ingestion: PreparedIngestion,         // Separate Arrow references and result root.
    accepted: Vec<AcceptedCompletion>,    // Leases and completion cells.
    wal_state: WalCompletion,
}
enum WalCompletion { NotStarted, InFlight, Durable(DurableReceipt), Unknown }
```

Each table owns its prepared FIFO, commit owner, and logical history sequence.
Preparation completion determines FIFO order as specified above. Only that owner
assigns revisions and publishes I. A group does not create a transaction across
separate batches. Never split a logical batch into partial successful operations.

### Physical WAL scheduling boundary

The [WAL executor](wal-execution.md) bounds preparation, finalization, and physical
work. Each table/history owns an independent raft-engine instance and directory.
The [WAL design](wal-log-design.md#4-history-directories-and-local-metadata)
defines directory publication and lifecycle. A stalled sync in A does not occupy
B's backend lease. Physical foreground capacity is
`min(write.wal_workers, wal.sync_concurrency - 1)`.

Preparation encodes checked IPC before the table owner decides revisions and
results. Finalization constructs sealed envelopes once. A physical worker checks
identity, lifecycle, expected revision, and schema under the history lease before
writing and syncing. Stale prepared work cannot bypass recovery or retirement.

One history has at most one decided queued or in-flight group. Its commit owner
waits for publication at I before deciding the next group. Later requests may
prepare in bounded queues while the first group is syncing. Across histories,
ready work runs concurrently up to the physical cap. No CPU slot waits for a
physical slot. A durable receipt releases physical capacity before I publication.

One separate physical slot is reserved for runtime CREATE, reclaim/purge, and
retirement. Maintenance skips busy histories and cannot overlap an append for the
same history. Retirement also waits for accepted groups still encoding. Recovery
runs during startup. Direct runtime mutations cannot bypass the claimed executor.
Close joins accepted CPU, append, and maintenance work before closing the database
WAL owner. Cancellation drops an observer, not the accepted work. A stalled fsync
has no promised completion bound. Backend uncertainty retains global service
failure policy; separate files do not introduce per-table failure isolation.

### Group commit policy

Define these settings in common::config. They are proposed Engine policy, not
claims about already implemented configuration fields.

| Setting | Meaning |
| --- | --- |
| max_group_records | Maximum complete logical records per group, within WAL limits. |
| max_group_encoded_bytes | Maximum sum of final encoded record bytes; also enforce backend framing limits. |
| max_group_wait | Maximum intentional wait from the oldest eligible prepared request's fixed ready_at. |
| wait_for_batch_on_idle | False initially: dispatch an eligible group immediately when the WAL slot is idle. Enable deliberate idle batching only against a measured latency target. |

WAL busy time naturally accumulates prepared requests. On the next available
turn, take the largest FIFO prefix that fits both size limits. A record that
would overflow a nonempty group starts the next group; do not reject it merely
because it does not fit the current prefix. A single oversized record fails
before append and consumes no revision. Check final sizes before committing any
tentative revision assignment. If final envelope sizing shortens the prefix,
return the suffix in order and decide it again after the preceding I publication.
Rebuild staged ingestion/results for the final prefix before append; no staged
suffix can become visible through the earlier group.
The existing public WAL validates complete groups; Engine must never use group
rejection as a partially committed split mechanism.

Thresholds and deadlines make a group eligible; they do not grant an occupied I/O
slot. Once either size threshold is reached, or the next record would exceed it,
stop intentionally collecting. Expiry of the oldest eligible request's deadline
also stops collection. New arrivals never reset that deadline. With idle waiting
disabled, a single request is eligible immediately. Dispatch eligible histories
fairly; measure excess wait caused by busy I/O or encoding separately from deliberate
batch wait. Do not describe max_group_wait as an end-to-end latency guarantee.

Request-independent payload work can run ahead of the current fsync. Revision,
original result, and observed_checkpoint are fixed only by the table owner.
The original digest describes ordered input/schema/operation kind, not assigned
revision or result. Compute it during preparation without rereading base data.
Persist exactly that digest in the finalized envelope. Do not hash raw Arrow
buffer layout as logical content identity.

Each backend synchronized write records request count, mutation rows, encoded
bytes, deliberate batch wait, ready-queue wait, encode time, lease wait, and
write/fsync time. Report group fill ratios and small-table latency under a hot
large-table workload. A group is a synchronization unit, not a cross-operation
transaction. Cross-history physical group commit is outside this independent-backend design.

### Encoding allocation policy

The WAL codec streams borrowed mutation metadata and hex PK bytes into JSON. It
copies the prepared IPC bytes into the final envelope. These are implementation
costs, not measured bottleneck rankings. Reuse schema/column bindings and combine
required checks with conversion/key/IPC work. Retain checked IPC once per request;
do not encode it again for group sizing. Use owned byte buffers and bounded
reusable scratch through existing library APIs. Keep raw Arrow references for I
independent from the serialized buffer lifetime.

Reduce temporary strings/containers and full-buffer copies where the backend API
permits it. Do not claim zero-copy: a contiguous checked envelope or backend
framing may still require a copy. Measure allocations and copied bytes for long
PKs, wide rows, and high row counts before selecting a different representation.
A compact binary mutation codec is a separately versioned format change, beyond
the v2 duplicate-PK semantic change. It must preserve order, original results,
limits, checked decoding, and old-version recovery. No foreground old-row lookup,
duplicate sort/map, or duplicate-driven Arrow gather is introduced.

### Decision and publication

Before append, the owner validates schema/history again, determines each original
result, and assigns consecutive revisions after the last published I. Put uses
Succeeded and the input mutation count. Preserve other decided statuses for recovery;
this does not implement SQL conditions. Capture `observed_checkpoint` at decision.
Use the versioned digest prepared from ordered logical input, schema identity,
and operation kind. Field order follows schema order; dictionary layout does not
change logical value identity. Persist the original digest; recovery validates
content but does not generate a replacement result or digest.

Delegate large result-root construction and envelope encoding to bounded CPU
workers while the table owner retains its single decision turn. Publication and
queue locks do not span that work.

Prepare all publication storage before append: raw run objects, reserved RunStore
entries, the next immutable result root, and completion values. Staged raw records
remain invisible until I covers them. Only the commit owner replaces the result
root. Checkpoint installation must preserve newer results and I. No allocation,
encoding, callback, or I/O may first become necessary after a durable receipt in
order to publish that group. Allocation failures that cannot be recovered by a
Rust dependency are fatal process failures, not ordinary successful writes.

Move an owned semaphore permit and the sealed encoded group into the WAL blocking closure.
Keep a separate ingestion owner because the receipt contains no Arrow data.
The supervisor retains the JoinHandle until the synchronous call actually ends.
An async task cancellation cannot revoke that responsibility. Tokio cannot abort
an already running blocking call; see
[spawn_blocking](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html).

| Transition | Executor and retained values | Publication, error, and release |
| --- | --- | --- |
| Accepted -> Prepared | CPU worker owns input, schema, lease, and completion. | Private output only. Invalid input or queue exhaustion releases payload and lease and completes definite rejection. |
| Prepared -> Decided | Table owner holds all accepted leases, decided metadata, prepared ingestion, and next result root. | No public revision yet. Known pre-WAL failure consumes no revision. |
| Decided -> WAL in flight | Blocking task owns append and permit; table owner retains ingestion. | No later group for this table starts until outcome is known. |
| WAL in flight -> Durable | Executor validates receipt identity and exact group range. | Durability alone does not complete Put. Buffer references remain with ingestion. |
| Durable -> Ingested | Commit owner activates staged runs and swaps result root plus I under publication lock. | Complete prefix becomes visible to resolver and indexer. Complete all tickets and release leases outside lock. |
| WAL in flight -> Rejected | `AppendError::Rejected` proves no record from the group was written. | Remove staged entries, release owners, return original cause. Reuse tentative revisions only if WAL remains healthy; otherwise recover. |
| WAL in flight -> Unknown | WAL returned OutcomeUnknown; store is failed. | Retain IDs and uncertainty, fail shared writer admission, require close/recovery. Do not retry append or reuse revisions. |
| Any WAL call -> Panic | Supervisor observes panic/JoinError, including open/close fsync. | Fail the service, stop new work, and restart through recovery. Never turn panic into success or resume writes. |

A receipt mismatch or an impossible post-durability publication failure is a
service invariant failure. Keep WAL and operation identities for recovery. Never
report the group as rejected. Other accepted groups that demonstrably did not
enter WAL can still receive definite failure. An index failure seals new table
admission but does not revoke accepted Put completion at I.

## 6. Buffer ownership and raw runs

```rust
struct RawRun {
    id: RunId,
    schema: SchemaIdentity,
    record: Arc<DecidedRecord>,
}
struct RunStore {
    inner: Mutex<RunDirectory>,
}
struct RunDirectory {
    by_revision: BTreeMap<u64, Arc<RawRecord>>,
    pins: BTreeMap<PinId, RevisionInterval>,
    installed_through: u64,
    reclaimed_through: u64,
}
struct RunPin {
    store: Arc<RunStore>,
    registration: PinId,
    interval: RevisionInterval,           // Exclusive lower, inclusive upper.
}
```

`RawRecord` also represents Schema and result-only records so indexing cannot
skip sequence positions. Put payloads use RawRun. RunStore owns raw data
independently from index roots. Registration and reclaim share one mutex.
Pin registration cannot succeed for a reclaimed range. A ReadView registers its
interval while holding the publication lock, with lock order publication then
RunStore. No code takes these locks in reverse. Registration does no range walk;
enumeration occurs outside publication. Reclaim detaches bounded chunks outside
publication and releases their Arrow owners after unlocking RunStore.

The commit owner stages new entries before WAL. Entries above the captured I are
ineligible for all pins and iteration. On ingestion, I exposes the already
complete range. Checkpoint install updates coverage; reclaim later removes only
covered entries not needed by any pin. Newer staged entries survive that cleanup.

| Value | Owner and mutation | Last-use release condition |
| --- | --- | --- |
| Put input | Calling future until submission; accepted task thereafter. Immutable arrays. | Rejection, conversion replacement, or transfer to prepared run. Caller clones can outlive all service work. |
| PutTicket | Caller owns completion observer and ID; no payload ownership requirement. | Last observer drops; this does not release accepted work. |
| AcceptedWrite / PreparedWrite | Exactly one queue or worker owns mutable preparation metadata. | Definite failure or transfer to commit group. |
| CommitGroup | Table coordinator owns decisions/ingestion; executor owns append references. | Actual append outcome followed by publication or failed-service cleanup. |
| RunStore / RunPin | Store owns immutable raw records; pins prevent concurrent removal. | Installed C covers record and no applicable pin needs it. Escaped batches remain valid. |
| ReadView / IndexSnapshot | Readers share immutable base, roots, schema, and tail pin. | Last view/iterator owner releases each object; shared nodes survive other roots. |
| CheckpointInput / ArtifactBundle | Background task owns fixed pins, workspace, files, and descriptors. | Definite discard or installed handoff; cleanup errors retain cleanup ownership. |
| PendingPublication / PreparedInstallation | One checkpoint owner holds original CAS and prepared base/rebase. | Confirmed install, definite discard, or joined shutdown with recovery required. |

Arrow arrays, slices, child arrays, and dictionary values keep their actual
reference-counted backing buffers alive. Returning a raw ArrayRef is safe for
lifetime because this design does not attach an independent foreground quota
refund to a batch wrapper. Do not claim an exact allocation ledger from wrapper
drop or sum shared slice sizes as distinct allocations. A future externally
allocated buffer must tie its owner to the Arrow allocation itself. Maintenance
workspace permits cover temporary work only; data transferred into a published
base or retained artifact keeps its appropriate background ownership until release.

Queue capacity is a count limit. The only proactive Put rate policy is governor.
Schema/codec limits, queue bounds, lifecycle failures, and WAL component limits
still apply. No run-count admission cap or tail-memory quota exists. Slow Q/C or
old readers can retain growing memory. This is an explicit limitation.

### Maintenance feedback and sustained-service boundary

The base admission contract still uses governor for rate control and has no
foreground byte permit, predicted index credit, or exact tail-memory quota.
This is not a sustained-service resource-convergence guarantee. A short prepare
queue and Q=I do not imply that `(C,I]` is small. Advancing Q alone does not release
uncheckpointed raw data. Slow checkpoints and old ReadViews are separate debt sources.

Add fault feedback without changing accepted Put success: an unknown checkpoint
CAS, confirmed publication awaiting failed installation, or a terminal checkpoint
resource failure sets a table maintenance block. Reject new
submissions before ID allocation with MaintenanceBlocked and the cause. Already
accepted writes keep their WAL/I completion responsibility. Successful installed
resolution can clear its own transient block; permanent capacity failures require
explicit remediation. Preserve independent Closed/Dropped/index/WAL failures.
See the checkpoint service-state table for Q/C waiter behavior and recovery.

Progress must expose logical bytes and oldest-record age in (Q,I] and (C,I],
Q/I and C/I revision lag, age since C advanced, checkpoint phase/failure, result-
history usage, sampled WAL disk bytes, per-stage queue times, and retained old-view
debt where measurable. Revision differences alone do not measure work: batch
sizes differ. Sustained throughput requires stable debt over the observation
window, with Q and C advancing. Report slopes and peaks, not just final watermarks. Do not call logical WAL
bytes Arrow capacity or treat an old-view release as physical disk reclamation.

A bounded-backlog admission policy is a separate required extension before
claiming unattended sustained service. It is not silently enabled by this design.
Its minimum design/verification requirements are:

- Use conservative uncheckpointed byte debt and observed local WAL disk pressure,
  with explicit high/low thresholds and hysteresis. Keep per-table and shared
  instance pressure distinct. Include checkpoint health and terminal capacity.
- Stop new admission before acceptance, never abandon already accepted work.
  Derive completion headroom from maximum outstanding pipeline work and WAL/group
  bounds. Reserve maintenance execution capacity independently of that gate.
- Account for accepted-but-not-yet-ingested work and stale disk samples when
  deriving overshoot. Do not claim a hard disk bound from periodic observations,
  backend logical bytes, or unenforced `WalConfig` budget settings.
- Treat pinned old views separately: bytes at or below C can remain resident.
  No scalar `(C,I]` watermark can impose a hard RSS bound on those references.
- Test remote stalls, impossible full rewrites, long readers, and recovery below
  the low threshold. Define settings/defaults and the failure mode in common::config
  when this extension is authorized; never emulate it with per-buffer permits.

Until that extension is implemented, deployment scope is a capacity-managed
workload within the verified full-rewrite/history envelope. Operators can stop
admission, inspect progress, and resume only after the relevant debt/fault clears.
The current docs do not present governor alone as sufficient feedback control.

## 7. Original results and resolution

```rust
struct RetainedResult {
    operation: OperationId,
    digest: [u8; 32],
    original: OperationResult,
}
struct OperationResolution {
    history: LogIdentity,
    retained_from: u64,
    retained_through: u64,
    state: OperationState,
}
enum OperationState {
    Pending,
    Committed(RetainedResult),
    NotCommitted,
}
```

Retain every decided Data result throughout the active history, including rows
later overwritten and result-only decisions. Track coverage of Schema positions
without inventing an operation for them. Empty history reports `[0,0]`; nonempty
coverage is `[1,I]`. Checkpoints preserve this entire interval. No expiration or
history rollover is introduced.

Incremental checkpoints store original results in immutable segments and index
them by operation ID and revision. Updating one PK can grow persistent result
storage while its live row count stays constant. Installation releases covered
in-memory results after the new directory roots can serve lookups. Admission
limits outstanding work and retained bytes. The lifetime revision and operation
counts are diagnostic values. Each checkpoint verifies continuous coverage
through its target and enforces its workspace and artifact budgets.

**Upgrade compatibility.** The deprecated `checkpoint.max_result_records`
setting is accepted and ignored. `MaintenanceSample.result_capacity` reports
zero for no lifetime count limit. The WAL and checkpoint formats are unchanged.
After a history crosses its old configured limit, an older binary can reject
new writes, checkpoint construction, or replay of the outstanding WAL tail.

The resolver checks the history and availability, then pending work and the
published result root in one coherent state. Pending wins over absence. A WAL
receipt not yet published at I still resolves Pending. A committed result
preserves the original status, revision, affected rows, digest, and checkpoint.
It does not substitute today's C. Absence means NotCommitted only if coverage is
complete, no matching task can later decide, and WAL is healthy. An uncertain
append or incomplete recovery returns an error. Known preparation rejections
need not persist a result; after completion, complete coverage proves absence.
Repeating Put always creates a new operation.

## 8. Tasks, close, and recovery

Preparation, WAL calls, index construction, and checkpoint construction use
separate bounded execution capacity. Acquire CPU/blocking permits before
scheduling work, not inside an unlimited set of queued blocking tasks. Worker
limits and maintenance limits come from `common::config`. Account for dependency
thread pools when configuring Vortex and WAL. Timers and remote retry waits do
not retain scarce execution slots. Accepted buffers and unresolved publication
state still retain their owners.

Close runs once in a service-owned task:

1. Seal Engine and all table admission, including DDL and new ReadViews.
2. Stop new periodic checkpoint/index scheduling and wake waiters.
3. Drain accepted preparation and per-table work through their ordinary outcomes.
4. Join actual WAL calls and commit publication, even if their callers disappeared.
5. Join or safely finish background work. Preserve unresolved CAS identity until
   requests have ended; follow the checkpoint shutdown protocol.
6. Detach current runtime roots outside publication locks. Existing read pins live on.
7. Close the shared WalStore after all consumers have stopped. Join all owned tasks.
8. Return a stable CloseReport, including unresolved publications and cleanup errors.

Close does not require Q=I or a new checkpoint. It cannot pretend to finish a
blocked fsync by dropping its JoinHandle. Repeated close joins the same task.
`Drop` may signal shutdown but cannot provide its awaited completion guarantee.
DROP uses a separate retirement worker and never closes the shared WAL for other
tables. Retired state waits for accepted work and read pins before local deletion.

Startup keeps admission closed. Load Catalog and exact checkpoint authority,
prepare a complete private base/results state, replay WAL `(C,L]`, and validate
business schemas, PK equality, operation uniqueness, mutations, and original
results. Start private Q=C and I=L. Successful EOF is insufficient. Only after
Engine replay is complete call existing `finish_recovery(reader)`. Activate all
required runtimes only after startup succeeds. Background indexing then advances
Q. Failure discards private state and closes the store; do not serve partially
recovered tables. See [checkpoint recovery](checkpoint-design.md#8-recovery-and-shutdown).

### Execution capacity and release work

Composition partitions execution capacity for these stages. Derive limits in
common::config and include dependency-owned threads in the instance CPU budget.
A foreground saturation event must not consume the reserved checkpoint lane.

| Stage | Capacity and ownership rule |
| --- | --- |
| Preparation and envelope encoding | Shared bounded CPU capacity and bounded per-table queues. No table owns a dedicated thread. Finalization receives fair turns so accepted groups can complete. |
| WAL I/O | One managed physical-write slot initially; permit lives until the real synchronous call ends. CPU encoding runs outside it. |
| Index | Reserved CPU turns, bounded microbatches, and per-history coalesced demand. |
| Checkpoint build/rebase | Independent reserved CPU turns and background workspace; upload/resolve waits release CPU capacity. |
| Object I/O | Bounded upload/read requests and transport pools, independent of CPU permits. |
| Bulk release | Bounded cleanup queue on managed blocking capacity; large root/buffer/file destruction occurs outside async workers and publication locks. |

Do not detach cleanup jobs when the queue is full. Keep the retired owner in its
existing service/task state until cleanup capacity is available; stop generating
more background retirement debt if its budget is exhausted. Close drains and
joins cleanup as well as active execution. Escaped user-owned Arrow references
can be dropped on the caller's thread; the service controls only its own bulk
release. No generic allocator quota is implied by this scheduling rule.

### 8.1 Background request and scheduling framework

Composition owns one `MaintenanceScheduler` for the Engine instance. It combines
per-table request state with separate index CPU, checkpoint CPU, and bounded
object-I/O capacity. Use Tokio primitives and standard collections. Do not add a
general task framework or spawn a new service task for every Put or timer tick.

```rust
struct MaintenanceScheduler {
    registry: Mutex<SchedulerRegistry>,
    wake: Notify,
    index_slots: Arc<Semaphore>,
    checkpoint_slots: Arc<Semaphore>,
    shutdown: ShutdownSignal,
    // The supervisor task owns all running async/blocking JoinHandles.
}
struct SchedulerRegistry {
    tables: HashMap<LogIdentity, TableWork>,
    index_ready: VecDeque<LogIdentity>,
    checkpoint_ready: VecDeque<LogIdentity>,
    timers: BinaryHeap<Reverse<RetryDeadline>>,
    closed: bool,
}
struct TableWork {
    runtime: Arc<TableRuntime>,
    index: WorkSlot,
    checkpoint: WorkSlot,
    requested_i: u64,
    checkpoint_minimum: Option<u64>,
    checkpoint_task: Option<Arc<CheckpointTask>>,
    next_checkpoint_at: Option<Instant>,
}
enum WorkSlot {
    Idle,
    Ready,
    Running { turn: u64 },
    Paused,
    RetryAt { turn: u64, deadline: Instant },
    Failed,
    Stopped,
}
struct CheckpointTask {
    id: CheckpointTaskId,
    state: Mutex<CheckpointTaskState>,
    progress: CheckpointWatch,
    // State owns fixed input, artifacts, or PendingPublication for its phase.
}

impl MaintenanceScheduler {
    fn request_index(&self, table: &LogIdentity, ingested: u64);
    fn request_checkpoint(&self, table: &LogIdentity, minimum: RevisionToken)
        -> Result<CheckpointTicket, EngineError>;
    fn resume_publication(&self, table: &LogIdentity, publication: PublicationId)
        -> Result<CheckpointTicket, EngineError>;
    fn close(&self)
        -> impl Future<Output = Result<MaintenanceCloseReport, EngineError>> + Send;
}
```

Each active or draining table reserves one registry entry during lifecycle
prepare. Bound the registry by the configured live-history capacity, including
DROP work still draining. Each lane has at most one ready entry per table.
The timer heap has at most one live deadline per table/lane; replacing a deadline
must remove its old entry or compact bounded stale entries. Do not accumulate
one timer node per failed attempt. This bounds scheduling metadata by registered
histories, not by Put count. These are task/count bounds, not foreground byte
permits. Failure to reserve a lifecycle slot rejects table preparation.

`request_index` is an internal synchronous notification after I publication.
It raises requested_i monotonically under the scheduler mutex. Idle becomes
Ready and is queued once. Ready/Running requests coalesce. Paused requests remain
recorded until checkpoint resumes Q. Failed/Stopped tables cannot start new
builds. A registered table never loses an index request because a channel is
full. After unlocking, signal Notify. All actual work reads fresh runtime state;
the requested watermark is a hint, not an alternative I/Q authority.

The dispatcher registers its notification waiter before inspecting ready work
and timers, then rechecks after each wake. With
[`Notify`](https://docs.rs/tokio/latest/tokio/sync/struct.Notify.html), use the documented
registration pattern, including enabling a Notified future where required.
Signals can coalesce because ready state persists under the registry mutex.
Completion always checks for more eligible work before setting Idle. A concurrent
new request either changes the current slot or sees Idle and queues it. Verify
both race orders; a naked `if Q < I { notify }` without retained ready state is
insufficient.

The dispatcher rotates ready tables fairly. It uses `try_acquire_owned` on the
appropriate lane before spawning a turn, using
[`Semaphore`](https://docs.rs/tokio/latest/tokio/sync/struct.Semaphore.html).
If capacity is unavailable, retain the
ready entry and wait for a completion notification. Do not spawn tasks that wait
for permits in an unbounded Tokio blocking queue. Move permits into the actual
blocking closure for CPU work. Async object stages use bounded I/O turns; they
do not consume an index or checkpoint CPU slot while waiting for the network.
The supervisor retains every JoinHandle and inspects all errors/panics.

An index turn builds a bounded microbatch of consecutive complete revisions.
Capture a fixed upper I and process from Q+1 in order. Bound the turn by revision
count, logical input bytes, and elapsed CPU-work budget, as detailed in the
[index design](write-path-index-design.md#6-q-publication-and-readview). Select an
initial bounded prefix, then stop at a complete revision boundary when the CPU
budget expires. Publish one complete resulting prefix; never a partial revision.
A single admitted record can exceed the soft per-turn budget. Record that overrun
and finish it cooperatively; hard input and background workspace limits still
apply. This gives fairness between turns, not hard preemption within a large Put.

The worker returns tagged private roots and the actual target to the supervisor.
The supervisor validates the captured base/Q/epoch and swaps all roots/Q once.
If Q<I afterward and no pause/failure intervened, enqueue the table at the back.
The turn ID prevents stale completion from clearing a newer running slot. Check
cancellation during private work, but join the actual closure before releasing
owners. A stale epoch is a discard/reschedule, not a permanent index failure.
Track revisions, rows, bytes, CPU time, publications, notifications, and queue age
per turn. Microbatching does not change Put completion at I.

Checkpoint triggers are interval expiry, uncheckpointed logical WAL-byte debt,
and explicit requests. Use cumulative committed logical bytes and the installed
prefix's cumulative bytes to track debt; concurrent I must not be lost when C
advances. These are trigger measurements, not physical disk or memory limits.
Index completion wakes a checkpoint waiting for its minimum revision to reach Q.
Timers do not poll each table in a tight loop.

`request_checkpoint` returns an observer immediately. A foreign-history token or
closed service fails before acceptance. An already covered target completes at C.
A target above current Q waits for Q without pinning a growing input. Compatible
requests coalesce to the maximum minimum target. If an existing fixed checkpoint
cannot cover a new request, retain a follow-up minimum; never enlarge or replace
the in-flight target. The ticket pins only observation state. Dropping it does
not cancel publication. Requests during a terminal checkpoint failure report its
cause; they do not bypass retry limits. This internal control capability belongs
on the concrete Engine/controller, not as a second checkpoint policy trait.

### 8.2 Checkpoint turns and retained state

Only one execution turn can hold a given CheckpointTask's mutation right.
The task registry retains its phase state between turns. A worker borrows owned
Arc snapshots and returns stage output; it does not become the only owner of an
uncertain publication. Clone immutable proposal references before I/O. Never
hold a task/registry/publication lock across I/O or await, and do not hold those
locks together. Workers return events; the supervisor performs short independent
state updates with turn/identity validation.

| Phase | Request/transition | Execution capacity and retained ownership |
| --- | --- | --- |
| WaitingForQ | Requested minimum exceeds Q; wake on Q change. | No worker or raw input pin. Retain minimum and observer state. |
| Build | Capture T and fixed input; reserve workspace; construct artifacts. | Checkpoint CPU turn plus background leases. CPU work is bounded before scheduling. |
| Upload | Upload immutable artifacts and frozen manifest. | Async I/O permits. Artifact/file owners remain in task state. |
| PrepareInstall | Pause Q, join old builder outside locks, rebuild survivor roots. | Awaiting join holds no CPU slot; rebase obtains checkpoint CPU capacity. Input and pause remain owned. |
| Publish / Resolve | Issue or resolve the exact CAS. | Async I/O permits; no CPU slot while waiting. PendingPublication remains in the task registry. |
| RetryAt | Transient failure within retry policy. | Timer only; release execution permits, retain necessary artifacts/install state and any Q pause. |
| Unresolved | Active retry window exhausted with unknown outcome. | Retained publication, Q pause, and table admission block. Explicit resumption uses the same identity; no automatic fresh proposal. |
| Install | Exact confirmation permits prepared pointer/root swap. | Short publication operation; destruction occurs after unlocking. Preserve newer I/results. |
| Reclaim | Installed C and consumer floors authorize WAL work. | Managed WAL blocking permit. Failure retries this phase, not Build or Publish. |
| Complete / Failed | Notify observers and release eligible owners. | Cleanup failures remain bounded cleanup work with visible debt. |

An execution slot is not an ownership lease. Network waits, retry delays, and
an unresolved publication release scarce workers but can retain substantial
memory/files. Background budgets must cover that retention. Report phase,
target, retry deadline/count, retained bytes, and error category. Keep operation,
publication, and table identifiers in logs; avoid unbounded metric labels.

If `checkpoint.publish=false`, a build produces a LocalReady bundle for an
explicit local consumer. It never enters Publish/Install, advances C, or reclaims
WAL. Retain at most one bundle per table until the consumer releases it or Close
joins cleanup. Automatic build mode must have such a consumer; otherwise reject
the configuration rather than silently retaining unconsumed artifacts forever.

Close disables new external requests and periodic triggers. Internal completion
notifications remain usable until all accepted commits and running turns end.
Index work need not catch up to I before close; retained WAL protects recovery.
Stop private builds cooperatively, join the actual closures, and resolve/report
checkpoint publication according to the checkpoint shutdown protocol. Keep the
dispatcher/completion receiver alive until every started task is joined. Only
then release registry entries and close the shared WAL. A dropped checkpoint
ticket, closed notification sender, or aborted wrapper task is not proof of
completed background work.

Required scheduler tests use fake time and explicit worker barriers:

- Thousands of I updates for one table occupy one ready slot, not thousands of tasks.
- Race request/completion and notify/wait registration; every eligible prefix progresses.
- A hot table requeues after a bounded complete-revision microbatch; a slow upload cannot occupy index CPU slots. Test a single record larger than the soft budget.
- CAS retry delay releases execution capacity while preserving its proposal and Q pause.
- Unknown CAS seals only new submissions for that table; accepted tickets still finish at I and uncovered Q/C waiters receive the retained publication status.
- A manual target beyond an in-flight checkpoint schedules a successor without changing fixed input.
- Q pause rejects a stale build; unpause wakes retained index demand exactly once.
- Close with blocked CPU/WAL calls waits for real completion after callers drop tickets.
- Timer/ready metadata stays bounded across repeated retries and DROP/recreate cycles.

## 9. Data structures and dependency decisions

The following list is the implementation choice, not a claim that dependencies
are installed or compatible. Prefer these public implementations over custom
trees, bitmaps, channels, or token buckets. Pin compatible versions and minimal
features when their implementation stage starts.

| Need | Implementation | Project-owned contract and verification |
| --- | --- | --- |
| Persistent PK, ordered roots, dictionaries, page directories, result roots | `imbl::OrdMap`, with a thread-safe shared-pointer configuration | Immutable values and path updates; compile Send/Sync bounds and old-root retention. No hand-written balanced tree. |
| Dense page membership | `roaring::RoaringBitmap` | Restrict values to one 65,536-row domain; checked portable decoding. No custom Roaring codec. |
| Sparse page/range payloads | `Vec<u16>` and `Vec<Range<u32>>` | Small format-specific encoders and checked ordering only. |
| Pending IDs, checkpoint winners, optional private microbatch final mutations | Standard `HashMap` | Exclusive owner or short lock; no foreground duplicate-key map or concurrent-map dependency. Optional index reduction uses bounded background scratch. |
| Run directory and active pin registry | Standard `BTreeMap` | Mutable service directory, not a persistent snapshot root. |
| Bounded work queues, completion, notifications, joins | Tokio bounded mpsc, watch/oneshot, Semaphore, and supervised task handles | Service retains accepted tasks; close joins actual work. No custom executor framework. |
| Rate admission | governor direct limiter | One instance-wide state and one check per batch. |
| Prepared IPC/envelopes and reusable encoding scratch | Standard `Vec<u8>` / `Arc<[u8]>`, existing Arrow and backend APIs | Sealed validation context; explicit serialized-buffer ownership. No unbounded buffer pool or assumed zero-copy backend. |
| Payload and persistence | Existing Arrow 59.3.0 and synchronous raft-engine 0.4.2 | Preserve pinned types and WAL contract. |
| Checkpoint row gathering | Upstream Arrow selection kernels compatible with Arrow 59.3.0 | Gather final winners during background file layout; no duplicate-driven foreground gather. |
| Checkpoint encoding / Dynamic | Vortex 0.90.0 and parquet-variant 59.3.0 | Physical Arrow/Variant file round trips use the project codec. Dynamic input conversion has a separate admission gate. No native Go bridge. |
| Temporary files, digests, random identities | `tempfile`, RustCrypto `sha2`, `uuid` v4 APIs | Checked sizes; immutable content identity; persistent uniqueness. `tempfile` currently exists only as a dev dependency. |
| Remote I/O | Upstream Rust S3-capable adapter with atomic conditions | Select at the object adapter stage; verify retry, range, multipart, and cancellation behavior. Do not implement HTTP/S3 from scratch. |
| Bloom | Optional; deferred dependency choice | Use an established implementation only after hash/seed/format and no-false-negative tests. Disabled output remains a complete checkpoint. |

The inspected [imbl documentation](https://docs.rs/imbl/latest/imbl/) describes
structural sharing for its ordered map. The selected crate must be built with
thread-safe pointers, not an Rc configuration. The
[roaring API](https://docs.rs/roaring/latest/roaring/bitmap/struct.RoaringBitmap.html)
provides checked portable serialization. Implementation must still enforce Kivo
domains and allocation bounds. Do not serialize library tree nodes as a disk format.

Current additional pin: `sha2 = 0.10.9` with default features disabled. Catalog
uses [SHA-256](https://docs.rs/sha2/0.10.9/sha2/) for the normalized TableSpec
fingerprint. This adds no Arrow types. The schema parser enables serde_json's
`unbounded_depth` API only after applying its own bounded wire-depth check.
`tokio = 1.53.2` directly enables rt, sync, and time. Ticket observation uses watch
and deadline timers; no runtime is constructed per request. The
[Tokio features](https://docs.rs/tokio/1.53.2/tokio/#feature-flags) also include
fs, io-util, and rt-multi-thread through the Vortex dependency.
`governor = 0.10.4` enables only std. PutAdmission uses a direct limiter with
a monotonic clock and shared state across clones. Configuration derives the
nonzero u32 rate or the disabled state before constructing its quota. The
[governor direct API](https://docs.rs/governor/0.10.4/governor/struct.RateLimiter.html)
performs one immediate check per batch. The pinned crate also brings its std
support dependencies; this adapter does not use governor asynchronous waits.
Neither component proves accepted-work ownership or full Engine integration.
`vortex = 0.90.0` disables defaults and enables files, parquet-variant, and tokio.
`parquet-variant = 59.3.0` disables direct defaults. The Vortex Variant adapter
enables its default simdutf8 feature transitively. All Arrow crates resolve to
59.3.0. The file codec uses an injected execution handle. Composition must keep
that executor alive and bound both codec calls and dependency CPU work. The
upstream Tokio adapter runs CPU closures on Tokio workers; it alone does not
provide the required bounded maintenance execution policy. Compiled smol and
async-fs support does not authorize a second application runtime.
`imbl = 7.0.0` disables default features. The
[thread-safe OrdMap](https://docs.rs/imbl/7.0.0/imbl/struct.OrdMap.html) backs
PostingDirectory. Immutable Arc page values retain prior generations.
`roaring = 0.11.5` directly enables only std. Vortex also enables its default
feature, which selects std. PostingPage uses the portable library format. It
checks payload bytes, container count, header offset, cardinality, full input
consumption, and the 65,536-row page domain. Memory run and file domains remain
separate. This proves the local directory/page contract, not full index roots,
Q publication, or checkpoint installation.

The project tests typed Dynamic conversion through real WAL restart and Vortex
files. Fixed fields, nested child metadata, container NULL, logical NULL, and
empty containers retain their meanings. Full Engine lifecycle and publication
integration remain open gates.

## 10. Testable acceptance scenarios

| ID | Setup and trigger | Required observation |
| --- | --- | --- |
| W1 | Fake governor clock; rate 2; submit to two tables. | Two total burst accepts; third RateLimited with no ID/lease/WAL change; refill at 500 ms; idle burst capped at two. Zero disables checks. |
| W2 | Invalid schema or full queue after a successful rate check. | No rate refund. No revision. Definite error; accepted preparation failure remains observable on its ticket. |
| W3 | Drop unpolled Put; race queue admission with Close; drop ticket after acceptance. | First has no acceptance; race has exactly one verdict; accepted task completes without its observer. |
| W4 | Block actual fsync, then close and cancel close waiter. | No early buffer/permit release; service-owned close still waits and joins. Fsync panic fails the whole service. |
| W5 | Retain sliced batch, dictionary values, child array, and old view across install/Close. | Values stay readable. Backing owner releases only after the last Arrow consumer. No duplicate quota claim. |
| W6 | Prepare out of order; include repeated PKs and invalid overwritten/winning values or PKs. | Last mutation wins in one revision; affected_rows counts input mutations. Any invalid row rejects without a revision. WAL and recovery preserve all ordered mutations and the original result. |
| W7 | Lose append response; restart; resolve original operation. | Unknown is never rejection; recovered result/digest/checkpoint are exact; Put retry would be a new operation. |
| W8 | Pause ingestion after WAL receipt; resolve pending ID and an absent ID. | Pending until I; no false NotCommitted during unknown or incomplete coverage. |
| W9 | DROP then recreate same name while old work runs. | New identities; old tickets finish in old history; old handles fail new calls. Abort DROP cannot reopen a closed service. |
| W10 | Dynamic sparse/heterogeneous fields and all NULL/container cases through WAL and checkpoint. | Values and types survive. Unsupported types fail without fallback or business append. |
| W11 | Duplicate ratios from zero to high; wide/Dynamic batches; result-only and Schema records. | No duplicate-specific foreground hash/sort/gather. Non-data revisions remain continuous. Measure validation, encoding, sync, CPU, allocations, latency, and throughput with Q/C progress before performance claims. |
| W12 | Accept a write, expire its ticket wait, then complete it after another independent write. | Deadline reports the original ID; resolution returns the original outcome. No automatic replay/overwrite occurs. Document that dropping a plain put Future can lose its ID. |
| W13 | Submit A then B on one thread; hold A's preparation until B commits. | B receives the earlier revision and A can overwrite B. Waiting for A before submitting B enforces causal commit order without awaiting Q. |
| W14 | Hold one table in fsync; prepare/encode other tables and later input for the same table. | CPU work overlaps I/O; one undecided prepared FIFO and at most one decided group per history; no same-table revision/I reorder. Physical writes remain fairly dispatched and bounded. |
| W15 | Healthy short queues but prolonged C lag, retained readers, or single-PK result growth. | Expose distinct debts and capacity failure. No claim of resource convergence from governor or Q=I; terminal maintenance blocks preserve accepted completion. |
| W16 | Use fake time; vary group limits, continuous arrivals, idle/busy WAL, and one oversized record. | Fixed oldest deadline; no extra idle delay by default; FIFO prefixes fit exact encoded limits. Oversized record rejection leaves revisions continuous. Measure delay separately from slot contention. |
| W17 | Finish encoding while Close, recovery, or retirement changes WAL state. | Final state recheck rejects stale input before backend mutation; Close joins entered calls and real CPU work. Post-write failure is unknown, never rejection. |

These are required future tests. This documentation task does not claim they ran.

## 11. Related systems and interpretation

These references distinguish asynchronous calling, durability, and visibility.
They do not replace Kivo's publication or failure contracts.

| System | Relevant contract | Kivo implication |
| --- | --- | --- |
| [RocksDB writes](https://github.com/facebook/rocksdb/wiki/Basic-Operations) and [pipelining](https://github.com/facebook/rocksdb/wiki/Pipelined-Write) | Synchronous API calls can use different sync policies; internal WAL/memtable pipelining is another choice. | An async Future does not weaken the required durable WAL/I acknowledgment. Our current WalStore does not gain pipelining from worker count. |
| Elasticsearch [translog](https://www.elastic.co/docs/reference/elasticsearch/index-settings/translog) and [refresh](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/refresh-parameter) | Default request durability syncs primary and allocated replica translogs; search visibility has a separate refresh barrier. | This supports separating I and Q conceptually. Replica durability is not equivalent to Kivo's local WAL or complete remote checkpoint C. |
| [ClickHouse async inserts](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts) | Buffered insertion can wait for successful flush, or acknowledge buffering with weaker failure feedback. | Acceptance-only tickets must be clearly distinguished from successful Put. Do not use buffering as evidence of durability. |
| [SlateDB writes](https://slatedb.io/docs/design/writes/) | A write handle can separately await durability in object storage. | Handle/observation separation is useful; remote WAL durability is not Kivo's checkpoint C. |

## Native primary-key Delete and partial Update

The public Writer accepts an Arrow batch for each operation. Delete requires the
top-level columns containing the complete primary key. Update requires those
columns and at least one other declared column. The key columns locate a row.
A nested key uses its containing struct as a locator. Each supplied non-key
column replaces its complete value, including a nullable value set to SQL NULL.
Omitted columns preserve their previously committed values.

One table commit owner serializes decisions on an immutable snapshot through I.
Delete checks exact membership. Update fetches old rows only for matched keys.
Both skip absent keys. The first occurrence of a present key in a Delete counts
once. Each matched row in an Update counts, and later occurrences win. Even a
zero-match request commits one result. Repeated observation of its ticket or
resolution of its operation ID returns the original result. Validation,
old-row lookup, or resource failure before WAL leaves the revision unchanged.

### Native request sizing

The writer checks lifecycle state before sizing an input and again under the
admission lock. The retained input cost counts shared Arrow allocations once.
The materialization cost counts logical values at their selected positions.
Fixed-width dictionary values cost their width per index. Variable-width values
use the referenced offsets. Both costs contribute to the reservation.

Partial Update resolves the patch ordinals and stored row locations once.
For each output column, the same source and positions determine both the size
estimate and the Arrow gather. Retained lookup batches contribute their memory
once. Each selected stored value contributes once per output occurrence.
The writer reserves this bound before constructing the output batch.
