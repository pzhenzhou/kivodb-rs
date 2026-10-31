# Rust Checkpoint Design

Scope: This document describes the full v1 checkpoint path, which remains active.
The [index refactor](../index-read-write-design.md) and
[persistence format](index-persistence-format.md) define its replacement.
The [incremental checkpoint proposal](incremental-checkpoint-design.md) is
historical. Its version-run merge and v1 conversion are not new-format requirements.
New flushes persist prepared visibility; independent compaction does not advance C.
The original publication identity, result coverage, confirmation, installation,
and reader protection contracts remain required.

Status: Detailed design. Explicit remote publication and installation are
implemented within the [current publication boundary](checkpoint-publication.md).
Automatic WAL reclaim and private recovery are implemented within the
[recovery and maintenance boundary](recovery-maintenance.md).

The [write design](write-path-design.md) owns Engine state and accepted work.
The [index design](write-path-index-design.md) owns immutable roots and row
versions. The [WAL design](wal-log-design.md) owns synchronous persistence and
recovery confirmation. This document owns the transition from a fixed Q prefix
to a confirmed, installed C prefix.

Implemented local proposal details are in [local-checkpoint-format.md](local-checkpoint-format.md).
LocalReady alone does not establish the remote protocol described here.

## 1. Authority and scope

The first implementation performs a bounded full rewrite. It does not reuse data
files incrementally or implement external merge spill. A complete immutable
manifest publishes data, indexes, schemas, visibility, and original operation
results. Uploading individual files does not make them authoritative.

One table has at most one checkpoint publication owner. The target T is a whole
revision with `C < T <= Q`; choose the captured Q in the first implementation.
Do not cut a batch at a mutation ordinal. Empty initial tables have a Catalog
prepared manifest at C=0. A result-only revision can produce a later checkpoint
with zero data rows.

Normal queries do not read WAL. Local success at I does not promise remote data
protection. Remote CURRENT confirmation alone does not advance local C. Only
successful local installation of the prepared state does that.

```mermaid
flowchart TD
    A[Pin fixed base and tail through T] --> B[Reserve bounded workspace]
    B --> C[Choose PK winners by full version stamp]
    C --> D[Sort winners and assign final file positions]
    D --> E[Build data, indexes, results, and manifest]
    E --> F[Upload immutable objects]
    F --> G[Pause Q; prepare independent survivor roots]
    G --> H[Freeze and issue original CURRENT CAS]
    H -->|Exact confirmation| I[Atomic install; advance C; resume Q]
    H -->|Unknown| U[Keep identity, resources, and Q pause]
    U --> H
    H -->|Definite rejection| R[Release private state; resume Q]
    I --> J[Authorize WAL reclaim through safe boundary]
```

I can advance throughout the normal build and Q pause. In Unknown or a blocked
installation state, only already accepted work continues; new table submissions
are rejected by the maintenance health gate. Put success still waits only for
WAL and I, never for checkpoint publication. Failure and resource debt remain
visible through progress and waiters.

## 2. Fixed inputs and owners

All declarations are interface sketches. Objects below are private implementation
types, not a frozen public SDK.

```rust
struct CheckpointInput {
    history: LogIdentity,
    schema: Arc<TableDef>,
    expected_base: BaseIdentity,
    base: Arc<BaseState>,
    target: u64,
    tail: RunPin,                         // (old C,T], never grows after capture.
    results: ResultSnapshot,              // Complete results/record coverage through T.
}
struct ArtifactBundle {
    input: CheckpointInput,
    publication_id: PublicationId,
    files: Vec<OwnedArtifact>,
    manifest: FrozenManifest,
    workspace: MaintenanceLease,
    temporary_space: TempSpaceLease,
}
struct PendingPublication {
    bundle: ArtifactBundle,
    original_parent: CurrentIdentity,
    condition: WriteCondition,
    current_bytes: Arc<[u8]>,
    installation: PreparedInstallation,
    outcome: PublicationOutcome,
    attempts: RetryState,
}
struct PreparedInstallation {
    history: LogIdentity,
    expected_base: BaseIdentity,
    target: u64,
    frozen_q: u64,
    pause: PauseIdentity,
    base: Arc<BaseState>,
    survivors: Arc<IndexSnapshot>,
    survivor_pin: RunPin,                 // (T,frozen Q].
    resident_metadata: MaintenanceLease,
}
enum PublicationOutcome { Unsent, InFlight, Unknown, Confirmed, Rejected }
```

CheckpointInput pins complete immutable state. Capture and pin registration use
the publication/RunStore lock order from the write design. Enumeration and memory
reservation occur after unlocking. An error releases the input pin and leaves
C/Q/I unchanged. ArtifactBundle has one mutable construction owner until frozen;
published bytes and descriptors cannot change afterward. PendingPublication owns
the exact CAS proposal and installation through uncertain outcomes.

| Resource | Owner | Release condition |
| --- | --- | --- |
| Old base and target tail | CheckpointInput | Build no longer needs source data and publication owner can safely release input. Old readers retain independent references. |
| Decode, key, winner-map, sort, and codec scratch | Build workspace lease | Actual CPU/codec work ends; retained output remains separately covered. |
| Temporary files and upload sources | OwnedArtifact plus temp lease | Upload/retry sources are no longer needed and deletion is confirmed. Failed cleanup retains debt. |
| Manifest and original CURRENT bytes | PendingPublication | Exact installation or definite discard; unknown is not discard. |
| New resident base and survivor roots | PreparedInstallation | Transfer to runtime at install, or definite discard. Release outside locks. |
| Published old base/roots | Old ReadViews and runtime until swap | Last reader/iterator reference; Close and DROP do not invalidate them. |
| Uncertain remote objects | Remote namespace and publication identity | No eager deletion. Future GC must prove they are unreachable. |

## 3. Bounded full rewrite

Use standard HashMap for the private PK winner map and Vec for sorting final
rows. Use upstream Arrow gather kernels and Vortex writers for data layout.
Use imbl and roaring as specified in the index design. No custom sort tree,
bitmap library, Arrow copier, or storage engine is needed. Kivo implements the
winner and publication rules around those libraries.

The target is fixed before any capacity wait. `common::config` owns all limits:
maintenance bytes, checkpoint memory/temp bytes, rows, rows per file, file count,
object bytes, decoded bytes, descriptor count, result-history bytes, and manifest
bytes. Existing settings provide only part of this set. Add derived/internal
limits or explicit settings when implementing their enforcing component; do not
claim today's configuration already enforces every bound.

Budget known allocations and conservative input/output bounds, including retained
descriptors and codec buffers. Validate dependency allocation behavior in the
codec feasibility stage. imbl nodes and dependency-owned pools do not supply an
exact process allocation meter. Report unmetered allocations; do not describe
maintenance permits as a hard RSS limit or a last-node-release accounting system.

Reserve enough background capacity for the build, retained output, and install
handoff to coexist. Keep worker scratch separately available for index progress.
Do not wait for another lease while holding all capacity needed to release it.
If a fixed input cannot fit the configured full-rewrite limit, fail with the
specific ResourceExhausted cause. Do not fall back to unbounded allocation or
invent foreground byte admission. A retry with unchanged impossible input is
not useful; expose the terminal limit until configuration or scope changes.

The builder executes these steps:

1. Load base PK entries and complete operation results using pinned object
   identities. Validate lengths, digests, typed schemas, revisions/stamps, and
   row domains. Cold secondary indexes are not inputs to a full rebuild.
2. Read bounded data batches as needed. Validate stored PK equality and source
   row positions before using them. Fail on I/O or decode error.
3. Apply raw mutations from `(C,T]` in revision and mutation-vector order to a
   private PK map. The greatest `(revision, mutation_ordinal)` wins for a full PK.
   A winning Delete removes the row. Schema/result-only records advance coverage.
4. Resolve all winners before sorting or assigning file locations. The ordered
   Put may contain multiple rows for one PK at the same revision; comparing only
   revisions is incorrect. WAL input ordinals are not final file ordinals.
5. Sort surviving rows by partition tuple, sort tuple, and full PK. Gather complete
   rows with their exact logical types and original winning VersionStamp.
6. Write bounded Vortex files. Allocate new immutable FileIDs and assign final
   ordinals. Pack small partitions without requiring one file per partition.
7. Build every persistent index from those final RowRefs and typed values. Record
   inclusive partition/sort/index ranges conservatively. Equal keys can span files.
8. Emit `AllVisible` for each winner-only file. Empty/result-only output has explicit
   empty descriptors and no data objects. Optional Bloom must declare full coverage.
9. Serialize complete original operation results through T, independently of row
   winners. An operation whose every row was overwritten still has its result.
10. Validate the complete manifest and artifact cross-references before upload.

The result directory covers `[1,T]`, with explicit Schema positions and one result
per Data revision. It preserves operation ID, digest, status, revision,
observed_checkpoint, and affected_rows. It never recomputes affected_rows from
checkpoint row count. With ordered Put, three input mutations can yield two final
PK winners and still have affected_rows=3. Results are not expired in this design.
A result-history limit requires a visible terminal cause; accepted writes keep
their completion contract, and new admission stops for this specific history
failure. Ordinary checkpoint workspace pressure is not a new tail-memory quota.

Full rewrite cost grows with the base, incoming tail, indexes, and retained result
history. A large table can exceed these bounds. This design makes no arbitrary
table-size or sustained-throughput promise. Performance acceptance must report
rewrite amplification and maintenance progress along with Put latency.

### Supported capacity and failure policy

For base data bytes B and new tail data bytes delta, a full data rewrite writes
approximately B+delta bytes, or `(B+delta)/delta` relative to the new data. This
is an algorithmic estimate, not a benchmark. Index construction, result history,
downloads, and decoded workspace add costs. Repeated overwrites can make final
row count small while result-history cost continues growing.

The supported envelope must specify base rows/encoded bytes, decoded row width,
index count/key width, retained operations/result bytes, maximum live old views,
worker/workspace/temp limits, and storage performance. No numeric supported
table size has been measured yet. A release claiming sustained service must
publish that measured envelope; configured `max_rows` alone is insufficient.

Before accepting a fixed build, compute checked conservative bounds for its
descriptors, winner map, sort, output, and result history. Expose utilization and
the exact limiting component. A temporary unavailable workspace can wait/retry
within its bounded policy. A fixed input proven unable to fit, or a completed
capacity check proving the next full rewrite cannot fit, enters CapacityBlocked
and stops new submissions. This protects against making a known impossible
checkpoint larger. It does not prove prevention of all threshold overshoot from
already accepted work; bounded-backlog feedback needs the separate headroom
design in the write document.

Do not retry an impossible build indefinitely or discard acknowledged data.
Remediation is a supported capacity increase with revalidation, an explicit data
migration, or a later incremental/spill implementation. Automatic history reset,
implicit table splitting, and result eviction are not remediation in this version.
Admission resumes only after that capacity cause is cleared. Retained successful
writes remain recoverable from WAL, subject to the stated local-volume boundary.

Benchmark continuous writes against several preloaded base sizes, including near
the measured envelope, while checkpoints run and C progresses. Include a
single-PK overwrite workload with a long result history and slow readers/remote
storage. Empty-base throughput or a held-index control cannot establish sustained
checkpoint capacity. Report C lag and write/rewrite amplification with latency.

## 4. Manifest and object I/O contract

Paths are scoped by independently allocated Rust database/table/history identity.
Use immutable publication-specific data/index/result/manifest keys and one table
CURRENT key. Catalog CURRENT remains a different authority owned by Catalog.

```rust
struct CheckpointManifest {
    format_version: u32,
    identity: CheckpointIdentity,
    parent: Option<BaseIdentity>,
    schemas: Vec<SchemaSnapshot>,
    data: Vec<DataFile>,
    indexes: Vec<IndexDescriptor>,
    visibility: Vec<Visibility>,
    results: ResultDirectory,
}
struct CheckpointIdentity {
    history: LogIdentity,
    generation: u64,
    checkpoint: u64,
    publication_id: PublicationId,
}
struct CurrentPointer {
    format_version: u32,
    history: LogIdentity,
    generation: u64,
    checkpoint: u64,
    publication_id: PublicationId,
    manifest: ObjectIdentity,
    fence_nonce: FenceNonce,
}
enum WriteCondition { IfAbsent, IfVersion(ObjectVersion) }
```

CheckpointIdentity contains only logical identity fields. The exact manifest
ObjectIdentity belongs in CURRENT and later parent references. This avoids a
self-referential hash inside the manifest body. Runtime BaseIdentity combines
logical identity with the verified manifest object descriptor.

ObjectIdentity contains key, opaque version when supported, exact length, and
SHA-256. Every data file also declares rows, typed physical schema, field mapping,
codec/version, decoded bounds, and original VersionStamp storage. Descriptors
must provide complete index/file coverage and no dangling row locations. Unknown
versions are UnsupportedVersion. Missing required objects or inconsistent
authority is Corruption, not an empty table.

The Vortex data codec preserves the complete Arrow schema in the metadata segment
`kivodb.arrow-schema/1`. Its bytes are an empty Arrow 59.3.0 IPC stream. The pinned
writer sorts metadata keys. Recovery compares these bytes with the encoding of
the manifest's physical schema. A different schema encoding needs a new segment
version. Recovery also checks row count and Vortex dtype before materialization.
It exports arrays with the explicit Arrow target schema. Default inferred export
can discard field metadata and is not sufficient for field identity or Variant.

An empty file still requires descriptor, schema, and dtype validation. Recovery
then constructs an empty Arrow batch directly. Vortex 0.90.0 cannot materialize
an empty canonical Variant. This branch preserves empty checkpoint semantics
without treating an I/O or decoding error as an empty relation.

The codec limits file bytes, schema bytes, rows, input buffers, and Variant work.
Variant framing checks bound recursive validation and reject child gaps, overlap,
and trailing bytes. Upstream APIs validate scalar values and dictionary content.
These checks do not bound compression scratch or decoded process RSS. Maintenance
owns concurrency and workspace limits. The object owner verifies the pinned
length and digest before recovery decoding.

Consumer traits live with manifest/checkpoint. The adapter supplies backend-neutral
values and implements atomic conditions. Composition injects it.

```rust
trait CheckpointObjects: Send + Sync {
    fn read(&self, object: PinnedObject, limit: u64)
        -> impl Future<Output = Result<OwnedBytes, ObjectError>> + Send;
    fn put_immutable(&self, key: ObjectKey, source: ReopenableArtifact)
        -> impl Future<Output = Result<ObjectIdentity, ObjectError>> + Send;
    fn compare_current(&self, key: ObjectKey, bytes: Arc<[u8]>,
        condition: WriteCondition)
        -> impl Future<Output = Result<ObjectVersion, ObjectError>> + Send;
}
```

Reads own their bounded output and retain pinned identity across retries.
ReopenableArtifact produces identical bytes and retains its file owner for each
attempt. Upload does not use unbounded read-all. Adapter concurrency, buffers,
multipart parts, and source file handles are bounded. A cursor over data takes
`&mut self`; a shared service takes `&self`. Close joins active adapter operations.
An individual dropped I/O Future can stop local transport work but cannot prove
that a remote conditional write did not commit.

Upload data/index/results first, then the frozen manifest, using create-only
conditions. If an immutable key already exists, compare exact content identity;
matching bytes permit reuse, different content is Conflict. HEAD-then-PUT is not
atomic create-only publication. Never perform an unconditional CURRENT overwrite.
Separate NotFound, PreconditionFailed, Unsupported, authorization/configuration,
transient I/O, ResourceExhausted, Corruption, and OutcomeUnknown.

## 5. Q pause and installation preparation

Complete all fallible base decoding and survivor-root construction before CAS:

1. Prepare the new resident base directory and result references from the frozen
   manifest under background limits.
2. Under the publication lock, validate history and expected installed base.
   Set a uniquely owned Q pause and increment root_epoch.
3. Join the old index builder outside the lock. Its old epoch cannot publish.
4. Capture frozen Q and pin surviving `(T,Q]` raw records. I may already be higher.
5. Build independent roots from empty by applying survivors in full stamp order.
   Do not attach old-base private roots or share old index nodes in this rebase.
6. Store PreparedInstallation with exact expected base, frozen Q, pause epoch,
   new base, complete survivor roots, and all resources needed for the swap.
7. Freeze original CURRENT body, expected parent, and opaque version condition.

Before CAS, any failure can discard this private installation and resume Q only
if the caller still owns the exact pause. Release owners outside the lock. A
stale cleanup action cannot unpause a newer handoff. The frozen Q and survivor
pin remain unchanged while I grows. No commit-group barrier or new foreground
reservation is introduced.

## 6. CAS, confirmation, and unknown outcomes

### Availability choice

Retain pre-CAS installation preparation and the Q pause for this first version.
This is an explicit availability tradeoff: a lost CAS response followed by a
remote outage can freeze Q for an unbounded wall-clock interval. A bounded retry
window does not bound query staleness. The health gate below limits further
accepted writes under that known fault; it does not make Q progress without
remote resolution.

| Alternative | Benefit | Additional protocol required |
| --- | --- | --- |
| Keep the prepared installation and pause Q | No fallible survivor rebase is first attempted after remote commit; exact handoff remains ready. | Expose paused visibility, block new submissions on unknown outcomes, and provide explicit resolution/recovery. Chosen here. |
| Continue Q on the old base during CAS confirmation | Local index progress survives remote uncertainty. | After confirmation, capture a new Q, pin its larger survivor interval, obtain bounded rebase capacity, invalidate/join builders, and handle failure after remote authority changed. |
| Maintain old-base and target-base roots in parallel | Can prepare newer survivors without a long final pause. | Dual root ownership, additional CPU/memory, ordered catch-up, and atomic generation cutover. |

Simply removing the Q pause invalidates PreparedInstallation. Supporting the
second alternative needs a separate ConfirmedNeedsRebase state with a defined
post-commit failure/recovery path and guaranteed retention of its larger input.
It may improve availability, but this design does not claim it is already safe
or implemented. Revisit it with measured pause duration and resource cost.

### Service behavior while publication is blocked

| Checkpoint condition | New Put | Accepted Put and visible reads | Q/C waits and resolution |
| --- | --- | --- | --- |
| Normal pre-CAS preparation/in-flight attempt | Allowed while ordinary admission checks pass. | Accepted writes complete at I; reads pin the existing Q. | Wait normally, with caller deadlines. |
| CAS outcome becomes Unknown | Set MaintenanceBlocked under the same admission gate; reject before ID allocation. | Already accepted writes retain ordinary I completion. Existing Q views remain valid. | Targets already covered by Q/C succeed; uncovered targets return MaintenanceBlocked with publication ID, phase, and watermarks. |
| Confirmed publication cannot install | Keep admission blocked and require installation completion or recovery. | Never retract an earlier Put success or roll back remote state. Old views remain pinned. | Uncovered barriers report RecoveryRequired or the specific installation cause. |
| Retry window exhausted | Keep the same blocked state and proposal; no silent retry loop. | No new accepted writes. Already accepted owners still drain. | Caller explicitly resumes exact publication resolution, or closes and performs fenced recovery. |
| Exact confirmation and local installation | Clear only this publication's block after install and resume Q. | Other health/lifecycle blocks still apply. | Reissue the barrier wait or observe progress; do not repeat Put. |
| Definitive non-divergent rejection | Discard private proposal, clear its pause/block, and resume indexing. | Accepted operations are unaffected. | C waits need a later checkpoint; Q can advance on the old base. Divergent authority requires recovery instead. |

Uncovered Q/C barriers return a typed current failure rather than waiting
indefinitely for a known unresolved remote dependency. This does not assert that
their target can never become queryable/checkpointed. Operation resolution still
uses complete healthy WAL/I state, including accepted work that finished after
the maintenance block. It does not classify those operations as rejected merely
because Q is paused. Scope the block to the affected table unless WAL/backend
failure requires a store-wide block.

The concrete maintenance controller exposes `resume_publication(history,
publication_id) -> CheckpointTicket`. It validates the exact retained task and
starts one bounded resolution window. It never changes target/parent/bytes or
submits a new checkpoint. Its ticket observes the same publication across caller
cancellation. If in-process resolution cannot proceed, explicit Close followed
by fenced startup is the recovery entry. A blind process restart is not proof
that the original CAS failed. Report pause age, phase, target, last error, and
next retry time in Progress throughout this state.

### Retry and installation protocol

The checkpoint owner alone retries its logical publication. Disable transport
retries for conditional writes, or audit them so a lost successful response can
never be reported as a definite rejection. Each logical retry retains the same
publication ID, bytes, objects, parent, and condition.

Use explicit attempt count, per-attempt timeout, and total active retry duration.
Metadata read retries belong to the publisher; callers do not nest another full
traversal retry loop. A default policy can use three read attempts and bounded
write-resolution turns under the configured operation timeout. Derive exact
settings in `common::config`; no unbounded loop is authorized by a timeout.
Retry delay releases execution capacity, but retains publication/install owners.
At the end of the active window, leave a visible unresolved state. Resumption
continues the same publication. It never constructs a new one to evade uncertainty.

| State/event | Owner action and visible state | Failure and release rule |
| --- | --- | --- |
| Building -> Uploaded | Builder freezes bundle; old C/Q remain usable. | Build/upload failure is pre-CAS; private cleanup can proceed. |
| Uploaded -> Prepared | Checkpoint owner retains new base/survivors and owns Q pause. | Preparation failure releases pause and private state. I is unchanged by the handoff. |
| Prepared -> InFlight | Issue original CURRENT CAS. | Timeout/cancel/transport failure after possible dispatch is Unknown. |
| InFlight -> Confirmed | Confirm exact pointer/manifest identity and complete referenced artifacts. | A successful upload or an unrelated matching checkpoint number is insufficient. |
| InFlight -> Rejected | First attempt proves precondition failure with no earlier uncertain attempt, or definitive lineage proves exclusion. | Discard private handoff and resume Q; divergent authority also requires recovery. |
| InFlight -> Unknown | Retain bundle, installation, and Q pause; seal new table admission. | Notify uncovered Q/C waiters with MaintenanceBlocked. No C advance, reclaim, rollback, or speculative artifact deletion. |
| Unknown -> Confirmed | Read exact target, or validate monotonic ancestry proving target committed. | Verify artifact identities; do not install over a divergent newer authority. |
| Unknown -> Unknown | Read old CURRENT, timeout, unreadable lineage, or retry precondition error alone. | None proves original rejection. Keep owners and report unresolved debt. |
| Confirmed -> Installed | Perform prepared atomic handoff described below. | A local failure cannot undo remote authority; finish install or recover. |
| Installed -> ReclaimPending -> Complete | Reclaim owner uses confirmed installed coverage and consumers. | Failed reclaim retries same boundary without republishing/reinstalling. |

Under monotonic parent-linked publication, a different exact-parent child at the
target generation excludes this proposal. An arbitrary descendant, missing
object, or old pointer does not. Unexpected writers/divergent bases stop new table
admission and checkpoint construction. Do not rebind the old bundle to a new
parent. If confirmation discovers a later authoritative descendant, recover that
authority instead of installing an older base as the current one.

Atomic installation takes the publication lock, checks history, expected base,
frozen Q, exact pause/epoch, and confirmation, then swaps base and survivor roots,
sets C=T, increments the epoch, and clears the pause. It preserves current I,
the write/query schema bindings, pending operations, and the result root through current I. Concurrent commits
must not be overwritten by the pre-CAS installation snapshot. No I/O, await,
allocation, range copy, or bulk destruction occurs under this lock.

Clear this publication's maintenance block in the same installation transition.
Do not clear a concurrent index failure, capacity block, Close, or DROP condition.

After unlock, notify waiters, release old roots/base ownership, advance RunStore
installed coverage, and wake indexing. Old ReadViews retain their old base/roots
and pins. Covered raw data releases only when no applicable pin needs it.
Remote success followed by an impossible installation invariant is
RecoveryRequired; no rollback or successful checkpoint wait is allowed.

Installation also checks lifecycle. A confirmed DROP cannot install into a
detached/recreated table. Stop further checkpoint phases for that retired runtime;
retain remote objects and resolve any in-flight publication before local cleanup.
Do not advance C or authorize checkpoint reclaim when installation was skipped.
Catalog retirement evidence governs eventual old-history cleanup. Pending DROP
may finish an already accepted handoff, but its waiters observe the DROP barrier
until Catalog resolves it. No path reopens admission after Close or final DROP.

## 7. WAL reclamation and object retention

Let each additional WAL consumer report an inclusive durable `safe_through`
revision in the same history. The authorized reclaim revision is the minimum of
installed C and all consumer boundaries. With no additional consumers it is C.
Normal queries and old ReadViews pin memory/base objects and are not WAL consumers.
Never use an operation's original observed_checkpoint as reclaim authorization.

Pass that exact token to `WalStorage::reclaim(ReclaimBoundary)`.
WAL maintenance persists the compaction command and monotonic metadata in one
synchronized LogBatch. Retirement remains unsupported. Use the managed
blocking executor, retain the permit until completion, and serialize against
conflicting recovery/retirement operations. Persist reclaimed coverage with the
compaction command as required by the WAL design. Retry failure at the same safe
boundary. A repeated or lower boundary is an idempotent no-op after implementation.

Logical reclaim does not prove physical disk release. `purge` must preserve files
needed by every live history. A dropped table needs durable tombstone, completed
accepted work, closed history activity, released relevant pins, and retention
expiry before retirement/deletion. One table never closes the shared WalStore.
Remote object GC is separate; retain old objects while old views can reference
them. Do not claim S3 space release from DROP or CURRENT replacement.

## 8. Recovery and shutdown

Startup uses exclusive local ownership and keeps all admission closed. Refresh
remote writer fencing before trusting a stable CURRENT: conditionally rewrite
the same logical pointer with a fresh fence_nonce and a new opaque condition
token. This does not advance checkpoint or manifest generation. An earlier
process's delayed CAS must use the old version and fail after the fence. If it
wins before the fence, re-read and fence the resulting authority instead. A
nonce prevents identical pointer bytes from reusing a content-derived version.
Fence catalog and active table pointers before enabling their mutations. This
protocol requires atomic conditional writes and suitable consistent reads; it
is not distributed leader election. Unknown fencing leaves startup closed.

Recover each active history as follows:

1. Load exact CURRENT, manifest, complete resident directory, schemas, and results.
   Validate parent/identity, limits, result coverage, and every required reference.
2. Open the existing WAL store. Backend physical recovery is the only physical
   scan. Do not add Inventory or a separate STATE protocol.
3. Supply RecoveryBaseline with confirmed C, generation, and complete schemas.
4. Replay `(C,L]` privately using the existing exclusive RecoveryReader. Validate
   operation uniqueness, original results, ordered mutations, schema transitions,
   and encoded PK equality. Reconstruct raw runs in original order; never call Put.
5. Finish private Engine replay and establish Q=C, I=L, empty tail query roots,
   and a usable base at C. Cold data/index payloads can load lazily only through
   checked pinned readers; missing/corrupt payloads never become empty results.
6. Call `finish_recovery(reader)` only after successful EOF and completed replay.
7. Activate service after all required histories and Catalog state are ready.
   Background indexing advances Q toward I with full stamp ordering.

An Engine replay failure must not call finish_recovery. Failure after WAL
confirmation but before activation keeps service closed and closes the store.
Recovery restarts from remote authority plus WAL, not from abandoned private
installation memory. If CURRENT committed before the crash, its T is the new
baseline even if the previous process never advanced local C. If it did not,
replay from the old C. Startup fencing prevents a delayed old proposal changing
that decision after recovery has begun.

An active manifest or WAL that is missing or has the wrong identity fails ordinary
startup. Unknown local histories are not silently deleted; only proven empty
aborted preparation histories can be retained as harmless leftovers. Resolving
nonempty orphan histories requires Catalog retirement evidence. Remote-only
recovery after permanent local-volume loss remains a separate capability; never
silently lose `(C,I]` by creating a new WAL.

Close stops new checkpoint turns and joins work that actually started. Pre-CAS
private work can cancel and release after its worker exits. In-flight/unknown
CAS work must retain owners until local transport requests and workers are joined.
If bounded resolution still cannot finish, CloseReport names the unresolved
publication and requires fenced recovery on restart. Local owners may then be
released because the service is closed; remote artifacts remain untouched.
This is not a rejection verdict. Do not resume Q or reclaim WAL under uncertainty.
Confirmed publication either installs before shutdown completes or remains a
recovery obligation; report that outcome. Close never pretends to cancel a
remote request merely by dropping a Future.

## 9. Failure and acceptance scenarios

| ID | Trigger | Required result |
| --- | --- | --- |
| C1 | Repeated PKs in one ordered Put and across revisions; sort order differs from input. | Choose greatest full stamp before layout. One final row per PK; correct FileID/ordinal and affected_rows history. |
| C2 | All rows overwritten/deleted; result-only or Schema-only target. | Complete result/record coverage persists with explicit empty data/index descriptors. |
| C3 | Fixed input exceeds decode, workspace, result, temp, object, or manifest limit. | Specific resource error; no partial authority or C advance. Leases/files release or retain visible cleanup debt. |
| C4 | Crash after artifact upload but before CAS. | Old CURRENT stays authoritative; WAL recovers tail. Orphan objects do not become a base. |
| C5 | CAS commits, response is lost, confirmation reads old CURRENT. | Unknown retains original bytes, condition, resources, and Q pause. No false rejection or reclaim. |
| C6 | Retry receives precondition failure after original CAS was uncertain. | Resolve exact identity/lineage; precondition failure alone is insufficient. |
| C7 | Keep accepted writes advancing I during survivor rebase and remote timeout. | Prepared survivors stop at frozen Q. Unknown blocks new acceptance, but install preserves all newer raw records/results and current I from accepted work. |
| C8 | Same Q but new base/epoch, install failure after confirmed CAS, or divergent writer. | Reject stale handoff; require recovery after authoritative divergence. Never roll back remote commit. |
| C9 | Retain old ReadView across install, DROP, and Close. | Old values/index pages remain usable; release only on last owner. No premature remote GC. |
| C10 | Reclaim fails after install, then succeeds; physical files contain another history. | Retry same boundary; no second publication/install. Preserve other histories and report actual physical release separately. |
| C11 | Crash before/after CAS, installation, reclaim metadata, and finish_recovery. | Correct baseline and continuous tail. EOF alone never opens admission. Delayed old CAS is fenced. |
| C12 | Retry budget expires or Close waiter disappears during uncertain CAS. | Service retains a resolution/shutdown owner, releases execution slots, reports uncertainty, and requires fenced restart. |
| C13 | Cold object truncated, wrong version/digest, overlapping key ranges, malformed postings. | Explicit read failure or complete candidate enumeration; never absence or successful partial EOF. |
| C14 | CAS response lost, remote stays unavailable, local CPU/WAL remain healthy. | New submissions are blocked without IDs; accepted writes finish at I; old Q reads work; uncovered Q/C waits report the original publication. Explicit resume retains identity; fenced recovery restores service. |
| C15 | Grow base at fixed input rate, or update one PK over a long history. | Report increasing rewrite/result cost and measured support envelope. Terminal impossible capacity stops new admission and does not retry forever. No silent result expiration or NotCommitted outside coverage. |

Use Go logical fixtures from `checkpoint_install_gate_native_test.go`,
`checkpoint_retry_native_test.go`, `checkpoint_ownership_test.go`, and
`recovery_base_native_test.go`. Add Rust-specific ordered-mutation and WAL recovery
tests. The current local S3 fixture proves transport behaviors only; actual Rust
publication and crash tests are required before implementation acceptance.

## 10. Incremental checkpoint and compaction design task

Status: Required architecture work before promising sustained high throughput
on large tables. The first bounded full rewrite remains a small-scale baseline.
This section defines the next design deliverables, not an implemented protocol.

The target is to make routine checkpoint work proportional to new tail data and
new operation results, plus bounded manifest/index metadata. Independent
compaction still rewrites old data. Measure its amortized cost; incremental
checkpointing alone does not prove constant write amplification or bounded RSS.

| Component | Required design contract |
| --- | --- |
| Incremental data flush | Pin (old C,T], write new immutable files, and reuse unchanged base files. Keep original VersionStamp and final FileID/ordinal domains. |
| Complete manifest | Reference the entire authoritative snapshot, including reused objects and coverage metadata. A delta file list by itself is not a complete manifest. |
| Cross-file PK visibility | Define lookup of the greatest full stamp at T across files. Filter secondary candidates against that visible version. Do not let older file hits or newer tail data hide an eligible row incorrectly. |
| Deletes and replacement | Preserve tombstones or equivalent coverage until all older covered versions are excluded. A newly written file does not by itself invalidate every row in an old file. |
| Index coverage | Bind indexes, dictionaries, ordering, and membership domains to exact file generations and visible versions. Specify merge order and residual screening across overlapping files. |
| Result segments | Append immutable segments with original IDs, digests, results, and complete revision coverage. Reuse old segments and use a bounded resident directory with indexed on-demand lookup. No implicit result expiry. |
| Compaction | Select fixed inputs under independent CPU/I/O/workspace budgets. Merge versions and improve layout. Install replacement objects through a complete manifest with the same unknown-outcome discipline. |
| Publication coordination | Serialize per-history manifest authority between flush and compaction. Define stale input detection, rebase or discard, exact CAS identity, and installation with concurrently advancing I/Q. |
| Reclamation | WAL reclaim follows installed complete data and result coverage plus consumer floors. Object deletion also requires authority checks, live snapshot retention, and unknown-publication protection. Reused files cannot be deleted with the old manifest. |

Specify logical segment coverage for Schema and result-only revisions as well as
Put. Preserve resolve_operation's full active-history coverage; cache misses must
perform bounded storage lookup, not return NotCommitted. Segment compaction needs
its own crash/coverage checks and must not silently drop old operation identities.
Manifest metadata and segment directories also grow; design hierarchical or
partitioned lookup before claiming bounded resident state. No expiry is implied.

Use upstream immutable file codecs, standard maps/heaps for merge cursors, and
existing object I/O. Evaluate established on-disk index/filter implementations
against the chosen format before adding a custom structure. Do not select a new
LSM engine merely to name this architecture. Resolve persistent index format and
Rust/Arrow compatibility in this separate design task.

Required acceptance includes overlapping files with repeated PKs, deletes across
multiple generations, changed indexed fields, result-only tails, old ReadViews,
manifest CAS response loss, concurrent compaction/flush, recovery with missing or
corrupt coverage, and delayed deletion. Performance runs preload a large base,
apply small deltas, and report data/index/result/manifest bytes separately. Include
compaction debt, retained obsolete objects, CPU time, C progress, and total write
amplification. Full-rewrite and incremental implementations must return equivalent
visible rows and original operation results for the same history.
