# Incremental object garbage collection

Date: 2026-10-23. Status: target design for CP-C-02. Not an implementation report.

## 1. Scope and current behavior

Garbage collection (GC) reclaims immutable objects that no owner can reference.
C is the installed checkpoint revision. CAS means compare-and-swap, implemented
by a conditional object write. GC does not decide visibility, advance C, or
complete a compaction publication.
This design addresses F3 and F4 in the
[compaction discussion](../compaction-discussion-summary.md#4-必须先修复-f1-至-f7).
The six acceptance requirements come from
[the compaction design](../compaction-design.md#71-gc-接口与启用前置条件).

The following facts describe the current code:

| Component | Current behavior | Consequence |
|---|---|---|
| `gc::State` in [gc.rs](../src/engine/gc.rs) | Successful deletion moves a key into `deleted`. The corresponding `retirement_leases` entry remains. | Cumulative deletions can exhaust `max_objects` or the metadata budget. |
| `Registry::collect` | Each turn rebuilds reachability, restarts LIST at both data prefixes, and awaits graph reads and deletes one at a time. | Work grows with the full graph and object population. A deadline can prevent later objects from being visited. |
| [write/garbage.rs](../src/engine/write/garbage.rs) | The service owns accepted turns and joins them at Close. Retry state and reports are local. | Observer cancellation does not cancel accepted work. Durable progress is still missing. |
| [Manifest format](index-persistence-format.md#6-manifest-and-identity-freeze) | `retired` records exact candidate identities for one generation. Old manifests can omit it. | The field supplies incremental discovery, not deletion authority. |
| [S3 maintenance adapter](../src/object_store/s3.rs) | A delete checks the listed version and length with HEAD, then deletes by key. | Safety also depends on exclusive retirement and keys that are never assigned to another object. The adapter does not provide version-specific physical reclamation. |

The target has three separate parts:

1. A durable work index records candidates, deletion intents, and source progress.
2. A reusable reachability index proves protection without reading the full graph each turn.
3. A resumable low-frequency sweep discovers objects absent from retirement lists.

GC remains disabled by default. CP-C-03 must implement and test this design.
SQL reads, remote compaction, distributed reader leases, and data-file format
changes are outside this task. This document makes no performance claim.

## 2. Identity, ownership, and protection

### 2.1 Identity and operating envelope

An object identity is `(key, version, length, sha256)` when the digest is known.
LIST supplies `(key, version, length)` only. A listing entry cannot invent a
digest or become an authenticated graph node. Version tokens are opaque.
The identity of a graph node includes its exact version, not only its key.
Two conflicting identities for one live immutable key stop deletion.

One engine process owns a managed database prefix. All readers, builders,
recoveries, and upload owners under that prefix participate in its registry.
External arbitrary reads of old object names are not supported ReadViews.
Objects outside the managed analytics and GC prefixes are never candidates.
Catalog still owns DROP and history retirement.

Local exclusive ownership and table CURRENT fencing are required at startup.
CURRENT fencing is not a fence on DELETE and is not distributed leader election.
A takeover cannot enable GC while an earlier process can still create readers
under an independent registry. Composition must establish exclusive process
ownership or leave GC disabled. This extends the existing
[startup envelope](checkpoint-design.md#8-recovery-and-shutdown); it does not
claim that the current remote fence enforces exclusion across machines.

Each publication and pack receives a fresh name. A later operation cannot
reuse that name, even after its object is absent. A retry belongs to the original
producer and retains its identity. A new process cannot resume an old upload
merely because a path or publication ID exists.

### 2.2 Protection handles replace permanent deleted-key tombstones

A protection handle is an unforgeable owner-held value. The target registry
accepts the following operations. These are contracts, not implemented API names.

| Operation | Required authority | Result |
|---|---|---|
| Bootstrap a root | Fenced Catalog/table recovery while deletion is disabled | Register an authenticated current or recovery root. |
| Clone a root handle | A live handle to the same root | Retain that root and its transitive references. |
| Admit a fresh output | A live producer with a fresh publication/pack name | Protect the prefix or key before the first upload is admitted. |
| Adopt a constructed root | Protected input root handles and all output handles used by the builder | Register the new root before installation or output-handle release. |
| Release a root/output | Last actual consumer or upload owner has finished | Remove protection; schedule bounded graph work. |

A raw `ObjectIdentity` cannot create a new root pin after bootstrap. A raw string
cannot reopen an old output prefix. Replace the current bare-ID root entry points
at their callers; changing only `Registry::protect` is insufficient.
ReadViews, escaped arrays, query results, build inputs, prepared installation,
and Unknown publication retain their original handles. A task that has already
released its handle cannot later derive a child from a cached descriptor.

Root adoption must account for every outgoing reference. The builder can borrow
an unchanged reference only from a retained input capability. It can introduce
a new reference only through its output capability. A descriptor received from
outside these paths must go through bootstrap or a future explicit import
protocol. Do not add an unchecked adoption escape hatch.

The registry lock serializes handle admission and retirement admission.
The lock protects only small state transitions. Graph decoding, allocation,
I/O, quota acquisition, and bulk destruction occur outside it. A poisoned lock
fails the component and permits no further deletion.

This rule replaces the purpose of an eternal `deleted` set. When no valid handle
can introduce an object again, forgetting a completed deletion does not make a
late bare-identity pin legal. Identity non-reuse applies across process restarts.

### 2.3 Output and Unknown ownership

An output owner holds protection until its uploads actually finish and the
publication is either adopted or definitively abandoned. A cancelled observer,
a dropped future, or a timeout is not this barrier. Preserve the existing
accepted-work and Close contracts.

An uncertain table publication keeps both its old-root dependency and proposed
root/output protection. Replacing CURRENT during startup can close its old
publication authority. The recovery owner must then reconcile the actual head
before the collector can classify its artifacts as abandoned.

A server can complete an old PUT after the client loses the response or crashes.
A future sweep can discover that object, including a key behind an earlier LIST
cursor. The late completion cannot authorize a new root. If it recreates a key
with a different version, the collector treats it as a new discovered identity,
not as a successful retry of the old deletion. A version conflict is never
converted to absence.

## 3. Durable state and bounded storage

### 3.1 Storage owner and root

The collector owns a separate control root at
`rust-analytics-1/gc/CURRENT.json`. It uses conditional replacement and an exact
immutable snapshot identity. Its revision is a GC revision, not a table
revision or generation. GC state cannot change a table CURRENT.

The root contains a format discriminator, database identity, ownership fence,
GC revision, and a fixed number of index-root descriptors. Each index uses
bounded binary pages and immutable packs. Reuse the existing copy-on-write (COW) B+tree and
Arrow IPC codecs with dedicated GC key/value schemas. Do not implement a new
map, tree, or binary codec. JSON is limited to the control root and descriptors;
work records and graph edges use typed binary columns.

The new schemas and their format discriminator are CP-C-03 work. They do not
change existing analytics leaf schemas. The current tree's fixed directory
kinds need an explicit extension; its current API is not already a generic
GC persistence layer. The format tests must cover typed identity fields,
ordering, overflow, caps, and unknown schema versions before enabling deletion.

Publish new GC pages first, then atomically replace the GC root. A root CAS
with an unknown result keeps the original bytes and condition for resolution.
Do not dispatch a data DELETE from a state update whose durability is unknown.
On restart, fence and read the actual GC root before recovering work.
First enablement requires explicit initialization after protection bootstrap;
create the control root conditionally. An absent root after prior initialization
requires the explicit repair path in section 9, not automatic empty-state startup.

### 3.2 Records

| Index | Key and value | Retention rule |
|---|---|---|
| Source progress | History identity; completed-through manifest; fixed target head; next parent manifest and candidate ordinal | One record per managed or retiring history. Remove a retired history only after its source and durable tasks are drained. |
| Work | Exact object key/version; length/digest if known; source manifest/ordinal or sweep ID; state; attempt count; retry time; last bounded error code | Keep unfinished tasks only. Remove a task in the same durable update that records completion progress. |
| Graph | Exact object identity; authenticated child-edge pages; edge-completeness marker; live incoming count; root references | Keep the live graph, unfinished expansions, and bounded reusable cache. Evict unreachable completed nodes without a permanent deleted marker. |
| Graph jobs | Root transition ID; add/remove phase; chunk cursor; applied-operation marker | Remove after its last chunk commits. The marker makes replay idempotent. |
| Sweep | Sweep ID; managed prefix; last durably accepted LIST key; retry state | Fixed number of active sweeps. Replace at sweep completion. |

A work entry is deduplicated by exact identity. A repeated discovery with the
same key but conflicting identity is quarantined until the producer and adapter
identity checks explain it. A single malformed record must not authorize a
broader prefix delete.

Source import and insertion of the corresponding work records commit together.
Advancing a source ordinal before its work records are durable is forbidden.
A completed object need not leave a permanent receipt: the durable source
cursor prevents replay of the consumed source, and a repeated sweep is safe.
An object already absent is not a reason to restore old completed work.

### 3.3 Metadata capacity and reclamation

`max_objects` limits the admitted working set, not lifetime deletion count and
not the total size of the database. A durable-byte cap separately limits GC
indexes and pending metadata. A cache-byte cap limits resident index pages.
Reserve execution and completion space before accepting another deletion intent.

At the durable cap, stop importing new candidates and report capacity. Continue
resolving existing intents and removing completed records with the reserved
completion space. Do not evict unfinished tasks. Keep the source cursor at the
last durable offset. GC failure does not reject Put or block checkpoint CAS.

The remaining source manifests and unreclaimed objects constitute remote
backlog. There is no fixed bound on total remote backlog if writes continue
while GC is paused or readers retain every old view. This is an explicit
capacity limitation, not a claim that bounded RAM bounds remote storage.
Every individual record, page, root, active turn, and admitted queue has a cap.

GC can retain a finite unconsumed manifest suffix for source replay. These
manifests are control dependencies only; their parent references are not live
data edges. Source replay uses a control-only handle issued from the protected
lineage; it cannot turn an ancestor into a query root or resurrect its data.
Completed history is not retained forever. A source-import transaction
advances source progress and makes consumed control manifests eligible for a
later sweep, subject to actual root/recovery pins.

Reclaim superseded GC packs by a separate bounded metadata sweep. That sweep
protects the confirmed GC root and any unresolved GC CAS, and deletes only
unreachable packs in the GC namespace. It does not insert one durable work item
for every deleted GC pack, which would create an endless stream of replacement
metadata. Its cursor is durable; a lost response is retried or rediscovered.
A raw old GC root cannot be reopened after its control capability ends.
Keep a fixed completion reserve and scratch-generation reserve during rewrite.
Do not retain a full old snapshot just to remember completed object names.

## 4. Incremental reachability

### 4.1 Graph contract

A graph reader authenticates the outgoing owning references of an exact
immutable object. Authentication failure, missing required content, truncated
children, or Unsupported stops the proof. None of these outcomes means no
children. Large child sets need a pinned paginated cursor; the current
`GraphSource::children -> Vec` contract alone cannot resume a partial expansion.
A continuation includes the exact object identity and next edge ordinal. The
reader must prove end-of-stream coverage before marking edges complete. A page
from a different version or a repeated/nonadvancing cursor is corruption.

Exclude manifest `parent` and `retired` from owning edges. Schema, directory,
file, integrity, statistics, sparse, Bloom, selection, and result dependencies
remain owning edges. A PK's logical FileKey is not an independent bare-object
pin. Treat each directory pack as a physical deletion unit.

For the initial implementation, a reachable pack conservatively protects the
references in every page it contains. This matches the current object-level
graph boundary. It can retain an obsolete file until the last page of that pack
is unreachable. A retirement hint never overrides that protection. Finer
page-level tracing is a separate optimization, not a required format change.

The owning graph must be acyclic. Its directory levels and artifact types give
the validation order. Reject cycles, self-edges, conflicting identities, and
count overflow. Do not turn an incomplete or invalid graph into zero references.

### 4.2 Bootstrap and root transitions

Bootstrap enumerates all recovered authorities, retained recovery roots, live
reader roots, and active output guards. It builds graph coverage in bounded
chunks. Deletion remains disabled until the registry and graph index agree on
a complete capture. A graph cache from an earlier process is useful input,
not proof that the current root set is complete.

For a new root, install its registry handle before publishing it to readers.
The graph owner adds it as follows:

1. Increment the root's incoming count in a durable graph job.
2. Expand an object only when its count changes from zero to positive and its authenticated edges are absent.
3. Apply each outgoing edge once when the object's count changes from zero to positive.
4. Reuse edge pages for objects already indexed.
5. Mark the root transition complete after all child work commits.
6. Release the graph's temporary dependency on the replaced root only after the addition is complete.

Root removal decrements its count. A positive-to-zero transition schedules
child decrements. Each chunk commits its cursor and count updates together.
Replaying a chunk cannot apply it twice. Child decrements, queue admission, and
bounded edge-page cleanup use the same completion reserve.

Sharing uses counts of live parent objects, plus direct root references.
Cloning a ReadView handle changes root ownership, not every descendant count.
Removing one of several parents cannot delete a shared pack or child.
The cost of final root release can be large; the release only schedules work.
It never walks or frees the graph under the registry or publication lock.

A root awaiting expansion disables new retirement admission for the affected
capture. Publication does not wait for remote GC work. If root-change buffering
fills, mark graph coverage incomplete and keep only the latest authorities plus
actual live handles. Resume through bounded reconciliation/bootstrap. Do not
silently discard an event while retaining a claim of complete coverage.
Under continuous changes, this conservative fallback can delay GC; report it.

### 4.3 Deletion proof and linearization

A candidate may enter retirement only if all these conditions hold:

- The current registry capture has complete graph coverage.
- The exact candidate has zero live owning references.
- No output prefix/key guard protects it.
- The candidate is not needed for source replay, GC recovery, or an unresolved publication.
- Its producer can no longer publish or introduce new references to it.
- Its identity and managed-prefix ownership are valid.

A capture epoch is a local monotonically increasing registry counter. Any
change that can affect protection increments it. It is not a table generation
or a remote fencing token. Counter exhaustion stops retirement admission.

Prepare the proof and reserve its storage outside the registry lock. Under the
lock, recheck the capture epoch and relevant guard state, then change the key to
`RetirementReserved`. This is the linearization point against new pin admission.
An epoch mismatch abandons the proof without sending DELETE. Keep cached
verified graph data; do not discard it merely because the capture changed.

The owner then persists `DeleteIntent`. No I/O occurs under the registry lock.
If persistence fails definitively, the reservation can be cancelled before any
DELETE is dispatched. If persistence is unknown, keep the reservation and resolve
it. Bootstrap after a crash must reinstate durable intents before enabling pins
or deletion. A durable intent that conflicts with recovered reachability is
corruption or an ownership violation; it is not permission to delete a live root.

## 5. Source import and regular turns

The source is a confirmed history lineage, not all uploaded manifests. An
unpublished or Unknown proposal cannot supply committed retirement events.
The importer reads exact manifest identities from an authenticated head and
its parent chain until it reaches the durable cursor. It validates history,
generation continuity, and the recorded parent identity.

Keep two positions per history: `completed_through` and an active traversal.
The traversal fixes a `target_head`, then follows exact parents toward
`completed_through`. It imports candidates newest first. Each step stores the
current manifest, next candidate ordinal, and next parent. No reverse-history
stack is required. Import order does not authorize deletion.

Each bounded transaction inserts candidates and advances that manifest's
ordinal together. Only after traversal reaches the old `completed_through`
position may a transaction replace it with `target_head` and clear the active
traversal. Do not advance completed-through to the newest manifest after reading
only that manifest; doing so would skip the intervening generations. New heads
arriving during import belong to the next traversal. Empty lists advance the
traversal without creating work records.

The sweep cannot delete a source manifest in an unconsumed committed suffix.
A manifest's claimed generation alone does not establish this dependency.
Resolve membership through authenticated parent identities from the captured
head. If the membership check exceeds a turn budget, save its exact traversal
cursor and defer that candidate. An abandoned proposal outside that lineage
can be swept once its producer is closed and all other protection is absent.
This prevents orphan manifests with a future generation from being retained
forever merely because their generation exceeds the import cursor.
 If older
manifests were already absent when GC was first enabled, bootstrap the current
graph, record a discovery gap, and schedule a complete resumable sweep. Do not
fabricate an incremental history or discard durable tasks recovered from a
previous GC root. A missing ancestor after the collector established its replay
protection is a failure that requires repair, not normal EOF.

A regular turn processes a bounded batch of new source records, due unfinished
tasks, and graph transitions. It does not call LIST over the data namespace or
restart graph tracing from every head. A blocked reader task is parked in the
durable work index and reconsidered after relevant root release or a bounded
recheck interval. A single long-lived reader cannot occupy all execution slots.

Let `R` be newly imported candidates, `U` be due unfinished tasks, and `E` be
newly expanded or released graph edges. After bootstrap, regular work is
`O(R + U + E)` plus bounded index-page operations. Remote graph reads cover
previously unseen objects only. Root changes have their own measured cost;
retirement lists do not make that cost disappear. Acceptance holds `R`, `U`,
and changed graph structure fixed while increasing unrelated live data.
No claim of `O(R)` total work is valid when `E` grows independently.

## 6. Deletion and completion state machine

| State | Entry condition | Exit condition | Capacity and crash behavior |
|---|---|---|---|
| Discovered | A durable source chunk or sweep page admits an identity | Proof succeeds, protection blocks it, or identity is invalid | Pending records fit `durable_bytes`; loaded records fit `max_objects` and `scan_bytes`. Resume from the durable record. |
| Protected | An owning edge, output guard, or recovery dependency exists | A relevant release makes proof eligible again | Park on disk. Keep only a bounded wake/recheck page in RAM. No permanent per-object lease. |
| RetirementReserved | Epoch and guard checks succeed under the registry lock | Intent commits, definitively fails, or becomes unknown | At most `delete_concurrency * delete_batch` reservations. No DELETE before durable confirmation. An uncommitted reservation vanishes on crash. |
| DeleteIntent | Intent is confirmed in the GC root | Dispatch, confirmed absence, identity conflict, or retry pause | Durable record remains until completion. A crash before dispatch simply retries. |
| InFlight | One admitted adapter call owns the exact intent | Per-item result or unknown completion | Request, response, buffers, and permits remain with accepted work. The durable state is still DeleteIntent. |
| Unknown | A dispatched delete may have completed | Exact probe confirms absence, retry succeeds, or conflict requires repair | Keep the intent and exact identity. Deadline/budget exhaustion parks it; it never becomes success. |
| CompletionPending | Exact absence is confirmed and adapter work is joined | Durable transaction removes the task and advances completion state | Keep a completion slot until the update is confirmed. A crash may repeat the exact delete. |
| Complete | Completion update is confirmed | No further per-object transition | Remove the registry retirement record and release its lease outside locks. No `deleted` tombstone remains. |
| Paused | Retry budget, capability, corruption, or capacity prevents progress | Explicit repair/resume, or a documented transient retry | One bounded error record per task/owner; durable task responsibility remains. Corruption does not resume automatically. |

`Complete` is an event, not an accumulating table of keys. The durable cursor
and work-index transaction replace the completed entry. This cleanup must run
on a static history; it does not require another flush, generation, or Put.

After absence is confirmed, delay completion until all locally accepted calls
for that intent have joined. If a request's remote outcome remains unresolved,
retain the durable responsibility. Once completed, a late bare-identity pin still fails
because it has no live capability. A later operation must allocate a new key.
An unreferenced late upload is handled by the sweep, not a tombstone of unlimited
lifetime.

### 6.1 Retry ownership and batch results

The GC owner is the sole logical retry owner. Each request has an attempt limit
and a total deadline including admission. The adapter reports whether dispatch
could have occurred. Audit SDK retries; they must fit the same attempt/time
budget and preserve the exact object/version. Disable hidden retry layers that
cannot satisfy this contract.

The maintenance interface supplies a batch operation with one result per input:
confirmed absence, definite rejection, transient pre-dispatch failure, identity
conflict, or unknown outcome. It also supplies an exact absence probe. A default
implementation can issue bounded single-object calls. Native S3 bulk deletion
is an optional adapter optimization, not a dependency of correctness.

With native bulk deletion, use an explicit input-to-result map. HTTP success
does not imply success for all items. Duplicate, missing, or foreign response
items cannot complete a task. Persist confirmed successes independently; retry
only unresolved items. A lost whole response leaves every unresolved input in
Unknown. One failed item must not hold successful items' leases indefinitely.

The [S3 DeleteObjects API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html)
accepts at most 1,000 keys and reports per-key results. The Kivo batch limit must
also fit configured request and response byte budgets. Prefer verbose results
unless the adapter proves its quiet-mode mapping in tests.

### 6.2 Exact absence and backend capabilities

LIST absence is not a completion proof. Neither are permission errors,
malformed responses, or a read of an unrelated version. The adapter must confirm
absence under its immutable identity contract, including a successful deletion
response with that meaning or an exact probe.

S3 bucket versioning changes deletion semantics. A key-only delete can create a
delete marker while retaining the version's bytes. Physical reclamation in a
versioned bucket requires version-specific deletion and confirmation. See the
[S3 DeleteObject API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html).

CP-C-03 must expose and verify the adapter capability. The existing key-only
implementation can enable this physical-GC mode only for a verified unversioned
backend with exclusive immutable-key ownership. Versioned or suspended buckets
remain Unsupported until an exact-version implementation and tests exist.
A missing capability check is not evidence that the backend is unversioned.
Do not treat an ETag as a version ID or silently remove the version field.

## 7. Resumable sweep

The sweep is a safety net for orphan uploads, old formats without retirement
lists, shared packs, obsolete manifests, and GC metadata. Its schedule is
independent of normal compaction and independent of new writes.

Persist `(sweep_id, prefix, after_key)` and the admitted candidate chunk in the
same GC update. `after_key` is the last key in the contiguous processed prefix
of a LIST response. Advance it only after every object through that key is
durably admitted or safely classified. A partial page can commit this key and
resume with an exclusive lexical LIST after it. A crash before that update
repeats discovery from the previous durable key.

Do not apply an old page offset to a new LIST response. For example, a page
contains A, B, C and the collector commits A. If A disappears before restart,
the next page can contain B, C. Skipping one entry would skip B. A page offset
is valid only within an immutable persisted page whose exact identity is also
retained. The initial implementation uses the lexical key and stores no offset.
Reject unordered, duplicate, foreign-prefix, or nonadvancing response keys.
A continuation token is usable only with its pinned prefix and backend contract.
The [S3 ListObjectsV2 API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)
provides lexical order for general-purpose buckets, but not directory buckets.
The current adapter's lexical exclusive key is the baseline.

LIST does not provide a snapshot or a deletion proof. Before each deletion,
apply section 4.3 against current protection. An epoch change invalidates a
proof, not the LIST cursor. Discovery can continue and park protected candidates.
A whole sweep completes after all prefixes reach EOF. The next sweep starts at
the beginning, so late objects behind the old cursor are eventually found.
No age or fixed generation gap authorizes deletion.

Shared packs remain protected while any root reaches the pack. For the
conservative graph contract, all referenced children of that pack remain
protected too. A pack is deleted only as a whole; removal of one page cannot
retire the pack. Do not mix the GC namespace with analytics prefix enumeration.

The sweep does not store all listed keys in memory. Its per-turn quota is
independent of prefix size. Graph expansion and release jobs can also continue
across turns. Repeated short deadlines must eventually move each cursor if the
backend supplies successful work and configured quotas admit one unit.
There is no liveness promise during permanent backend failure, continuous
ownership conflict, or an indefinitely retained reader.

## 8. Resources, scheduling, and lifecycle

Configuration belongs in `common::config`. The following are target controls,
not existing fields or calibrated defaults:

| Control | Bound or meaning |
|---|---|
| `max_objects` | Maximum loaded/admitted work records per turn; never a lifetime counter. |
| `scan_bytes` | Graph/list/decode working memory. |
| `cache_bytes` | Resident graph/index-page cache; independent of database size. |
| `durable_bytes` | Current GC work/graph/job metadata, plus separately reserved completion and rewrite space. |
| `graph_concurrency` | Independent graph reads in flight. |
| `delete_concurrency`, `delete_batch` | Delete calls in flight and identities per call. |
| `request_bytes`, `response_bytes` | Aggregate in-flight transport buffers; slots are not byte limits. |
| `source_page`, `graph_page`, `list_page` | Maximum records/edges per cursor step, also limited by encoded and decoded bytes. |
| `retry_attempts`, `retry_duration`, `timeout` | Finite logical retries and total turn duration. |
| `sweep_interval`, `sweep_work_per_turn` | Low-frequency discovery and its service share. |

Validate that all caps admit at least one identity, one page, one result, and
one completion transaction. Require positive concurrency, nonzero service
shares, `delete_batch <= 1000`, and
`delete_concurrency * delete_batch <= max_objects`, with checked arithmetic.
Each index row has bounded key/version/source/error fields and each edge page
has encoded, decoded, and child-count caps. Registry entries are charged to the
existing retained-root/output owner budgets; cloning a handle shares that
entry. GC queues do not borrow the capacity needed to complete accepted writes.
 Reserve completion capacity before starting another
intent. Account for both old and new pages during an atomic index update.
Charge actual keys, versions, edge arrays, and retained buffers, not a full
maximum object payload per queue slot. Escaped graph pages keep their leases.

A turn acquires its global maintenance budget before scheduling CPU or blocking
work. Graph reads use bounded concurrent futures. Delete batches use a separate
bounded pool. Preserve progress before a deadline; do not start work that lacks
completion capacity. Do not monopolize the checkpoint worker or I/O allowance.

Give due Unknown resolution and completion updates priority. Reserve a nonzero
service share for new retirement import and for sweep progress. Schedule across
histories so one protected history or one failing object cannot starve others.
Expose queue bytes, blocked candidates, oldest task age, active requests,
Unknown count, graph coverage state, and source/sweep cursors. Labels must stay
bounded; object keys belong in diagnostic events, not metric labels.

One database-level GC owner serializes durable state updates. Retain the current
accepted-turn behavior: observer cancellation changes no ownership. Close stops
new admission and joins graph reads, deletes, and metadata publication. Unknown
responsibility must be durable before the owner releases local resources.
Failure to persist responsibility is a failed Close, not successful cleanup.

DROP removes authority only after Catalog's durable retirement and local drain.
Old ReadViews keep their root handles. GC work for a dropped history must remain
service-owned even when its WriteTable is detached. Do not attach the only
collector owner to the lifetime of the last active table. A static or empty
database must still finish already accepted retirement and metadata cleanup.

## 9. Recovery and failure cases

Startup keeps deletion disabled while it performs these steps:

1. Establish exclusive engine ownership and fence Catalog/table authority.
2. Fence and load the confirmed GC control root.
3. Restore every unfinished DeleteIntent, Unknown, and completion transaction.
4. Register all current and recovery roots and all durable unresolved publications.
5. Reconcile graph coverage with these roots and validate retained identities.
6. Resume source and sweep cursors under their original scope.
7. Enable retirement admission only after complete protection coverage is established.

A crash drops process-local readers only after the old process is actually gone.
A Close/reopen inside one still-running service cannot discard handles retained
by external callers. A remote fence does not substitute for this condition.

| Failure window | Required recovery |
|---|---|
| Candidate inserted, source cursor not yet committed | Neither update is authoritative. Replay the same source chunk. |
| Intent committed, DELETE not sent | Revalidate recovered protection and dispatch the exact intent. |
| DELETE succeeded, response lost | Exact absence completes that identity after durable acknowledgement. |
| DELETE dispatched, deadline expires | Preserve Unknown. A later turn owns resolution with a new bounded execution budget. |
| Some batch items fail | Keep only unresolved items; commit successful items' completion. |
| Completion CAS succeeds, response is lost | Resolve that GC revision before another update. Restart reads the actual root. |
| Graph chunk crashes halfway | Replay the durable cursor; apply each count delta exactly once. |
| New root or output appears during proof | Epoch check rejects the stale proof before DELETE. |
| Long-lived ReadView | Keep protection and park work on disk. Release wakes GC without a new generation. |
| Late PUT appears behind the sweep cursor | The next full sweep discovers it; producer closure and reachability are still required. |
| Old process attempts a late CURRENT CAS | Startup fencing decides authority; unresolved output stays protected until reconciliation. |
| GC state is lost or corrupt | Stop deletion. Explicit repair builds a new protected graph and sweep baseline. Do not silently treat missing state as an empty completed queue. |
| Local cache volume is lost | Reload durable GC state and rebuild coverage. Cached absence cannot authorize deletion. |

## 10. Implementation boundary and acceptance

CP-C-03 must include more than the `collect` loop. The current task list names
`gc.rs`, `write/garbage.rs`, and object-store adapters, but these contracts also
require narrow changes at publication/root/output handoff, startup/recovery,
service shutdown, `common::config`, and GC persistence schemas. These are
necessary integration points, not work already implemented by CP-C-01.
Do not claim F3 is fixed by clearing `deleted` without section 2's capability
rules. Do not claim F4 is fixed by parallelizing the old full scan.

Implement the durable codec and recovery owner first. Then replace pin/adoption
entry points, add incremental graph jobs, add retirement import, and add bounded
delete/sweep execution. Keep deletion disabled until the complete protocol is
connected. Reuse existing publication, page, and resource components; do not
add a multi-crate workspace or a second async runtime.

The following table is the design review map. Test names describe required
scenarios; they do not claim executable tests already exist.

| Section 7.1 requirement | Design sections | CP-C-03 acceptance evidence |
|---|---|---|
| Reference safety | 2, 4, 9 | Deterministic interleavings hold head, old ReadView, recovery, shared-pack, and output pins across proof/dispatch. Unknown publication stays protected. A forged bare-identity pin fails. |
| Completed-state release | 2.2, 3.3, 6 | Delete more than several multiples of `max_objects` with a small working set. Finished task records and leases return to baseline. Release the final reader on a static table and complete without new generations. The current implementation must fail this regression. |
| Durable progress | 3, 5, 6, 9 | Crash before/after intent, dispatch, result, completion CAS, and source-offset commit. Restart processes every unfinished identity and prunes completed metadata. Replay applies graph deltas once. |
| Incremental processing | 4, 5 | After bootstrap, count remote graph reads, LIST calls, index operations, and source reads. Increasing unrelated live objects must not increase a fixed-delta regular turn. Regular turns perform no namespace LIST. |
| Bounded remote concurrency | 6.1, 8 | Barrier-controlled graph reads and delete calls overlap within configured caps. Byte reservations remain held by accepted work. Partial batch failures release successful items and retain only unresolved work. |
| Fallback discovery | 7, 9 | Tiny work quotas finish a large multi-prefix sweep across restart. Test an upload behind the cursor, a lost publication response, an old reader, an obsolete shared pack, and legacy manifests without `retired`. |

Additional required tests cover index/page caps, exhausted completion reserve,
source backlog at the durable cap, graph cycles, corrupted metadata, version
conflict, versioned-backend Unsupported, stale GC CAS, and dropped-history
service ownership. Tests force interleavings with barriers and fault injection.
They do not use sleep to establish ordering or wall time to prove boundedness.

Run affected focused tests, `cargo build --locked`, `cargo fmt --check`, full
`cargo test --locked`, and clippy. The phase C gate also requires `make e2e` with
SeaweedFS cases for compaction publication, Unknown resolution, restart, and GC
reclamation. Fixture success is not evidence of a production remote graph reader.
Real reader integration remains a separate production-enable prerequisite.

## 11. Source verification and trade-offs

Local code and the documents linked above establish current behavior and target
contracts. The design reuses Kivo's existing tree algorithms and Arrow codec;
it does not copy a new upstream data structure or claim an upstream algorithm
has already been ported.

The AWS API references in sections 6 and 7 were opened and checked on 2026-10-24.
They establish only API request/result, ordering, and version-deletion semantics.
They do not prove a compatible S3 backend has the same behavior. No paper-specific
performance number or unverified research citation is used.

The design trades durable index updates and root-transition work for reusable
reachability and bounded completion state. Conservative whole-pack tracing can
retain extra data. Graph catch-up can delay deletion under continuous writes.
Source backlog can retain old control manifests while GC is paused. Native
batch deletion can reduce requests but is not needed for the first correct
implementation. Phase D must measure these costs, including slow readers and
maintenance progress, before defaults or production capacity claims are set.
