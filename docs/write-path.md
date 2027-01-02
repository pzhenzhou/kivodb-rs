# Write path, WAL and checkpoints

The [architecture](architecture.md) defines the `I`, `Q`, and `C` watermarks.
This document explains the write-path protocol choices, system boundaries, and
design rationale. Each commit sequence number (CSN) belongs to one table history.
A submitted write returns a `PendingWrite`. A successful wait returns a
`CommitResult`. Its `commit_point()` identifies the history and CSN for
`await_indexed` or `await_checkpointed`.

## Protocol choices and system boundaries

| Stage | Protocol choice | System boundary and why |
| --- | --- | --- |
| **Admission** | Reserve write memory before WAL append and CSN allocation. Queue in bounded wait memory or reject on timeout. | Rejecting before WAL append prevents unaccepted batches from polluting commit order. Once admitted, completion belongs to the engine: caller cancellation stops waiting, not accepted work. |
| **Commit order** | Prepare batches concurrently; serialize commit decisions through one commit owner per history. | Keeps schema validation and prefetch parallel while guaranteeing one linear commit sequence and deterministic within-batch tie-breaking. |
| **Mutation lookup** | Resolve presence at captured `I` outside the commit loop. Fetch only required dependencies. Revalidate the concurrent interval before deciding. | Prevents object-store or cache lookups from blocking all writes, while re-running lookup on overlapping key changes preserves serializable order. |
| **Durability (`I`)** | Append decided effects and original results together to local WAL; group-commit concurrent `Put` batches and non-conflicting `Update`/`Delete` batches together. | Decided effects let recovery replay partial updates without re-reading old rows; original results preserve operation-ID lookup after WAL reclamation. |
| **Uncertain WAL write** | Halt write progression across the entire write service until recovery confirms the durable sequence. | Allocating CSNs on top of an unknown WAL tail risks silent data loss or divergent history across restarts. |

## Ordered batch semantics

Every batch is atomic and validates every input row against the table schema,
including rows superseded later in the same batch.

- `Put` replaces the full row; `Update` preserves omitted columns and replaces
  supplied non-key columns (including explicit SQL NULL); `Delete` removes
  matching rows. Updates and deletes skip absent keys.
- Later occurrences of a primary key within a batch win. A successful request
  matching zero keys still receives a CSN and original result.
- Repeating a write submits a new mutation rather than acting idempotently;
  callers resolve uncertain outcomes by operation identity.
- The writer advances `I` and acknowledges a batch only after durable WAL
  append and complete in-memory publication.

## Publish an indexed prefix (`Q`)

An independent Update needs only presence. A patch to part of a
variable-width composite key also needs omitted components of unknown size.
A change to a clustering field requires relocation. If the sum of supplied
and omitted column ceilings cannot establish single-row admission for every
hit, the entire batch uses full-row replacement and exact admission.

The commit owner prepares a `CommitRecord` before WAL append. Its `CommitBody`
contains data and the original decision, or a schema definition. WAL v4
encodes a sparse Patch batch with stable field IDs, encoded keys and a
separate logical effect digest. The wire discriminant remains `assign`. Matching occurrences reference their
own rows in request order. A zero-hit decision has no payload.
WAL v5 stores path effects in a `KPE1` body. It records the stable field ID,
sorted literal paths, actions, matched keys and their input ordinals.
Only Set actions need Arrow values. A nonempty decision carries one 56-byte
upper bound for replay. The logical digest excludes this physical bound. Recovery verifies the envelope and effect at
append. Private indexing verifies every predecessor before reducing winners.

The indexer orders mutations by `MutationStamp`. It compares the CSN first
and the mutation ordinal within the commit second.
Put establishes the row and Delete clears it. Both hide a Base predecessor.
Patch requires a live row and replaces only supplied values, including a
whole Dynamic document. It preserves the establishing address. `UpdateSegment`
groups replacement arrays by field, container and 8,192-row window.

`UpdatePaths` takes primary keys and up to 64 disjoint paths in one Dynamic
field. Each segment is a literal UTF-8 object key. Set creates missing object
ancestors and replaces incompatible ancestors. Arrays are atomic. Use an
explicit Variant null to set a null member. Set rejects outer SQL NULL.
Unset removes a reachable key and keeps empty parents. Unset leaves
unreachable paths and SQL NULL roots unchanged. Duplicate keys apply in
input order. Missing keys have no effect.

Admission checks local presence and resident size bounds before I. It reads
no Base values. Combine the Base and root maxima with one maximum per
independent path and a residual bound. Repeated overwrites of one member
do not accumulate its size. Reject uncertain capacity before WAL.
A path tile retains the final action stamp and the last Set stamp. The
latter preserves creation of empty ancestors after Unset. A newer root
replacement supersedes both stamps.

**Why publication is atomic**: The indexer publishes new keys, live rows, and
hidden base positions together in one immutable view. Publishing a replacement
before hiding its predecessor lets concurrent scans double-count the record;
hiding the predecessor first temporarily loses it. Existing readers keep their
previous view while the next view builds.

## Build a checkpoint (`C`) and compact

Checkpoints materialize an indexed prefix into immutable remote files without
scaling workspace cost to total backlog.

The checkpoint owner selects a target CSN `T` for each round.
An advancing checkpoint satisfies `C < T ≤ Q`. Compaction and metadata
refreshes use `T = C`. The target applies only to this round.

1. **Freeze one bounded anchor**: Select the oldest bounded
   anchor so encoding memory, sort space, and temporary disk stay independent
   of total write lag, scheduling follow-up rounds immediately if backlog
   remains.
2. **Resolve PK winners before clustering sort**: Reduce repeated keys through
   `T` before sorting by clustering order; sorting first could reorder repeated
   keys and select the wrong winner.
3. **Carry forward untouched files (persistent Merge-on-Write)**: Write new
   columnar files in final order, keep unaffected files intact, and persist
   positional deletion bitmaps against their original file identities instead
   of equality-delete files. Incremental cost stays proportional to new writes
   rather than table size.
4. **Update directory, statistics, and original results**: Stream primary-key
   directory changes, file statistics, and operation results through bounded
   workspaces. Commits with no surviving rows still record results so callers can
   resolve them after WAL reclamation.
5. **Upload and freeze one manifest under pre-reserved budgets**: Upload
   immutable artifacts with bounded concurrency and freeze one manifest with
   one publication identity. Budget exhaustion leaves the installed generation
   intact. Shared temporary file, metadata or manifest pressure before CAS
   shrinks the unpublished commit prefix. A single commit can use row consolidation.

For an advancing checkpoint, the indexer keeps publishing `Q` against the
installed base throughout preparation, remote confirmation and local staging.
Write admission uses retained bytes and backlog limits. It does not reserve
space for future checkpoint keys. Before CAS, the checkpoint owner protects
enough pool capacity to complete one private candidate for the frozen file
directory. If another owner or reader holds that capacity, the checkpoint
defers before CAS. It keeps the demand for installation.
Physical compaction keeps indexing active during remap and remote publication.
The merge writes forward records in input ordinal order and reverse records
in output order. Before CAS the owner validates both sealed files against
each other and checks row coverage. The owner pins the source at
`H = Q` and reserves space for accepted work and a bounded suffix. After
confirmation it stages the local exact directory. It remaps the latest
immutable overlays and assignment tiles outside the publication lock.
A switch race retries with the new source. After bounded races the owner
closes suffix admission until the switch. Same-`C` exact-directory or coverage
refreshes still pause `Q`. Ordinal maintenance preserves Base row positions
and leaves indexing active.

Patch consolidation combines winning patches with each establishing Tail
row. In `analytics-zonemap-shard/5`, each Base file has a `KPB5` directory.
Its header binds the shape summaries, up to 16 independent member paths,
an optional 256-bit residual filter and 48-byte stream spans. Each span
identifies a field, selector, object, stream and Base block. The GC graph
includes each referenced object once. A sparse stream uses strictly
increasing local UInt16 positions. An omitted position retains the earlier
value. Deletion trimming reads positions only.

Dynamic streams store root replacements, individual members or residual
edits. Stamps order overlapping edits. A stream of Sets omits the action
and redundant Set stamp. Homogeneous strings, booleans and Int64 values
can use native children. A cut merges affected spans and retains untouched
objects unless it must repack or materialize rows. The file can contain at
most eight Patch objects. Reserve one slot for Fixed data.

For Fixed values, compare the estimated uncompressed
buffers including validity and positions. For a block of `n` rows with
`d` changes, promote when `P(d) + V(d) + 2d >= P(n) + V(n)`. Here `P`
is the Arrow payload size and `V` is the nullable validity bitmap size.
Use the clipped length of the final block and the individual span length.
Estimate variable widths from changed values.

On an advancing cut, write a full Fixed replacement directly if all
positions changed. A dense block stays dense. When maintenance is enabled,
keep a partial Fixed crossover sparse within the existing safety limits.
The background worker reads the missing Base values. When disabled, the
cut performs the crossover inline. Dynamic values stay sparse or use the
existing row fallback.

For each Base file, a cut packs Fixed blocks into one object when they fit.
Keep Dynamic replacements in a separate sparse object. Order bindings in
each object by field ID, then sparse before dense. The same Fixed field
can have both representations on disjoint blocks. Dense values use
`f_{id}`. Sparse positions and values use `pos_{id}` and `sparse_{id}`.
Each binding owns independent ordered spans. Only the span addresses
rows. Pad shorter columns with zero or empty values.

Charge padding and concatenation before allocation. If a mixed Fixed
object exceeds this budget, split by representation only when both
objects fit the workspace and slot limits. The file writer reserves its
input, scratch, footer and temporary space before encoding.

Keep up to eight distinct objects, including legacy objects. Reserve
room for one Fixed object even in a Dynamic-only history. Under pressure,
absorb the smallest compatible sources into the pending output. A Fixed-only
cut does not consolidate Dynamic objects. Repack a fragmented object
when fewer than half its original blocks remain live, or when a retained
binding falls below half its original blocks or rows. For deletions,
check the prior and current masks against dense intervals and sparse
positions. Keep the object while any binding has a visible row.
Retire it once after the final reference disappears. Widen scalar
bounds, retain cell width ceilings, invalidate uncertain path statistics
and remove affected Bloom references. Reuse the Base ordinals and masks.

If the patch plan exceeds its object or workspace limits, or a Dynamic
replacement requires dense storage or exceeds the existing file-wide
one-eighth limit, use row materialization for the entire file's changes.
Write sorted replacements and update masks and exact PK locations
together. When installing an advancing checkpoint, replay surviving
effects in `(T,Q]` against the new directory, including keys with patches
alone.

### Background column maintenance

The catalog tracks patch debt independently of physical layout. Use the
descriptor for fixed-width crossover and retain observed variable-width
decisions while the source span is unchanged. After recovery, classify
unknown variable-width spans in bounded maintenance work. Reuse negative
decisions. Cache admission remains with queries.

Repack when fewer than two object slots remain or one more span removal
could violate the half-live bound of an already fragmented object or
binding. Dropping a final span retires its binding. Rebuilding an intact
binding cannot improve its headroom. Prefer fragmented sources and small
compatible sources. Preserve the domain, representation and order of
unpromoted blocks. Fuse consolidation and promotion in a bounded batch.
An admitted physical rewrite owns the persisted patches of its inputs.
An explicit compaction check can complete without a publication.
`request_maintenance` drives checkpoint coverage through the captured `I`.
It makes no promise to remove all compaction debt.

### Structural file selection

A single owner selects work from the persisted descriptors of one history.
It uses row counts, deletion cardinalities, stored sizes, patch bindings
and closed cluster intervals. It reads no Base payload for ranking.
The deprecated `reference_ranges` setting has no effect. Selection does
not need a writer closing reason after recovery.

1. Retire a fully deleted file directly. Check the same Base identity,
   `SelectionMode::All` and complete deletion cardinality at the publication
   head. Remove its descriptor and deletion root, rebuild the file metadata
   and advance the layout epoch. Retire its data, metadata and attachments
   against that head. Carry the exact directory. This path opens no Base
   payload, writes no Base or PK delta and leaves indexing active.
2. Consolidate due column debt first when seven or eight slots are occupied.
   Other due column work can run when physical work is absent or deferred.
3. Merge compatible live files that share a closed interval. Online, require
   at least the larger of `fan_in` and `merge_base`, unless the job relieves
   a warning cell. Automatic online merges wait one `interval` after a
   descriptor change. Explicit checks bypass this wait. Quiet checks use
   `quiet_fan_in` and accept unequal sizes.
4. Pack adjacent files below the targets in full directory order when
   they have no common intersection. Individual neighbors can overlap.
   Keep protected gap cuts and verify pointwise excess at publication.
   Online packing must meet the fan-in threshold and reduce file count by
   the merge factor. Quiet packing must reduce file count. Purge a single
   file into one output at the configured deletion percentage. In quiet
   time an isolated file with survivors can purge any retained dead rows.

For overlap reduction, order external live intervals contained in the hull
and disjoint from the common intersection by earliest end. Retain each one
that starts strictly after the last retained end. With two or more witnesses,
split at the start of the median witness. Check that each actual output
intersects at most half the witnesses, rounded up. Only overlap reduction
may emit one more file than it consumes. It must strictly reduce excess
fanout somewhere and never increase it. Preserve protected gaps and all
configured output and resource limits.

Quiet selection requires the write inactivity interval, idle foreground
workers and no outstanding checkpoint advancement. Bound each search by
windows, endpoints, memory and deadline. Resume an incomplete pass only
with matching descriptors, layout, mode and limits. Keep capacity deferral
and blocked plans separate. Only a completed empty search permits exponential
backoff. A single explicit check can end before the catalog is exhausted.

### Scheduling and pressure

The Stage 1 contract (AGREE v5.3) gives a due, driving or backlogged advancing checkpoint priority at selection, dispatch and handoff.
Keep capacity for one advancing checkpoint. Release compute capacity across remote waits.
Count queued queries and writes waiting for admission or suffix retirement as immediate contention.
Estimate active demand from runtime groups. A running query can occupy the read pool.
Cap active writes, Q builds and advancing checkpoints separately at the write, index and checkpoint worker counts.
A Q build can continue after its write tickets complete. Count it independently.
With no waiters, run without delay if the estimate plus one optional compute stream fits the host logical cores.
This estimate excludes blocking threads and other applications.
Otherwise keep eligible work running. Serialize compute within each optional worker. Allow remote waits to overlap.
On contention entry and at credit exhaustion, multiply active service time (at least 4 ms) by 1024/110 and clamp the wait to 1–350 ms.
Stop new prefetches during the delay. Grant another 4 ms even under continuous demand. Charge codec overrun at the next boundary.
Wake on relief, cancellation or the original deadline. Never pace admitted publication.
Pace optional construction before it reserves encoder capacity. A busy sole slot can be observed outside the checkpoint FIFO until release, cancellation or the original deadline.
GC snapshot and pack encoding and compaction publication also wait outside this FIFO for the sole slot until their absolute deadline. They take no new byte lease while waiting.
Recheck the FIFO and all claims atomically on wake. Fail on insufficient bytes. Preserve half the temporary and metadata limits for mandatory work with one slot.
Inside the lease, serialize encode and digest work without a foreground sleep. Charge service at the next step after release.
At each bounded encoder or digest boundary, yield the sole slot by unwinding only for a live mandatory encoder waiter. Checkpoint activity alone does not revoke the lease.
Bound retention from first capture through pauses and ready
waits. Before possible CAS dispatch, expiry stops new work and the owner
joins accepted tasks through cleanup.

### Same-`C` publication

Physical compaction can change Base identities and row positions. Capture
`C0` at dispatch with an empty Tail. Build the sorted Base outputs, ordinal
mapping and sorted primary-key (PK) relocations once. Upload Base files
outside the publication lane. Retain verified local files and receipts under
the job budget. A publication uses the latest persisted parent's `C`.

Catch up outside the lane in at most three rounds. Pin the history, manifest,
generation and checkpoint together. Reject incompatible or replaced input
files. Map added deletions to output masks. Exclude deleted origins from PK
relocation and verify surviving origins and stamps against the parent.
Compare current persisted values with the current staged Base, including
after absorption. Clear obsolete overrides on reversion. Remap changed
bindings by field and destination block. Preserve Dynamic missing paths,
nulls and containers. Update patch visibility and conservative statistics.
Remove affected Bloom references. Retire attachments against this parent.

If patches exceed the format, workspace or Dynamic one-eighth limit, absorb
them outside the lane. Rewrite only the affected unpublished output with
current values, the same row order, fresh identities and no patches.
Rebind its PK slot. Read staged Base bytes locally for dense Fixed blocks
and absorption. Charge both files while they coexist and count the discarded
upload. Abandon before CAS if the replacement cannot fit.

An idle lane yields entry to an advancing checkpoint. Recheck the parent
and exact-directory snapshot requirements, including memory pressure.
A physical exact-layer refusal requests a rewrite on the parent history and any distinct history named by the refusal.
Defer before seal. Skip preparation of the old generation and preserve the catch-up budget.
Bound the final changes by absolute rows, objects, bytes, requests and lane
time. If the tail or a snapshot rewrite exceeds the limits, reverse the
handoff (`HandedOff -> CatchUp`) **before** sealing construction evidence.
Discard parent-specific state. Keep reusable outputs, receipts, mapping
and cumulative charges. After admission finish without discretionary
pauses. Upload the parent-bound PK delta and final patches concurrently
under the I/O limits.

Selection resumes over overlapping windows of the ordered local projection.
A prefix maximum over live upper bounds includes earlier files that span
the window. Certification uses the current generation and actual output
cuts. A disjoint output can increase excess fanout only in an input gap
with external coverage. Check open gaps separately from closed endpoints.

For each endpoint and open interval in the union of old and proposed file
boundaries, count live files whose closed ranges cover that position.
For count `F`, require `max(F - 1, 0)` to stay level or decrease everywhere.
Also require fewer retained dead rows, less excess fanout somewhere or
fewer files. A new deletion left in the output earns no purge credit.

Publish files, masks, patches, statistics, PK locations and retirement
references in one generation. Reserve completion before CAS. Never rebase
after possible CAS dispatch. Resolve authority and install the confirmed
proposal without pausing indexing. Remap indexed overlays and assignment
tiles in `(C,Q]` without persisting them. Preserve `(Q,I]` and pinned views.

Ordinal maintenance replaces column descriptors while keeping the same
Base files, row positions, deletion masks and logical values. It preserves
the physical layout epoch. The proposal must match the current history,
parent manifest, generation and `C`. Reject a stale proposal before CAS.
Reuse the operation and revision roots. Skip PK writes, relocation,
index handoff and the index pause. After remote confirmation, complete
local exact installation. Under the publication lock, attach the new Base
and its protection to the latest indexed view. Keep its `Q`, roots, Tail
and anchors together. Readers of the old view retain its manifest pin.
The same unknown-outcome and crash rules apply to both modes.

### Exact directory generation coverage

An ordinal publication or direct retirement carries the parent exact state into the next
generation. The manifest records inclusive pairs in
`pk.carried_generations`. An absent field means no carries. Writers omit
empty lists. Ranges must be sorted, disjoint, coalesced, strictly above
`snapshot_generation` and within the manifest generation. At most
`deltas.len() + 1` ranges can occur. A new snapshot clears all covered
ranges and deltas.

Recovery starts at the snapshot generation. Each subsequent generation
must occur once, as a carry or as the next ordered delta. Reject gaps,
overlaps and mismatched delta headers. The `analytics-pk-delta/1` header
for generation `g` still names parent `g - 1`, even after a carry.
Carries add no object references. The manifest retains the snapshot,
covered delta and active deltas. The snapshot retains its shards.
Recovery can reuse a local installation at or before the manifest
generation when each reused shard matches its immutable object identity.

## Publish, confirm and install

Publishers upload immutable objects first, then conditionally replace the
table's current manifest pointer via compare-and-swap (CAS) against the pinned
parent.

| CAS outcome | Protocol action |
| --- | --- |
| **Confirmed** or pointer matches the exact proposal | Retain the confirmed head. Finish local installation without another CAS or fence. |
| **Definitively rejected** on first attempt | Keep the installed generation; resolve a stale parent before retrying. |
| **Response lost (unknown outcome)** | Retain the proposal, objects, and publication identity; confirm by reading the pointer or conditionally fence the original parent before retrying. |

**Why a single pointer read cannot settle an unknown outcome**: The delayed
original CAS request can still arrive after a read sees the old pointer.
Retrying or deleting objects before conditionally fencing the original parent
could leave a later-committed manifest pointing at missing objects.

During `PublicationUnknown`, new writes and queries cannot enter. Already
accepted writes can finish. For an advancing checkpoint the indexer can
still reach `I` on the old base. For valid targets, `await_indexed` succeeds
at or below `Q`. It returns `PublicationUnknown` for an unreached target through
`I` while uncertainty persists. Retry the wait after `Q` advances.
`await_checkpointed` requires installed coverage.

Confirmation clears only the matching uncertainty barrier. The service
stages the local directory and extends one private index from `T` to a fixed
`Q`. It transfers capacity to the live map paths, pages and tiles as it
processes each slice. It reuses the indexed winners and live pages.
If `Q` moves, the owner normally extends the candidate without stopping the
indexer. After repeated switch losses, or a loss under pool pressure, it can
defer the next index publication for one bounded local attempt. No table
lock covers the final lookup. Each exit releases the priority request.

At equal `Q` the owner switches the base, tail and index together and
advances `C`. It releases unused capacity. Existing readers retain their
generation and the associated memory charges until the last reference drops.
A bounded local retry can end with `LocalInstallStalled`. Reads and writes
can continue on the valid old base. Resume the same publication to finish
local work, or reopen to recover the confirmed head. WAL reclamation waits
for installed `C`.

## Recovery and reclamation boundaries

Startup conditionally fences prior publishers on catalog and table pointers,
verifies the manifest, schema, exact primary-key coverage, and operation-result
root coverage, and replays the consecutive local WAL suffix above `C` into
private state. Any WAL gap, corrupt object, or missing active history fails
startup; admission opens only after complete recovery.

**Crash boundary**: A crash before remote CAS keeps the previous checkpoint
authoritative; a crash after remote CAS adopts the new checkpoint even if local
installation never finished.

**Why WAL reclamation and remote GC use separate rules**: Local WAL reclamation
depends on confirmed local checkpoint installation and required WAL consumers.
Remote object GC separately tracks current manifests, pending publications, and
pinned readers. Separating them lets writers free local log space while slow
queries finish over older remote generations.
