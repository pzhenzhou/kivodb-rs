# Incremental checkpoint protocol

Scope: This is a historical proposal. The
[index refactor](../index-read-write-design.md) supersedes its version-run merge,
v1 conversion, secondary-index, tombstone-removal, and GC pin protocols for the
new format. Use the refactor's exact PK directory, prepared Q visibility,
no-compatibility rule, retained tombstones, and atomic retirement protocol.
Use [index persistence format](index-persistence-format.md) for new objects.
The sections below remain as historical context, not implementation requirements
for the new format. Shared I/Q/C and original-result invariants still apply.

Status: Design for a separate implementation phase. The current engine still
uses the v1 full checkpoint path. This document completes the SD1 protocol
proposal; it does not claim incremental storage, compaction, or object collection
as delivered features.

The [write contract](write-path-design.md) owns I and accepted work.
The [index contract](write-path-index-design.md) owns Q and version screening.
The [publication contract](checkpoint-publication.md) owns confirmed installation.
This design preserves those contracts. It replaces the full resident base and
full artifact rewrite described in [checkpoint-design.md](checkpoint-design.md).

## 1. Scope and invariants

Routine flush work must depend primarily on new records and original results.
Old data rewrites belong to separately measured compaction. Metadata path copies
can grow logarithmically with the directory size. This is a design objective,
not a measured throughput claim.

A history has one logical commit sequence and one publication owner. Preserve
`C <= Q <= I`. Put success requires durable WAL and complete I publication.
It does not wait for Q or C. Queries pin one relation at Q. Records in `(Q,I]`
cannot supply candidates or hide base rows. WAL is not a query source.

A flush captures a whole revision T with `C < T <= Q`. It owns `(C,T]` and
never extends that interval during construction. Compaction can publish at the
same C. Every successful publication increments manifest generation exactly once.
Generation has no upper bound derived from a revision count. Revisions and
VersionStamps are comparable only within the same history identity.

This phase does not add SQL, DataFusion, result expiry, automatic history
rollover, or a new general storage engine. Existing Vortex encoding and typed
key/index rules remain the storage foundation. No new dependency is selected.
Any required codec or directory dependency needs an explicit compatibility review.

## 2. Object graph and format

Use a version-2 CURRENT discriminator and versioned root manifest. Store new
immutable objects under a separate `rust-v2` prefix. CURRENT retains its table
location so that the CAS replaces one authority, not two competing pointers.
A root names the complete snapshot. It is not a delta that requires replay of
all previous manifests.

```mermaid
flowchart TD
    C[Table CURRENT v2] --> R[Complete manifest root]
    R --> F[File directory root]
    R --> V[Version directory root]
    R --> O[Operation directory root]
    R --> H[Revision coverage and schema directory root]
    F --> P[Immutable descriptor pages]
    P --> D[Vortex data files]
    P --> X[File indexes and dictionaries]
    P --> T[Tombstone files]
    V --> K[PK ranges and version-run descriptors]
    O --> S[Immutable original-result segments]
    H --> S
```

Each object reference contains key, opaque version, encoded length, digest,
format version, and a decoded-size bound. Descriptor pages also contain history,
object kind, ordered key bounds, subtree counts, and a digest of their children.
A reference cannot silently change its row domain or schema. Object identity
validation precedes interpretation of offsets, ordinals, or postings.

Directories use immutable bounded pages with copy-on-write paths. Page fanout,
page bytes, and traversal depth have explicit limits. The root has a constant
number of directory references and aggregate counters. A flush reuses unchanged
subtrees. Inserts and page splits copy only affected paths. Directory builders
sort the new entries with bounded buffers and spill when needed. A large update
must not flatten the old directory into a vector.

The file directory maps file identity to data, index, tombstone, key-bound, and
schema descriptors. The version directory maps disjoint typed PK ranges to
bounded lists of immutable version runs. A run contains `(PK, VersionStamp,
kind, file identity, ordinal)`. Range splits share unchanged subtrees. A configured
run fan-in limit triggers compaction and then admission backpressure. It must
never truncate a version lookup to its first few files.

The operation directory maps operation IDs to exact result-segment positions.
It uses a stable byte order on IDs, not a probabilistic filter as authority.
The revision directory records complete adjacent revision intervals and their
Data or Schema entries. A result segment has a bounded revision span, record
count, encoded size, and decoded size. Multiple segments can cover one flush.
A whole logical record cannot be split without a versioned continuation format;
the first implementation rejects a single oversized record before publication.

Directory validation checks ordering, child range containment, nonoverlap where
required, unique IDs, count consistency, and complete revision coverage. Readers
reject cycles and depth overflow. Writers validate new pages and reused child
identities before publication. Recovery traverses authority and coverage metadata
with bounded buffers before opening admission. This traversal can grow with
metadata size; startup is not claimed to be constant time.

## 3. Incremental flush and visibility

The flush owner pins the old manifest, schema, indexed tail through T, and
original records for `(C,T]`. It obtains construction, temporary-space, and
installation reservations before remote uploads. It then performs these steps:

1. Validate consecutive whole revisions and original result coverage.
2. Group new mutations by complete typed PK and full VersionStamp.
3. Select the last mutation for each PK in the captured delta.
4. Retain delete winners as tombstones.
5. Sort live winners by each output file's declared physical order.
6. Assign final file ordinals after winner selection and sorting.
7. Build file-local indexes, dictionaries, and postings from those final rows.
8. Write all Data and Schema result entries, including result-only revisions.
9. Update affected directory paths and freeze the complete root manifest.

The flush does not read all base rows to suppress old versions. Its new version
runs participate in snapshot winner selection. An older file can remain in the
file directory while some or all of its rows are hidden. Storage amplification
from these rows is compaction debt, not uncheckpointed tail memory.

A fixed ReadView pins `(history, schema, manifest, Q, tail roots, tail buffers)`.
For a PK, select the largest full `(revision, mutation_ordinal)` stamp from the
manifest version runs and the indexed tail through Q. A delete winner produces
no row. A live winner produces exactly its file/ordinal or memory-run location.
The same rule filters every ordered and field-index candidate. An update that
changes an indexed value hides the old candidate even if the new value does not
match the predicate. A residual predicate cannot bypass winner filtering.

Ordered reads merge bounded file cursors in typed tuple order with PK tie breaks.
Candidate duplicates are removed using the winner's exact domain and position.
Dictionary IDs and posting offsets are local to `(file identity, index identity)`.
A file ordinal is never a RunId. Dynamic missing, scalar NULL, container NULL,
complete values, and schema bindings follow the existing value contract.

Each read reserves cursor and decoded-page capacity before starting I/O. If the
run fan-in exceeds the read budget, use a bounded multi-pass merge with explicit
spill capacity or return ResourceExhausted. Do not return a partial successful
relation. Compaction policy keeps normal fan-in below that boundary.

## 4. Original outcomes and cold resolution

Every Data result stores the original operation ID, request digest, revision,
observed checkpoint, status, and affected-row count. Schema entries preserve
schema revision and complete revision coverage. Result-only and schema-only
flushes can produce no data files. They still advance C after installation.

`resolve_operation` remains asynchronous. It captures one coherent result root
and I membership. It checks accepted membership and the immutable in-memory
result tail, then follows the pinned operation directory when needed. All
publication swaps transfer result coverage atomically with the snapshot. A
lookup cannot fall between removal of a tail result and installation of its
remote reference.

A cache miss starts a bounded pinned object read. It is not NotCommitted.
A negative operation lookup is valid only after the exact directory search
proves absence and captured accepted membership rules out pending work. Missing
referenced objects, invalid checksums, duplicate operation mappings, and gaps
in covered revisions are errors. Pending or uncertain accepted operations retain
the existing API meanings. No retry creates a new operation identity implicitly.

Compaction may combine result segments and rewrite directory paths. It cannot
change or expire an original result. Data compaction need not rewrite results.
Result storage therefore grows with accepted operation history even when the
live PK set is fixed. Disk/object cost remains visible and requires capacity.

## 5. Publication and installation

Flush, conversion, and compaction share one per-history publication owner.
Construction can run concurrently on fixed inputs. Only one proposal may enter
installation preparation or CURRENT CAS at a time. A proposal records its parent
manifest identity and generation when it captures inputs.

```mermaid
stateDiagram-v2
    [*] --> Captured
    Captured --> Built: bounded construction
    Built --> Prepared: reserve install and validate current parent
    Prepared --> InFlight: freeze identity and original CAS
    InFlight --> Confirmed: exact response or exact CURRENT
    InFlight --> Unknown: uncertain completion
    Unknown --> InFlight: retry original bytes and condition
    Unknown --> Confirmed: exact identity observed
    InFlight --> Rejected: definite first-attempt rejection
    Confirmed --> Installed: atomic local swap
    Installed --> [*]: release private owners and authorize reclaim
    Rejected --> [*]: release proposal owners
```

Before CAS, reserve the new root, directory cursor metadata, survivor roots,
and handoff space. Pause Q under a unique epoch, join earlier index builders,
and build survivors `(T,frozen Q]` with bounded work. A compaction uses T=C,
so all indexed tail records survive. I and accepted completion continue.
Prepare every fallible allocation and validation required by installation.

The owner freezes publication ID, exact manifest identity, CURRENT bytes,
original parent, and IfVersion condition. Only an exact successful response or
an exact matching CURRENT observation confirms publication. An old CURRENT or
a precondition failure after an uncertain attempt does not prove rejection.
Unknown retains all resources and source identities needed to resolve and
install that same publication. A bounded retry window ending does not free it.
New admissions fail through the existing publication health gate while unknown.

Under the publication lock, installation checks history, old root, pause epoch,
and frozen Q. It swaps the manifest, version/result directories, survivor roots,
and C atomically. Compaction changes generation and root without changing C.
It keeps Q and I unchanged. Reclamation and bulk release occur outside this lock.
A confirmed proposal that cannot install blocks the history until fenced recovery.

If a compaction finishes construction after a flush changed its parent, discard
its unpublished proposal. Rebuild from new fixed inputs within bounded attempts
and a total deadline. Do not rebind old outputs to a new parent without proving
new visibility and overlap coverage. Once any CAS has started, resolve only its
original identity. Do not treat it as a stale unpublished proposal.

Cancellation drops an observer only. Close joins accepted construction, I/O,
publication resolution windows, and sampling. It reports unresolved identities
and preserves their resources or durable recovery sources. DROP first uses the
Catalog tombstone protocol, then drains owned work. Neither operation invalidates
an already pinned ReadView.

## 6. Ownership and resource policy

| Owner | Owned resources | Release condition |
| --- | --- | --- |
| Current snapshot | Root and bounded directory metadata | A new snapshot replaces it and its last reader releases it. |
| Read cursor | Pinned root, pages, decoded buffers, I/O permits | Cursor and all escaped child buffers release ownership. |
| Cache entry | Immutable bytes keyed by full identity | Eviction and last external pin. |
| Flush builder | Captured tail, construction bytes, spill files | Definite abandonment or completed install. |
| Compactor | Fixed input roots/files, bounded merge cursors, output files | Definite abandonment or completed install. |
| Pending publication | Original CAS, prepared root, source files, handoff lease | Confirmed install or definite rejection. Unknown cannot release it. |
| WAL consumer | Installed coverage and required retention floor | Explicit forward progress or consumer removal. |
| Collector | Pinned authority/protection epoch and deletion candidates | Conditional deletion completes or protection changes. |

Count a shared buffer once with a charge attached to its last owner. Track
uncheckpointed logical bytes separately from actually retained memory. A completed
flush can reduce dirty work while old snapshots still retain memory. Cache eviction
cannot refund pinned bytes. Reservations bound project accounting, not process RSS.

The current v1 path uses fixed conservative resident charges: with `R` resident
bytes and `M` bytes per base, require `R >= 2M` and at most `floor(R/M)-1`
resident histories. Defaults permit three 16 MiB bases inside 64 MiB. Four need
at least 80 MiB. Empty tables consume no base token. Old readers can consume the
remaining handoff bytes. v2 retains the handoff principle but removes the fixed
resident history count by loading data and results on demand.

The following configuration groups are proposed, not current runtime options:

| Group | Meaning and validation |
| --- | --- |
| Root metadata | Global resident root/page bytes; reserve one maximum install handoff separately from steady metadata. Reject activation if mandatory roots do not fit. |
| Directory pages | Maximum encoded/decoded page bytes, fanout, and depth. Validate child counts before allocating. |
| Read/cache | Separate data, index, and result cache bytes; bounded pinned read bytes and cursor count. Charge pinned evictions until final release. |
| Flush | Worker count, CPU bytes, temporary bytes, output object size, pending logical byte high/low watermarks. Reserve completion space before acceptance. |
| Compaction | Independent workers, CPU bytes, merge fan-in, temporary bytes, and I/O concurrency. Leave minimum service capacity for flush and reads. |
| Accumulated work | Version-run count, obsolete bytes, pending compaction bytes, result-directory debt, oldest uncheckpointed age. High/low thresholds use hysteresis. |
| Publication | Attempt limit and total resolution deadline. Unknown is an outcome, not permission to create a new publication. |
| Collection | Candidate batch size, grace interval, and protected-root scan budget. No deletion on incomplete protection evidence. |

Do not derive memory from queue slots. Reserve actual estimated bytes before
scheduling CPU or blocking work. Observation uses its own bounded capacity and
one sample task per history. A slow physical reclaim cannot consume observation
capacity. Accepted jobs retain permits until real completion.

The policy takes a useful distinction from [SlateDB tuning](https://slatedb.io/docs/operations/tuning/):
unflushed work and accumulated files can each require backpressure. It also uses
[ScyllaDB's dirty-memory accounting distinction](https://github.com/scylladb/scylladb/blob/master/real_dirty_memory_accounter.hh)
between flush progress and memory still held by owners. These are design
influences. Kivo retains local WAL durability, I/Q/C, and complete original results.

## 7. Compaction and collection

Compaction selects fixed file and version-run inputs from a pinned manifest.
It obtains independent memory, I/O, and temporary-space permits. It streams a
bounded merge by typed PK and full stamp. Multi-pass spill handles inputs above
the configured fan-in. It rebuilds file-local indexes after assigning final
ordinals. It publishes a complete root through the same protocol as flush.
It cannot delete inputs before publication and installation.

A tombstone can be removed only when the selected inputs include every older
version for that PK in the captured authority, and no unselected file can
contain such a version. Directory range/overlap evidence must prove that fact.
Otherwise preserve the tombstone. Old snapshots retain their original tombstone
and input files. The proof applies to the current proposed snapshot, not to
physical deletion of objects used by earlier readers.

WAL reclaim uses `min(installed C, required consumer floors)`. Upload, remote
confirmation without local install, compaction generation, and elapsed time do
not independently authorize it. Use the fixed authorized boundary across retries.

Object collection is a separate Engine policy. Protect current authority,
active reader roots, construction inputs, pending outputs, unresolved CAS roots,
and durable conversion/publication recovery records. Enumerate graph reachability
with bounded pages. Before deleting an object, recheck the protection epoch and
its exact identity. If the epoch changed, re-evaluate the candidate. Delete with
identity/version protection when supported; otherwise use unique immutable keys
that are never reused and prove the key is outside every protected graph.
Unsupported safe deletion capability is an explicit error, not an unconditional
fallback. A grace interval alone is not a reachability proof.

In the initial single-writer deployment, the fenced Engine owns the protection
registry. Standalone collectors and cross-process readers require durable pins
or leases and are excluded until that protocol exists. A crash ends process-local
readers but does not resolve an unknown remote publication. Startup must resolve
or conservatively protect such candidates before enabling collection. If lost
local state prevents proof, retain possible orphans. Storage leakage is preferable
to deleting possible authority.

## 8. Recovery and v1 conversion

Recovery first fences the writer and reads CURRENT. It validates format and
history before opening any row decoder. It validates root identity, directory
structure, schema bindings, complete revision/result coverage through C, and
referenced descriptor identities before opening admission. It reconstructs bounded
root handles, not a full base-row or result map. It then replays the complete WAL
tail after C and confirms recovery through the existing WAL contract.

Startup does not claim to have decoded or hashed all cold data bodies. A later
cold read verifies pinned identity, digest, framing, row domain, and content bounds.
Corruption must fail that read explicitly. Referenced absence cannot become an
empty batch, NotCommitted, or successful EOF. Metadata errors that invalidate
coverage prevent startup. Transient reads retain their original object identity
through bounded retries.

Keep the v1 reader and full path. Conversion is explicit per history and uses
one normal publication owner. Load and validate the v1 base under its existing
capacity limits. Capture a fixed Q and produce v2 data/version/result directories
covering the full history through T. The conversion may rewrite the v1 base once.
It is not a routine incremental flush. Prepare the v2 handoff before changing
CURRENT with the original v1 IfVersion condition.

Only exact confirmation plus local installation switches the runtime to v2.
A restart before confirmation loads v1 unless CURRENT proves the v2 conversion.
An unknown conversion resolves its original identity. Retain v1 objects until
all old views, construction pins, and uncertainty are gone. The v2 writer never
writes a v1 CURRENT afterward. Rollback requires an explicit export/conversion
protocol and is outside this phase.

The old binary must reject the v2 CURRENT discriminator before interpreting its
manifest. Add an old-reader fixture to verify this. The conversion must not hide
v2 objects inside a v1 envelope. Remove the existing v1 validation assumption
`generation - 1 <= target` only in the new format path; v1 validation remains
unchanged while it is still supported.

Replace full `BaseState` maps and `resident_base()` access with bounded snapshot
lookup and cursor interfaces. Keep Put, revision tokens, progress, and asynchronous
operation resolution semantics. Internal maintenance/test callers migrate to
those interfaces. Do not present a remote full-table read as a cheap accessor.

## 9. Failure matrix

| Window or fault | Required behavior and test |
| --- | --- |
| Before artifact upload | Release private leases; authority and C remain unchanged. |
| Partial upload or metadata-page split failure | Leave possible orphans; no CURRENT change; later collection needs reachability proof. |
| After root upload, before CAS | Recovery still uses old authority. Rebuild or abandon unpublished proposal explicitly. |
| CAS applied, response lost | Preserve original identity, bytes, condition, prepared install, and input pins; exact read resolves. |
| Old CURRENT or precondition failure after uncertainty | Remain unknown; never rebind or replay as a fresh mutation. |
| Confirmed CAS, crash before installation | Startup reconstructs new complete authority; local C advances only through recovery installation. |
| Installed C, crash before reclaim | Replay skips covered WAL; retry the fixed safe reclaim boundary. |
| Reclaim completion lost | Recover durable WAL metadata; never infer a second authorization. |
| Compaction parent changed before CAS | Abandon unpublished proposal and rebuild within bounded attempts. |
| Compaction/flush overlap after CAS starts | Resolve original publication first; serialize authority changes. |
| Metadata gap, missing segment, duplicate operation | Reject startup or resolution; do not fabricate empty history. |
| Cold file corruption | Fail the affected read explicitly without changing its snapshot. |
| Reader or Arrow slice outlives install/DROP/Close | Keep its bytes and object pins; release after the last owner. |
| Collector races new protection or unknown conversion | Invalidate deletion candidates and re-evaluate protection. |

## 10. Implementation tasks and acceptance gates

Implement these stages in order. Each stage retains the full v1 baseline tests.

1. **Format, directories, and fixed snapshot reads.** Add v2 discriminators,
   immutable bounded page builders, identity validators, and bounded root/cursor
   interfaces. Test page splits, depth limits, cycles, cold corruption, typed
   order, old-reader rejection, and bounded allocations. Remove no v1 path.
2. **Incremental data, indexes, and results.** Capture fixed deltas; write new
   version/data/tombstone files and complete result segments. Implement cold
   operation lookup and shared version filtering for every candidate path. Test
   cross-file updates/deletes, changing indexed values, same-PK multiple mutations,
   result-only/schema-only tails, and cache misses. Compare logical results to v1.
3. **Publication, installation, recovery, and conversion.** Share one publication
   owner; support unchanged C with new generation. Prepare bounded handoff and
   survivor roots; atomically install all directories. Test every crash window,
   unknown CAS cancellation, fixed old views, failed install, private replay,
   v1 conversion, and insufficient startup metadata capacity.
4. **Compaction, backlog control, and safe collection.** Implement fixed-input
   bounded merges, tombstone proofs, independent budgets, debt hysteresis, and
   protected graph collection. Test flush/compaction races, low resource budgets,
   slow readers, delayed deletes, lost local state, and permanently failed I/O.
5. **Combined fault and performance acceptance.** Run sustained workloads through
   repeated flush, compaction, restart, and collection. Prove complete rows,
   typed order, and original results against the full baseline. Record data,
   index, result, and metadata bytes separately. Include C progress, WAL coverage,
   queue age, admission CPU/lock time, compaction debt, pinned bytes, object count,
   and peak measured RSS with environment and concurrency.

Use two principal performance workloads: a large base with a small delta, and a
fixed live PK set with a long original-result history. Include cold/hot reads,
slow object I/O, held old views, and accepted observer cancellation. Report flush
cost separately from amortized compaction cost. No numeric acceleration target
is assumed. Do not claim sustained large-table writing before compaction,
collection, and long-duration backlog behavior pass acceptance.
