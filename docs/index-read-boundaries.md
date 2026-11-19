# Write-side read boundaries

These are contracts for consumer-owned interfaces. They are not implemented
remote readers. Existing whole-object reads retain their current behavior.

## Common input and lifetime rules

Every operation receives one pinned table/history, schema, comparator, and root
or manifest identity. Objects use exact key, opaque version, length, kind,
format version, and SHA-256. Half-open ranges use checked u64 arithmetic.
A caller supplies bounded request counts, input/output byte budgets, a deadline,
and cancellation observation. The service retains accepted work until it ends.
An output and every escaped Arrow slice retain the original buffer lease and
object pin. Sharing buffers does not duplicate the resource charge. Neither
stream destruction nor observer cancellation proves that I/O has stopped.

Errors distinguish Unsupported, InvalidInput, ResourceExhausted, Corruption,
conflict, transient I/O, timeout, cancellation, and unknown outcomes. A missing
referenced object is not an absent key. Errors are not empty batches or EOF.
The B skeleton returns Unsupported without advancing a consumer's Q/C or GC.
Test fixtures must not enter production composition.

## Required consumers and proposed signatures

The signatures below are design notation, not executable Rust.

| Consumer | Boundary | Required output |
| --- | --- | --- |
| COW scheduler (IR-P2-05) | `PageSource.load(root_pin, bounded PageRefs, budget) -> VerifiedPageSet` | Pages retain exact history, level, comparator, schema, authenticated footer/block identity, and decoded leases. A partial failure cannot supply negative lookup evidence. |
| Q builder (IR-P2-04) | `PkSnapshot.lookup_batch(root_pin, ordered full physical PKs, budget) -> PkResults` | One associated live or proved-absent result per requested key. A live result includes the full stamp and original location. No version-run merge. Missing pages fail the batch. |
| Recovery/result resolution (IR-P4-01) | `ResultSource.read(pinned revision/operation roots, bounded keys, budget)` | Original result records and continuous coverage under the same publication capture. A cache miss cannot return NotCommitted. |
| Compaction (IR-P4-02) | `CompactionSource.open(input_pin, budget) -> CompactionInput` | One fixed-file stream as defined below. |

PageSource does not choose paths or own tree mutation. The write-side scheduler
owns level batching, sibling requests, path sharing, CPU reservations, and
sub-batch retries. PK lookup never accepts different comparators merely because
their key byte arrays happen to compare equal. Result resolution retains the
original operation identity and completion barriers.

## CompactionInput

An input pin binds `(manifest generation, C)`, DataFileRef, FileState, table,
history, schema/layout, and comparator. The reader applies exactly that C's
persistent deletion selection. It applies neither Tail overlay nor business
predicates. Every batch includes all business fields, typed PK, revision and
mutation ordinal, plus original FileID and u64 physical ordinal for each row.
Filtering does not renumber ordinals. Final file ordinal is not a stored
business field. The transport can carry the original-position vector separately.

For each file, complete cluster tuples including PK tie breaks are nondecreasing.
Original ordinals strictly increase across batch boundaries. A stream retains
previous boundary values for validation; checking only inside each batch is
insufficient. Stream and escaped batches retain pins and leases. EOF carries
completed physical coverage and emitted live count. The consumer verifies
`live_count = physical_rows - deleted_cardinality` with checked arithmetic.
A zero-live file still requires validated complete consumption before removal.

The compaction writer merges at most eight streams under one fixed input
manifest. It checks each live PK's old location and full stamp before moving it.
No new data file is emitted for zero rows. Original operation results remain. A missing reader stops the task without a candidate publication
or authorization to delete its input files.

## Future scan integration risk

No DataFusion or vortex-datafusion dependency is needed for these boundaries.
A future adapter must align its Arrow version with 59.3 or provide an explicit
conversion boundary. Vortex file restore is not a fixed-snapshot query stream.
The current full-file restore materializes the complete relation. It does not
prove Range support, predicate pushdown, bounded scan memory, or cold PK lookup.
Dynamic stays unshredded Variant with Arrow extension metadata.
The Vortex file stores a Dynamic column as a plain struct of its `metadata` and
`value` bytes; the pinned Arrow schema carries the Variant extension. Unsupported
Variant values must not become NULL. Query projection can hide system columns;
compaction cannot. Footer schema remains subordinate to pinned Catalog schema.

## Data write admission

[Data file write admission](index-flat-write-bound.md) defines the segmented
write strategy and its input, scratch, footer, and temporary-file claims. The
writer takes these claims before it converts the batch. The file sink claims
per-segment structure bytes beyond the admission claim while it writes.

## Positioned transport contract

The consumer-owned `analytics::read::RangeSource` takes one ObjectRef and one
nonempty half-open ByteRange. The ObjectRef type binds analytics format version
1. The source cannot substitute a latest-object read. A caller supplies input
and output byte limits, a monotonic deadline, and cancellation observation.
These limits are not acquired service quotas. The supplied lease must retain
the actual resource charge and the collector protection owner when one exists.
An Arc<ObjectRef> alone is identity retention, not collector registration.

The transport adapter converts `[start, end)` to `bytes=start-(end-1)` only after
checked validation. It sends the pinned version condition on every attempt.
It verifies the response version, Content-Range start and inclusive end, total
object length, and exact body length. A missing referenced object is an error.
A changed version is a conflict. A short body or inconsistent Content-Range is
corruption. A range capability failure is Unsupported. HTTP 200 is allowed only
for a requested whole-object range within the reserved byte limit. The adapter
must reject other HTTP 200 responses before buffering their entire bodies.

The consumer owns logical retry attempts and total elapsed time. A future
transport adapter must disable hidden transport retries or include them in that
same budget. Retries preserve the exact version and range. Cancellation and
deadline prevent new scheduling. Accepted I/O keeps its input, protection pin,
and lease until actual completion. The owner must be joined by Close.

ReadBytes retains its allocation, identity and supplied lease in the Bytes
allocation owner. Clones and slices share that owner. A transport result does
not establish whole-object SHA-256 or segment checksum status. The unavailable
source validates its request and returns Unsupported. It cannot yield an empty
success. Its controlled test source is not part of production composition.

## Segment checksum verification

The data file reader verifies each segment as
[segment checksums](index-persistence-format.md#10-segment-checksums) defines.
Verification needs no second object and does not widen range requests.

Vortex owns segment coalescing. The adapter supplies an 8 MiB request cap and a
256 KiB allowed gap. Do not construct a second prefetch queue. Keep overread
bytes, request count, and copies observable.

## Resource and cache ownership

The service uses the review plan's single multidimensional reservation contract.
The resource graph is prepare → prepared → decide → WAL → I/Q. Admission reserves
slots, input/conversion bytes, revision/result coverage, retained Q state and
completion capacity atomically, in service-before-history order. A failed check
returns every dimension. Preparation can tighten charges. It cannot await
unbounded expansion while holding a partial reservation. CPU and finalizers
are released before waiting for WAL. Maintenance reserves its handoff before
pausing Q. No publication lock spans acquisition, I/O or reclamation.

| Dimension | Ownership and release |
| --- | --- |
| Accepted completion | Transfers to actual prepare/WAL/Q owners; observer cancellation does not release it. |
| Q workspace | Covers temporary decode/build buffers; releases after the worker joins. |
| Retained state | Covers accepted growth, new nodes, current roots and old snapshot nodes; shared nodes have one charge. |
| Handoff | Covers the full allowed Tail bound R plus root/install overhead; survives transfer until the retained owner has capacity. |
| Encoding | Covers input retention, scratch and footer separately from output space. |
| Temporary file | Acquired before file creation; survives encoding, hashing, upload and any retained retry responsibility. |
| Upload | A separate global 256 MiB whole-object buffer; retries and the sender share one immutable allocation. |

R must use maximum allowed mutations and typed key bytes plus worst-case node
copies and base-overlay distribution. A snapshot of current survivors is not an
upper bound. The node layout owner must supply fixed node charges. A configuration
check of `handoff >= R + root_overhead` does not derive or enforce R by itself.
Single-revision representability is checked before durable decision. A valid
accepted request that cannot finish indicates an accounting defect.

Metadata, cached data, Range in-flight bytes, and upload buffers have separate
limits. The cache stores encoded Vortex segments, Vortex footers, and deletion
selection pages. A cache key includes object kind, format, key, opaque version,
length and digest. A segment key also includes the segment ID. The reader
verifies the CRC32C of a segment on every read, from the cache or from the
object store. Other entries become visible only after verification. Concurrent
misses share an actual owner; each waiter has its own cancellation state. Removing
a cache entry does not release buffers retained by external slices. Do not charge
the same buffer again when it enters a second cache. Reserve at least two Range
slots and 16 MiB for Q/checkpoint work. Query readers cannot consume that reserve.

The local disk tier of the cache has an explicit capacity. It stores complete
immutable entries. A segment from the disk tier is verified by its CRC32C; other
entries are verified again on load. An entry that fails verification is a miss:
the cache discards it and the reader refetches the bytes. Corruption read from
the object store still fails the operation. Cache paths are derived from a safe
identity digest, not concatenated remote keys. Cache entries provide no authority
or GC protection after their last actual I/O owner exits.

V11–V13 and the cache/query parts of V21 are contracts for later integration.
The skeleton and local ownership fixtures cannot establish real HTTP behavior,
cache fairness, or query cancellation correctness.

## SQL request admission

The query service checks SQL bytes, parameter count, and parameter shape at
entry. Each parameter must contain one row. Slices and nested arrays retain
their backing Arrow buffers. The service counts each shared buffer once within
the request. The default limits are 1 MiB of SQL, 1024 parameters, and 8 MiB
of parameter buffers.

A request holds one `query.queue_limit` slot until execution memory is
granted. The default is 64. A full queue returns `ResourceExhausted` before
task or session creation. A FIFO semaphore limits concurrent binding and
budget planning to the smaller of the read worker count and the queue limit.
Planning uses the table schema. The planner releases its permit before the
request waits for execution memory. Scan preparation uses the admitted snapshot.

Dropping a polled query future signals the registration until the cursor takes
ownership. Dropping an unfinished cursor signals the same registration. The
first stop reason wins. Accepted blocking tasks retain their resources until
they finish. DROP stops pending requests for its history. Close seals the
database queue and drains admitted work.
