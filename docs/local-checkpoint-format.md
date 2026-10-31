# Local checkpoint artifacts

Scope: This document describes the current full-checkpoint implementation.
For the new format, use the [protocol baseline](index-protocol-baseline.md)
and [index refactor](index-structure-decision.md). Existing behavior is not
proof that the replacement format or its readers are implemented.

This document specifies the implemented local proposal format. See
[checkpoint-design.md](checkpoint-design.md) for the authority protocol and
[write-path-index-design.md](write-path-index-design.md) for index semantics.
A local proposal is not a published manifest. It cannot advance C or authorize
WAL reclamation.

## Capture and ownership

`WriteTable::request_checkpoint` captures a ReadView at T = Q before it enters
the maintenance queue. Repeated requests share the same completion through
LocalReady. Later revisions do not change T. A C = Q request completes
without files. Schema-only and result-only nonzero prefixes produce results and
explicitly empty data, index, and visibility collections.

The builder combines the immutable resident base with the fixed `(C,T]` raw tail.
It starts with base winners and complete original results. Tail mutations replace
winners by full VersionStamp before sorting and assigning new file ordinals.
Covered raw records are not required after installation and reclamation.
See [checkpoint publication](checkpoint-publication.md) for remote authority.
The local validator does not install a base or reopen Engine admission.

The scheduler has an independent FIFO checkpoint lane. There is at most one
queued or active request per live history. The lifecycle's open-history limit
bounds this queue. A worker reserves its workspace before dispatch to Tokio's
blocking pool. A separate temporary-space token follows the local directory
through LocalReady and cleanup. Completed local output does not occupy a CPU
worker. Index turns use their separately reserved capacity.

A queued request waits when all local directory tokens are retained. It does not
occupy a blocking worker or close Put admission. `discard_local_checkpoint`
releases a completed local proposal. This operation is service-owned. Canceling
its observer does not cancel deletion. Close cancels queued builds, joins active
builds, and cleans their owned files. Cleanup failure retains the directory,
space token, byte debt, and error. Close reports unresolved cleanup failure.

A directory belongs to the runtime, not to a ticket or diagnostic snapshot.
`LocalReady` records an observed completion; it does not promise file lifetime
after discard or Close. Orphan directories from process failure are not remote
authority. This stage does not implement orphan collection or a global disk quota.

## Format versions and descriptors

All control formats use JSON with unknown fields rejected. Manifest, artifact,
index, KeyCodec, result, and posting versions start at 1. Unknown versions fail
explicitly. Row and index data use Vortex 0.90 with Arrow 59.3.0. Dependency
upgrades must revalidate this physical contract.

The manifest contains history, schema definition, T, a fresh publication ID,
the next generation, and the pinned installed manifest identity. Generation 2
is the first proposal after the initial C = 0 generation. Private test runtimes can omit the
parent identity. Production Catalog preparation binds the confirmed parent.
The proposal has no remote object version tokens. The object adapter does not
own its publication protocol.

Each artifact descriptor contains:

- Independent format version and artifact kind.
- A safe local file name, exact byte length, and whole-object SHA-256.
- Record count, half-open record interval, and decoded allocation ceiling.
- Exact physical Arrow schema, except for the JSON result segment.
- An inclusive encoded key range for each data or index object.
- FileID and physical index aliases or stable field path, as applicable.

Objects split before they exceed the configured codec byte limit. Index splits
retain contiguous record intervals. Equal field values can span objects and
files. All matching descriptors are part of the complete coverage. A single
entry or minimum Vortex container that cannot fit fails with a capacity cause.
The local manifest is written last. Files and their directory are synchronized
before LocalReady. These actions do not establish remote durability.

## Data and index layout

The builder first resolves all mutations by full `(revision, mutation_ordinal)`.
A winning Delete removes the row. It then sorts surviving complete rows by the
timeline tuple. It uses Arrow interleave and take kernels to gather rows. It
assigns a new immutable FileID only after the file boundary is fixed. Different
physical schemas or metadata create separate files. Dictionary arrays expand to
their logical value types; field and schema metadata remain attached.

Data files have three columns: `row struct`, `revision u64`, and
`mutation_ordinal u64`. The descriptor also records the inner row schema.
Dynamic values remain unshredded Variant. The Vortex file stores a Dynamic
column as a plain struct of its `metadata` and `value` bytes; the pinned Arrow
schema carries the Variant extension. Nested NULL and empty container values
retain the codec's existing contract. `AllVisible` declares the complete row
domain of every winner-only file. Memory RunId and input row positions never
become persisted RowRefs.

Ordered artifacts contain typed `keys struct`, `key_tuple binary`,
`pk_tuple binary`, the full stamp, `file_id utf8`, and `row_ordinal u64`.
Entries sort by key tuple then PK. Identical declared tuples share a physical
index and preserve their alias IDs. Timeline has logical alias 0. The primary
index uses the same physical columns and covers every final row exactly once.

Field artifacts combine a typed dictionary entry with one direct posting page.
Their columns are `value`, `value_key binary`, `value_id u64`, `file_id utf8`,
`page_no u64`, `page_span u64`, `cardinality u64`, `encoding u32`,
`payload_version u32`, and `payload binary`. IDs are assigned in sorted value
order for a field across the whole checkpoint. The same value has the same ID
in different files. The typed value repeats when it has more than one page.
Each record's cardinality describes its page. Complete value membership is the
union of all declared records for that ID. No overflow locator is needed for
this bounded direct representation.

Posting encoding 1 stores a big-endian u64 count and increasing u16 offsets.
Encoding 2 stores a big-endian u64 count and u32 half-open ranges. The exclusive
range end can be 65,536. Encoding 3 uses checked portable Roaring pages. The
writer chooses the smallest payload. The validator checks versions, counts,
full input consumption, page arithmetic, span, cardinality, and offset bounds.
File ordinals and page calculations stay u64.

Vortex file-level min/max statistics are disabled. Vortex 0.90 attempts to create
an unavailable Variant builder for a nested struct statistic. The checkpoint's
own range and typed-key validation provide its index integrity checks. Bloom is
not implemented; configuration rejects `base_bloom = true`.

## Results and validation

The result segment covers every revision in `[1,T]`. Schema records carry their
complete definition. Data records preserve operation ID, request digest, schema
version, status, revision, observed checkpoint, and original affected-row count.
An overwritten or deleted row does not remove its operation result. The format
does not expire results or infer affected rows from winner count.

The validator checks bounded control metadata before reading artifacts. It
checks file length and SHA-256 before codec restoration. It verifies data schema,
unique PKs, timeline order, stamp/result membership, visibility domains, and
ranges. It reconstructs canonical indexes from restored typed rows and compares
every declared index interval. This rejects missing coverage, wrong aliases,
wrong typed tuples, stale ordinals, invalid postings, and extra descriptors.
Reconstructing these local artifacts is evidence for format correctness. It is
not evidence for nonzero checkpoint restart or remote installation.

## Capacity contract

`common::config` owns worker, workspace, temporary-byte, winner-map, rows-per-file,
file-count, object-byte, descriptor-count, manifest-byte, result-byte, and result-
record limits. Maintenance derivation reserves index and checkpoint capacity
separately. Temporary reservations cover whole bundles, including partial files.

The builder charges conservative raw-input, physical-schema, winner-map,
dictionary, and descriptor envelopes. It checks codec input/output limits and
bounded serialization during growth. Independent validation runs after private
build roots are released. Utilization reports input bytes, charged workspace,
final winners, result coverage and bytes, local artifact bytes, object count,
and total build duration. Some failure counters describe the prefix examined
before the limiting condition. Cleanup debt counts charged attempted bytes,
which can exceed the bytes of a partial file.

These are logical resource bounds, not a hard allocator or process RSS meter.
Arrow shared-buffer accounting is conservative. Vortex compression, allocator
rounding, runtime tasks, and dependency-owned execution resources are not exact
per-allocation measurements. The current builder has no spill or incremental
rewrite path. The winner-map entry limit includes keys encountered before their
final deletion. A small final relation can still exceed the input or result limit.

`CheckpointCapacity` records the limiting resource, required amount, and limit.
A bounded serializer or codec can report a lower bound of limit plus one.
This terminal cause blocks new submissions for that history. Already accepted
work keeps its original completion contract. Operation resolution and old
ReadViews remain available. Repeated manual requests return the capacity cause;
they do not retry unchanged impossible work. A supported capacity increase and
fenced restart, or a later migration path, is required to clear this condition.

No automatic publication trigger runs in this stage. `checkpoint.publish` does
not turn a local proposal into authority. Upload, CURRENT confirmation, atomic
installation, nonzero-base restart, and WAL reclamation remain separate work.
