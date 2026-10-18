# Restricted flat-write accounting

This document defines the allocation model for the P0 write experiment. It does
not describe the default Vortex compressor. It does not activate a production
writer. Production temporary-file ownership and quota enforcement belong to
IR-P1-04.

## Supported input and strategy

The experiment uses Vortex 0.88.0, Arrow 59.3.0, and the pinned Rust toolchain.
The caller owns a single physical RecordBatch. The file contains one nonempty
chunk and one data segment. The writer uses FlatLayoutStrategy explicitly.
File statistics are disabled. The experiment clears imported array statistics
before serialization. It accepts only the audited built-in array encodings.
It rejects custom extensions, dictionaries, views, compression encodings, and
shredded Variant. Unshredded Parquet Variant keeps binary metadata and value
children. Boolean constants used for validity are allowed. Other constant
payloads are rejected.

The verified physical depth cap is 16. A 32-level fixture exposed the pinned
Vortex DType FlatBuffers verifier limit on readback. Do not admit that shape on
the basis of successful writing alone. The history stores data_depth and
data_nodes. Catalog schema checks include List element nodes, the two system
columns, and Variant storage children. The correctness profile permits at most
4096 physical nodes. Existing legacy-format schema limits are separate.

## Quantities

All arithmetic is checked before using a result as a capacity.

- B is Arrow's retained array memory size. Counting aliases more than once is
  conservative. B does not claim unique process allocation accounting.
- N counts physical Arrow nodes, including the batch root.
- D is the maximum physical Arrow field depth.
- H counts Arrow field/type/name/metadata capacities and schema-level metadata.
- S = 4096 + 4H + 256N bounds the IPC schema stream before serialization.
- C = 4N + 4 bounds imported canonical nodes, including offsets, validity,
  temporal or Variant wrappers, and the root.
- A = 4096 + 256C + 2S(D + 1) bounds array serialization metadata.
- F = 4096 + 2A + 5S bounds trailing footer, schema metadata, and framing.
- E = B + 128C + 252C + A + F bounds encoded file bytes.
- R = B + 128 KiB + 1024C + 256N(D + 1) + 8(A + F) bounds encoding scratch.

The file output and retained caller input have separate owners. R includes an
additional B for import normalization. It does not count an entire output Vec
as scratch. The file-sink fixture uses a real temporary file. Allocator internal
bookkeeping, shared session registries, and the already running Tokio runtime
are not process RSS guarantees from this formula.

## Source accounting

The source paths below refer to the exact locked crate versions in Cargo.lock.
No upstream code is copied into Kivo.

| Source | Accounted behavior |
| --- | --- |
| vortex-arrow/src/convert.rs | Fixed-width imports share buffers. VarBin and List trim offsets. Offset normalization copies are bounded by retained input buffers. Struct null removal copies array descriptors. The 256N(D+1) charge covers descriptor copies on nested paths. |
| arrow-schema/src/field.rs, arrow-ipc/src/convert.rs | Field size includes names, nested types, and metadata capacities. IPC uses fixed tables and bounded vectors. S charges field framing separately and covers metadata strings and sorting vectors. |
| vortex-array/src/arrays/*/vtable | Audited scalar/list metadata consists of fixed protobuf fields. Struct and extension metadata are empty. Unshredded Variant has no typed-value DType payload. The probe checks metadata length at most 32 bytes, at most two buffers per node, and unchanged wire IDs. Boolean constant scalar buffers have a separate 128C file charge. |
| vortex-array/src/serde.rs | Serialization retains a tree of Arc references, metadata, and child/buffer vectors. It constructs one array FlatBuffer. No value compression runs. Field tables, buffer descriptors, child indices, and empty statistics fit the 256C metadata charge. Padding uses one shared zero buffer; 252C bounds four 63-byte padding gaps per canonical node. |
| vortex-file/src/segments/writer.rs | One data segment fixes segment-directory cardinality. Buffer references and their Vec growth are charged per node. The one-slot channel alone is not used as a memory bound. |
| vortex-file/src/footer/serializer.rs | Footer buffers remain live while later buffers are built. F includes DType, layout, one segment descriptor, Arrow schema metadata, postscript, and the optional inline array node. The 8(A+F) term charges live builders, growth, and retained copies together. |
| vortex-io/src/tokio.rs and the experiment's DrainSink | The drain adapter copies at most 64 KiB at a time. The Tokio file adapter can retain a second copy of that chunk. Both copies are charged. |

The 1024C term charges imported array objects, serialization-tree objects,
Arc/control headers, vector capacity growth, and registry/context entries. Child
and buffer vectors are charged by their total edge count, not as an unbounded
per-node allowance. Type/name data has its separate S(D+1) charge. The fixture
checks that Arrow ArrayData is no larger than the 256-byte descriptor charge on
the tested target. Dependency or target-layout changes require this audit again.

The probe checks imported node count, buffer count, buffer bytes, metadata size,
encoding IDs, and alignment before invoking the file writer. It checks actual
file size and trailing footer size against E and F. Boundary tests cover null
validity constants, slices, offsets, alignment residues, maximum UInt64 system
values, nested structs, wide names, and unshredded Variant. These tests validate
the implementation against the model; observed file sizes alone are not its
allocation argument.

## Failure and completion

Vortex's write loop can return early on sink I/O failure while its nested layout
task still exists. Dropping that task handle requests cancellation but does not
join it. The experiment's drain adapter retains the first I/O error, discards
later output, and lets the writer reach its layout join. It then returns the
original error. A failed artifact is never reported as successful output.

The outer owner must also run to completion. The cancellation fixture drops the
observer, keeps the file and resource lease in the owner, resumes blocked I/O,
and joins the owner before releasing the lease. This is a local ownership
fixture. It does not establish S3 upload, remote publication, or recovery.

The experiment's FlatWriteLimits checks E, R, and F before creating the IPC
schema stream or importing Arrow arrays into Vortex. Separate boundary cases
reduce each capacity by one byte and require rejection without output. The
exact computed capacities permit writing. Overflow and unsupported physical
shapes fail before output. These checks establish representability for the
restricted prototype; the production owner must acquire the corresponding
leases before accepting work.
