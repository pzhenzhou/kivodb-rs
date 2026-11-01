# Data file write admission

This document defines how the analytics file writer admits one data batch and
bounds the resources of the data files that it writes. The code is
`storage/data_write.rs` (Vortex encoding) and
`storage/analytics/file_write/encode.rs` (admission, file split, temporary
files). The file format is in [index-persistence-format.md](index-persistence-format.md).

## Write strategy

The writer uses Vortex 0.90.0 and Arrow 59.3.0. The root write strategy is
`ChecksumStrategy` around the default Vortex strategy
(`WriteStrategyBuilder::from_session`). The default strategy splits each column
into row blocks of 8192 rows, compresses each block with BtrBlocks, and writes a
zone map for each column. Each block and each zone map is a separate segment.
`ChecksumStrategy` records a CRC32C for every segment (see
[Segment checksums](index-persistence-format.md#10-segment-checksums)).

The writer keeps the default Vortex file statistics: min, max, sum, null count
and NaN count for each leaf column, stored in the footer. They describe the
physical rows of the file, including rows that a deletion selection later hides.
The writer adds one metadata segment, `kivodb.arrow-schema/1`, with the exact
Arrow schema.

## Input shape

`DataInput::inspect` reads the shape of the batch before any conversion:

- `retained_input` is the retained Arrow memory of the batch. Aliased buffers
  are counted more than once; the value is conservative.
- `array_nodes` counts physical Arrow nodes, including the batch root.
- `array_elements` counts the elements of all physical nodes.
- `depth` is the maximum physical field depth.

The canonical bound is `retained_input + 16 × array_elements`. It bounds the
canonical Vortex form of the batch: string and binary values become views of
16 bytes each, and the other buffers are not larger than the Arrow buffers.

The history format limits the depth and the node count (`data_depth`,
`data_nodes`). The depth cap is 16, because the Vortex DType FlatBuffers
verifier rejects deeper types on read.

## Claims

The writer takes all claims in one ledger reservation before it converts the
batch. A rejected reservation returns `ReservationRejected` and writes nothing.
Each claim is a configured cap, except where the table says otherwise.

| Claim | Amount | Why it is sufficient |
| --- | --- | --- |
| `file encoding jobs` | 1, capacity `jobs` | Configuration. |
| `file input` | `retained_input`; admission requires `retained_input <= input_bytes` | The batch is the input. |
| `file scratch` | `scratch_bytes`; admission requires `2 × canonical <= scratch_bytes` | One canonical copy and the encoded output. BtrBlocks keeps a compressed array only when it is smaller than its input, so the encoded output is not larger than the canonical form. |
| `file footer` | `footer_bytes` | The writer checks the actual footer after the write. A larger footer is `ResourceExhausted`. |
| `file temporary` | `canonical + max_files × 64 KiB` at admission; admission requires this amount `<= temporary_bytes` | See [Temporary files](#temporary-files). |
| `file metadata` | `max_files × 64 KiB` | Metadata of the completed files. |

Dependency working memory is not in these claims: compressor working sets,
per-segment FlatBuffers, and zone map tables. It uses the reserved headroom of
the process memory budget.

## Temporary files

The admission claim covers the encoded array data of every file of the batch.
It does not bound the per-segment structure: segment headers, alignment
padding, zone maps, and the footer. These bytes grow with the number of
segments, which is columns times row blocks. A batch with few rows and many
columns can therefore be larger than its canonical bound.

The file sink claims these bytes while it writes:

1. The sink first uses the bytes of the admission claim that earlier files of
   the batch did not use.
2. Before the sink writes bytes beyond that amount, it grows a separate lease
   for this file in the same ledger, with the same `file temporary` capacity.
3. If the ledger has no free capacity, the write fails with
   `ResourceExhausted { resource: "analytics temporary files" }`. The sink
   removes the local file, and then the lease releases its bytes. The failure
   has no remote effect.
4. A file never exceeds `file_bytes`. The total never exceeds
   `temporary_bytes × jobs`.

When the batch completes, the writer merges the growth leases into the
admission lease and resizes it to the actual bytes of the files. The completed
files keep this amount until they are uploaded or removed. A file whose removal
fails keeps its leases in the cleanup debt.

## File split

The writer splits a batch by rows. A row range whose canonical bound exceeds
`target_bytes` is halved. A single row may use `file_bytes`; a larger row is
`ResourceExhausted { resource: "single analytics row" }`. If a written file
exceeds `file_bytes`, the writer removes it, halves the rows, and writes again.
A batch makes at most `max_files` files.

## Failure and completion

The Vortex write loop can return early on a sink I/O failure while its nested
layout task still exists. Dropping that task handle requests cancellation but
does not join it. The drain adapter in `data_write.rs` keeps the first I/O
error, discards later output, and lets the writer reach its layout join. It
then returns the original error. A failed file is never reported as output.

The outer owner also runs to completion. When the observer of an encoding is
dropped, the owner keeps the file and the leases, finishes or fails the work,
and only then releases the leases.

## Source facts

These facts are from the locked crate versions in `Cargo.lock`.

| Source | Fact |
| --- | --- |
| `vortex-compressor/src/compressor/cascade.rs` | A compressed array is accepted only when `after_nbytes < before_nbytes`. |
| `vortex-file/src/strategy.rs` | The default row block is 8192 rows. |
| `vortex-layout/src/layouts/chunked/writer.rs`, `dict/writer.rs` | Child layouts are collected with `buffered(usize::MAX)`, so encoded blocks can wait in memory. |
| `vortex-file/src/segments/writer.rs` | The file sink writes segments in sequence order. |
