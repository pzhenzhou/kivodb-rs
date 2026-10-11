# WAL execution boundary

WalExecutor owns accepted WAL work on an existing Tokio runtime. It composes
WalStore with bounded CPU work and parallel history write slots. It does not assign
revisions, implement Put, publish I/Q/C, or combine histories in a physical batch.
The synchronous WalStorage API remains checked. Once the executor claims a store,
direct runtime mutations return Conflict. Startup recovery precedes that claim.

## Admission and ownership

Submission reserves one group slot, a conservative byte charge, and an entered
WalStore call before handing work to the owner. Admission does not wait for
capacity. It returns a matchable rejection when capacity is unavailable. Only
one accepted decided group per history can exist until WAL completion. The
[Put commit owner](put-ingestion.md) retains this ordering through publication at I.

The charge is twice the estimated retained input plus six max_group_bytes
ceilings. The ceilings cover IPC, envelopes, framing, and bounded control data.
The input estimate includes Arrow buffers, keys, results, and schema values.
Shared Arrow buffers can be conservatively charged more than once. This is an
admission accounting limit, not an exact allocator or process RSS bound. Backend
resident state, allocator overhead, and dependency thread pools remain separate.

WalExecutionLimits derives all limits from common::config. prepare_workers
bounds preparation; commit_workers bounds finalization; queue_capacity bounds
accepted groups. max_buffer_bytes defaults to 256 MiB, increased from the
previous reserved 64 MiB value. Explicit configurations must exceed six encoded
group ceilings and leave room for input. Foreground physical capacity is
`min(write.wal_workers, wal.sync_concurrency - 1)`. The remaining reserved slot
serves CREATE, reclaim/purge, and retirement. These commands have a separate
bounded queue and at most one accepted maintenance command per history.

## Execution and failure

Workers acquire CPU capacity before spawn_blocking. Preparation produces sealed
PreparedData. Finalization consumes its IPC once and binds the original result.
Ready work uses FIFO order among histories that are not busy. One decided group per history prevents a hot history
from placing multiple groups ahead of another ready history. CPU workers do not
wait for the physical slot. A busy history is skipped. Maintenance has a reserved lane, so foreground
saturation cannot consume all physical capacity. Retirement waits for every
accepted append for its history, including groups still encoding.

Each physical worker enters its HistoryLog lease, rechecks identity, schema,
expected revision, and lifecycle, then frames and synchronizes the backend batch.
Entered operations can finish during Closing. New operations fail Closed.
A receipt follows durable synchronization; it is not an ingestion receipt.

Blocking closures retain accepted-work guards and reservations. Dropping a
submission observer or a Close waiter cannot release that ownership. Explicit
async Close seals admission and joins accepted CPU and physical work before
closing the store. Runtime maintenance is also owned and drained. Repeated Close waits observe the same completion. Drop is not
an awaited shutdown.

Pre-write failures remain Rejected. A returned uncertain write error remains
OutcomeUnknown with its original identity and revision range. It fails the
shared store. Close completion is a drain result, not proof that every submitted
group succeeded. A backend sync panic becomes a supervised fatal WorkerFailed;
the service stops accepting writes and must reopen through recovery. It is not
converted into an ordinary append result or automatically retried.

The crate-private Engine bridge also accepts sealed, already finalized groups.
The Put owner prepares IPC before its history decision, sizes FIFO prefixes, and
uses the same physical queue and final state checks. It never supplies unchecked
external bytes or reencodes IPC during group finalization.

## Encoding and observations

Data metadata streams directly into the bounded final envelope. A bounded
allocation hint avoids buffer growth for representative fixtures. IPC still
copies into the envelope; raft-engine protobuf framing still copies entries.
The v1/v2 envelope bytes and original operation results are unchanged. Compact
binary metadata requires a separate versioned proposal.

AppendTimings reports CPU queue/execution, physical dispatch queue, lease wait,
framing, backend, file-write, and sync durations. Backend time includes file-write
and sync time; these fields must not be summed as disjoint phases. Written bytes
come from actual file writes. Entry copy bytes count encoded record payloads,
not control metadata. Framed bytes are the upstream approximate batch size.

The benchmark measures thread-local Rust allocation calls and requested bytes
for codec/framing phases. Reallocation moved extents are an estimate, not a
measurement of memory-bus copies. It excludes fixture construction, other
threads, and non-Rust allocations. It is not a peak-memory measurement.

## Verification boundary

The overlap tests block inside the real raft-engine FileSystem Handle::sync
call after file writing. While A is held, B completes durable append and Engine
Put publication at I. Releasing the barrier delegates to native filesystem sync.
Reopening checks original records. Dropped append and Close observers do not
cancel work. This is a sync-path barrier, not a stalled kernel syscall or a
power-loss certification.

Focused tests cover the physical cap, reserved maintenance progress, same-history
order, global fatal failure with another history in flight, runtime bypass
rejection, history publication crashes, retirement capacity reuse, independent
physical purge, and per-history watermarks. Codec and recovery tests remain.

One raft-engine metrics thread and one isolated read/purge thread exist per open
history. Reads and purge share that private lane because the dependency's cache
omits Engine identity. max_open_logs bounds the number of active backends. No
claim is made that executor byte reservations bound backend memory or process RSS.

Reproduce component measurements with `cargo bench --locked --bench wal_prepare`.
The stage report in `tmp/stage3-wal-execution-report.md` records the workload,
environment, allocation comparison, latency observations, and their limits.

The current parallel-history matrix and integrated maintenance measurements are in
[the parallel WAL report](../tmp/multi-table-wal-verification.md). The stage 3
report above is historical evidence for the earlier preparation boundary.
