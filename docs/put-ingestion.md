# Put ingestion at I

Database now connects Catalog activation to WriteTable. Native Put succeeds only
after a checked durable WAL receipt and complete publication at I. Independent
[index publication](index-publication.md) advances Q.
[Checkpoint publication](checkpoint-publication.md) advances C after installation.
SQL and query execution are not
implemented by this runtime.

## Public entry and accepted ownership

After CREATE or open_table, call Database::writer with the exact table/history
identity. The handle never rebinds by name. submit_put checks availability and
basic row validity, then checks the instance-wide governor. A rate rejection
returns no operation ID and reserves no accepted work. A successful rate charge
is not refunded for later validation or capacity failure.

Submission reserves an instance request slot and a conservative byte charge.
The same table gate registers the operation and races with Close. Successful
submission returns PutTicket synchronously. Preparation failures remain definite
errors on that ticket. The put convenience future submits on its first poll;
dropping an unpolled future accepts nothing. Dropping an accepted future or ticket
stops observation only. Keep the ticket before starting a cancelable wait.
wait_until returns the original ID on deadline expiration and does not resubmit.

An accepted owner retains its input, completion cell, request slot, byte charge,
and lifecycle count across actual CPU and WAL work. Blocking closures own these
guards. Close does not use task-handle cancellation as proof of completion.

## Preparation and ordering

Shared bounded CPU permits precede spawn_blocking. Preparation binds an immutable
TableDef, checks field identities/types and constraints, converts Dynamic values,
checks key/access-path bounds, and hashes ordered logical input. It preserves all
rows and mutation ordinals. It performs no old-row lookup or duplicate-PK map,
sort, or gather. Invalid overwritten rows still reject the complete Put.

The digest domain is kivodb.logical-put/1. It includes table/history, schema
version/fingerprint, row count, and ordered values in declaration order. It
excludes operation ID, revision, original result, physical Arrow offsets, and
buffer padding. Dictionary values hash through their logical values. Dynamic
object names have canonical order; scalar type tags and NULL/container boundaries
remain distinct. This sorting is for object-value identity, not PK reduction.
JSON columns require valid JSON and use normalized parsed values. Floating zero
has one representation; nonfinite values are rejected.

KeyCodec binds all declared keys. Primary mutation bytes are retained; temporary
secondary/timeline tuples only check representability. PreparedData encodes IPC
before a revision is assigned. Table handoff uses try_send and never parks a CPU
worker behind a full table queue. A full prepared queue completes the accepted
ticket with ResourceExhausted before WAL.

Preparation handoff order defines candidate commit order, including successive
submit_put calls from one thread. B can commit before A if B prepares first.
To enforce causal write order, await A's success before submitting B. Waiting
for Q is unnecessary for that ordering.

## Grouping and physical execution

Each table has one undecided FIFO and one commit owner. Later input preparation
can overlap the current group's fsync. Only the commit owner assigns consecutive
revisions after I. It captures the original result with affected_rows equal to
the input mutation count and observed_checkpoint equal to the captured C.

| Configuration | Default | Implemented meaning |
| --- | ---: | --- |
| write.prepare_workers | 2 | Shared validation, digest, and IPC CPU permits |
| write.commit_workers | 2 | Shared envelope and publication-construction permits |
| write.queue_capacity | 1024 | Accepted instance request slots |
| write.pending_capacity | 128 | Per-table prepared channel capacity |
| write.max_group_records | 64 | Complete Put records per group; bounded by WAL limits |
| write.max_group_encoded_bytes | 16 MiB | Exact sum of finalized envelope bytes |
| write.group_delay | 200 us | Maximum intentional collection interval from oldest ready_at |
| write.wait_for_batch_on_idle | false | Default dispatch has no deliberate idle collection delay |
| write.accepted_bytes | 256 MiB | Conservative accepted pipeline charge ceiling |
| write.retained_bytes | 512 MiB | Per-table retained run/result estimate ceiling |

Input charge reserves twice Arrow input size, the Dynamic output ceiling, and
two maximum WAL records. It covers temporary/encoded ownership conservatively;
it does not measure allocator overhead or process RSS. Retained accounting
charges raw buffers, mutation keys, and result overhead once per record. Pins
share existing roots without a new charge. Shared buffers across separate Puts
can be counted conservatively more than once. No checkpoint reclaim exists yet;
long-running C=0 workloads eventually reach retained capacity and reject new work.

Collection captures the oldest eligible ready_at once. New arrivals cannot move
its deadline. A conservative metadata-size hint stops intentional collection;
finalization checks exact envelope sizes and keeps the largest fitting collected
FIFO prefix. Existing ready entries are drained up to the record limit even when
the hint has reached the byte threshold. A suffix returns in order and can bind
new tentative revisions without reencoding IPC. A single oversized record fails
without consuming a revision. Tests use paused Tokio time for fixed-deadline and
immediate-default behavior.

The sealed WAL bridge checks record count, envelope sum, and protobuf bounds.
WalStore checks the upstream public batch-size upper bound, including control
metadata/footer, before write. The upstream API does not expose an exact sealed
batch size before write. Measurements record actual file bytes. No unchecked
encoded-byte API is public.

One WalExecutor dispatches ready histories to independent backends. Its aggregate
buffer budget applies before append. Foreground physical capacity is
min(write.wal_workers, wal.sync_concurrency - 1). One maintenance slot is reserved.
Each history keeps its own ordered commit turn through I.
Groups contain one history only. The maximum intentional collection delay is not
an end-to-end latency bound when CPU or the physical slot is busy.

## Publication, pins, and results

Before WAL, the commit owner builds the next immutable RunStore root, complete
result root, and completion values on bounded CPU capacity. It retains raw rows
separately from WAL bytes. These staged roots are private. No pin or resolver can
observe their suffix before I.

The receipt must match identity, first/last revision, record count, and encoded
bytes. The owner then replaces runs, results, I, and diagnostics under one short
publication lock. No allocation, callback, encoding, or I/O is first required on
this successful publication path. Ticket completion follows outside the lock.
The persistent result root preserves original status, revision, affected rows,
digest, and checkpoint. Schema and result-only revisions occupy raw sequence
positions even when they have no payload.

pin_ingested captures an immutable interval within the published I prefix. It is
an ingestion-consumer interface, not a query ReadView at Q. Enumeration happens
outside publication. Pins retain their root and Arrow owners across Close.
The current persistent root can retain records outside the requested interval;
checkpoint-aware bounded reclamation is later work. Escaped arrays remain valid
through Arrow ownership; the counters do not claim exact accounting of every
escaped buffer.

Resolution returns Committed only from the published result root. Accepted work
remains Pending before I, including after a durable receipt. An absent ID can be
NotCommitted only with complete healthy coverage. Unknown WAL completion or
failed recovery cannot produce that negative verdict. Already published original
results remain available despite later service failure.

## Recovery and shutdown

C=0 startup first validates fenced remote authority and the existing local WAL.
It never initializes a missing manifest or WAL. Each inactive table privately
replays its complete tail, validates schema/input/key/digest consistency, and
restores original results and consecutive raw revisions. It then calls
finish_recovery. Catalog activates tables only after startup validation completes.
Nonzero checkpoint restart validates the remote base and complete original
results before replaying only `(C,L]`. Compacted WAL histories retain durable end
and reclaim metadata. See [recovery and maintenance](recovery-maintenance.md). Schema evolution remains unsupported.
Resource failure while restoring a retained tail fails startup rather than publishing a partial I.

Database Close seals existing write admission, drains accepted DDL, seals all
remaining tables, and joins accepted table work. Each service-owned table close
joins its preparation, commit, and physical completion before the shared WAL
executor closes storage. Object I/O closes last. Canceling a close waiter cannot
cancel these owners. Failed or aborted private preparations also join their
worker before lifecycle disposal. Explicit async Close is required; Drop is not
an awaited shutdown.

A known pre-write error rejects without consuming a revision. An uncertain
returned write error preserves the original operation IDs and fails shared write
admission. A backend sync panic or receipt mismatch fails the shared service;
it cannot become success or a negative commit verdict. Recovery determines the
original outcome. There is no automatic Put or append retry.

The real sync-path test blocks in raft-engine Handle::sync, lets same-table later
IPC and other-table IPC complete, drops observers, and confirms Close still
joins. Release performs native filesystem sync. This is a backend sync-call
barrier, not a kernel-syscall stall or power-loss certification.

See tmp/stage4-put-to-i-report.md for measurements and
tmp/write-path-implementation-progress.md for acceptance limits. DROP/recreate,
checkpoint installation and sustained checkpoint workloads remain
separate stage obligations.
