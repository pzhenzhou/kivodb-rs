# Write path review after the parallel WAL refactor

Review date: 2026-10-11. Scope: HEAD `5cdca37` plus the current working-tree
parallel WAL implementation. The remediation section records the later fixes.

The refactor provides independent physical writes across histories. The reviewed
commit and publication paths preserve the intended division between WAL durability,
ingestion at I, queryability at Q, and checkpoint installation at C. The remaining
issues are mainly availability, resource scheduling, and CPU work under locks.
No data-loss defect was identified in the inspected normal commit path. This is
not a proof against all failures.

## Remediation status (2026-10-12)

The findings below describe the reviewed implementation before the fixes. The
current changes address all five paths. Verification evidence is recorded in
[the fix report](../tmp/write-path-fixes-progress.md).

| Finding | Current behavior | Regression evidence |
| --- | --- | --- |
| WP-R1 | Typed Busy admission keeps retirement pending; accepted uncertainty remains fatal. | `retirement_queue_capacity_waits_without_failing_other_tables`; `uncertain_retirement_execution_still_seals_service` |
| WP-R2 | Owned ticket waits release maintenance capacity; bounded independent sampling stays active. Close drains actual work. | `blocked_reclaim_keeps_other_observations_fresh_and_close_drains`, including observation failure gating |
| WP-R3 | Reserve history admission and resident bytes before upload. Keep one handoff inside the total budget. | `resident_base_admission_preserves_handoff_and_recovery_capacity`; `concurrent_first_bases_reserve_handoff_and_slices_keep_byte_leases`; existing unknown/stale-install tests |
| WP-R4 | Store and history guards publish terminal failure after unwind cleanup. The owner still panics. | `close_panic_completes_store_and_history_observers` |
| WP-R5 | Admission reads published byte/result counters and owner-based retained debt. Diagnostics enumerate immutable snapshots outside publication locks. | `admission_counters_follow_i_q_c_recovery_and_last_buffer_owner`; schema/result-only coverage; separate admission profile |

The default v1 resident budget now admits three bases with one handoff. Four bases
require at least 80 MiB. Long-lived readers and escaped buffers can still block
handoff. Full rewrite workspace and complete result-history limits still apply.
The [incremental checkpoint protocol](incremental-checkpoint-design.md) defines
SD1 and its implementation tasks. Incremental storage is not implemented here.

The remaining review sections are historical evidence, including the original
reproduction outcomes and follow-up recommendations. Their line numbers refer
to the reviewed source, not the fixed source.

## 1. Questions and evaluation criteria

The review separates five questions:

1. Does a successful Put preserve the original result and become durable before I?
2. Can independent histories progress through the complete write path, including
   admission and maintenance, rather than only through separate WAL backends?
3. Can accepted work finish and checkpoints advance within the configured budgets?
4. Do Q, checkpoint installation, and reclaim preserve coherent visibility and pins?
5. Do Rust ownership, task supervision, and error types preserve those contracts?

KivoDB serves schema-first records and events. An ordered timeline within a time
window is a main access pattern. Dynamic values do not make key types or declared
access paths dynamic. The relevant engineering principles follow from that workload:

| Business requirement | Technical problem | Evaluation principle |
| --- | --- | --- |
| Return durable write results with low latency | Sequential append, sync latency, write amplification | Batch complete operations; encode before the exclusive write turn; keep ordering local to a history. |
| Write independent tables concurrently | Scheduling and shared-resource contention | Bound active I/O, skip unavailable histories, and check admission and maintenance for indirect coupling. |
| Read a correct ordered timeline | Version visibility and ordered indexes | Publish complete immutable roots; use Q for candidate screening; retain typed tuple order. |
| Bound uncheckpointed state | Queueing and memory ownership | Charge accepted work until completion; retain leases with shared buffers; reserve space for checkpoint handoff. |
| Recover original outcomes | Persistence and publication protocols | Preserve operation identity and uncertainty; reclaim only confirmed installed coverage permitted by consumers. |
| Close or DROP safely | Task and resource lifecycle | Drain owned work; preserve reader pins; complete all close observers even when an owner fails. |

These criteria do not require a new scheduler framework, storage trait hierarchy,
index format, or incremental checkpoint implementation in this change.

## 2. Current design and positive findings

The normal path is:

1. `submit_put` checks lifecycle and admission, reserves request and byte capacity,
   assigns an operation identity, and creates an owned `Accepted` task.
2. Bounded preparation validates typed input, normalizes Dynamic values, creates
   keys and the logical digest, and encodes Arrow IPC.
3. A per-table commit owner chooses a FIFO group, binds consecutive revisions and
   original results, and stages immutable ingestion roots before WAL submission.
4. WalExecutor dispatches the group to its history backend. Foreground capacity is
   `min(write.wal_workers, wal.sync_concurrency - 1)`. One maintenance lane is reserved.
5. The history lease covers final state checks, append, synchronized metadata,
   and the durable receipt. The commit owner then publishes I and completes Put.
6. Index work publishes a complete prefix at Q. Checkpoint construction selects
   PK winners before sorting and assigning file ordinals. Confirmed remote
   publication and local installation advance C. Consumer retention limits reclaim.

The following choices are appropriate and should remain:

- One raft-engine instance per history removes the old shared physical append
  turn. The real-sync barrier tests require B to complete durability and Put-to-I
  while A is blocked. Separate files do not change the global backend-failure policy.
- The same-history owner waits through I before deciding another group. A WAL
  receipt alone is not a successful Put. Dropped ticket observers do not cancel work.
- Backend reads and purge share an instance-isolated lane. raft-engine 0.4.2's
  thread-local block cache omits Engine identity. Sharing a read/purge thread across
  engines would be incorrect; moving appends to shared blocking workers is appropriate.
- `ReadView` pins base, schema, index roots, and tail. Data above Q cannot hide base
  rows. PK locators, ordered tuple roots, and field postings have separate roles.
  Identical ordered paths share physical roots. Memory row IDs remain distinct from
  checkpoint file ordinals.
- Checkpoint retries retain the original publication identity and conditional-write
  inputs. WAL reclaim follows installed C and registered consumer floors.
- Resident Arrow buffers retain reservations through
  [storage ownership](../src/engine/storage/ownership.rs), including escaped slices.
  This avoids releasing a base's memory reservation while its buffers remain live.

Sources: [commit owner](../src/engine/write/worker.rs),
[WAL executor](../src/engine/wal/executor.rs),
[history backend](../src/engine/wal/history.rs),
[index publication](../src/engine/write/indexing.rs),
[index organization](../src/engine/index/snapshot.rs),
[checkpoint construction](../src/engine/checkpoint/build.rs), and
[checkpoint publication](../src/engine/write/publication.rs).

## 3. Findings by category and severity

P1 means a high-priority availability or isolation defect under a supported
configuration. P2 means a material capacity, performance, or failure-path defect.
Severity does not imply that data loss was observed.

| ID | Category | Severity | Trigger | Consequence | Evidence |
| --- | --- | --- | --- | --- | --- |
| WP-R1 | Error classification / lifecycle | P1 | Retirement meets a full WAL maintenance queue | Healthy tables enter global write failure and require recovery | Reproduced |
| WP-R2 | Cross-table scheduling | P1 | A slow reclaim occupies the only upper maintenance worker; WAL backlog gating is enabled | Other histories lose fresh observations and reject Put | Reproduced |
| WP-R3 | Memory / checkpoint capacity | P2 | Four installed bases consume the default 64 MiB resident budget | No table can reserve the next 16 MiB checkpoint handoff | Reproduced |
| WP-R4 | Rust lifecycle / panic completion | P2 | Backend sync panics during synchronous close | Store remains Closing with no owner able to complete repeated close | Reproduced state; wait consequence follows from code |
| WP-R5 | CPU / lock duration | P2 | Backlog gating is enabled and result history grows | Every Put scans history while holding admission and publication locks | Static path and complexity analysis |

### WP-R1: Queue rejection must not fail the entire write service

**Source:** [retirement.rs](../src/engine/retirement.rs), `Owner::run`, lines 151-174;
[executor.rs](../src/engine/wal/executor.rs), `maintenance`.

WalExecutor returns `ResourceExhausted` before accepting a maintenance command when
the maintenance admission count reaches `write.queue_capacity`. Retirement treats
every error as fatal: it marks WriteService failed and quarantines the entry.
It does this even when `WalStore::is_failed()` is false and no retirement write began.

**Reproduction:** Set queue capacity to 1 and checkpoint workers to 2. Retain A's
WAL through revision zero, checkpoint A, then release retention while holding A's
reclaim sync. DROP an idle B with zero retention delay. B's retirement is rejected
by the occupied queue. The write service fails, although the WAL store remains
healthy. A's later Put is rejected after its sync is released.

**Minimal change:** Preserve matchable pre-admission errors. Keep definitely
unaccepted retirement work pending and reschedule it within the existing owner.
Apply global failure only to backend uncertainty or fatal worker/storage failure.
Do not retry an uncertain backend mutation or undo the confirmed DROP receipt.

**Acceptance:** Queue saturation delays retirement, then retirement completes after
capacity returns. An unrelated table remains writable. Actual uncertain retirement
I/O must still fail the service and require recovery.

### WP-R2: The upper maintenance scheduler reintroduces cross-table blocking

**Source:** [maintenance.rs](../src/engine/write/maintenance.rs),
`request_maintenance`, `maintenance_turns`, and `turn`, lines 275-450;
[backlog.rs](../src/engine/write/backlog.rs), `admit`.

The upper scheduler has `checkpoint.workers` workers, which defaults to one.
Each worker awaits a complete table turn, including `reclaim_and_purge`. WAL usage
sampling runs at the start of that same turn. While A waits for reclaim completion,
B cannot run its sampling turn. After three retry intervals, B's observation is
stale and its backlog gate rejects Put, even when B's own WAL is small and healthy.

The executor's reserved maintenance slot does not remove this dependency. Making
`observed_bytes` independent of A's append lease also does not help when B's sample
is never scheduled. Without WAL observation gating, this path still delays B's
maintenance, but it does not by itself reject B's foreground Put.

**Reproduction:** Enable backlog WAL thresholds well above actual usage, use the
default single checkpoint worker, and set retry interval to 100 ms. Hold A's
authorized reclaim sync. B's observation ages beyond 300 ms; B receives
`Backlog { reason: "WAL observation unavailable or stale" }`.

**Minimal change:** Keep observation and maintenance dispatch able to advance while
an owned WAL maintenance ticket waits. Preserve one outstanding command per history,
bounded work, and explicit completion ownership. Increasing the worker count alone
only moves the saturation threshold; it does not remove the coupling.

**Acceptance:** Hold A's reclaim sync longer than the freshness interval. B keeps
fresh observations and can Put while below its own watermarks. Close still drains
the real A task. Genuine missing observations must continue to block affected tables.

### WP-R3: Installed bases can consume all checkpoint handoff capacity

**Source:** [publication.rs](../src/engine/write/publication.rs), resident acquisition
in the publish path, lines 368-382, and `recover_base`;
[configuration](../src/common/config/kivo_config.rs), `CheckpointConfig`;
[derived budgets](../src/common/config/maintenance.rs), `MaintenanceLimits::derive`.

Each installed base retains a reservation of `checkpoint.memory_bytes`, regardless
of its small actual contents. Preparing the next base requires another reservation
while the old base remains valid. Defaults are 16 MiB per reservation and 64 MiB
total resident capacity. Validation permits all four reservations to become
installed bases and does not preserve one handoff reservation.

**Reproduction:** Create four tables. Put one row and complete one checkpoint in each.
No external ReadViews are retained. A second Put in the first table succeeds at I,
but its next checkpoint fails with `ResourceExhausted` for
`checkpoint resident ownership`. Releasing readers cannot solve this case: the
four current installed bases own all capacity. Restart with the same four bases
and budget does not create additional headroom.

This is an existing resource-policy issue exposed by multi-table use, not a reason
to discard valid leases or a WAL ordering defect. The earlier 16-table profile
encountered the same issue with proportionally larger reservations.

**Minimal change:** Reserve handoff capacity separately from installed-base capacity,
or enforce the equivalent invariant when admitting another resident base. Diagnose
insufficient capacity before uploading a complete replacement checkpoint. Continue
to charge old versions held by readers. Avoid adding a new checkpoint architecture
just to address this reservation problem.

**Acceptance:** A supported multi-table configuration always has a bounded install
turn available when no external old views are retained. An unsupported capacity
combination fails explicitly before it consumes that last handoff space.

### WP-R4: Close has no unwind completion guard

**Source:** [store.rs](../src/engine/wal/store.rs), `WalStorage::close`, lines 717-778;
[history.rs](../src/engine/wal/history.rs), `WalStorage::close`, lines 953-995.

Both close implementations set Closing before dropping backend resources. They
record the final result, set Closed, and notify waiters only after normal return.
raft-engine 0.4.2 calls `sync().unwrap()` when closing a log writer. A sync error
therefore unwinds past both completion updates.

**Reproduction:** Arm the existing history sync fault immediately before calling
synchronous `WalStore::close` on a thread. Release the fault with an error and join
the panicked thread. The registry still reports Closing. A concurrent or repeated
synchronous close waits for a state transition that now has no completing owner.

The async WalExecutor wrapper can report the blocking-task failure and cache that
error for its own Close observers. That does not repair the synchronous store's
state. The finding is not a claim that every `Database::close` call hangs.

**Minimal change:** Give close completion an RAII guard that records terminal
failure and wakes waiters during unwind. Preserve the fatal durability policy;
do not convert failed sync into success or resume write admission.

**Acceptance:** A close-time sync panic remains fatal, but all close observers get
a terminal failure. No caller waits permanently in Closing.

### WP-R5: Backlog admission performs history-sized work under locks

**Source:** [mod.rs](../src/engine/write/mod.rs), `submit_put`, lines 499-536;
[backlog.rs](../src/engine/write/backlog.rs), `admit`;
[maintenance.rs](../src/engine/write/maintenance.rs), `maintenance_sample`, lines 184-238.

With backlog enabled, every Put calls `maintenance_sample` while holding the table
admission gate. The sample also holds publication and maintenance locks while it
enumerates raw runs, every retained operation result, and retained-view records.
`raw.logical_bytes()` traverses mutations and Arrow memory accounting too.

Complete result history survives checkpointing. A workload that repeatedly updates
one PK can therefore have a tiny live relation but an increasingly expensive Put
admission path. Scanning N accumulated results on every sequential write contributes
quadratic total work as history grows, until configured limits stop it. The locked
scan can also delay I, Q, and checkpoint publication. It runs synchronously on the
caller thread, often a Tokio worker.

**Minimal change:** Maintain cheap admission counters with append, trim, install,
and result-root updates. Keep expensive diagnostic enumeration outside publication
locks and off the synchronous admission path. Preserve coherent counter snapshots;
do not replace them with an unrelated stale observation.

**Acceptance:** Compare admission CPU and publication lock time at increasing result
counts while keeping the live PK count fixed. This review identifies the complexity;
it does not claim a measured latency regression or a specific speedup from the fix.

## 4. Rust abstraction and ownership assessment

The existing boundaries are sufficient. WalStorage defines checked synchronous
storage behavior; WalExecutor owns runtime scheduling. HistoryLog owns one backend,
and WalStore owns routing, root lifecycle, and global failure. The private sealed
Put bridge avoids exposing unchecked encoded bytes. A new forwarding trait or a
separate directory module would not resolve the findings.

`Arc<Accepted>`, entered-call guards, byte reservations, and owned task completions
correctly separate observer cancellation from accepted work. Weak recovery cursors
avoid retaining an open database. Published persistent roots remain immutable.
Checkpoint Arrow buffer leases handle slice lifetimes explicitly; Arc ownership
alone would not establish that accounting contract.

The principal Rust-level weaknesses are loss of error distinctions in retirement
(WP-R1), incomplete lifecycle finalization on unwind (WP-R4), and excessive work
within nested lock lifetimes (WP-R5). Address these at their current owners.

There are still necessary copies: preparation retains raw Arrow references for I,
IPC is copied into envelopes, and protobuf framing copies entry payloads. Mutation
metadata is also cloned across preparation and staging. These are costs to measure,
not evidence that unsafe zero-copy code or a new format is justified.

## 5. Capacity and performance interpretation

The previous [parallel WAL measurement report](../tmp/multi-table-wal-verification.md)
measured 1/4/16 histories with 1/2/4 foreground slots. Its 16-table component cases
showed about 1.92x small-record throughput and 1.62x mixed-record throughput from
one to four slots. Integrated checkpoint workloads gained less. These are earlier
local release measurements, not benchmarks rerun for this review. The one-slot
control used the new layout; it was not the old shared-engine implementation.

Other explicit boundaries remain:

- Effective concurrency also depends on byte reservations. The sealed Engine path
  charges six `max_group_bytes` ceilings per accepted WAL group. Raising worker
  counts without enough `max_buffer_bytes` cannot use all those slots.
- Each open history owns a metrics thread, an isolated read/purge thread, backend
  state, and files. `max_open_logs` limits instances, not exact RSS or descriptor count.
- `observed_bytes` is a segment-span estimate. With the default target, baseline
  append and rewrite files contribute 512 MiB per history to that estimate. This
  is not measured allocated disk usage. WAL high/low watermarks are opt-in controls,
  not a hard disk quota or permission to delete required segments.
- Full checkpoint rewrites and complete result retention impose a finite capacity
  envelope. Parallel WAL does not remove rewrite amplification or result-history
  limits. An incremental checkpoint/result-retention redesign is separate work.

## 6. Verification and follow-up order

The review read the Rust implementation and current design documents. It also
checked the Go write-path, index, catalog, and Dynamic contracts for business intent.
The `rust-refactor-plan.md` referenced by AGENTS.md is absent in this checkout.
Current Rust code takes precedence over historical skeleton descriptions.

Four temporary probes passed by reproducing WP-R1 through WP-R4. They used the
existing real backend sync fault and the Memory object adapter. The close probe's
panic was expected. Probe source is retained as
[a reproduction patch](../tmp/write-path-review/reproduction.patch), with
[output](../tmp/write-path-review/probes-all.log). Temporary additions were removed
from source files after the run. WP-R5 is a static analysis finding.

The unchanged implementation was then checked with
`CARGO_INCREMENTAL=0 cargo test --locked --lib`: 113 tests passed and 7 profiles
were ignored. Local documentation links and whitespace were checked. This review does not claim real-S3, power-loss, peak-RSS, or new
throughput verification. The original review deliverable included no production fixes; the remediation
section above describes the subsequent change.

Fix WP-R1 and WP-R2 first. Then establish checkpoint handoff headroom and panic-safe
close completion. Address the admission scan before drawing sustained-throughput
conclusions from parallel WAL. Add each reproduction as a permanent regression test
with its corresponding fix; preserve the existing ordering, cancellation, recovery,
visibility, and retained-buffer tests.
