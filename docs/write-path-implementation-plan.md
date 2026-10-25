# Rust Write Path Implementation Plan

Status: Stage 1 foundations and Stage 2 C=0 Catalog authority are implemented.
Shared identity/schema, TableSpec, KeyCodec, admission/tickets, typed Dynamic
conversion, Vortex recovery, and immutable posting pages retain their component
contracts. The real Rust S3 adapter supports bounded conditional I/O. Catalog
supports CREATE/open, receipts, owned DDL completion, preparation/activation,
and fenced C=0 startup. See [Catalog authority](catalog-authority.md).
WAL v1/v2 and pre-lease preparation remain intact. [Put ingestion](put-ingestion.md)
implements submission through I and private C=0 replay. Q publication, nonempty
checkpoint protocol, and query service remain unimplemented. WP0 integration
with Q/checkpoint remains incomplete. WP2A component execution and its early performance gate
are implemented; see [WAL execution](wal-execution.md). Stage evidence
and remaining work are recorded in `tmp/write-path-implementation-progress.md`.

## 1. Design inputs and scope

Implement the following contracts in the existing single crate and five source
directories:

- [Write path](write-path-design.md): capabilities, ordered Put, ownership,
  governor, accepted work, background scheduler, recovery, and close.
- [Indexes](write-path-index-design.md): typed keys, immutable roots, batch upsert,
  ReadView, Q publication, and persistent index contracts.
- [Checkpoint](checkpoint-design.md): fixed input, winner selection, artifacts,
  remote CAS, installation, uncertainty, and reclaim.
- [WAL](wal-log-design.md): existing synchronous component plus the proposed
  ordered-mutation extension in section 14 and preparation boundary in section 15.

The existing WAL v1 passed its recorded M1-M3 component checks. That evidence does
not cover v2 or Engine integration. Reclaim, retirement, and purge remain
Unsupported. The [local S3 fixture](../test/e2e/README.md) tests object-store
behavior; it is not a Rust object adapter or checkpoint implementation.
The root migration plan is absent in this checkout and is not reconstructed here.

SQL Query/Exec remain Unsupported. DataFusion execution, the Go native bridge,
C ABI, Go storage compatibility, Inventory, a separate STATE protocol, remote-only
recovery after local-volume loss and remote object GC are outside the initial
implementation sequence. Incremental checkpoint/result-segment design is an
explicit follow-on task below; the bounded full rewrite is only the first baseline.

Implement only the write path in this sequence. Reserve interfaces for queries.
Do not implement SQL parsing, query planning, predicate execution, or a query
service. Write-side index construction, Q publication, snapshot ownership, and
checkpoint consistency remain in scope.

## 2. Settled decisions and reference differences

| Decision | Implementation consequence |
| --- | --- |
| RocksDB-style ordered Put | Retain all input rows and duplicate PK mutations. Last mutation wins. No foreground duplicate map, sorting, winner selection, or Arrow gather. |
| One revision per atomic batch | Use `(revision, mutation_ordinal)` for internal row ordering. Persist winning stamps in checkpoints. Never expose partial batch Q. |
| All submitted values must be valid | Bind schema once; use Arrow validity information; check constraints and limits during key/value conversion and encoding. Do not add a redundant full validation pass. |
| Original result semantics | Native Put affected_rows counts input mutations, including repeated PKs. Preserve the original result/digest/checkpoint during replay and checkpoint. |
| Synchronous WAL preserved | Change v2 record semantics and codec validation; retain append/fsync, recovery confirmation, errors, and close contracts. |
| governor-only proactive Put rate admission | One direct instance limiter; zero disabled; one unit per batch; burst=max_rps; immediate check before ID; no refunds. No foreground byte permits or tail-memory quota. |
| Buffer lifetime is not a quota | Arrow references retain backing buffers. Test slices/children/dictionaries across Close; do not invent a foreground allocation ledger. |
| Background budgets remain | Bound scratch, retained artifacts, resident base metadata, temporary files, execution slots, and I/O. Rate and queue bounds do not establish RSS limits. |
| Reuse established structures | imbl persistent ordered maps, roaring page bitmaps, standard maps/queues, Tokio scheduling primitives, and upstream Arrow/Vortex codecs. No custom tree/bitmap/task framework. |
| Named access-path aliases | Keep separate KeyIDs for identical ordered field tuples. Share their physical index in WP4. This supersedes Go's rejection of duplicate key sequences. |
| Immutable publication | One table authority owns I/Q/C. Atomic swaps publish complete roots; `(Q,I]` cannot screen candidates. |
| Coalesced maintenance | One scheduler registry entry per live/draining history; independent index/checkpoint lanes; one pending request per lane; retained state across retries. |
| Unknown outcomes remain unknown | Preserve operation/publication identity and ownership. Retry timeout or old CURRENT is not proof of rejection. |
| Async success and visibility stay separate | put/ticket.wait succeed only after durable WAL and I. Q remains independent; read-your-writes waits for Q and then pins a new view. |
| Cancelable observation retains identity | Standard flow obtains ticket/ID before deadline waiting. Plain put under an external timeout is not cancellation-safe for result resolution. |
| Cross-batch order is commit order | Even successive submit_put calls on one thread can reorder during preparation. Causal writers await the earlier ticket before submitting the next write. |
| Independent history backends | Encode outside each history lease. Bound physical foreground slots by min(wal_workers, sync_concurrency - 1), reserve one maintenance slot, and keep one decided group per history through I. |
| Explicit group commit | FIFO prefix bounded by record count, exact encoded bytes, and fixed oldest eligible deadline. Idle dispatch is immediate by default. |
| Index microbatches | Bound consecutive complete revisions by records, bytes, and CPU work; publish one coherent Q prefix and rotate tables. |
| Unknown checkpoint publication blocks new submissions | Keep first-version pre-CAS Q pause, but stop new acceptance on that table and report uncovered Q/C barriers. Accepted writes still finish at I. |
| Capacity is finite | Full rewrites and retained result history require a measured deployment envelope. General backlog thresholds remain a separate extension before unattended sustained-service claims. |

These decisions intentionally supersede Go's batch duplicate-PK rejection and the
previous foreground winner-gather proposal. PostgreSQL/MySQL upsert behavior is
not used as a substitute for this explicit native Put contract. Go logical
fixtures remain useful for unaffected behavior. The new duplicate semantics need
additional Rust tests.

### Review disposition

| Finding | Design response | Remaining implementation/release obligation |
| --- | --- | --- |
| R1: Lost ID after plain put cancellation | Standard ticket-before-timeout flow and ID-bearing wait_until; retain async put as convenience. | Test races; future network ingress needs client-known retry identity before acceptance-response loss can be handled. |
| R2: Unknown CAS freezes Q | Compare alternatives; keep prepared-install protocol with explicit table maintenance block, barrier errors, exact resume, and fenced recovery. | Measure pause duration; continuing Q on the old base requires a separate post-confirmation rebase protocol. No bounded-Q-stall claim. |
| R3: No resource-convergence feedback | Add fault gates and debt observability; retain the accepted no-tail-quota scope. Specify backlog gate/headroom requirements separately. | A bounded-backlog policy and its settings/tests must be completed before unattended sustained operation is accepted. Governor alone is insufficient. |
| R4: Successive tickets can reorder | State the single-thread A/B counterexample and causal waiting protocol. | Deterministic preparation-order tests; no admission-order guarantee. |
| R5: Globally serialized WAL | Move pure encoding outside the lease and overlap it with I/O; keep a fair physical write slot initially. | Early overlap/Close/order tests and allocation/queue/sync benchmarks. Cross-history physical batching is a separate experiment. |
| R6: Full rewrite cost grows with base | Define finite supported envelope, terminal capacity block, and remediation. | Benchmark preloaded bases and continuous C progress; no invented supported size. |
| R7: Result history grows with operations | State finite active-history capacity and expose usage/limit. Reserve out-of-coverage semantics for any future expiration. | Single-PK long-history test; immutable result segments/on-demand lookup are future design, not current implementation. |

## 3. Implementation stages

Stage numbers are local to this plan. They do not rename WAL M1-M3 or migration
milestones. Finish each stage's relevant tests before claiming its capability.

### WP0: Compile contracts and prove dependency compatibility

Prerequisite: Read the complete design set, including failure and ownership tables.

- WP0.1 Introduce the narrow shared identity/schema and API types. Compile service
  `&self` futures with Send bounds and exclusive cursor `&mut self` contracts.
  Keep concrete construction/composition separate from consumer traits.
- WP0.2 Verify existing Arrow 59.3.0 ownership across slice, child, dictionary, and
  escaped array references. This is a lifetime proof, not a byte-permit prototype.
- WP0.3 Pin compatible imbl/roaring/governor/Tokio versions when first used. Prove
  thread-safe immutable map sharing and checked page encoding. Review features,
  lockfile, duplicate dependency types, and the pinned compiler.
- WP0.4 Prove Arrow/Vortex/Variant round trips for the admitted fixed and Dynamic
  types. Unsupported types must fail explicitly. Do not adopt Go native pins.
- WP0.5 Derive governor range and maintenance/artifact limits in common::config.
  Keep zero-rate semantics and reject nonrepresentable positive rates.

Acceptance: meaningful type/ownership/codec fixtures pass. The dependency list in
write-path-design.md is resolved with actual versions and features. No hard memory
or performance claim follows from compilation alone.

### WP1: Schema, typed keys, and table authority

Prerequisite: WP0 API and dependency contracts.

- WP1.1 Implement TableSpec compilation, immutable schema/path values, and KeyCodec.
  If shared WAL values move, preserve compatible re-exports and existing v1 bytes.
- WP1.2 Implement bounded object values and an upstream S3 adapter behind
  consumer-owned interfaces. Verify atomic conditions, opaque versions, pinned
  reads, bounded upload sources, and explicit unknown write errors.
- WP1.3 Implement Catalog create/open, initial C=0 manifest, history preparation,
  activation, receipts, and DDL rejection/uncertainty handling. Prepare alone
  never opens admission. Reserve scheduler/history slots in lifecycle preparation.
- WP1.4 Implement pointer fencing and startup authority checks. Do not silently
  bootstrap a missing active manifest or WAL.

Acceptance: typed ordering/NULL/path fixtures; create rejects existing names and
open rejects absence; DDL errors do not roll back committed remote state. Run real
S3 condition tests and fault-injected response-loss tests. No SQL capability.

### WP2: WAL ordered-mutation extension

Prerequisite: WP0 version/stamp contracts. This stage can precede Catalog work.

- WP2.1 Add WAL envelope v2 semantics for ordered, repeated-PK mutations while
  retaining v1 decoding and its distinct-PK validation.
- WP2.2 Keep payload-row references distinct, complete, and in bounds. Preserve
  original mutation-vector order through encode/decode. Never normalize winners.
- WP2.3 Keep append synchronous and preserve existing durability, failure, and
  finish_recovery behavior. Do not add a second WAL or replace raft-engine.
- WP2.4 Add real-storage ordered Put and Put/Delete/Put round trips, mixed v1/v2
  recovery, version rejection, row-reference corruption, and original-result tests.

Acceptance: existing v1 tests still pass; all section 14 WAL extension scenarios
pass. No runtime claim for duplicate-PK Put until both this stage and WP3 pass.
Historical WAL component acceptance remains unchanged.

### WP2A: WAL preparation boundary and early performance gate

Prerequisite: WP2 codec semantics and existing WAL state/error tests. Start this
before the complete Engine and checkpoint exist. Use real backend benchmarks and
internal fixture callers; do not wait for WP8 to identify serialization costs.

- WP2A.1 Introduce private checked payload/envelope preparation helpers. Move IPC
  encoding and state-independent metadata work outside the operation lease.
  Preserve the checked synchronous append path; do not expose unchecked bytes.
- WP2A.2 Recheck history mapping, schema, expected revision, and lifecycle at the
  exclusive append boundary. Count entered calls during pre-lease encoding so
  Close drains real work; prepared bytes alone do not reserve a write right.
- WP2A.3 Separate bounded CPU preparation/finalization from fair physical writes.
  Use one raft-engine instance per history and globally bounded physical slots.
  Account for its metrics thread and isolated read/purge cache lane. Do not add
  per-table append workers or multiple unresolved groups for the same history.
- WP2A.4 Measure JSON/hex metadata, IPC, framing, copied bytes, and allocations.
  Remove avoidable temporary storage through supported APIs. Leave compact binary
  metadata to a separate versioned proposal if the measurements justify it.

Acceptance: section 15 races/errors and existing WAL regression tests pass.
Demonstrate encoding progress while a different table's fsync is blocked. Report
large-table/small-table interference, lease/queue wait, encode time, and sync time.
Any deferred overlap capability must be listed explicitly, not inferred from
worker count. Do not claim concurrent physical append or cross-history batching.

### WP3: Put to I and accepted-work completion

Prerequisite: WP1, WP2, and WP2A; Dynamic requires the WP0 codec proof.

- WP3.1 Implement RunStore, staged raw records, interval pins, accepted lifecycle
  leases, completion cells, and original-result coverage through I.
- WP3.2 Implement synchronous nonblocking submit_put and PutTicket; convenient put
  submits on first poll then waits. Add ID-bearing ticket.wait_until and document
  ticket-before-timeout usage. Add shared governor direct admission.
- WP3.3 Bind schema once and integrate constraints/conversion checks with encoding.
  Keep all input rows and ordinals. Build no foreground duplicate-key index.
- WP3.4 Implement bounded preparation, nonblocking table queue handoff, single
  table commit ordering, group limits, and managed synchronous WAL execution.
  Keep preparation-completion order explicit for successive submissions. Match
  the prepared WAL path to bounded parallel history slots and one maintenance slot.
  Pipeline input digest/IPC ahead of current fsync. Finalize decided envelopes on
  bounded CPU capacity. Report effective foreground and maintenance concurrency separately.
- WP3.4a Add record/encoded-byte group limits, fixed oldest eligible deadline, and
  immediate idle dispatch by default. Enforce exact envelope/backend sizes and
  FIFO suffix handling before append. Use fake-time group-fill/deadline tests.
- WP3.5 Prebuild ingestion/result state before WAL. Publish complete runs/results/I
  after the exact durable receipt; implement resolution and service-owned close.
- WP3.6 Implement private C=0 recovery through finish_recovery for this stage's
  supported state. Nonempty checkpoint recovery is added in WP7.

Acceptance: W1-W14 and W16-W17 in the write design. Put succeeds with indexing held. Repeated
PKs are accepted in one revision and counted as input mutations. Invalid input
fails before WAL. No ID on rate rejection. Caller Future/ticket drop does not stop
accepted work. Fsync panic fails service; close joins actual calls. Benchmark
Put-to-I preparation, digest/IPC, finalization, group wait, dispatch, and fsync now;
record requests/rows/bytes per sync and latency before proceeding to Q work.

### WP4: Background scheduler, indexes, and Q

Status: The C=0 runtime implements WP4.1-WP4.6. See
[index publication](index-publication.md) for limits and ownership.
The stage report records Q-active measurements and keeps the reduction candidate
disabled. X9 checkpoint installation and the persisted-index part of X11 remain
checkpoint-stage gates. Query execution is not part of this status.

Prerequisite: WP3.

- WP4.1 Implement bounded per-table scheduler slots, coalesced index requests,
  fair ready queues, notification registration, task supervision, and shutdown.
  Add checkpoint state slots now; later stages supply their execution phases.
- WP4.2 Implement imbl PK locator and named/timeline roots. Apply duplicate PKs
  through map replacement in mutation order using the full VersionStamp.
- WP4.3 Implement field dictionaries, explicit page domains, immutable posting
  updates, and checked roaring payloads. Share identical physical access paths.
- WP4.4 Implement exact base/schema/Q/epoch build identity checks and atomic full
  Q publication. Add ReadView, version screening, progress, and waiters.
- WP4.5 Build consecutive complete-revision microbatches with count/byte/CPU
  budgets and fixed captured I. Publish the actual completed prefix once.
  Test large-record soft-budget overruns and fair table rotation.
- WP4.6 Benchmark tiny Puts and duplicate-heavy loads with Q active. Compare
  sequential private updates with optional span-local final-mutation reduction
  before enabling that optimization; preserve schemas, tombstones, and old views.

Acceptance: X1-X14 and scheduler race/fairness scenarios. No partial roots or
intermediate duplicate rows become visible. Old snapshots survive new roots and
Close. Same-Q/new-base and stale-epoch results cannot publish. Thousands of Put
notifications occupy one per-table ready slot. Index failure preserves I. Report
publications/notifications per revision, microbatch sizes, CPU cost, backlog bytes,
and oldest unindexed age. Q must keep pace for any claimed sustainable workload.

### WP5: Fixed checkpoint input and local artifacts

Prerequisite: WP4 plus proven Vortex encoding.

- WP5.1 Define exact independently versioned manifest/index/result schemas and
  validators. Persist original mutation ordinal with each winning row version.
- WP5.2 Implement fixed T input, background budgets, bounded winner map, and full
  rewrite. Choose the greatest full stamp before sort and final RowRef assignment.
- WP5.3 Build Vortex data/indexes, AllVisible domains, complete operation results,
  and owned artifact bundles. Use upstream Arrow selection for background layout.
- WP5.4 Integrate Build and LocalReady phases with manual scheduler requests.
  Implement optional Bloom only with complete format/coverage verification;
  until then reject enabled Bloom configuration explicitly.
- WP5.5 Expose full-rewrite and result-history utilization and provable capacity
  failure. Distinguish unavailable temporary workspace from impossible fixed
  input. An impossible capacity block stops new submissions without discarding
  accepted work or retrying the same impossible build indefinitely.

Acceptance: C1-C3 and X8/X11. Empty/result-only and duplicate-PK cases preserve
results and winners. Resource failures leave old authority intact. LocalReady
never advances C or authorizes reclaim. Cleanup failures retain visible debt.

### WP6: Remote publication and atomic installation

Prerequisite: WP5 and the real object adapter.

- WP6.1 Implement Upload, PrepareInstall, Publish/Resolve, and Install turns in
  the scheduler. Keep network waits off CPU slots and all locks out of I/O.
- WP6.2 Freeze original proposal bytes/objects/condition. Prepare resident base
  and independent survivor roots under a uniquely owned Q pause before CAS.
- WP6.3 Resolve exact success/rejection/unknown outcomes with bounded retry windows.
  Preserve PendingPublication and installation through response loss. Seal new
  table admission on Unknown; return the retained publication state to uncovered
  Q/C waiters. Provide exact-ID resume and fenced recovery entry points.
- WP6.4 Install confirmed state atomically. Preserve concurrent I, pending IDs,
  and the result root through current I. Release old owners after unlocking.
- WP6.5 Verify dropped observers and close during every publication phase.

Acceptance: C4-C9 and C12. Actual Rust adapter tests plus deterministic transport
faults. Old CURRENT or retry precondition failure cannot establish rejection.
Already accepted work advances I during Q pause, including after Unknown seals
new acceptance. Installation alone advances C. No auto reclaim yet. Include C14;
new blocks must not invalidate original Put success or healthy result resolution.

### WP7: Full recovery, reclaim, and automatic maintenance

Prerequisite: WP6.

- WP7.1 Recover fenced CURRENT, nonempty base, full results, and ordered WAL tail.
  Finish private replay before existing finish_recovery and service activation.
- WP7.2 Implement WAL reclaim with durable monotonic metadata and consumer floors,
  including empty retained logs and recovery after compaction.
- WP7.3 Implement per-history physical purge without changing other history files. Reclaim
  failures retry the same boundary without a second install/publication.
- WP7.4 Enable interval/byte triggers, bounded retry timers, manual request
  coalescing, follow-up targets, retained resource reporting, and fairness across
  tables. The scheduler framework exists from WP4; do not add a second scheduler.
- WP7.5 Report uncheckpointed logical bytes, index backlog bytes/age, Q/C lag,
  result usage, per-stage queue time, physical WAL
  observations, and measurable retained-view debt. Keep fault-driven admission
  blocks separate from governor. Do not treat reserved WAL disk
  settings as already enforced limits.

Acceptance: C10-C13, recovery crash windows, and all scheduler retry tests. EOF
alone cannot open admission. Delayed old CAS is fenced. Unresolved work releases
workers but retains required resources. Missing active WAL is not silently rebuilt.

### WP8: DROP, integrated correctness, and Put performance

Prerequisite: WP7.

- WP8.1 Complete durable DROP barriers, receipts, history retirement, and retention.
  Detach the name without waiting for accepted old writes. Never close the shared
  WAL for one table or rebind old handles to a recreated name.
- WP8.2 Run integrated write/index/checkpoint/restart/drop/close fixtures, including
  retained Arrow children and old views across all lifecycle transitions.
- WP8.3 Measure the implemented Put path. Vary batch size, row width, duplicate-PK
  ratio, PK length, indexed fields, Dynamic depth, table count, and writer concurrency.
  Include an unindexed/held-index correctness control and sustained maintenance.
- WP8.3a Include preloaded small/medium/near-capacity bases, long single-PK overwrite
  histories, slow remote storage, and long-held old ReadViews. Verify the capacity
  gate and original-result correctness. Publish a measured support envelope.
- WP8.4 Report validation/conversion/key/IPC/sync costs, copies/allocations, WAL
  bytes, p50/p95/p99 latency, rows/s, bytes/s, batch/s, backlog bytes/age, Q/C lag,
  retained memory, and rewrite
  amplification. State hardware, toolchain/dependency versions, storage, cold/hot
  state, and reader retention. Compare paths under the same workload and resources.
- WP8.5 Before claiming unattended sustained service, complete a separate bounded-
  backlog policy with high/low thresholds, conservative pending-work overshoot,
  completion headroom, disk-observation limits, and recovery tests. Its configuration
  is a distinct behavior extension, not a foreground Arrow permit scheme. If this
  extension is excluded from a first delivery, mark sustained-service acceptance
  incomplete and restrict deployment to the verified capacity-managed envelope.

Acceptance: no unnecessary foreground duplicate scan/gather or full-tree clone;
correctness remains intact under load and cancellation. Report measured bottlenecks
and regressions. No numeric throughput target is invented by this plan. High Put
performance is required work, not a claim derived from using a particular library.
Do not claim SQL, remote GC, arbitrary table size, or a hard RSS bound.

W15 and C15 verify the stated resource/capacity limitations. They do not prove a
feedback policy that has not been implemented. The following design task must
resolve incremental checkpoint/result storage before large-table throughput
claims. Spill and post-confirmation rebase remain separate protocol extensions.

### SD1: Incremental checkpoint, result segments, and independent compaction

The [SD1 protocol proposal](incremental-checkpoint-design.md) now defines the
object graph, resource model, publication, conversion, and implementation gates.
Implementation remains a separate phase. It can run after WP4 establishes exact
visibility contracts; it need not wait for all WP8 checks. Do not replace the
full-rewrite algorithm with a delta list without resolving these obligations.

- Define reused data files and complete manifest authority, cross-file full-stamp
  winner selection, secondary-index screening, tombstone coverage, and read cost.
- Define immutable result segments, complete operation coverage, bounded resident
  directories, on-demand resolution, schema/result-only records, and no implicit expiry.
- Define independent compaction scheduling, fixed inputs, coordination with flush,
  installation, unknown CAS resolution, snapshot retention, and object reclamation.
- Select existing codecs/index structures where suitable; list any new dependency
  and its concrete compatibility requirement before implementation.
- Add crash/fault scenarios and compare visible rows/results to the full-rewrite
  baseline. Measure delta flush and amortized compaction/result/manifest costs.

Deliver a separate reviewed protocol and its implementation tasks using
[checkpoint section 10](checkpoint-design.md#10-incremental-checkpoint-and-compaction-design-task).
SD1 is not completed by listing it here. Keep the first release's capacity limit
explicit until the protocol is implemented and verified.

### Performance gates throughout implementation

| Stage | Workload and decision evidence |
| --- | --- |
| WP2A WAL scheduling | Mixed tables, long PKs, large/small batches; prove encode/I/O overlap and measure serialized work before changing backend concurrency. |
| WP3 Put to I | Group thresholds/deadlines under low/high load; separate preparation, encoding, queue, sync, and I publication. |
| WP4 indexing | High-frequency small batches and duplicate sweeps; measure task/publication cost, fairness, and stable index debt. |
| WP5-WP7 checkpoint | Preloaded bases with small deltas and long result histories; report rewrite amplification and sustainable C progression before integrated throughput claims. |
| WP8 integrated | Slow uploads, retained readers, varied Dynamic complexity; Put p99, query barriers, memory, WAL, and maintenance debt must be stable over sustained load. |

Every report names hardware, versions, row width, batch size, PK length, duplicate
rate, table count, cold/hot state, concurrency, and retained readers. Report rows/s,
bytes/s, and batch/s together. Revision lag is supplementary; equal revision gaps
can represent different work. Short ingestion-only throughput is not sustainable
throughput. Report growing debt and its slope even if Put latency remains low.

## 4. Verification and completion records

Each implementation stage runs focused behavior tests and appropriate repository
checks: cargo fmt --check, cargo build --locked, cargo test --locked, and cargo
clippy --locked --all-targets -- -D warnings when its scope warrants the full suite.
Review Cargo.lock, cargo tree -d, and relevant feature trees after dependency changes.
Use the pinned toolchain. Do not use Go Make targets or race tools for Rust checks.

Use deterministic clocks and fault barriers for governor, scheduling, cancellation,
and publication. Add subprocess crash tests when the relevant Engine/worker exists.
The S3 curl fixture alone does not prove Rust recovery or publication correctness.
Go fixtures are logical references; the ordered batch change needs new Rust cases.

Keep unit tests focused on basic project logic. Do not add tests for dependency
internals, standard derives, or library reference-counting behavior. Verify
compatibility through the project codecs and lifecycle integration where needed.
Use representative protocol failures instead of exhaustive unit-test matrices.

For design changes, verify local links and anchors, English-only docs,
terminology, ownership/transition completeness, WAL v1/v2 separation, scheduler
bounds, and consistency across all three designs and this task plan. Rust snippets
are interface sketches, not executable examples. Do not claim Cargo tests from a
prose-only review.

Record actual commands, evidence, and limitations in root tmp progress documents.
Do not update the root migration plan as a progress log. Implementation is complete
only after its explicit acceptance checks pass; writing this plan completes none
of WP0-WP8.
