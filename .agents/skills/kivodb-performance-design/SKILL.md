---
name: kivodb-performance-design
description: Design, review, or measure changes to KivoDB query, ingestion, maintenance, and shared-resource costs. Use for hot paths, C/Q/I watermark lag, RealTime and Indexed visibility costs, Vortex and DataFusion scan pruning and column projection, Dynamic shredding, BbtreeDirectory, write-credit backpressure and AdmissionTimeout, read or write amplification, caching, CPU or byte budgets, object I/O, algorithm ports, performance regressions, and kivodb-bench or profile analysis.
---

# KivoDB performance design

## Workflow

Follow these five steps in order. Keep facts, analytic estimates, and proposals
separate (`AGENTS.md`).

1. **Define the outcome and workload.** State the target metric, the observable
   completion point — ingested (`I`), indexed (`Q`), checkpointed (`C`), first
   result batch, or end of stream — the constraints, and the numeric acceptance
   check. Store logs, baselines, and progress notes in `tmp/<task-name>/` for
   complex tasks.
2. **Trace direct callers and coupled paths.** Follow the changed work through
   its callers. For stored data, trace both the producer and every reader.
   Identify which operations share static resource partitions (`M_maint`,
   `M_write`, `W_wait`, `M_query`, `M_cache`; see `Database::capacity_profile()`)
   or cross-watermark state (for example, `I - Q` lag expanding
   `Visibility::RealTime` delta work, or pinned snapshots retaining `M_write`
   memory).
3. **Confirm the cause with a probe before changing production code.** Write the
   analytic expectation (`M1`). Separate queue or permit wait time from CPU and
   I/O service time (`M8`). Build and run a minimal probe, stage counter, or
   failing reproducer on the current code to verify both the trigger condition
   and the consequence. Revise the hypothesis if the probe does not confirm the
   cause. When the target environment is unavailable, label the finding as an
   unverified hypothesis and name the probe needed to confirm it.
4. **Optimize in strict order.** First narrow the scope and remove unnecessary
   work (prune ranges, candidate files, columns, rows, and duplicate passes).
   Next reduce the cost per unit (process vectorized batches, decode directly,
   and choose matching data structures). Add bounded parallelism or offload
   blocking work last (`kivodb-rust-style`, `references/concurrency.md` §3).
   Never weaken correctness or boundary verification
   (`.agents/engineering-contracts.md`) to save cost.
5. **Guard structure and verify in layers.** Add a deterministic structural
   guard test (`M9`) and confirm that it fails without the fix. Open the
   relevant entries in the
   [measurement guide](references/measurement.md#2-select-evidence-by-operation).
   Run each affected path in isolation first. Run concurrent or mixed workloads
   (`cargo bench --locked --bench kivodb-bench` in `test/bench/mixed/`, or
   integrated profiles) when paths share resources or watermarks. When cloud
   hardware or AWS S3 is unavailable, report local probe and smoke results and
   list unrun system checks explicitly.

## Files in this skill

Read only the reference files that your task needs:

| File | Part | When to read |
|---|---|---|
| [references/measurement.md](references/measurement.md) | 2 | Selecting `kivodb-bench` and profile instruments, commands, stage counters, comparison rules, and the report checklist. |
| [references/code-anchors.md](references/code-anchors.md) | 1 | Checking concrete `src/` anchors for practices 1–10 across query, write, directory, checkpoint, and resource modules. |
| [references/rust-practices.md](references/rust-practices.md) | 1 | Evaluating general Rust micro-optimizations (capacity, buffer reuse, telemetry, future size) on hot paths. |
| [references/case-study-s5.md](references/case-study-s5.md) | Evidence | Reviewing historical copy-on-write (COW) tree measurements or porting an external tree algorithm (`bbolt`). |
| [references/example-compaction-ablation.md](references/example-compaction-ablation.md) | 2 | Formatting a complete deterministic ablation report (`M1`, `M5`–`M7`, `M10`). |
| [scripts/compare_bench.py](scripts/compare_bench.py) | 2 | Comparing round throughput, operation percentiles, failures, and stage deltas across two `kivodb-bench` `report.json` runs. |
| [scripts/compare_logs.py](scripts/compare_logs.py) | 2 | Comparing matching rows in space-separated `KIND key=value` profile logs. |
| [scripts/compare_matrix.py](scripts/compare_matrix.py) | 2 | Checking deterministic `MATRIX,...` compaction logs against a baseline. |

Lock, async, and concurrency performance rules live in the `kivodb-rust-style` skill (`references/concurrency.md` §3). This skill does not repeat them.

## Part 1: Performance coding practices

Walk this checklist when you design or review a change. Each item states the
practice, the question to ask, and the regression it prevents.

### 1. Scale work with the delta and touched units, not total state

Ask: for a batch or transition of `m` changes over `N` stored entries, does work
scale with `m` and touched units, or with `N`?

Group mutations by the unit that changes and process only the delta across
`C <= Q <= I` transitions. A COW page tree or `BbtreeDirectory` shard rewrite
rebuilds each touched page or shard once per batch and keeps input order for
equal primary keys (PKs). Index construction resolves `O(delta)` new keys
instead of rescanning all base keys. `Visibility::RealTime` resolves `(Q, I]`
deltas against `ExactDirectory` instead of scanning base PK columns. Checkpoint
installation rebases only surviving tail entries above the checkpoint target `T`.

### 2. Verify once at real boundaries and carry the proof in a type

Ask: does any internal layer re-hash, re-encode, or re-validate bytes that an
earlier boundary already checked?

Wrap verified data in a type that only the verifying constructor creates
(`VerifiedPage`, `VerifiedBytes`). Downstream code accepts that type and trusts
it. Keep every check that protects a real trust boundary: untrusted remote
reads, segment CRC32C or whole-object SHA-256 checks, reread local files, and
upload receipts. Count digest passes per byte explicitly in designs, and move
heavy hashing off async workers.

### 3. Prune files and project narrow columns before reading and decoding

Ask: does a scan open files, decode columns, or unshred `Dynamic` values that
cannot affect visible output?

Spend work in increasing order of cost (`.agents/engineering-contracts.md`).
Intersect clustering-key ranges first, evaluate resident ZoneMap bounds second,
check optional Bloom filters third, and read only the surviving `Vortex`
segments and `Tail` page ranges. Request only columns needed for visibility,
residual predicates, and output projection. For `Dynamic` (Variant) queries,
read complete-shredded typed columns directly without full `unshred_variant`
when file coverage permits. Evaluate selective filters before projecting
expensive residual columns.

### 4. Process columnar batches directly and remove intermediate forms

Ask: does the path convert columnar arrays into row or cell intermediates, or
decode more rows than the caller consumes?

Operate on typed `Arrow` `RecordBatch` slices, selection vectors, and bounded
micro-batches across `DataFusion`, `Vortex`, and checkpoint materialization. On
point or routing paths, borrow from sorted columns and materialize owned
structures lazily (`OnceLock`) only when a caller rewrites them. Share one typed
decoder between single-row and batch paths so semantics cannot drift. Measure
unavoidable copies instead of assuming zero-copy.

### 5. Size by actual values; admit by format caps

Ask: does a capacity or fanout calculation substitute a worst-case format cap
where actual value lengths are known?

Format caps (such as `OBJECT_STRING_CAP` and key caps) validate untrusted input
and guarantee representability. Sizing every entry at the format cap inflates
derived bounds, shrinks fanout, triggers early page splits, and wastes memory
reservations. Record actual maxima (`PageShape`) in persisted metadata and use
per-value caps only at admission. When a value does not exist yet (such as a
child pack version token), use an explicit planning bound (`ReferenceBound`)
from the owner and recheck the actual length at freeze.

### 6. Match reservations to simultaneously live resources and unify estimation with claims

Ask: does each reservation match peak simultaneously live bytes, and do the
planner and executor share one formula?

Overstated reservations exhaust `M_maint`, `M_write`, or `M_query` early and
push execution into shrink, retry, or `EngineError::AdmissionTimeout` paths.
Mismatched formulas between preflight estimation and actual scratch claims also
cause silent feature skips (for example, skipping `Dynamic` shredding when
scratch estimation diverges from encoder claims). Derive each charge from live
state using one shared constant or helper (`DECODED_COPIES`). Avoid
double-charging shared `Arrow` buffers across slices.

### 7. Keep completed work across retries and optimistic conflict checks

Ask: when a capacity retry or concurrent write conflict occurs, what completed
work does the path discard?

A capacity retry that clears verified pages and restarts at the full chunk size
repeats the same failure on every chunk. Shrink the unit adaptively, retain
loaded pages on active paths, and grow the chunk back after success. Likewise,
perform expensive `Update` or `Delete` base lookups outside the serial commit
loop, revalidate only the concurrent `(I0, I1]` interval before commit, and
relook up only when keys actually conflict.

### 8. Choose data structures for the access pattern and critical-section cost

Ask: does a loop or lock guard execute linear scans, `O(n log n)` rebuilds, or
repeated candidate recomputations?

Match each structure to its operation costs: hash maps and sets for identity
lookup and deduplication (with `Hash` consistent with `Eq`), prefix accumulation
for one-pass split search, and persistent sequences with `O(log n)` slice and
append inside publication critical sections. Build replacement state outside
locks and swap immutable references inside short guards.

### 9. Group outputs to fill budgets and isolate foreground permits from bulk work

Ask: how many object-store requests does one operation issue, and can bulk
maintenance starve latency-sensitive foreground work?

Every remote request (`GET`, `PUT`, `HEAD`, `LIST`, `DELETE`, and each retry)
carries fixed latency and cost. Sort compatible outputs (such as tree packs by
level) to fill byte and page budgets per `PUT`, and state the garbage collection
(GC) retention trade-off. Reuse injected clients with zero transport retries on
the client, bound response bodies before reading, and acquire store request and
byte permits on every fan-out. Separate foreground lookup semaphores and
connection pools from background checkpoint or compaction bulk work while
sharing global resource limits.

### 10. Port the cost model with the algorithm

Ask: when adapting an external design (`bbolt`, PostgreSQL, InnoDB, or a paper),
which upstream mechanisms amortize cost, and how do KivoDB adaptations affect
them?

Upstream correctness rules often rely on mutable per-transaction caches,
deferred commit-time splits, or in-place updates. KivoDB adaptations (immutable
roots, async page replay, bounded workspaces, authenticated pages) can turn
`O(touched nodes)` work into `O(mutations × height)` if ported mechanically.
Write a per-operation cost table (upstream mechanism vs KivoDB adaptation),
restore amortization explicitly (for example, batching per touched node), guard
structural counts with `M9` tests, and verify both hot and scattered workloads
([case study](references/case-study-s5.md)).

### General Rust performance practices

[references/rust-practices.md](references/rust-practices.md) evaluates general
guidelines from the Microsoft Pragmatic Rust Guidelines and the Rust Performance
Book. Apply zero-cost habits (such as `Vec::with_capacity` from actual counts
and batch-level telemetry) in new code. Apply refactoring-only
micro-optimizations to existing code only after `M8` identifies the hot path.

## Part 2: Measurement method

Follow [references/measurement.md](references/measurement.md) for `kivodb-bench`
and profile instruments, commands, stage counters, and report checklists.
[references/example-compaction-ablation.md](references/example-compaction-ablation.md)
provides a complete example report.

- **M1 Write the analytic model first.** Predict structural counts before
  measuring (for example, `L · (1 − e^(−k/L))` touched leaves for `k` uniform
  updates over `L` leaves). Check scaling on a second size and investigate any
  gap between model and code.
- **M2 Fix the conditions.** Hold host, toolchain, release profile, warmup, and
  workload parameters constant. Run cases sequentially with no concurrent
  `cargo` builds or source edits.
- **M3 Keep baselines unchanged.** Store baselines and candidate logs under
  `tmp/<task-name>/` with distinct filenames. Never overwrite a baseline file.
- **M4 Record counters and watermarks next to times.** Capture fetched pages,
  cache hits, hashed bytes, remote requests and bytes, stage wait and service
  counters, allocated nodes, process resident set size (RSS) alongside ledger
  charges, and `I - Q` / `Q - C` lag. Counters explain latency.
- **M5 Compare by value kind and direction.** Compare deterministic counters
  (fixed input and seed) with zero tolerance. State whether lower (latency,
  bytes, amplification) or higher (throughput, completion rate) is better. For
  noisy timings, run five or more samples and report median and spread. Label
  any single-sample run explicitly as `"one sample"`.
- **M6 Change one variable per comparison.** Isolate each mechanism in a
  controlled two-variant (`A/B`) or ablation run. Split compound changes before
  attributing gains, and confirm that removing a bug fix makes its guard test
  fail.
- **M7 Validate models against the real path.** Step-check any simulator or
  analytic layout model against the production execution path on a small fixture
  before reporting model results.
- **M8 Separate waiting from service before optimizing.** Break end-to-end time
  into admission/queue/lock/permit wait vs active CPU and I/O service time using
  stage counters, per-thread CPU shares, and sampling profilers (`sample` on
  macOS, `perf` on Linux). State the instrument used.
- **M9 Guard structure, not wall time, in tests.** Assert deterministic
  structural invariants in unit and integration tests: touched-node bounds,
  single-pass splits, zero redundant page or base-file reads, monotonic
  compaction potential, and budget release on completion.
- **M10 Report gains, regressions, and scope together.** Present
  `before → after` with ratios. List every regression with its number and cause
  instead of hiding it in an average. State what the measurement level does not
  prove (for example, component profiles and local loopback smoke runs do not
  establish cloud S3 capacity or `p99` latency).

## Output when this skill is used for a review

Use this template so findings stay comparable and hypotheses stay distinct from confirmed causes:

```markdown
Conclusion: <2–5 lines: bottleneck, confirmed or hypothesized cause, and expected effect>

| Practice | Trigger (code location) | Consequence | Status (confirmed probe / hypothesis) | Evidence (counter, profile, or model) |
| --- | --- | --- | --- | --- |

Required probes: <minimal probe or reproducer needed for each unverified hypothesis; omit if all findings are confirmed>
Proposals: <ordered by expected gain; label each effect as measured fact or analytic estimate>
Measurement plan: <analytic model (M1), isolated and mixed workloads, stage/resource counters, tmp/<task-name>/ baselines, A/B variants, and M9 structural guard tests>
Trade-offs and scope: <metrics or workloads that may regress, how they will be measured, and what environment checks remain unrun>
```
