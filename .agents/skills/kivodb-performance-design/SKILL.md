---
name: kivodb-performance-design
description: Performance coding practices and measurement method for kivodb-rs (index tree, scheduler, pages and packs, WAL, checkpoint, compaction, object store, resource accounting). Use this skill whenever a kivodb-rs task designs, reviews, changes or measures a hot path, ports or adapts an algorithm from a reference implementation or paper (bbolt, PostgreSQL, InnoDB), a byte or CPU budget, a resource ledger charge, a page/pack/IPC size bound, hashing or verification, retries and chunking, caching, object-store requests, a maintenance policy, or F3/benchmark/matrix results — and whenever someone asks why something is slow, how to make it faster, or whether a change regressed performance, even if they do not say "performance".
---

# KivoDB performance design

This skill has two parts with different jobs:

- **Performance coding practices** (Part 1) are rules about what the code
  does: how it is designed and written so that it does no unnecessary work. A
  practice tells you what to change.
- **Measurement method** (Part 2) is the procedure that produces evidence
  about cost: what to run, what to count, how to compare, how to report. A
  measurement tells you whether a change helped.

Do not use a practice as evidence. "The code now follows practice 2" is not a
measured gain. Do not use a measurement as a rule. A number shows the effect on
one workload; the practice is the reusable rule behind it.

The practices come from the S5/F3 performance fix. That fix made random 32K
directory updates about 28x faster and hot updates about 370x faster without
changing persisted page bytes. Almost all of the gain came from removing
unnecessary work, not from parallelism or cleverer algorithms. Apply the same
order of thinking: first remove work, then make the remaining work cheaper,
then add parallelism.

The repository rules in AGENTS.md still apply: correctness contracts come first,
performance claims need a stated workload, and facts, estimates and proposals
stay separate. Write findings with trigger, consequence and evidence.

## Files in this skill

| File | Part | Contents |
|---|---|---|
| [references/case-study-s5.md](references/case-study-s5.md) | Evidence | Measured symptom, cause, fix and result for each practice. |
| [references/rust-practices.md](references/rust-practices.md) | 1 | General Rust performance practices from external guides, with a KivoDB verdict for each. |
| [references/measurement.md](references/measurement.md) | 2 | Instruments, commands, counters, comparison rules and the report checklist. |
| [references/example-compaction-ablation.md](references/example-compaction-ablation.md) | 2 | A complete example report: a deterministic ablation matrix. |
| [scripts/compare_logs.py](scripts/compare_logs.py) | 2 | Compares `KIND key=value` profile logs (F3). |
| [scripts/compare_matrix.py](scripts/compare_matrix.py) | 2 | Compares `MATRIX,...` CSV logs exactly and fails on any regression. |

Lock, async and concurrency performance rules are in the `kivodb-rust-style`
skill, `references/concurrency.md` §3. This skill does not repeat them.

## Part 1: Performance coding practices

Walk the checklist when you design or review a change. Each item names the
practice, the question to ask, and the failure it prevents.

### 1. Work scales with touched nodes, not with entries

Ask: for a batch of m changes over pages of n entries, is the cost
O(touched pages × n) or O(m × n)?

A copy-on-write tree should copy and rebuild each touched node once per batch.
Applying mutations one by one copies the whole root-to-leaf path m times. Group
work by the unit that is rewritten (page, node, file), then apply all changes to
that unit in one pass (for sorted inputs, a merge). Equal keys keep input order
so ordered batch semantics hold.

### 2. Verify once and carry the proof in a type

Ask: does any layer re-hash, re-encode or re-validate bytes that an earlier
layer already checked?

Give verified data a type that only the verifying constructor can create
(`VerifiedPage`, `object_store::VerifiedBytes`). Consumers accept that type and
trust it. Keep verification that protects a real boundary: untrusted remote
bytes, a reread local file that could change, an upload receipt. Each SHA-256
pass costs about 3 ms per MiB in software on the reference laptop, so count
passes per byte explicitly in a design.

### 3. Size by actual values; admit by hard caps

Ask: is a bound computed from the format cap where the actual value is known?

Format caps (4 KiB object strings, key caps) guarantee representability and
bound untrusted input. Using them to size every value inflates bounds, which
cuts fanout, splits pages early, and inflates every reservation derived from
the bound. Record actual maxima in the shape (`PageShape::object_bytes`,
`key_bytes`), and keep the per-value cap only for admission. For values that do
not exist yet (a child pack's version token), use an explicit planning bound
from the owner (`ReferenceBound`) and recheck the actual value at freeze.

### 4. Conservative accounting is a performance bug

Ask: does each charge match memory that is actually live at the same time? Are
factors multiplied twice?

A reservation that is several times larger than real use makes budgets fail
early. The failure path (shrink, retry, reload) then dominates the run. Derive
each charge from what is live: one decoded copy per touched node, not "4x per
visit"; a node charge equal to its own bound, not a whole page-cap unit; a
decoded factor that matches the copies the decoder really keeps. Keep one
constant for a factor (for example `DECODED_COPIES`) and use it in every
derivation that depends on it.

### 5. Retries keep completed work

Ask: when a step fails for capacity, what does the retry throw away?

A retry that clears verified pages and restarts at full size repeats the same
failure on every chunk. Shrink the unit, keep the work it still needs, and grow
the unit back after success (adaptive chunk length). Then check that a larger
configured batch is never slower than a smaller one on the same input.

### 6. Read paths borrow; materialize lazily

Ask: does a read-only path copy or decode more than it returns?

Route and look up by borrowing (binary search on sorted keys or Arrow columns,
read one row). Materialize an owned structure only when the caller rewrites it,
and cache that materialization (`OnceLock`). Keep validation equivalent: check
cheap structural invariants eagerly (digest, layout, strict order), validate
the returned entry, and run full semantic validation on materialization.

### 7. Remove intermediate representations

Ask: is data converted into a generic row/cell form and then into the final form?

Each intermediate form costs allocations and a copy. Decode from the typed
source (Arrow arrays) straight into owned values. Prefer one row decoder that
serves both full materialization and single-row reads, so the two paths cannot
drift.

### 8. Choose structures for the access pattern

Ask: is there a linear search in a loop, a `Vec::contains` on a growing list,
or a per-candidate recomputation?

Use hash maps for identity lookups (for example, pages keyed by reference),
hash sets for deduplication, and prefix accumulation for split-point search
(compare PostgreSQL `_bt_findsplitloc`). Make sure `Hash` is consistent with
`Eq`.

### 9. Group outputs to fill budgets

Ask: does an emission order cut objects or requests smaller than the budget
allows?

Order outputs so each compatible group is contiguous (for packs: by level,
children first), then fill each object up to its byte and page budget. State
the trade-off: larger objects keep dead pages alive longer until GC.

### 10. Port the cost model with the algorithm

Ask: when this code follows a reference implementation (bbolt, PostgreSQL,
InnoDB, a paper), which reference mechanisms make each operation cheap, and
does the port keep them?

A reference teaches correctness rules and edge cases, but its speed often comes
from structure around those rules: a per-transaction node cache, in-place
mutation of private copies, work deferred to commit, sizes from actual bytes,
zero-copy reads. Kivo adaptations (immutable published roots, async page
loading with NeedPages replay, bounded workspaces, authenticated remote pages,
proved IPC bounds) are often necessary, and each can silently change the cost
per operation. The S5 directory tree followed bbolt's put, delete, split and
rebalance rules, but replaced its per-transaction node cache and commit-time
spill with per-mutation path copying and eager splits, which made one mutation
cost tree height × page size.

Before and after porting:

1. Write a cost table: for each operation (lookup, put, delete, split, merge,
   commit), give the reference cost and its source location, then the port's
   cost. Name the amortizing mechanism, for example bbolt `Bucket.node()`
   caching in `b.nodes`, `node.put` in place, `rebalance`/`spill` at
   `Tx.Commit`, and one-pass `splitIndex` over `node.size()`.
2. For each Kivo adaptation, state how it changes a row of the table and how
   the port restores the amortization (for example, batch per touched node
   instead of a mutable cache).
3. Guard the cost invariants with tests (method M9): node materializations or
   constructions per batch ≤ touched nodes, one split pass per node, no
   full-page copy on read-only paths.
4. Measure the port on a hot workload (one page, many updates) and a scattered
   workload before you declare the port done (Part 2). Record the remaining
   gap explicitly.

### 11. Count remote requests and bound them

Ask: how many object-store requests does one operation issue, and what limits
them?

Each request has a fixed latency and a price that do not depend on its size.
Write the request count per operation in the design: GET, PUT, HEAD, LIST,
DELETE, and retries. A retry is a request. Practice 9 reduces PUTs by grouping;
this practice covers the rest of the remote path:

- Reuse one client per store. `S3Store::new` (`src/object_store/s3.rs`) builds
  one backend client, and the store shares it. A new remote path uses that
  store; it does not build its own client.
- Bound requests in flight and bytes in flight. The store does this with
  `ObjectLimits::concurrent_requests` and `ObjectLimits::io_bytes`. A new
  fan-out acquires these limits; it does not add an unbounded loop around them.
- Bound each response body before you read it (`ObjectLimits::max_object_bytes`
  and the `limit` argument of `S3Store::read`). An unbounded body is an
  unbounded allocation.
- Give each operation a deadline (`ObjectLimits::timeout`) and a retry budget
  with one owner (AGENTS.md). The store sets the transport retries of the
  client to zero, so a hidden transport retry cannot repeat a conditional
  write. Keep it that way.

### General Rust performance practices

[references/rust-practices.md](references/rust-practices.md) lists practices
from the Microsoft Pragmatic Rust Guidelines and the Rust Performance Book
(initial capacity, buffer reuse, telemetry cost, async future size, and
others). KivoDB has no measurement for them yet. Apply them in new code where
they cost nothing in clarity. Change existing code for them only on a hot path
that a profile or a counter has identified (Part 2).

## Part 2: Measurement method

Follow [references/measurement.md](references/measurement.md) for instruments,
commands, counters and the report format. A complete example report is in
[references/example-compaction-ablation.md](references/example-compaction-ablation.md).
The short form:

**M1 Write the analytic model first.** Before you measure, write what a simple
model predicts for the workload. Example: uniform random updates touch
L·(1 − e^(−k/L)) of L leaves for k updates. If the measurement matches the
model, the cost is structural and needs a parameter or architecture change. If
it does not, the gap is implementation waste.

**M2 Fix the conditions.** Use the same host, toolchain, release profile,
workload matrix and parameters as the baseline. Run cases sequentially with no
other cargo work. Do not edit sources while a measurement runs; each case
recompiles and would mix code versions.

**M3 Keep baselines unchanged.** Do not rewrite a baseline log or script.
Write each new run under a new name.

**M4 Record counters next to times.** Pages fetched and cache hits, hashed
bytes and calls, requests and upload bytes, node constructions, retained bytes,
tree height, rows rewritten. Counters explain time.

**M5 Compare by the kind of value.** A deterministic counter (same input and
seed give the same value) needs no tolerance: compare exactly, and any increase
is a regression. A timing needs five or more samples when the difference is
small relative to noise; report the median and spread. A single timing sample
is acceptable only for a large effect, and the report must say "one sample".

**M6 Change one variable per comparison.** Run controlled A/B variants (chunk 1
vs 32, page size, one policy mechanism removed). A mechanism has a measured
benefit only if removing it makes some metric worse on some workload. For each
fix, confirm that removing it makes a test fail.

**M7 Check a model against the real path before you trust it.** A simulator or
analytic model can drift from the code. Compare its predicted state with the
real path step by step on a small case (the compaction fidelity test is the
example). Report results from the model only after that check passes.

**M8 Attribute before you optimize.** Use a sampling profiler (`sample` on
macOS, `perf` on Linux). Timing spans give approximate shares only; say which
you used.

**M9 Guard structure, not time, in tests.** Node constructions equal reachable
new nodes, one pack per level, no duplicate page requests, observed shape
equals written shape, strict decrease of a progress potential.

**M10 Report gains and regressions together.** Report before → after with
ratios. List each regression separately with its number and cause; do not hide
it in an average. Larger pages reduce requests but raise rewrite bytes for
random inserts; lazy materialization speeds cold scattered lookups but slows
repeated hits on one page. State the scope: a component measurement is not
Query latency or production capacity.

## Output when this skill is used for a review

Use this structure so findings stay comparable across reviews:

```
Conclusion: <2–5 lines: what costs too much, why, expected effect of the fix>

| Practice | Trigger (code location) | Consequence | Evidence (measured or model) |

Proposals: <ordered by expected gain; mark each as measured or estimated>
Measurement plan: <model (M1), cases, counters, baseline logs, A/B variants, tests that guard the fix>
Trade-offs: <what may get worse and how it will be measured>
```
