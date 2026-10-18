---
name: kivodb-performance-design
description: Performance design principles and measurement method for kivodb-rs (index tree, scheduler, pages and packs, WAL, checkpoint, object store, resource accounting). Use this skill whenever a kivodb-rs task designs, reviews, changes or measures a hot path, ports or adapts an algorithm from a reference implementation or paper (bbolt, PostgreSQL, InnoDB), a byte or CPU budget, a resource ledger charge, a page/pack/IPC size bound, hashing or verification, retries and chunking, caching, or F3/benchmark results — and whenever someone asks why something is slow, how to make it faster, or whether a change regressed performance, even if they do not say "performance".
---

# KivoDB performance design

This skill turns the lessons of the S5/F3 performance fix into rules for new
designs and reviews. The fix made random 32K directory updates about 28x faster
and hot updates about 370x faster without changing persisted page bytes. Almost
all of the gain came from removing unnecessary work, not from parallelism or
cleverer algorithms. Apply the same order of thinking: first remove work, then
make the remaining work cheaper.

The repository rules in AGENTS.md still apply: correctness contracts come first,
performance claims need a stated workload, and facts, estimates and proposals
stay separate. Write findings with trigger, consequence and evidence.

## When you design or review a change

Walk the checklist below. Each item names the principle, the question to ask,
and the failure it prevents. `references/case-study-s5.md` holds the measured
evidence for each principle; read it when you need a concrete example or a
number to compare against.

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

Object-store requests cost latency and money per call. Order outputs so each
compatible group is contiguous (for packs: by level, children first), then
fill each object up to its byte and page budget. State the trade-off: larger
objects keep dead pages alive longer until GC.

### 10. Separate structural cost from implementation cost

Ask: what does a simple analytic model predict for this workload?

If the measurement matches the model, the cost is structural and needs a
parameter or architecture change. If it does not, the gap is implementation
waste. Example model: uniform random updates touch L·(1 − e^(−k/L)) of L leaves
for k updates. Write the model in the analysis before proposing a fix.

### 11. Port the cost model with the algorithm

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
3. Add tests that guard the cost invariants, not only correctness: node
   materializations or constructions per batch ≤ touched nodes, one split pass
   per node, no full-page copy on read-only paths.
4. Measure the port against the reference's complexity on a hot workload (one
   page, many updates) and a scattered workload before declaring the port done.
   Record the remaining gap explicitly.

### 12. Record every trade-off and regression

Ask: what gets worse?

Larger pages reduce requests but raise rewrite bytes for random inserts. Lazy
materialization speeds cold scattered lookups but adds per-lookup overhead for
repeated hits on one page. Report the regression with numbers next to the gain;
do not hide it in an average.

## Measuring a change

Follow `references/measurement.md` for commands, counters and report format.
The short form:

1. Fix the conditions: same host, toolchain, release profile, workload matrix
   and parameters as the baseline. Run cases sequentially with no other cargo
   work. Do not edit sources while a measurement runs; each case recompiles and
   would mix code versions.
2. Keep the baseline logs and scripts unchanged. Write new logs under new names.
3. Record counters, not only time: pages fetched and cache hits, hashed bytes
   and calls, PUTs and upload bytes, node constructions, retained bytes, tree
   height. Counters explain time and are deterministic.
4. Compare with the analytic model (principle 10).
5. Attribute with a sampling profiler before optimizing (`sample` on macOS,
   `perf` on Linux). Timing spans give approximate shares only; say which you used.
6. Run controlled A/B variants that change one variable (chunk 1 vs 32, page
   size). For each fix, confirm that removing it makes a test fail.
7. Guard structure, not time, in unit tests: node constructions equal reachable
   new nodes, one pack per level, no duplicate page requests, observed shape
   equals written shape.
8. Repeat timing samples (five or more) when a difference is small relative to
   noise; report the median and spread. Single samples are acceptable only for
   large effects, and the report must say "one sample".
9. Report before → after with ratios, list regressions separately, and state
   scope: component measurements are not Query latency or production capacity.

## Output when this skill is used for a review

Use this structure so findings stay comparable across reviews:

```
Conclusion: <2–5 lines: what costs too much, why, expected effect of the fix>

| Principle | Trigger (code location) | Consequence | Evidence (measured or model) |

Proposals: <ordered by expected gain; mark each as measured or estimated>
Measurement plan: <cases, counters, baseline logs, A/B variants, tests that guard the fix>
Trade-offs: <what may get worse and how it will be measured>
```
