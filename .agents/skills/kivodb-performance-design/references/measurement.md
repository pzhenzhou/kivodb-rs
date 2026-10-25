# Measuring kivodb-rs performance changes

This file is Part 2 of the skill (measurement method). It says how to produce
and report evidence. It does not say how to write code; that is Part 1.

## Contents

1. Measurement levels
2. Instruments in the repository
3. Running the F3 directory profile
4. Running the compaction matrix and fidelity check
5. Counters and what they explain
6. Attribution with a sampling profiler
7. Allocations and memory
8. Comparing runs
9. Tests that guard a fix
10. System-level claims
11. Report checklist

## 1. Measurement levels

Each result belongs to one level. State the level in every report. A result at
one level is not evidence for a claim at a higher level.

| Level | What it measures | Instruments | Claims it supports |
|---|---|---|---|
| Component profile | Production code of one component over a controlled fixture or sink | F3 profiles, hash probe, WAL bench | Work and time of that component on that workload |
| Deterministic model | A policy or algorithm over a model of the data, after a fidelity check against the real path | Compaction matrix and fidelity check | Structural effects of a policy: layout, rewritten rows, selection cost |
| System level | The engine under a stated workload, with maintenance and contention | Not in the repository yet (§10) | Throughput, latency percentiles, memory, behavior under overload |

## 2. Instruments in the repository

| Instrument | Location | Purpose |
| --- | --- | --- |
| F3 directory profile | `src/engine/storage/analytics/tree/profile.rs` (`f3_directory_cost`, opt-in, ignored) | Production tree, scheduler, pack writer and IPC codec over a synthetic base. Prints `F3_BASE`, `F3_LOOKUP`, `F3_BUILD` lines. |
| F3 Q owner profile | `src/engine/write/analytics_tests.rs` (`f3_q_cost`, opt-in, ignored) | Production Put/Q owner with a controlled numeric-key adapter. Prints `F3_Q`. |
| Hash probe | `src/object_store/hash_probe.rs` (test builds only) | Sums SHA-256 time, bytes and calls inside a `Capture`. One capture at a time; normal tests leave it off. |
| WAL preparation bench | `cargo bench --locked --bench wal_prepare` | WAL preparation profile; see `test/bench/README.md`. |
| Compaction matrix | `src/engine/checkpoint/compaction/sim/` (`compaction_matrix`, ignored) | Runs the production selector (`select::choose`) over a layout model for six workloads and two arms. Prints `MATRIX,arm,workload,scope,metric,value` lines. |
| Compaction fidelity check | `src/engine/write/compaction_layout_tests.rs` (`analytics_compaction_layout_model_matches_write_path`, ignored) | Runs the real write path and the layout model side by side and asserts equal file shapes and potential after every flush and job. |
| Parameter docs | `test/bench/README.md` | Commands, variants, environment variables and caveats. |

Fixtures and sinks are controlled: they are not authenticated S3 reads or
uploads. State that in every report.

## 3. Running the F3 directory profile

Run release builds, one process at a time:

```sh
cargo test --release --locked --lib --no-run          # compile once, outside measurement
F3_ROWS=10000000 F3_VARIANT=short \
  cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture
F3_ROWS=10000000 cargo test --release --locked --lib f3_q_cost -- --ignored --nocapture
```

Selectors: `F3_VARIANT` (short, long, small, operation, page128, fill70,
right70, pack4, multi), `F3_DISTRIBUTION` (random, hot, ordered, unique, late),
`F3_DELTA` (1, 1000, 32000), `F3_CHUNK` (keys per chunk), `F3_LOOKUP=skip`.

Rules:

- Compile before the first case so compile time never overlaps a sample.
- Run a matrix through a script that writes one log per case and stops on the
  first failure. Keep the baseline script and logs; give new runs a new prefix.
- Do not edit sources while a matrix runs. Each case invokes cargo, which
  rebuilds changed sources and mixes code versions inside one matrix.
- Record host, OS, toolchain, crate versions and anything else running on the
  host.

## 4. Running the compaction matrix and fidelity check

```sh
cargo test --release --locked --lib analytics_compaction_layout_model_matches_write_path \
  -- --ignored --nocapture                            # first: the model must match the real path
cargo test --release --locked --lib compaction_matrix -- --ignored --nocapture > base.log
```

Rules:

- Run the fidelity check first (method M7). If it fails, the matrix results
  describe the model, not the engine. Fix the model or stop.
- The matrix is deterministic: fixed seeds, no clock, no I/O. The same code
  gives byte-identical output. If two runs of one version differ, the run is
  invalid; find the source of nondeterminism before you compare anything.
- The `off` arm disables compaction; the `policy` arm runs the selector. To
  evaluate one mechanism, change only that mechanism, run the matrix under a
  new log name, and compare with `scripts/compare_matrix.py` (§8).
- The fidelity check uses a small scale (30 flushes × 64 rows); the matrix uses
  200 flushes × 1,024 rows. The check proves that the model and the real path
  agree on the rules, not that they agree at every scale.

## 5. Counters and what they explain

### F3 profiles

| Counter (`F3_BUILD`) | Meaning | Typical diagnosis |
| --- | --- | --- |
| `build_us`, `pack_us`, `cpu_us` | Wall time of build and pack; process user+system CPU | Overall cost. CPU ≈ wall means single-thread CPU bound. |
| `gets`, `cache_hits` | Page blocks fetched from the source; fixture cache hits | Hits ≫ distinct pages means work is being discarded and redone (retry thrash). |
| `hash_bytes`, `hash_calls`, `hash_ns` | SHA-256 bytes, calls and span time | Divide `hash_bytes` by upload or read bytes to get passes per byte. |
| `allocated_nodes` | Logical node constructions | Compare with touched nodes; m × path length means per-mutation copying. |
| `puts`, `upload_bytes` | Pack uploads to the fixture sink and their bytes | Upload bytes ≈ touched pages × page size is structural; many small PUTs is grouping. |
| `retained`, `metadata_retained`, `final_chunk_workspace` | Ledger charges | Compare with real sizes; large ratios mean conservative accounting. |
| `leaves`, `old_leaves`, `leaf_splits`, `max_leaf_bytes` | Leaf turnover and fill | Many splits with small leaves means bounds are too conservative. |
| `F3_BASE level`, `root_entries` | Tree height and root fanout | Height above the expectation means fanout is bound-limited. |

| Counter (`F3_LOOKUP`) | Meaning |
| --- | --- |
| `elapsed_us`, `gets`, `hits` | Lookup pass time, fetched blocks and cache hits |
| `verify_decode_us` | Digest verification plus IPC admission on cache misses |

### Compaction matrix

Scopes: `final` is the layout after the last flush and drain; `average` is the
mean over all flushes; `write` is cumulative over the run. All metrics are
lower-is-better.

| Metric | Meaning |
| --- | --- |
| `files`, `small_files` | Data files; files below the target row count |
| `dead_rows` | Rows deleted or superseded but still stored |
| `average_fanout`, `max_fanout` | Number of files whose key range covers a live row (average over live rows, and maximum); 1 means no overlap |
| `w1_amplification` | Compaction output rows ÷ flushed rows. It is not total system write amplification |
| `w1_merge`, `w1_purge`, `w1_reorder` | The same ratio split by reason: overlap merge, dead-row purge, reorder only |
| `w2_rewrite_p99`, `w2_rewrite_max` | Rewrites of one key, cumulative across its versions |
| `w2_version_p99`, `w2_version_max` | Rewrites of one stored version |
| `w4_rejected_ratio` | Share of built jobs that were not published |
| `examined_mean`, `examined_max` | Candidates the selector evaluated per check (selection cost) |
| `published_jobs`, `checks` | Counts that give context; not costs by themselves |

### Remote requests

The S3 adapter has no request counter. A design that applies practice 11 must
add one before it reports a request count. Until then, report requests only
from a fixture sink (for example F3 `puts`) and say so. Count GET, PUT, HEAD,
LIST and DELETE separately, and count each retry as a request.

## 6. Attribution with a sampling profiler

Spans (`hash_ns` against `cpu_us`) give approximate shares. For attribution,
sample the running release test:

```sh
F3_ROWS=10000000 F3_DISTRIBUTION=random F3_DELTA=32000 \
  cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture > run.log 2>&1 &
# wait until run.log contains F3_BASE, then:
sample "$(pgrep -f 'kivodb-.*f3_directory_cost' | head -1)" 4 -file lookup.sample.txt
grep -n "Sort by top of stack" -A40 lookup.sample.txt
```

Ignore idle wait frames (`__psynch_cvwait`, `kevent`, `semaphore_timedwait_trap`).
Group the remaining top frames into SHA-256, allocation (`malloc`, `free`,
`drop_glue`), conversion, and memcpy. On Linux use `perf record -g` and
`perf report` instead.

## 7. Allocations and memory

| Quantity | Available now | Not available |
| --- | --- | --- |
| Allocation share of CPU | The sampling profiler (§6): group `malloc`, `free` and drop frames | — |
| Allocation count and bytes | — | No allocation counter in the repository. `dhat-rs` (named by the Rust Performance Book) or a counting global allocator needs a new dependency or test-only code, and approval. |
| Peak RSS of one test process | macOS: `/usr/bin/time -l cargo test --release --locked --lib <test> -- --exact --ignored` prints the maximum resident set size. Linux: `/usr/bin/time -v`. Run the compiled test binary directly when cargo's own memory would distort the number. | No per-component RSS. |
| Charged memory | The resource ledger counters (for example F3 `retained`) | — |

A ledger charge is not RSS, and RSS is not a ledger charge (AGENTS.md). Report
both when a claim is about memory, and explain a large gap between them.

## 8. Comparing runs

Choose the comparison by the kind of value (method M5).

**Timing and counters in `KIND key=value` logs (F3).**
`scripts/compare_logs.py` joins two logs on key fields and prints a table with
before → after and the ratio:

```sh
python3 .agents/skills/kivodb-performance-design/scripts/compare_logs.py \
  --kind F3_BUILD --key distribution,delta \
  --fields build_us,cpu_us,hash_bytes,puts,allocated_nodes,retained \
  baseline.log candidate.log
```

The script fails on a repeated join key. Older logs can hold one row per
variant (for example S5 lookups per filter); add a key field or a `--where`
filter such as `--where filter=none`.

**Deterministic `MATRIX` logs.** `scripts/compare_matrix.py` compares every
metric of one arm exactly. A metric that increases is `WORSE`; the script exits
with status 1 if any gated metric is worse. Context counts can be excluded
from the gate with `--info`:

```sh
python3 .agents/skills/kivodb-performance-design/scripts/compare_matrix.py \
  --arm policy --info published_jobs,checks base.log candidate.log
```

Do not add a tolerance to a deterministic comparison. If a metric gets worse,
the change has a measured cost on that workload. Report it (M10); do not round
it away.

Before comparing, check:

- Both logs come from the same case parameters (`F3_BASE` line, variant, rows,
  matrix scale).
- Fields that were renamed or removed between versions are excluded.
- Small absolute timing differences (tens of milliseconds) need repeated
  samples; run the case five or more times and compare medians and spread.

Check every result against an analytic model first (M1). For uniform random
updates over L leaves, k updates touch about L·(1 − e^(−k/L)) leaves. A
measurement that matches the model is structural.

## 9. Tests that guard a fix

Guard structural invariants that the fix creates, not wall time:

- Node constructions equal reachable new nodes for a put-only batch.
- One pack per level when each level fits one budget.
- No page reference is requested twice by one scheduler run.
- A halved chunk keeps exactly the present pages of its paths.
- The shape a reader observes equals the shape the writer sized.
- Each published compaction job strictly decreases the progress potential and
  does not increase the file count.

For each guard, temporarily remove the fix and confirm the test fails, then
restore the fix. Use temporary probes (for example an `eprintln!` in a shrink
path) to confirm a test exercises the intended branch; remove the probe before
committing.

## 10. System-level claims

The repository has no system-level instrument yet: no end-to-end throughput
benchmark, no latency histogram and no allocation counter. A claim about
throughput, latency, memory or overload behavior therefore needs a new
instrument first. Do not present a component profile or a model result as a
system-level result.

A system-level report must give:

| Dimension | Requirement |
|---|---|
| Workload | Schema, key distribution, batch size, concurrency, data size, duration, and cold or hot state |
| Throughput | Accepted operations or rows per second at `I` |
| Latency | p50, p99 and maximum, from a histogram; not a mean |
| CPU | User and system CPU per accepted row |
| Memory | Peak RSS and ledger charges, side by side (§7) |
| Waiting | Time in admission and in queues, separate from service time |
| Maintenance | Progress of `Q` and `C` during the run, and the backlog at the end |
| Remote I/O | Requests by kind and bytes, including retries (§5) |

It must cover these scenarios, or state which ones it omits:

- A cold start and a hot steady state.
- A hot key range and a uniform key distribution.
- Interference: Put latency while checkpoint and compaction run.
- Overload: offered load above capacity. Admission must reject or delay
  predictably, and memory must stay within the configured budgets.
- A slow consumer or a slow object store.

## 11. Report checklist

[example-compaction-ablation.md](example-compaction-ablation.md) is a complete
example.

- Conclusion first, 2–5 lines.
- Level (§1), environment, versions, profile, sample count.
- Model (M1) and, for a model-level result, the fidelity check (M7).
- Before → after table with ratios; counters next to times.
- Regressions listed separately with numbers and causes.
- Correctness checks actually run (`cargo test --locked`, `make e2e` when the
  object-store path changed, clippy).
- Scope statement: what the level does not show (for example, a component
  measurement is not Query latency or production capacity).
