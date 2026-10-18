# Measuring kivodb-rs performance changes

## Contents

1. Instruments in the repository
2. Running the F3 directory profile
3. Counters and what they explain
4. Attribution with a sampling profiler
5. Comparing runs
6. Tests that guard a fix
7. Report checklist

## 1. Instruments in the repository

| Instrument | Location | Purpose |
| --- | --- | --- |
| F3 directory profile | `src/engine/storage/analytics/tree/profile.rs` (`f3_directory_cost`, opt-in, ignored) | Production tree, scheduler, pack writer and IPC codec over a synthetic base. Prints `F3_BASE`, `F3_LOOKUP`, `F3_BUILD` lines. |
| F3 Q owner profile | `src/engine/write/analytics_tests.rs` (`f3_q_cost`, opt-in, ignored) | Production Put/Q owner with a controlled numeric-key adapter. Prints `F3_Q`. |
| Hash probe | `src/object_store/hash_probe.rs` (test builds only) | Sums SHA-256 time, bytes and calls inside a `Capture`. One capture at a time; normal tests leave it off. |
| WAL preparation bench | `cargo bench --locked --bench wal_prepare` | WAL preparation profile; see `test/bench/README.md`. |
| Parameter docs | `test/bench/README.md` | Commands, variants, environment variables and caveats. |

Fixtures and sinks are controlled: they are not authenticated S3 reads or
uploads. State that in every report.

## 2. Running the F3 directory profile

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

## 3. Counters and what they explain

| Counter (`F3_BUILD`) | Meaning | Typical diagnosis |
| --- | --- | --- |
| `build_us`, `pack_us`, `cpu_us` | Wall time of build and pack; process user+system CPU | Overall cost. CPU ≈ wall means single-thread CPU bound. |
| `gets`, `cache_hits` | Page blocks fetched from the source; fixture cache hits | Hits ≫ distinct pages means work is being discarded and redone (retry thrash). |
| `hash_bytes`, `hash_calls`, `hash_ns` | SHA-256 bytes, calls and span time | Divide `hash_bytes` by upload or read bytes to get passes per byte. |
| `allocated_nodes` | Logical node constructions | Compare with touched nodes; m × path length means per-mutation copying. |
| `puts`, `upload_bytes` | Pack uploads and their bytes | Upload bytes ≈ touched pages × page size is structural; many small PUTs is grouping. |
| `retained`, `metadata_retained`, `final_chunk_workspace` | Ledger charges | Compare with real sizes; large ratios mean conservative accounting. |
| `leaves`, `old_leaves`, `leaf_splits`, `max_leaf_bytes` | Leaf turnover and fill | Many splits with small leaves means bounds are too conservative. |
| `F3_BASE level`, `root_entries` | Tree height and root fanout | Height above the expectation means fanout is bound-limited. |

| Counter (`F3_LOOKUP`) | Meaning |
| --- | --- |
| `elapsed_us`, `gets`, `hits` | Lookup pass time, fetched blocks and cache hits |
| `verify_decode_us` | Digest verification plus IPC admission on cache misses |

## 4. Attribution with a sampling profiler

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

## 5. Comparing runs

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

Before comparing, check:

- Both logs come from the same case parameters (`F3_BASE` line, variant, rows).
- Fields that were renamed or removed between versions are excluded.
- Small absolute differences (tens of milliseconds) need repeated samples; run
  the case five or more times and compare medians and spread.

Check every result against an analytic model first. For uniform random updates
over L leaves, k updates touch about L·(1 − e^(−k/L)) leaves. A measurement that
matches the model is structural.

## 6. Tests that guard a fix

Guard structural invariants that the fix creates, not wall time:

- Node constructions equal reachable new nodes for a put-only batch.
- One pack per level when each level fits one budget.
- No page reference is requested twice by one scheduler run.
- A halved chunk keeps exactly the present pages of its paths.
- The shape a reader observes equals the shape the writer sized.

For each guard, temporarily remove the fix and confirm the test fails, then
restore the fix. Use temporary probes (for example an `eprintln!` in a shrink
path) to confirm a test exercises the intended branch; remove the probe before
committing.

## 7. Report checklist

- Conclusion first, 2–5 lines.
- Environment, versions, profile, sample count.
- Before → after table with ratios; counters next to times.
- Regressions listed separately with numbers and causes.
- Model comparison for structural costs.
- Correctness checks actually run (`cargo test --locked`, `make e2e` when the
  object-store path changed, clippy).
- Scope statement: component measurement, not Query latency or production
  capacity.
