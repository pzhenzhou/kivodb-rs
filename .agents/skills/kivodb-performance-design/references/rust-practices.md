# General Rust performance practices

This file is part of Part 1 (performance coding practices). It lists practices
from external Rust guides and gives a KivoDB verdict for each. The S5 case study records measurements for its directory workload. Measure
the relevant operation before attributing a gain to a general guideline.

Use these rules:

- In new code, apply a practice when it costs nothing in clarity.
- In existing code, apply a practice only on a hot path that stage counters or a
  profiler identified (Part 2, `M8`). Report the change with a measurement, not
  with the guideline ID.
- A practice never overrides `AGENTS.md`, `.agents/engineering-contracts.md`,
  practice 5 (size by actual values; admit by format caps), or the concurrency
  rules in the `kivodb-rust-style` skill.

## Sources

- Microsoft, [Pragmatic Rust Guidelines, Performance](https://microsoft.github.io/rust-guidelines/guidelines/performance/index.html).
  The page has 11 guidelines; their IDs and titles below were checked against
  the page on 2026-10-24.
- Nicholas Nethercote and others, [The Rust Performance Book](https://nnethercote.github.io/perf-book/),
  chapters [Heap Allocations](https://nnethercote.github.io/perf-book/heap-allocations.html),
  [Hashing](https://nnethercote.github.io/perf-book/hashing.html) and
  [Type Sizes](https://nnethercote.github.io/perf-book/type-sizes.html).

## Microsoft guidelines and the KivoDB verdict

| ID | Guideline | KivoDB verdict |
|---|---|---|
| M-THROUGHPUT | Optimize for throughput, avoid empty cycles | Already covered: practice 1 (scale work with the delta and touched units), practice 4 (columnar batches), and concurrency P5 (one lock acquisition per batch). |
| M-HOTPATH | Identify, profile, optimize the hot path early | Already covered by Part 2: `M1` (analytic model first) and `M8` (separate waiting from service before optimizing). |
| M-YIELD-POINTS | Long-running tasks should have yield points | Concurrency P7 takes precedence: long CPU work leaves the async worker through `spawn_blocking` under a permit. Add `tokio::task::yield_now()` only to an async loop that must stay on the worker and processes many items between two `.await` points. |
| M-MEM-REUSE | Reuse allocations where possible | Apply on hot loops, for example one encode buffer per batch instead of one per entry. A reused buffer still counts against its budget for as long as it is retained (practice 6). |
| M-LOG-OVERHEAD | Library telemetry does not tank performance | Apply. Do not emit a `tracing` or `log` event or format a value inside a per-row or per-entry loop. Count inside the loop and emit one structured event per batch. Keep existing event fields and metric meanings unchanged (`AGENTS.md`). |
| M-AVOID-INDIRECTION | Nested type hierarchies should avoid needless indirection | Apply to hot types that are built and dropped often. Do not remove the `Arc` that shares immutable published state (concurrency P1); that indirection is the design. |
| M-BOX-DST | Use boxed slices and strings for immutable owned sequences | Apply to long-lived, never-resized sequences in retained state (for example keys held by a snapshot). Low priority. |
| M-SHRINK-TO-FIT | Shrink collections to fit after building | Apply once at freeze to long-lived collections that a snapshot retains, so retained bytes match the charge (practice 6). Do not call it in a loop: it can reallocate and copy. |
| M-FAST-HASHER | Use a fast hasher where possible | Not applied by default. Evaluate a different hasher against the workload and the repository dependency contract. Use it only for keys that external input cannot choose; record and primary keys come from users. |
| M-INITIAL-CAPACITY | Collections are created with sufficient initial capacity | Apply when the count is known (`Vec::with_capacity(batch.len())`). Take the capacity from the actual count, not from a format cap (practice 5). |
| M-ASYNC-STACK-SIZE | Hot `async` functions reduce stack size | Apply to async functions on the Put and publication paths. Large values held across `.await` enlarge every future that contains them. Check with `std::mem::size_of_val(&future)` in a test before and after the change. |

## Rust Performance Book: what to take

| Chapter | What applies to KivoDB |
|---|---|
| Heap Allocations | The method: count allocations before you reduce them. The WAL and write profiles already use an opt-in counting allocator. See `measurement.md` §7. |
| Hashing | The chapter names the default hasher (SipHash 1-3) and faster crates (`rustc-hash`, `fnv`, `ahash`), and limits the faster ones to programs where HashDoS is not a concern. This gives the same verdict as M-FAST-HASHER. SHA-256 for content digests is a separate cost; see practice 2 and `case-study-s5.md`. |
| Type Sizes | Measure before you box a field or shrink a type. The pinned nightly toolchain supports the flag the chapter uses: `RUSTFLAGS=-Zprint-type-sizes cargo build --release --locked` prints size, alignment and field layout. The flag rebuilds the whole crate, so do not run it during a measurement. The chapter's size-regression assertion uses `static_assertions`, a new dependency; a plain `assert!(size_of::<T>() <= N)` test needs none. Boxing a field of a rare, large enum variant shrinks the enum but adds a heap allocation. |
