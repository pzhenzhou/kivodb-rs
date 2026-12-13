# Concurrency rules

Project rules refer to the [engineering contracts](../../../engineering-contracts.md).

## Contents

1. Lock choice and poison handling
2. Readable lock code
3. Performance principles
4. Testing principles
5. Cancellation safety

Concurrent code in KivoDB has three goals in this order: correct, readable, then
fast. A faster design that a reader cannot verify is not acceptable. `engineering-contracts.md`
holds the binding resource and ownership contracts; this file adds coding,
performance and testing rules on top of them.

Google's concurrency section has one general rule (do not read a poisoned
mutex). Its other rules apply only to Chromium or Fuchsia (see
[deviations.md](deviations.md)). The rest of this file comes from `engineering-contracts.md`,
from the [Tokio documentation](https://docs.rs/tokio/latest/tokio/sync/struct.Mutex.html),
and from the measurement method in the `kivodb-performance-design` skill.

## 1 Lock choice and poison handling

| Rule | Requirement |
|---|---|
| Do not read a poisoned mutex | A poisoned `std::sync::Mutex` means a panic interrupted a critical section, so the protected state can break its invariants. Do not continue with `PoisonError::into_inner`. The component enters the failed state, returns an error, and publishes or changes no further state. Use one crate-internal helper that maps poison to the failed error, so each call site stays short. |
| Default lock: `std::sync::Mutex` | Use it for every critical section that contains no `.await`, also in async code. It is cheaper than the async mutex, and sync code (`Drop`, `spawn_blocking` closures, ordinary functions) can take it. Tokio's documentation gives the same advice. |
| No non-poisoning lock as a direct dependency | Do not add `parking_lot` or a similar lock to avoid poison handling. A lock that does not poison removes the signal that a critical section panicked; the effect equals reading a poisoned mutex. A non-poisoning lock is safe only when a panic cannot leave broken state, for example with `panic = "abort"`. KivoDB is an embedded library; the final binary chooses the panic strategy, so the library cannot assume abort. |
| When to use `tokio::sync::Mutex` | One of three stated reasons: the guard must be held across `.await` (never for publication or cache guards, which must not cross I/O or `.await`, see `engineering-contracts.md`); the code needs an `OwnedMutexGuard` as a `'static` ownership token that moves into a spawned task; waiters need FIFO fairness. |
| `blocking_lock()` | Do not call it from sync code that can run inside an async execution context. It panics there. |
| Panic under `tokio::sync::Mutex` | It does not poison. After a holder panics, the next waiter gets the lock. The protected state must therefore be consistent after a panic (for example a `()` token, or a value that is only replaced as a whole), or readers must check the component's failed flag before they use the state. |
| `RwLock` | Use only after a measurement shows read contention on a critical section long enough to matter. `std::sync::RwLock` fairness depends on the platform, and writers can starve. A `Mutex` that guards an `Arc` snapshot is usually simpler and faster (§3 P1). |
| Atomics | Use for single-word state that a hot path reads, such as a flag or a gauge published at install. Never build a multi-field invariant from several atomics. |
| Threads | Do not call `std::thread::spawn` for a thread without an owner. Blocking work goes through `spawn_blocking` under a permit. A loop that blocks for the life of a component gets a dedicated named thread instead; the component owns its `JoinHandle` and joins it at close. Such a loop must not hold a `spawn_blocking` slot, because it reduces the pool for all other blocking work ([Tokio `spawn_blocking`](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html)). Count dependency-owned thread pools in resource accounting (`engineering-contracts.md`). |
| Async runtime | Tokio. Do not create a runtime per request. Keep fsync and long CPU work off async workers (`engineering-contracts.md`). |

## 2 Readable lock code

| Rule | Requirement |
|---|---|
| Name the protected state | The value in a `Mutex` is a struct with named fields, not a tuple. A reader sees `publication.view`, not `p.2.view`. |
| Document what the lock protects | The struct that owns a lock says, in a doc comment, which invariants the lock protects and which fields must change together. |
| Document lock order | When code can hold two locks at once, the owning struct documents the order. Code acquires locks only in that order. Prefer designs that never hold two locks. |
| Make guard scope visible | Limit a guard to a block, or end it with `drop(guard)` before the next step. Do not rely on the end of a long function to release it. Do not shadow a guard variable. |
| Do not leak guards | Do not return a `MutexGuard` from an accessor. Use `with_foo(\|foo\| ...)` or return a cloned `Arc` snapshot. |
| Name the linearization point | Where a protocol decides an outcome under a lock (a pin against a retirement, a publish against a flush), a comment names that point and the check it makes. |
| Use descriptive names | A guard that lives longer than a few lines gets a name such as `publication` or `checkpoint_state`, not `p` or `s`. |

## 3 Performance principles

Apply the `kivodb-performance-design` order: remove work first, then make the
remaining work cheaper, then add parallelism. Measure contention before you
optimize it.

**P1 Remove sharing before you speed up locks.** Published state is immutable.
Build the new state outside the lock, then swap an `Arc` inside a short critical
section. Readers clone the `Arc` under the lock, release the lock, and then
read. The lock protects a pointer swap, not the work.

**P2 A critical section only reads and writes the protected state.** Keep these
out of it: I/O, `.await`, encoding, hashing, sorting, compression, allocation
proportional to data size, formatting of large values for logs, callbacks,
quota or permit acquisition, channel sends that can wait, and drops of large
values. `engineering-contracts.md` makes the publication and cache cases binding.

**P3 Drop outside the lock.** Move the old value out with `mem::replace` or
`mem::take`, release the guard, then drop the value. Dropping a large tree or a
batch list under a lock adds its free time to every waiter.

**P4 Group locks by atomicity, not by convenience.** Fields that must change
together share one lock. Independent state gets its own lock, so unrelated
paths do not contend. Do not split one invariant across several locks; that
forces nested acquisition and lock-order rules.

**P5 Amortize acquisitions.** Take a lock once per batch, not once per row or
item. Collect the batch outside the lock first.

**P6 Use atomics for hot single-word reads.** A value that the Put admission
path or another hot path reads, and that changes only at install or
maintenance time, goes into an atomic, not behind a lock. Use
`Release` on the write and `Acquire` on the read when the value publishes other
data. Use `Relaxed` only for statistics that no decision depends on. Use
`SeqCst` only with a written reason. The reference for these orderings is Mara
Bos, *Rust Atomics and Locks* (O'Reilly, 2023), chapter 3 "Memory Ordering".

**P7 Do not block async workers.** Code between two `.await` points must be
short; Tokio's guidance ([Alice Ryhl, "Async: What is
blocking?"](https://ryhl.io/blog/async-what-is-blocking/)) puts the limit at
roughly 10 to 100 microseconds. Longer CPU work, fsync and blocking calls go
through `spawn_blocking`. Acquire the CPU or memory permit before you spawn, and
move it into the closure so it is held until the work actually ends. Two facts
from the [Tokio documentation](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html)
make the permit necessary: the blocking pool's thread limit is very large by
default, so the pool does not bound CPU work; and a `spawn_blocking` task that
has started cannot be aborted, so `abort` or a dropped `JoinHandle` does not
stop it or release what it holds.

**P8 Bound all concurrency.** Every fan-out has a limit: a `Semaphore`, a
`JoinSet` with a cap, or `buffer_unordered(n)`. Never spawn one task per item
without a bound. Acquire permits and byte budgets before work starts. Hold them
until the work completes, not until a future is dropped (`engineering-contracts.md`).

**P9 Overlap independent remote requests.** Independent object reads, uploads
and deletes run with a bounded number in flight. Keep result order where the
protocol needs it. Count in-flight bytes against the owning budget.

**P10 Wake, do not poll.** Use `Notify`, `watch` or `oneshot` to signal state
changes. Do not write `sleep` loops that re-check state. When only one waiter
can proceed, wake one, not all.

**P11 Prefer one owner over shared state for complex state machines.** When a
protocol has many states and steps, one owner task with a channel is easier to
read and to make correct than several tasks that share a lock. KivoDB's
single-owner publication and GC follow this pattern.

**P12 Measure with counters.** Record lock acquisitions per operation, time
spent waiting where it can be sampled cheaply, queue depth and in-flight work.
Compare with a model of the expected count. Change padding or lock-free
structures (for example `CachePadded`) only after a measurement shows the
problem; these changes need a new dependency or `unsafe`, and both need review.

## 4 Testing principles

**T1 Force interleavings; do not sleep.** Put a `#[cfg(test)]` hook at the
point that matters (before the last check, before a delete, before a CAS). The
test blocks there with a `Semaphore`, `Notify` or `Barrier`, performs the
competing action, and then releases the hook. Existing tests use an
`entered`/`release` semaphore pair for this. `sleep` never orders events in a
test.

**T2 Control time.** Use `#[tokio::test(start_paused = true)]` or
`tokio::time::pause()` for timers, deadlines, retries and backoff. The
`test-util` feature is enabled in dev-dependencies. Never assert wall time.

**T3 Choose the runtime flavor on purpose.** Use the default current-thread
runtime for deterministic ordering. Use `flavor = "multi_thread"` when the test
needs real parallelism, `Send` behavior, or interaction with blocking work, and
say why in the test.

**T4 Assert completion, not only results.** After close, cancel or drop, check
that the resource ledger returns to zero, owners are joined, permits are
released and leases follow the last user. Dropping a future is not proof that
work stopped (`engineering-contracts.md`).

**T5 Test panic paths.** Inject a panic inside a critical section through a
test hook. Check that the component reports the failed state and publishes
nothing further. This is the test that guards the poison rule.

**T6 Cover each linearization point.** For every decision made under a lock,
test the competing action just before and just after that point: a new pin
against retirement, a flush against compaction publication, an unknown CAS
outcome against a retry.

**T7 Keep stress tests secondary.** Randomized or stress tests are `#[ignore]`,
seeded, print their seed, and run for a bounded time. They supplement
deterministic interleaving tests; they do not replace them.

**T8 Model checking where warranted.** Lock-free code and protocols built on
atomics can need a model checker such as `loom`. It is a new dependency and
needs review under AGENTS.md. Use Miri for `unsafe` code that touches shared
memory.

**T9 Test performance structure with counters.** Concurrency performance tests
assert structural bounds: lock acquisitions per batch, maximum in-flight
requests, queue depth. Throughput and latency are measured with the
`kivodb-performance-design` measurement method (its Part 2), not asserted in
unit tests.

**T10 Test cancellation at each `.await` that can be cancelled.** For a
future that runs inside `select!` or `timeout`, or that a caller can drop,
force the cancellation at the point that matters with a hook (T1). Then check
§5: no accepted work is lost, the operation's outcome is still known or
reported as unknown, and permits and leases are released only when the work
ends.

## 5 Cancellation safety

`tokio::select!` drops every branch that does not complete. `tokio::time::timeout`
drops its future at the deadline. A caller can drop any future. Tokio defines
the rule in its [`select!` documentation](https://docs.rs/tokio/latest/tokio/macro.select.html):
a future is cancellation safe when dropping it and creating it again loses no
progress. `engineering-contracts.md` adds the KivoDB contract: request cancellation does not
revoke accepted work, and an uncertain completion stays distinguishable from a
rejection.

| Rule | Requirement |
|---|---|
| Know what each branch loses | For each future in a `select!` loop or under `timeout`, the code or a comment states whether it is cancellation safe. Tokio lists `mpsc` and `broadcast` `recv`, `watch::Receiver::changed`, and `AsyncRead::read` as safe. It lists `read_exact`, `read_to_end`, `read_to_string` and `write_all` as unsafe (they can lose data). |
| Waiting in a queue is state | `Mutex::lock`, `RwLock::read` and `write`, `Semaphore::acquire` and `Notify::notified` lose their place in the fair queue when dropped. Do not put them in a `select!` loop that restarts often; acquire once, outside the loop, or pin the future across iterations. |
| Accepted work has an owner | When an operation must finish after the caller stops waiting (a WAL append, a CAS publication, an upload), hand it to an owner task or `spawn` it with its permits and leases moved in. The caller waits on a `oneshot` or `watch`. Dropping that receiver must not stop the work. |
| Cancel at a step boundary | Put the cancellation check (`select!` on a shutdown signal) between steps that leave the state consistent, not inside a step that changes durable state. |
| Report the unknown outcome | If a cancelled or timed-out remote write may have taken effect, the result is "unknown outcome", not "failed". The retry owner resolves it before it retries (`engineering-contracts.md`). |
| Shutdown may cancel | Cancelling a future that is not cancellation safe is acceptable during close, after the owner has stopped accepting work and has drained or recorded the accepted work. |
