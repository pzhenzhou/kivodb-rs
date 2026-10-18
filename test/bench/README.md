# WAL preparation profile

Run `cargo bench --locked --bench wal_prepare` from the repository root.
The standalone binary uses the production codec source and real WalStore.
It does not expose raw encoded writes in the library API.

The fixture uses eight warmup operations and 64 measured operations per phase.
Small batches contain eight rows with eight-byte primary keys. Large batches
contain 4,096 rows with 128-byte primary keys. Each value contains 64 bytes.
Each append contains one Data record. The record uses ordered Put mutations.
The fixture creates one temporary WAL directory and two separate histories.

The output reports these phases in microseconds:

- `validate_ipc_prepare`: input validation, IPC encoding, and bounded IPC checks.
- `decision_json_envelope`: original-result checks, JSON/hex output, the complete
  envelope, CRC, and destruction of prepared input. It does not encode IPC again.
- `serial_append_including_sync`: one history calls the production synchronous
  append path without a competing writer.
- `mixed_append_including_wait_and_sync`: two finite writers use separate
  histories and compete for the shared store lease. Each writer submits 64 calls.

Fixture construction and mutation cloning are outside each measured append.
The mixed writers start together. The small writer can finish before the large
writer, so this is a finite interference sample, not a steady-load experiment.
The output also records metadata, IPC, and envelope sizes and an envelope SHA-256.
The hash checks byte stability when the same fixture and Arrow version are used.

Record the compiler, dependency versions, operating system, hardware, storage
location, and background load when reporting results. Do not call these cold-cache
results: the fixture does not flush operating-system caches. A 64-sample p99 is
nearly the maximum observation and is not a stable tail-latency estimate.

This fixture does not separate lease wait, backend framing, write, and fsync time.
It does not count allocator calls or backend copies. It does not inject blocked
fsync, implement fair dispatch, or run Engine ingestion/index/checkpoint work.
It cannot establish sustained throughput, supported capacity, or the complete
WP2A acceptance gate. Those measurements remain required at their owning layers.

# F3 directory component profile

Run the opt-in profile with the pinned release toolchain:

```sh
F3_ROWS=10000000 F3_VARIANT=short cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture
F3_ROWS=10000000 F3_VARIANT=long cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture
F3_ROWS=10000000 F3_VARIANT=small cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture
F3_ROWS=10000000 F3_VARIANT=operation cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture
F3_ROWS=10000000 F3_FILTER_ONLY=1 cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture
F3_ROWS=10000000 cargo test --release --locked --lib f3_q_cost -- --ignored --nocapture
```

`F3_DISTRIBUTION` and `F3_DELTA` optionally select one workload and delta.
The default deltas are 1, 1,000, and 32,000 mutations. Use at least 32,000 base
rows for the full matrix. The deterministic seed and key sequence are in
`src/engine/storage/analytics/tree/profile.rs`.

`F3_CHUNK` selects scheduler keys per chunk (default 32). `F3_LOOKUP=skip`
disables the separate lookup passes. The individual parameter variants are
`page128`, `fill70`, `right70`, `pack4`, and `multi`. They change one parameter
relative to `short`: 128 KiB pages, 70% ordinary fill, 70% right-edge fill,
4 MiB packs, or 64 file identities. `long` combines 256-byte keys with 64 file
identities. `operation` uses the current 79-byte operation ID spelling.
Run `f3_selection_cost` with the same ignored-test flags for the selection
encoding comparison. The S5 matrix and raw-log mapping are recorded in
`tmp/f3-measurement.md`.

The synthetic base stores all requested entries in actual IPC page blocks.
The fixture bulk-loads leaves to the ordinary fill target under the production
bound function. It groups internal pages under the production byte cap.
It does not measure incremental base construction or claim a realistic
steady-state occupancy distribution. Source receipts are controlled page
identities. They are not authenticated S3 pack/footer reads.

The update experiment calls the production scheduler, COW tree, and pack writer.
The sink counts complete encoded pack uploads and computes their SHA-256.
It has no metadata authority and cannot publish CURRENT or advance C.
The base stays fixed across cases. A candidate is dropped after each case.
This is not a sustained maintenance or checkpoint benchmark.

The lookup experiment compares a FIFO cache charged by encoded bytes with a
FIFO cache charged by the conservative decoded-page bound. Encoded cache hits
still decode the source bytes. Decoded hits clone an immutable decoded page.
The source fixture's complete backing bytes are outside the cache budget and
inside process RSS. The cache is experimental; it is not the production cache.
Cold means an empty experiment page cache. Warm means an immediate second pass,
which can still miss when the working set exceeds the cache.

The unique-insert workload compares no filter, filters for leaf children of
internal pages, and one global filter. Filters use ten bits per base entry and
seven probes. Filter bytes subtract from the same 64 MiB page-cache budget.
Filters are resident before the lookup pass. GET counters count page blocks,
not filter loading, footer authentication, integrity blocks, or network RTT.
The separate filter experiment measures binary freeze/restore, global rebuild,
and affected leaf-filter copying. It also encodes an experimental Arrow column
on level-one internal pages. That column never enters the production format.
Its cost does not include integration, split propagation, or publication.

`F3_Q` measures the production Put/Q owner through an explicit numeric-key
adapter and the same fixed-base lookup experiment. It reports elapsed time from the recorded ingestion marker to the observation
of Q, plus Put-start and Put-return observation intervals. The ingestion marker
precedes the final I publication. Observation includes waiter wakeup delay.
These are timing proxies, not an exact I-to-Q timestamp or a Query latency. The controlled
capture holds C fixed. Experimental resource limits are explicit in the test.

These results cannot establish Query latency or production capacity. Query is
not implemented. Real Range reads, the production cache, query planning, data
file decoding, residual predicates, and concurrent maintenance remain outside
this experiment. Record the environment, compiler, contention, parameters and
raw output with every report. `allocated_nodes` counts logical node creations,
not allocator calls. `retained` is the final node lease, not RSS or the peak
scratch allocation. Process peak RSS includes fixture input and earlier cases.

The filter experiment does not select a production filter implementation.
The local Vortex 0.88.0 `BloomPartial` implementation and its `bigger_filter_size`
and `serialized_bits_are_stable` tests were reviewed. Its insertion and membership
methods are public, but its byte serialization, deserialization and block access
are private to the zoned-layout module. Those boundaries do not support this
standalone COW/restore experiment through the required public API. No Vortex
code was copied. Vortex uses Apache-2.0; its packaged VCS record identifies
`e6668f596b9bc139db21ba1a6073de9c92eba4a2` with the dirty flag set. The published
0.88.0 crate is the inspected artifact.

The small test-only filter uses the double-hash probe formula `(a + i*b) % bits`.
It asserts no false negatives over all generated base keys and restores the
binary payload before checking inserted keys. It measures false positives;
it does not infer a production error rate from the formula. The stateless mixer
uses the SplitMix64 finalizer reviewed in rand_xoshiro 0.7.0, revision
`242e4bdaf8d43a59d84c5511f427026026ea4c97`, `src/splitmix64.rs`.
The adaptation removes generator state and the sequence increment. Its MIT
notice is retained in `test/bench/licenses/rand-xoshiro-MIT.txt`.
The Engine index maintainer owns this experiment and its fixed-key fixtures.
Neither helper is a production encoding or a general-purpose filter library.

The operation variant uses the generator's 79-byte `op1_` representation, with
fixed nonce/instance fields and varying ordered time fields. It measures new-ID
inserts and delayed completion positions. It does not replace original results.
For this variant, the `random` selector means uniform new IDs in existing gaps;
`hot` overwrite cases are omitted. Clock rollback and restart correctness stay
with the existing operation-ID tests.
