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
F3_ROWS=10000000 F3_VARIANT=operation cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture
```

`F3_DISTRIBUTION` and `F3_DELTA` optionally select one workload and delta.
The default deltas are 1, 1,000, and 32,000 mutations. Use at least 32,000 base
rows for the full matrix. The deterministic seed and key sequence are in
`src/engine/storage/analytics/tree/profile.rs`.

`F3_CHUNK` selects scheduler keys per chunk (default 32). `F3_LOOKUP=skip`
disables the separate lookup passes. Only `F3_VARIANT=operation` remains.
It uses the 79-byte operation ID spelling. The Primary tree variants and
`f3_q_cost` retired with the data-directory tree. These historical results do
not measure the current bbtree PK directory.
The S5 matrix summary and findings are recorded in
`.agents/skills/kivodb-performance-design/references/case-study-s5.md`.
The S5 filter and selection-representation experiments are retired (their code
lives in commit `d8051e1`).

The synthetic base stores all requested entries in actual IPC page blocks.
The fixture bulk-loads leaves to the ordinary fill target under the production
bound function. It groups internal pages under the production byte cap.
It does not measure incremental base construction or claim a realistic
steady-state occupancy distribution. Source receipts are controlled page
identities. They are not authenticated S3 pack/footer reads.

The update experiment calls the production scheduler, COW tree, and pack writer.
The sink counts complete encoded pack uploads. It records the digest that the
writer verified once (`VerifiedBytes`); it does not hash again.
It has no metadata authority and cannot publish CURRENT or advance C.
The base stays fixed across cases. A candidate is dropped after each case.
This is not a sustained maintenance or checkpoint benchmark.

The lookup experiment runs the production batched `Scheduler::lookup` over a
FIFO page cache. One cache charges encoded bytes; the other charges the
conservative decoded-page bound. Encoded cache hits verify and decode the source
bytes again. Decoded hits share the verified page. `verify_decode_us` measures
digest verification and IPC admission together.
The source fixture's complete backing bytes are outside the cache budget and
inside process RSS. The cache is experimental; it is not the production cache.
Cold means an empty experiment page cache. Warm means an immediate second pass,
which can still miss when the working set exceeds the cache.

These results cannot establish Query latency or production capacity. Query is
not implemented. Real Range reads, the production cache, query planning, data
file decoding, residual predicates, and concurrent maintenance remain outside
this experiment. Record the environment, compiler, contention, parameters and
raw output with every report. `allocated_nodes` counts logical node creations,
not allocator calls. `retained` is the final node lease, not RSS or the peak
scratch allocation. Process peak RSS includes fixture input and earlier cases.

The random distribution uses a stateless SplitMix64 finalizer reviewed in
`rand_xoshiro` 0.7.0, revision `242e4bdaf8d43a59d84c5511f427026026ea4c97`
(upstream `splitmix64.rs`). The adaptation removes generator state and the sequence
increment. Its MIT notice is retained in `test/bench/licenses/rand-xoshiro-MIT.txt`.
The Engine index maintainer owns this experiment and its fixed-key fixtures.

The operation variant uses the generator's 79-byte `op1_` representation, with
fixed nonce/instance fields and varying ordered time fields. It measures new-ID
inserts and delayed completion positions. It does not replace original results.
For this variant, the `random` selector means uniform new IDs in existing gaps;
`hot` overwrite cases are omitted. Clock rollback and restart correctness stay
with the existing operation-ID tests.

# Dynamic field reads and Patch writes

Use the existing `kivodb-bench` executable. The default workload is still
device-rich. The independent [schema](workloads/dynamic-focus.sql) models
events in a hybrid table. It clusters by timestamp and event ID and has a
Bloom key on device ID. Site ID and event name complete the five static
columns. Each Update assigns only the Dynamic `value`. Correct replaces a
record.

The [workload](workloads/dynamic-focus.toml) puts a 16-byte dense token,
an eight-byte category, a mixed-type field and five 64-byte siblings in each
document. Each sibling combines two independently salted MD5 hex strings.
Every fifth `mixed_val` is
nonnumeric text. Its BIGINT extraction returns NULL. Each event has one
of 64 sparse paths (1.5625% per path). After activation, about one quarter
of generated events also have one of the next 64 paths. The activation
occurs halfway through the first mixed write round.

Each query groups one hour of events by event name and returns at most
four rows. Performance runs use the weights below. Smoke runs cycle
through every query and policy. Windows can look back up to 24 hours.

| Query | Weight | Measurement |
|---|---:|---|
| `dense` | 20 | Total token length |
| `sparse` | 15 | Populated `attr_000` values |
| `missing` | 10 | Count of absent values |
| `mixed` | 15 | Numeric and nonnumeric counts |
| `multi` | 20 | Token length plus numeric and sparse counts |
| `dynamic-in` | 15 | Events in four categories |
| `whole` | 5 | Total bytes after converting each document to JSON |

Set `BIN` to the benchmark executable. From the repository root, use
these common arguments for a three-million-row run. Supply the deployment's
engine configuration with `--engine-config` for AWS performance runs.

```sh
set -- --schema test/bench/workloads/dynamic-focus.sql \
    --workload test/bench/workloads/dynamic-focus.toml \
    --preload-rows 3000000 --rows-per-event-hour 70000 \
    --preload-batch-rows 1000 --batch-rows 100 --active-rows 200000

"$BIN" "$@" --mode mixed --run-kind performance --engine-config "$ENGINE_CONFIG" \
    --duration 12m --warmup-seconds 60 --steps 0.5,1.0 \
    --read-qps 24 --write-batches-per-sec 120 \
    --read-concurrency 12 --write-concurrency 16 \
    --policies real_time,indexed,wait_indexed --hot-window-percent 70 \
    --insert-weight 85 --update-weight 10 --correct-weight 3 --delete-weight 2

"$BIN" "$@" --mode cold-read --queries dense --policies indexed --hot-window-percent 100
"$BIN" "$@" --mode warm-read --queries dense --policies indexed --hot-window-percent 100 \
    --warmup-seconds 60 --read-qps 24
"$BIN" "$@" --mode write --insert-weight 0 --update-weight 100 --correct-weight 0 --delete-weight 0
```

The three timed rounds use 0, 60 and 120 write batches per second.
Each lasts 240 seconds. For scale tests, replace `--preload-rows` with
`--row-steps 1000000,2000000,3000000`. Each target runs every configured
step. There is no read-only baseline in that plan. Top-ups can increase
the live row count. They cannot shrink it.

The isolated examples default to loopback smoke. Both read modes close
and reopen the drained database with fresh S3 clients and an empty engine
cache. Recovery may read metadata. Cold mode runs one query. Warm mode
runs an untimed warmup before measurement. All isolated modes run the nine
correctness checks after the last measured drain. Set the hot window to
100% for the latest hour and select a single query and policy for pairs.

Use the read pool's `s3_transport.read.get_body_bytes` delta from `start`
through `after_drain`. Independent invocations create separate databases.
The paired test reopens one installed manifest per size for each query.
It also checks actual result cells against the input for both hours.
The whole-document query incurs JSON conversion CPU cost. Compare GET
bytes separately from latency.

The size checks divide raw Variant metadata plus value bytes and
`preload.base_vortex_bytes` by `16 × preload rows`. The Base figure
includes the static columns and file overhead. The driver inventories
files only for workloads with `report_base_vortex_bytes = true`. The
size target is 10–30×. The cold whole/dense GET target is at least 10×.
These are calibration criteria, independent of the capacity verdict.

Run the loopback checks with Docker available. Stop the fixture after
both checks, including when a calibration criterion fails.

```sh
make e2e-up
python3 -B test/bench/mixed/dynamic_smoke.py "$BIN" tmp/dynamic-smoke
cargo test --locked --test kivodb_bench_tests same_manifest_dynamic_calibration -- --ignored --nocapture
make e2e-down
```
