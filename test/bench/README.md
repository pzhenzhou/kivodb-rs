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
