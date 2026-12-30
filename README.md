# KivoDB

KivoDB (*pronounced "KEE-voh D-B"*) is an embedded analytical database for mutable time-series and event data. It runs inside an application process and answers SQL queries over records that keep arriving and changing. Today, KivoDB uses local disk for the write-ahead log (WAL), primary-key directory, and read cache, and persists immutable columnar checkpoints to S3-compatible object storage. **An optional local-only checkpoint storage backend is planned for standalone edge and smart-device deployments.**

⚠️  **KivoDB is under active development.**

## Why KivoDB

KivoDB is an **in-process analytical store for live, mutable data**. Your application embeds it as a library, updates records by primary key, and runs SQL analytics on the same data without operating a separate database cluster.

- **Embeddable and resource-bounded.** KivoDB runs inside the application process within a fixed memory, disk, and thread budget. Tail latency stays steady and predictable under mixed read/write load, even when CPU, memory, and disk are tight.
- **Mutable writes and SQL analytics in one store.** Applications submit atomic primary-key upserts, partial updates, and deletes instead of append-only logs. SQL queries read consistent results directly from the same data, with no separate sync step.
- **Schemaless attributes, columnar speed.** Write arbitrary attributes into a `Dynamic` column with no schema changes. Checkpoints automatically shred frequent paths into typed columns so SQL queries stay fast.

### Best-fit scenarios

- **Embedded component in smart devices and edge gateways.** Embed KivoDB inside a device or gateway process to manage mutable state, telemetry, and diagnostics within strict CPU, memory, and flash limits. Today it syncs immutable checkpoints to S3-compatible storage, with a local-only checkpoint backend planned for offline devices.
- **User behavior and product analytics.** Ingest event streams, session updates, experiment attributes, and late corrections as schemas evolve. Run concurrent SQL aggregations and primary-key lookups over fresh data with steady tail latency.

### Data model

- **Mutations by primary key.** Each write request submits an atomic, ordered batch of upserts (`Put`), partial updates (`Update`), or deletes (`Delete`). A batch becomes visible completely or not at all.
- **Typed keys, flexible attributes.** The schema types the keys and the stable columns. A Dynamic column holds attributes that change by record, product version, or customer. The application adds an attribute at any time, with no schema change and no rewrite of older records, and SQL filters and groups by it. Checkpoint files shred frequent, type-consistent attribute paths (up to a configured limit) into typed columns, so queries on shredded paths skip the remaining Dynamic payload.
- **Explicit table models in `CREATE TABLE` SQL.** `Database::create_table_sql` parses `CREATE TABLE` statements through DataFusion and lowers them into catalog table declarations. Each table declares a primary key and selects one of three models through `WITH (model = 'kv' | 'hybrid' | 'nested')` or an explicit `value` column (`DYNAMIC` or `STRUCT<...>`). Place `WITH (...)` before `PARTITION BY` and `CLUSTER BY`.

<table>
<thead>
<tr>
<th><code>kv</code> (Key-Dynamic)</th>
<th><code>hybrid</code> (Static Columns + Dynamic)</th>
<th><code>nested</code> (Typed Struct Value)</th>
</tr>
</thead>
<tbody>
<tr>
<td>Key columns only plus a Dynamic <code>value</code> column. Supports partitioning, clustering, and Bloom filters.</td>
<td>Typed key columns, typed static non-key columns, and a Dynamic <code>value</code> column for flexible attributes.</td>
<td>Typed key columns (plus optional static columns) and a fixed <code>STRUCT</code> <code>value</code> column.</td>
</tr>
<tr>
<td valign="top"><pre lang="sql"><code>CREATE TABLE IF NOT EXISTS telemetry (
    tenant VARCHAR NOT NULL,
    device VARCHAR NOT NULL,
    ts BIGINT NOT NULL,
    site VARCHAR NOT NULL,
    value DYNAMIC NULL,
    PRIMARY KEY (tenant, device, ts),
    KEY by_site (site)
)
WITH (
    model = 'kv',
    bloom_keys = 'pk, by_site'
)
PARTITION BY (tenant)
CLUSTER BY (tenant, ts, device);</code></pre></td>
<td valign="top"><pre lang="sql"><code>CREATE TABLE static_cols (
    id BIGINT NOT NULL PRIMARY KEY,
    price DECIMAL(12, 2),
    score DOUBLE,
    note VARCHAR,
    loc STRUCT&lt;lat DOUBLE, zone VARCHAR&gt;,
    tags ARRAY&lt;VARCHAR&gt;,
    doc JSON,
    value DYNAMIC NULL
)
WITH (model = 'hybrid');</code></pre></td>
<td valign="top"><pre lang="sql"><code>CREATE TABLE readings (
    id BIGINT NOT NULL,
    at TIMESTAMP NOT NULL,
    value STRUCT&lt;
        metric DOUBLE,
        doc JSON,
        tags ARRAY&lt;VARCHAR&gt;,
        loc STRUCT&lt;lat DOUBLE, zone VARCHAR&gt;
    &gt; NULL,
    PRIMARY KEY (id),
    KEY by_time (at)
)
WITH (
    model = 'nested',
    sort_key = 'by_time'
);</code></pre></td>
</tr>
</tbody>
</table>

## Engineering principles

- **Three watermarks.** Each table tracks three revisions, with **C ≤ Q ≤ I**.

  | Watermark        | Guarantee through this revision                                                                   |
  | ---------------- | ------------------------------------------------------------------------------------------------- |
  | Ingested (I)     | Each batch is durable locally, visible in full to real-time queries and ready for acknowledgment. |
  | Indexed (Q)      | The published index covers every change.                                                          |
  | Checkpointed (C) | KivoDB has confirmed the remote checkpoint and installed it locally.                              |

- **Bounded resources and isolation.** KivoDB partitions host memory, local disk, and runtime thread pools across writes, reads, indexing, checkpoints, and maintenance. It bounds background concurrency and lowers background OS thread priority on Linux so foreground queries stay responsive. When ingestion outpaces indexing or checkpoints, KivoDB applies write backpressure to keep the backlog within the host's memory and disk budgets.
- **Snapshot consistency.** Each query pins one revision per table. `RealTime` queries read through I. `Indexed` queries read through Q, and callers that need read-your-writes on indexed data await queryability for a committed revision before querying. Both modes see whole batches and at most one live row per primary key.
- **Query cost.** Queries reuse the index through Q and cache sealed uncheckpointed tail blocks with on-demand dynamic attribute extraction. `RealTime` queries also resolve changes in (Q, I] for fresher results. Full primary-key equality lookups use the local `bbtree` directory. Scans prune irrelevant Vortex files, read only required columns, and reuse a byte-bounded memory and local-disk cache with boundary checksum verification.

## Benchmark

**Background compaction stayed enabled during warmup and all three rounds** on one AWS EC2 `m5.xlarge` (4 vCPUs, 16 GiB RAM, Amazon S3, `mimalloc`) at commit `4d9270a`. Both benchmarks sustained **12,000 write rows/s and 24 queries/s** in Round 3 as each table grew from 4.20M to 6.60M active rows, completing all 60,480 operations with zero errors, timeouts or unsent operations.

The table shows Round 3 end-to-end latency. Each benchmark runs 24 queries/s across seven SQL families and three visibility modes, and 100-row write batches. Each range shows the lowest and highest per-operation percentile.

| Operation | `device-rich` (`b5d1ed09`) p50 / p99 | `dynamic-focus-path` (`2fb80712`) p50 / p99 |
| --- | ---: | ---: |
| Query (`indexed` / `real_time`) | `6.8–50.8` / `25.3–177.2 ms` | `11.2–58.4` / `24.5–258.9 ms` (`24.5–66.1 ms` excl. `whole`) |
| Query (`wait_indexed`) | `7.5–52.1` / `28.5–177.4 ms` | `10.6–58.2` / `23.9–141.4 ms` (`23.9–62.4 ms` excl. `whole`) |
| Write `insert` (85%) | `6.5` / `17.9 ms` | `7.1` / `14.8 ms` |
| Write `update` (10%) | `5.0` / `25.1 ms` (static columns) | `5.6` / `15.2 ms` (`$.dense` path) |
| Write `correct` (3%) | `6.6` / `18.8 ms` | `7.2` / `15.6 ms` |
| Write `delete` (2%) | `4.6` / `22.3 ms` | `4.6` / `14.3 ms` |

- **`device-rich` (139 dynamic paths, static-column partial updates):** Round 3 host CPU averaged **51.2%** (peak **77.7%**), peak RSS was **6.99 GiB**, peak local disk was **879.3 MiB**, and **127 base Vortex files** remained after drain. See the [general benchmark report](docs/benchmark.md).
- **`dynamic-focus-path` (136 dynamic paths, single-path `$.dense` updates):** Round 3 host CPU averaged **47.4%** (peak **74.1%**), peak RSS was **8.97 GiB**, peak local disk was **977.1 MiB**, and **135 base Vortex files** remained after drain. See the [dynamic column benchmark report](docs/dynamic-column-benchmark.md).

## Build

Install Rust through rustup. Native dependencies also need a C compiler, a C++17 compiler and libclang. Run the following command from the repository root. Rustup selects the toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml).

```sh
cargo build --locked
```

## Testing

### Golden workload tests

Golden workload tests live in [src/golden/](src/golden/mod.rs) and verify writes, SQL queries, visibility watermarks, crash recovery, slow readers with GC, and cancellation with write backpressure against a reference model.

Run the full local golden workload suite:

```sh
cargo test --locked --lib golden:: -- --test-threads=4
```

Run only the slow-reader GC and cancellation/backpressure workload suite:

```sh
cargo test --locked --lib golden::workload:: -- --test-threads=1
```

To run a single seed instead of the default seed set (`17`, `101`, `65537`), set `KIVODB_GOLDEN_SEED`:

```sh
KIVODB_GOLDEN_SEED=17 cargo test --locked --lib golden:: -- --test-threads=4
```

On macOS, raise the open file descriptor limit first (`ulimit -n 8192`) if concurrent reopen tests hit the default descriptor limit. Golden workload runs write detailed reports to `tmp/golden-results/` (override with `KIVODB_GOLDEN_RESULT_DIR`).

### End-to-end (S3) tests

End-to-end tests require Docker with Compose v2 and run against a local SeaweedFS S3 fixture. See [test/e2e/README.md](test/e2e/README.md) for fixture details and proxy settings.

Run the isolated S3 and Catalog e2e suite (`analytics_checkpoint_s3` and `s3_catalog`). This target starts an ephemeral SeaweedFS container, runs the tests, and removes the container and volume on exit:

```sh
make e2e
```

To run individual S3 suites—including the ignored `golden::s3` workload test—against a persistent local fixture, start the fixture, run the selected commands, and clean up afterward:

```sh
make e2e-up
KIVODB_E2E_S3_ADDR=127.0.0.1:18334 cargo test --locked --lib analytics_checkpoint_s3 -- --ignored --test-threads=1
KIVODB_E2E_S3_ADDR=127.0.0.1:18334 cargo test --locked --test s3_catalog -- --ignored --test-threads=1
KIVODB_E2E_S3_ADDR=127.0.0.1:18334 cargo test --locked --lib golden::s3 -- --ignored --exact --test-threads=1
make e2e-clean
```

## Components

| Component                                                       | Role in KivoDB                                                                                 |
| --------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| [Apache DataFusion](https://datafusion.apache.org/)             | SQL planning and execution over the visible rows                                               |
| [Vortex](https://github.com/vortex-data/vortex)                 | Compressed columnar files in object storage; column projection and range skipping during scans |
| [bbtree](https://github.com/XiangpengHao/bbtree)                | Exact primary-key directory on local disk                                                      |
| [Apache Arrow](https://arrow.apache.org/)                       | Typed batches in memory; Variant encoding of Dynamic values                                    |
| [raft-engine](https://github.com/tikv/raft-engine)              | Local write-ahead log                                                                          |
| [foyer](https://github.com/foyer-rs/foyer)                      | Memory and local-disk cache for remote reads                                                   |
| [object_store](https://github.com/apache/arrow-rs-object-store) | S3-compatible object storage client                                                            |
| [Tokio](https://tokio.rs/)                                      | Asynchronous runtime for KivoDB's own executors                                                |

## Design and benchmarks

- [Architecture and product scope](docs/architecture.md)
- [Write path, WAL and checkpoints](docs/write-path.md)
- [Read path, pruning and caching](docs/read-path.md)
- [Benchmark results (`device-rich`)](docs/benchmark.md)
- [Dynamic column benchmark (`dynamic-focus-path`)](docs/dynamic-column-benchmark.md)

## License

KivoDB is licensed under the [Apache License, Version 2.0](LICENSE).
Third-party code retains its existing license notices.
