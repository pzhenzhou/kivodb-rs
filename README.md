# KivoDB

KivoDB is an embedded analytical database for time-series and event data. It runs inside an application, for example on a smart device, and answers SQL queries over data that keeps arriving and changing.

**KivoDB is under active development.**

## Why KivoDB

KivoDB targets one workload. An application writes records continuously and analyzes them with SQL at the same time. The writes are not append-only: records arrive as inserts, upserts, partial updates and deletes by primary key. Queries filter by time range and key, and group by fields such as account, region or a business attribute. The host gives KivoDB a fixed budget of threads, memory and local disk.

In this workload, query cost usually drifts. Updates and deletes leave old versions that a query must resolve. This backlog grows with the write rate and shrinks only when background work catches up. The background work also competes with queries for the same CPU and memory. Query latency then depends on how far background work has progressed, not on the query.

KivoDB has the opposite goal: **while writes continue, query cost stays stable and predictable within a fixed resource budget.** The cost of a query depends on the query, the data it must read and the configuration. It does not depend on the write rate, the indexing backlog or the length of the history. This goal is the base of the KivoDB design.

### How KivoDB keeps query cost bounded

- **One budget, set in advance.** One configuration sets the thread count and the memory and disk budgets. KivoDB puts reads, writes, indexing, checkpoints and maintenance on separate worker groups. Reads receive 75% of the workers by default. A query reserves its memory before it starts. Work that does not fit its budget returns a resource error and does not grow without limit.
- **Background work has its own capacity.** Indexing and checkpoints have reserved workers and memory. They publish visibility and move recent rows into columnar files without taking capacity from queries. If writes outpace this work, KivoDB rejects new writes with a resource error, or delays them when write backpressure is enabled. Queries do not absorb the backlog.
- **A query resolves only what is not yet indexed.** The index records the live version of each key. A real-time query (the default) sees every acknowledged write and resolves only the recent interval that the index does not cover yet. An indexed query skips that interval and uses the precomputed visibility. The caller chooses freshness or lower cost for each query.
- **Skip data before reading it.** A scan prunes files by key range, zone maps and optional Bloom filters, then reads only the required columns. A predicate on the complete primary key uses an exact key directory on local disk instead of a scan. A byte-bounded cache keeps recently read data.

### Data model

- **Mutations by primary key.** A write is an atomic, ordered batch of upserts, partial updates or deletes. A batch becomes visible completely or not at all.
- **Typed keys, flexible attributes.** The schema types the keys and the stable columns. A Dynamic column holds attributes that change by record, product version or customer. The application adds an attribute at any time, with no schema change and no rewrite of older records, and SQL filters and groups by it. Checkpoint files store frequent attribute paths as typed columns, so a query on one attribute reads that column alone.

Durability and crash recovery are basic requirements of a database, not features. The [correctness principles](#correctness-principles) state what each acknowledgment guarantees.

## Correctness principles

Correct results are a requirement, not a feature. An aggregate counts each surviving record once. These principles keep that true while writes continue.

**Decide visibility before SQL.** KivoDB, not the SQL engine, decides which version of each record a query sees. It applies updates and deletes first. SQL then filters and aggregates only the visible rows. If a correction moves an event from region A to region B, a count for region A excludes the old version. If SQL filtered first, that stale row could survive.

**Claim only what is confirmed.** Each table tracks three watermarks, with **C ≤ Q ≤ I**:

| Watermark | Guarantee |
| --- | --- |
| Ingested (I) | The local WAL holds the batch. The write is acknowledged. |
| Queryable (Q) | The index accounts for every change through this revision. |
| Checkpointed (C) | Object storage holds a confirmed checkpoint. |

A write does not wait for indexing or object storage. Each guarantee names the watermark that confirms it. Until C covers a write, recovery depends on the local disk.

**Keep failures distinguishable.** Absence, invalid input, resource exhaustion, corruption and an unknown outcome are separate errors. A failed read never becomes an empty result or an early successful end of a result stream. After a lost response, the caller resolves the original write by its operation ID instead of writing again.

**Publish immutable state.** A checkpoint becomes current only as a complete set of files. Each query pins one snapshot. A new checkpoint never changes what a running query reads.

## Engineering principles

**Bound every resource.** Queues, memory, local disk, threads and retries each have a configured limit. Accepted work keeps its resources until it actually completes, also after the caller cancels it.

**Remove work before adding parallelism.** Make the remaining work smaller before making it faster. Support each predictability claim with a measurement: 99th-percentile query latency under sustained writes.

**Give each decision one owner.** The catalog decides which table a name denotes. One commit sequence per table decides which write wins. The published manifest decides which files form a checkpoint. KivoDB decides which rows SQL can observe. Shared ownership produces races and duplicate retries.

**Reuse proven implementations.** KivoDB uses established components for SQL execution, the file format, the WAL, the cache and the primary-key directory (see [Components](#components)). KivoDB itself owns the identity, visibility, publication and resource protocols.

## Status

- KivoDB is a Rust library. The `kivodb` binary is a placeholder.
- Checkpoints require an S3-compatible object store, self-hosted or cloud-hosted. Local-only storage is planned.
- Compaction, Bloom filters and write backpressure are implemented and are off by default.

## Build

Install Rust through rustup. Native dependencies also need a C compiler, a C++17 compiler and libclang. Run the following command from the repository root. Rustup selects the toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml).

```sh
cargo build --locked
```

## Components

| Component | Role in KivoDB |
| --- | --- |
| [Apache DataFusion](https://datafusion.apache.org/) | SQL planning and execution over the visible rows |
| [Vortex](https://github.com/vortex-data/vortex) | Compressed columnar files in object storage; column projection and range skipping during scans |
| [bbtree](https://github.com/XiangpengHao/bbtree) | Exact primary-key directory on local disk |
| [Apache Arrow](https://arrow.apache.org/) | Typed batches in memory; Variant encoding of Dynamic values |
| [raft-engine](https://github.com/tikv/raft-engine) | Local write-ahead log |
| [foyer](https://github.com/foyer-rs/foyer) | Memory and local-disk cache for remote reads |
| [object_store](https://github.com/apache/arrow-rs-object-store) | S3-compatible object storage client |
| [Tokio](https://tokio.rs/) | Asynchronous runtime for KivoDB's own executors |

## Design

- [Architecture and product scope](docs/architecture.md)
- [Write path, WAL and checkpoints](docs/write-path.md)
- [Read path, pruning and caching](docs/read-path.md)
