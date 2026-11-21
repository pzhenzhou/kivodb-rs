# KivoDB

KivoDB is an embedded analytical database for time-series and event data. It runs inside an application, for example on a smart device, and answers SQL queries over data that keeps arriving and changing.

**KivoDB is under active development.**

## The problem

Event data is not append-only. An event can arrive late, be corrected or be deleted. An application that analyzes this data needs three properties at the same time:

- **Correct results.** An aggregate counts each surviving record once. If a correction moves an event from region A to region B, a count for region A excludes the old version.
- **Fresh results.** A query can see a write as soon as the write is acknowledged.
- **Predictable latency.** Query latency stays stable while writes continue at a steady rate. It does not depend on how far background work has progressed.

Each pair of these properties has a simple solution. KivoDB is designed to provide all three together, on one device, within a fixed budget of threads, memory and disk.

## Product features

- **Updates and deletes by primary key.** Writes are atomic, ordered batches of upserts, partial updates or deletes. A batch becomes visible completely or not at all.
- **Freshness chosen per query.** A real-time query (the default) sees every acknowledged write. An indexed query uses precomputed visibility and sees a write after indexing covers it.
- **Business flexibility with Dynamic columns.** Business attributes change faster than schemas. The schema types the stable fields and the keys. A Dynamic column holds the attributes that vary by record, product version or customer. The application can add a new attribute at any time, with no schema change, no migration and no rewrite of older records, and then filter and group by it in SQL.
- **Embedded and self-contained.** KivoDB runs in the application process and owns its threads, memory and caches. The application sets a thread count and memory budgets in one configuration.
- **Durable and recoverable.** A write is acknowledged after the local write-ahead log (WAL) is durable. Checkpoints go to object storage in the background. After a crash, KivoDB restores the latest checkpoint and replays the WAL.

## Correctness principles

**Decide visibility before SQL.** KivoDB, not the SQL engine, decides which version of each record a query sees. It applies updates and deletes first. SQL then filters and aggregates only the visible rows. If SQL filtered first, a stale version could survive.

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

**Bound every resource.** Queues, memory, local disk, threads and retries each have a configured limit. When work reaches a limit, KivoDB slows it or rejects it with a resource error. Accepted work keeps its resources until it actually completes.

**Make query cost predictable.** The goal is that the work of a query depends on the query and the configuration, not on the write rate, indexing progress or history size. KivoDB removes work before it adds parallelism: it skips data that cannot match before it reads it. Indexing and checkpoints run on reserved threads, so background work keeps up without taking threads from queries. Measure predictability as 99th-percentile query latency under sustained writes.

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
