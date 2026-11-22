# KivoDB

KivoDB is an embedded analytical database for time-series and event data. It runs inside an application, for example on a smart device, and answers SQL queries over data that keeps arriving and changing.

**KivoDB is under active development.**

## Why KivoDB

KivoDB is well suited to applications that continuously update records and analyze them with SQL at the same time. The writes are not append-only: records arrive as inserts, upserts, partial updates and deletes by primary key. Queries filter by time range and key, and group by fields such as account, region or a business attribute. The host gives KivoDB a fixed budget of threads, memory and local disk.

In this workload, query cost usually drifts. Updates and deletes leave old versions that a query must resolve. This backlog grows with the write rate and shrinks only when background work catches up. The background work also competes with queries for the same CPU and memory. Query latency then depends on how far background work has progressed, not on the query.

KivoDB has the opposite goal: **while writes continue, query cost stays stable and predictable within a fixed resource budget.** The cost of a query depends on the query, the data it must read and the configuration. It does not depend on the write rate, the indexing backlog or the length of the history. This goal is the base of the KivoDB design.

### Data model

- **Mutations by primary key.** A write is an atomic, ordered batch of upserts, partial updates or deletes. A batch becomes visible completely or not at all.
- **Typed keys, flexible attributes.** The schema types the keys and the stable columns. A Dynamic column holds attributes that change by record, product version or customer. The application adds an attribute at any time, with no schema change and no rewrite of older records, and SQL filters and groups by it. Checkpoint files store frequent attribute paths as typed columns, so a query on one attribute reads that column alone.

## Engineering principles

- **Three watermarks.** Each table tracks three revisions, with **C ≤ Q ≤ I**.

  | Watermark | Guarantee through this revision |
  | --- | --- |
  | Ingested (I) | Each batch is durable locally, visible in full to real-time queries and ready for acknowledgment. |
  | Indexed (Q) | The published index covers every change. |
  | Checkpointed (C) | KivoDB has confirmed the remote checkpoint and installed it locally. |

- **Bounded resources.** KivoDB reserves CPU and memory for indexing and checkpoints. When ingestion outpaces them, KivoDB limits new writes to keep the backlog within the host's memory and disk budgets.
- **Snapshot consistency.** Each query pins one revision per table. Real-time queries read through I. Indexed queries read through Q. Both see whole batches and at most one live row per primary key.
- **Query cost.** Queries reuse the index through Q. Real-time queries also resolve changes in (Q, I] for fresher results. Full primary-key lookups use a local directory. Scans skip irrelevant files and read only the required columns. A byte-bounded cache reduces repeated reads.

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
