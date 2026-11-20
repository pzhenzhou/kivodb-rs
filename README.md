# KivoDB

KivoDB is an embedded analytical database for Rust applications. A SQL query can aggregate recent writes and historical records in one snapshot. Cloud-native deployment is optional. The checkpoint store can use a self-hosted or cloud-hosted S3-compatible service. **KivoDB is under active development.**

Applications declare types for stable fields such as event IDs and timestamps. A Dynamic column holds business attributes that vary from record to record. For example, a team can add a campaign tag to new events, extract it as text in SQL and group by it without changing the table schema or rewriting older events.

KivoDB ingests records as atomic, ordered batches of upserts. An upsert inserts a row if its primary key is new and replaces the entire row if the key exists. If a key occurs twice in a batch, the later row wins.

## Design principles

**Acknowledge writes after local durability and ingestion.** Each table history tracks three watermarks over complete batches, with **C ≤ Q ≤ I**.

| Watermark | What it guarantees |
| --- | --- |
| Ingested (I) | The local write-ahead log (WAL) holds the batch and its result. The complete batch is available in memory. |
| Queryable (Q) | The index accounts for every change through this revision, including which older rows an update or delete hides. |
| Checkpointed (C) | The engine has confirmed the checkpoint in object storage and installed it locally. |

The writer acknowledges at I. Indexing and uploads proceed in the background. Recovery depends on the local disk until a remote checkpoint covers the write.

**Let the reader choose freshness.** A real-time query (the default) reads through I and resolves changes since Q in memory. An indexed query avoids that work by reading at Q. It can see a specific write once Q reaches that revision.

**Resolve updates before filtering.** If a correction moves an event from region A to B, a count for A must exclude the old row. A real-time scan may read extra primary-key columns to hide that row before SQL evaluates the filter.

## Performance under load

- **Prune before adding workers.** For a one-day query, the goal is to read the same remote bytes as older files accumulate outside its key range. Local statistics eliminate files before the scan fetches Bloom filters or projected columns. New cache entries start in a small queue so a one-pass scan displaces fewer hot segments.
- **Bound each query's share.** Queries share a memory pool and each has limits on memory and workers. A query waits for its initial memory grant. A large sort can trade latency for memory by spilling to disk. A full admission queue or exhausted spill budget returns a resource error.
- **Reserve capacity for indexing and checkpoints.** Advancing Q reduces the work each real-time query repeats. Advancing C lets the engine reclaim WAL space and memory. When uncheckpointed bytes reach a high threshold, new writes face backpressure until the backlog falls to a lower threshold. This limits burst throughput so maintenance can catch up.

Evaluate predictability under sustained ingestion. Measure 99th-percentile query latency alongside write throughput and checkpoint progress. Compare remote bytes read and bytes decoded for the same query as history grows. Report cold and warm caches separately.

## Build

Install Rust through rustup. Native dependencies also need a C compiler, a C++17 compiler and libclang. Run the following command from the repository root. Rustup selects the toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml).

```sh
cargo build --locked
```

## Core components

| Component | Role |
| --- | --- |
| raft-engine | Local write-ahead log on persistent disk |
| Apache Arrow and Vortex | Typed batches in memory and compressed columnar files in object storage |
| Apache DataFusion | SQL planning and execution over visible rows |
| bbtree and foyer | Exact primary-key lookup on local disk and caching of remote reads, respectively |
| Tokio | Asynchronous execution for queries, writes and maintenance |

## Design

- [Architecture and product scope](docs/architecture.md)
- [Write path, WAL and checkpoints](docs/write-path.md)
- [Read path, pruning and caching](docs/read-path.md)
