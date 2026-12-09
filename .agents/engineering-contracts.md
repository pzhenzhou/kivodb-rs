# KivoDB engineering contracts

Status: binding project contracts, moved verbatim from `AGENTS.md` on
2026-10-31. `AGENTS.md` gives this file the same authority as itself. A
reference to an `AGENTS.md` contract in a skill or design means the matching
section here. Current code and tests establish implementation status.

Read this file before you change `src/`, `test/`, `Cargo.toml` or a design that
these contracts govern. A change to a contract is a design decision: propose
it with evidence before you implement it.

## Project scope

KivoDB is a schema-first analytical record store for structured records and events. Typed schemas define primary, partition, and sort keys and declared access paths. The main workload is filtering, grouping, and aggregation over user-declared keys and partition keys. A partition key can contain multiple user-selected fields. Recommend a time dimension where it fits the workload, but do not require one or infer time semantics from a field name.

Analysis with time-range filters is a priority workload. Queries without time filters must still return complete results. User timelines remain a supported scenario with explicit ordering, but do not drive the default physical layout. Public get-by-PK is optional and is not a high-QPS optimization target. Internal exact PK resolution remains necessary for upsert visibility even when public point reads are absent. Logical partition keys do not by themselves imply separate S3 directories or files.

Writes retain ordered batch upsert semantics and batch atomicity. An analytical workload, including an insert-heavy event stream, does not imply append-only semantics or permission to omit duplicate-PK handling. Support performance claims with measured workloads; this positioning does not establish an unmeasured latency or throughput guarantee.

Use the [architecture](../docs/architecture.md), [write path](../docs/write-path.md) and [read path](../docs/read-path.md) designs with the applicable task acceptance criteria.

Keep the single-crate source layout below. Do not introduce a multi-crate workspace to match historical designs.

## Design priorities

- Every change must satisfy correctness first. After a design satisfies correctness, prioritize performance and maintainability. When two options require a trade-off, choose the simpler option.
- Do not write excessive defensive code. Validate untrusted data at system boundaries (user input, remote objects, local storage I/O, and recovery). Inside internal paths, rely on established types and invariants instead of adding redundant checks or speculative fallbacks.
- Work within adopted frameworks (such as DataFusion, Arrow, Vortex, foyer, and Tokio) rather than around them. Use their standard extension interfaces, built-in algorithms, and resource hooks according to upstream invariants and best practices instead of duplicating parallel mechanisms outside the framework.

## Source layout and module boundaries

`src/` contains directories only: no source files directly under `src/`. Keep these five production top-level directories (plus the `#[cfg(test)]`-only `src/golden/` harness mounted from `src/engine/lib.rs`):

| Directory           | Responsibility                                                                                                                                                                                                                                        |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/engine/`       | Library entry, public engine API, component composition, runtime state, write path, WAL, memory, indexes, snapshots, manifests, checkpoints, maintenance, and later query execution. Split cohesive responsibilities into internal modules as needed. |
| `src/catalog/`      | Table specifications, DDL publication, receipts, catalog persistence, and DDL lifecycle coordination.                                                                                                                                                 |
| `src/cmd/`          | Binary entry, argument handling, command dispatch, output, and exit codes. Call the library for business operations.                                                                                                                                  |
| `src/common/`       | `log`, `metrics`, `config`, and explicitly scoped shared domain values such as identities and schema definitions. Do not turn it into a miscellaneous utility collection.                                                                             |
| `src/object_store/` | Backend-neutral object values, conditional writes, bounded object I/O, and concrete object-store adapters.                                                                                                                                            |

`Cargo.toml` explicitly sets the `kivodb` library entry to `src/engine/lib.rs` and binary entry to `src/cmd/main.rs`. The library root declares sibling modules using `#[path = "..."]`. Directories are responsibility boundaries, not separate crates or a requirement to expose every module publicly.

- Define behavioral traits at their consumers when they express a meaningful boundary. Composition constructs adapters and injects them; business logic must not construct concrete backends.
- Keep dependencies acyclic. Shared domain values must not depend on catalog management, engine runtime state, DataFusion, or S3 clients.
- Catalog owns the DDL publication protocol. Engine implements table runtime preparation, activation, and admission barriers through the lifecycle contract. Composition connects them and owns startup, recovery, and shutdown ordering.
- Keep commit, visibility, operation resolution, and maintenance policies with their business owners. Object I/O adapters do not own catalog CURRENT or checkpoint publication protocols. Vortex encoding and row-domain logic belong under engine storage responsibilities, not the generic object-store layer.
- Centralize configuration types, defaults, parsing, validation, and derived limits in `common::config`. Keep runtime handles and request parameters separate. Initialize logging and register metrics through composition; preserve existing event fields and metric meanings, units, and bounded labels.
- Prefer explicit inputs, immutable values, private mutable state, and narrow interfaces. Do not add forwarding traits or freeze a stable SDK without a concrete need.

## Correctness contracts

Rust owns catalog authority, commit history, versions, indexes, resources, and lifecycle. WAL preserves decided batches and original operation results for recovery; normal queries do not read it. Arrow memory holds uncheckpointed state. Immutable Vortex data and related artifacts become authoritative through a complete remote manifest. DataFusion executes over a fixed visible relation and does not own business durability.

JSON is permitted only for control metadata, such as CURRENT, manifest roots, schema definitions, and object descriptors. Persist data and index contents in binary formats. Never place records, index entries, deletion selections, Bloom payloads, or original operation-result records in JSON, including hex or string wrappers. The analytics format uses Vortex for data files. The [write path](../docs/write-path.md) defines index publication. The [read path](../docs/read-path.md) defines how queries use the exact directory and pruning statistics. Reuse library codecs. KivoDB owns identity, visibility, publication and resource protocols.

Do not implement general-purpose data structures (such as LRU or S3-FIFO caches, concurrent maps, intrusive lists, trees, or filters) from scratch when an existing dependency or vetted crate fits the contract. Reuse an existing crate in `Cargo.toml` first, or request approval to add a vetted crate. A custom implementation or source port requires prior written evidence showing why existing implementations fail a correctness contract or a measured resource or performance requirement. Otherwise evaluate attributable source adaptation and upstream algorithms and tests before implementing from scratch. Record the upstream revision, license, required changes, and maintenance responsibility. An encoding library alone does not provide tree algorithms, and a port still requires verification of the changed storage and ownership boundaries.

- Preserve one logical commit sequence per table/history. Preparation and artifact construction may run concurrently without changing commit order.
- Preserve `C <= Q <= I`. Put success requires durable WAL and complete ingestion publication at `I`; it does not wait for `Q` or `C`. `Q` publishes a complete indexed prefix. `C` requires confirmed remote checkpoint publication and local installation. Local WAL alone does not protect against permanent local-volume loss.
- Each query pins one coherent ReadView in one of two visibility modes. Indexed visibility pins the ReadView at `Q`: data in `(Q, I]` cannot participate in candidates or hide base rows, and reads requiring a returned revision first await queryability. Real-time visibility pins the ReadView at `Q` and the `(Q, I]` delta at `I` from the same publication capture. The query resolves the delta in memory without S3 access; the latest delta version of each primary key replaces all older base and tail rows with that key.
- Resolve retries using the original operation identity, result, and completion barriers. Repeating Put is not inherently idempotent. Request cancellation does not revoke accepted work; uncertain completion remains distinguishable from rejection.
- Preserve batch atomicity, schema and key types, typed ordering, NULL and Dynamic missing/container distinctions, and complete results. Never reuse a history identity or compare revision tokens across histories. Keep memory and persisted row identities distinct.
- ReadViews pin schema, history, base, index roots, and tail data. Published roots remain immutable. Checkpoint installation, DROP, and Close must not reclaim state still held by readers.
- Checkpoint construction chooses PK winners before sorting and assigning final file ordinals. Preserve publication/install order and original publication identity across retries. WAL reclamation follows confirmed installed coverage and required consumer retention.
- Distinguish absence, unsupported capability, invalid input, resource exhaustion, corruption, conflict, and unknown outcomes with matchable errors. I/O or decoding errors must not become empty results or successful end-of-stream.
- Give logical retries one owner. Bound attempts and total duration, preserve pinned object identity, and audit transport retries around conditional writes.

## Rust conventions, ownership, and dependencies

- Follow the Rust coding style in [`.agents/skills/kivodb-rust-style/SKILL.md`](skills/kivodb-rust-style/SKILL.md). Read it before you write, review, or refactor Rust code. The Google Rust Style Guide is the default; the skill records every deviation, the concurrency rules (correctness, readability, performance, testing), and the procedure to migrate existing code. The contracts in this file take precedence over the skill.
- Use idiomatic Rust and the toolchain pinned in `rust-toolchain.toml`. Respect `rustfmt.toml`. Do not change global toolchain settings as part of ordinary implementation work.
- Document public APIs and non-obvious invariants, ownership, and failure semantics. Keep visibility narrow. Prefer `Result` and domain error enums over panic-based business outcomes; never `unwrap` or `expect` external data or fallible I/O.
- Keep code comments focused on component purpose, design intent, and lasting contracts. Put milestone labels, implementation progress, and temporary development notes in task or progress documents.
- Prefer safe Rust. Any necessary unsafe code must document its safety obligations and receive focused verification.
- Use RAII for lock and resource lifetimes. Keep publication and cache critical sections short; do not hold their guards across I/O, await, quota acquisition, callbacks, or bulk reclamation. `Arc` does not make a multi-field publication atomic.
- Tokio is the selected async runtime. Do not create a runtime per request. Bound CPU and blocking work before scheduling it; keep fsync and long CPU work off async workers. Account for dependency-owned thread pools.
- Use bounded queues and explicit byte budgets where needed; queue slots are not memory limits. Accepted tasks retain their buffers, permits, and completion responsibility until actual completion. Dropping a Future or aborting a blocking task handle is not proof that work stopped.
- Explicit async close drains and joins owned work. Drop cannot perform an awaited shutdown. Arrow slices, child arrays, and shared buffers retain their resource leases until the last consumer releases them; avoid duplicate accounting of shared buffers.
- Add dependencies only for current, explained use. Follow the plan's selection criteria, then verify actual compatibility. Prefer upstream public APIs and minimal features; avoid incompatible Arrow/object-store types crossing boundaries.
- Commit `Cargo.lock`. After dependency changes, review its diff and use `cargo tree -d` and feature inspection when relevant. Do not copy entire upstream dependency lists mechanically.

## Performance decisions

Apply these rules to affected paths; they do not require a performance project for every change.

- Reduce ranges, candidates, columns, files, and decoding before adding parallelism. Compare index access against scans including base/tail visibility and residual predicates.
- Transfer typed batches, selections, and resource leases. Measure necessary copies rather than assuming zero-copy.
- Account for CPU, I/O, memory, WAL, retained snapshots, and maintenance work across Tokio, DataFusion, and Vortex. Reserve capacity to finish accepted commits and advance checkpoints.
- Distinguish measured limits from goals. Existing rate limiting is not a hard tail-memory bound, and a DataFusion memory pool is not a process RSS limit.
- Support performance claims with a stated workload, environment, versions, cold/hot state, concurrency, and relevant latency, throughput, bytes, allocations, and amplification measurements. Include maintenance progress and slow consumers where relevant.

