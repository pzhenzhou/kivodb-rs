# KivoDB Rust contributor guidance

## Working agreement

- Respond in Chinese when the request contains Chinese; otherwise use English. Preserve code identifiers and technical terms.
- Complete the requested outcome, including necessary fixes, checks, and documentation. Make routine implementation decisions without asking again. Ask only when a missing decision materially changes the result or an action needs authorization not already given.
- Use the simplest sufficient solution. Add abstractions, dependencies, and tests for concrete requirements. Preserve unrelated working-tree changes and avoid expanding the task.
- Read the relevant code and design before changing behavior. Batch independent reads and checks; serialize edits and dependent operations.
- Finish when the relevant completion conditions and checks pass. Report changes, checks actually performed, and remaining blockers. Do not describe planned capabilities as implemented.

## Project scope and reference implementation

KivoDB is a schema-first record store for structured records and events. Typed schemas define primary, partition, and sort keys and declared access paths. An ordered user timeline over a time window is a main workload.

This repository is the Rust implementation. The Go reference repository is `/Users/pangzhenzhou/workspace/golang/src/kivodb`. Consult its code and logical tests for existing behavior; do not modify it unless requested. The Rust repository currently starts with a minimal buildable skeleton.

Read [rust-refactor-plan.md](rust-refactor-plan.md) for migration scope and acceptance criteria. M1 reproduces existing functionality, errors, recovery, CLI, and configuration behavior; M2 separately adds DataFusion SQL reads. Go Query/Exec declarations do not establish implemented SQL behavior. Rust uses independent data directories and object prefixes and does not need byte compatibility with Go storage formats. The Go native module and C ABI are outside the Rust migration scope.

The source layout below reflects the user's newer decision and supersedes the plan's initial workspace layout. Do not introduce a multi-crate workspace merely to match the older plan.

## Source layout and module boundaries

`src/` contains directories only: no source files directly under `src/`. Keep these five top-level directories:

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

- Preserve one logical commit sequence per table/history. Preparation and artifact construction may run concurrently without changing commit order.
- Preserve `C <= Q <= I`. Put success requires durable WAL and complete ingestion publication at `I`; it does not wait for `Q` or `C`. `Q` publishes a complete indexed prefix. `C` requires confirmed remote checkpoint publication and local installation. Local WAL alone does not protect against permanent local-volume loss.
- Queries pin a coherent ReadView at `Q`. Data in `(Q, I]` cannot participate in candidates or hide base rows. Reads requiring a returned revision first await queryability.
- Resolve retries using the original operation identity, result, and completion barriers. Repeating Put is not inherently idempotent. Request cancellation does not revoke accepted work; uncertain completion remains distinguishable from rejection.
- Preserve batch atomicity, schema and key types, typed ordering, NULL and Dynamic missing/container distinctions, and complete results. Never reuse a history identity or compare revision tokens across histories. Keep memory and persisted row identities distinct.
- ReadViews pin schema, history, base, index roots, and tail data. Published roots remain immutable. Checkpoint installation, DROP, and Close must not reclaim state still held by readers.
- Checkpoint construction chooses PK winners before sorting and assigning final file ordinals. Preserve publication/install order and original publication identity across retries. WAL reclamation follows confirmed installed coverage and required consumer retention.
- Distinguish absence, unsupported capability, invalid input, resource exhaustion, corruption, conflict, and unknown outcomes with matchable errors. I/O or decoding errors must not become empty results or successful end-of-stream.
- Give logical retries one owner. Bound attempts and total duration, preserve pinned object identity, and audit transport retries around conditional writes.

## Rust conventions, ownership, and dependencies

- Use idiomatic Rust and the toolchain pinned in `rust-toolchain.toml`. Respect `rustfmt.toml`. Do not change global toolchain settings as part of ordinary implementation work.
- Document public APIs and non-obvious invariants, ownership, and failure semantics. Keep visibility narrow. Prefer `Result` and domain error enums over panic-based business outcomes; avoid unchecked `unwrap`/`expect` on external data or fallible I/O.
- Keep code comments focused on component purpose, design intent, and lasting contracts. Put milestone labels, implementation progress, and temporary development notes in task or progress documents.
- Prefer safe Rust. Any necessary unsafe code must document its safety obligations and receive focused verification.
- Use RAII for lock and resource lifetimes. Keep publication and cache critical sections short; do not hold their guards across I/O, await, quota acquisition, callbacks, or bulk reclamation. `Arc` does not make a multi-field publication atomic.
- Tokio is the selected async runtime. Do not create a runtime per request. Bound CPU and blocking work before scheduling it; keep fsync and long CPU work off async workers. Account for dependency-owned thread pools.
- Use bounded queues and explicit byte budgets where needed; queue slots are not memory limits. Accepted tasks retain their buffers, permits, and completion responsibility until actual completion. Dropping a Future or aborting a blocking task handle is not proof that work stopped.
- Explicit async close drains and joins owned work. Drop cannot perform an awaited shutdown. Arrow slices, child arrays, and shared buffers retain their resource leases until the last consumer releases them; avoid duplicate accounting of shared buffers.
- Add dependencies only for current, explained use. Follow the plan's selection criteria, then verify actual compatibility. Prefer upstream public APIs and minimal features; avoid incompatible Arrow/object-store types crossing boundaries.
- Commit `Cargo.lock`. After dependency changes, review its diff and use `cargo tree -d` and feature inspection when relevant. Do not copy Go dependencies, Go native version pins, or entire upstream dependency lists mechanically.

## Performance decisions

Apply these rules to affected paths; they do not require a performance project for every change.

- Reduce ranges, candidates, columns, files, and decoding before adding parallelism. Compare index access against scans including base/tail visibility and residual predicates.
- Transfer typed batches, selections, and resource leases. Measure necessary copies rather than assuming zero-copy.
- Account for CPU, I/O, memory, WAL, retained snapshots, and maintenance work across Tokio, DataFusion, and Vortex. Reserve capacity to finish accepted commits and advance checkpoints.
- Distinguish measured limits from goals. Existing rate limiting is not a hard tail-memory bound, and a DataFusion memory pool is not a process RSS limit.
- Support performance claims with a stated workload, environment, versions, cold/hot state, concurrency, and relevant latency, throughput, bytes, allocations, and amplification measurements. Include maintenance progress and slow consumers where relevant.

## Verification workflow

- For the minimal skeleton, verify `cargo build --locked` and `cargo fmt --check`; do not add trivial placeholder tests.
- For later code changes, run focused tests for affected behavior and the relevant build checks. Use `cargo test --locked` and `cargo clippy --locked --all-targets -- -D warnings` when the scope warrants them. Select feature combinations appropriate to the change rather than assuming all features should be enabled.
- Add meaningful tests for changed behavior, ownership boundaries, failure paths, and contracts. Use logical Go fixtures as references, not old-format golden bytes. Use deterministic clocks and fault injection for timing and persistence protocols where appropriate.
- Verify cancellation, accepted-work completion, snapshot retention, crash recovery, and unknown publication outcomes when those paths change. Rust ownership is not proof of protocol correctness; use Miri or model checking only where the affected unsafe or concurrent code warrants it.
- The Go repository's Make targets, build tags, race detector, and verification skill do not apply to this repository. Do not reference nonexistent Rust tooling as an available check.
- For prose-only changes, check references, terminology, and contract consistency. Run code checks only when executable examples or affected contracts require them. Report only checks actually run; fix relevant failures rather than masking them with retries or skips.

## Design references and documentation

All files under `docs/` must use English. This includes headings, tables, diagram labels, and code comments. This rule does not change the response language used in conversation.

Use [ASD-STE100](https://www.asd-ste100.org/) writing principles for these documents. Write short sentences with one main idea. Prefer active voice and name the responsible component. Use one instruction per sentence in procedures. Use the same technical term for the same concept. Define unfamiliar terms and abbreviations. Use simple, direct words and explicit conditions. Preserve API names, code identifiers, and exact technical meanings. Apply these principles as writing guidance; do not claim full STE compliance without checking the complete rules and controlled dictionary.

Consult the Go reference repository's `docs/write-path-design.md`, `docs/write-path-index-design.md`, `docs/catalog.md`, and `docs/dynamic-value-contract.md` for the corresponding business contracts. Its engineering skeleton includes historical descriptions and is not an implementation inventory. Current code and tests establish existing behavior; the Rust plan establishes intended migration scope. Surface conflicts rather than silently combining incompatible assumptions.

Keep durable Rust designs in `docs/`, task notes and verification reports in root `tmp/`, and reusable agent workflows in `.agents/skills/` when needed. Keep AGENTS.md focused on durable shared rules. Write clear conclusions with supporting evidence, distinguish proposals from measured results, and explain the trigger and consequence of correctness findings.

Do not update `rust-refactor-plan.md` merely because implementation work or checks succeeded. It is not a development progress log; edit it when the user requests a plan revision. For complex tasks, record development progress, completed checks, and remaining work in `tmp/<task-name>-progress.md`. Simple tasks do not require a progress file.
