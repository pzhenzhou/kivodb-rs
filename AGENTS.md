# KivoDB Rust contributor guidance

## Primary principle: ASD-STE100

[ASD-STE100](https://www.asd-ste100.org/) is the primary principle for collaboration in this repository. Apply it to problem analysis, answers, reviews, and documents. Apply it to English text and to Chinese text. If another style rule conflicts with it, follow ASD-STE100. Do not change a code identifier or an exact technical meaning to follow it.

- Keep the answer inside the scope of the question. Do not add adjacent topics.
- Write short sentences. Put one main idea in each sentence.
- Use active voice. Name the component that does the action. In Chinese, write the subject of each sentence; do not omit it.
- Use one term for one concept. Define each term before you use it. Define unfamiliar abbreviations.
- Write one instruction in each procedure step.
- Use simple, direct words and explicit conditions.
- Keep API names, code identifiers, and technical terms exactly as they are.
- In problem analysis, state the trigger condition, the consequence, and the evidence for each finding. Keep facts, estimates, and proposals separate.

These are writing principles. Do not claim full STE compliance unless the complete rules and the controlled dictionary have been checked.

## Working agreement

- Answer in the language of the prose in the latest user message: Chinese prose gets a Chinese answer; anything else gets an English answer. Embedded identifiers, error text, pastes and bare commands carry no language signal. Keep code identifiers and technical terms in English in both languages.
- Complete the requested outcome, including necessary fixes, checks, and documentation. Make routine implementation decisions without asking again. Ask only when a missing decision materially changes the result or an action needs authorization not already given.
- Use the simplest sufficient solution. Add abstractions, dependencies, and tests for concrete requirements. Preserve unrelated working-tree changes and avoid expanding the task.
- Read the relevant code and design before changing behavior. Batch independent reads and checks; serialize edits and dependent operations.
- Finish when the relevant completion conditions and checks pass. Report changes, checks actually performed, and remaining blockers. Do not describe planned capabilities as implemented.
- After each task completes, remove its generated build outputs, test data, temporary fixtures, and other disposable files to release disk space. Keep test code, progress reports, and logs. Preserve source changes, required deliverables, and files that existed before the task. Record the cleanup result in the progress report. Apply this rule after each task, not only after a whole stage.

## Outcome-driven work

This section adds to "Working agreement". "Correctness contracts", "Performance decisions", and "Verification workflow" still apply; this section does not repeat them.

- State the outcome before the solution: the user-visible result, the constraints, and the acceptance check. When the outcome is measurable, state the target as a number.
- Treat a proposed implementation as a hypothesis unless the user or a contract requires it. When evidence shows a better path to the same outcome, propose it with that evidence. Do not change the outcome or widen the scope without agreement.
- Start from primary evidence: source code, a reproducible workload, profiles, traces, counters, and failure logs. Summaries and earlier progress notes are claims to confirm, not evidence.
- Test a stated cause against the evidence before fixing it. Use the methods of the relevant field, for example queueing analysis, contention profiling, memory accounting, or crash-recovery testing. Make the simplest change that removes the demonstrated cause, not a symptom.
- Make the outcome checkable before working toward it. The work needs an environment and data that can verify the result. If no executable check exists, build one first: a test, a counter, a reproduction, an evaluator, or a fixture. If a required environment is not available, report the check as not run.
- Judge results with executable checks. Self-review finds omissions; it does not prove correctness or performance.
- Match the check to the claim. Functional tests, performance tests, and longevity/stress tests are separate classes. A refactor gate needs functional tests and a basic performance comparison; longevity/stress tests run as a separate task.
- If the target is not reached, report the measured bottleneck, the attempts and their results, and the next experiment most likely to resolve it.

## Project scope

KivoDB is a schema-first analytical record store for structured records and events. Typed schemas define primary, partition, and sort keys and declared access paths. The main workload is filtering, grouping, and aggregation over user-declared keys and partition keys. A partition key can contain multiple user-selected fields. Recommend a time dimension where it fits the workload, but do not require one or infer time semantics from a field name.

Analysis with time-range filters is a priority workload. Queries without time filters must still return complete results. User timelines remain a supported scenario with explicit ordering, but do not drive the default physical layout. Public get-by-PK is optional and is not a high-QPS optimization target. Internal exact PK resolution remains necessary for upsert visibility even when public point reads are absent. Logical partition keys do not by themselves imply separate S3 directories or files.

Writes retain ordered batch upsert semantics and batch atomicity. An analytical workload, including an insert-heavy event stream, does not imply append-only semantics or permission to omit duplicate-PK handling. Support performance claims with measured workloads; this positioning does not establish an unmeasured latency or throughput guarantee.

The Rust repository is past the skeleton stage. The write path is implemented: Put admission, the per-history WAL on raft-engine, the I/Q/C watermarks, the in-memory index, full checkpoint publication to S3 through a CURRENT CAS, recovery, Catalog DDL, and DROP retirement. Unit tests, S3 e2e tests, and benchmarks cover it. These parts are not implemented: SQL reads (`Query` and `Exec` return `Unsupported`) and the CLI binary (`main` is empty). Treat the code and tests as the source of truth for current behavior.

Use the latest applicable designs and task acceptance criteria. For the index refactor, read [index-structure-decision.md](docs/index-structure-decision.md) first, then [index-read-write-design.md](index-read-write-design.md), [index-read-write-tasks.md](index-read-write-tasks.md), [index-persistence-format.md](docs/index-persistence-format.md), and [kivodb-rs-design-review-plan.md](kivodb-rs-design-review-plan.md). Current code and tests establish implementation status. The retired migration plan is not a reference or prerequisite.

Keep the single-crate source layout below. Do not introduce a multi-crate workspace to match historical designs.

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

JSON is permitted only for control metadata, such as CURRENT, manifest roots, schema definitions, and object descriptors. Persist data and index contents in binary formats. Never place records, index entries, deletion selections, Bloom payloads, or original operation-result records in JSON, including hex or string wrappers. The analytics format uses Vortex for data files; [index-structure-decision.md](docs/index-structure-decision.md) and [index-persistence-format.md](docs/index-persistence-format.md) define the index objects. Reuse library codecs; Kivo owns identity, visibility, publication, and resource protocols. This target contract does not describe existing codecs as migrated.

Prefer existing implementations of basic data structures. Reuse a crate when its contracts fit. Otherwise evaluate attributable source adaptation and upstream algorithms and tests before implementing from scratch. Record the upstream revision, license, required changes, and maintenance responsibility. An encoding library alone does not provide tree algorithms, and a port still requires verification of the changed storage and ownership boundaries.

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

- Follow the Rust coding style in [`.agents/skills/kivodb-rust-style/SKILL.md`](.agents/skills/kivodb-rust-style/SKILL.md). Read it before you write, review, or refactor Rust code. The Google Rust Style Guide is the default; the skill records every deviation, the concurrency rules (correctness, readability, performance, testing), and the procedure to migrate existing code. The contracts in this file take precedence over the skill.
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

## Verification workflow

- For every code change, verify `cargo build --locked` and `cargo fmt --check`. Do not add trivial placeholder tests.
- For code changes, run focused tests for affected behavior and the relevant build checks. Use `cargo test --locked` and `cargo clippy --locked --all-targets -- -D warnings` when the scope warrants them. Select feature combinations appropriate to the change rather than assuming all features should be enabled.
- Add meaningful tests for changed behavior, ownership boundaries, failure paths, and contracts. Use deterministic clocks and fault injection for timing and persistence protocols where appropriate.
- Verify cancellation, accepted-work completion, snapshot retention, crash recovery, and unknown publication outcomes when those paths change. Rust ownership is not proof of protocol correctness; use Miri or model checking only where the affected unsafe or concurrent code warrants it.
- Do not reference tooling that this repository does not provide as an available check.
- For prose-only changes, check references, terminology, and contract consistency. Run code checks only when executable examples or affected contracts require them. Report only checks actually run; fix relevant failures rather than masking them with retries or skips.

## Design references and documentation

All files under `docs/` must use English. This includes headings, tables, diagram labels, and code comments. This rule does not change the response language used in conversation.

Write these documents under the [primary ASD-STE100 principle](#primary-principle-asd-ste100).

Current code and tests establish existing behavior; the latest applicable designs and task criteria establish the target contract. Surface conflicts rather than silently combining incompatible assumptions.

Keep durable Rust designs in `docs/`, task notes and verification reports in root `tmp/`, and reusable agent workflows in `.agents/skills/` when needed. Keep AGENTS.md focused on durable shared rules. Write clear conclusions with supporting evidence, distinguish proposals from measured results, and explain the trigger and consequence of correctness findings.

Do not update design documents merely because implementation work or checks succeeded. Keep progress and verification evidence in task records. For complex tasks, record development progress, completed checks, and remaining work in `tmp/<task-name>-progress.md`. Simple tasks do not require a progress file.
