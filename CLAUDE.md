# CLAUDE.md

Guidance for Claude Code in this repository.

## Authority

AGENTS.md holds the shared contributor rules and is authoritative. It is
imported here:

@AGENTS.md

Its first section, "Primary principle: ASD-STE100", governs every answer,
analysis, review and document, in English and in Chinese. This file adds only
Claude Code working practice and repository facts. Where this file and
AGENTS.md seem to conflict, follow AGENTS.md and report the conflict.

Claude Code also loads CLAUDE.md files from parent directories of the checkout.
Such a file can describe an unrelated project. Apply only this repository's
architecture, crate names and commands here.

## How to run a task

These steps make long tasks resumable and their results checkable. A task is
complex when it spans several files, phases or sessions; AGENTS.md then requires
`tmp/<task-name>-progress.md`. `tmp/` is gitignored: the file survives sessions
on this machine but is not shared through git.

### 1. Fix the task contract before work starts

Write these fields at the top of the progress file (inline in the reply for a
small task):

- Task: the requested outcome and active constraints.
- Output: exact paths of the files or artifacts to deliver.
- Acceptance checks: commands, tests or measurements that decide completion.
- Sources: designs, task criteria, code and logs to read.
- Scope: files and directories that may change.
- Limit: when to stop if the checks do not pass (attempts, time, budget).

If a missing detail changes the result, ask one focused question. Otherwise
choose the simplest sufficient default and record it as a decision.

### 2. Establish a baseline before changing behavior

Run the acceptance checks once before editing, and keep the output. For
performance work, record the baseline measurement with the same evaluator that
will judge the change (see "Performance work"). A change is an improvement only
when the same evaluator shows it.

Before a long or costly run, validate the evaluator on a small case with a
known result. A defect found during a long run invalidates the run.

### 3. Work in bounded steps

1. Read the progress file and the referenced files. A recorded status is a
   claim: confirm it against the code, git and logs before relying on it.
2. Choose one bounded step inside the scope.
3. Make the change.
4. Run the checks that cover that change (build, fmt and focused tests at
   minimum; see AGENTS.md "Verification workflow").
5. Keep the change if it helps. Undo only your own failed edits; preserve
   other working-tree changes.
6. Record the outcome in the progress file, including failed attempts and why
   they failed.
7. Continue until the checks pass, a blocker appears, or the limit is reached.

Never weaken an acceptance check, skip a test, or widen a tolerance to obtain a
pass. Do not repeat a failed approach without a new reason. If two solutions
give comparable results, keep the simpler one.

### 4. Review before completion

Make a separate review pass over the whole change; do not review only the last
edit. Record one row per requirement:

| Requirement | Verdict (pass / fail / unresolved) | Evidence (path, command output) | Correction |

Each pass verdict cites an executable check. A row whose only evidence is
self-review stays unresolved. Fix failures, rerun the affected checks, and keep
unresolved rows visible. State whether a separate reviewer or a self-review
pass was used.

### 5. Hand off and deliver

After each meaningful stage, update the progress file with:

- Task and active constraints.
- Outputs: exact paths of the current saved files.
- Completed: finished stages and the checks that were actually run.
- Decisions: choices made and their evidence, including deviations from an
  approved plan.
- Open issues: failures, uncertainties and blockers.
- Next action: one concrete step to resume the work.

The final reply states what changed, which checks ran and passed, what remains
unresolved, and where the outputs are. If a limit or blocker stops the task,
report a partial status with the exact remaining work. Report measured numbers
only; do not infer savings or capabilities that were not observed.

## Side effects and recovery

- Ask before actions that publish, send, spend, or change shared state:
  commits, pushes, artifacts, external messages, dependency or toolchain changes,
  and deletion of files that you did not create.
- Commit only when asked. Stage only the files the request names (for example,
  "only files that affect compilation" means `src/` and build inputs, not docs
  or `tmp/`). Verify the staged tree alone before committing:
  `git stash push --keep-index --include-untracked`, build and test, then
  `git stash pop`.
- Before retrying an external write (S3, a remote API), check whether the first
  attempt already took effect. This mirrors the repository's unknown-outcome
  contract.
- Keep a recoverable version before a risky or large edit (a commit the user
  approved, or a scratch copy outside the repository).
- Remove temporary probes (`eprintln!`, debug prints, forced failures) before
  finishing, and confirm the file matches the intended state.

## Coding style

Use the project skill `kivodb-rust-style`
(`.agents/skills/kivodb-rust-style/`, linked from `.claude/skills/`) whenever
a task writes, reviews, or refactors Rust code. It applies the Google Rust Style
Guide with recorded deviations, and holds the concurrency rules for locks,
critical sections, bounded concurrency, and interleaving tests. The rules that
most often matter:

- Never read a poisoned mutex. Use `std::sync::Mutex` by default, also in async
  code; use `tokio::sync::Mutex` only for a stated reason.
- Keep I/O, `.await`, encoding, hashing, and large drops out of critical
  sections. Build new state outside the lock and swap it in.
- External data and fallible I/O return `Result`; never `unwrap` or `expect`
  them.
- No glob imports, no tuples for multi-field state, newtypes for identities.
- Migrate existing code one rule at a time with the skill's refactoring
  procedure. Do not mix style migration with behavior changes.

## Performance work

Use the project skill `kivodb-performance-design`
(`.agents/skills/kivodb-performance-design/`, linked from `.claude/skills/`).
It holds the design principles, the measurement method and a comparison script.
The rules that most often matter:

- Remove work before making the remaining work faster.
- Measure with counters (pages fetched, hashed bytes, PUTs, node constructions,
  retained bytes) next to times. Compare with an analytic model to separate
  structural cost from implementation waste.
- Do not edit sources while a measurement matrix runs: each case invokes cargo,
  which rebuilds changed sources and mixes code versions in one matrix.
- Keep baseline logs and scripts unchanged; write new runs under new names.
- Report regressions separately, with numbers and causes.

## Tests

- Before adding tests, remove or merge the tests that the change makes obsolete
  or duplicate. Prefer extending an existing test to adding a new one.
- Guard structural invariants (counts, ordering, identities), not wall time.
- When a test guards a fix, confirm it fails without the fix, then restore the fix.

## Design research

When a design cites research, prefer papers from the last five years together
with classic implementations (for example PostgreSQL and InnoDB source). Verify
each citation (authors, venue, year) before writing it down.

## Commands

The toolchain is pinned in `rust-toolchain.toml` (nightly). Always pass `--locked`.

```sh
cargo build --locked
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked                                  # unit tests; S3 e2e and opt-in profiles are #[ignore]d
cargo test --locked --lib write::                    # one module's tests (path filter)
cargo test --locked --lib <test_name> -- --exact     # one test
cargo bench --locked --bench wal_prepare             # WAL preparation profile (see test/bench/README.md)
F3_ROWS=10000000 cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture  # F3 directory profile
```

S3/Catalog acceptance tests (`test/e2e/s3_catalog.rs`) need Docker. They run
against a SeaweedFS fixture. Run `make e2e` when a change touches
`src/object_store/` or the upload path.

```sh
make e2e            # isolated fixture, runs the ignored Rust tests, then cleans up (logs in tmp/s3-e2e-*/)
make e2e-up         # persistent fixture on 127.0.0.1:18334; stop with make e2e-down / e2e-clean
KIVODB_E2E_S3_ADDR=127.0.0.1:18334 cargo test --locked --test s3_catalog -- --ignored --test-threads=1
```

## Crate layout facts that are not obvious

- There is one crate, not a workspace. The library is `kivodb`, rooted at
  `src/engine/lib.rs`. That file pulls in `src/catalog`, `src/common` and
  `src/object_store` with `#[path = "..."]`, so they resolve as `crate::catalog`
  and so on even though they sit outside `src/engine/`.
- `build.rs` lives at `src/engine/wal/build.rs`. It compiles
  `src/engine/wal/entry.proto` with `protobuf-codegen-pure` (protobuf 2.x) into
  `OUT_DIR`. Edit the `.proto` file, not generated code.
- The `kivodb` binary (`src/cmd/main.rs`) is still an empty `main`. All behavior
  is exercised through library tests.
- Unit tests live in sibling files such as `src/engine/write/*_tests.rs` and
  `src/engine/wal/*_tests.rs`, declared as `#[cfg(test)] mod` from the parent
  `mod.rs`. Some write-path code has `#[cfg(test)]` fault-injection hooks.
  `write/recovery_tests.rs` uses abrupt child-process exits to test restarts.
- Arrow crates are pinned exactly to `=59.3.0`, and Vortex to `=0.88.0`. Keep all
  Arrow crates on the same version.
- Configuration: `config/kivodb.toml` documents every key with its default.
  Priority is `KIVODB_*` env (nested with `__`, e.g. `KIVODB_S3__BUCKET`) > TOML >
  built-in defaults. Types, defaults and validation live in `src/common/config/`.

## Architecture (big picture)

KivoDB is an embedded, schema-first record store. The local WAL gives
durability. Uncheckpointed rows live in Arrow memory. Immutable Vortex
checkpoint files on S3 become authoritative through a remote manifest. SQL
reads (DataFusion) are not implemented; `Query`/`Exec` return `Unsupported`.

Three watermarks per table history drive the write path, with `C <= Q <= I`:

- **I (ingested)**: Put returns success after a durable WAL append and complete
  ingestion publication at I. `engine::write` (`worker.rs`, `input.rs`,
  `runs.rs`) owns submission, grouping, commit sequencing and the WAL hand-off.
- **Q (queryable)**: `write/indexing.rs` and `engine::index` build complete
  immutable index generations and publish them atomically. `ReadView`s pin
  state at Q.
- **C (checkpointed)**: `write/checkpointing.rs` builds local artifacts
  (`engine::checkpoint`, `engine::storage`). `write/publication.rs` performs the
  single CAS publication to S3 and local installation. WAL reclamation follows
  installed coverage.

`write/maintenance.rs` schedules index and checkpoint turns on a shared
scheduler. `write/backlog.rs` provides admission hysteresis.
`engine/admission.rs` handles rate limiting only.

Composition and lifecycle:

- `engine/database.rs` (`Database`) is the composition root: exclusive WAL lock,
  startup, Catalog recovery, writer handles and ordered `close()`.
- `catalog/` owns DDL: `spec.rs` compiles TableSpecs, `manager.rs` is the single
  bounded DDL owner, `persistence.rs` handles snapshot plus catalog CURRENT CAS,
  `contracts.rs` defines the lifecycle traits.
- `engine/lifecycle.rs` implements those traits: table preparation, activation
  barriers and `WriteTable` handles. `engine/retirement.rs` reclaims dropped
  tables from durable Catalog tombstones.
- `engine/wal/` is a self-contained synchronous WAL on `raft-engine` with
  bounded `WalExecutor` slots, ordered recovery from a checkpoint baseline, and
  per-history identities (`LogIdentity`).
- `object_store/` holds backend-neutral keys, versions, conditional writes,
  `VerifiedBytes`, and the S3 adapter. It owns no publication policy.

New analytics index format (index refactor, `src/engine/storage/analytics/`):

- `refs.rs` (ObjectRef, PackRef, PageRef, `ReferenceBound`), `schema.rs`
  (page schemas and identities), `bounds.rs` (`IpcBounds`, `PageShape` sizing),
  `preflight.rs` (digest check and shape admission before decoding).
- `page/` (`Page`, `VerifiedPage` with lazy materialization, typed column
  decoding), `tree/` (COW B+tree with batched apply, async `Scheduler`, node
  reservations, the opt-in F3 profile), `pack.rs` (level-grouped pack upload),
  `file_write.rs` (owned encoding and create-only upload).
- The format is not the production default. Production PK, page and descriptor
  readers are `Unavailable*` placeholders; tests use controlled fixtures
  (`analytics/fixtures.rs`, `StoredPages`).

## Documentation map

- `docs/` holds durable English designs. Start with `write-path-design.md`,
  then `put-ingestion.md`, `index-publication.md`, `checkpoint-design.md`,
  `catalog-authority.md` and `wal-log-design.md`. For the analytics index, read
  `index-persistence-format.md`, `index-tree-contract.md` and
  `index-structure-decision.md`. Status lines at the top of each doc state what
  is implemented and what is planned.
- `index-read-write-design.md` and `index-read-write-tasks.md` at the repository
  root are the current index/read-path refactor design and task list. Both are
  in Chinese, by user request.
- `compaction-design.md` and `compaction-tasks.md` at the repository root are
  the compaction redesign and its task list, in Chinese by user request.
- `.agents/skills/` holds reusable agent workflows: `kivodb-rust-style` (coding
  style and concurrency rules) and `kivodb-performance-design` (performance
  design and measurement). Link a skill from `.claude/skills/` so that Claude
  Code discovers it.
- `tmp/` holds task progress notes, verification reports, measurement logs and
  e2e logs. It is gitignored and is not durable design.
