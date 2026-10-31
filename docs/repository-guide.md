# KivoDB repository guide

Status: repository facts and commands, moved verbatim from `CLAUDE.md` on
2026-10-31. The code, `Cargo.toml`, `Makefile` and the status lines of each
design establish current facts; update this guide when they change.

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
- `Cargo.toml` pins the Arrow crates and Vortex to exact versions. Keep all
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

`docs/index-structure-decision.md` records the analytics index structure, and
its status line states what is implemented. The code under
`src/engine/storage/analytics/` establishes current behavior.

## Documentation map

- `docs/` holds durable English designs. Start with `write-path-design.md`,
  then `put-ingestion.md`, `index-publication.md`, `checkpoint-design.md`,
  `catalog-authority.md` and `wal-log-design.md`. For the analytics index, read
  `index-persistence-format.md`, `index-tree-contract.md` and
  `index-structure-decision.md`. Status lines at the top of each doc state what
  is implemented and what is planned.
- `index-read-write-design.md` and `index-read-write-tasks.md` at the repository
  root hold the index/read-path refactor design and task list, in Chinese by
  user request. Check their status lines against
  `docs/index-structure-decision.md` before you rely on them.
- `compaction-design.md` and `compaction-tasks.md` at the repository root are
  the compaction redesign and its task list, in Chinese by user request.
- `.agents/skills/` holds reusable agent workflows: `kivodb-rust-style` (coding
  style and concurrency rules) and `kivodb-performance-design` (performance
  design and measurement). Link a skill from `.claude/skills/` so that Claude
  Code discovers it.
- `tmp/` holds task progress notes, verification reports, measurement logs and
  e2e logs. It is gitignored and is not durable design.
