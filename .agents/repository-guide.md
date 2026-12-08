# KivoDB repository guide

Use the code, tests and build configuration to check current repository facts.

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
deslop-please --allow .agents/deslop-allow          # structure check; rules in the kivodb-rust-style tooling reference
python3 scripts/check-repo-invariants.py            # deterministic layout, version, skill-parity, doc-link, and guard checks
```

Select the Cargo feature combinations that the change affects. Do not assume
that every feature must be enabled.

S3/Catalog acceptance tests (`test/e2e/s3_catalog.rs`) need Docker. They run
against a SeaweedFS fixture. Run `make e2e` when a change touches
`src/object_store/` or the upload path.

```sh
make e2e            # isolated fixture, runs the ignored Rust tests, then cleans up (logs in tmp/s3-e2e/s3-e2e-*/)
make e2e-up         # persistent fixture on 127.0.0.1:18334; stop with make e2e-down / e2e-clean
KIVODB_E2E_S3_ADDR=127.0.0.1:18334 cargo test --locked --test s3_catalog -- --ignored --test-threads=1
```

## Crate layout facts that are not obvious

- There is one crate, not a workspace. The library is `kivodb`, rooted at
  `src/engine/lib.rs`. That file pulls in `src/catalog`, `src/common`, and
  `src/object_store` (plus the `#[cfg(test)]`-only `src/golden` harness) with
  `#[path = "..."]`, so they resolve as `crate::catalog` and so on even though
  they sit outside `src/engine/`.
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

## Documentation map

- [Product overview](../README.md) introduces KivoDB and its core dependencies.
- [Architecture](../docs/architecture.md) defines product scope, authority, watermarks and resource ownership.
- [Write path](../docs/write-path.md) covers ordered mutations, WAL, indexing, checkpoint publication and recovery.
- [Read path](../docs/read-path.md) covers snapshot visibility, pruning, exact key lookup and caching.
- `.agents/skills/` holds reusable agent workflows (see the authoritative skill
  table in [AGENTS.md](../AGENTS.md)). Link each skill from `.claude/skills/`
  so that Claude Code discovers it (`scripts/check-repo-invariants.py` verifies
  parity).
- `tmp/` holds task progress notes, verification reports, measurement logs and
  e2e logs. It is gitignored and is not durable design.
