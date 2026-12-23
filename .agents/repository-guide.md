# KivoDB repository guide

Use the code, tests and build configuration to check current repository facts.

## Verification gates

Apply every matching row. The pinned nightly toolchain is in `rust-toolchain.toml`.

Keep all Cargo builds in the repository root `target/` directory so dependency artifacts stay incremental. Never set an empty `CARGO_TARGET_DIR`, run `cargo clean`, or rebuild dependencies from scratch without explicit user authorization. When pairing two revisions, copy any already-built matching binary before compiling another revision, and reuse existing matching binaries instead of rebuilding.

Use `--locked` for Cargo commands that resolve dependencies.

| Change | Required checks |
| --- | --- |
| Any code or prose | `python3 scripts/check-repo-invariants.py`. Check terminology and consistency with the contracts for prose. |
| Any code | `cargo build --locked`, `cargo fmt --check`, `deslop-please --allow .agents/deslop-allow`, and focused tests for affected behavior, contracts, and failure paths. Fix new findings at their cause. Never move code mechanically to hide them. |
| Rust edits, broad code changes, or final performance campaigns | `cargo clippy --locked --all-targets -- -D warnings`. Run `cargo test --locked` for broad changes, affected shared behavior, and final campaigns. |
| Refactoring | Compare functional tests and basic performance against the baseline. |
| Object store or uploads | `make e2e` with Docker and the isolated SeaweedFS fixture. |
| Agent rule checker | `python3 -B -m unittest discover -s scripts/tests` |
| Benchmark ledger | `python3 -B .agents/skills/kivodb-perf-iterate/scripts/test_bench_ledger.py`. Use Python 3.11+ for Cargo manifest checks. |

Select affected Cargo features. Functional, performance, and stress or longevity
tests support separate claims. Run the applicable performance skill gates.
Report unavailable checks explicitly. The normal test suite excludes ignored
S3 tests and opt-in profiles.

## Focused commands

```sh
cargo test --locked --lib write::
cargo test --locked --lib <test_name> -- --exact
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
  Recovery tests under `src/engine/write/test_suites/recovery/` use abrupt child-process exits to test restarts.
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
- Use the [measurement guide](skills/kivodb-performance-design/references/measurement.md) for benchmark commands.
- `.agents/skills/` holds reusable agent workflows (see the authoritative skill
  table in [AGENTS.md](../AGENTS.md)). Link each skill from `.claude/skills/`
  so that Claude Code discovers it (`scripts/check-repo-invariants.py` verifies
  parity).
- `tmp/` holds task progress notes, verification reports, measurement logs and
  e2e logs. It is gitignored and is not durable design.
