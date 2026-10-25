# Tooling for the style rules

Tools enforce rules for every contributor and every agent, so prefer a tool
check to a written rule wherever one exists.

## rustfmt

`rustfmt.toml` already enforces import granularity (`Module`), import grouping
(`StdExternalCrate`), comment normalization and macro formatting. CI runs
`cargo fmt --check`.

Proposed addition: `hex_literal_case = "Lower"` ([style-rules.md](style-rules.md) §2).

## Lints already enforced

CI runs `cargo clippy --locked --all-targets -- -D warnings`. These default
lints therefore already fail the build:

| Lint | Rule |
|---|---|
| `clippy::borrowed_box`, `clippy::ptr_arg` | Flexible references (style-rules §4) |
| `clippy::should_implement_trait` | Standard traits instead of custom methods (style-rules §7) |
| `clippy::new_without_default` | `Default` with `new()` (style-rules §7) |
| `clippy::len_without_is_empty` | API sets together (style-rules §11) |
| `clippy::wrong_self_convention` | `as_`, `to_`, `into_` prefixes (style-rules §9) |
| `clippy::await_holding_lock` | No sync guard across `.await` (concurrency §1, §3 P2) |

## Lints to enable after migration

These lints are not in clippy's default set. Enabling one before the matching
migration fails CI on existing code. Enable each in `Cargo.toml` `[lints]`
after the refactoring procedure in SKILL.md removes the last violation of its
rule.

| Lint | Group | Rule |
|---|---|---|
| `clippy::wildcard_imports` | pedantic | No glob imports (style-rules §1). Allows `use super::*` in tests by default. |
| `clippy::fn_params_excessive_bools` | pedantic | Enum instead of `bool` (style-rules §4) |
| `clippy::large_futures` | pedantic | Futures too large to move cheaply (concurrency §3) |
| `clippy::undocumented_unsafe_blocks` | restriction | `// SAFETY:` comments (style-rules §11) |
| `clippy::unwrap_used` | restriction | `expect` over `unwrap` (style-rules §11). Allow in tests with `allow-unwrap-in-tests` in `clippy.toml`. |
| `clippy::significant_drop_tightening` | nursery | Release guards early (concurrency §2, §3 P3). Nursery lints can change; check results by hand. |
| `missing_docs` | rustc | Public API documentation (style-rules §10) |
| `non_exhaustive_omitted_patterns` | rustc, unstable | Matching `#[non_exhaustive]` enums (style-rules §11). Needs nightly. |

Check each lint's group against the pinned toolchain before enabling it.
Clippy moves lints between groups across releases.

No lint checks these rules. Reviews must check them:

- Do not read a poisoned mutex.
- Named fields instead of tuples.
- Newtypes for identities.
- No I/O or large work inside a critical section.
- Lock order and the documentation of what a lock protects.
- Concurrency tests that use `sleep` or wall time.
