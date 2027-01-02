# Tooling for the style rules

Tools enforce rules for every contributor and every agent, so prefer a tool
check to a written rule wherever one exists.

Fix a new finding at its cause. For a justified local lint exception, prefer
`#[expect(lint, reason = "...")]` on the smallest applicable item when the
diagnostic is reliable. An unfulfilled expectation exposes a stale exception.
See [M-LINT-OVERRIDE-EXPECT](https://microsoft.github.io/rust-guidelines/guidelines/universal/#M-LINT-OVERRIDE-EXPECT).
The separate `deslop-please` review rules below still apply.

## rustfmt

`rustfmt.toml` enforces import granularity (`Module`), import grouping
(`StdExternalCrate`), comment normalization, macro formatting, and lowercase hex
literals (`hex_literal_case = "Lower"`, [style-rules.md](style-rules.md) §2). The [repository gates](../../../repository-guide.md#verification-gates) define when to check formatting and lints.

## Lints already enforced

The Clippy gate treats these diagnostics as errors.

| Lint | Rule |
|---|---|
| `clippy::borrowed_box`, `clippy::ptr_arg` | Flexible references (style-rules §4) |
| `clippy::should_implement_trait` | Standard traits instead of custom methods (style-rules §7) |
| `clippy::new_without_default` | `Default` with `new()` (style-rules §7) |
| `clippy::len_without_is_empty` | API sets together (style-rules §11) |
| `clippy::wrong_self_convention` | `as_`, `to_`, `into_` prefixes (style-rules §9) |
| `clippy::await_holding_lock` | No sync guard across `.await` (concurrency §1, §3 P2) |
| `clippy::fn_params_excessive_bools` | Enum instead of excessive `bool` parameters (style-rules §4; enabled in `Cargo.toml` `[lints.clippy]`) |
| `clippy::undocumented_unsafe_blocks` | `// SAFETY:` comments on every `unsafe` block (style-rules §11; enabled in `Cargo.toml` `[lints.clippy]`) |

## Lints to enable after migration

These lints are not enabled yet. Enabling one before the matching
migration fails the lint gate on existing code. Enable each in `Cargo.toml` `[lints]`
after the refactoring procedure in SKILL.md removes the last violation of its
rule.

| Lint | Group | Rule |
|---|---|---|
| `clippy::wildcard_imports` | pedantic | No glob imports (style-rules §1). Allows `use super::*` in tests by default. |
| `clippy::large_futures` | pedantic | Futures too large to move cheaply (concurrency §3) |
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

## deslop-please

`deslop-please` enforces architectural structure rules automatically. Run it
against the tracked baseline allowlist so ordinary changes introduce zero new
structural debt.

| Lint | Matching KivoDB rule |
|---|---|
| `module-cycle`, `tangle` | Acyclic dependencies (`engineering-contracts.md`) and distinct layer abstractions (`module-design.md` §1.1, §1.5) |
| `field-leak` | Private mutable state, narrow interfaces, and one owner per decision (`engineering-contracts.md`, `module-design.md` §1.1, §2.2) |
| `shallow-module` | Deep modules, no pass-through methods, distinct adjacent layers (`module-design.md` §1.4, §1.5) |
| `wide-directory` | Split modules by responsibility (`module-design.md` §1.8) |
| `long-file` | Keep each Rust file within about 1,000 lines (`style-rules.md` §1) |

Run it for every code change. Allowlist and remediation rules:

- Fix new diagnostics from first principles and draw a before/after structure
  diagram for the user. Never hide diagnostics with mechanical file or item
  moves.
- For `module-cycle` and `tangle`, ask: what is the intended layer of
  abstraction, and which module belongs at which layer? Change the
  dependencies to match the layers.
- For `field-leak` and `shallow-module`, ask: why do these fields or functions
  exist, and what are their patterns of use? Can a narrow interface hide them?
  Fix the leaks of one module together, not one leak at a time.
- Precedence is `AGENTS.md` / `.agents/engineering-contracts.md` >
  `module-design.md` semantic review > `deslop-please` heuristics.
- Some diagnostics on existing code reflect valid contracts or conventions
  (for example, public configuration fields in `common::config`, consumer
  adapter boundaries under `module-design.md` §1.4, or sibling `*_tests.rs`
  files under `repository-guide.md`). Add a new entry to `.agents/deslop-allow`
  only after explicit review stating why the boundary is intentional.
- Track existing architectural debt in `.agents/deslop-allow` and remove it in
  dedicated refactoring tasks using the migration procedure in `SKILL.md`.
  After removing debt, regenerate the file with
  `deslop-please --update-allow .agents/deslop-allow` and review the diff.

## `scripts/check-repo-invariants.py`

The invariant checker covers these rules.

- No `#![feature(...)]` attributes under `src/` or `test/` (style-rules §11).
- Exact version alignment across all `arrow-*` and `parquet-variant*` crates in `Cargo.toml`.
- Declared top-level `src/` layout with no loose `.rs` files and `#[cfg(test)]`-only `src/golden/`.
- Top-level architectural dependency redlines (`common` isolated from other layers, DataFusion, and S3 clients; `object_store` limited to `common`; `catalog` isolated from engine runtime layers; `storage` isolated from upper execution and directory layers).
- Shared imports in CLAUDE.md and GEMINI.md, single-line skill names and descriptions, and parity between `.agents/skills/`, `.claude/skills/` symlinks, and `AGENTS.md`.
- Valid local Markdown links and concrete repo paths in agent and design docs.
- No production `thread::spawn` and no unreviewed `catch_unwind` under `src/` (concurrency §1, style-rules §11).
