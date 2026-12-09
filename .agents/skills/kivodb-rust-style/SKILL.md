---
name: kivodb-rust-style
description: Rust coding style for kivodb-rs, based on the Google Rust Style Guide with recorded deviations, plus concurrency rules for correctness, readability and performance, and concurrency testing rules. Use this skill whenever a kivodb-rs task writes, modifies, reviews or refactors Rust code — including module and interface design (module depth, information hiding, pass-through methods, configuration keys, one concept one entity, duplicated or derived state, several fields that encode one state), module layout and imports, error handling and panics, unwrap/expect, newtypes and tuples, traits and generics versus dyn, naming, doc comments, unsafe, Mutex/RwLock/atomics, tokio::sync versus std::sync, lock scope and ordering, spawn_blocking, semaphores and bounded concurrency, select!/timeout cancellation safety, async tests, interleaving and race tests — and whenever someone asks whether code follows the project style or how to migrate existing code to it, even if they do not say "style".
---

# KivoDB Rust style

This skill defines how Rust code in kivodb-rs is written and reviewed. The
[Google Rust Style Guide](https://google.github.io/styleguide/rustguide.html)
is the default. This skill lists its rules and records every place where
KivoDB deviates. Where this skill says nothing, follow the Google guide.

The skill defines rules. It does not state whether existing code conforms.
Migration of existing code is separate work; use the refactoring procedure
below.

## Precedence

Apply rules in this order when they conflict:

1. AGENTS.md and `.agents/engineering-contracts.md`: the project structure
   contract and the correctness contracts.
2. The Google Rust Style Guide, with the deviations in
   [references/deviations.md](references/deviations.md).
3. The [Rust Style Guide](https://doc.rust-lang.org/style-guide/) and the
   [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/).

Module and interface design (what a module hides, how wide its interface is,
where a boundary goes) is a level that the Google guide does not cover.
[references/module-design.md](references/module-design.md) sets those rules.
It adapts *A Philosophy of Software Design*; AGENTS.md takes precedence over
the book, and the file records each adaptation.

For automated structural diagnostics from `deslop-please`, apply this
precedence: `AGENTS.md` / `.agents/engineering-contracts.md` > semantic review
under [references/module-design.md](references/module-design.md) >
`deslop-please` heuristics. Do not break a required architectural boundary or
config contract to silence a heuristic warning; record reviewed exceptions in
`.agents/deslop-allow` (see [references/tooling.md](references/tooling.md)).

A deviation from Google needs one of three reasons: AGENTS.md requires it, the
Google rule is specific to Chromium, Android or Fuchsia, or an exception in the
Google guide itself covers the case. Record each new deviation in
`references/deviations.md` and get it reviewed.

Google separates library code from application code. KivoDB is one crate and
uses visibility to decide:

| Code | Class | API design rules |
|---|---|---|
| `pub` API of the `kivodb` library (`Database`, `WriteTable`, `EngineError`, config types) | Library code | Binding |
| `pub(crate)` and narrower | Application code | Strong recommendation. Prefer simple, direct code over speculative reuse. |

## Reference files

Read the file for the area you change. Read all of them for a full review.

| File | Contents |
|---|---|
| [references/style-rules.md](references/style-rules.md) | Organization and imports, formatting, ownership, function signatures, error reporting, types, traits, macros, naming, documentation, other language features, implementation details, general tests. |
| [references/module-design.md](references/module-design.md) | Module and interface design: one owner per design decision, decomposition by knowledge, interface items with callers, pass-through methods, layer abstractions, configuration, generality, error cases by semantics; one concept, one entity (state, derived values, enums, constants, names); and a review procedure. |
| [references/concurrency.md](references/concurrency.md) | Lock choice and poison handling, readable lock code, concurrency performance principles, concurrency testing principles, cancellation safety. |
| [references/deviations.md](references/deviations.md) | Every deviation from Google, the rules that do not apply, and the rules that look like deviations but are Google exceptions. |
| [references/tooling.md](references/tooling.md) | rustfmt settings and the clippy and rustc lints that check these rules. |

## Core checklist

These rules are the ones that tools do not check and that reviews most often
miss. Each line points to the full rule.

1. No glob imports except `use super::*` in inline modules, `use Enum::*` in a
   function that handles one enum, and `pub use submodule::*` in a non-leaf
   module. (style-rules §1)
2. Import types and use them without a path. Call functions from other modules
   as `module::function()`. Do not write multi-level paths in function bodies.
   (style-rules §1)
3. Use named fields when a struct, a value in a `Mutex`, or a return value has
   two or more fields with different meanings. (style-rules §6)
4. Use a newtype for identities and positions that are easy to mix up:
   revision, generation, ordinal, file ID, history identity, publication ID.
   (style-rules §6)
5. Use an enum instead of a `bool` parameter when the meaning at the call site
   is not obvious. (style-rules §4)
6. External data, object-store content and fallible I/O always return
   `Result`. Never `unwrap` or `expect` them. A `panic!` means an internal bug
   that external input cannot trigger. (style-rules §5)
7. In non-test code, use `expect("reason")` instead of `unwrap()` for an
   internal invariant. (style-rules §11)
8. Never read the content of a poisoned mutex. The component enters the
   failed state and returns an error. (concurrency §1)
9. Use `std::sync::Mutex` by default, also in async code. Use
   `tokio::sync::Mutex` only for a stated reason. (concurrency §1)
10. A critical section only reads and writes the protected state. No I/O,
    `.await`, encoding, hashing, sorting, data-sized allocation, callbacks,
    quota acquisition or large drops inside it. (concurrency §3)
11. Build new state outside the lock and swap it in. Move old values out and
    drop them after the guard is released. (concurrency §3)
12. Mark RAII resource types `#[must_use]`: lease, permit, pin, loan, ticket,
    guard. (style-rules §10)
13. Use `catch_unwind` only as defense in depth. No correctness, resource
    release or cleanup can depend on it. (style-rules §11)
14. Concurrency tests force interleavings with barriers or hooks and control
    time with Tokio's paused clock. They never use `sleep` to order events and
    never assert wall time. (concurrency §4)
15. Avoid abbreviations. Variables that live longer than a few lines do not
    get single-letter names. (style-rules §9)
16. Keep each Rust source file within about 1,000 lines. A small excess is
    acceptable; a substantial excess requires splitting the file by
    responsibility. (style-rules §1)
17. Every future in `select!` or under `timeout` is cancellation safe, or the
    work it starts has an owner that finishes it after the caller stops
    waiting. (concurrency §5)
18. Each design decision (a byte layout, an encoding, an ordering rule) is
    known by one module. If two modules must change together when it changes,
    the decision has leaked. (module-design §1.1)
19. Each new interface item (method, parameter, configuration key) has a
    current caller that needs it. (module-design §1.3)
20. No pass-through methods: a method adds an abstraction or it is removed.
    (module-design §1.4)
21. One meaning has one representation: no two flags, enum variants, result
    channels (`Ok` and `Err`) or "empty" values mean the same thing, and one
    state is one enum, not several fields. State is not mirrored by a second
    component, and a constant is defined once, also for tests.
    (module-design §2)
22. No hand-rolled general-purpose data structures (such as LRU caches) or
    custom logic that duplicates an adopted framework's native traits,
    optimizer rules, or kernels without recorded proof of necessity.
    (`.agents/engineering-contracts.md`)

## When you write or modify code

1. Read the reference file for the area you change.
2. Write the code to the rules. When a rule and the surrounding code disagree,
   follow the rule in new code. Do not reformat unrelated existing code in the
   same change.
3. Run `cargo fmt --check`, `cargo build --locked`,
   `cargo clippy --locked --all-targets -- -D warnings`, and
   `deslop-please --allow .agents/deslop-allow`.
4. Before you finish, check the changed lines against the core checklist.

## When you review code

Check the change against the core checklist first, then against the reference
files for the areas it touches. Report each finding with:

- The file and line.
- The rule, with its reference file and section.
- What a reader or maintainer loses, or the correctness or performance
  consequence.
- The corrected form.

Separate findings in changed lines from findings in surrounding unchanged code.
Report the second group as migration candidates, not as defects of the change.

## When you refactor existing code to this style

Migration changes structure, not behavior. Follow these steps:

1. Choose one rule. Do not mix rules in one change. Examples: replace glob
   imports in one module; replace one tuple mutex with a named struct; replace
   poison recovery in one component.
2. Write the task contract in the task progress file that AGENTS.md requires
   for complex tasks: the rule, the files in scope, the acceptance checks.
3. Record the baseline: run the focused tests for the files in scope and keep
   the output.
4. Make the change. Keep visible behavior, error categories, log fields and
   metric meanings unchanged.
5. A rule that changes failure semantics needs its own review and tests. Poison
   handling is the main case: it changes "continue with recovered state" into
   "component failed". Add a test that injects a panic in the critical section
   and checks the failed state. Confirm the test fails before the change.
6. Run the same focused tests, `cargo fmt --check`, `cargo build --locked`,
   clippy, and `deslop-please --allow .agents/deslop-allow`. Compare with the
   baseline.
7. If the rule has a lint in [references/tooling.md](references/tooling.md),
   enable that lint after the last violation is removed, so the rule cannot
   regress. When a refactoring removes debt listed in `.agents/deslop-allow`,
   run `deslop-please --update-allow .agents/deslop-allow` and verify that the
   allowlist shrinks cleanly.
8. Record the outcome, including failed attempts, in the progress file.

For performance-sensitive code, also apply the `kivodb-performance-design`
skill. Do not claim a speedup from a style change without a measurement.
