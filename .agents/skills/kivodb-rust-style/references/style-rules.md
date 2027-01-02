# Style rules

Project rules refer to the [engineering contracts](../../../engineering-contracts.md).

See [SKILL.md](../SKILL.md) for precedence and function design.
Concurrency rules are in [concurrency.md](concurrency.md).

## Contents

1. Code organization and imports
2. Formatting
3. Ownership and borrowing
4. Function inputs and outputs
5. Error reporting
6. Types
7. Traits
8. Macros
9. Naming
10. Documentation and comments
11. Expressions, iteration and other implementation details
12. Tests

## 1 Code organization and imports

| Rule | KivoDB requirement |
|---|---|
| File length (KivoDB project rule) | Keep each Rust source file within about 1,000 lines, including comments, blank lines, and inline tests. A small excess is acceptable when it keeps related code together. Do not substantially exceed this size. Split larger files by responsibility, or move tests into separate test modules. Do not compress formatting to reduce the line count. |
| Name files and leaf modules after the primary item | When a leaf module is about one main type or responsibility, name the module and file after it in snake_case. |
| Do not implement APIs in non-leaf modules | A `mod.rs` holds `mod` declarations, re-exports, and a small amount of code that ties submodules together. Put larger implementations in leaf modules. Test modules (`mod tests`, `*_tests.rs`) do not change whether a module is a leaf. |
| No glob imports | Three exceptions only: `use super::*;` in an inline module such as `mod tests`; `use Enum::*;` inside a function that mainly handles that enum; `pub use submodule::*;` in a non-leaf module. Do not define preludes. A reviewer decides on a third-party prelude. |
| One `use` imports from one module | `imports_granularity = "Module"` in `rustfmt.toml` enforces this. `group_imports = "StdExternalCrate"` enforces the grouping. |
| Import traits locally | When only one function uses a trait's methods, put the `use` in that function. Put it at the top of the file when the whole file uses it. |
| Qualify calls to functions in other modules | Import the module and call `mem::replace(...)`. Do not import the function itself. Call functions of the same module directly. |
| Use type names unqualified | Write `use crate::object_store::ObjectKey;` and then `ObjectKey`. For a common name that conflicts, keep one module level (`io::Error`) or rename with `as`. Do not write multi-level paths such as `crate::storage::analytics::page::FileKey` in function bodies. |

KivoDB keeps one crate and the five top-level directories that `engineering-contracts.md`
defines. Google's small-crate and flat-layout rules do not apply (see
[deviations.md](deviations.md)).

## 2 Formatting

| Rule | KivoDB requirement |
|---|---|
| Use the formatter | Run `cargo fmt`. CI checks `cargo fmt --check`. `rustfmt.toml` is the configuration. |
| Line width | rustfmt default `max_width = 100`. Comment width is 120 (`rustfmt.toml`). |
| Hex literals | Lowercase, for example `0xab12`. See [tooling.md](tooling.md) for `hex_literal_case`. |
| Invisible characters | Escape them in literals, for example `\u{200D}`. |
| `#[rustfmt::skip]` | Only for manual alignment (for example a table of constants) and generated code. Never for personal preference. |

Some `rustfmt.toml` options need nightly rustfmt. This is one reason the
repository pins a nightly toolchain.

## 3 Ownership and borrowing

| Rule | KivoDB requirement |
|---|---|
| Prefer unique ownership and borrowing; avoid `Rc` and `Arc` | Use `Arc` only when borrowing or unique ownership would be unreasonably complex, and say why in review. Typical KivoDB cases: published immutable state that several Tokio tasks read at the same time (ReadView, index roots, `DirectorySnapshot`); resource leases and pins whose lifetime ends with the last user; adapters that composition injects and that stay shared. Do not use `Arc` to get around the borrow checker. `Arc` does not make a multi-field publication atomic (`engineering-contracts.md`). |
| Prefer borrows over deep copies | Deep-copy only when you need an independent copy. Cloning an `Arc`, an Arrow array or a `RecordBatch` only increments reference counts. Cloning a `Vec`, a `String` or key bytes copies data; on a hot path, say why. |

## 4 Function inputs and outputs

| Rule | KivoDB requirement |
|---|---|
| Accept flexible references for immutable data | Use `&T`, `&[T]`, `&str`, `Option<&T>`. Do not use `&Box<T>`, `&Vec<T>`, `&String`, `&Option<T>`. |
| Iterators or collections in return types | Library `pub` APIs prefer returning iterators. `pub(crate)` code returns `Vec` when callers collect anyway, need random access, or the implementation builds a `Vec` naturally. |
| Iterators or slices in parameters | Library `pub` APIs that only iterate accept `impl IntoIterator`. `pub(crate)` code can accept `&[T]`. |
| `impl Into<T>` | Only in library `pub` APIs where call-site convenience clearly matters. Almost never in `pub(crate)` code. |
| Prefer an enum over a `bool` | Use `enum Fence { Check, Skip }` instead of `fence: bool` when the meaning at the call site is not obvious. If you keep a `bool`, write its name at the call site: `resume(id, /* fence= */ true)`. |

## 5 Error reporting

Google chooses `Option`, `Result` or `panic!` by failure type. It also allows a
codebase to avoid panics and to report broken invariants with `Result`. KivoDB
uses this option. `engineering-contracts.md` defines the error categories.

| Mechanism | Use in KivoDB |
|---|---|
| `Option` | Absence is a normal result and its cause is clear: a map lookup, an optional setting. An I/O or decoding failure never becomes `None`, an empty result or a successful end of stream. |
| `Result` with a domain error enum | Every failure that external data, I/O, resources, concurrency conflicts or configuration can cause. Errors are matchable and separate absence, unsupported capability, invalid input, resource exhaustion, corruption, conflict and unknown outcome. |
| `panic!` | An internal bug only: an invariant that this crate's own code guarantees and that external input cannot break. Never `unwrap` or `expect` external data, object-store content or fallible I/O. |

Exceptions: tests panic for assertions. `#[ignore]` profile and measurement code
can panic to report an environment error. A panic policy that a dependency keeps
(for example the raft-engine fsync panic) follows the engineering contracts and the WAL design.
Kivo code does not catch it and turn it into success or an unknown outcome.

Use [one channel per outcome](module-design.md#233-one-outcome-one-channel).
When a source error always has the same meaning in the target domain, define
the conversion once with `From` and use `?`. Keep `map_err` when the operation
determines the category or adds context. A timeout after dispatch can mean
an unknown write outcome. A blanket conversion must preserve that distinction.
See [M-FROM-ERROR](https://microsoft.github.io/rust-guidelines/guidelines/libs/ux/#M-FROM-ERROR).

## 6 Types

| Rule | KivoDB requirement |
|---|---|
| Newtypes | Use distinct types for confusable identities such as revisions, generations, file IDs and ordinals. Keep memory and persisted row IDs distinct. A type alias only shortens a name. Check history identity before comparing revisions unless the types already enforce it. |
| Named fields instead of tuples | When a struct, the value in a `Mutex`, or a return value has two or more fields with different meanings, use a struct with named fields. A one-field newtype and a very local temporary value can be tuples. |

When a type promises a validated value, keep its representation private.
Route every untrusted construction path through the same check, including
deserialization. Use `TryFrom` or a fallible constructor if input can be
invalid. Keep mutations subject to the same invariant.
For example, `ObjectKey` delegates from Serde through `TryFrom<String>` to
`ObjectKey::new`. The one-line trait method makes the check apply to another
entry point. See [M-STRONG-TYPES-GUARD](https://microsoft.github.io/rust-guidelines/guidelines/libs/resilience/#M-STRONG-TYPES-GUARD).

## 7 Traits

Start with a concrete type when callers need one implementation. Put operations
on the type that owns the invariant. Use a free function for independent
computation without a natural receiver. Keep implementation parameters out
of public service types when callers have no use for them.
See [M-REGULAR-FN](https://microsoft.github.io/rust-guidelines/guidelines/universal/#M-REGULAR-FN)
and [M-SIMPLE-ABSTRACTIONS](https://microsoft.github.io/rust-guidelines/guidelines/libs/ux/#M-SIMPLE-ABSTRACTIONS).

| Rule | KivoDB requirement |
|---|---|
| Add trait impls when needed | `pub(crate)` types implement traits on demand. Library `pub` types implement the common traits in advance (table below). |
| Implement standard traits instead of custom methods | Implement `FromStr`, `Display`, `From`, `TryFrom`, `Default`, `Ord` instead of methods with the same meaning. |
| Derive when possible | Do not hand-write an impl that `#[derive]` produces. |
| Generics or `dyn Trait` | For interchangeable implementations, prefer generic parameters (`T: Trait` or `impl Trait`). Hot-path algorithm components (codecs, trees, merges, comparators) must use generics. See [M-DI-HIERARCHY](https://microsoft.github.io/rust-guidelines/guidelines/libs/ux/#M-DI-HIERARCHY) for async dependencies and [deviations.md](deviations.md) for the KivoDB injection boundary. |
| Define a trait for three purposes only | A generic bound; an `impl Trait` or `dyn Trait` input or output; an extension trait. Do not use traits to organize code. This matches the `engineering-contracts.md` rule against forwarding traits. |
| Extension traits end in `Ext` | For example `RecordBatchExt`. |
| Pair an important `From` impl with a constructor | Add `new()` or `from_foo()` when `From` is a main way to build the type. |
| Options structs implement `Default` | Config types and parameter bags implement `Default` so callers can write `..Default::default()`. |

Guidance for common traits:

| Trait | Requirement |
|---|---|
| `Clone` | Most types. Not for types that represent an external resource, ownership or a one-time right (lease, permit, pin, ticket owner). |
| `Copy` | Only when the type will stay `Copy`, for example small identity and count newtypes. Error types implement `Copy` when possible; by Google's own exception, an error with non-`Copy` fields such as `String` (`EngineError`) does not. |
| `Default` | When the type has `new()` or a natural default state. |
| `PartialEq`, `Eq` | Implement `PartialEq` when `==` is needed. Check reflexivity before `Eq`. Types with floats do not implement `Eq`. |
| `PartialOrd`, `Ord` | Before `Ord`, check that the order is total and matches the comparison order of the storage format. |
| `Hash` | With `Eq`, when the type can be a map key. |

## 8 Macros

Choose in this order:

1. Ordinary functions, types, traits and modules.
2. `macro_rules!`.
3. Build-time code generation (for example `build.rs` compiling the `.proto`).
4. `proc_macro`.

Weigh the cost first: IDE and code search support get worse, macros create a
dialect, and large changes get harder.

## 9 Naming

| Rule | KivoDB requirement |
|---|---|
| Method prefixes | `as_` for a cheap borrowed view, `to_` for a conversion with a cost, `into_` for a conversion that consumes `self`. |
| Constructors | `new()`; `new_with_foo()` when there are several; `try_new()` when it returns `Result`; `from_foo()` with a `From` impl for value-to-value conversion. |
| Getters and setters | `foo()` returns a value or reference, `foo_mut()` returns `&mut`, `set_foo()` sets, `take_foo()` takes and clears, `replace_foo()` sets and returns the old value, `with_foo(\|foo\| ...)` accesses through a closure. For guarded state follow [concurrency §2](concurrency.md#2-readable-lock-code). |
| Lifetimes | Descriptive names on types, for example `'page`. `'a` is fine when a function only relates input and output, at most two of them; use descriptive names beyond that. Use `'_` where it works. |
| Generic parameters | Short names taken from the main trait bound, for example `S: DataObjects`. `T` and `U` for APIs that accept almost any type. |
| Abbreviations | Do not use abbreviations that people outside the project would not know, and do not drop letters inside words. Allowed project terms: `WAL`, `PK`, `CAS`, `IPC`, the watermarks `C`, `Q`, `I`, and terms the design documents define. Variables that live longer than a few lines do not get single-letter names. |

## 10 Documentation and comments

| Rule | KivoDB requirement |
|---|---|
| Document public APIs | Library `pub` items use `///`. Modules and the crate use `//!` at the top of the file. `pub(crate)` items get documentation when they have non-obvious invariants, ownership or failure semantics (`engineering-contracts.md`). |
| Content | Write what the code does not say: invariants, ownership, when a resource lease is released, failure semantics, cancellation semantics. Document the panic conditions of any function that can panic. Do not repeat the function name or explain the language. Self-explanatory enum variants need no docs. |
| Form | Markdown, full sentences, capitalization and punctuation. |
| Implementation comments | Use `//`. Combine `///` for callers and `//` for maintainers on the same item when both are useful. |
| Language and scope | Code comments are in English. They describe component purpose, design intent and lasting contracts. Milestones, progress and temporary notes go in task or progress documents (`engineering-contracts.md`). |
| No generated docs | Write documentation in the source, not through macros. |

## 11 Expressions, iteration and other implementation details

Use a short closure for a local predicate or projection. Pass an existing
function directly when it already expresses the rule. Prefer `if` or `match`
expressions over a mutable temporary that each branch assigns once.

| Intent | Preferred form |
|---|---|
| Transform, select or aggregate | Compose `map` and `filter` with `sum`, `count` or `collect`. Use `filter_map` for intentional absence. Use `fold` for a custom reduction. |
| Search or test | Use `find`, `find_map`, `any` or `all` when stopping at the first answer is correct. |
| Propagate the first failure | Collect mapped results into `Result<Vec<_>, _>` when the caller needs a vector. Use `try_fold` for a single fallible reduction. Never discard a decoding error with `filter_map(Result::ok)` or `flatten`. |
| Apply ordered effects or update several related values | Prefer `for` over `for_each` or a closure that mutates external state. Give a chain a local name before using it in a `for` header. |

Keep [chains readable](https://google.github.io/styleguide/rustguide.html#combinator-chains).
If a chain obscures branching, lock scope or cleanup, use a loop. Preserve
evaluation order, short-circuit behavior and resource lifetimes. Avoid extra
clones, intermediate collections or passes just to use combinators.
For example, keep an Arrow operation on typed batches when a row iterator
would materialize each value. Compare alternatives under the
[performance rules](../../kivodb-performance-design/SKILL.md#4-process-columnar-batches-directly-and-remove-intermediate-forms)
when a change affects a hot path.

| Rule | KivoDB requirement |
|---|---|
| Unsafe code | Only when no safe equivalent exists. Wrap it in a small safe abstraction, separate from business logic. Put a `// SAFETY:` comment before each `unsafe` block that explains why it is correct. State why safe code cannot do the job; if the reason is performance, attach a benchmark. Verify unsafe code as `engineering-contracts.md` requires, with Miri where warranted. |
| No unstable features | The repository pins nightly, but the source enables no `#![feature(...)]`. Any feature gate needs its own review and a stabilization path. |
| Implement expected API sets together | `len()` comes with `is_empty()`. |
| `#[doc(hidden)]` | Do not use `#[doc(hidden)]` items that this repository does not own. |
| `const fn` | Mark a `pub` function `const` only if it will stay `const`. |
| Operator overloading | Only for a mathematical or logical meaning, not as syntax sugar. |
| `#[non_exhaustive]` | Library `pub` enums that can gain variants (errors, retry classes) and library `pub` structs with public fields. Exceptions: a fixed set of variants; config structs that need `..Default::default()`. `pub(crate)` types do not need it. |
| `#[must_use]` on functions | When ignoring the return value makes correct use impossible: pure functions, functions that return critical state. Not needed when the return type is already `#[must_use]` (`Result`, futures). |
| `#[must_use]` on types | KivoDB RAII types: lease, permit, pin, loan, ticket, guard. Dropping one at once releases the resource or removes the protection at once, which is a silent correctness bug. |
| No code before `main()` | No `ctor`-style mechanisms. Composition performs global initialization explicitly. |
| Do not overuse type inference | Write the type for the results of `.into()`, `.parse()`, `.collect()` and complex iterator chains. Put the type on the variable, not in a turbofish. |
| Pattern matching over check-then-unwrap | Write `if let Some(v) = x` or `let Some(v) = x else { ... }`, not `if x.is_some() { x.unwrap() }`. |
| `expect` over `unwrap` | In non-test code, use `expect("why this holds")` for an internal invariant the type system cannot express. Never use either on external data or fallible I/O (§5). Tests can use `unwrap`. |
| List variants when matching a `#[non_exhaustive]` enum | Put the variants you ignore in the wildcard arm: `A \| _ => {}`. Use `if let` or `let ... else` when you care about one variant. |
| Context strings in assertions | Say why the assertion holds, print the value that broke it, or say whether a failure means caller misuse or an implementation bug. Do not repeat the condition. |
| `panic::catch_unwind` | Forbidden, with one exception: defense in depth at a critical entry point, in code that already avoids panics. No correctness, resource release or cleanup may depend on it; the code must be equally correct without it. When it catches a panic, the component enters the failed state. The exception only matters with `panic = "unwind"`. |
| String building | Use `format!` or `write!` to join three or more strings or to substitute into a literal. Do not use `+` or `str::replace` for this. |

## 12 Tests

Google's test framework rules apply to Chromium and Fuchsia only. KivoDB uses
`#[test]` and `#[tokio::test]`. This section and
[concurrency.md](concurrency.md) §4 define the test rules:

- Test observable behavior, ownership boundaries and failure paths. Derive the
  expected outcome independently of the decision under test. For a size limit,
  check acceptance at the limit and rejection just above it. See
  [M-TAUTOLOGICAL-TESTS](https://microsoft.github.io/rust-guidelines/guidelines/ai/#M-TAUTOLOGICAL-TESTS).
- When a change touches cancellation, accepted-work completion, snapshot
  retention, crash recovery or an unknown publication outcome, test that path.
  Rust ownership does not prove protocol correctness.
- Use Miri or a model checker only where the affected `unsafe` or concurrent
  code warrants it ([concurrency.md](concurrency.md) §4 T8).
- Unit tests live in sibling `*_tests.rs` files that the parent module declares
  with `#[cfg(test)] mod`.
- Before adding a test, remove or merge tests that the change makes obsolete.
  Prefer extending an existing test.
- Tests check structural invariants (counts, ordering, identities), not wall
  time.
- Timing and persistence protocols use deterministic clocks and fault injection.
- A test that guards a fix must fail without the fix.
- S3 end-to-end tests and profiles are `#[ignore]` and run explicitly.

Concurrency test rules are in [concurrency.md](concurrency.md) §4.
