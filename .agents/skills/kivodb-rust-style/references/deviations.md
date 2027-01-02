# Deviations from the Google Rust Style Guide

Follow the [source order](../SKILL.md#sources-and-scope). Record each new
departure from Google here and obtain review. Identify the project requirement,
platform restriction or explicit Google exception. Distinguish a local policy
from an exception that Google grants.

## 1 Deviations

| Google rule | KivoDB practice | Reason class | Reason |
|---|---|---|---|
| Libraries prefer generics over `dyn Trait` | Static dispatch is the default. `Arc<dyn Trait>` is used only at a demonstrated dynamic injection boundary, where a type parameter would spread into the signatures of a non-generic owner. | Scope of the Google rule | The Google rule addresses function parameters. `engineering-contracts.md` requires that business logic not construct concrete backends, and tests replace these dependencies with fixtures. |
| Prefer small crates and a flat file layout | One crate with five top-level directories | Project structure contract; Chromium-only rule | `engineering-contracts.md` defines the source layout. |
| [Do not call `catch_unwind`](https://google.github.io/styleguide/rustguide.html#catch-unwind) | Only the reviewed exception in [style rules §11](style-rules.md#11-expressions-iteration-and-other-implementation-details) | Project requirement | A critical entry point can mark its component failed if it catches a panic during unwinding. |

## 2 Rules that do not apply

| Google rule | Reason |
|---|---|
| Do not use async / `.await` (Chromium) | Chromium only. KivoDB uses Tokio; see `engineering-contracts.md` and [concurrency.md](concurrency.md). |
| Do not start threads through the standard library (Chromium) | Chromium only. See [concurrency.md](concurrency.md) §1. |
| Use `fuchsia_sync::Mutex` (Fuchsia) | Fuchsia only. It is a platform rule, not a general preference for third-party locks; the Google guide lists `parking_lot` together with `std::sync` as the types it replaces. |
| `chromium::import!` (Chromium) | Chromium only. |
| Codebase test frameworks (Chromium, Fuchsia) | Those codebases only. KivoDB uses `#[test]` and `#[tokio::test]`. |

## 3 Practices covered by Google's own exceptions

These are not deviations. An exception in the Google guide covers them.

| Google rule | Google exception | KivoDB case |
|---|---|---|
| Avoid `Rc` and `Arc` | Allowed when the alternative is unreasonably complex | Immutable snapshots shared across Tokio tasks, resource leases, injected adapters ([style-rules.md](style-rules.md) §3). |
| Error types should be `Copy` | Not possible with non-`Copy` fields such as `String` | `EngineError` carries context strings and object identities. |
| Report broken invariants with `panic!` | A codebase can avoid panics and use `Result` | KivoDB uses this option ([style-rules.md](style-rules.md) §5). |

## 4 Google rules that conflict with existing code habits

KivoDB follows Google for these rules. Existing code has many violations.
Migrate them with the refactoring procedure in SKILL.md, one rule at a time:

- Do not read a poisoned mutex ([concurrency.md](concurrency.md) §1).
- No glob imports ([style-rules.md](style-rules.md) §1).
- Use type names unqualified; call functions as `module::function()`
  ([style-rules.md](style-rules.md) §1).
- Named fields instead of tuples ([style-rules.md](style-rules.md) §6).
- An enum instead of a non-obvious `bool` parameter
  ([style-rules.md](style-rules.md) §4).
- No abbreviations ([style-rules.md](style-rules.md) §9).
