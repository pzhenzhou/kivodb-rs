---
name: kivodb-rust-style
description: Write, test, review, or refactor KivoDB Rust code. Apply project conventions, module design, concurrency safety, style migration, and deslop-please diagnostics.
---

# KivoDB Rust style

## Authority

Apply [AGENTS.md](../../../AGENTS.md) and the [engineering contracts](../../engineering-contracts.md) first.
Then use the [Google Rust Style Guide](https://google.github.io/styleguide/rustguide.html)
with [KivoDB deviations](references/deviations.md). Use the
[Rust Style Guide](https://doc.rust-lang.org/style-guide/) and
[Rust API Guidelines](https://rust-lang.github.io/api-guidelines/) for gaps.
Record each new deviation and obtain review. Valid reasons are a project
requirement, a Chromium, Android or Fuchsia restriction, or Google's own exception.

| Visibility | API rules |
| --- | --- |
| Library `pub` | Binding library rules |
| `pub(crate)` and narrower | Application code. Strong recommendations. Prefer direct implementations for current callers. |

## Required reading

Read the relevant sections before editing or reviewing. Combine rows when
tasks overlap. Read all five references for a full review.

| Trigger | Reference |
| --- | --- |
| Any Rust change or review | [Style rules](references/style-rules.md) for the constructs and tests involved |
| Module, interface, state, configuration, or ownership decisions | [Module design](references/module-design.md), including its review procedure |
| Locks, threads, async code, cancellation, resource lifetimes, or concurrent tests | [Concurrency](references/concurrency.md) |
| Applying or changing a Google exception | [Deviations](references/deviations.md) |
| Lints, diagnostics, or structural debt | [Tooling](references/tooling.md) and the module design rules |

For performance-sensitive code also follow [performance design](../kivodb-performance-design/SKILL.md).
Measure any claimed speedup.

## Review risks

Check these risks on changed lines in addition to the applicable reference rules.

- Import types directly and qualify functions by module. Follow the three glob exceptions. Avoid obscure abbreviations. Split large files by responsibility around 1,000 lines.
- Use named fields for distinct meanings, newtypes for confusable identities, and enums for ambiguous flags or mutually exclusive states. Give each decision, fact, and constant one owner. Require a caller for each interface item. Remove forwarding that adds no abstraction.
- Return matchable errors for external data and fallible I/O. Reserve panic for internal bugs. Prefer `expect("reason")` over `unwrap()` for production invariants. Never depend on `catch_unwind` for correctness or cleanup.
- Fail the component on mutex poison. Never read poisoned state. Default to `std::sync::Mutex`. Justify async locks. Build outside critical sections, swap protected state inside, then release old state outside. Keep publication and cache guards clear of waiting, I/O, bulk work, allocation, and callbacks.
- Mark resource owners `#[must_use]`. Check cancellation safety at every `select!` and timeout. Accepted work must retain an owner through completion. Force test interleavings with hooks or barriers and control time with Tokio's paused clock. Never order events with sleeps or assert wall time.
- Reuse adopted frameworks and general-purpose structures under the engineering contracts. Resolve structural findings by project contracts first, module design second, and tool heuristics last. Review and justify allowlist exceptions.

## Changes and reviews

Apply the rules to new code without reformatting unrelated code. Run the
[repository gates](../../repository-guide.md#verification-gates).
Report each finding with location, rule and section, consequence, and correction.
Separate existing migration candidates from defects in the change.

## Style migration

1. Choose one rule per migration. Record scope, checks, and the focused test baseline.
2. Preserve behavior, error categories, logs, and metric semantics. Review and test changes in failure semantics separately. For poison handling, inject a panic inside the critical section and confirm the failed-state test fails before the fix.
3. Repeat the focused tests, apply the refactor gates, and compare with the baseline.
4. After removing the last violation, enable its applicable lint per the tooling guide. When retiring allowed debt, regenerate the allowlist and verify it only shrinks as expected. Record outcomes and dead ends.
