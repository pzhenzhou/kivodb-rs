---
name: kivodb-rust-style
description: Use when writing, testing, reviewing, or refactoring KivoDB Rust code or resolving deslop-please findings.
---

# KivoDB Rust style

## Decision order

Apply these priorities to every Rust change and review, including private
functions. Use idiomatic Rust throughout. After correctness and engineering
contracts, performance takes priority over style preferences and brevity.

1. **Preserve correctness and engineering contracts.** Follow [AGENTS.md](../../../AGENTS.md)
   and the [engineering contracts](../../engineering-contracts.md). Preserve
   failure distinctions, publication order and resource limits. For
   performance-sensitive paths, follow [performance design](../kivodb-performance-design/SKILL.md).
   Choose by measured results for the target workload and budget. Rule out
   shifts of cost to other paths. Measure any claimed speedup.
2. **Give each rule one authoritative implementation.** Look for the existing
   predicate, conversion or calculation. Ask which paths must change together.
   Route them through one decision. Keep similar code separate when its rules
   can change independently.
3. **Protect invariants with types and ownership.** Validate untrusted input
   at the boundary. Let internal callers rely on the validated type.
   Make invalid states unrepresentable where possible. Give each transition
   and resource a clear owner through completion.
4. **Keep the main flow readable in place.** Use local bindings and blocks for
   steps that only make sense together. A long function with one clear job is
   fine. Inline a helper if it forces a jump and hides no decision or obligation.
5. **Extract real boundaries and shared decisions.** Isolate a shared rule,
   state transition or resource lifetime. A self-contained algorithm can
   justify a function even with one caller. Judge the boundary by what callers
   can safely ignore. Line counts and call counts alone cannot decide it.
6. **Use idiomatic Rust.** Prefer borrowing, pattern matching and `?` where
   they express the contract. Use closures and iterators for transformations,
   filters and aggregates. Keep a loop or batch operation when it makes effects
   clearer or avoids extra work. See [style rules §11](references/style-rules.md#11-expressions-iteration-and-other-implementation-details).
7. **Use simplicity as the final tie-breaker.** Choose the simplest
   implementation only when the preceding requirements hold and correctness
   and measured performance are equivalent.

## Sources and scope

Use the [Google Rust Style Guide](https://google.github.io/styleguide/rustguide.html)
with [KivoDB deviations](references/deviations.md). Apply only the
[Microsoft guidelines](https://microsoft.github.io/rust-guidelines/) cited in
this skill, within their stated scope. For gaps, see the
[Rust Style Guide](https://doc.rust-lang.org/style-guide/) and
[Rust API Guidelines](https://rust-lang.github.io/api-guidelines/).

API design rules bind library `pub` items. For `pub(crate)` and narrower
items, treat them as strong recommendations. Prefer direct implementations
for current callers.

## Required reading

Read the relevant sections before editing or reviewing. Combine rows when
tasks overlap. Read all five references for a full review.

| Trigger | Reference |
| --- | --- |
| Any Rust change or review | [Style rules](references/style-rules.md) for the constructs and tests involved |
| Module, interface, state, configuration, or ownership decisions | [Module design](references/module-design.md), including §3 for module boundary changes |
| Locks, threads, async code, cancellation, resource lifetimes, or concurrent tests | [Concurrency](references/concurrency.md) |
| Applying or changing a Google exception or project deviation | [Deviations](references/deviations.md) |
| Lints, diagnostics, or structural debt | [Tooling](references/tooling.md) and the module design rules |

## Changes and reviews

Apply the rules to changed code. Keep unrelated cleanup out of the diff. Run the
[repository gates](../../repository-guide.md#verification-gates).
Report each finding with location, rule and section, consequence, and correction.
For duplication, identify the decision that could drift. For a proposed
extraction, name the knowledge or obligation it removes from the caller.
Separate existing migration candidates from defects in the change.

## Style migration

1. Choose one rule per migration. Record scope, checks, and the focused test baseline.
2. Preserve behavior, error categories, logs, and metric semantics. Review and test changes in failure semantics separately. For poison handling, inject a panic inside the critical section and confirm the failed-state test fails before the fix.
3. Repeat the focused tests, apply the refactor gates, and compare with the baseline.
4. After removing the last violation, enable its applicable lint per the tooling guide. When retiring allowed debt, regenerate the allowlist and verify it only shrinks as expected. Record outcomes and dead ends.
