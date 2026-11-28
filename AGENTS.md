# KivoDB Rust contributor guidance

KivoDB is an embedded, schema-first analytical record store in Rust. This file
holds the durable principles and working methods for every contributor and
coding agent. It does not hold changing facts. Specific facts live in the
sources below; read the one that a task needs before you act on it.

| Need | Source |
| --- | --- |
| Binding structure, correctness, Rust, and performance contracts | [.agents/engineering-contracts.md](.agents/engineering-contracts.md). It has the same authority as this file. |
| Commands, crate layout, and documentation map | [.agents/repository-guide.md](.agents/repository-guide.md) |
| Product scope and design decisions | [Architecture](docs/architecture.md), [write path](docs/write-path.md), and [read path](docs/read-path.md) |
| Existing behavior | Source code and tests |
| Rust style and concurrency rules | [`.agents/skills/kivodb-rust-style/`](.agents/skills/kivodb-rust-style/SKILL.md) |
| Performance design and measurement | [`.agents/skills/kivodb-performance-design/`](.agents/skills/kivodb-performance-design/SKILL.md) |
| Task progress, verification reports, and logs | `tmp/` (gitignored, not durable design) |

## Primary principle: ASD-STE100

[ASD-STE100](https://www.asd-ste100.org/) is the primary principle for collaboration in this repository. Apply it to problem analysis, answers, reviews, and documents. Apply it to English text and to Chinese text. If another style rule conflicts with it, follow ASD-STE100. Do not change a code identifier or an exact technical meaning to follow it.

- Keep the answer inside the scope of the question. Do not add adjacent topics.
- Write short sentences. Put one main idea in each sentence.
- Use active voice. Name the component that does the action. In Chinese, write the subject of each sentence; do not omit it.
- Use one term for one concept. Define each term before you use it. Define unfamiliar abbreviations.
- Write one instruction in each procedure step.
- Use simple, direct words and explicit conditions.
- Keep API names, code identifiers, and technical terms exactly as they are.
- In problem analysis, state the trigger condition, the consequence, and the evidence for each finding. Keep facts, estimates, and proposals separate.

These are writing principles. Do not claim full STE compliance unless the complete rules and the controlled dictionary have been checked.

## Working agreement

- Answer in the language of the prose in the latest user message: Chinese prose gets a Chinese answer; anything else gets an English answer. Embedded identifiers, error text, pastes and bare commands carry no language signal. Keep code identifiers and technical terms in English in both languages.
- Complete the requested outcome, including necessary fixes, checks, and documentation. Make routine implementation decisions without asking again. Ask only when a missing decision materially changes the result or an action needs authorization not already given.
- Use the simplest sufficient solution. Add abstractions, dependencies, and tests for concrete requirements. Preserve unrelated working-tree changes and avoid expanding the task.
- Treat the source code of all third-party dependencies as read-only. This includes DataFusion, Arrow, Vortex, and their transitive dependencies. Do not edit vendored copies, apply source patches during a build, or point KivoDB at a modified fork to implement a task. Use public APIs and supported extension points in KivoDB-owned code. If a design requires a dependency change, report the limitation and the evidence before proceeding.
- Read the relevant code and design before changing behavior. Batch independent reads and checks; serialize edits and dependent operations.
- Finish when the relevant completion conditions and checks pass. Report changes, checks actually performed, and remaining blockers. Do not describe planned capabilities as implemented.
- After each task completes, remove its generated build outputs, test data, temporary fixtures, and other disposable files to release disk space. Keep test code, progress reports, and logs. Preserve source changes, required deliverables, and files that existed before the task. Record the cleanup result in the progress report. Apply this rule after each task, not only after a whole stage.

## Outcome-driven work

This section adds to "Working agreement". "Correctness contracts", "Performance decisions", and "Verification workflow" still apply; this section does not repeat them.

- State the outcome before the solution: the user-visible result, the constraints, and the acceptance check. When the outcome is measurable, state the target as a number.
- Treat a proposed implementation as a hypothesis unless the user or a contract requires it. When evidence shows a better path to the same outcome, propose it with that evidence. Do not change the outcome or widen the scope without agreement.
- Start from primary evidence: source code, a reproducible workload, profiles, traces, counters, and failure logs. Summaries and earlier progress notes are claims to confirm, not evidence.
- Test a stated cause against the evidence before fixing it. Use the methods of the relevant field, for example queueing analysis, contention profiling, memory accounting, or crash-recovery testing. Make the simplest change that removes the demonstrated cause, not a symptom.
- Make the outcome checkable before working toward it. The work needs an environment and data that can verify the result. If no executable check exists, build one first: a test, a counter, a reproduction, an evaluator, or a fixture. If a required environment is not available, report the check as not run.
- Judge results with executable checks. Self-review finds omissions; it does not prove correctness or performance.
- Match the check to the claim. Functional tests, performance tests, and longevity/stress tests are separate classes. A refactor gate needs functional tests and a basic performance comparison; longevity/stress tests run as a separate task.
- If the target is not reached, report the measured bottleneck, the attempts and their results, and the next experiment most likely to resolve it.

## Engineering principles

These principles explain the contracts. The binding wording is in
[.agents/engineering-contracts.md](.agents/engineering-contracts.md); read it before
you change `src/`, `test/`, or `Cargo.toml`. A change to a contract is a design
decision: propose it with evidence before you implement it.

- Give each protocol and decision one owner: commit order, visibility, publication, retries, and resources. Shared ownership produces races and duplicate retries.
- Publish only complete, immutable state, and let readers pin what they read. Readers then never see a partial change, and reclamation cannot remove state that is in use.
- Claim only the guarantee that the protocol has confirmed. Durability, queryability, and checkpoint coverage are separate watermarks; one does not imply the next.
- Keep every outcome distinguishable: absence, unsupported capability, invalid input, resource exhaustion, corruption, conflict, and unknown outcome. A failure never becomes an empty result or a successful end of stream.
- Bound every resource: queues, bytes, threads, retries, and time. Accepted work keeps its resources and its completion responsibility until it actually completes.
- Reuse a proven implementation before you write a new one. Record its source, its license, and the changes you made.
- Remove work before you make the remaining work faster. Support each performance claim with a measurement.
- Keep dependencies acyclic and interfaces narrow. Composition constructs concrete backends; business logic receives them.

## Verification workflow

- For every code change, verify `cargo build --locked` and `cargo fmt --check`. Do not add trivial placeholder tests.
- For code changes, run focused tests for affected behavior and the relevant build checks. Use `cargo test --locked` and `cargo clippy --locked --all-targets -- -D warnings` when the scope warrants them. Select feature combinations appropriate to the change rather than assuming all features should be enabled.
- Run [`deslop-please`](https://github.com/deterministic-machines/deslop-please) with the baseline allowlist (`deslop-please --allow .agents/deslop-allow`) to check for sloppy code structure.
- Errors flagged by `deslop-please` must be fixed from first principles; do not do mechanical moves to hide them. Existing debt stays tracked in `.agents/deslop-allow` for dedicated refactoring tasks, and precedence/exception rules live in `kivodb-rust-style` (`SKILL.md` and `references/tooling.md`).
  - `module-cycle` & `tangle`: what is the intended layer of abstraction? Which module should be at which layer?
  - `field-leak` & `shallow-module`: Why do we have these fields/functions at all? What are the patterns of use? Can they be hidden behind a narrow interface? Don't fix each leak one at a time, fix them holistically.
  - Draw a diagram to help the user understand the before and proposed after structure.
- Add meaningful tests for changed behavior, ownership boundaries, failure paths, and contracts. Use deterministic clocks and fault injection for timing and persistence protocols where appropriate.
- Verify cancellation, accepted-work completion, snapshot retention, crash recovery, and unknown publication outcomes when those paths change. Rust ownership is not proof of protocol correctness; use Miri or model checking only where the affected unsafe or concurrent code warrants it.
- Do not reference tooling that this repository does not provide as an available check.
- For prose-only changes, check references, terminology, and contract consistency. Run code checks only when executable examples or affected contracts require them. Report only checks actually run; fix relevant failures rather than masking them with retries or skips.

## Design references and documentation

All files under `docs/` must use English. This includes headings, tables, diagram labels, and code comments. This rule does not change the response language used in conversation.

Write these documents under the [primary ASD-STE100 principle](#primary-principle-asd-ste100).

Current code and tests establish existing behavior; the latest applicable designs and task criteria establish the target contract. Surface conflicts rather than silently combining incompatible assumptions.

Keep durable Rust designs in `docs/`, task notes and verification reports in root `tmp/`, shared contributor references (contracts, repository guide) in `.agents/`, and reusable agent workflows in `.agents/skills/` when needed. Keep AGENTS.md focused on durable shared rules. Write clear conclusions with supporting evidence, distinguish proposals from measured results, and explain the trigger and consequence of correctness findings.

Do not update design documents merely because implementation work or checks succeeded. Keep progress and verification evidence in task records. For complex tasks, record development progress, completed checks, and remaining work in `tmp/<task-name>-progress.md`. Simple tasks do not require a progress file.
