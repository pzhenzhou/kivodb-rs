# KivoDB contributor guidance

KivoDB is an embedded, schema-first analytical record store in Rust. This file
holds the durable rules for every contributor and coding agent. It holds no
changing facts and no implementation details. Before you act, read the source
that the task needs.

## Sources and authority

| When you | Read |
| --- | --- |
| Change `src/`, `test/`, `Cargo.toml`, or a design that a contract governs | [.agents/engineering-contracts.md](.agents/engineering-contracts.md). It has the same authority as this file. |
| Build, test, or need the crate layout or the documentation map | [.agents/repository-guide.md](.agents/repository-guide.md) |
| Need the product scope or a design decision | [Architecture](docs/architecture.md), [write path](docs/write-path.md), and [read path](docs/read-path.md) |
| Write, review, refactor, or test Rust code, or fix a `deslop-please` finding | The [`kivodb-rust-style`](.agents/skills/kivodb-rust-style/SKILL.md) skill |
| Design, review, or measure performance | The [`kivodb-performance-design`](.agents/skills/kivodb-performance-design/SKILL.md) skill |
| Run multi-round performance optimization loops (expected vs actual cost, gap attribution, two-tier gating, ledger, and handoff) | The [`kivodb-perf-iterate`](.agents/skills/kivodb-perf-iterate/SKILL.md) skill |

- Current code and tests establish existing behavior. The latest applicable design and the task criteria establish the target contract. Report a conflict between them; do not combine incompatible assumptions.
- A change to a contract is a design decision. Propose it with evidence before you implement it.

## Primary principle: ASD-STE100

[ASD-STE100](https://www.asd-ste100.org/) is the primary principle for analysis, answers, reviews, and documents, in English and in Chinese. It takes precedence over other style rules, but it never changes a code identifier or an exact technical meaning.

- Keep the answer inside the scope of the question.
- Write short sentences, with one main idea in each sentence and one instruction in each procedure step.
- Use active voice and name the component that acts. In Chinese, write the subject of each sentence.
- Use one term for one concept. Define each term and each unfamiliar abbreviation before you use it.
- Use simple, direct words and explicit conditions. Keep API names, identifiers, and technical terms exactly as they are.
- For each finding in a problem analysis, state the trigger condition, the consequence, and the evidence. Keep facts, estimates, and proposals separate.

These are writing principles. Do not claim full STE compliance unless the complete rules and the controlled dictionary have been checked.

## Collaboration

- Answer in the language of the prose in the latest user message: Chinese prose gets a Chinese answer; other prose gets an English answer. Identifiers, error text, pastes, and bare commands carry no language signal.
- Write every document in the repository in English: this file, `CLAUDE.md`, `README.md`, files under `.agents/`, `docs/`, and `tmp/`, and code comments. The conversation language does not change this rule.
- Complete the requested outcome, including necessary fixes, checks, and documentation. Make routine decisions without asking. Ask only when a missing decision materially changes the result or an action needs authorization that you do not have.
- Use the simplest sufficient solution. Add abstractions, dependencies, and tests only for concrete requirements. When two solutions match on correctness and measured metrics, keep the simpler one and discard complex hacks with marginal gains. Prefer small, verifiable steps over speculative rewrites, and do not expand the task.

## System mental model

These principles explain the binding wording in [.agents/engineering-contracts.md](.agents/engineering-contracts.md).

- Give each protocol and decision one owner: commit order, visibility, publication, retries, and resources. Shared ownership causes races and duplicate retries.
- Publish only complete, immutable state. Readers pin what they read; reclamation never removes pinned state.
- Claim only the guarantee that the protocol has confirmed. Durability, queryability, and checkpoint coverage are separate guarantees.
- Keep every outcome distinguishable: absence, unsupported capability, invalid input, resource exhaustion, corruption, conflict, and unknown outcome. A failure never becomes an empty result or a successful end of stream.
- Bound every resource: queues, bytes, threads, retries, and time. Accepted work keeps its resources and its completion responsibility until it actually completes.
- Do not build general-purpose data structures (such as LRU caches, concurrent maps, queues, or trees) from scratch. Reuse an existing dependency or an approved crate unless measured evidence or a contract mismatch proves it insufficient. Remove work before you make the remaining work faster.
- Use adopted frameworks to their full capability and respect their constraints. Follow each framework's extension interfaces, built-in capabilities, invariants, and best practices instead of building parallel mechanisms outside it.
- Keep dependencies acyclic and interfaces narrow. Composition constructs concrete backends; business logic receives them.

## Repository guardrails

- Treat all third-party dependency source code, including transitive dependencies, as read-only. Do not edit vendored copies, patch sources during a build, or use a modified fork. Use public APIs and supported extension points. If a design needs a dependency change, report the limitation and the evidence first.
- Preserve unrelated working-tree changes. Undo only your own edits.
- Ask before an action that publishes, sends, spends, or changes shared state: a commit, a push, a published artifact, an external message, a dependency or toolchain change, or the deletion of a file that you did not create.

## Workflow and task records

- Before you choose a solution, state the outcome: the user-visible result, the constraints, and the acceptance check, with a numeric target when the outcome is measurable.
- Treat a proposed implementation as a hypothesis unless the user or a contract requires it. Propose a better path with its evidence. Do not change the outcome or widen the scope without agreement.
- Start from primary evidence: code, a reproducible workload, profiles, counters, and failure logs. Summaries and earlier progress notes are claims to confirm.
- Treat every root-cause analysis as a hypothesis until a probe or reproducer confirms it. Before you present a root cause as a confirmed conclusion or change production code, build and run a minimal probe or failing reproducer on the current code to verify the trigger condition and consequence. If the probe does not confirm the stated cause, revise the hypothesis instead of patching a symptom. If the required environment is not available, label the finding explicitly as an unverified hypothesis and name the probe needed to confirm it.
- Remove the demonstrated cause, not a symptom.
- If no executable check exists for the outcome, build one first. If a required environment is not available, report the check as not run.
- Read the relevant code and design before you change behavior. Batch independent reads and checks; serialize edits and dependent operations.
- For a complex task, create a task directory `tmp/<task-name>/` and store all task records (such as `progress.md`, `session-summary.md`, logs, and scratch files) inside it instead of placing loose files directly under `tmp/`. `tmp/` is gitignored and is not durable design. Do not update a design document only because the implementation or its checks succeeded.
- Redirect verbose test, build, and benchmark output to log files (under `tmp/<task-name>/` for complex tasks) instead of flooding the context. Extract only summary metrics or the tail of a failing log.
- Do not repeat a failed command or approach without a new hypothesis or fix. Record failed attempts and dead ends in `tmp/<task-name>/` so later rounds or sessions do not repeat them. Stop and report when consecutive attempts make no progress, a retry limit is reached, or a blocker appears; report the measured bottleneck, the attempts and their results, and the next experiment.
- After each task, remove its build outputs, test data, temporary fixtures, and other disposable files. Keep test code, progress reports, logs, deliverables, and pre-existing files. Record the cleanup in the progress report.

## Verification gates

- For every code change, run `cargo build --locked`, `cargo fmt --check`, `deslop-please --allow .agents/deslop-allow`, and `python3 scripts/check-repo-invariants.py`. Fix each new `deslop-please` finding from first principles; do not move code mechanically to hide it.
- Run focused tests for the affected behavior. Run `cargo test --locked` and `cargo clippy --locked --all-targets -- -D warnings` when the scope warrants them. Add meaningful tests for changed behavior, failure paths, and contracts.
- Match the check to the claim. Functional, performance, and longevity or stress tests are separate classes. A refactor needs functional tests and a basic performance comparison.
- Judge results with executable checks. Self-review finds omissions; it does not prove correctness or performance.
- For a prose-only change, run `python3 scripts/check-repo-invariants.py` and check terminology and consistency with the contracts.
- Report only the checks that you ran. Do not name a check that this repository does not provide. Fix failures; do not hide them with retries, skips, or wider tolerances.
- Finish when the acceptance checks pass. Report the changes, the checks, and the remaining blockers. Do not describe planned capabilities as implemented.
