# KivoDB contributor guidance

KivoDB is an embedded, schema-first analytical record store in Rust.

## Sources and authority

Read every applicable source before acting. Follow the linked procedures even
when your tool does not discover skills automatically.

| Task | Required source |
| --- | --- |
| Change or review `src/`, `test/`, `Cargo.toml`, or a governed design | [Engineering contracts](.agents/engineering-contracts.md), with the same authority as this file |
| Decide product scope or behavior | [Architecture](docs/architecture.md) and the affected [write](docs/write-path.md) or [read](docs/read-path.md) paths. Trace both for shared state. |
| Design a change or review its design or performance | [Product scope and system boundaries](docs/architecture.md#product-scope-and-system-boundaries) |
| Build, verify a change, or locate code and docs | [Repository guide](.agents/repository-guide.md) |
| Write, review, refactor, or test Rust, or address `deslop-please` | [kivodb-rust-style](.agents/skills/kivodb-rust-style/SKILL.md) |
| Design, review, measure, or optimize performance | [kivodb-performance-design](.agents/skills/kivodb-performance-design/SKILL.md) |
| Run multi-round performance optimization | Also follow [kivodb-perf-iterate](.agents/skills/kivodb-perf-iterate/SKILL.md) |

Code and tests establish current behavior. The latest applicable design and
task criteria define the target. Report conflicts. Propose contract changes
with evidence before implementing them.

## Engineering principles

- In design and performance reviews, answer: Which host workload benefits under what resource budget, and what evidence rules out cost shifting?
- Preserve correctness and performance. Give each protocol one owner. Publish complete immutable state, protect pinned readers, distinguish failures, and bound resources through completion.
- Use adopted frameworks and their supported extension points. Reuse existing or approved crates. Custom general-purpose data structures require the evidence specified in the engineering contracts.
- Choose the implementation within these constraints. Treat suggested mechanisms as hypotheses unless required. Add abstractions, dependencies, and tests for concrete needs. Prefer the simplest solution with equivalent correctness and measured performance.
- Follow the performance skills' order, measurement discipline, and acceptance gates. Never hide regressions or shift costs to other paths to claim a win.

## Communication

Answer in the language of the latest user prose (Chinese or otherwise English).
Ignore identifiers, pasted output, and commands when identifying language.
Write all repository documents, task records, and code comments in English.

Apply [ASD-STE100](https://www.asd-ste100.org/) principles first in both languages.
Use short active sentences, explicit subjects and conditions, one idea per
sentence, and one instruction per step. Use one term for one concept. Define
unfamiliar terms and abbreviations. Preserve identifiers and technical meaning.
Stay within scope. State each finding's trigger, consequence, and evidence.
Separate facts, estimates, and proposals. Claim compliance only after checking
the full rules and dictionary.

## Execution and evidence

- State the outcome, constraints, and acceptance checks before choosing a solution. Give numeric targets where measurable. Complete routine decisions independently. Ask only for missing authorization or a decision that materially affects the result.
- Read relevant code and designs. Batch independent reads and checks. Serialize edits and dependent operations.
- Confirm suspected defects and bottlenecks on current code with a minimal probe or failing reproducer before claiming a cause or applying a fix. Reuse existing checks when sufficient. Revise unsupported hypotheses. If blocked, identify the unverified hypothesis and missing probe.
- For new behavior, establish an executable check first. For refactors, capture a baseline. Avoid unrelated changes.
- Keep complex task records, logs, and fixtures under `tmp/<task-name>/`. Record decisions, evidence, dead ends, and cleanup. Redirect verbose output to logs. Keep durable designs separate from progress.
- Retry failures only with new evidence or a fix. Respect task-specific stop limits. Stop on a blocker or repeated lack of progress. Report attempts, measured constraints, and the next experiment.

## Guardrails

- Reuse the repository root `target/` directory for Cargo builds and tests. Never set a fresh `CARGO_TARGET_DIR`, run `cargo clean`, or trigger a full dependency rebuild from scratch without explicit user authorization. Before compiling another revision into the shared `target/` directory, copy any needed binary first.
- Preserve unrelated work. Undo only your own edits. Remove only disposable outputs you created. Keep tests, reports, logs, deliverables, and pre-existing files.
- Treat all third-party sources as read-only, including transitive and vendored code. Never patch dependencies during builds or use modified forks. Report limitations with evidence.
- Obtain authorization before commits, pushes, publishing, sending, spending, changing shared state, dependencies or toolchains, or deleting files you did not create.

## Verification

Apply the [verification gates](.agents/repository-guide.md#verification-gates)
for every change. Verify each claim with executable evidence. Self-review
finds omissions. Never hide failures through retries, skips, or wider tolerances.
Report changes, checks actually run, and blockers. Finish only when acceptance
checks pass. Distinguish planned work from implemented behavior.
