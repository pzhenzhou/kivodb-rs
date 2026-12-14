## Type of Change

- [ ] Bug fix
- [ ] New feature
- [ ] Non-functional improvement (performance, stability, observability, or refactoring)
- [ ] Documentation / build / tooling

**One-line summary:** <!-- State the user-visible or system-level outcome in one sentence. -->

## Problem & Context

<!-- Describe the problem, trigger condition, and measured impact (cite logs, profiles, counters, or baselines). -->

- **Bug reproduction (if applicable):**
  - How it was discovered:
  - Minimal steps / failing test to reproduce:
- **Non-goals / rejected alternatives:** <!-- Briefly state what was intentionally cut or left out of scope and why. -->

## Key Changes

<!-- Group changes by mechanism and affected modules; explain why this design was chosen. -->

-

## Risk, Invariants & Compatibility

<!-- List system invariants and trust boundaries preserved, known side effects/trade-offs, and rollback safety. -->

- **Preserved invariants:** <!-- e.g., WAL/manifest wire format, C <= Q <= I, input validation, memory bounds -->
- **Known trade-offs / side effects:**
- **Rollback plan:** <!-- e.g., clean revert of this PR with no format migration -->

## Verification & Evidence

<!-- Report only checks actually run; include before/after metrics for performance or stability changes. -->

- **[Applicable verification gates](../.agents/repository-guide.md#verification-gates):** <!-- Record each command, result and evidence. Identify blocked checks. -->
- **Golden workloads:** <!-- If applicable, report cargo test --locked --lib golden:: -- --test-threads=4. -->
- **New / updated tests:** <!-- Unit, integration, failure-path, and structural guard tests added. -->
- **Benchmark / measurement evidence (if applicable):** <!-- Environment, workload contract, baseline vs candidate deltas, and any regressions. -->

## Human + AI Collaboration & Quality Assurance

### 1. AI Collaboration Setup
<!-- Fill in the AI agent collaboration architecture table below (or replace with "None — human-authored"). -->
- **Workflow & tools:** <!-- e.g., Paseo three-agent workflow; kivodb-bench, bench_ledger.py, compare_bench.py, deslop-please -->

| Role | Model | Reasoning effort | Responsibility |
| --- | --- | --- | --- |
| Architect (`kivodb-architect`) | | | Read-only design, independent cross-review, live-diff review, and technical decisions. |
| Worker (`kivodb-worker`) | | | Probing, measurement, implementation, and local verification gates. |
| Supervisor (`kivodb-supervisor`) | | | Scope check, constraint protection, and exit-criteria verification. |

### 2. Human Intervention & Role
<!-- Cite the PR author by GitHub ID (@pzhenzhou) at every stage. Describe each decision or course correction. Avoid generic terms such as "the human author", "the PR author", or "the author". -->
- **Problem framing & constraints:**
- **Design / architecture review:**
- **Scope / ROI gating & course corrections:**
- **Independent validation & final review:**

### 3. Quality Assurance Controls
- [ ] **Evidence before edit:** Root cause or performance ROI was confirmed with primary evidence (reproducer, profile, or probe) before changing production code.
- [ ] **Independent cross-review:** Design, invariants, and live diff were challenged across distinct roles or review passes (no unchallenged self-approval).
- [ ] **Mechanical & anti-slop hygiene:** All required tests, lints, invariant checks, and `deslop-please` passed with zero leftover diagnostic probes.
- [ ] **Human accountability:** @pzhenzhou has a clear and complete understanding of the design rationale, reviewed the verification evidence, and takes full responsibility for this PR.

## Follow-ups

<!-- Optional: list deferred non-blocking items so reviewers know they are tracked. -->

-
