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

- **Automated gates:**
  - [ ] `cargo fmt --check`
  - [ ] `cargo build --locked`
  - [ ] `cargo clippy --locked --all-targets -- -D warnings`
  - [ ] `cargo test --locked`
  - [ ] Golden workload tests (`cargo test --locked --lib golden:: -- --test-threads=4`)
  - [ ] S3 E2E tests (`make e2e`)
  - [ ] `deslop-please --allow .agents/deslop-allow` (zero new findings)
  - [ ] `python3 scripts/check-repo-invariants.py`
- **New / updated tests:** <!-- Unit, integration, failure-path, and structural guard tests added. -->
- **Benchmark / measurement evidence (if applicable):** <!-- Environment, workload contract, baseline vs candidate deltas, and any regressions. -->

## Human + AI Collaboration & Quality Assurance

### 1. AI Collaboration Setup
<!-- State the tools/agents and role separation used (or write "None — human-authored"). -->
- **Architecture / roles:** <!-- e.g., Architect (read-only design & rulings), Worker (probing, implementation & verification), Supervisor (scope & closure tracking) -->
- **Models / tools:**

### 2. Human Intervention & Role
<!-- List the specific stages where a human intervened and what decision or course-correction they provided. -->
- **Problem framing & constraints:**
- **Design / architecture review:**
- **Scope / ROI gating & course corrections:**
- **Independent validation & final review:**

### 3. Quality Assurance Controls
- [ ] **Evidence before edit:** Root cause or performance ROI was confirmed with primary evidence (reproducer, profile, or probe) before changing production code.
- [ ] **Independent cross-review:** Design, invariants, and live diff were challenged across distinct roles or review passes (no unchallenged self-approval).
- [ ] **Mechanical & anti-slop hygiene:** All required tests, lints, invariant checks, and `deslop-please` passed with zero leftover diagnostic probes.
- [ ] **Human accountability:** The human author reviewed the full diff and verification evidence, understands every changed file, and takes full responsibility for this PR.

## Follow-ups

<!-- Optional: list deferred non-blocking items so reviewers know they are tracked. -->

-
