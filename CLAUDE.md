# CLAUDE.md

@AGENTS.md

`AGENTS.md` is authoritative for all contributor rules, skills, `tmp/<task-name>/` task directories, and ASD-STE100 writing principles. This file adds only Claude Code working practice. Where this file conflicts with `AGENTS.md`, follow `AGENTS.md` and report the conflict.

Claude Code also loads `CLAUDE.md` files from parent directories of the checkout. Ignore rules from unrelated projects; apply only this repository's architecture, crate names, and commands.

## Task execution

1. **Fix the task contract.** At the top of `tmp/<task-name>/progress.md` (or inline for a small task), record: Task, Output paths, Acceptance checks, Sources, Scope, and Stop limit.
2. **Establish a baseline.** Run the acceptance checks once before editing and save the output. Before a costly run, validate the evaluator on a small case with a known result.
3. **Review against requirements.** Record one row per requirement: `| Requirement | Verdict (pass / fail / unresolved) | Evidence (path, command output) | Correction |`. Cite an executable check for every `pass`; leave self-review-only rows `unresolved`, and state whether a separate reviewer or self-review ran.
4. **Hand off cleanly.** Update `tmp/<task-name>/progress.md` after each stage with Task, Outputs, Completed checks, Decisions, Open issues, and Next action. Propose saving a recurring accepted workflow as a skill.

## Claude Code guardrails

- When asked to commit, stage only the requested files and verify the staged tree alone (`git stash push --keep-index --include-untracked`, build and test, then `git stash pop`).
- Keep a recoverable version before a risky edit, and remove temporary probes (`eprintln!`, debug prints, forced failures) before finishing.
- Link every new skill under `.agents/skills/<name>` from `.claude/skills/<name>` (`python3 scripts/check-repo-invariants.py` verifies parity).
- When a design cites research, prefer papers from the last five years plus classic implementations (such as PostgreSQL or InnoDB source), and verify authors, venue, and year before writing the citation.
- Use [.agents/repository-guide.md](.agents/repository-guide.md) for the full command list, profiles, e2e fixture, and crate layout.

## Maintaining these instructions

- Add a line here only when its absence causes a mistake that code, lints, or tests cannot prevent. Put path-scoped rules in `.claude/rules/` and multi-step procedures in `.agents/skills/`.
- Enforce repeated rules through hooks, lints, tests, or `scripts/check-repo-invariants.py` rather than stronger prose.
