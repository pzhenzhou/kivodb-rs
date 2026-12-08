# GEMINI.md

@AGENTS.md

[AGENTS.md](AGENTS.md) is authoritative for all contributor rules, skills, `tmp/<task-name>/` task directories, and ASD-STE100 writing principles. This file adds only Gemini working practice. Where this file conflicts with `AGENTS.md`, follow `AGENTS.md` and report the conflict.

## Work Efficiently

- Batch independent read-only tool calls (searches, file reads, and independent status checks) in the same turn.
- Read a whole file when the file is small. For a large file, locate target symbols first and read substantial surrounding ranges (plus imports and headers when editing) instead of tiny slices.
- Do not repeat searches, re-read unchanged files already in context (unless context was compacted), or re-run passing checks without new edits.
- When a build, lint, or test command reports multiple errors, fix all actionable errors before you re-run it.
- Keep shell commands separate when they have different sandbox or approval needs or independent exit statuses. Chain only short, tightly dependent local steps with `&&`, and do not mask failures with `;`.
- Never skip required verification checks to save turns.
