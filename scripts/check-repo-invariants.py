#!/usr/bin/env python3
"""Check deterministic repository invariants enforced across code, config, and docs.

This script replaces prose-only checks with executable verification:
- No unstable `#![feature(...)]` attributes in `src/` or `test/`.
- Unified exact Arrow and `parquet-variant` versions in `Cargo.toml`.
- Declared `src/` top-level layout (no loose `.rs` files; `src/golden` is `#[cfg(test)]`-only).
- Top-level architectural dependency redlines (`common`, `object_store`, `catalog`, `storage`).
- Skill parity between `.agents/skills/`, `.claude/skills/`, and `AGENTS.md`.
- Shared Cargo hook registration for Codex, Claude Code, and Gemini CLI.
- Valid local file links and concrete repo path references in agent/design Markdown docs.
- No production `thread::spawn` and no unreviewed `catch_unwind` in `src/`.
"""

import json
import os
from pathlib import Path
import re
import sys


ROOT = Path(__file__).resolve().parent.parent

ALLOWED_SRC_DIRS = {"catalog", "cmd", "common", "engine", "golden", "object_store"}
ALLOWED_CATCH_UNWIND = {"src/engine/checkpoint/build.rs"}

# Stable top-level architectural redlines from `.agents/engineering-contracts.md`.
# Internal engine submodule cycles and tangles are checked by `deslop-please`.
TOP_LEVEL_BOUNDARIES = {
    "common": {"allow": set(), "forbid_external": {"datafusion", "object_store_client"}},
    "object_store": {"allow": {"common"}},
    "catalog": {
        "forbid": {
            "write",
            "checkpoint",
            "query",
            "index",
            "visibility",
            "gc",
            "wal",
            "storage",
            "directory",
        }
    },
    "storage": {
        "forbid": {
            "write",
            "checkpoint",
            "query",
            "directory",
            "index",
            "visibility",
            "gc",
            "catalog",
        }
    },
}

# Public compatibility re-export; storage execution must not otherwise import directory.
BOUNDARY_COMPATIBILITY = {
    "src/engine/storage/analytics/mod.rs": "pub use crate::directory::bbtree as exact;",
}

DOC_GLOBS = (
    "AGENTS.md",
    "CLAUDE.md",
    "GEMINI.md",
    "README.md",
    ".agents/**/*.md",
    ".claude/**/*.md",
    "docs/*.md",
    "test/**/README.md",
)

REPO_PATH_PREFIXES = (
    "src/",
    "test/",
    "scripts/",
    "docs/",
    ".agents/",
    ".claude/",
    "config/",
)


def mask_rust_literals(source: str) -> str:
    pattern = r'//[^\n]*|/\*[\s\S]*?\*/|r(\#*)"[\s\S]*?"\1|"(?:\\.|[^"\\])*"'
    return re.sub(pattern, lambda m: re.sub(r"[^\n]", " ", m.group()), source)


def strip_cfg_test(source: str) -> str:
    source = mask_rust_literals(source)
    pattern = re.compile(r"#\[cfg\(test\)\]")
    while match := pattern.search(source):
        start = match.start()
        cursor = match.end()
        while cursor < len(source) and source[cursor] not in "{;":
            cursor += 1
        if cursor < len(source) and source[cursor] == "{":
            depth = 1
            cursor += 1
            while cursor < len(source) and depth:
                depth += (source[cursor] == "{") - (source[cursor] == "}")
                cursor += 1
        else:
            cursor += 1
        source = source[:start] + re.sub(r"[^\n]", " ", source[start:cursor]) + source[cursor:]
    return source


def is_production_rust_file(relative_parts: tuple[str, ...]) -> bool:
    if relative_parts[0] == "golden":
        return False
    if any("test" in part or "fixture" in part for part in relative_parts):
        return False
    if "sim" in relative_parts or relative_parts[-1] == "profile.rs":
        return False
    return True


def check_no_unstable_features(root: Path) -> list[str]:
    failures = []
    for base in ("src", "test"):
        directory = root / base
        if not directory.exists():
            continue
        for path in sorted(directory.rglob("*.rs")):
            masked = mask_rust_literals(path.read_text())
            for match in re.finditer(r"#!\s*\[\s*feature\s*\(", masked):
                line = masked.count("\n", 0, match.start()) + 1
                rel = path.relative_to(root).as_posix()
                failures.append(f"unstable-feature: {rel}:{line} uses #![feature(...)]")
    return failures


def check_arrow_versions(root: Path) -> list[str]:
    cargo_toml = root / "Cargo.toml"
    if not cargo_toml.exists():
        return ["arrow-version: missing Cargo.toml"]
    versions: dict[str, str] = {}
    for line in cargo_toml.read_text().splitlines():
        match = re.match(
            r'^\s*((?:arrow|parquet-variant)[a-z0-9_-]*)\s*=\s*\{[^}]*version\s*=\s*"([^"]+)"',
            line,
        )
        if not match:
            match = re.match(
                r'^\s*((?:arrow|parquet-variant)[a-z0-9_-]*)\s*=\s*"([^"]+)"',
                line,
            )
        if match:
            versions[match.group(1)] = match.group(2)
    unique = set(versions.values())
    if len(unique) > 1:
        detail = ", ".join(f"{name}={ver}" for name, ver in sorted(versions.items()))
        return [f"arrow-version: mismatched Arrow/parquet-variant versions ({detail})"]
    return []


def check_src_layout(root: Path) -> list[str]:
    failures = []
    src = root / "src"
    if not src.exists():
        return ["src-layout: missing src/ directory"]
    dirs = set()
    for entry in sorted(src.iterdir()):
        if entry.is_file() and entry.suffix == ".rs":
            failures.append(f"src-layout: unexpected top-level Rust file src/{entry.name}")
        elif entry.is_dir():
            dirs.add(entry.name)
    unexpected = sorted(dirs - ALLOWED_SRC_DIRS)
    if unexpected:
        failures.append(f"src-layout: undeclared top-level src/ directories: {', '.join(unexpected)}")
    lib_rs = src / "engine/lib.rs"
    if "golden" in dirs and lib_rs.exists():
        lib_text = lib_rs.read_text()
        if not re.search(
            r'#\[cfg\(test\)\]\s*#\[path\s*=\s*"\.\./golden/mod\.rs"\]\s*mod\s+golden;',
            lib_text,
        ):
            failures.append("src-layout: src/golden/ must be mounted under #[cfg(test)] in src/engine/lib.rs")
    return failures


def check_skill_header(skill: Path) -> list[str]:
    """Check the two single-line discovery fields used by KivoDB skills."""
    path = skill / "SKILL.md"
    if not path.is_file():
        return [f"skill-header: missing {path}"]
    lines = path.read_text().splitlines()
    if not lines or lines[0] != "---" or "---" not in lines[1:]:
        return [f"skill-header: missing frontmatter in {path}"]
    header = lines[1:lines.index("---", 1)]
    errors = []
    for key in ("name", "description"):
        values = [line.split(":", 1)[1].strip() for line in header if line.startswith(key + ":")]
        if len(values) != 1 or not values[0].strip("\"' "):
            errors.append(f"skill-header: expected one nonempty {key} in {path}")
            continue
        value = values[0].strip("\"'")
        if key == "name" and (value != skill.name or len(value) > 64
                              or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", value)):
            errors.append(f"skill-header: invalid or mismatched name in {path}")
        if key == "description" and (len(value) > 1024 or value in ("|", ">") or value.startswith("#")):
            errors.append(f"skill-header: expected a single-line description of at most 1024 characters in {path}")
    return errors


def check_skill_parity(root: Path) -> list[str]:
    failures = []
    for entry in ("CLAUDE.md", "GEMINI.md"):
        path = root / entry
        if not path.is_file() or "@AGENTS.md" not in path.read_text().splitlines():
            failures.append(f"skill-parity: {entry} must import @AGENTS.md")
    skills_dir = root / ".agents/skills"
    claude_skills = root / ".claude/skills"
    agents_md = root / "AGENTS.md"
    if not skills_dir.is_dir() or not agents_md.is_file():
        return failures + ["skill-parity: missing .agents/skills or AGENTS.md"]
    declared = sorted(entry.name for entry in skills_dir.iterdir() if entry.is_dir())
    agents_text = agents_md.read_text()
    for name in declared:
        failures.extend(check_skill_header(skills_dir / name))
        expected_ref = f".agents/skills/{name}/SKILL.md"
        if expected_ref not in agents_text:
            failures.append(f"skill-parity: AGENTS.md does not list {expected_ref}")
    actual_links = {entry.name: entry for entry in claude_skills.iterdir()} if claude_skills.is_dir() else {}
    for name in declared:
        expected_target = f"../../.agents/skills/{name}"
        link = actual_links.get(name)
        if link is None:
            failures.append(f"skill-parity: missing .claude/skills/{name} symlink")
        elif not link.is_symlink():
            failures.append(f"skill-parity: .claude/skills/{name} is not a symlink")
        elif link.readlink().as_posix() != expected_target:
            failures.append(
                f"skill-parity: .claude/skills/{name} points to {link.readlink().as_posix()}, "
                f"expected {expected_target}"
            )
        elif not link.exists():
            failures.append(f"skill-parity: broken symlink .claude/skills/{name}")
    for name in sorted(set(actual_links) - set(declared)):
        failures.append(f"skill-parity: extra entry .claude/skills/{name} has no .agents/skills/{name}/SKILL.md")
    return failures


def check_cargo_hooks(root: Path) -> list[str]:
    failures = []
    wrapper = root / ".agents/bin/cargo"
    if not wrapper.is_file() or not os.access(wrapper, os.X_OK):
        failures.append("cargo-hook: missing or non-executable .agents/bin/cargo")
    script = ".agents/hooks/cargo-gc.py"
    if not (root / script).is_file():
        failures.append(f"cargo-hook: missing {script}")

    git_root = "$(git rev-parse --show-toplevel)"
    registrations = [
        (".codex/hooks.json", "PreToolUse", "^Bash$", git_root),
        (".claude/settings.json", "SessionStart", None, "$CLAUDE_PROJECT_DIR"),
        (".gemini/settings.json", "BeforeTool", "^run_shell_command$", git_root),
    ]
    for path, event, matcher, directory in registrations:
        expected = f'python3 "{directory}/{script}"'
        try:
            groups = json.loads((root / path).read_text())["hooks"][event]
            matches = [
                hook for group in groups if group.get("matcher") == matcher
                for hook in group["hooks"]
                if hook.get("type") == "command" and hook.get("command") == expected
            ]
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            failures.append(f"cargo-hook: cannot read {path} for {event}: {error}")
            continue
        if len(matches) != 1:
            failures.append(f"cargo-hook: {path} must register {script} once for {event}")
    return failures


def check_doc_references(root: Path) -> list[str]:
    failures = []
    seen: set[Path] = set()
    doc_files: list[Path] = []
    for pattern in DOC_GLOBS:
        for path in sorted(root.glob(pattern)):
            if path.is_file() and path not in seen:
                seen.add(path)
                doc_files.append(path)

    for doc in doc_files:
        rel_doc = doc.relative_to(root).as_posix()
        text = doc.read_text()
        # Strip fenced code blocks before scanning prose links and inline code paths.
        prose = re.sub(r"```[\s\S]*?```", "", text)

        # 1. Markdown links: [label](target)
        for match in re.finditer(r"\[[^\]]+\]\(([^)\s]+)\)", prose):
            raw_target = match.group(1)
            if raw_target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            target_path = raw_target.split("#", 1)[0]
            if not target_path or "<" in target_path or "*" in target_path:
                continue
            resolved = (doc.parent / target_path).resolve()
            if not resolved.exists():
                failures.append(f"doc-ref: {rel_doc} broken link ({raw_target})")

        # 2. Inline code repo paths: `src/...`, `test/...`, etc.
        for match in re.finditer(r"`([^`\n]+)`", prose):
            token = match.group(1).strip()
            if " " in token or "*" in token or "<" in token or ">" in token:
                continue
            # Flag concrete gitignored tmp/*.md file references (templates like tmp/<task-name>/... are allowed).
            if re.match(r"^tmp/[A-Za-z0-9_./-]+\.[A-Za-z0-9]+$", token):
                failures.append(f"doc-ref: {rel_doc} references gitignored scratch file `{token}`")
                continue
            if not token.startswith(REPO_PATH_PREFIXES):
                continue
            clean = re.sub(r":\d+(?:-\d+)?$", "", token)
            if not (root / clean).exists():
                failures.append(f"doc-ref: {rel_doc} missing path `{token}`")

    return failures


def check_production_concurrency_guards(root: Path) -> list[str]:
    failures = []
    src = root / "src"
    if not src.exists():
        return []
    for path in sorted(src.rglob("*.rs")):
        rel_src = path.relative_to(src).parts
        if not is_production_rust_file(rel_src):
            continue
        rel = path.relative_to(root).as_posix()
        prod = strip_cfg_test(path.read_text())
        for match in re.finditer(r"\b(?:std::)?thread::spawn\s*\(", prod):
            line = prod.count("\n", 0, match.start()) + 1
            failures.append(f"concurrency-guard: {rel}:{line} calls thread::spawn in production code")
        if rel not in ALLOWED_CATCH_UNWIND:
            for match in re.finditer(r"\bcatch_unwind\s*\(", prod):
                line = prod.count("\n", 0, match.start()) + 1
                failures.append(
                    f"concurrency-guard: {rel}:{line} calls catch_unwind outside reviewed allowlist"
                )
    return failures


def check_top_level_boundaries(root: Path) -> list[str]:
    failures = []
    src = root / "src"
    if not src.exists():
        return []
    for path in sorted(src.rglob("*.rs")):
        rel_src = path.relative_to(src).parts
        if not is_production_rust_file(rel_src):
            continue
        owner = Path(rel_src[1]).stem if rel_src[0] == "engine" else rel_src[0]
        rule = TOP_LEVEL_BOUNDARIES.get(owner)
        if rule is None:
            continue
        rel = path.relative_to(root).as_posix()
        source = path.read_text()
        if declaration := BOUNDARY_COMPATIBILITY.get(rel):
            source = source.replace(declaration, " " * len(declaration))
        prod = strip_cfg_test(source)

        for ext in sorted(rule.get("forbid_external", set())):
            for match in re.finditer(rf"\b{re.escape(ext)}\b", prod):
                line = prod.count("\n", 0, match.start()) + 1
                failures.append(f"boundary: {rel}:{line} {owner} -> external `{ext}`")

        for group in re.finditer(r"\bcrate::\{([^{}]*)\}", prod):
            line = prod.count("\n", 0, group.start()) + 1
            for item in re.finditer(r"(?:^|,)\s*([a-z_]\w*)", group.group(1)):
                dep = item.group(1)
                if dep == owner:
                    continue
                if "allow" in rule and dep not in rule["allow"]:
                    failures.append(f"boundary: {rel}:{line} grouped import {owner} -> {dep}")
                elif dep in rule.get("forbid", set()):
                    failures.append(f"boundary: {rel}:{line} grouped import {owner} -> {dep}")

        for match in re.finditer(r"\bcrate::([a-z_]\w*)", prod):
            dep = match.group(1)
            if dep == owner:
                continue
            line = prod.count("\n", 0, match.start()) + 1
            if "allow" in rule and dep not in rule["allow"]:
                failures.append(f"boundary: {rel}:{line} {owner} -> {dep}")
            elif dep in rule.get("forbid", set()):
                failures.append(f"boundary: {rel}:{line} {owner} -> {dep}")
    return failures


def check(root: Path = ROOT) -> list[str]:
    failures = []
    failures.extend(check_no_unstable_features(root))
    failures.extend(check_arrow_versions(root))
    failures.extend(check_src_layout(root))
    failures.extend(check_top_level_boundaries(root))
    failures.extend(check_skill_parity(root))
    failures.extend(check_cargo_hooks(root))
    failures.extend(check_doc_references(root))
    failures.extend(check_production_concurrency_guards(root))
    return failures


def main() -> int:
    failures = check(ROOT)
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print("Repository invariant check passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
