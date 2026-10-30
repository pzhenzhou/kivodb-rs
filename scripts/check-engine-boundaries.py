#!/usr/bin/env python3
"""Check explicit production crate paths against the engine dependency rules.

This is a lexical guard, not Rust name resolution. Compiler checks and review
must still cover relative imports, macro expansions, and reexport use sites.
Test-only items and test fixtures may connect multiple layers.
"""

from pathlib import Path
import re
import sys


ROOT = Path(__file__).resolve().parent.parent
ALLOWED = {
    "common": set(),
    "object_store": {"common"},
    "catalog": {"common", "object_store"},
    "domain": {"common", "object_store"},
    "format": {"common", "domain", "object_store"},
    "resources": {"common", "domain"},
    "api": {"common", "domain"},
    "wal": {"common", "domain", "resources"},
    "authority": {"common", "catalog", "object_store", "format"},
    # Fenced startup evidence remains issued only by authority. Protection
    # accepts that capability, never an arbitrary object identity.
    "protection": {"common", "domain", "format", "resources", "object_store", "authority"},
    "storage": {"common", "domain", "format", "resources", "object_store", "protection"},
    "directory": {"common", "domain", "format", "resources", "object_store"},
    "index": {"common", "domain", "format", "resources", "object_store", "storage", "directory"},
    "visibility": {"common", "domain", "format", "object_store", "storage", "directory", "index", "protection"},
    "checkpoint": {"common", "domain", "format", "resources", "object_store", "storage", "directory", "index", "visibility", "api"},
    "gc": {"common", "domain", "format", "resources", "object_store", "storage", "protection", "catalog"},
}

# This public compatibility export preserves the former adapter path. Storage
# execution must not import directory through this alias or any other path.
COMPATIBILITY = {
    "src/engine/storage/analytics/mod.rs": "pub use crate::directory::bbtree as exact;",
}


def mask_literals(source):
    pattern = r'//[^\n]*|/\*[\s\S]*?\*/|r(\#*)"[\s\S]*?"\1|"(?:\\.|[^"\\])*"'
    return re.sub(pattern, lambda m: re.sub(r"[^\n]", " ", m.group()), source)


def production(source):
    source = mask_literals(source)
    # Remove a cfg(test) item, including inline modules and functions. Balanced
    # braces operate on masked literals, so braces in strings cannot end an item.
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


def check():
    failures = []
    checked = 0
    for path in sorted((ROOT / "src").rglob("*.rs")):
        relative = path.relative_to(ROOT).as_posix()
        parts = path.relative_to(ROOT / "src").parts
        if any("test" in part or "fixture" in part for part in parts):
            continue
        if "sim" in parts or path.name == "profile.rs":
            continue
        owner = Path(parts[1]).stem if parts[0] == "engine" else parts[0]
        if owner not in ALLOWED:
            continue
        source = path.read_text()
        if declaration := COMPATIBILITY.get(relative):
            source = source.replace(declaration, " " * len(declaration))
        source = production(source)
        checked += 1
        paths = list(re.finditer(r"\bcrate::([a-z_]\w*)", source))
        # Also check grouped root imports such as `use crate::{write, index}`.
        for group in re.finditer(r"\bcrate::\{([^{}]*)\}", source):
            for item in re.finditer(r"(?:^|,)\s*([a-z_]\w*)", group[1]):
                dependency = item[1]
                if dependency != owner and dependency not in ALLOWED[owner]:
                    failures.append(f"{relative}: grouped import {owner} -> {dependency}")
        for match in paths:
            dependency = match[1]
            if dependency != owner and dependency not in ALLOWED[owner]:
                line = source.count("\n", 0, match.start()) + 1
                failures.append(f"{relative}:{line}: {owner} -> {dependency}")
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print(f"Engine boundary check passed ({checked} production source files).")
    return 0


if __name__ == "__main__":
    sys.exit(check())
