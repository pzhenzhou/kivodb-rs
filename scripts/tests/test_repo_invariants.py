"""Mutation and acceptance tests for scripts/check-repo-invariants.py."""

import importlib.util
from pathlib import Path
import shutil
import tempfile
import unittest


SPEC = importlib.util.spec_from_file_location(
    "repo_invariants", Path(__file__).resolve().parents[1] / "check-repo-invariants.py"
)
INVARIANTS = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(INVARIANTS)


def make_minimal_repo(root: Path) -> None:
    for directory in ("catalog", "cmd", "common", "engine", "golden", "object_store"):
        (root / "src" / directory).mkdir(parents=True)
    (root / "src/engine/lib.rs").write_text(
        '#[cfg(test)]\n#[path = "../golden/mod.rs"]\nmod golden;\n'
    )
    (root / "Cargo.toml").write_text(
        '[dependencies]\narrow-array = { version = "=59.3.0" }\narrow-buffer = "=59.3.0"\n'
        'parquet-variant = { version = "=59.3.0" }\n'
    )
    (root / ".agents/skills/demo").mkdir(parents=True)
    (root / ".agents/skills/demo/SKILL.md").write_text("---\nname: demo\ndescription: Review a demo.\n---\n# Demo\n")
    (root / ".claude/skills").mkdir(parents=True)
    (root / ".claude/skills/demo").symlink_to("../../.agents/skills/demo")
    for entry in ("CLAUDE.md", "GEMINI.md"):
        (root / entry).write_text("@AGENTS.md\n")
    (root / "AGENTS.md").write_text("[demo](.agents/skills/demo/SKILL.md)\n")
    for path in (".agents/hooks/cargo-gc.py", ".agents/bin/cargo", ".codex/hooks.json",
                 ".claude/settings.json", ".gemini/settings.json"):
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(INVARIANTS.ROOT / path, root / path)


class RepoInvariantsTest(unittest.TestCase):
    def test_rejects_broken_cargo_hook_registrations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            (root / ".codex/hooks.json").write_text("{")
            (root / ".claude/settings.json").unlink()
            gemini = root / ".gemini/settings.json"
            gemini.write_text(gemini.read_text().replace("run_shell_command", "read_file"))
            (root / ".agents/bin/cargo").chmod(0o644)
            (root / ".agents/hooks/cargo-gc.py").unlink()
            errors = INVARIANTS.check(root)
            for path in (".codex/hooks.json", ".claude/settings.json", ".gemini/settings.json",
                         ".agents/bin/cargo", ".agents/hooks/cargo-gc.py"):
                self.assertTrue(any(path in error for error in errors), errors)

    def test_clean_minimal_repo_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            self.assertEqual(INVARIANTS.check(root), [])

    def test_rejects_unstable_feature_attribute(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            (root / "src/engine/bad.rs").write_text("#![feature(never_type)]\n")
            failures = INVARIANTS.check(root)
            self.assertTrue(any("unstable-feature" in f for f in failures), failures)

    def test_rejects_mismatched_arrow_versions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            (root / "Cargo.toml").write_text(
                '[dependencies]\narrow-array = "=59.3.0"\narrow-buffer = "=58.0.0"\n'
            )
            failures = INVARIANTS.check(root)
            self.assertTrue(any("arrow-version" in f for f in failures), failures)

    def test_rejects_loose_src_file_and_ungated_golden(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            (root / "src/loose.rs").write_text("fn x() {}\n")
            (root / "src/engine/lib.rs").write_text('#[path = "../golden/mod.rs"]\nmod golden;\n')
            failures = INVARIANTS.check(root)
            self.assertTrue(any("loose.rs" in f for f in failures), failures)
            self.assertTrue(any("golden" in f for f in failures), failures)

    def test_rejects_missing_skill_symlink_and_agents_entry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            (root / ".agents/skills/extra").mkdir(parents=True)
            (root / ".agents/skills/extra/SKILL.md").write_text("# Extra\n")
            failures = INVARIANTS.check(root)
            self.assertTrue(any("missing .claude/skills/extra" in f for f in failures), failures)
            self.assertTrue(any("AGENTS.md does not list" in f for f in failures), failures)

    def test_rejects_missing_or_inconsistent_skill_metadata(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            skill = root / ".agents/skills/demo/SKILL.md"
            for header in ("", "name: wrong\ndescription: Example", "name: demo\ndescription: ",
                           "name: demo\nname: demo\ndescription: Example",
                           "name: demo\ndescription: " + "x" * 1025):
                skill.write_text(f"---\n{header}\n---\n# Demo\n")
                with self.subTest(header=header):
                    self.assertTrue(INVARIANTS.check_skill_parity(root))
            skill.unlink()
            self.assertTrue(INVARIANTS.check_skill_parity(root))

    def test_rejects_missing_imports_and_broken_gemini_links(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            (root / "GEMINI.md").write_text("[gone](gone.md)\n")
            (root / "CLAUDE.md").unlink()
            failures = INVARIANTS.check(root)
            for message in ("GEMINI.md", "CLAUDE.md", "gone.md"):
                self.assertTrue(any(message in f for f in failures), failures)

    def test_rejects_broken_doc_links_and_scratch_tmp_refs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            (root / "docs").mkdir()
            (root / "docs/a.md").write_text(
                "See [missing](missing.md), `src/does_not_exist.rs`, and `tmp/old-notes.md`.\n"
                "Template `tmp/<task-name>/progress.md` is fine.\n"
            )
            failures = INVARIANTS.check(root)
            self.assertTrue(any("broken link" in f for f in failures), failures)
            self.assertTrue(any("missing path" in f for f in failures), failures)
            self.assertTrue(any("gitignored scratch file" in f for f in failures), failures)
            self.assertFalse(any("<task-name>" in f for f in failures), failures)

    def test_rejects_prod_thread_spawn_and_unreviewed_catch_unwind_but_allows_tests(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            (root / "src/engine/ok.rs").write_text(
                "#[cfg(test)]\nmod tests {\n  fn t() { std::thread::spawn(|| {}); }\n}\n"
            )
            self.assertEqual(INVARIANTS.check(root), [])

            (root / "src/engine/bad.rs").write_text(
                "fn run() {\n"
                "    let _ = std::thread::spawn(|| {});\n"
                "    let _ = std::panic::catch_unwind(|| {});\n"
                "}\n"
            )
            failures = INVARIANTS.check(root)
            self.assertTrue(any("thread::spawn" in f for f in failures), failures)
            self.assertTrue(any("catch_unwind" in f for f in failures), failures)

    def test_top_level_boundaries_reject_forbidden_direct_and_grouped_imports(self):
        cases = [
            ("src/common/bad.rs", "use crate::catalog::Table;\n", "common -> catalog"),
            ("src/common/bad.rs", "use datafusion::prelude::*;\n", "external `datafusion`"),
            ("src/object_store/bad.rs", "use crate::format::ObjectRef;\n", "object_store -> format"),
            ("src/catalog/bad.rs", "use crate::write::Table;\n", "catalog -> write"),
            ("src/engine/storage/mod.rs", "use crate::write::Table;\n", "storage -> write"),
            (
                "src/engine/storage/mod.rs",
                "use crate::{write, checkpoint};\n",
                "grouped import storage -> write",
            ),
        ]
        for rel_path, source, expected in cases:
            with self.subTest(rel_path=rel_path, expected=expected):
                with tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    make_minimal_repo(root)
                    target = root / rel_path
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_text(source)
                    failures = INVARIANTS.check(root)
                    self.assertTrue(any(expected in f for f in failures), failures)

    def test_top_level_boundaries_allow_tests_and_comments_but_not_trailing_prod_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_minimal_repo(root)
            target = root / "src/engine/storage/mod.rs"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(
                'use crate::domain::error::EngineError;\n'
                '// crate::write::Table\n'
                'const TEXT: &str = "crate::write::Table";\n'
                '#[cfg(test)]\n'
                'mod tests { fn fixture() { let _ = "}"; crate::write::fixture(); } }\n'
                '#[cfg(test)]\n'
                'use crate::checkpoint;\n'
            )
            self.assertEqual(INVARIANTS.check(root), [])

            target.write_text(
                '#[cfg(test)] mod tests { fn example() { let _ = "{"; } }\n'
                'use crate::write::Table;\n'
            )
            failures = INVARIANTS.check(root)
            self.assertTrue(any("storage -> write" in f for f in failures), failures)


if __name__ == "__main__":
    unittest.main()
