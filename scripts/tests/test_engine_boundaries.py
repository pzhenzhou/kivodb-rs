"""Exercise forbidden imports and exclusions in the lexical boundary guard."""
import contextlib
import importlib.util
import io
from pathlib import Path
import tempfile
import unittest


SPEC = importlib.util.spec_from_file_location(
    "boundaries", Path(__file__).resolve().parents[1] / "check-engine-boundaries.py"
)
BOUNDARIES = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BOUNDARIES)


class BoundariesTest(unittest.TestCase):
    def check_source(self, source):
        original = BOUNDARIES.ROOT
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "src/engine/storage/mod.rs"
            path.parent.mkdir(parents=True)
            path.write_text(source)
            output = io.StringIO()
            try:
                BOUNDARIES.ROOT = root
                with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
                    status = BOUNDARIES.check()
            finally:
                BOUNDARIES.ROOT = original
            return status, output.getvalue()

    def test_rejects_direct_and_grouped_runtime_imports(self):
        for source in ("use crate::write::Table;", "use crate::{write, checkpoint};"):
            with self.subTest(source=source):
                status, output = self.check_source(source)
                self.assertEqual(status, 1)
                self.assertIn("storage -> write", output)

    def test_allows_lower_layer_and_ignores_test_only_items(self):
        status, _ = self.check_source('''
            use crate::domain::error::EngineError;
            // crate::write::Table
            const TEXT: &str = "crate::write::Table";
            #[cfg(test)]
            mod tests { fn fixture() { let _ = "}"; crate::write::fixture(); } }
            #[cfg(test)]
            use crate::checkpoint;
        ''')
        self.assertEqual(status, 0)

    def test_does_not_hide_production_item_after_test_module(self):
        status, output = self.check_source('''
            #[cfg(test)] mod tests { fn example() { let _ = "{"; } }
            use crate::write::Table;
        ''')
        self.assertEqual(status, 1)
        self.assertIn("storage -> write", output)


if __name__ == "__main__":
    unittest.main()
