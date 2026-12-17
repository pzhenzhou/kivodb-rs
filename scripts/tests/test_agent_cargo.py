"""Exercise the project hook with an isolated Cargo installation."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class AgentCargoTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.bin = Path(temp.name)
        for tool in ("python3", "git", "sh"):
            (self.bin / tool).symlink_to(shutil.which(tool))
        cargo = self.bin / "cargo"
        cargo.write_text('#!/bin/sh\nprintf "<%s>" "$@"\nexit 17\n')
        cargo.chmod(0o755)
        self.env = dict(os.environ, PATH=str(self.bin))
        self.env_file = self.bin / "session.env"
        self.env["CLAUDE_ENV_FILE"] = str(self.env_file)
        self.env["CLAUDE_PROJECT_DIR"] = str(ROOT)

    def rewrite(self, command, client="codex"):
        config, event_name, tool = {
            "codex": (".codex/hooks.json", "PreToolUse", "Bash"),
            "claude": (".claude/settings.json", "SessionStart", None),
            "gemini": (".gemini/settings.json", "BeforeTool", "run_shell_command"),
        }[client]
        groups = json.loads((ROOT / config).read_text())["hooks"][event_name]
        hook = next(h for group in groups for h in group["hooks"] if "cargo-gc.py" in h["command"])
        event = {"hook_event_name": event_name}
        if tool:
            event.update(tool_name=tool, tool_input={"command": command})
        result = subprocess.run(
            hook["command"], shell=True, cwd=ROOT / "scripts", env=self.env,
            input=json.dumps(event), text=True, capture_output=True, check=True,
        )
        if client == "claude" and self.env_file.exists():
            self.assertEqual(result.stdout, "")
            return self.env_file.read_text() + command
        if not result.stdout.strip():
            return command
        output = json.loads(result.stdout)["hookSpecificOutput"]
        if client == "gemini":
            self.assertNotIn("permissionDecision", output)
            return output["tool_input"]["command"]
        self.assertEqual(output["hookEventName"], "PreToolUse")
        self.assertEqual(output["permissionDecision"], "allow")
        return output["updatedInput"]["command"]

    def test_missing_gc_leaves_command_unchanged(self):
        command = "cargo build --locked && cargo test --locked"
        for client in ("codex", "claude", "gemini"):
            with self.subTest(client=client):
                self.assertEqual(self.rewrite(command, client), command)
        self.assertFalse(self.env_file.exists())

    def test_all_clients_dispatch_through_the_same_wrapper(self):
        (self.bin / "cargo-gc").symlink_to(self.bin / "cargo")
        self.env_file.write_text("export EXISTING=kept\n")
        for client in ("codex", "claude", "gemini"):
            with self.subTest(client=client):
                command = self.rewrite("cargo test --locked -- 'a b'", client)
                self.assertIn(str(ROOT / ".agents/bin"), command)
                self.check_command(command, "<gc><test><--locked><--><a b>")
        self.assertTrue(self.env_file.read_text().startswith("export EXISTING=kept\n"))

    def test_hook_scope(self):
        (self.bin / "cargo-gc").symlink_to(self.bin / "cargo")
        for command in ("make e2e", "sh scripts/e2e-s3.sh rust", "scripts/cp-d-measure.sh matrix"):
            self.assertNotEqual(self.rewrite(command), command)
        for client in ("codex", "gemini"):
            for command in ("git status", "command -v cargo", "make help"):
                self.assertEqual(self.rewrite(command, client), command)

    def check_command(self, command, expected):
        result = subprocess.run(
            command, shell=True, cwd=ROOT, env=self.env,
            capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(result.returncode, 17, result.stderr)
        self.assertEqual(result.stdout, expected)

    def test_dispatch_and_exit_status(self):
        (self.bin / "cargo-gc").symlink_to(self.bin / "cargo")
        cases = [
            ("cargo check && echo ok", "<gc><check>"),
            ('PATH="/extra:$PATH" cargo clippy -- -D warnings', "<gc><clippy><--><-D><warnings>"),
            ("cargo fmt; cargo bench --locked", "<fmt><gc><bench><--locked>"),
            ("sh -c 'cargo build --release'", "<gc><build><--release>"),
            ("cargo fmt --check", "<fmt><--check>"),
            ("cargo gc build", "<gc><build>"),
            ("cd / && cargo build", "<build>"),
        ]
        for command, expected in cases:
            with self.subTest(command=command):
                self.check_command(self.rewrite(command), expected)
