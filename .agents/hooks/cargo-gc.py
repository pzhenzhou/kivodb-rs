"""Put the repository's Cargo wrapper on the agent's PATH when GC is available."""

import json
import os
from pathlib import Path
import re
import shlex
import shutil
import sys


def main():
    if not shutil.which("cargo-gc"):
        return
    event = json.load(sys.stdin)
    name = event["hook_event_name"]
    directory = Path(__file__).resolve().parents[1] / "bin"
    prefix = f'export PATH={shlex.quote(str(directory))}:"$PATH"\n'

    # Claude Code loads the file before each shell command in this session.
    if name == "SessionStart":
        if env_file := os.environ.get("CLAUDE_ENV_FILE"):
            with open(env_file, "a") as stream:
                stream.write(prefix)
        return

    # Keep shell quoting, pipelines and heredocs intact. The wrapper dispatches
    # only real Cargo invocations, including those inside the project scripts.
    command = event["tool_input"]["command"]
    if not re.search(r"\b(?:cargo[ \t]+\w|make[ \t]+[^\n]*\be2e\b|e2e-s3\.sh\b|cp-d-measure\.sh\b)", command):
        return
    updated = {"command": prefix + command}
    if name == "BeforeTool" and event["tool_name"] == "run_shell_command":
        output = {"tool_input": updated}
    elif name == "PreToolUse" and event["tool_name"] == "Bash":
        output = {"hookEventName": name, "permissionDecision": "allow", "updatedInput": updated}
    else:
        return
    json.dump({"hookSpecificOutput": output}, sys.stdout)


if __name__ == "__main__":
    main()
