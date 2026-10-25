#!/usr/bin/env python3
"""Check saved libtest inventories, path migrations, and executed test sets.

Names come from the caller, never from a second hard-coded test registry.
All inputs are local files. This tool does not build or execute tests.
"""

import argparse
import csv
from pathlib import Path
import re
import sys


def require(condition, message):
    if not condition:
        raise ValueError(message)


def inventory(path):
    text = Path(path).read_text()
    names = re.findall(r"^(.+): test$", text, re.MULTILINE)
    require(len(names) == len(set(names)), f"{path}: duplicate test")
    totals = re.findall(r"^(\d+) tests?, \d+ benchmarks?$", text, re.MULTILINE)
    require(len(totals) == 1 and int(totals[0]) == len(names),
            f"{path}: missing or inconsistent inventory summary")
    return set(names)


def selection(args):
    names = inventory(args.list)
    if args.exact is not None:
        require(args.exact in names, f"unknown exact test: {args.exact}")
        names = {args.exact}
    elif args.filter is not None:
        names = {name for name in names if args.filter in name}
    require(names, "selection is empty")
    if args.log:
        text = Path(args.log).read_text()
        # --nocapture can put diagnostic output between the name and status.
        results = re.findall(r"^test (\S+) \.\.\. (?:[^\n]*\n)*?ok$", text, re.MULTILINE)
        summaries = re.findall(
            r"^test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored;.*$",
            text, re.MULTILINE)
        require(len(summaries) == 1, "expected one successful test summary")
        require(tuple(map(int, summaries[0])) == (len(names), 0, 0),
                "executed counts differ from selection")
        require(len(results) == len(set(results)) and set(results) == names,
                "executed test names differ from selection (use --test-threads=1 with --nocapture)")
    print(f"validated {len(names)} tests")


def compare(args):
    before, after = inventory(args.before), inventory(args.after)
    old_ignored, new_ignored = inventory(args.before_ignored), inventory(args.after_ignored)
    require(old_ignored <= before and new_ignored <= after, "ignored inventory is not a subset")
    with Path(args.map).open(newline="") as handle:
        reader = csv.DictReader(handle, delimiter="\t")
        require(reader.fieldnames == ["old_name", "new_name", "ignored"], "invalid map header")
        rows = list(reader)
    mapping = {row["old_name"]: row["new_name"] for row in rows}
    require(len(mapping) == len(rows) == len(set(mapping.values())), "map is not one-to-one")
    for row in rows:
        old, new = row["old_name"], row["new_name"]
        require(old in before and new in after and old != new, f"invalid mapping: {row}")
        require(row["ignored"] in ("true", "false"), "ignored must be true or false")
        require((old in old_ignored) == (new in new_ignored) == (row["ignored"] == "true"),
                f"ignored attribute changed: {old}")
    require(set(mapping) == before - after and set(mapping.values()) == after - before,
            "name differences do not exactly match map")
    require(len(before) == len(after) and len(old_ignored) == len(new_ignored), "count changed")
    remap = lambda names: {mapping.get(name, name) for name in names}
    require(remap(old_ignored) == new_ignored, "ignored set changed")
    for value in args.filter:
        old_set = {name for name in before if value in name}
        new_set = {name for name in after if value in name}
        require(old_set and remap(old_set) == new_set, f"filter changed or empty: {value}")
    print(f"validated {len(before)} tests, {len(old_ignored)} ignored, {len(rows)} moves")


def references(args):
    names = inventory(args.list)
    count = 0
    for filename in args.file:
        text = Path(filename).read_text().replace("\\\n", " ")
        assignments = {}
        for variable, value in re.findall(r"\b(\w+)=([\w]+(?:::[\w]+)+)", text):
            assignments.setdefault(variable, set()).add(value)
        for number, line in enumerate(text.splitlines(), 1):
            if "--exact" not in line:
                continue
            candidates = set(re.findall(r"\b\w+(?:::\w+)+", line))
            for variable in re.findall(r"\$(\w+)", line):
                candidates.update(assignments.get(variable, set()))
            placeholders = re.findall(r"<[^>]+>", line)
            if placeholders:
                print(f"template {filename}:{number}: {', '.join(placeholders)}")
            require(candidates or placeholders,
                    f"{filename}:{number}: unresolved --exact reference")
            for name in candidates:
                require(name in names, f"{filename}:{number}: unknown test {name}")
                count += 1
    print(f"validated {count} exact references")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    select = commands.add_parser("select")
    select.add_argument("--list", required=True)
    choices = select.add_mutually_exclusive_group()
    choices.add_argument("--exact")
    choices.add_argument("--filter")
    select.add_argument("--log")
    select.set_defaults(run=selection)
    diff = commands.add_parser("compare")
    for name in ("before", "after", "before-ignored", "after-ignored", "map"):
        diff.add_argument(f"--{name}", required=True)
    diff.add_argument("--filter", action="append", default=[])
    diff.set_defaults(run=compare)
    refs = commands.add_parser("references")
    refs.add_argument("--list", required=True)
    refs.add_argument("--file", action="append", required=True)
    refs.set_defaults(run=references)
    args = parser.parse_args()
    try:
        args.run(args)
    except (ValueError, OSError) as error:
        print(f"test path check failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
