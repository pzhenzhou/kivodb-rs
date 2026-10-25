#!/usr/bin/env python3
"""Tabulate real-path compaction measurements (CP-D-02).

Reads `REAL,case,arm,workload,scope,metric,value` lines from a baseline log and
a candidate log and prints one Markdown table per case: baseline value, new
value, absolute and relative change. Deterministic counters are compared
exactly; timing rows (scope `timing`) are printed as median and range.

Each side can be several comma-separated logs of repeated runs. The table
then shows the median and, in brackets, the range over the runs; the change is
between the medians.

Example:
  cp-d-summary.py --arm policy base/run1/real.log,base/run2/real.log new/run1/real.log
"""
import argparse
from collections import defaultdict
from pathlib import Path


def load(paths):
    runs = defaultdict(list)
    sources = set()
    for path in paths.split(','):
        for line in Path(path).read_text().splitlines():
            if line.startswith('SOURCE,'):
                sources.add(line)
            if not line.startswith('REAL,'):
                continue
            _, case, arm, workload, scope, metric, value = line.split(',')
            runs[(case, arm, workload, scope, metric)].append(float(value))
    return ' '.join(sorted(sources)), runs


def median(values):
    ordered = sorted(values)
    return ordered[len(ordered) // 2]


def show(values):
    if values is None:
        return '-'
    if len(values) == 1 or min(values) == max(values):
        return f'{values[0]:.6g}'
    return f'{median(values):.6g} [{min(values):.6g}–{max(values):.6g}]'


def change(old, new):
    if old == new:
        return 'same'
    delta = new - old
    if old == 0:
        return f'{delta:+.4g}'
    return f'{delta:+.4g} ({delta / abs(old):+.1%})'


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--arm', default='policy')
    parser.add_argument('--scope', action='append', help='only these scopes (repeatable)')
    parser.add_argument('--metric', action='append', help='only metrics containing this text (repeatable)')
    parser.add_argument('before')
    parser.add_argument('after')
    args = parser.parse_args()
    source_before, before = load(args.before)
    source_after, after = load(args.after)
    print(f'- Baseline: `{source_before}` ({args.before})')
    print(f'- New: `{source_after}` ({args.after})')
    tables = defaultdict(list)
    for key in sorted(set(before) | set(after)):
        case, arm, workload, scope, metric = key
        if arm != args.arm or scope.startswith('sample'):
            continue
        if args.scope and scope not in args.scope:
            continue
        if args.metric and not any(text in metric for text in args.metric):
            continue
        old, new = before.get(key), after.get(key)
        if old is None or new is None:
            text = 'missing'
        else:
            text = change(median(old), median(new))
        tables[case].append(f'| {workload} | {scope} | {metric} | {show(old)} | {show(new)} | {text} |')
    for case, rows in tables.items():
        print(f'\n### {case}\n')
        print('| Workload | Scope | Metric | Baseline | New | Change |')
        print('|---|---|---|---|---|---|')
        print('\n'.join(rows))


if __name__ == '__main__':
    main()
