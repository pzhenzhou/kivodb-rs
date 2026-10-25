#!/usr/bin/env python3
"""Compare two deterministic `MATRIX,arm,workload,scope,metric,value` logs.

Every metric is lower-is-better and is compared exactly: the values come from
fixed seeds, so there is no noise and no tolerance. A row is WORSE when the
candidate value is larger than the baseline value. The exit status is 1 when
any gated metric is worse or missing.

Example:
  compare_matrix.py --arm policy --info published_jobs,checks base.log candidate.log
"""
import argparse
from pathlib import Path


def load(path, arm):
    values = {}
    for line in Path(path).read_text().splitlines():
        if not line.startswith('MATRIX,'):
            continue
        _, line_arm, workload, scope, metric, value = line.strip().split(',')
        if line_arm != arm:
            continue
        key = (workload, scope, metric)
        if key in values:
            raise SystemExit(f'{path}: repeated row {key}')
        values[key] = float(value)
    return values


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--arm', default='policy', help='arm to compare, for example policy or off')
    parser.add_argument('--info', default='', help='comma-separated metrics that are printed but not gated')
    parser.add_argument('--only-changes', action='store_true', help='print only rows that differ')
    parser.add_argument('before')
    parser.add_argument('after')
    args = parser.parse_args()

    informational = {name for name in args.info.split(',') if name}
    before = load(args.before, args.arm)
    after = load(args.after, args.arm)
    if not before:
        raise SystemExit(f'{args.before}: no MATRIX rows for arm {args.arm}')

    worse = 0
    print(f"{'workload':<13} {'scope':<8} {'metric':<18} {'before':>12} {'after':>12} {'verdict':>8}")
    for key in sorted(before):
        workload, scope, metric = key
        if key not in after:
            print(f'{workload:<13} {scope:<8} {metric:<18} {before[key]:>12.4f} {"-":>12} {"MISSING":>8}')
            worse += 1
            continue
        old, new = before[key], after[key]
        if metric in informational:
            verdict = 'info'
        elif new > old:
            verdict = 'WORSE'
            worse += 1
        elif new < old:
            verdict = 'better'
        else:
            verdict = 'same'
        if args.only_changes and old == new:
            continue
        print(f'{workload:<13} {scope:<8} {metric:<18} {old:>12.4f} {new:>12.4f} {verdict:>8}')
    for key in sorted(set(after) - set(before)):
        print(f'new in {args.after}: {key}')
    print(f'gated regressions: {worse}')
    raise SystemExit(1 if worse else 0)


if __name__ == '__main__':
    main()
