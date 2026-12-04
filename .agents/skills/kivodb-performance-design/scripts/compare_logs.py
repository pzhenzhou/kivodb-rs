#!/usr/bin/env python3
"""Compare `KIND key=value ...` lines from two profile logs.

Rows are joined on the key fields. Each numeric field prints as
`before -> after (ratio)`. By default `ratio = before / after`, so a ratio above
1 means the candidate reduced cost. Pass `--higher-is-better` for throughput
fields so `ratio = after / before`. Missing rows or fields print as `-`.

Example:
  compare_logs.py --kind F3_BUILD --key distribution,delta \
    --fields build_us,cpu_us,hash_bytes,puts baseline.log candidate.log
"""
import argparse
from decimal import Decimal, InvalidOperation
from pathlib import Path


def parse(path, kind):
    rows = []
    for line in Path(path).read_text().splitlines():
        if not line.startswith(kind + ' '):
            continue
        item = {}
        for term in line.split()[1:]:
            if '=' in term:
                key, value = term.split('=', 1)
                try:
                    value = int(value)
                except ValueError:
                    pass
                item[key] = value
        rows.append(item)
    return rows


def format_change(before, after, higher_is_better=False):
    cell = f'{before if before is not None else "-"} -> {after if after is not None else "-"}'
    if before is None or after is None:
        return cell
    try:
        old, new = Decimal(before), Decimal(after)
    except InvalidOperation:
        return cell
    if not (old.is_finite() and new.is_finite()):
        return cell
    if higher_is_better and old:
        return f'{cell} ({new / old:.1f}x)'
    if not higher_is_better and new:
        return f'{cell} ({old / new:.1f}x)'
    return cell


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--kind', required=True, help='line prefix, for example F3_BUILD')
    parser.add_argument('--key', required=True, help='comma-separated join fields')
    parser.add_argument('--fields', required=True, help='comma-separated numeric fields')
    parser.add_argument('--higher-is-better', default='', help='comma-separated fields where larger values are better')
    parser.add_argument('--where', default='', help='filter, for example filter=none; rows without the field pass')
    parser.add_argument('before')
    parser.add_argument('after')
    args = parser.parse_args()
    keys = args.key.split(',')
    fields = args.fields.split(',')
    higher_fields = {f for f in args.higher_is_better.split(',') if f}
    conditions = dict(c.split('=', 1) for c in args.where.split(',') if c)

    def keep(row):
        # A row without the field passes: the field did not exist in that
        # version (for example `filter` after the filter experiments retired).
        return all(k not in row or str(row[k]) == v for k, v in conditions.items())

    def index(path):
        # A repeated key means the join is ambiguous (for example one row per
        # filter variant). Fail instead of silently keeping one of the rows.
        rows = {}
        for r in parse(path, args.kind):
            if not keep(r):
                continue
            key = tuple(r.get(k) for k in keys)
            if key in rows:
                raise SystemExit(f'{path}: duplicate key {key}; add --key fields or a --where filter')
            rows[key] = r
        if not rows:
            raise SystemExit(f'{path}: no matching {args.kind} records for the selected filters')
        return rows

    before = index(args.before)
    after = index(args.after)
    print('| ' + ' | '.join(keys + fields) + ' |')
    print('| ' + ' | '.join(['---'] * (len(keys) + len(fields))) + ' |')
    for key in sorted(set(before) | set(after), key=str):
        cells = [str(k) for k in key]
        for field in fields:
            a = before.get(key, {}).get(field)
            b = after.get(key, {}).get(field)
            cells.append(format_change(a, b, field in higher_fields))
        print('| ' + ' | '.join(cells) + ' |')


if __name__ == '__main__':
    main()
