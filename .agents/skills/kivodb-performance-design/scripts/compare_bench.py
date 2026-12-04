#!/usr/bin/env python3
"""Compare two `kivodb-bench` `report.json` files (or output directories).

Prints Markdown tables for round throughput and resources, per-operation
completion and latency percentiles, and `after_drain - start` engine stage
deltas. Ratios are directional so a ratio above 1.00x always means improvement:
- lower-is-better metrics (latency, bytes, waits, timeouts, RSS): before / after
- higher-is-better metrics (`+` suffix, such as QPS and rows/s): after / before

Example:
  compare_bench.py tmp/task/base/report.json tmp/task/cand/report.json
"""
import argparse
import json
from pathlib import Path
import sys

ROUND_METRICS = [
    ('queries_per_s', True),
    ('write_rows_per_s', True),
    ('drain_ms', False),
    ('peak_rss_bytes', False),
    ('peak_disk_bytes', False),
    ('process_cpu_seconds', False),
]

STAGE_DELTA_METRICS = [
    ('scan_files', False),
    ('scan_segment_requests', False),
    ('scan_bytes', False),
    ('cache_hit_bytes', True),
    ('cache_miss_bytes', False),
    ('read_blocking_queue_us', False),
    ('write_put_prepare_queue_us', False),
    ('write_put_prepare_cpu_us', False),
    ('write_put_commit_queue_us', False),
    ('write_wal_append_us', False),
    ('write_wal_sync_us', False),
    ('write_mutation_lookup_us', False),
    ('write_mutation_relookups', False),
    ('write_mutation_base_files', False),
    ('write_mutation_base_rows', False),
    ('index_cpu_us', False),
    ('index_base_lookup_us', False),
    ('index_exact_work_wait_us', False),
    ('checkpoint_sort_winners_us', False),
    ('checkpoint_data_encode_us', False),
    ('checkpoint_upload_files_us', False),
    ('checkpoint_overlay_rebase_us', False),
    ('checkpoint_exact_prepare_us', False),
    ('checkpoint_exact_shard_upload_us', False),
    ('upload_attempt_bytes', False),
    ('shred_workspace_skips', False),
]


def resolve_report(target):
    path = Path(target)
    if path.is_file():
        return path
    direct = path / 'report.json'
    if direct.is_file():
        return direct
    nested = sorted(path.glob('*/report.json'))
    if len(nested) == 1:
        return nested[0]
    if len(nested) > 1:
        raise SystemExit(f'{target}: multiple report.json files found; pass one explicitly')
    raise SystemExit(f'{target}: report.json not found')


def numeric_total(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, list) and value and all(isinstance(x, (int, float)) for x in value):
        return float(sum(value))
    return None


def fmt_number(val):
    if val is None:
        return '-'
    if float(val).is_integer():
        return str(int(val))
    return f'{val:.2f}'


def fmt_change(before, after, higher_is_better=False):
    left, right = fmt_number(before), fmt_number(after)
    cell = f'{left} -> {right}'
    if before is None or after is None:
        return cell
    old, new = float(before), float(after)
    if old == new:
        return f'{cell} (1.00x)'
    if higher_is_better:
        return f'{cell} ({new / old:.2f}x)' if old > 0 else cell
    return f'{cell} ({old / new:.2f}x)' if new > 0 else cell


def boundary_delta(round_obj, field):
    start = numeric_total(round_obj.get('start', {}).get(field))
    after = numeric_total(round_obj.get('after_drain', {}).get(field))
    if start is None or after is None:
        return None
    return max(0.0, after - start)


def check_compatibility(before, after):
    warnings = []
    for key in ('run_kind', 'schema_sha256', 'workload_sha256'):
        if before.get(key) != after.get(key):
            warnings.append(f'{key} differs ({before.get(key)} vs {after.get(key)})')
    return warnings


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--round', type=int, default=None, help='compare only this round_id')
    parser.add_argument('--ops', default='', help='comma-separated operation prefixes to include')
    parser.add_argument('before')
    parser.add_argument('after')
    args = parser.parse_args()

    before_path = resolve_report(args.before)
    after_path = resolve_report(args.after)
    before = json.loads(before_path.read_text())
    after = json.loads(after_path.read_text())
    op_prefixes = [prefix for prefix in args.ops.split(',') if prefix]

    print(
        f'Baseline: `{before_path}` (status={before.get("status")}, '
        f'kind={before.get("run_kind")}, cache="{before.get("cache_state")}")'
    )
    print(
        f'Candidate: `{after_path}` (status={after.get("status")}, '
        f'kind={after.get("run_kind")}, cache="{after.get("cache_state")}")'
    )
    for warning in check_compatibility(before, after):
        print(f'WARNING: {warning}', file=sys.stderr)
        print(f'> Warning: {warning}')

    before_rounds = {r['round_id']: r for r in before.get('rounds', [])}
    after_rounds = {r['round_id']: r for r in after.get('rounds', [])}
    round_ids = sorted(set(before_rounds) | set(after_rounds))
    if args.round is not None:
        round_ids = [rid for rid in round_ids if rid == args.round]
    if not round_ids:
        raise SystemExit('no matching rounds found')

    for rid in round_ids:
        rb = before_rounds.get(rid, {})
        ra = after_rounds.get(rid, {})
        print(f'\n### Round {rid} (status: {rb.get("status", "-")} -> {ra.get("status", "-")})')
        if rb.get('planned_trace_sha256') != ra.get('planned_trace_sha256'):
            print('> Warning: `planned_trace_sha256` differs for this round.')

        print('\n| Round metric | before -> after (improvement ratio) |')
        print('| --- | --- |')
        for name, higher in ROUND_METRICS:
            label = f'{name} (+)' if higher else name
            print(f'| {label} | {fmt_change(numeric_total(rb.get(name)), numeric_total(ra.get(name)), higher)} |')

        ops_b = rb.get('operations', {})
        ops_a = ra.get('operations', {})
        op_names = sorted(set(ops_b) | set(ops_a))
        if op_prefixes:
            op_names = [op for op in op_names if any(op.startswith(p) for p in op_prefixes)]
        if op_names:
            print('\n| Operation | completed_in_load (+) | failures (unsent/timeout/adm/err) | p50_us | p99_us | engine p99_us |')
            print('| --- | --- | --- | --- | --- | --- |')
            for op in op_names:
                ob = ops_b.get(op, {})
                oa = ops_a.get(op, {})
                comp = fmt_change(ob.get('completed_in_load'), oa.get('completed_in_load'), True)
                fail_b = '/'.join(str(ob.get(k, 0)) for k in ('unsent', 'timeouts', 'admission_timeouts', 'errors'))
                fail_a = '/'.join(str(oa.get(k, 0)) for k in ('unsent', 'timeouts', 'admission_timeouts', 'errors'))
                p50 = fmt_change(ob.get('latency', {}).get('p50_us'), oa.get('latency', {}).get('p50_us'))
                p99 = fmt_change(ob.get('latency', {}).get('p99_us'), oa.get('latency', {}).get('p99_us'))
                ep99 = fmt_change(ob.get('engine_latency', {}).get('p99_us'), oa.get('engine_latency', {}).get('p99_us'))
                print(f'| {op} | {comp} | {fail_b} -> {fail_a} | {p50} | {p99} | {ep99} |')

        stage_rows = []
        for name, higher in STAGE_DELTA_METRICS:
            db = boundary_delta(rb, name) if rb else None
            da = boundary_delta(ra, name) if ra else None
            if (db or 0) == 0 and (da or 0) == 0:
                continue
            label = f'{name} (+)' if higher else name
            stage_rows.append(f'| {label} | {fmt_change(db, da, higher)} |')
        if stage_rows:
            print('\n| Stage delta (`after_drain - start`) | before -> after (improvement ratio) |')
            print('| --- | --- |')
            for row in stage_rows:
                print(row)


if __name__ == '__main__':
    main()
