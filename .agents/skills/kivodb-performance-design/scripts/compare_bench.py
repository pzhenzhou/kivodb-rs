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
import copy
import json
from pathlib import Path
import sys

DELIVERY = ('ram', 'shared', 'disk', 'origin')
TRANSPORT = ('get', 'put', 'head', 'delete', 'list', 'other', 'get_body_bytes',
             'put_attempt_bytes', 'put_success_bytes', 'http_4xx', 'http_429',
             'http_5xx', 'transport_errors', 'body_errors', 'sdk_transport_retries')
SETTINGS_PATHS = {'schema', 'workload', 'output', 'local_root', 'engine_config'}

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
    ('checkpoint_cut_endpoint_us', False),
    ('checkpoint_prepare_columns_us', False),
    ('checkpoint_sort_other_us', False),
    ('query_read_retry_attempts', False),
    *((f's3_{key}', False) for key in TRANSPORT),
    *((f'cache_delivery_{key}_bytes', key == 'ram') for key in DELIVERY),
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
        return value
    if isinstance(value, list) and value and all(isinstance(x, (int, float)) for x in value):
        return sum(value)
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
    old, new = before, after
    if old == new:
        return f'{cell} (1.00x)'
    if higher_is_better:
        return f'{cell} ({new / old:.2f}x)' if old > 0 else cell
    return f'{cell} ({old / new:.2f}x)' if new > 0 else cell


def counter(boundary, field):
    if field.startswith('s3_'):
        pools = boundary.get('s3_transport', {})
        return numeric_total([pool.get(field[3:]) for pool in pools.values()])
    if field.startswith('cache_delivery_'):
        index = DELIVERY.index(field.removeprefix('cache_delivery_').removesuffix('_bytes'))
        owners = boundary.get('cache_delivery_bytes', {})
        return numeric_total([v[index] if len(v) > index else None for v in owners.values()])
    return numeric_total(boundary.get(field))


def boundary_delta(round_obj, field):
    if field == 'checkpoint_sort_other_us':
        parts = [boundary_delta(round_obj, 'checkpoint_' + name + '_us')
                 for name in ('sort_winners', 'cut_endpoint', 'prepare_columns')]
        if None in parts:
            return None
        remaining = parts[0] - parts[1] - parts[2]
        return remaining if remaining >= 0 else None
    start = counter(round_obj.get('start', {}), field)
    after = counter(round_obj.get('after_drain', {}), field)
    if start is None or after is None or after < start:
        return None
    return after - start


def normalized_engine_config(report):
    """Match the benchmark hash input, including the configured S3 namespace."""
    config = copy.deepcopy(report.get('engine_config'))
    if not isinstance(config, dict):
        return config
    for path in ('wal.dir', 'checkpoint.directory', 'query.cache.disk_dir', 'query.spill.dir'):
        parent = config
        *parts, key = path.split('.')
        for part in parts:
            parent = parent.get(part) if isinstance(parent, dict) else None
        if isinstance(parent, dict):
            parent.pop(key, None)
    s3 = config.get('s3')
    if isinstance(s3, dict) and isinstance(s3.get('prefix'), str) and report.get('run_id'):
        stem, separator, tail = s3['prefix'].rstrip('/').rpartition('/')
        if tail == report['run_id']:
            s3['prefix'] = stem + separator
    return config


MISSING = object()


def differences(left, right, key):
    if isinstance(left, dict) and isinstance(right, dict):
        for name in sorted(left.keys() | right.keys()):
            yield from differences(left.get(name, MISSING), right.get(name, MISSING), f'{key}.{name}')
    elif type(left) is not type(right) or json.dumps(left, sort_keys=True) != json.dumps(right, sort_keys=True):
        def show(value):
            return '<missing>' if value is MISSING else json.dumps(value, sort_keys=True)
        yield f'{key} differs ({show(left)} vs {show(right)})'


def check_compatibility(before, after):
    warnings = []
    for key in ('run_kind', 'schema_sha256', 'workload_sha256'):
        if before.get(key) != after.get(key):
            warnings.append(f'{key} differs ({before.get(key)} vs {after.get(key)})')
    for key in ('engine_config', 'settings'):
        values = []
        for report in (before, after):
            value = report.get(key)
            if key == 'engine_config':
                value = normalized_engine_config(report)
            elif isinstance(value, dict):
                value = {k: v for k, v in value.items() if k not in SETTINGS_PATHS}
            values.append(value)
        if not all(isinstance(v, dict) for v in values):
            warnings.append(f'{key} unavailable or invalid. Cannot verify compatibility.')
        warnings.extend(differences(*values, key))
    return warnings


def latency_cells(before, after):
    cells = [fmt_change(before.get('latency', {}).get(key), after.get('latency', {}).get(key))
             for key in ('p50_us', 'p90_us', 'p95_us', 'p99_us')]
    cells.append(fmt_change(before.get('engine_latency', {}).get('p99_us'),
                            after.get('engine_latency', {}).get('p99_us')))
    return ' | '.join(cells)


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
            print('\n| Operation | completed_in_load (+) | failures (unsent/timeout/adm/err) | p50_us | p90_us | p95_us | p99_us | engine p99_us |')
            print('| --- | --- | --- | --- | --- | --- | --- | --- |')
            for op in op_names:
                ob = ops_b.get(op, {})
                oa = ops_a.get(op, {})
                comp = fmt_change(ob.get('completed_in_load'), oa.get('completed_in_load'), True)
                fail_b = '/'.join(str(ob.get(k, 0)) for k in ('unsent', 'timeouts', 'admission_timeouts', 'errors'))
                fail_a = '/'.join(str(oa.get(k, 0)) for k in ('unsent', 'timeouts', 'admission_timeouts', 'errors'))
                print(f'| {op} | {comp} | {fail_b} -> {fail_a} | {latency_cells(ob, oa)} |')

        qb, qa = rb.get('query_aggregates', {}), ra.get('query_aggregates', {})
        queries = sorted(set(qb) | set(qa))
        if op_prefixes:
            queries = [q for q in queries if f'query/{q}'.startswith(tuple(op_prefixes))]
        if queries:
            print('\n| Query (all policies) | Samples | p50_us | p90_us | p95_us | p99_us | engine p99_us |')
            print('| --- | --- | --- | --- | --- | --- | --- |')
            for q in queries:
                ob, oa = qb.get(q, {}), qa.get(q, {})
                counts = [fmt_number(v.get('latency', {}).get('samples')) for v in (ob, oa)]
                print(f'| {q} | {counts[0]} -> {counts[1]} | {latency_cells(ob, oa)} |')

        stage_rows = []
        for name, higher in STAGE_DELTA_METRICS:
            db = boundary_delta(rb, name) if rb else None
            da = boundary_delta(ra, name) if ra else None
            if db is None and da is None:
                continue
            label = f'{name} (+)' if higher else name
            stage_rows.append(f'| {label} | {fmt_change(db, da, higher)} |')
        if stage_rows:
            print('\n| Stage delta (`after_drain - start`) | before -> after (improvement ratio) |')
            print('| --- | --- |')
            for row in stage_rows:
                print(row)
            print('\nSort winners includes endpoint and column preparation. '
                  'Other includes dispatch, cut or sort, and overlay rebase. '
                  'Freeze can include uploads and exact-directory work. '
                  'HTTP 429 is included in 4xx. S3 totals span all pools.')


if __name__ == '__main__':
    main()
