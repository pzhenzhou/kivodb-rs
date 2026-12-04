#!/usr/bin/env python3
"""Inspect `kivodb-bench` artifacts, verify contract locks, and maintain `results.tsv`.

Subcommands:
  inspect        Print a compact diagnostic digest of `report.json` (and optional `intervals.jsonl`).
  check-contract Verify that baseline and candidate reports share the locked benchmark contract.
  record         Append one sanitized, tab-separated row to `tmp/<task-name>/results.tsv`.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

LEDGER_COLUMNS = [
    'iter',
    'ref',
    'run_id',
    'verdict',
    'pass_round',
    'target_round',
    'worst_p99_ms',
    'errors',
    'timeouts',
    'unsent',
    'rss_mib',
    'cpu_s',
    'status',
    'hypothesis',
]

TOP_LOCK_KEYS = (
    'run_kind',
    'schema_sha256',
    'workload_sha256',
    'allocator',
)

SETTINGS_LOCK_KEYS = (
    'seed',
    'instance_type',
    'preload_rows',
    'batch_rows',
    'read_qps',
    'write_batches_per_sec',
    'round_seconds',
    'warmup_seconds',
    'steps',
    'policies',
    'query_p99_ms',
    'write_p99_ms',
    'min_completion_percent',
    'rss_limit_mib',
    'local_disk_limit_mib',
)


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


def load_report(target):
    path = resolve_report(target)
    return path, json.loads(path.read_text())


def select_target_round(report, requested_round=None):
    rounds = report.get('rounds') or []
    if not rounds:
        return None
    if requested_round is not None:
        for r in rounds:
            if r.get('round_id') == requested_round:
                return r
        raise SystemExit(f'round {requested_round} not found in report')
    first_fail = report.get('first_failing_round')
    if first_fail is not None:
        for r in rounds:
            if r.get('round_id') == first_fail:
                return r
    return rounds[-1]


def summarize_round(round_obj):
    if not round_obj:
        return {
            'round_id': None,
            'status': '-',
            'worst_op': '-',
            'worst_p99_us': 0,
            'errors': 0,
            'timeouts': 0,
            'admission_timeouts': 0,
            'unsent': 0,
            'rss_mib': 0.0,
            'cpu_s': 0.0,
            'drain_ms': 0,
            'top_ops': [],
            'error_details': Counter(),
        }
    ops = round_obj.get('operations') or {}
    errors = timeouts = adm_timeouts = unsent = 0
    op_p99s = []
    for name, op in ops.items():
        errors += int(op.get('errors') or 0)
        timeouts += int(op.get('timeouts') or 0)
        adm_timeouts += int(op.get('admission_timeouts') or 0)
        unsent += int(op.get('unsent') or 0)
        p99 = (op.get('latency') or {}).get('p99_us')
        ep99 = (op.get('engine_latency') or {}).get('p99_us')
        sp99 = (op.get('scheduling') or {}).get('p99_us')
        if p99 is not None:
            op_p99s.append((int(p99), int(ep99 or 0), int(sp99 or 0), name))
    op_p99s.sort(reverse=True)
    worst_p99_us = op_p99s[0][0] if op_p99s else 0
    worst_op = op_p99s[0][3] if op_p99s else '-'

    error_details = Counter()
    for finding in round_obj.get('findings') or []:
        code = finding.get('code', 'unknown')
        detail = finding.get('detail')
        label = f'{code}: {detail}' if detail else code
        error_details[label] += 1

    rss_bytes = round_obj.get('peak_rss_bytes') or 0
    return {
        'round_id': round_obj.get('round_id'),
        'status': round_obj.get('status', '-'),
        'worst_op': worst_op,
        'worst_p99_us': worst_p99_us,
        'errors': errors,
        'timeouts': timeouts,
        'admission_timeouts': adm_timeouts,
        'unsent': unsent,
        'rss_mib': rss_bytes / (1024 * 1024),
        'cpu_s': float(round_obj.get('process_cpu_seconds') or 0.0),
        'drain_ms': int(round_obj.get('drain_ms') or 0),
        'top_ops': op_p99s[:5],
        'error_details': error_details,
    }


def check_contract_mismatches(baseline, candidate):
    mismatches = []
    for key in TOP_LOCK_KEYS:
        if baseline.get(key) != candidate.get(key):
            mismatches.append(f'{key}: {baseline.get(key)!r} != {candidate.get(key)!r}')
    b_settings = baseline.get('settings') or {}
    c_settings = candidate.get('settings') or {}
    for key in SETTINGS_LOCK_KEYS:
        if b_settings.get(key) != c_settings.get(key):
            mismatches.append(f'settings.{key}: {b_settings.get(key)!r} != {c_settings.get(key)!r}')
    b_rounds = {r.get('round_id'): r for r in baseline.get('rounds') or []}
    c_rounds = {r.get('round_id'): r for r in candidate.get('rounds') or []}
    for rid in sorted(set(b_rounds) & set(c_rounds)):
        bt = b_rounds[rid].get('planned_trace_sha256')
        ct = c_rounds[rid].get('planned_trace_sha256')
        if bt != ct:
            mismatches.append(f'round {rid} planned_trace_sha256: {bt!r} != {ct!r}')
    return mismatches


def inspect_intervals(intervals_path, round_id, top_n):
    path = Path(intervals_path)
    if not path.is_file():
        raise SystemExit(f'{intervals_path}: intervals file not found')
    spikes = []
    total_lines = 0
    with path.open() as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if round_id is not None and obj.get('round_id') != round_id:
                continue
            if obj.get('phase') not in ('load', 'drain', None):
                continue
            total_lines += 1
            ops = obj.get('operations') or {}
            max_p99 = 0
            max_op = '-'
            err_sum = 0
            for name, op in ops.items():
                err_sum += int(op.get('errors') or 0) + int(op.get('timeouts') or 0)
                p99 = (op.get('latency') or {}).get('p99_us') or op.get('max_latency_us') or 0
                if int(p99) > max_p99:
                    max_p99 = int(p99)
                    max_op = name
            res = obj.get('resources') or {}
            rss = res.get('rss_bytes') or 0
            cpu_pct = res.get('host_cpu_percent') or 0.0
            elapsed_s = (obj.get('elapsed_us') or 0) / 1_000_000.0
            spikes.append((err_sum, max_p99, rss, cpu_pct, elapsed_s, obj.get('phase', '-'), max_op))
    spikes.sort(key=lambda row: (row[0], row[1], row[2]), reverse=True)
    return total_lines, spikes[:top_n]


def cmd_inspect(args):
    path, report = load_report(args.report)
    settings = report.get('settings') or {}
    checks = report.get('checks') or {}
    print(f'Report: {path}')
    print(
        f'Run: id={report.get("run_id")} kind={report.get("run_kind")} '
        f'status={report.get("status")} verdict={report.get("capacity_verdict")} '
        f'correctness={checks.get("status")}'
    )
    print(
        f'Rounds: highest_pass={report.get("highest_passing_round")} '
        f'first_fail={report.get("first_failing_round")}'
    )
    print(
        f'Contract: schema={(report.get("schema_sha256") or "-")[:12]} '
        f'workload={(report.get("workload_sha256") or "-")[:12]} '
        f'seed={settings.get("seed")} instance={settings.get("instance_type")} '
        f'allocator={report.get("allocator")}'
    )
    print(
        f'Limits: query_p99_ms={settings.get("query_p99_ms")} '
        f'write_p99_ms={settings.get("write_p99_ms")} '
        f'min_completion={settings.get("min_completion_percent")} '
        f'rss_mib={settings.get("rss_limit_mib")} disk_mib={settings.get("local_disk_limit_mib")}'
    )

    print('\n| Round | Status | Write rows/s | QPS | Drain ms | Worst p99 ms | Err/TO/Adm/Unsent | RSS MiB | CPU s |')
    print('| ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |')
    for r in report.get('rounds') or []:
        s = summarize_round(r)
        fails = f'{s["errors"]}/{s["timeouts"]}/{s["admission_timeouts"]}/{s["unsent"]}'
        print(
            f'| {s["round_id"]} | {s["status"]} | {float(r.get("write_rows_per_s") or 0.0):.1f} | '
            f'{float(r.get("queries_per_s") or 0.0):.2f} | {s["drain_ms"]} | '
            f'{s["worst_p99_us"] / 1000.0:.1f} | {fails} | {s["rss_mib"]:.1f} | {s["cpu_s"]:.1f} |'
        )

    target = select_target_round(report, args.round)
    if target:
        s = summarize_round(target)
        print(f'\nFocus round {s["round_id"]} ({s["status"]}):')
        if s['error_details']:
            print('  Findings summary:')
            for label, count in s['error_details'].most_common(8):
                print(f'    - {count}x {label}')
        if s['top_ops']:
            print('  Top latency operations (p99 / engine_p99 / sched_p99 ms):')
            for p99, ep99, sp99, name in s['top_ops']:
                print(f'    - {name}: {p99 / 1000.0:.1f} / {ep99 / 1000.0:.1f} / {sp99 / 1000.0:.1f} ms')
        tcpu = target.get('thread_cpu_seconds') or {}
        if tcpu:
            parts = ', '.join(f'{k}={float(v):.1f}s' for k, v in sorted(tcpu.items()))
            print(f'  Thread CPU: {parts}')

        if args.intervals:
            total, spikes = inspect_intervals(args.intervals, s['round_id'], args.top_intervals)
            print(f'  Top {len(spikes)} spike intervals (from {total} samples in round {s["round_id"]}):')
            for err_sum, max_p99, rss, cpu_pct, elapsed_s, phase, max_op in spikes:
                print(
                    f'    - t={elapsed_s:.1f}s phase={phase} err+to={err_sum} '
                    f'max_p99={max_p99 / 1000.0:.1f}ms ({max_op}) '
                    f'rss={rss / (1024 * 1024):.1f}MiB host_cpu={float(cpu_pct):.1f}%'
                )


def cmd_check_contract(args):
    b_path, baseline = load_report(args.baseline)
    c_path, candidate = load_report(args.candidate)
    mismatches = check_contract_mismatches(baseline, candidate)
    if mismatches:
        print(f'CONTRACT MISMATCH between {b_path} and {c_path}:', file=sys.stderr)
        for item in mismatches:
            print(f'  - {item}', file=sys.stderr)
        raise SystemExit(1)
    print(f'CONTRACT OK: {c_path} matches locked baseline {b_path}')


def sanitize_tsv(value):
    text = str(value).replace('\t', ' ').replace('\r', ' ').replace('\n', ' ').strip()
    return text if text else '-'


def cmd_record(args):
    _, candidate = load_report(args.report)
    if args.baseline:
        _, baseline = load_report(args.baseline)
        mismatches = check_contract_mismatches(baseline, candidate)
        if mismatches:
            print('CONTRACT MISMATCH (refusing to record as comparable):', file=sys.stderr)
            for item in mismatches:
                print(f'  - {item}', file=sys.stderr)
            raise SystemExit(1)

    target = select_target_round(candidate, args.round)
    s = summarize_round(target)
    pass_round = candidate.get('highest_passing_round')
    row = [
        args.iter,
        args.ref,
        candidate.get('run_id', '-'),
        candidate.get('capacity_verdict') or candidate.get('status') or '-',
        0 if pass_round is None else pass_round,
        '-' if s['round_id'] is None else s['round_id'],
        f'{s["worst_p99_us"] / 1000.0:.1f}',
        s['errors'],
        s['timeouts'],
        s['unsent'],
        f'{s["rss_mib"]:.1f}',
        f'{s["cpu_s"]:.1f}',
        args.status,
        args.hypothesis,
    ]
    line = '\t'.join(sanitize_tsv(v) for v in row) + '\n'

    tsv_path = Path(args.tsv)
    tsv_path.parent.mkdir(parents=True, exist_ok=True)
    write_header = not tsv_path.exists() or tsv_path.stat().st_size == 0
    with tsv_path.open('a') as handle:
        if write_header:
            handle.write('\t'.join(LEDGER_COLUMNS) + '\n')
        handle.write(line)
    print(f'Recorded iteration {args.iter} to {tsv_path}:')
    print(line.rstrip('\n'))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='cmd', required=True)

    p_inspect = sub.add_parser('inspect', help='print compact diagnostic digest of a report')
    p_inspect.add_argument('report', help='report.json file or run output directory')
    p_inspect.add_argument('--round', type=int, default=None, help='focus round_id (default: first failing or last)')
    p_inspect.add_argument('--intervals', default=None, help='optional intervals.jsonl path for spike summary')
    p_inspect.add_argument('--top-intervals', type=int, default=5, help='number of spike intervals to show')
    p_inspect.set_defaults(func=cmd_inspect)

    p_check = sub.add_parser('check-contract', help='verify candidate report matches locked baseline contract')
    p_check.add_argument('baseline', help='baseline report.json or run directory')
    p_check.add_argument('candidate', help='candidate report.json or run directory')
    p_check.set_defaults(func=cmd_check_contract)

    p_rec = sub.add_parser('record', help='append one iteration row to results.tsv')
    p_rec.add_argument('tsv', help='path to tmp/<task-name>/results.tsv')
    p_rec.add_argument('report', help='report.json file or run output directory')
    p_rec.add_argument('--baseline', default=None, help='baseline report.json to enforce contract lock')
    p_rec.add_argument('--iter', required=True, help='iteration number (0 for baseline)')
    p_rec.add_argument('--ref', required=True, help='git commit hash, branch, or patch tag')
    p_rec.add_argument(
        '--status',
        required=True,
        choices=('baseline', 'keep', 'discard', 'probe', 'invalid', 'crash'),
        help='iteration decision',
    )
    p_rec.add_argument('--hypothesis', required=True, help='short falsifiable hypothesis or description')
    p_rec.add_argument('--round', type=int, default=None, help='target round_id to summarize')
    p_rec.set_defaults(func=cmd_record)

    args = parser.parse_args()
    args.func(args)


if __name__ == '__main__':
    main()
