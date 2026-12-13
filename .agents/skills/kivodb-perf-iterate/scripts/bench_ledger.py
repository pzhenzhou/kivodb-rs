#!/usr/bin/env python3
"""Inspect `kivodb-bench` artifacts, verify contract locks, and maintain `results.tsv`.

Subcommands:
  inspect        Print a compact diagnostic digest of `report.json` (and optional `intervals.jsonl`),
                 including normalized per-unit work, stage costs, and background/work-shift lag.
  check-contract Verify that baseline and candidate reports share the locked benchmark contract.
  preflight      Verify git diff respects immutable evaluator files and leaves no `PERF_PROBE:` markers.
  record         Append one sanitized, tab-separated row to `tmp/<task-name>/results.tsv`.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys

LEDGER_COLUMNS = [
    'iter',
    'ref',
    'run_id',
    'verdict',
    'pass_round',
    'target_round',
    'worst_p99_ms',
    'drain_ms',
    'errors',
    'timeouts',
    'unsent',
    'rss_mib',
    'cpu_s',
    'layer',
    'status',
    'evidence',
    'hypothesis',
]

IMMUTABLE_PREFIXES = ('test/bench/workloads/',)
IMMUTABLE_FILES = {'test/bench/mixed/round.rs'}
PROBE_MARKER = 'PERF_PROBE:'

LAYER_CHOICES = ('-', 'baseline', 'probe', 'mechanism', 'layout', 'local', 'cleanup')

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

READ_STAGE_US_FIELDS = (
    ('blocking_q', 'read_blocking_queue_us'),
    ('async_spawn', 'read_async_spawn_to_poll_us'),
)

WRITE_STAGE_US_FIELDS = (
    ('put_prep_q', 'write_put_prepare_queue_us'),
    ('put_prep_cpu', 'write_put_prepare_cpu_us'),
    ('put_commit_q', 'write_put_commit_queue_us'),
    ('commit_decide', 'write_commit_decide_us'),
    ('wal_append', 'write_wal_append_us'),
    ('wal_sync', 'write_wal_sync_us'),
    ('mut_q', 'write_mutation_queue_us'),
    ('mut_prep', 'write_mutation_prepare_us'),
    ('mut_lookup', 'write_mutation_lookup_us'),
    ('mut_merge', 'write_mutation_merge_us'),
)

INDEX_STAGE_US_FIELDS = (
    ('cpu', 'index_cpu_us'),
    ('dispatch', 'index_dispatch_us'),
    ('base_lookup', 'index_base_lookup_us'),
    ('exact_wait', 'index_exact_work_wait_us'),
    ('pub', 'index_publication_us'),
)

CHECKPOINT_STAGE_US_FIELDS = (
    ('build_q', 'checkpoint_build_queue_us'),
    ('sort', 'checkpoint_sort_winners_us'),
    ('encode', 'checkpoint_data_encode_us'),
    ('upload_q', 'checkpoint_upload_cpu_queue_us'),
    ('upload_adm', 'checkpoint_upload_admission_wait_us'),
    ('upload', 'checkpoint_upload_files_us'),
    ('freeze', 'checkpoint_freeze_us'),
    ('rebase', 'checkpoint_overlay_rebase_us'),
    ('exact_prep', 'checkpoint_exact_prepare_us'),
    ('exact_up', 'checkpoint_exact_shard_upload_us'),
    ('exact_inst', 'checkpoint_exact_install_us'),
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


def numeric_total(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, list) and value and all(isinstance(x, (int, float)) for x in value):
        return float(sum(value))
    return None


def boundary_delta(round_obj, field):
    start = numeric_total((round_obj.get('start') or {}).get(field))
    after = numeric_total((round_obj.get('after_drain') or {}).get(field))
    if start is None or after is None:
        return None
    return max(0.0, after - start)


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
            'query_completed': 0,
            'query_rows': 0,
            'write_completed': 0,
            'write_rows': 0,
        }
    ops = round_obj.get('operations') or {}
    errors = timeouts = adm_timeouts = unsent = 0
    query_completed = query_rows = write_completed = write_rows = 0
    op_p99s = []
    for name, op in ops.items():
        errors += int(op.get('errors') or 0)
        timeouts += int(op.get('timeouts') or 0)
        adm_timeouts += int(op.get('admission_timeouts') or 0)
        unsent += int(op.get('unsent') or 0)
        completed = int(op.get('completed') or op.get('completed_in_load') or 0)
        rows = int(op.get('rows') or 0)
        if name.startswith('query/'):
            query_completed += completed
            query_rows += rows
        elif name.startswith('write/'):
            write_completed += completed
            write_rows += rows
        p99 = (op.get('latency') or {}).get('p99_us')
        ep99 = (op.get('engine_latency') or {}).get('p99_us')
        sp99 = (op.get('scheduling') or {}).get('p99_us')
        iwp99 = (op.get('index_wait') or {}).get('p99_us')
        if p99 is not None:
            op_p99s.append((int(p99), int(ep99 or 0), int(sp99 or 0), None if iwp99 is None else int(iwp99), name))
    op_p99s.sort(reverse=True)
    worst_p99_us = op_p99s[0][0] if op_p99s else 0
    worst_op = op_p99s[0][4] if op_p99s else '-'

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
        'query_completed': query_completed,
        'query_rows': query_rows,
        'write_completed': write_completed,
        'write_rows': write_rows,
    }


def fmt_stage_us_group(round_obj, fields):
    parts = []
    for label, key in fields:
        val = boundary_delta(round_obj, key)
        if val is not None and val >= 50.0:
            parts.append(f'{label}={val / 1000.0:.1f}ms')
    return parts


def print_unit_work_and_stages(round_obj, summary):
    # Useful work summary
    start_rows = round_obj.get('start_workload_rows')
    end_rows = round_obj.get('end_workload_rows')
    active_keys = round_obj.get('active_keys')
    work_parts = []
    if start_rows is not None and end_rows is not None:
        work_parts.append(f'rows={start_rows}->{end_rows}')
    if active_keys is not None:
        work_parts.append(f'active_keys={active_keys}')
    if summary['query_completed']:
        work_parts.append(f'queries={summary["query_completed"]} (ret_rows={summary["query_rows"]})')
    if summary['write_completed']:
        work_parts.append(f'write_batches={summary["write_completed"]} (write_rows={summary["write_rows"]})')
    if work_parts:
        print(f'  Useful work: {", ".join(work_parts)}')

    # Normalized per-unit work
    q_cnt = summary['query_completed']
    if q_cnt > 0:
        q_parts = []
        for label, key, scale, unit in (
            ('files/q', 'scan_files', 1.0, ''),
            ('opens/q', 'scan_opens', 1.0, ''),
            ('segs/q', 'scan_segment_requests', 1.0, ''),
            ('scan/q', 'scan_bytes', 1024.0, 'KiB'),
            ('crc/q', 'scan_crc_bytes', 1024.0, 'KiB'),
            ('tail_chunks/q', 'tail_chunks', 1.0, ''),
        ):
            val = boundary_delta(round_obj, key)
            if val is not None:
                q_parts.append(f'{label}={val / (q_cnt * scale):.2f}{unit}')
        hit = boundary_delta(round_obj, 'cache_hit_bytes')
        miss = boundary_delta(round_obj, 'cache_miss_bytes')
        if hit is not None and miss is not None and (hit + miss) > 0:
            q_parts.append(f'cache_hit={100.0 * hit / (hit + miss):.1f}%')
        if q_parts:
            print(f'  Query unit work: {", ".join(q_parts)}')

    w_cnt = summary['write_completed']
    if w_cnt > 0:
        w_parts = []
        put_reqs = boundary_delta(round_obj, 'write_put_requests')
        put_groups = boundary_delta(round_obj, 'write_put_groups')
        if put_reqs is not None and put_groups:
            w_parts.append(f'put_reqs/group={put_reqs / put_groups:.2f}')
        wal_syncs = boundary_delta(round_obj, 'write_wal_sync_calls')
        if wal_syncs is not None:
            w_parts.append(f'wal_syncs/batch={wal_syncs / w_cnt:.2f}')
        mut_reqs = boundary_delta(round_obj, 'write_mutation_requests')
        mut_files = boundary_delta(round_obj, 'write_mutation_base_files')
        mut_relook = boundary_delta(round_obj, 'write_mutation_relookups')
        if mut_reqs and mut_files is not None:
            w_parts.append(f'mut_base_files/req={mut_files / mut_reqs:.2f}')
        if mut_reqs and mut_relook is not None:
            w_parts.append(f'mut_relookups/req={mut_relook / mut_reqs:.2f}')
        up_bytes = boundary_delta(round_obj, 'upload_attempt_bytes')
        if up_bytes is not None:
            w_parts.append(f'upload/batch={up_bytes / (w_cnt * 1024.0):.1f}KiB')
            if summary['write_rows'] > 0:
                w_parts.append(f'upload/row={up_bytes / summary["write_rows"]:.1f}B')
        if w_parts:
            print(f'  Write unit work: {", ".join(w_parts)}')

    # Stage cost & wait breakdown (after_drain - start)
    read_us = fmt_stage_us_group(round_obj, READ_STAGE_US_FIELDS)
    tail_poll_start = numeric_total((round_obj.get('start') or {}).get('tail_poll_max_us'))
    tail_poll_after = numeric_total((round_obj.get('after_drain') or {}).get('tail_poll_max_us'))
    if tail_poll_after is not None and tail_poll_after >= 50.0 and (
        tail_poll_start is None or tail_poll_after > tail_poll_start
    ):
        read_us.append(f'tail_poll_peak={tail_poll_after / 1000.0:.1f}ms')
    if read_us:
        print(f'  Read stage deltas: {", ".join(read_us)}')
    write_us = fmt_stage_us_group(round_obj, WRITE_STAGE_US_FIELDS)
    if write_us:
        print(f'  Write stage deltas: {", ".join(write_us)}')

    idx_parts = []
    idx_pubs = boundary_delta(round_obj, 'index_publications')
    if idx_pubs:
        idx_parts.append(f'pubs={int(idx_pubs)}')
    idx_parts.extend(fmt_stage_us_group(round_obj, INDEX_STAGE_US_FIELDS))
    if idx_parts:
        print(f'  Index stage deltas: {", ".join(idx_parts)}')

    ckpt_parts = []
    ckpt_builds = boundary_delta(round_obj, 'checkpoint_builds')
    if ckpt_builds:
        ckpt_parts.append(f'builds={int(ckpt_builds)}')
    ckpt_parts.extend(fmt_stage_us_group(round_obj, CHECKPOINT_STAGE_US_FIELDS))
    up_bytes = boundary_delta(round_obj, 'upload_attempt_bytes')
    if up_bytes:
        ckpt_parts.append(f'upload={up_bytes / (1024 * 1024):.1f}MiB')
    shred_skips = boundary_delta(round_obj, 'shred_workspace_skips')
    if shred_skips:
        ckpt_parts.append(f'shred_skips={int(shred_skips)}')
    if ckpt_parts:
        print(f'  Checkpoint stage deltas: {", ".join(ckpt_parts)}')

    # Work-shift & lag snapshot at end_of_load and after_drain
    for label, snap_key in (('End-of-load', 'end_of_load'), ('After-drain', 'after_drain')):
        snap = round_obj.get(snap_key) or {}
        if not snap:
            continue
        lag_parts = []
        for field, tag, scale, unit in (
            ('index_lag', 'I-Q_lag', 1.0, ''),
            ('checkpoint_lag', 'Q-C_lag', 1.0, ''),
            ('index_backlog_bytes', 'idx_backlog', 1024 * 1024, 'MiB'),
            ('uncheckpointed_bytes', 'unckpt', 1024 * 1024, 'MiB'),
            ('oldest_unindexed_us', 'oldest_unidx', 1000.0, 'ms'),
            ('retained_view_bytes', 'retained_view', 1024 * 1024, 'MiB'),
            ('pending_bytes', 'pending', 1024 * 1024, 'MiB'),
        ):
            val = numeric_total(snap.get(field))
            if val is not None and val > 0:
                if scale == 1.0:
                    lag_parts.append(f'{tag}={int(val)}{unit}')
                else:
                    lag_parts.append(f'{tag}={val / scale:.1f}{unit}')
        if lag_parts:
            print(f'  {label} lag/debt: {", ".join(lag_parts)}')
        elif snap_key == 'end_of_load':
            print(f'  {label} lag/debt: zero backlog (drain_ms={summary["drain_ms"]})')


def contract_errors(report):
    errors = []
    for key in TOP_LOCK_KEYS:
        value = report.get(key)
        if not isinstance(value, str) or not value.strip():
            errors.append(f'missing {key}')
    settings = report.get('settings')
    if not isinstance(settings, dict):
        return errors + ['missing settings']
    for key in SETTINGS_LOCK_KEYS:
        if settings.get(key) is None:
            errors.append(f'missing settings.{key}')
    rounds = report.get('rounds') or []
    if not isinstance(rounds, list) or not rounds:
        return errors + ['no measured rounds']
    seen = set()
    for entry in rounds:
        if not isinstance(entry, dict):
            return errors + ['invalid round']
        rid = entry.get('round_id')
        if type(rid) is not int or rid < 1 or rid in seen:
            errors.append(f'invalid or duplicate round_id: {rid!r}')
            continue
        seen.add(rid)
        trace = entry.get('planned_trace_sha256')
        if not isinstance(trace, str) or not trace.strip():
            errors.append(f'round {rid} missing planned_trace_sha256')
    return errors


def check_contract_mismatches(baseline, candidate):
    mismatches = [f'{label}: {error}' for label, report in
                  (('baseline', baseline), ('candidate', candidate))
                  for error in contract_errors(report)]
    if mismatches:
        return mismatches
    for key in TOP_LOCK_KEYS:
        if baseline[key] != candidate[key]:
            mismatches.append(f'{key}: {baseline[key]!r} != {candidate[key]!r}')
    b_settings, c_settings = baseline['settings'], candidate['settings']
    for key in SETTINGS_LOCK_KEYS:
        if b_settings[key] != c_settings[key]:
            mismatches.append(f'settings.{key}: {b_settings[key]!r} != {c_settings[key]!r}')
    # A capacity failure can truncate a run. Compare the full common prefix.
    for before, after in zip(baseline['rounds'], candidate['rounds']):
        rid = before['round_id']
        if rid != after['round_id']:
            mismatches.append(f"round_id: {rid} != {after['round_id']}")
        elif before['planned_trace_sha256'] != after['planned_trace_sha256']:
            mismatches.append(f'round {rid} planned_trace_sha256 differs')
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
            print('  Top latency operations (p99 / engine_p99 / sched_p99 [idx_wait_p99] ms):')
            for p99, ep99, sp99, iwp99, name in s['top_ops']:
                iw_str = f' / idx_wait={iwp99 / 1000.0:.2f}' if iwp99 is not None else ''
                print(f'    - {name}: {p99 / 1000.0:.1f} / {ep99 / 1000.0:.1f} / {sp99 / 1000.0:.1f}{iw_str} ms')
        tcpu = target.get('thread_cpu_seconds') or {}
        if tcpu:
            parts = ', '.join(f'{k}={float(v):.1f}s' for k, v in sorted(tcpu.items()))
            print(f'  Thread CPU: {parts}')

        print_unit_work_and_stages(target, s)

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


def resolve_layer(layer, status):
    if layer != '-':
        return layer
    if status in ('baseline', 'probe'):
        return status
    return '-'


def run_git(repo, *git_args):
    proc = subprocess.run(
        ['git', '-C', str(repo), *git_args],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise SystemExit(f'git {" ".join(git_args)} failed: {proc.stderr.strip()}')
    return proc.stdout


def changed_repo_files(repo, base_ref=None):
    files = set()
    if base_ref:
        out = run_git(repo, 'diff', '--name-only', base_ref)
        files.update(line.strip() for line in out.splitlines() if line.strip())
    else:
        for diff_args in (('diff', '--name-only'), ('diff', '--cached', '--name-only')):
            out = run_git(repo, *diff_args)
            files.update(line.strip() for line in out.splitlines() if line.strip())
    untracked = run_git(repo, 'ls-files', '--others', '--exclude-standard')
    files.update(line.strip() for line in untracked.splitlines() if line.strip())
    return sorted(files)


def cargo_contract_changed(repo, base_ref):
    # Parse whole manifests so multiline arrays and inline dependency tables count.
    import tomllib

    def locked_values(source):
        manifest = tomllib.loads(source)
        features = manifest.get('features', {})
        return (features.get('default'), features.get('mimalloc'),
                manifest.get('dependencies', {}).get('mimalloc'))

    original = locked_values(run_git(repo, 'show', f'{base_ref or "HEAD"}:Cargo.toml'))
    if not base_ref and locked_values(run_git(repo, 'show', ':Cargo.toml')) != original:
        return True
    return locked_values((repo / 'Cargo.toml').read_text()) != original


def find_probe_markers(repo):
    hits = []
    for sub in ('src', 'test/bench'):
        base = repo / sub
        if not base.exists():
            continue
        for path in sorted(base.rglob('*.rs')):
            rel = path.relative_to(repo).as_posix()
            for lineno, line in enumerate(path.read_text().splitlines(), 1):
                if PROBE_MARKER in line:
                    hits.append(f'{rel}:{lineno}: {line.strip()}')
    return hits


def check_preflight(repo, mode='optimize', base_ref=None):
    repo = Path(repo)
    failures = []
    changed = changed_repo_files(repo, base_ref=base_ref)
    for rel in changed:
        if rel in IMMUTABLE_FILES or rel.startswith(IMMUTABLE_PREFIXES):
            failures.append(f'immutable evaluator file modified: {rel}')
    if 'Cargo.toml' in changed:
        try:
            if cargo_contract_changed(repo, base_ref):
                failures.append('immutable Cargo.toml default features or allocator modified')
        except (OSError, ValueError, ImportError) as error:
            failures.append(f'cannot verify Cargo.toml (requires Python 3.11+): {error}')
    probes = find_probe_markers(repo)
    if mode == 'optimize' and probes:
        for hit in probes:
            failures.append(f'leftover {PROBE_MARKER} marker in optimize mode: {hit}')
    return failures, probes


def cmd_preflight(args):
    failures, probes = check_preflight(Path(args.repo), mode=args.mode, base_ref=args.base_ref)
    if failures:
        print('PREFLIGHT FAILED:', file=sys.stderr)
        for item in failures:
            print(f'  - {item}', file=sys.stderr)
        raise SystemExit(1)
    if args.mode == 'probe':
        print(f'PREFLIGHT OK (probe mode; {len(probes)} {PROBE_MARKER} marker(s) present)')
    else:
        print('PREFLIGHT OK (optimize mode; immutable files intact, 0 leftover probe markers)')


def report_columns(args):
    if not args.report:
        if args.status not in ('discard', 'invalid', 'crash') or args.round is not None:
            raise SystemExit('a measured report is required for this record')
        # A preflight failure has no measured values. Zero would imply success.
        return ['-'] * (LEDGER_COLUMNS.index('layer') - LEDGER_COLUMNS.index('run_id'))

    _, candidate = load_report(args.report)
    if args.status == 'keep':
        if not args.baseline:
            raise SystemExit('keep requires --baseline')
        if (candidate.get('checks') or {}).get('status') != 'pass':
            raise SystemExit('keep requires passing correctness checks')
    if args.baseline:
        _, baseline = load_report(args.baseline)
        errors = check_contract_mismatches(baseline, candidate)
    else:
        errors = contract_errors(candidate)
    if errors:
        raise SystemExit('CONTRACT MISMATCH: ' + '; '.join(errors))

    s = summarize_round(select_target_round(candidate, args.round))
    pass_round = candidate.get('highest_passing_round')
    return [
        candidate.get('run_id', '-'),
        candidate.get('capacity_verdict') or candidate.get('status') or '-',
        0 if pass_round is None else pass_round,
        s['round_id'],
        f'{s["worst_p99_us"] / 1000.0:.1f}',
        s['drain_ms'], s['errors'], s['timeouts'], s['unsent'],
        f'{s["rss_mib"]:.1f}', f'{s["cpu_s"]:.1f}',
    ]


def cmd_record(args):
    layer = resolve_layer(args.layer, args.status)

    if args.status == 'keep' and layer in ('-', 'baseline', 'probe'):
        raise SystemExit(
            f'refusing to record status=keep with layer={layer!r}; '
            'use mechanism, layout, local, or cleanup (probes must use status=probe)'
        )

    evidence = args.evidence
    if args.status == 'baseline':
        evidence = evidence or '-'
    else:
        if not evidence:
            raise SystemExit(
                f'refusing to record status={args.status} without --evidence <measured-artifact-path>'
            )
        if not Path(evidence).is_file():
            raise SystemExit(f'expected an evidence file: {evidence}')

    row = [
        args.iter,
        args.ref,
        *report_columns(args),
        layer,
        args.status,
        evidence,
        args.hypothesis,
    ]
    line = '\t'.join(sanitize_tsv(v) for v in row) + '\n'

    tsv_path = Path(args.tsv)
    tsv_path.parent.mkdir(parents=True, exist_ok=True)
    expected_header = '\t'.join(LEDGER_COLUMNS)
    write_header = not tsv_path.exists() or tsv_path.stat().st_size == 0
    if not write_header:
        first_line = tsv_path.read_text().splitlines()[0]
        if first_line != expected_header:
            raise SystemExit(
                f'{tsv_path}: header mismatch.\n'
                f'  found:    {first_line}\n'
                f'  expected: {expected_header}'
            )
    with tsv_path.open('a') as handle:
        if write_header:
            handle.write(expected_header + '\n')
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

    p_pre = sub.add_parser(
        'preflight',
        help='verify diff keeps immutable evaluator files intact and leaves no PERF_PROBE: markers',
    )
    p_pre.add_argument(
        '--mode',
        default='optimize',
        choices=('optimize', 'probe'),
        help='optimize rejects PERF_PROBE: markers; probe allows them',
    )
    p_pre.add_argument('--base-ref', default=None, help='optional git ref to diff against instead of HEAD')
    p_pre.add_argument('--repo', default='.', help='repository root path (default: current directory)')
    p_pre.set_defaults(func=cmd_preflight)

    p_rec = sub.add_parser('record', help='append one iteration row to results.tsv')
    p_rec.add_argument('tsv', help='path to tmp/<task-name>/results.tsv')
    p_rec.add_argument('report', nargs='?', help='report.json or run directory. Omit only for unmeasured discard, invalid or crash.')
    p_rec.add_argument('--baseline', default=None, help='baseline report.json to enforce contract lock')
    p_rec.add_argument('--iter', required=True, help='iteration number (0 for baseline)')
    p_rec.add_argument('--ref', required=True, help='git commit hash, branch, or patch tag')
    p_rec.add_argument(
        '--layer',
        default='-',
        choices=LAYER_CHOICES,
        help='modification layer (mechanism, layout, local, probe, cleanup, baseline)',
    )
    p_rec.add_argument(
        '--status',
        required=True,
        choices=('baseline', 'keep', 'discard', 'probe', 'invalid', 'crash'),
        help='iteration decision',
    )
    p_rec.add_argument(
        '--evidence',
        default=None,
        help='path to measured artifact (report.json, profile log, profiler output) motivating this iteration; required unless status=baseline',
    )
    p_rec.add_argument('--hypothesis', required=True, help='short falsifiable hypothesis or description')
    p_rec.add_argument('--round', type=int, default=None, help='target round_id to summarize')
    p_rec.set_defaults(func=cmd_record)

    args = parser.parse_args()
    args.func(args)


if __name__ == '__main__':
    main()
