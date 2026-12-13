"""Unit and mutation tests for bench_ledger.py preflight and evidence enforcement."""

import copy
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest


SCRIPT = Path(__file__).resolve().parent / 'bench_ledger.py'
SPEC = importlib.util.spec_from_file_location('bench_ledger', SCRIPT)
LEDGER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LEDGER)


def init_git_repo(root: Path) -> None:
    def git(*args):
        subprocess.run(['git', '-C', str(root), *args], check=True, capture_output=True)

    git('init', '-q')
    git('config', 'user.email', 'test@example.com')
    git('config', 'user.name', 'Test')
    (root / 'src').mkdir()
    (root / 'src/lib.rs').write_text('pub fn work() {}\n')
    (root / 'test/bench/workloads').mkdir(parents=True)
    (root / 'test/bench/workloads/demo.toml').write_text('read_qps = 10\n')
    (root / 'test/bench/mixed').mkdir(parents=True)
    (root / 'test/bench/mixed/round.rs').write_text('pub const MAX_P99_MS: u64 = 1000;\n')
    (root / 'Cargo.toml').write_text(
        '[package]\nname = "demo"\n\n[features]\ndefault = []\nmimalloc = []\n'
    )
    git('add', '.')
    git('commit', '-q', '-m', 'init')


def write_sample_report(path: Path, run_id: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    report = {
        'run_id': run_id,
        'run_kind': 'smoke',
        'status': 'pass',
        'checks': {'status': 'pass'},
        'capacity_verdict': 'not_applicable',
        'schema_sha256': 'abc123',
        'workload_sha256': 'def456',
        'allocator': 'system',
        'highest_passing_round': 1,
        'settings': {
            'seed': 1, 'instance_type': '', 'preload_rows': 128, 'batch_rows': 4,
            'read_qps': 16, 'write_batches_per_sec': 8, 'round_seconds': 3,
            'warmup_seconds': 1, 'steps': [1], 'policies': ['indexed'],
            'query_p99_ms': 100, 'write_p99_ms': 100, 'min_completion_percent': 99,
            'rss_limit_mib': 1024, 'local_disk_limit_mib': 1024,
        },
        'rounds': [
            {
                'round_id': 1,
                'status': 'passed',
                'planned_trace_sha256': 'trace1',
                'drain_ms': 10,
                'peak_rss_bytes': 100 * 1024 * 1024,
                'process_cpu_seconds': 2.5,
                'operations': {
                    'query/a': {'completed': 10, 'errors': 0, 'timeouts': 0, 'unsent': 0, 'latency': {'p99_us': 5000}}
                },
            }
        ],
    }
    path.write_text(json.dumps(report))


class BenchLedgerTest(unittest.TestCase):
    def test_preflight_passes_for_normal_src_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_git_repo(root)
            (root / 'src/lib.rs').write_text('pub fn work() { let _ = 1 + 1; }\n')
            failures, probes = LEDGER.check_preflight(root, mode='optimize')
            self.assertEqual(failures, [])
            self.assertEqual(probes, [])

    def test_preflight_rejects_immutable_evaluator_and_default_feature_edits(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_git_repo(root)
            (root / 'test/bench/workloads/demo.toml').write_text('read_qps = 1\n')
            (root / 'test/bench/mixed/round.rs').write_text('pub const MAX_P99_MS: u64 = 9999;\n')
            (root / 'Cargo.toml').write_text(
                '[package]\nname = "demo"\n\n[features]\ndefault = ["mimalloc"]\nmimalloc = []\n'
            )
            failures, _ = LEDGER.check_preflight(root, mode='optimize')
            self.assertTrue(any('demo.toml' in f for f in failures), failures)
            self.assertTrue(any('round.rs' in f for f in failures), failures)
            self.assertTrue(any('Cargo.toml' in f for f in failures), failures)

    def test_preflight_blocks_probe_markers_in_optimize_mode_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_git_repo(root)
            (root / 'src/lib.rs').write_text('// PERF_PROBE: temporary counter\npub fn work() {}\n')

            opt_failures, opt_probes = LEDGER.check_preflight(root, mode='optimize')
            self.assertEqual(len(opt_probes), 1)
            self.assertTrue(any('PERF_PROBE:' in f for f in opt_failures), opt_failures)

            probe_failures, probe_hits = LEDGER.check_preflight(root, mode='probe')
            self.assertEqual(probe_failures, [])
            self.assertEqual(len(probe_hits), 1)

    def test_contract_requires_complete_evidence_and_comparable_rounds(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'report.json'
            write_sample_report(path, 'base')
            base = json.loads(path.read_text())
        check = LEDGER.check_contract_mismatches
        extended = copy.deepcopy(base)
        extended['rounds'].append(dict(base['rounds'][0], round_id=2))
        self.assertEqual(check(base, extended), [])
        for key in ('schema_sha256', 'workload_sha256', 'allocator'):
            incomplete = dict(base)
            del incomplete[key]
            with self.subTest(key=key):
                self.assertTrue(check(incomplete, incomplete))
        for key in ('seed', 'min_completion_percent'):
            incomplete = copy.deepcopy(base)
            del incomplete['settings'][key]
            with self.subTest(key=key):
                self.assertTrue(check(incomplete, incomplete))
        first = base['rounds'][0]
        for rounds in ([], [dict(first, round_id=2)], [first, first],
                       [dict(first, planned_trace_sha256='changed')],
                       [first, {'round_id': 2}], [dict(first, round_id=None)]):
            with self.subTest(rounds=rounds):
                self.assertTrue(check(base, dict(base, rounds=rounds)))
        for digest in (None, '', '  '):
            incomplete = dict(base, rounds=[dict(first, planned_trace_sha256=digest)])
            self.assertTrue(check(incomplete, incomplete))

    def test_preflight_compares_feature_and_allocator_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_git_repo(root)
            path = root / 'Cargo.toml'
            initial = path.read_text()
            path.write_text(initial.replace('default = []', 'default = [\n]'))
            self.assertEqual(LEDGER.check_preflight(root)[0], [])
            for edit in (initial.replace('mimalloc = []', 'mimalloc = ["dep:mimalloc"]'),
                         initial + '\n[dependencies]\nmimalloc = "1"\n'):
                path.write_text(edit)
                self.assertTrue(LEDGER.check_preflight(root)[0])
            path.write_text(initial.replace('default = []', 'default = [\n    "mimalloc",\n]'))
            subprocess.run(['git', '-C', tmp, 'add', 'Cargo.toml'], check=True)
            subprocess.run(['git', '-C', tmp, 'commit', '-qm', 'multiline'], check=True)
            path.write_text(path.read_text().replace('    "mimalloc",', ''))
            self.assertTrue(LEDGER.check_preflight(root)[0])
            subprocess.run(['git', '-C', tmp, 'add', 'Cargo.toml'], check=True)
            self.assertTrue(LEDGER.check_preflight(root, base_ref='HEAD')[0])
            path.write_text(subprocess.check_output(['git', '-C', tmp, 'show', 'HEAD:Cargo.toml'], text=True))
            self.assertTrue(LEDGER.check_preflight(root)[0])

    def test_reportless_failure_records_only_real_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tsv = root / 'results.tsv'
            log = root / 'tier1.log'
            log.write_text('failed guard')
            def record(status):
                return subprocess.run(
                    [sys.executable, '-B', str(SCRIPT), 'record', str(tsv),
                     '--iter', '1', '--ref', 'patch', '--layer', 'local',
                     '--hypothesis', 'reduce reads', '--evidence', str(log), '--status', status],
                    capture_output=True, text=True)
            for status in ('keep', 'baseline', 'probe'):
                self.assertNotEqual(record(status).returncode, 0)
            for status in ('discard', 'invalid', 'crash'):
                result = record(status)
                self.assertEqual(result.returncode, 0, result.stderr)
                fields = tsv.read_text().splitlines()[-1].split('\t')
                self.assertEqual(len(fields), len(LEDGER.LEDGER_COLUMNS))
                self.assertEqual(fields[2:13], ['-'] * 11)
                self.assertEqual(fields[14:16], [status, str(log)])
            log.unlink()
            self.assertNotEqual(record('discard').returncode, 0)
            self.assertEqual(len(tsv.read_text().splitlines()), 4)

    def test_record_requires_existing_evidence_and_rejects_probe_keep(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tsv = root / 'results.tsv'
            base_report = root / 'base/report.json'
            cand_report = root / 'cand/report.json'
            write_sample_report(base_report, 'base-0')
            write_sample_report(cand_report, 'cand-1')

            def make_args(**overrides):
                defaults = dict(
                    tsv=str(tsv),
                    report=str(cand_report),
                    baseline=str(base_report),
                    iter='1',
                    ref='abc1234',
                    layer='mechanism',
                    status='keep',
                    evidence=str(base_report),
                    hypothesis='avoid redundant pass',
                    round=None,
                )
                defaults.update(overrides)
                return types.SimpleNamespace(**defaults)

            # Baseline does not require --evidence.
            LEDGER.cmd_record(
                make_args(report=str(base_report), baseline=None, iter='0', layer='baseline', status='baseline', evidence=None)
            )

            # Missing evidence fails on non-baseline.
            with self.assertRaises(SystemExit):
                LEDGER.cmd_record(make_args(evidence=None))

            # Non-existent evidence path fails.
            with self.assertRaises(SystemExit):
                LEDGER.cmd_record(make_args(evidence=str(root / 'missing.log')))

            # layer=probe with status=keep fails.
            with self.assertRaises(SystemExit):
                LEDGER.cmd_record(make_args(layer='probe', status='keep'))

            # layer='-' with status=keep fails.
            with self.assertRaises(SystemExit):
                LEDGER.cmd_record(make_args(layer='-', status='keep'))

            with self.assertRaises(SystemExit):
                LEDGER.cmd_record(make_args(baseline=None))
            report = json.loads(cand_report.read_text())
            report['checks']['status'] = 'fail'
            cand_report.write_text(json.dumps(report))
            with self.assertRaises(SystemExit):
                LEDGER.cmd_record(make_args())
            write_sample_report(cand_report, 'cand-1')

            # Valid keep row succeeds and records evidence column.
            LEDGER.cmd_record(make_args())
            lines = tsv.read_text().splitlines()
            self.assertEqual(len(lines), 3)
            self.assertEqual(lines[0], '\t'.join(LEDGER.LEDGER_COLUMNS))
            self.assertIn(str(base_report), lines[2])


if __name__ == '__main__':
    unittest.main()
