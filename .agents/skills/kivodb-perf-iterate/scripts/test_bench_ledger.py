"""Unit and mutation tests for bench_ledger.py preflight and evidence enforcement."""

import importlib.util
import json
from pathlib import Path
import subprocess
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
        'status': 'passed',
        'capacity_verdict': 'not_applicable',
        'schema_sha256': 'abc123',
        'workload_sha256': 'def456',
        'allocator': 'system',
        'highest_passing_round': 1,
        'settings': {'seed': 1},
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

            # Valid keep row succeeds and records evidence column.
            LEDGER.cmd_record(make_args())
            lines = tsv.read_text().splitlines()
            self.assertEqual(len(lines), 3)
            self.assertEqual(lines[0], '\t'.join(LEDGER.LEDGER_COLUMNS))
            self.assertIn(str(base_report), lines[2])


if __name__ == '__main__':
    unittest.main()
