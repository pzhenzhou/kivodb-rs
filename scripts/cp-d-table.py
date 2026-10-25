#!/usr/bin/env python3
"""Per-workload derived metrics of real-path runs (CP-D-02), median over runs.

Usage: cp-d-table.py CASE ARM LOG[,LOG...]
Derived rows: rewrite per live byte, requests and bytes per phase, the model's
prediction errors and the stop facts.
"""
import sys
from collections import defaultdict
from pathlib import Path

case, arm, paths = sys.argv[1], sys.argv[2], sys.argv[3].split(',')
runs = defaultdict(list)
for path in paths:
    for line in Path(path).read_text().splitlines():
        if line.startswith(f'REAL,{case},{arm},'):
            _, _, _, workload, scope, metric, value = line.split(',')
            runs[(workload, scope, metric)].append(float(value))


def get(workload, scope, metric):
    values = sorted(runs.get((workload, scope, metric), [0.0]))
    return values[len(values) // 2]


def phase(workload, scope, request, suffix):
    return sum(get(w, s, m) for (w, s, m) in runs if w == workload and s == scope
               and m.startswith(request) and m.endswith(suffix))


workloads = sorted({w for (w, _, _) in runs})
rows = [
    ('compaction data upload bytes ÷ final live bytes',
     lambda w: get(w, 'compaction', 'putdata_data_bytes') / max(get(w, 'final', 'live_bytes'), 1)),
    ('rewritten rows ÷ ingested puts', lambda w: get(w, 'write', 'rewritten_rows') / max(get(w, 'write', 'ingested_puts'), 1)),
    ('compaction GET requests', lambda w: phase(w, 'compaction', 'get_', '_requests')),
    ('compaction GET bytes', lambda w: phase(w, 'compaction', 'get_', '_bytes')),
    ('compaction PUT requests (data + metadata)', lambda w: phase(w, 'compaction', 'put', '_requests')),
    ('compaction PUT bytes', lambda w: phase(w, 'compaction', 'put', '_bytes')),
    ('compaction directory (pack) upload bytes', lambda w: get(w, 'compaction', 'putdata_pack_bytes')),
    ('flush PUT requests', lambda w: phase(w, 'flush', 'put', '_requests')),
    ('flush directory (pack) upload bytes', lambda w: get(w, 'flush', 'putdata_pack_bytes')),
    ('PK page reads (flush)', lambda w: get(w, 'write', 'pk_page_reads')),
    ('estimated ÷ actual output files', lambda w: get(w, 'write', 'estimated_outputs') / max(get(w, 'write', 'actual_outputs'), 1)),
    ('estimated input bytes ÷ compaction data GET bytes',
     lambda w: get(w, 'write', 'estimated_input_bytes') / max(get(w, 'compaction', 'get_data_bytes'), 1)),
    ('predicted ÷ actual read gain', lambda w: get(w, 'write', 'predicted_gain') / max(get(w, 'write', 'actual_gain'), 1e-9)),
    ('predicted candidate drop', lambda w: get(w, 'write', 'predicted_candidate_drop')),
    ('actual candidate drop', lambda w: get(w, 'write', 'actual_candidate_drop')),
    ('peak rolling window bytes', lambda w: get(w, 'write', 'peak_io_window_bytes')),
    ('minimum input budget', lambda w: get(w, 'write', 'min_input_budget')),
    ('peak failure records', lambda w: get(w, 'write', 'peak_no_benefit_entries')),
    ('commit window median ms', lambda w: get(w, 'write', 'commit_window_median_ms')),
    ('stop: max fanout', lambda w: get(w, 'stop', 'max_fanout')),
    ('stop: more_outputs / read_gain / unbalanced / no_overlap / moved_rows',
     lambda w: '/'.join(str(int(get(w, 'stop', m))) for m in ['moreoutputs', 'readgain', 'unbalanced', 'nooverlap', 'movedrows'])),
]
print('| Metric | ' + ' | '.join(workloads) + ' |')
print('|---|' + '---|' * len(workloads))
for label, fn in rows:
    cells = []
    for w in workloads:
        value = fn(w)
        cells.append(value if isinstance(value, str) else f'{value:.4g}')
    print(f'| {label} | ' + ' | '.join(cells) + ' |')
