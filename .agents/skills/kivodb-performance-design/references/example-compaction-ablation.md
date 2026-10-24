# Example report: compaction policy ablation

This file is an example of a complete Part 2 report. It shows the method on a
deterministic model: fidelity check first (M7), one mechanism per comparison
(M6), exact comparison with no tolerance (M5), and regressions next to gains
(M10). The numbers are real; use them as a format reference and as a baseline
for the commit named below, not as current engine behavior.

## Conclusion

- Compaction (`policy` arm) reduces overlap on every overlapping workload; for
  example, upsert average fanout goes from 199.6 to 2.8 and files from 200 to
  26. The cost is 3.1–9.1 compaction output rows per flushed row.
- Four ablations ran. One mechanism (JSON policy identity) had no measured
  effect and was removed. Three mechanisms made at least one metric worse when
  removed, so they were kept.
- Level: deterministic model. These results are not Query latency and not
  total system write amplification.

## Conditions

| Item | Value |
|---|---|
| Level | Deterministic model (measurement.md §1) |
| Code | Commit `ac3ce91`. The ablation variants were temporary edits on top of it; they are not in git. |
| Instrument | `compaction_matrix` (measurement.md §4), release profile |
| Scale | 200 flushes × 1,024 rows per workload; `rows_per_file = 1024`, `target_rows = 2048` |
| Workloads | ordered, late (10% late rows), upsert, delete (30% deletes), partition (high-cardinality prefix), intermittent |
| Arms | `off` (compaction disabled), `policy` (production selector) |
| Samples | One run per variant. The output is deterministic: two runs of one version are byte-identical, so one run is complete evidence (M5). |
| Fidelity | `analytics_compaction_layout_model_matches_write_path` passed: file shapes and potential equal the real write path after every flush and job (30 flushes each; ordered: 15 jobs; upsert: 24 jobs, 3 of them with the non-input boundary plan). |
| Data | [data/compaction-matrix-ac3ce91.csv](data/compaction-matrix-ac3ce91.csv): every `MATRIX` row of the baseline run, both arms. |

## Model (M1)

Without compaction, each flush of 1,024 rows adds one file and no file is
removed, so 200 flushes give 200 files. In the upsert workload, each flush
draws keys at random from the whole key space. Each new file therefore covers
almost the whole key range and overlaps every older file. Fanout grows by about
one per flush, to about 200 after 200 flushes. The `off` arm shows 200 files
and fanout 199.6, so the model explains the baseline layout.

## Benefit and cost: `off` → `policy`

| Workload | Files | Average fanout | Dead rows | W1 (output ÷ flushed rows) | W2 per version, p99 |
|---|---|---|---|---|---|
| ordered | 200 → 100 | 1.0 → 1.0 | 0 → 0 | 0 → 1.00 | 0 → 1 |
| late | 200 → 100 | 21.5 → 3.0 | 188 → 58 | 0 → 3.14 | 0 → 8 |
| upsert | 200 → 26 | 199.6 → 2.8 | 153,584 → 3,623 | 0 → 6.77 | 0 → 32 |
| delete | 200 → 18 | 199.5 → 2.8 | 107,714 → 2,382 | 0 → 9.11 | 0 → 45 |
| partition | 200 → 100 | 199.6 → 45.1 | 0 → 0 | 0 → 2.95 | 0 → 19 |
| intermittent | 200 → 53 | 38.2 → 2.2 | 78 → 8 | 0 → 9.05 | 0 → 21 |

Final layout after the last flush and drain. Fanout is the number of files
whose key range covers a live row.

## Ablations against the baseline

Each variant removes one mechanism. `compare_matrix.py --arm policy --info
published_jobs,checks,examined_mean,examined_max` gave the regression count.

| Variant | Gain | Regressions | Gated regressions | Decision |
|---|---|---|---|---|
| 3a: replace the reference-range read gain with a structural score | Final average fanout 1.0 on all five overlapping workloads | W1: late 3.14 → 8.23, upsert 6.77 → 12.12, delete 9.11 → 14.64, partition 2.95 → 13.25, intermittent 9.05 → 17.79 | 21 | Reverted; reference ranges kept |
| 3b: remove the optional non-input boundary plan | Selection cost `examined_mean` −47% to −51% (ordered 1,268.9 → 659.9; upsert 471.1 → 246.6) | upsert: W2 rewrite p99 49 → 51, average dead rows 2,944 → 3,018, W1 6.773 → 6.802; delete: W2 rewrite p99 65 → 68, average fanout 2.401 → 2.569 | 11 | Reverted; plan kept |
| 3c: remove the quiet rule | intermittent final average fanout 2.18 → 2.02 | intermittent: W1 9.05 → 9.67, final dead rows 8 → 10, final max fanout 4 → 5 | 6 | Kept |
| 3e: remove the JSON policy identity | None | None | 0 | Removed (in `ac3ce91`) |

The AIMD budget and the commit-window target were not ablated: the model has
no clock and no timeouts, so it cannot measure them. That needs a system-level
instrument (measurement.md §10).

## Attribution follow-up for 3a

3a changed two things at once: the score and the publication gate. Two more
variants of the baseline separated them by changing only the gate threshold
`min_read_gain`:

| Gate | upsert W1 | partition W1 | partition final fanout |
|---|---|---|---|
| Baseline | 6.77 | 2.95 | 45.1 |
| Threshold at the smallest positive value | 6.85 | 2.93 | 45.6 |
| No gate (threshold −∞) | 12.51 | 29.95 | 1.0 |

The threshold value has almost no effect; the sign condition (gain > 0) is the
brake on W1. This is an example of M6: when a variant changes two things,
split it before you attribute the effect.

## Correctness checks run

- `cargo test --locked`: 315 passed, 0 failed, 15 ignored, on the committed
  tree alone.
- `cargo clippy --locked --all-targets -- -D warnings`: passed.
- Model invariants asserted on every publication: output files ≤ input files,
  strict decrease of the potential, one owner per live key.

## Scope

- The model counts rows and files. It does not measure bytes, time, S3
  requests or read latency.
- W1 counts compaction output only. It is not total system write
  amplification (WAL, checkpoint and index writes are not included).
- Read benefit is a structural proxy (fanout, files). Query latency needs the
  read path, which is not implemented.
