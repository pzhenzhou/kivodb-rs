# Index protocol baseline

The new-format target is [the index refactor](../index-read-write-design.md).
The binary contract is [the persistence format](index-persistence-format.md).
Current source and executable tests establish existing behavior. A design does
not establish implementation or successful verification.

## Contract differences and owners

| Area | Current behavior and source | Required replacement | Responsible task |
| --- | --- | --- | --- |
| Q | `engine/write/indexing.rs` publishes `IndexSnapshot`; `screens_base` consults the Tail locator. `engine/index/snapshot.rs` builds named ordered roots and field postings. | Publish Tail live selections and complete base overlays with Q. No scan-time per-row version lookup. No automatic secondary roots. | IR-P2-02/03/04; remove replaced paths in IR-P6-03. |
| Base | `engine/checkpoint/resident.rs` retains Arrow batches and a complete PK map. | Pinned file references and exact paged PK roots. | IR-P2-04, IR-P3-01/02/03, IR-P4-01. |
| Flush | `engine/checkpoint/build.rs` combines base and tail, chooses winners, sorts, and writes all data again. | Write only new winners and changed directory/selection paths. Assign ordinals after final sorting. | IR-P3-02. |
| Format | `engine/checkpoint/format.rs`, `physical.rs` and Catalog persistence implement the existing format. | Independent analytics namespace and early format checks. No v1 conversion or dual writer. IPC payloads; JSON control metadata only. | IR-P0-03, IR-P2-01, IR-P3-01/02. |
| Compaction | Full rewrites remove obsolete rows during checkpoint. | Separate bounded maintenance at fixed C; change generation, preserve original results. Correct reads and flush do not require compaction. | IR-P4-02. |
| Results | `engine/write/runs.rs` and resident base retain original results. | Exact operation and continuous revision directories, including schema-only and result-only revisions. | IR-P2-08 for ID generation; IR-P3-02 for directories; IR-P4-01 for recovery. |
| Keys | `engine/index/keys.rs` preserves typed logical PK order and all input mutation ordinals. | Keep WAL/logical identity; separately compile physical PK permutation and complete cluster tuple from stable FieldID paths. | IR-P0-03. |
| File I/O | `engine/storage/vortex_file.rs` encodes into a bounded Vec and restores whole files. `object_store/s3.rs` reads whole objects. | Bounded file sink and upload ownership; new read boundaries explicitly fail until implemented. | IR-P0-02, IR-P1-01/04; real read integration belongs to review F5. |
| Admission | Existing fixed reservations and scattered `SchemaLimits::default()` do not establish the new representability or completion guarantee. | Shared derived limits and all-or-nothing completion reservations. | IR-P0-03/W-10 for format limits; review F1/F2 and IR-P1-03 for leases. |
| Recovery | `engine/write/maintenance.rs` retries within a finite round. Existing explicit recovery APIs are not automatic cross-round recovery. | Classified failures, bounded autonomous retries and original CURRENT resolution. | Review F2b/F2c; IR-P3-03 must preserve RV-B 3/5/7. |

The full-checkpoint documents describe the current implementation. The older
incremental proposal is historical in its entirety where it requires version
runs, query-time winner merging, conversion, or tombstone expiry. None of those
requirements apply to the analytics format. Do not remove current executable
paths before their replacements pass their own acceptance gates.

## Contracts that remain authoritative

- Catalog publishes definitions, names, receipts, and lifecycle transitions.
- Each history has one revision sequence. Preserve `C <= Q <= I`.
- Put success requires durable WAL and complete I publication. It does not wait
  for Q or C. Observer cancellation does not cancel accepted work.
- A batch is an ordered sequence of upserts. Repeated PKs remain in WAL input
  order. The greatest full VersionStamp wins. Do not import Go duplicate rejection.
- Queries pin one coherent Q relation. `(Q,I]` neither supplies nor hides rows.
- Only confirmed remote publication and local installation advance C. Unknown
  keeps the original publication identity and protection. Local WAL does not
  cover permanent local-volume loss.
- Preserve operation ID, request digest, status, affected rows, revision, and
  observed C. Recovery does not call Put to reproduce a result.
- Old roots, Arrow buffers, and files stay protected through their final reader
  and work owner. Replaced pages are GC candidates, not deletion permission.

## Reusable test contracts

These are source-level mappings, not statements that new-format tests passed.
Paths below are relative to `src/engine/`.

| Existing test | Contract to retain | Adaptation boundary |
| --- | --- | --- |
| `write/tests.rs::put_i_order_duplicates_pending_and_retention` | Input order, duplicate PKs, I success and retained work. | Preserve; add physical permutation independently. |
| `index/tests.rs::typed_keys_follow_scalar_order_and_keep_all_mutations` | Typed key order and full mutations. | Reuse codec semantics; no new secondary-root requirement. |
| `write/index_tests.rs::fixed_capture_coalescing_fairness_stale_and_retained_view` | Fixed Q, stale build rejection and old readers. | Replace root membership checks with prepared visibility checks. |
| `write/index_tests.rs::index_failure_keeps_successful_i_and_close_joins_actual_build` | I remains successful after Q failure; Close joins. | Add B-reader failure and retry classification. |
| `write/checkpoint_tests.rs::local_checkpoint_winners_results_and_fixed_capture` | Winners, original results and fixed target. | Replace full rewrite cost assumptions. |
| `write/checkpoint_tests.rs::result_only_and_schema_positions_are_complete` | Complete revision coverage without data rows. | Use binary result segments and revision roots. |
| `write/checkpoint_tests.rs::checkpoint_splits_bounded_objects_before_assigning_final_positions` | Final ordinal after splitting/sorting. | Add new cluster order and encoding workspace checks. |
| `write/publication_tests.rs::unknown_keeps_original_and_accepted_results_then_installs_survivors` | Unknown identity, survivors and atomic install. | Add new root handoff and RV-B automatic resolution. |
| `write/publication_tests.rs::publication_phases_are_service_owned_through_observer_cancellation_and_close` | Service ownership through cancellation. | Preserve with new upload owners. |
| `write/recovery_tests.rs::process_restart_windows_preserve_remote_baseline_full_results_and_tail` | Crash windows and original outcomes. | Existing test proves only old-format recovery. |
| `write/delivery_tests.rs::durable_drop_detaches_name_before_accepted_work_and_retires_after_readers` | DROP lifecycle and pins. | Preserve across new graph GC. |
| `storage/tests.rs::checkpoint_codec_preserves_physical_schema_and_dynamic_nulls` | Arrow schema and Variant meaning. | Add stable physical names and system columns. |

## External gates

Review F1 owns the shared accepted-work reservation contract. F2 extends Q
capacity, maintenance retry, and CURRENT recovery. P0 does not close either gate.
F3 selects production page/pack limits and fill targets; correctness fixtures
cannot establish a production performance profile. F5 owns real cold readers.
Controlled inputs do not prove cold recovery, S3 Range, compaction scans, or SQL.
