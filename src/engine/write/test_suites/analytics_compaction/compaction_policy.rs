use tokio::time::Instant;

use super::super::compaction::PauseReason;
use super::super::publication_tests;
use super::*;
use crate::api::{IndexTracker, OperationState, OperationTracker, ServiceLifecycle, Writer};
use crate::checkpoint;
use crate::checkpoint::compaction::{
    CompactionRequest, Cursor, Readers, UnavailableCompactionSource,
};
use crate::domain::error::EngineError;
use crate::resources::{Claim, Retained};
use crate::write::lanes::MaintenanceHost;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_fixed_c_rebases_tail_and_preserves_results() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.compaction.enabled = true;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let (_service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![1, 2, 3])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let second = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_indexed(second.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let old = table.read_view().unwrap();
    let snapshot = old.directories().unwrap().clone();
    let old_entries: Vec<_> = snapshot
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(Result::unwrap)
        .collect();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert_eq!(files.len(), 2);
    // This test owns the uncertain publication and its explicit resume.
    // Claim the automatic turn before making this compaction selectable.
    crate::write::tests::until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    let checked = table.maintenance_sample().compaction;
    let ready = checked.lifecycle;
    assert_eq!(checked.checks, ready.selected + ready.no_candidate);
    assert_eq!(
        (ready.selected, ready.builds, ready.builds_completed),
        (1, 1, 1)
    );
    assert!(ready.input_files > 0 && ready.output_files <= ready.input_files);
    assert!(ready.moved_rows > 0 && ready.encoded_bytes > 0);
    let third = table.put(batch(vec![1])).await.unwrap();
    table.await_indexed(third.commit_point()).await.unwrap();
    let before_remap = table.read_view().unwrap();
    let full_rebases = table.inner.analytics_full_rebases.load(Ordering::Relaxed);
    memory.attempts.lock().unwrap().clear();
    memory.mode.store(1, Ordering::Release);
    let publication = table.publish_checkpoint().unwrap();
    let id = publication.publication_id.clone();
    assert!(matches!(
        publication.wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    assert_eq!(
        table.read_view().unwrap().checkpoint_csn(),
        second.original.csn
    );
    let pending = table.maintenance_sample().compaction.lifecycle;
    assert_eq!((pending.publications, pending.index_pause_count), (0, 0));
    assert_eq!(pending.terminal_rejections().count(), 0);
    memory.mode.store(0, Ordering::Release);
    super::super::compaction::test_commit_limits(&table.inner, [0, 0, 0]);
    assert_eq!(
        table.resume_publication(&id).unwrap().wait().await.unwrap(),
        second.commit_point()
    );
    let done = table.maintenance_sample().compaction.lifecycle;
    assert_eq!((done.publications, done.index_pause_count), (1, 0));
    assert_eq!(
        table
            .inner
            .publication_hooks
            .pause_acquisitions
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(done.index_pause_total_us, done.index_pause_max_us);
    assert_eq!(done.terminal_rejections().count(), 0);
    table.inner.release_maintenance();
    let attempts = memory.attempts.lock().unwrap().clone();
    assert!(attempts.iter().all(
        |(bytes, condition)| bytes.as_slice() == attempts[0].0.as_slice()
            && matches!((condition, &attempts[0].1), (WriteCondition::IfVersion(a), WriteCondition::IfVersion(b)) if a == b)
    ));
    drop(attempts);
    let view = table.read_view().unwrap();
    let compacted = view.directories().unwrap();
    assert_eq!(view.checkpoint_csn(), second.original.csn);
    assert_eq!(view.indexed_csn(), third.original.csn);
    assert_eq!(compacted.generation, snapshot.generation + 1);
    assert_eq!(compacted.operations, snapshot.operations);
    assert_eq!(compacted.revisions, snapshot.revisions);
    assert_ne!(compacted.generation, snapshot.generation);
    assert_eq!(view.roots().overlays().len(), 1);
    assert_eq!(
        table.inner.analytics_full_rebases.load(Ordering::Relaxed),
        full_rebases
    );
    assert_eq!(
        table.inner.analytics_overlay_rows.load(Ordering::Relaxed),
        1
    );
    for (key, value) in before_remap.roots().winners() {
        assert!(Arc::ptr_eq(
            value,
            view.roots().winner(key.as_bytes()).unwrap()
        ));
    }
    let output_files = fixture_files(&reader, compacted.clone()).await;
    // One input and one mapped row cost 4,352 bytes before the bitmap.
    // Arrow allocates at least 64 bytes even for this partial page.
    let lease = table
        .inner
        .service
        .resources
        .reserve(
            &mut table.inner.service.resources.lock(),
            vec![Claim::global(
                "index handoff",
                8192,
                c.write.index_handoff_pool_bytes,
            )],
            "bitmap allocation bound test",
        )
        .unwrap();
    assert!(matches!(
        view.roots().remap_overlay(
            view.schema(),
            &output_files,
            &output_files,
            |input, ordinal| Ok((input, ordinal)),
            lease,
            4415,
        ),
        Err(EngineError::ResourceExhausted {
            resource: "compaction overlay work",
        })
    ));
    let mut roots = view.roots().clone();
    let mut first_charge = None;
    for _ in 0..3 {
        let lease = table
            .inner
            .service
            .resources
            .reserve(
                &mut table.inner.service.resources.lock(),
                vec![Claim::global(
                    "index handoff",
                    8192,
                    c.write.index_handoff_pool_bytes,
                )],
                "overlay test",
            )
            .unwrap();
        let (next, rows) = roots
            .remap_overlay(
                view.schema(),
                &output_files,
                &output_files,
                |input, ordinal| Ok((input, ordinal)),
                lease,
                4416,
            )
            .unwrap();
        assert_eq!(rows, 1);
        roots = next;
        let used = table.inner.service.resources.used("index handoff");
        if let Some(first) = first_charge {
            assert_eq!(used, first, "replaced overlay must release its remap lease");
        } else {
            first_charge = Some(used);
        }
    }
    let lease = table
        .inner
        .service
        .resources
        .reserve(
            &mut table.inner.service.resources.lock(),
            vec![Claim::global(
                "index handoff",
                8192,
                c.write.index_handoff_pool_bytes,
            )],
            "missing mapping test",
        )
        .unwrap();
    assert!(
        roots
            .remap_overlay(
                view.schema(),
                &output_files,
                &output_files,
                |_, _| Err(checkpoint::corrupt("missing compaction mapping")),
                lease,
                8192
            )
            .is_err()
    );

    let old_exact = snapshot.exact.as_ref().unwrap();
    let entries = old_entries;
    let keys: Vec<_> = entries.iter().map(|entry| entry.key.clone()).collect();
    let old_locations = old_exact.lookup_batch(&keys, 1 << 20).unwrap();
    let moved = compacted
        .exact
        .as_ref()
        .unwrap()
        .lookup_batch(&keys, 1 << 20)
        .unwrap();
    for ((entry, old), moved) in entries.iter().zip(&old_locations).zip(&moved) {
        assert_eq!(old.as_ref(), Some(&entry.value));
        assert_eq!(entry.value.stamp, moved.as_ref().unwrap().stamp);
    }
    assert!(
        entries
            .iter()
            .zip(&moved)
            .any(|(entry, moved)| entry.value.file != moved.as_ref().unwrap().file)
    );
    assert_eq!(old.directories().unwrap().generation, snapshot.generation);
    assert!(
        matches!(table.resolve_operation(first.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result==first)
    );
    table.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m9_stage2_full_delete_carries_without_payload() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.compaction.enabled = true;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let (_service, table, memory, reader) = setup(&c).await;
    for _ in 0..2 {
        let result = table.put(batch(vec![1, 2])).await.unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let old = table.read_view().unwrap();
    let snapshot = old.directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let dead = files
        .iter()
        .find(|f| f.deleted().cardinality() == f.data().row_count())
        .unwrap()
        .clone();
    let request = CompactionRequest {
        snapshot: snapshot.clone(),
        file: dead,
        schema: old.schema().clone(),
        output_bytes: 4 << 20,
        workspace_bytes: 4 << 20,
        deadline: Instant::now() + Duration::from_secs(30),
        lease: Retained::new(()),
    };
    let mut bad = Cursor::open(&BadEndSource, request).await.unwrap();
    assert!(matches!(
        bad.next().await,
        Err(EngineError::Corruption { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: Arc::new(UnavailableCompactionSource),
        })
        .await
        .unwrap();
    let pk = || memory.pk_puts.load(std::sync::atomic::Ordering::Relaxed);
    let before_pk = pk();
    let local = table.request_compaction().unwrap().wait().await.unwrap();
    assert_eq!(local.utilization.winners, 0);
    assert_eq!(local.utilization.artifact_count, 0);
    assert_eq!(local.compaction.unwrap().output_files, 0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(pk(), before_pk);
    let catalog = super::super::compaction::lock(&table.inner)
        .unwrap()
        .active_catalog()
        .unwrap();
    assert_eq!(catalog.layout.0, snapshot.generation + 1);
    let view = table.read_view().unwrap();
    assert_eq!(view.checkpoint_csn(), old.checkpoint_csn());
    assert_eq!(
        view.directories().unwrap().generation,
        snapshot.generation + 1
    );
    let before = snapshot
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.key, entry.value)
        })
        .collect::<Vec<_>>();
    let after = view
        .directories()
        .unwrap()
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.key, entry.value)
        })
        .collect::<Vec<_>>();
    assert_eq!(before, after);
    let life = table.maintenance_sample().compaction.lifecycle;
    assert_eq!((life.index_pause_count, life.pk_sorts), (0, 0));
    assert_eq!(view.directories().unwrap().operations, snapshot.operations);
    assert_eq!(
        fixture_files(&reader, view.directories().unwrap().clone())
            .await
            .len(),
        1
    );
    assert_eq!(fixture_files(&reader, snapshot).await.len(), 2);
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_rejects_repeated_ordinal_across_batches() {
    let dir = tempfile::tempdir().unwrap();
    let c = publication_tests::configured(&dir);
    let (_service, table, _memory, reader) = setup(&c).await;
    let result = table.put(batch(vec![1, 2, 3])).await.unwrap();
    table.await_indexed(result.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let file = fixture_files(&reader, snapshot.clone()).await.remove(0);
    let mut cursor = Cursor::open(
        &RepeatedRowSource(reader.clone()),
        CompactionRequest {
            snapshot,
            file,
            schema: view.schema().clone(),
            output_bytes: 4 << 20,
            workspace_bytes: 4 << 20,
            deadline: Instant::now() + Duration::from_secs(30),
            lease: Retained::new(()),
        },
    )
    .await
    .unwrap();
    assert!(cursor.next().await.unwrap().is_some());
    assert!(matches!(
        cursor.next().await,
        Err(EngineError::Corruption { .. })
    ));
    assert!(matches!(
        table.request_compaction(),
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().checkpoint_csn(),
        result.original.csn
    );
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_small_files_resumes_capability() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::packing_config(&dir);
    c.compaction.enabled = true;
    c.compaction.fan_in = 2;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let (_service, table, _memory, reader) = setup(&c).await;
    let mut originals = Vec::new();
    for key in [1, 2] {
        let result = table.put(batch(vec![key])).await.unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        originals.push(result);
    }
    let before = table.read_view().unwrap();
    let snapshot = before.directories().unwrap().clone();
    let files = Arc::new(FilesFixture {
        snapshot: snapshot.clone(),
        files: fixture_files(&reader, snapshot.clone()).await,
    });
    table
        .bind_analytics_compaction(Readers {
            files: files.clone(),
            rows: Arc::new(UnavailableCompactionSource),
        })
        .await
        .unwrap();
    let failed = table.request_compaction().unwrap();
    assert!(matches!(
        failed.clone().wait().await,
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    table
        .bind_analytics_compaction(Readers {
            files,
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    assert_eq!(
        fixture_files(&reader, view.directories().unwrap().clone())
            .await
            .len(),
        1
    );
    assert_eq!(view.checkpoint_csn(), before.checkpoint_csn());
    assert!(matches!(
        failed.wait().await,
        Err(EngineError::Unsupported { .. })
    ));
    for result in originals {
        assert!(
            matches!(table.resolve_operation(result.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result == result)
        );
    }
    let third = table.put(batch(vec![3])).await.unwrap();
    table.await_indexed(third.commit_point()).await.unwrap();
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_uses_independent_output_row_capacity() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&config).await;
    for key in 1..=4 {
        let result = table.put(batch(vec![key])).await.unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert_eq!(files.len(), 4);
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let outputs = fixture_files(&reader, snapshot).await;
    table.close().await.unwrap();
    assert!(outputs.len() < 4);
    assert_eq!(
        outputs
            .iter()
            .map(|file| file.data().row_count())
            .sum::<u64>(),
        4
    );
    assert!(outputs.iter().all(|file| file.data().row_count() <= 2));
    assert!(
        outputs
            .iter()
            .all(|file| file.data().data().length() <= config.compaction.target_bytes)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_f1_full_disjoint_files_are_not_candidates() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.compaction.target_rows = 2;
    let (_service, table, _objects, reader) = setup(&config).await;
    for key in 0..8 {
        let result = table
            .put(batch(vec![key * 10, key * 10 + 1]))
            .await
            .unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let readers = Readers {
        files: Arc::new(FilesFixture {
            snapshot: snapshot.clone(),
            files,
        }),
        rows: reader,
    };
    let selected = checkpoint::compaction::select(
        &readers,
        snapshot,
        &config.compaction,
        Instant::now() + Duration::from_secs(10),
        Retained::new(()),
    )
    .await
    .unwrap();
    table.close().await.unwrap();
    assert!(
        selected.is_empty(),
        "full disjoint files must not be rewritten"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_catalog_load_and_delta_match_directory_and_fail_atomically() {
    use crate::checkpoint::compaction::catalog::{Catalog, Generation};
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.compaction.max_inputs = 2;
    config.compaction.fan_in = 2;
    let (_service, table, _objects, reader) = setup(&config).await;
    for values in [vec![1, 2], vec![3, 4], vec![5, 6]] {
        compaction_flush_values(&table, values).await;
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let source = Arc::new(FilesFixture {
        snapshot: snapshot.clone(),
        files: files.clone(),
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    let loaded = Catalog::load(
        source.as_ref(),
        snapshot.clone(),
        &config.compaction,
        config.checkpoint.rows_per_file,
        deadline,
        Retained::new(()),
        None,
    )
    .await
    .unwrap();
    assert_eq!(loaded.generation, Generation(snapshot.generation));
    assert_eq!(
        loaded
            .entries
            .values()
            .map(|entry| entry.state.clone())
            .collect::<Vec<_>>(),
        files
    );
    let truncated = FilesFixture {
        snapshot: snapshot.clone(),
        files: files[..2].to_vec(),
    };
    assert!(
        matches!(
            Catalog::load(
                &truncated,
                snapshot.clone(),
                &config.compaction,
                config.checkpoint.rows_per_file,
                deadline,
                Retained::new(()),
                None
            )
            .await,
            Err(EngineError::Corruption { .. })
        ),
        "early EOF must not install a partial catalog"
    );
    let mut tiny = config.compaction.clone();
    tiny.catalog_bytes = 1;
    assert!(matches!(
        Catalog::load(
            source.as_ref(),
            snapshot.clone(),
            &tiny,
            config.checkpoint.rows_per_file,
            deadline,
            Retained::new(()),
            None
        )
        .await,
        Err(EngineError::ResourceExhausted {
            resource: "compaction catalog"
        })
    ));
    assert!(matches!(
        Catalog::load(
            source.as_ref(),
            snapshot.clone(),
            &config.compaction,
            config.checkpoint.rows_per_file,
            Instant::now() - Duration::from_secs(1),
            Retained::new(()),
            None
        )
        .await,
        Err(EngineError::MaintenanceDeadline { .. })
    ));
    table
        .bind_analytics_compaction(Readers {
            files: source,
            rows: reader.clone(),
        })
        .await
        .unwrap();
    compaction_flush_values(&table, vec![1, 7]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let state = super::super::compaction::lock(&table.inner).unwrap();
    let current = state.active_catalog().unwrap();
    assert_eq!(current.generation, Generation(snapshot.generation));
    assert_eq!(
        current
            .entries
            .values()
            .map(|entry| entry.state.clone())
            .collect::<Vec<_>>(),
        files
    );
    assert_eq!(loaded.entries.len(), 3);
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_catalog_capacity_pauses_only_compaction() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.compaction.catalog_bytes = 1;
    let (_service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert!(
        table
            .bind_analytics_compaction(Readers {
                files: Arc::new(FilesFixture { snapshot, files }),
                rows: reader
            })
            .await
            .is_err()
    );
    let sample = table.maintenance_sample().compaction;
    assert_eq!(sample.paused, Some(PauseReason::CatalogCapacity));
    assert_eq!(sample.catalog_bytes, 0);
    assert!(sample.recovery.is_some());
    compaction_flush_values(&table, vec![3]).await;
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_checkpoint_remaps_assignments_without_a_deletion_overlay() {
    use crate::write::lanes::MaintenanceHost;
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.compaction.enabled = true;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    // A's effective handoff, retained, workspace and admission limits.
    c.write.index_retained_bytes = 480 << 20;
    c.write.index_retained_global_bytes = 480 << 20;
    c.write.index_handoff_bytes = 503382016;
    c.write.index_handoff_pool_bytes = 1008795648;
    c.write.index_workspace_bytes = 128 << 20;
    c.write.accepted_bytes = 256 << 20;
    c.wal.max_open_logs = 32;
    let (_service, table, memory, reader) = setup(&c).await;
    compaction_flush_values(&table, vec![1, 2, 3]).await;
    compaction_flush_values(&table, vec![2, 3]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    crate::write::tests::until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: reader,
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    // Publish H with no patch, then install an assignment under the old
    // directory while the remote CAS response is in flight.
    let hook = &memory.response;
    hook.arm(crate::api::CheckpointPhase::Publish);
    let waiter = table.publish_checkpoint().unwrap();
    crate::write::tests::until(|| hook.entered.load(Ordering::Acquire)).await;
    assert!(table.checkpoint_sample().pause_age.is_none());
    // A 200 ms CAS window at 12k rows/s. Use 24 separate accepted batches.
    for batch_id in 0..24 {
        let start = 1000 + 100 * batch_id;
        let put = table
            .put(batch((start..start + 100).collect()))
            .await
            .unwrap();
        table.await_indexed(put.commit_point()).await.unwrap();
    }
    let result = table
        .update(crate::api::Update::new(batch(vec![1]).records))
        .await
        .unwrap();
    table.await_indexed(result.commit_point()).await.unwrap();
    let old = table.read_view().unwrap();
    assert!(old.roots().overlays().next().is_none());
    let service = &table.inner.service;
    let workspace = service
        .handoff_workspace
        .borrow(c.write.index_workspace_bytes)
        .await
        .unwrap();
    let exact = service.exact_work.clone().try_acquire_owned().unwrap();
    let saturation = {
        use crate::resources::Claim;
        let mut tx = service.resources.lock();
        let pool = c.write.index_handoff_pool_bytes;
        let free = tx.available(&Claim::global("index handoff", 0, pool));
        assert!(free >= c.write.index_handoff_bytes);
        service
            .resources
            .reserve(
                &mut tx,
                vec![Claim::global("index handoff", free, pool)],
                "M9 saturation",
            )
            .unwrap()
    };
    let switch = &table.inner.publication_hooks;
    switch.arm(publication_tests::Hold::Switch);
    hook.release.notify_one();
    crate::write::tests::until(|| switch.entered.load(Ordering::Acquire)).await;
    let put = table.put(batch(vec![10])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    // Close suffix admission exactly as a bounded switch-race loss would.
    table
        .inner
        .gate
        .lock()
        .unwrap()
        .suffix
        .upgrade()
        .unwrap()
        .remaining
        .store(0, Ordering::Relaxed);
    assert!(matches!(
        table.try_submit_put(batch(vec![11])),
        Err(EngineError::Backlog {
            reason: "physical install suffix"
        })
    ));
    let waiting = table.put(batch(vec![11]));
    tokio::pin!(waiting);
    assert!(futures_util::poll!(&mut waiting).is_pending());
    switch.release.notify_one();
    waiter.wait().await.unwrap();
    drop((workspace, exact, saturation));
    assert_eq!(
        table.checkpoint_sample().local.completed_h,
        put.original.csn
    );
    assert_eq!(switch.pause_acquisitions.load(Ordering::Relaxed), 0);
    assert_eq!(table.checkpoint_sample().local.switch_races, 1);
    let sample = table.maintenance_sample().compaction;
    let job = sample.lifecycle.jobs().next_back().unwrap();
    assert!(job.installed);
    eprintln!(
        "M9 saturated physical remap={} us switch={} us",
        job.remap_us, job.switch_us
    );
    table.inner.release_maintenance();
    let new = table.read_view().unwrap();
    assert_eq!(new.checkpoint_csn(), snapshot.checkpoint);
    assert_eq!(new.indexed_csn(), put.original.csn);
    let old_updates = old.roots().updates();
    let new_updates = new.roots().updates();
    let before = old_updates.base_files().next().unwrap().0;
    let after = new_updates.base_files().next().unwrap().0;
    assert_ne!(before, after);
    let resumed = waiting.await.unwrap();
    table.await_indexed(resumed.commit_point()).await.unwrap();
    assert!(
        new.directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .directory
            .position(after)
            .is_some()
    );
    table.close().await.unwrap();
}
