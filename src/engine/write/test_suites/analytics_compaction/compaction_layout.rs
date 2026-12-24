use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use tokio::time::Instant;
use tokio::{task, time};

use super::super::{analytics_tests, publication_tests};
use super::*;
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::catalog::{AnalyticsSpec, TableSpec};
use crate::checkpoint;
use crate::checkpoint::build::{Directory, Input};
use crate::checkpoint::compaction::Readers;
use crate::common::config::AnalyticsFormatLimits;
use crate::domain::error::EngineError;
use crate::resources::Retained;
use crate::wal::{SchemaDefinition, TableHistory};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_f7_purge_does_not_combine_across_protected_gap() {
    let directory = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&directory);
    let (_service, table, _objects, reader) = setup(&config).await;
    for values in [vec![1, 100], vec![150], vec![201, 300], vec![1, 300]] {
        let result = table.put(batch(values)).await.unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    // Isolate the two purge inputs and the protected live middle file.
    let files: Vec<_> = files
        .into_iter()
        .filter(|file| file.deleted().cardinality() > 0 || file.data().row_count() == 1)
        .collect();
    // This descriptor fixture represents a three-file virtual directory.
    // Keep its count consistent with the isolated leaves used by the regression.
    let mut isolated = snapshot.as_ref().clone();
    let source = snapshot.files.as_ref().unwrap();
    let entries = files
        .iter()
        .map(|file| {
            let position = source.directory.position(file.data().file_id()).unwrap();
            source.directory.shards[position.shard]
                .shard
                .entry(&source.layout, position.row, usize::MAX)
                .unwrap()
        })
        .collect();
    let roots = files
        .iter()
        .map(|file| (file.data().file_id().to_owned(), file.deleted().clone()))
        .collect();
    isolated.files = Some(fixtures::virtual_files(source, entries, roots));
    let snapshot = Arc::new(isolated);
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
        !(selected.len() == 2 && selected.iter().all(|file| file.deleted().cardinality() > 0)),
        "purge must not combine the two sides while leaving the middle file outside"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_fixed_example_builds_two_outputs_and_reduces_potential() {
    use crate::checkpoint::compaction::select;
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 8;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&config).await;
    let mut inputs = Vec::new();
    let mut previous = Vec::new();
    for (index, values) in [
        vec![3, 7, 12, 20],
        vec![25, 31, 44, 50],
        vec![5, 9, 18, 27],
        vec![33, 41, 48, 60],
        vec![1, 8, 15, 22],
        vec![29, 36, 47, 55],
        vec![2, 3, 11, 12],
        vec![57, 58],
    ]
    .into_iter()
    .enumerate()
    {
        compaction_flush_values(&table, values).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot).await;
        let added = files
            .iter()
            .find(|file| !previous.contains(&FileKey::from_file(file.data())))
            .unwrap();
        if [0, 2, 4, 6].contains(&index) {
            inputs.push(FileKey::from_file(added.data()));
        }
        previous = files
            .iter()
            .map(|file| FileKey::from_file(file.data()))
            .collect();
    }
    assert_eq!(compaction_potential(&table, &reader).await, (2, 8, 77, 28));
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let entries: Vec<_> = files
        .iter()
        .map(|file| {
            let entry = crate::checkpoint::compaction::catalog::entry(file.clone(), None).unwrap();
            entry
                .closing
                .set(crate::storage::analytics::file_write::ClosingReason::EarlyFlush)
                .unwrap();
            entry
        })
        .collect();
    let selected: Vec<_> = entries
        .iter()
        .filter(|entry| inputs.contains(&entry.key))
        .cloned()
        .collect();
    let candidate = select::evaluate(selected, &entries, &config.compaction, 4, false)
        .unwrap()
        .candidate()
        .unwrap();
    assert_eq!(candidate.estimated.len(), 2);
    assert!(candidate.cuts.is_empty());
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    // Pin the specified plan after selection and before worker admission.
    let permit = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let completion = table.request_compaction().unwrap();
    time::timeout(Duration::from_secs(10), async {
        loop {
            if service.compaction_queue.lock().unwrap().ready_count() == 1 {
                break;
            }
            task::yield_now().await;
        }
    })
    .await
    .unwrap();
    super::super::compaction::replace_candidate_for_test(&table.inner, candidate);
    drop(permit);
    let ready = completion.wait().await.unwrap();
    let evidence = ready.compaction.as_ref().unwrap();
    assert_eq!(
        (
            evidence.input_files,
            evidence.output_files,
            evidence.removed_dead_rows
        ),
        (4, 2, 2)
    );
    assert!(evidence.read_gain > 0.0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(compaction_potential(&table, &reader).await, (0, 6, 49, 28));
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_actual_no_benefit_cleans_output_and_is_not_rebuilt() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.compaction.target_rows = 8;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2, 3, 4]).await;
    compaction_flush_values(&table, vec![10, 11, 12, 13]).await;
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let readers = Readers {
        files: Arc::new(FilesFixture {
            snapshot: snapshot.clone(),
            files,
        }),
        rows: reader,
    };
    // This test owns selection and passes readers directly to the backend.
    // Binding them would let automatic selection borrow the same workspace.
    let plan = super::super::compaction::prepare(&table.inner, snapshot.clone(), &readers)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(plan.estimated.len(), 1);
    super::super::compaction::replace_candidate_for_test(&table.inner, plan.clone());
    let backend = table
        .inner
        .checkpoint
        .lock()
        .unwrap()
        .compaction_backend()
        .unwrap();
    let path = directory.path().join("no-benefit-output");
    let permit = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let local = Directory::reserved(path.clone(), permit);
    let mut actual = config.checkpoint.clone();
    actual.rows_per_file = 4; // Force an encoding split that the estimate did not predict.
    let input = Input::IndexedView(view);
    let result = backend
        .compact(
            input,
            local,
            actual,
            Some(readers.clone()),
            &mut checkpoint::compaction::AttemptStage::Admission,
        )
        .await;
    let failure = match result {
        Err(failure) => failure,
        Ok(_) => panic!("no-progress rewrite published"),
    };
    assert!(
        matches!(failure.error, EngineError::CompactionNoBenefit),
        "expected no benefit, got {:?}",
        failure.error
    );
    assert!(failure.debt.is_none() && failure.cleanup_failure.is_none());
    assert!(!path.exists());
    super::super::compaction::finished(
        &table.inner,
        &plan,
        Some(&failure.error),
        &table.compaction_config(),
    )
    .unwrap();
    for _ in 0..3 {
        assert!(
            super::super::compaction::prepare(&table.inner, snapshot.clone(), &readers)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    // A compaction failure must not block the next ordinary flush.
    compaction_flush_values(&table, vec![100]).await;
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_purge_reports_capacity_then_reduces_dead_rows() {
    use crate::checkpoint::compaction::{catalog, select};
    for target in [10, 50] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.compaction.target_rows = target;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_service, table, _objects, reader) = setup(&config).await;
        compaction_flush_values(&table, (0..100).collect()).await;
        compaction_flush_values(&table, (0..50).collect()).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot.clone()).await;
        let entries: Vec<_> = files
            .iter()
            .map(|file| catalog::entry(file.clone(), None).unwrap())
            .collect();
        let input = entries
            .iter()
            .find(|file| file.deleted() == 50)
            .unwrap()
            .clone();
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
        let builds = table.checkpoint_sample().builds;
        if target == 10 {
            assert!(
                table
                    .request_compaction()
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .publication
                    .is_none()
            );
            assert_eq!(table.checkpoint_sample().builds, builds);
            assert!(table.maintenance_sample().compaction.capacity_conflict);
            assert_eq!(
                table.read_view().unwrap().directories().unwrap().generation,
                snapshot.generation
            );
        } else {
            let plan = select::evaluate(vec![input], &entries, &config.compaction, 4, false)
                .unwrap()
                .candidate()
                .unwrap();
            let report = fixed_compaction(&table, plan).await;
            let evidence = report.compaction.unwrap();
            assert_eq!(
                (
                    evidence.input_files,
                    evidence.output_files,
                    evidence.removed_dead_rows
                ),
                (1, 1, 50)
            );
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            assert_eq!(compaction_potential(&table, &reader).await.0, 0);
        }
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_outputs_never_cross_protected_gap() {
    use crate::checkpoint::compaction::select;
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 8;
    config.compaction.fan_in = 2;
    config.compaction.warn_fanout = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&config).await;
    for values in [
        vec![1, 10],
        vec![2, 9],
        vec![100, 110],
        vec![101, 109],
        vec![50, 60],
    ] {
        compaction_flush_values(&table, values).await;
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let entries: Vec<_> = files
        .iter()
        .map(|file| {
            let entry = crate::checkpoint::compaction::catalog::entry(file.clone(), None).unwrap();
            entry
                .closing
                .set(crate::storage::analytics::file_write::ClosingReason::EarlyFlush)
                .unwrap();
            entry
        })
        .collect();
    let middle = entries[2].clone();
    let inputs = entries
        .iter()
        .filter(|file| file.key != middle.key)
        .cloned()
        .collect();
    assert!(
        select::evaluate(inputs, &entries, &config.compaction, 4, false)
            .unwrap()
            .candidate()
            .is_none()
    );
    let gap = middle.bounds();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    let evidence = table
        .request_compaction()
        .unwrap()
        .wait()
        .await
        .unwrap()
        .compaction
        .unwrap();
    assert_eq!(evidence.output_files, 1);
    assert!(
        evidence
            .output_bounds
            .iter()
            .all(|output| !(output.min.as_slice() < gap.1 && output.max.as_slice() > gap.0))
    );
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot).await;
    assert_eq!(files.len(), 4);
    assert!(
        files
            .iter()
            .any(|file| FileKey::from_file(file.data()) == middle.key)
    );
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_partition_values_do_not_force_file_splits() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 3;
    config.compaction.target_rows = 24576;
    // Keep the 8,192-row pieces premature under the producer's own limits.
    config.checkpoint.rows_per_file = 24576;
    // Relocating 24,576 keys costs more than the smaller packing fixtures.
    config.compaction.reference_ranges = 8192;
    config.compaction.memory_bytes = 128 << 20;
    // The existing Q admission model reserves worst-case tree copies for one
    // 8192-row revision. These are quota ceilings, not measured allocations.
    config.checkpoint.memory_bytes = 64 << 20;
    config.checkpoint.resident_bytes = 128 << 20;
    config.checkpoint.temp_bytes = 256 << 20;
    config.write.index_workspace_bytes = 512 << 20;
    config.write.maintenance_bytes = 2048 << 20;
    config.write.index_retained_bytes = 8 << 30;
    config.write.index_retained_global_bytes = 16 << 30;
    config.write.index_handoff_bytes = 9 << 30;
    config.write.index_handoff_pool_bytes = 32 << 30;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, original, _source) = analytics_tests::fixture(&config).await;
    original.close().await.unwrap();
    let mut spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"partitioned","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","partition_key":"pk","value":{"nullable":true}})).unwrap();
    spec.analytics = Some(AnalyticsSpec {
        layout: Default::default(),
        limits: AnalyticsFormatLimits::correctness_profile(),
    });
    let definition = Arc::new(
        spec.compile(
            TableHistory {
                table_id: "partitioned".into(),
                history_id: "history".into(),
            },
            &Default::default(),
        )
        .unwrap(),
    );
    service
        .wal
        .create_history(
            definition.identity().clone(),
            SchemaDefinition {
                format_version: 1,
                definition: serde_json::to_value(definition.as_ref()).unwrap(),
            },
        )
        .await
        .unwrap();
    let table = WriteTable::prepared(definition, service.clone());
    table.activate().unwrap();
    let objects = publication_tests::bind_authority(&table, &config).await;
    let reader = Arc::new(Reader {
        objects: objects.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    table
        .bind_analytics_checkpoint(
            &crate::RuntimeObjects::new(objects).unwrap(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
        )
        .unwrap();
    compaction_flush_values(&table, (0..8192).collect()).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    assert_eq!(fixture_files(&reader, snapshot).await.len(), 1);
    compaction_flush_values(&table, (8192..16384).collect()).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    assert_eq!(fixture_files(&reader, snapshot).await.len(), 2);
    compaction_flush_values(&table, (16384..24576).collect()).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let plan = super::fixtures::three_file_plan(&table, &files);
    assert_eq!(files.len(), 3);
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: Arc::new(ChunkedRowsFixture(reader.clone())),
        })
        .await
        .unwrap();
    let evidence = fixed_compaction(&table, plan).await.compaction.unwrap();
    assert_eq!(evidence.input_files, 3);
    assert_eq!(evidence.output_files, 1);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot).await;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].data().row_count(), 24576);
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_unserviceable_fanout_is_health_not_put_admission() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.compaction.warn_fanout = 2;
    config.compaction.target_rows = 100;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, (0..1000).collect()).await;
    compaction_flush_values(&table, vec![10, 20]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader,
        })
        .await
        .unwrap();
    assert!(
        table
            .request_compaction()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .publication
            .is_none()
    );
    let health = table.maintenance_sample().compaction;
    assert_eq!(health.max_fanout, 2);
    assert!(health.fanout_warning && health.unserviceable);
    let accepted = table.put(batch(vec![5000])).await.unwrap();
    table.await_indexed(accepted.commit_point()).await.unwrap();
    table.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m9_stage2_wide_separator_installs_three_outputs() {
    let directory = tempfile::tempdir().unwrap();
    let mut cfg = publication_tests::configured(&directory);
    cfg.compaction.enabled = true;
    cfg.compaction.target_rows = 4;
    cfg.compaction.fan_in = 2;
    cfg.compaction.warn_fanout = 2;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&cfg).await;
    compaction_flush_values(&table, vec![1, 150, 350, 900]).await;
    for i in 1..=7 {
        let n = i * 100;
        compaction_flush_values(&table, vec![n, n + 1, n + 2, n + 3]).await;
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert_eq!(files.len(), 8);
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    let ready = table.request_compaction().unwrap().wait().await.unwrap();
    let plan = super::super::compaction::lock(&table.inner)
        .unwrap()
        .require_candidate()
        .unwrap();
    assert_eq!(plan.witnesses.len(), 6);
    assert_eq!(plan.cuts, vec![plan.witnesses[3].min.clone()]);
    let evidence = ready.compaction.unwrap();
    assert_eq!((evidence.input_files, evidence.output_files), (2, 3));
    for out in evidence.output_bounds {
        assert!(
            plan.witnesses
                .iter()
                .filter(|w| w.min <= out.max && out.min <= w.max)
                .count()
                <= 3
        );
    }
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    let files = fixture_files(&reader, view.directories().unwrap().clone()).await;
    assert_eq!(files.len(), 9);
    assert_eq!(files.iter().map(|f| f.data().row_count()).sum::<u64>(), 32);
    table.close().await.unwrap();
}
