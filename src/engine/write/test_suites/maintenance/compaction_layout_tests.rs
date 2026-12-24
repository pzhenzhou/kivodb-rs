//! Real-path check of the compaction layout model in
//! `checkpoint::compaction::sim`.
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::time::Instant;

use super::WriteTable;
use super::analytics_checkpoint_tests::{
    FilesStreamFixture, Reader, compaction_flush_values, compaction_potential, fixture_files, setup,
};
use super::publication_tests::Memory;
use crate::api::ServiceLifecycle;
use crate::checkpoint::compaction::sim::{self, FileShape, Mirror, RealFile, SplitPlan};
use crate::checkpoint::compaction::{CompactionRequest, Cursor, Readers};
use crate::domain::error::EngineError;
use crate::index::base::{DescriptorRequest, DescriptorSource, DescriptorStream};
use crate::resources::Retained;

/// Reads the file directory of each requested snapshot, so that repeated
/// compaction checks see the current files.
struct LiveFilesFixture {
    reader: Arc<Reader<Memory>>,
}
impl DescriptorSource for LiveFilesFixture {
    fn open(
        &self,
        request: DescriptorRequest,
    ) -> BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>> {
        Box::pin(async move {
            let files = fixture_files(&self.reader, request.snapshot.clone()).await;
            Ok(Box::new(FilesStreamFixture {
                snapshot: request.snapshot,
                files: files.into_iter(),
                max: request.max_files,
                lease: request.lease,
            }) as Box<dyn DescriptorStream>)
        })
    }
}

/// Decodes the single int64 `id` cluster key of the test table. The last
/// eight bytes hold the sign-flipped big-endian value; the layout comparison
/// with the model fails if this assumption is wrong.
pub(super) fn cluster_id(key: &[u8]) -> u64 {
    assert_eq!(key.len(), 10, "single int64 cluster key");
    let bytes: [u8; 8] = key[2..].try_into().unwrap();
    u64::try_from((u64::from_be_bytes(bytes) ^ (1 << 63)) as i64).unwrap()
}

/// Integer shape, encoded data bytes and file id of every current file.
async fn file_shapes(table: &WriteTable, reader: &Reader<Memory>) -> Vec<RealFile> {
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    fixture_files(reader, snapshot)
        .await
        .into_iter()
        .map(|file| {
            let (min, max) = file.data().cluster_bounds();
            let shape = FileShape {
                min: cluster_id(min),
                max: cluster_id(max),
                rows: file.data().row_count(),
                deleted: file.deleted().cardinality(),
            };
            RealFile { shape, state: file }
        })
        .collect()
}

/// The live rows of the current base, read through the compaction cursor.
async fn live_keys(table: &WriteTable, reader: &Reader<Memory>) -> Vec<u64> {
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let mut keys = Vec::new();
    for file in fixture_files(reader, snapshot.clone()).await {
        let mut cursor = Cursor::open(
            reader,
            CompactionRequest {
                snapshot: snapshot.clone(),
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
        while let Some((_, rows)) = cursor.next().await.unwrap() {
            keys.extend(rows.into_iter().map(|row| cluster_id(&row.cluster)));
        }
    }
    keys.sort_unstable();
    keys
}

async fn assert_layout_matches(
    workload: &str,
    step: usize,
    table: &WriteTable,
    reader: &Reader<Memory>,
    mirror: &Mirror,
) {
    let mut real: Vec<_> = file_shapes(table, reader)
        .await
        .into_iter()
        .map(|file| file.shape)
        .collect();
    real.sort_unstable();
    assert_eq!(real, mirror.files(), "{workload} step {step}: file shapes");
    let (dead_rows, files, live_fanout, live_rows) = compaction_potential(table, reader).await;
    let model = mirror.shape();
    assert_eq!(
        (dead_rows, files, live_fanout as u64, live_rows),
        (
            model.dead_rows,
            model.files,
            model.live_fanout,
            model.live_rows
        ),
        "{workload} step {step}: potential"
    );
    assert!(
        live_keys(table, reader).await == mirror.live_keys(),
        "{workload} step {step}: visible keys"
    );
}

/// Compares the layout model of `checkpoint::compaction::sim` with the real
/// write path after every flush and every compaction job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn analytics_compaction_layout_model_matches_write_path() {
    for (name, batches) in sim::fidelity_workloads() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = super::publication_tests::configured(&directory);
        config.checkpoint.rows_per_file = 64;
        config.checkpoint.max_files = 1024;
        config.compaction.enabled = true;
        config.compaction.target_rows = 128;
        // Each job reserves its worst-case retry bytes in the rolling window.
        config.compaction.io_budget_bytes_per_window = 1 << 40;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_service, table, _objects, reader) = setup(&config).await;
        // The test owns the schedule: a background maintenance turn checks
        // only an enabled table, so compaction is enabled only around each
        // explicit job. The catalog stays maintained while it is disabled.
        table.set_compaction_enabled(false).unwrap();
        let mut mirror = Mirror::new(64, 128);
        let mut jobs = 0;
        let mut non_input_plans = 0;
        let mut rejected = 0;
        let mut byte_model_changes = 0;
        for (step, keys) in batches.iter().enumerate() {
            let values = keys
                .iter()
                .map(|key| i64::try_from(*key).unwrap())
                .collect();
            compaction_flush_values(&table, values).await;
            mirror.flush(keys);
            if step == 0 {
                table
                    .bind_analytics_compaction(Readers {
                        files: Arc::new(LiveFilesFixture {
                            reader: reader.clone(),
                        }),
                        rows: reader.clone(),
                    })
                    .await
                    .unwrap();
            }
            assert_layout_matches(name, step, &table, &reader, &mirror).await;
            for _ in 0..2 {
                let before = file_shapes(&table, &reader).await;
                let prediction = mirror.predict(&before);
                if prediction.model_bytes != prediction.real_bytes {
                    byte_model_changes += 1;
                }
                let predicted = prediction.real_bytes;
                table.set_compaction_enabled(true).unwrap();
                let outcome = table.request_compaction().unwrap().wait().await;
                if !matches!(&outcome, Ok(ready) if ready.compaction.is_some()) {
                    table.set_compaction_enabled(false).unwrap();
                }
                let ready = match outcome {
                    Ok(ready) => ready,
                    // The publication gate rejected the built plan; the
                    // simulator records the same outcome as a rejected job.
                    Err(EngineError::CompactionNoBenefit) => {
                        rejected += 1;
                        assert!(predicted.is_some(), "{name} step {step}: model has no plan");
                        mirror.reject_predicted();
                        assert_layout_matches(name, step, &table, &reader, &mirror).await;
                        continue;
                    }
                    Err(error) => panic!("{name} step {step}: compaction failed: {error}"),
                };
                if ready.compaction.is_none() {
                    assert!(
                        predicted.is_none(),
                        "{name} step {step}: model selected a plan"
                    );
                    break;
                }
                table.publish_checkpoint().unwrap().wait().await.unwrap();
                table.set_compaction_enabled(false).unwrap();
                let after = file_shapes(&table, &reader).await;
                let inputs: Vec<_> = before
                    .into_iter()
                    .filter(|file| {
                        !after.iter().any(|other| {
                            other.state.data().file_id() == file.state.data().file_id()
                        })
                    })
                    .map(|file| file.shape)
                    .collect();
                let mut real_inputs = inputs.clone();
                real_inputs.sort_unstable();
                assert_eq!(
                    predicted.as_ref(),
                    Some(&real_inputs),
                    "{name} step {step}: selected inputs differ"
                );
                let mut layout: Vec<_> = after.into_iter().map(|file| file.shape).collect();
                layout.sort_unstable();
                if mirror.rewrite(&inputs, &layout, cluster_id) == SplitPlan::NonInputBoundaries {
                    non_input_plans += 1;
                }
                jobs += 1;
                assert_layout_matches(name, step, &table, &reader, &mirror).await;
            }
        }
        assert!(jobs > 0, "{name} ran no compaction job");
        println!(
            "FIDELITY,{name},flushes={},jobs={jobs},non_input_plans={non_input_plans},rejected={rejected},\
             byte_model_changes={byte_model_changes}",
            batches.len()
        );
        table.close().await.unwrap();
    }
}
