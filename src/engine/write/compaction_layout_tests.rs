//! Real-path check of the compaction layout model in
//! `checkpoint::compaction::sim`.
use std::sync::Arc;

use futures_util::future::BoxFuture;

use super::WriteTable;
use super::analytics_checkpoint_tests::{
    FilesStreamFixture, Reader, compaction_flush_values, compaction_potential, fixture_files, setup,
};
use super::publication_tests::Memory;
use crate::api::{EngineError, ServiceLifecycle};
use crate::checkpoint::compaction::Readers;
use crate::checkpoint::compaction::sim::{self, FileShape, Mirror, SplitPlan};
use crate::index::base::{DescriptorRequest, DescriptorSource, DescriptorStream};
use crate::storage::analytics::page::FileKey;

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
fn cluster_id(key: &[u8]) -> u64 {
    assert_eq!(key.len(), 10, "single int64 cluster key");
    let bytes: [u8; 8] = key[2..].try_into().unwrap();
    u64::try_from((u64::from_be_bytes(bytes) ^ (1 << 63)) as i64).unwrap()
}

async fn file_shapes(table: &WriteTable, reader: &Reader<Memory>) -> Vec<(FileKey, FileShape)> {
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
            (FileKey::from_file(file.data()), shape)
        })
        .collect()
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
        .map(|(_, shape)| shape)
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
        // Keep rows_per_file * max_files >= max_rows.
        config.checkpoint.max_files = 1024;
        config.compaction.enabled = true;
        config.compaction.target_rows = 128;
        // Each job reserves its worst-case retry bytes in the rolling window.
        config.compaction.io_budget_bytes_per_window = 1 << 40;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_service, table, _objects, reader) = setup(&config).await;
        let mut mirror = Mirror::new(64, 128);
        let mut jobs = 0;
        let mut non_input_plans = 0;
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
                let ready = table.request_compaction().unwrap().wait().await.unwrap();
                if ready.compaction.is_none() {
                    break;
                }
                table.publish_checkpoint().unwrap().wait().await.unwrap();
                let after = file_shapes(&table, &reader).await;
                let inputs: Vec<_> = before
                    .into_iter()
                    .filter(|(key, _)| !after.iter().any(|(other, _)| other == key))
                    .map(|(_, shape)| shape)
                    .collect();
                let mut layout: Vec<_> = after.into_iter().map(|(_, shape)| shape).collect();
                layout.sort_unstable();
                if mirror.rewrite(&inputs, &layout) == SplitPlan::NonInputBoundaries {
                    non_input_plans += 1;
                }
                jobs += 1;
                assert_layout_matches(name, step, &table, &reader, &mirror).await;
            }
        }
        assert!(jobs > 0, "{name} ran no compaction job");
        println!(
            "FIDELITY,{name},flushes={},jobs={jobs},non_input_plans={non_input_plans}",
            batches.len()
        );
        table.close().await.unwrap();
    }
}
