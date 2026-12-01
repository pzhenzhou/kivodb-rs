//! Cross the legacy limit in a live history, then exit with an acknowledged WAL tail.
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};

use super::{Disk, configured};
use crate::api::{
    OperationState, OperationTracker, Put, QueryRequest, QueryableTracker, Reader, RecordCursor,
    Writer,
};
use crate::common::config::KivoConfig;
use crate::common::identity::OperationId;
use crate::database::Database;
use crate::wal::OperationResult;

fn update(revision: i64) -> Put {
    let ids = if revision == 1 { vec![7, 8] } else { vec![7] };
    let readings = vec![revision; ids.len()];
    Put {
        records: RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            ("value", Arc::new(Int64Array::from(readings)) as ArrayRef),
        ])
        .unwrap(),
        timeout: None,
    }
}

async fn write_until_crash(root: &Path) -> ! {
    let config: KivoConfig =
        serde_json::from_slice(&std::fs::read(root.join("config.json")).unwrap()).unwrap();
    let db = Database::initialize(Disk::new(root), config, "db".into())
        .await
        .unwrap();
    let writer = super::create(&db).await;
    let mut receipts = Vec::new();
    for revision in 1..=10 {
        let result = writer.put(update(revision)).await.unwrap();
        let token = result.revision();
        assert_eq!(token.revision, revision as u64);
        if matches!(revision, 1 | 10) {
            receipts.push((result.operation.as_str().to_owned(), result.original));
        }
        if matches!(revision, 1 | 5 | 9) {
            writer.await_queryable(token.clone()).await.unwrap();
            writer.request_checkpoint().unwrap().wait().await.unwrap();
            assert_eq!(
                writer.publish_checkpoint().unwrap().wait().await.unwrap(),
                token
            );
            writer.discard_local_checkpoint().await.unwrap();
        }
        if revision == 5 {
            writer.set_compaction_enabled(true).unwrap();
            let ready = writer.request_compaction().unwrap().wait().await.unwrap();
            assert_eq!(ready.compaction.unwrap().removed_dead_rows, 1);
            assert_eq!(
                writer
                    .publish_checkpoint()
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .revision,
                5
            );
            writer.set_compaction_enabled(false).unwrap();
            writer.discard_local_checkpoint().await.unwrap();
        }
    }
    assert_eq!(writer.progress().unwrap().checkpoint().revision, 9);
    std::fs::write(
        root.join("receipts.json"),
        serde_json::to_vec(&receipts).unwrap(),
    )
    .unwrap();
    std::process::exit(86);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_checkpoints_and_wal_recovery_cross_legacy_result_limit() {
    const CHILD: &str = "KIVO_REVISION_LIMIT_CHILD";
    if let Some(root) = std::env::var_os(CHILD) {
        write_until_crash(Path::new(&root)).await;
    }
    for backlog in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = configured(&dir);
        config.checkpoint.max_result_records = 4;
        config.backlog.enabled = backlog;
        config.checkpoint.interval = Duration::from_secs(3600);
        config.compaction.deleted_percent = 1;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        std::fs::write(
            dir.path().join("config.json"),
            serde_json::to_vec(&config).unwrap(),
        )
        .unwrap();
        let root = dir.path().to_owned();
        let test_name = std::thread::current().name().unwrap().to_owned();
        let status = tokio::task::spawn_blocking(move || {
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &test_name, "--nocapture"])
                .env(CHILD, root)
                .status()
                .unwrap()
        })
        .await
        .unwrap();
        assert_eq!(status.code(), Some(86), "backlog={backlog}");

        let db = Database::open(Disk::new(dir.path()), config, "db".into())
            .await
            .unwrap();
        let table = db.catalog().open_table("crash").await.unwrap();
        let writer = db.writer(table.identity()).unwrap();
        let progress = writer.progress().unwrap();
        assert_eq!(progress.checkpoint().revision, 9);
        assert_eq!(progress.ingested().revision, 10);
        writer.await_queryable(progress.ingested()).await.unwrap();
        let receipts: Vec<(String, OperationResult)> =
            serde_json::from_slice(&std::fs::read(dir.path().join("receipts.json")).unwrap())
                .unwrap();
        assert_eq!(receipts.len(), 2);
        for (id, original) in receipts {
            let resolution = writer
                .resolve_operation(OperationId::new(id).unwrap())
                .await
                .unwrap();
            assert!(
                matches!(resolution.state, OperationState::Committed(r) if r.result.original == original)
            );
        }
        let mut cursor = writer
            .query(QueryRequest::new(
                "SELECT variant_get(value, '$', 'BIGINT') FROM crash ORDER BY id",
            ))
            .await
            .unwrap();
        let mut readings = Vec::<i64>::new();
        while let Some(batch) = cursor.next().await.unwrap() {
            readings.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        assert_eq!(readings, [10, 1]);
        drop(cursor);
        let next = writer.put(update(11)).await.unwrap();
        assert_eq!(next.original.revision, 11);
        writer.await_queryable(next.revision()).await.unwrap();
        writer.request_checkpoint().unwrap().wait().await.unwrap();
        assert_eq!(
            writer.publish_checkpoint().unwrap().wait().await.unwrap(),
            next.revision()
        );
        let sample = writer.maintenance_sample();
        assert_eq!((sample.result_records, sample.result_capacity), (11, 0));
        db.close().await.unwrap();
    }
}
