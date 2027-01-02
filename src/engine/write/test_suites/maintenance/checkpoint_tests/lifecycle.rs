//! Lifecycle admission at both sides of the consolidation registration barrier.
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::execution::memory_pool::MemoryConsumer;

use super::*;
use crate::api::{Put, Update};
use crate::catalog::{CreateOptions, DropOptions, TableSpec};
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::maintenance_tests::{checkpoint, create};
use crate::write::publication_tests::{Memory, configured};

async fn dense_update(db: &Database<Memory>) -> WriteTable {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"wide", "columns":{"id":{"type":"int64"}, "score":{"type":"int64"}, "body":{"type":"utf8"}},
        "keys":{"pk":["id"]}, "primary_key":"pk"
    })).unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "wide".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&receipt.identity).unwrap();
    for i in 0..16 {
        table
            .put(Put::new(
                RecordBatch::try_from_iter([
                    ("id", Arc::new(Int64Array::from(vec![i])) as ArrayRef),
                    ("score", Arc::new(Int64Array::from(vec![0]))),
                    ("body", Arc::new(StringArray::from(vec!["payload"]))),
                    ("value", Arc::new(StringArray::from(vec!["untouched"]))),
                ])
                .unwrap(),
            ))
            .await
            .unwrap();
    }
    checkpoint(&table).await;
    let updated = table
        .update(Update::new(
            RecordBatch::try_from_iter([
                (
                    "value",
                    Arc::new(StringArray::from(vec!["new"; 16])) as ArrayRef,
                ),
                ("id", Arc::new(Int64Array::from_iter_values(0..16))),
                ("score", Arc::new(Int64Array::from_iter_values(1..17))),
            ])
            .unwrap(),
        ))
        .await
        .unwrap();
    table.await_indexed(updated.commit_point()).await.unwrap();
    table
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consolidation_lifecycle_barrier_drains_or_resumes() {
    for schedule in ["close", "drop", "abort", "before_register"] {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = configured(&dir);
        cfg.checkpoint.interval = Duration::ZERO;
        cfg.checkpoint.trigger_bytes = u64::MAX;
        cfg.wal.max_open_logs = 1;
        cfg.catalog.drop_retention = Duration::ZERO;
        let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
            .await
            .unwrap();
        let table = dense_update(&db).await;
        let queries = table.inner.service.queries.clone();
        let bytes = table.inner.service.config.query.memory_bytes;
        let pool = queries.memory().view("foreground".into(), bytes);
        let held = MemoryConsumer::new("foreground").register(&pool);
        held.try_grow(bytes as usize).unwrap();
        let reads = queries.hooks.consolidation_reads.load(Ordering::Acquire);
        let mut entered = queries.hooks.consolidation.subscribe();
        let hook = &table.inner.checkpoint_hooks;
        if schedule == "before_register" {
            hook.hold();
        }
        let waiter = table.request_checkpoint().unwrap();
        if schedule == "before_register" {
            until(|| hook.entered()).await;
            table.begin_drop("drop".into()).unwrap();
            hook.release();
        } else {
            tokio::time::timeout(Duration::from_secs(10), entered.changed())
                .await
                .unwrap()
                .unwrap();
            match schedule {
                "close" => {
                    db.close().await.unwrap();
                }
                "drop" => {
                    db.catalog()
                        .drop_table(
                            "wide",
                            DropOptions {
                                operation_id: "drop".into(),
                                if_exists: false,
                            },
                        )
                        .await
                        .unwrap();
                }
                _ => table.begin_drop("drop".into()).unwrap(),
            }
        }
        let result = tokio::time::timeout(Duration::from_secs(10), waiter.wait())
            .await
            .unwrap();
        assert_eq!(
            queries.hooks.consolidation_reads.load(Ordering::Acquire),
            reads
        );
        assert!(table.checkpoint_sample().failure.is_none(), "{schedule}");
        drop(held);
        if schedule == "close" {
            assert!(matches!(result, Err(EngineError::Closed)));
            continue;
        }
        assert!(
            matches!(result, Err(EngineError::DropPending { operation }) if operation == "drop")
        );
        if schedule == "drop" {
            drop(table);
            until(|| db.test_history_slots() == 1).await;
            create(&db, "replacement").await;
        } else {
            table.abort_drop("drop").unwrap();
            checkpoint(&table).await;
            assert_eq!(table.watermarks().unwrap().checkpointed().csn, 17);
        }
        db.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_retains_uncertain_dispatched_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), config, "db".into())
        .await
        .unwrap();
    let table = create(&db, "dispatched").await;
    let put = table.put(batch(vec![1])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    let id = table
        .request_checkpoint()
        .unwrap()
        .wait()
        .await
        .unwrap()
        .publication
        .unwrap();
    memory.mode.store(1, Ordering::Release);
    assert!(
        matches!(table.publish_checkpoint().unwrap().wait().await, Err(EngineError::PublicationUnknown {publication_id, ..}) if publication_id == id)
    );
    assert!(matches!(
        db.close().await,
        Err(crate::catalog::CatalogError::RecoveryRequired(_))
    ));
}
