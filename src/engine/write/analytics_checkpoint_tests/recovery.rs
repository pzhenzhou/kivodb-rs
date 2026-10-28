use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use super::super::publication_tests;
use super::super::publication_tests::Memory;
use super::super::recovery::UnavailableRecoverySource;
use super::*;
use crate::api::{
    EngineError, OperationState, OperationTracker, QueryableTracker, ServiceLifecycle, Writer,
};
use crate::authority;
use crate::catalog::persistence::Limits;
use crate::catalog::{AnalyticsSpec, CatalogError};
use crate::common::config::AnalyticsFormatLimits;
use crate::storage::analytics::ObjectKind;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_recovery_roots_only_then_tail_replay_and_original_result() {
    let dir = tempfile::tempdir().unwrap();
    let c = publication_tests::configured(&dir);
    let (service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let tail = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_queryable(tail.revision()).await.unwrap();
    let raw = table
        .read_view()
        .unwrap()
        .tail()
        .record(tail.original.revision)
        .unwrap()
        .record
        .clone();
    let limits = Limits {
        catalog: c.catalog.clone(),
        objects: c.objects.clone(),
        schema: table.inner.definition.limits().clone(),
    };
    let head = authority::restore(memory.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    let recovered = WriteTable::prepared(table.inner.definition.clone(), service.clone());
    recovered.bind_base(&head).unwrap();
    recovered.bind_remote(memory.clone(), limits, head);
    assert!(matches!(
        recovered
            .recover_analytics(&UnavailableRecoverySource)
            .await,
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(recovered.inner.publication.lock().unwrap().runs.ingested, 0);
    reader.reads.lock().unwrap().clear();
    let source = RecoveryFixture {
        reader: reader.clone(),
        snapshot,
    };
    assert_eq!(
        recovered.recover_analytics(&source).await.unwrap().0,
        first.original.revision
    );
    assert_eq!(
        reader
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|k| **k == ObjectKind::DirectoryPack)
            .count(),
        3
    );
    assert_eq!(
        reader
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|kind| **kind == ObjectKind::FileMetadata)
            .count(),
        3
    );
    assert!(!reader.reads.lock().unwrap().iter().any(|k| matches!(
        k,
        ObjectKind::Data | ObjectKind::Results | ObjectKind::Selection
    )));
    {
        let p = recovered.inner.publication.lock().unwrap();
        assert_eq!(p.runs.ingested, first.original.revision);
        assert_eq!(p.index.view.queryable(), first.original.revision);
        assert!(p.runs.results.is_empty());
    }
    recovered.replay(raw).unwrap();
    recovered.activate().unwrap();
    recovered.await_queryable(tail.revision()).await.unwrap();
    let view = recovered.read_view().unwrap();
    assert_eq!(view.checkpoint(), first.original.revision);
    assert_eq!(view.queryable(), tail.original.revision);
    assert_eq!(view.roots().base_overlay().len(), 1);
    assert!(
        matches!(recovered.resolve_operation(first.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result == first)
    );
    let _ = recovered.close().await;
    let _ = table.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_recovery_database_startup_uses_injected_roots_and_retained_wal() {
    use crate::catalog::{CreateOptions, TableSpec};
    use crate::database::Database;
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.gc.enabled = true;
    c.write.maintenance_bytes += 2 * c.gc.scan_bytes;
    let memory = Arc::new(Memory::default());
    let db = Database::initialize_with_analytics_recovery(
        memory.clone(),
        c.clone(),
        "recovery".into(),
        Arc::new(UnavailableRecoverySource),
    )
    .await
    .unwrap();
    let mut spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"events","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    spec.analytics = Some(AnalyticsSpec {
        layout: Default::default(),
        limits: AnalyticsFormatLimits::correctness_profile(),
    });
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    table
        .bind_analytics_checkpoint(
            memory.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
        )
        .unwrap();
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let tail = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_queryable(tail.revision()).await.unwrap();
    db.close().await.unwrap();
    assert!(matches!(
        Database::open(memory.clone(), c.clone(), "recovery".into()).await,
        Err(CatalogError::Unsupported(_))
    ));
    reader.reads.lock().unwrap().clear();
    let source = Arc::new(RecoveryFixture {
        reader: reader.clone(),
        snapshot,
    });
    let reopened = Database::open_with_analytics_recovery(
        memory.clone(),
        c.clone(),
        "recovery".into(),
        source,
    )
    .await
    .unwrap();
    let recovered = reopened.writer(&created.identity).unwrap();
    recovered.await_queryable(tail.revision()).await.unwrap();
    assert_eq!(
        recovered.progress().unwrap().checkpoint().revision,
        first.original.revision
    );
    assert_eq!(
        recovered.progress().unwrap().ingested().revision,
        tail.original.revision
    );
    assert!(!reader.reads.lock().unwrap().contains(&ObjectKind::Data));
    assert!(
        matches!(recovered.resolve_operation(first.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result == first)
    );
    reopened.close().await.unwrap();
    let before = memory
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.as_str().ends_with("CURRENT.json"))
        .map(|(k, v)| (k.clone(), v.bytes.as_slice().to_vec()))
        .collect::<HashMap<_, _>>();
    assert!(
        Database::initialize(memory.clone(), c, "recovery".into())
            .await
            .is_err()
    );
    let after = memory
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.as_str().ends_with("CURRENT.json"))
        .map(|(k, v)| (k.clone(), v.bytes.as_slice().to_vec()))
        .collect::<HashMap<_, _>>();
    assert_eq!(before, after);
}
