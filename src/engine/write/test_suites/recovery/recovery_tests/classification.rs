use std::sync::Mutex;
use std::time::Duration;

use super::Disk;
use crate::api::{EngineError, IndexTracker, OperationState, OperationTracker, Writer};
use crate::catalog::CatalogError;
use crate::database::Database;
use crate::object_store::ObjectError;
use crate::wal::TableHistory;
use crate::write::{WriteTable, publication_tests, tests};

struct Fault {
    history: TableHistory,
    error: EngineError,
    observed: Option<CatalogError>,
}
static FAULT: Mutex<Option<Fault>> = Mutex::new(None);

pub(crate) fn inject(writer: &WriteTable) {
    if let Some(fault) = FAULT
        .lock()
        .unwrap()
        .as_ref()
        .filter(|f| &f.history == writer.identity())
    {
        *writer.inner.index_hooks.error.lock().unwrap() = Some(fault.error.clone());
    }
}

pub(crate) fn observe(history: &TableHistory, error: &CatalogError) {
    if let Some(fault) = FAULT
        .lock()
        .unwrap()
        .as_mut()
        .filter(|f| &f.history == history)
    {
        fault.observed = Some(error.clone());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_index_errors_keep_their_class_through_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.checkpoint.interval = Duration::ZERO;
    config.checkpoint.trigger_bytes = u64::MAX;
    let objects = Disk::new(dir.path());
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let writer = super::create(&db).await;
    let id = writer.identity().clone();
    writer.put(tests::batch(vec![1])).await.unwrap();
    let second = writer.put(tests::batch(vec![2])).await.unwrap();
    drop(writer);
    db.close().await.unwrap();
    let mut failures = Vec::new();
    for limit in [1, 2] {
        config.write.index_max_revisions = limit;
        for error in [
            EngineError::MaintenanceDeadline { phase: "Q build" },
            EngineError::Object(ObjectError::Transient("index read".into())),
            EngineError::ResourceExhausted {
                resource: "Q workspace",
            },
            EngineError::Unsupported {
                operation: "replay format",
            },
            EngineError::Corruption {
                reason: "damaged payload".into(),
            },
        ] {
            *FAULT.lock().unwrap() = Some(Fault {
                history: id.clone(),
                error: error.clone(),
                observed: None,
            });
            let public = Database::open(objects.clone(), config.clone(), "db".into())
                .await
                .err()
                .expect("injected failure");
            let private = FAULT
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .observed
                .expect("restore error");
            let correct = |e: &CatalogError| match &error {
                EngineError::ResourceExhausted { .. } => {
                    matches!(e, CatalogError::ResourceExhausted)
                }
                EngineError::Unsupported { .. } => matches!(e, CatalogError::Unsupported(_)),
                EngineError::Corruption { .. } => matches!(e, CatalogError::Corruption(_)),
                _ => matches!(e, CatalogError::RecoveryRequired(_)),
            };
            if !correct(&private) || !correct(&public) {
                failures.push((limit, error, private, public));
            }
        }
    }
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    let writer = db.writer(&id).unwrap();
    assert_eq!(
        writer.watermarks().unwrap().committed(),
        second.commit_point()
    );
    assert!(
        matches!(writer.resolve_operation(second.operation).await.unwrap().state,OperationState::Committed(r) if r.result.original==second.original)
    );
    db.close().await.unwrap();
    assert!(failures.is_empty(), "{failures:?}");
}
