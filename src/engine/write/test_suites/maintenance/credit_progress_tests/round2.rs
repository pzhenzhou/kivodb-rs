//! End-to-end retained credit tests. Database workers run on the service
//! executors. The test task controls admission, lookup and checkpoint barriers.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::{Memory, WriteTable, checkpoint, configured, until};
use crate::api::{
    EngineError, IndexTracker, OperationState, OperationTracker, PathEdit, PendingWrite, Put,
    QueryRequest, Reader, RecordCursor, Update, UpdatePaths, Writer,
};
use crate::catalog::CreateOptions;
use crate::common::config::KivoConfig;
use crate::database::Database;
use crate::resources::write_credit::{Q_RETAINED, RAW_RETAINED};
use crate::resources::{Claim, Key, Lease};
use crate::write::mutation_tests;

#[path = "round2_admission.rs"]
mod admission;
#[path = "round2_patch.rs"]
mod patch;
#[path = "round2_put.rs"]
mod put;
#[path = "round2_relocation.rs"]
mod relocation;

fn config(dir: &tempfile::TempDir) -> KivoConfig {
    let mut config = configured(dir);
    config.checkpoint.interval = Duration::from_secs(60);
    config.checkpoint.trigger_bytes = 64 << 20;
    config.write.retained_bytes = 32 << 20;
    config.write.accepted_bytes = 64 << 20;
    config.write.index_retained_bytes = 1 << 20;
    config.write.index_retained_global_bytes = 1 << 20;
    config.write.admission_timeout = Duration::from_secs(5);
    config
}

async fn database(config: KivoConfig) -> Database<Memory> {
    Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap()
}

async fn create(db: &Database<Memory>, spec: serde_json::Value) -> WriteTable {
    let operation_id = format!("create-{}", spec["name"].as_str().unwrap());
    let created = db
        .catalog()
        .create_table(
            serde_json::from_value(spec).unwrap(),
            CreateOptions {
                operation_id,
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    db.writer(&created.identity).unwrap()
}

async fn items(db: &Database<Memory>, name: &str) -> WriteTable {
    create(
        db,
        json!({"name":name, "columns":{"id":{"type":"int64"},"body":{"type":"utf8"}},
        "keys":{"pk":["id"]},"primary_key":"pk"}),
    )
    .await
}

fn ints(ids: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(ids.to_vec()))
}

fn strings(s: &str, count: usize) -> ArrayRef {
    Arc::new(StringArray::from(vec![s; count]))
}

fn batch(ids: &[i64], body: &str) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("id", ints(ids)),
        ("body", strings(body, ids.len())),
        ("value", strings("old", ids.len())),
    ])
    .unwrap()
}

fn paths(ids: &[i64], name: &str, value: &str) -> UpdatePaths {
    UpdatePaths {
        keys: RecordBatch::try_from_iter([("id", ints(ids))]).unwrap(),
        field: "value".into(),
        edits: vec![PathEdit::SetPath {
            path: vec![name.into()],
            values: strings(value, ids.len()),
        }],
        timeout: None,
    }
}

async fn count(w: &WriteTable, sql: &str) -> i64 {
    let mut cursor = w.query(QueryRequest::new(sql)).await.unwrap();
    let result = cursor.next().await.unwrap().unwrap();
    assert_eq!(result.num_rows(), 1);
    result
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

fn committed(w: &WriteTable) -> u64 {
    w.watermarks().unwrap().committed().csn
}

fn waiters(w: &WriteTable) -> usize {
    w.inner
        .service
        .resources
        .write_credit_snapshot(w.identity())
        .waiters
}

fn pending_empty(w: &WriteTable) {
    let gate = w.inner.gate.lock().unwrap();
    assert!(gate.pending.is_empty());
    assert_eq!(gate.pending_remap, Default::default());
    assert_eq!((gate.accepted, gate.pending_bytes), (0, 0));
}

async fn idle(w: &WriteTable) {
    until(|| w.inner.gate.lock().unwrap().accepted == 0).await;
    pending_empty(w);
    assert_eq!(waiters(w), 0);
}

async fn uncommitted(w: &WriteTable, pending: &PendingWrite, before: u64) {
    idle(w).await;
    assert_eq!(committed(w), before);
    let resolved = w
        .resolve_operation(pending.operation_id().clone())
        .await
        .unwrap();
    assert!(matches!(resolved.state, OperationState::NotCommitted));
}

async fn close(db: Database<Memory>, tables: impl IntoIterator<Item = WriteTable>) {
    let tables = Vec::from_iter(tables);
    let ledger = tables[0].inner.service.resources.clone();
    let ids: Vec<_> = tables.iter().map(|t| t.identity().clone()).collect();
    db.close().await.unwrap();
    for table in &tables {
        pending_empty(table);
        assert_eq!(waiters(table), 0);
    }
    drop((tables, db));
    for identity in ids {
        for dimension in [RAW_RETAINED, Q_RETAINED] {
            assert_eq!(
                ledger
                    .lock()
                    .get(&Key {
                        dimension,
                        history: Some(identity.clone())
                    })
                    .copied()
                    .unwrap_or(0),
                0,
                "{identity:?} {dimension}"
            );
        }
        let snapshot = ledger.write_credit_snapshot(&identity);
        assert_eq!(
            (
                snapshot.exclusive_used,
                snapshot.floating_used,
                snapshot.waiters,
                snapshot.waiting_bytes
            ),
            (0, 0, 0, 0)
        );
    }
    for dimension in [Q_RETAINED, "accepted bytes", "accepted requests"] {
        assert_eq!(ledger.used(dimension), 0, "{dimension}");
    }
}

fn pin_global(w: &WriteTable, leave: u64) -> Lease {
    let ledger = &w.inner.service.resources;
    let limit = w.inner.service.config.write.index_retained_global_bytes;
    let amount = limit - ledger.used(Q_RETAINED) - leave;
    ledger
        .reserve(
            &mut ledger.lock(),
            vec![Claim::global(Q_RETAINED, amount, limit)],
            "global Q pin",
        )
        .unwrap()
}

async fn blocked(w: &WriteTable, payer: &WriteTable, pending: &PendingWrite) {
    tokio::select! {
        result = pending.wait() => panic!("expected retained growth, got {result:?}"),
        _ = until(||  payer.inner.checkpoint_hooks.entered()) => {}
    }
    assert_eq!(waiters(w), 1);
}

#[derive(Clone, Copy, Debug)]
enum Finish {
    Commit,
    Timeout,
    Seal,
}

fn held(w: &WriteTable, dimension: &'static str) -> u64 {
    w.inner
        .service
        .resources
        .lock()
        .get(&Key {
            dimension,
            history: Some(w.identity().clone()),
        })
        .copied()
        .unwrap_or(0)
}

fn pin_history(w: &WriteTable, dimension: &'static str, leave: u64) -> Lease {
    let write = &w.inner.service.config.write;
    let limit = if dimension == Q_RETAINED {
        write.index_retained_bytes
    } else {
        write.retained_bytes
    };
    let amount = limit - held(w, dimension) - leave;
    let ledger = &w.inner.service.resources;
    ledger
        .reserve(
            &mut ledger.lock(),
            vec![Claim::history(dimension, w.identity(), amount, limit)],
            "history pin",
        )
        .unwrap()
}
