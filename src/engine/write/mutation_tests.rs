//! Public writes must observe the latest committed row on both sides of checkpoint.
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};

use super::WriteTable;
use super::publication_tests::{Memory, configured};
use crate::api::{
    Delete, OperationState, OperationTracker, Put, QueryRequest, QueryableTracker, Reader,
    RecordCursor, Update, Writer,
};
use crate::catalog::{CreateOptions, TableSpec};
use crate::database::Database;

fn cols(ids: &[i64], rank: Option<&[i64]>, values: Option<&[Option<&str>]>) -> RecordBatch {
    let mut columns: Vec<(&str, ArrayRef)> = vec![
        ("tenant", Arc::new(Int64Array::from(vec![1; ids.len()]))),
        ("id", Arc::new(Int64Array::from(ids.to_vec()))),
    ];
    if let Some(rank) = rank {
        columns.push(("rank", Arc::new(Int64Array::from(rank.to_vec()))));
    }
    if let Some(values) = values {
        columns.push(("value", Arc::new(StringArray::from(values.to_vec()))));
    }
    RecordBatch::try_from_iter(columns).unwrap()
}
async fn checkpoint(w: &WriteTable) {
    w.await_queryable(w.progress().unwrap().ingested())
        .await
        .unwrap();
    w.request_checkpoint().unwrap().wait().await.unwrap();
    w.publish_checkpoint().unwrap().wait().await.unwrap();
    w.discard_local_checkpoint().await.unwrap();
}
async fn rows(w: &WriteTable, predicate: &str) -> Vec<(i64, i64, Option<String>)> {
    use arrow_array::Array;
    let mut cursor = w
        .query(QueryRequest::new(format!(
            "SELECT id,rank,variant_get(value,'$','STRING') FROM events {predicate} ORDER BY id"
        )))
        .await
        .unwrap();
    let mut rows = Vec::new();
    while let Some(b) = cursor.next().await.unwrap() {
        let id = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let rank = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let value = b.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        rows.extend((0..b.num_rows()).map(|i| {
            (
                id.value(i),
                rank.value(i),
                (!value.is_null(i)).then(|| value.value(i).to_owned()),
            )
        }));
    }
    rows
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_mutations_survive_index_lag_checkpoint_and_restart() {
    for base in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = configured(&dir);
        config.compaction.deleted_percent = 1;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let objects = Arc::new(Memory::default());
        let db = Database::initialize(objects.clone(), config.clone(), "db".into())
            .await
            .unwrap();
        let spec: TableSpec = serde_json::from_value(serde_json::json!({
            "name": "events",
            "columns": {"tenant": {"type": "int64"}, "id": {"type": "int64"}, "rank": {"type": "int64"}},
            "keys": {"pk": ["tenant", "id"], "ordering": ["rank"]},
            "primary_key": "pk", "partition_key": "pk", "sort_key": "ordering",
            "value": {"mode": "dynamic", "nullable": true}
        })).unwrap();
        let id = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "create".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap()
            .identity;
        let w = db.writer(&id).unwrap();
        if !base {
            w.inner.index_hooks.hold();
        }
        w.put(Put {
            records: cols(
                &[1, 2, 3],
                Some(&[1, 2, 3]),
                Some(&[Some("old"), Some("two"), Some("three")]),
            ),
        })
        .await
        .unwrap();
        if base {
            checkpoint(&w).await;
        } else {
            assert!(w.read_view().unwrap().queryable() < w.progress().unwrap().ingested().revision);
        }
        objects.ranges.lock().unwrap().requests.clear();
        let left = w
            .submit_update(Update {
                records: cols(&[1, 99, 1], Some(&[6, 2, 7]), None),
            })
            .unwrap();
        let right = w
            .submit_update(Update {
                records: cols(&[1], None, Some(&[Some("new")])),
            })
            .unwrap();
        assert_eq!(left.wait().await.unwrap().original.affected_rows, 2);
        assert_eq!(right.wait().await.unwrap().original.affected_rows, 1);
        let reads = objects.ranges.lock().unwrap().requests.len();
        eprintln!("two updates, base={base}, range_requests={reads}");
        if base {
            assert!(reads > 0);
        } else {
            assert_eq!(reads, 0);
            w.inner.index_hooks.release();
        }
        let null = w
            .update(Update {
                records: cols(&[2], None, Some(&[None])),
            })
            .await
            .unwrap();
        let before = w.progress().unwrap().ingested();
        assert!(
            w.delete(Delete {
                keys: cols(&[2], Some(&[9]), None)
            })
            .await
            .is_err()
        );
        assert!(
            w.update(Update {
                records: cols(&[2], None, None)
            })
            .await
            .is_err()
        );
        let bad = cols(&[1, 2], Some(&[8, 9]), None);
        let invalid = RecordBatch::try_from_iter([
            ("tenant", bad.column(0).clone()),
            ("id", bad.column(1).clone()),
            (
                "rank",
                Arc::new(Int64Array::from(vec![Some(8), None])) as ArrayRef,
            ),
        ])
        .unwrap();
        assert!(w.update(Update { records: invalid }).await.is_err());
        assert_eq!(w.progress().unwrap().ingested(), before);
        let deleted = w
            .delete(Delete {
                keys: cols(&[3, 3, 99], None, None),
            })
            .await
            .unwrap();
        assert_eq!(deleted.original.affected_rows, 1);
        let noop = w
            .update(Update {
                records: cols(&[3], Some(&[6]), None),
            })
            .await
            .unwrap();
        assert_eq!(noop.original.affected_rows, 0);
        let noop_delete = w
            .delete(Delete {
                keys: cols(&[99], None, None),
            })
            .await
            .unwrap();
        assert_eq!(noop_delete.original.affected_rows, 0);
        let expected = vec![(1, 7, Some("new".into())), (2, 2, None)];
        assert_eq!(rows(&w, "").await, expected);
        assert_eq!(rows(&w, "WHERE tenant=1 AND id=1").await, expected[..1]);
        if !base {
            checkpoint(&w).await;
        }
        db.close().await.unwrap();
        let db = Database::open(objects, config, "db".into()).await.unwrap();
        let w = db.writer(&id).unwrap();
        assert_eq!(rows(&w, "").await, expected);
        if base {
            checkpoint(&w).await;
            w.set_compaction_enabled(true).unwrap();
            let ready = w.request_compaction().unwrap().wait().await.unwrap();
            assert!(ready.compaction.is_some());
            w.publish_checkpoint().unwrap().wait().await.unwrap();
            assert_eq!(rows(&w, "").await, expected);
        }
        for result in [deleted, noop, noop_delete, null] {
            let r = w.resolve_operation(result.operation.clone()).await.unwrap();
            assert!(matches!(r.state,OperationState::Committed(found) if found.result==result));
        }
        w.put(Put {
            records: cols(&[3], Some(&[7]), Some(&[Some("back")])),
        })
        .await
        .unwrap();
        assert_eq!(
            rows(&w, "WHERE tenant=1 AND id=3").await,
            vec![(3, 7, Some("back".into()))]
        );
        // Either commit order is legal. The receipts specify the serial outcome.
        let erase = w
            .submit_delete(Delete {
                keys: cols(&[3], None, None),
            })
            .unwrap();
        let patch = w
            .submit_update(Update {
                records: cols(&[3], Some(&[9]), None),
            })
            .unwrap();
        let (erase, patch) = tokio::join!(erase.wait(), patch.wait());
        let erase = erase.unwrap().original;
        let patch = patch.unwrap().original;
        assert_eq!(erase.affected_rows, 1);
        assert_eq!(
            patch.affected_rows,
            u64::from(patch.revision < erase.revision)
        );
        assert!(rows(&w, "WHERE tenant=1 AND id=3").await.is_empty());
        db.close().await.unwrap();
    }
}
