//! Public writes must observe the latest committed row on both sides of checkpoint.
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};

use super::WriteTable;
use super::publication_tests::{Memory, configured};
use crate::api::{
    Delete, IndexTracker, OperationState, OperationTracker, Put, QueryRequest, Reader,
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
    w.await_indexed(w.watermarks().unwrap().committed())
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
async fn events<O: crate::object_store::MetadataObjects>(
    db: &Database<O>,
) -> crate::common::identity::TableHistory {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
            "name": "events",
            "columns": {"tenant": {"type": "int64"}, "id": {"type": "int64"}, "rank": {"type": "int64"}},
            "keys": {"pk": ["tenant", "id"], "ordering": ["rank"]},
            "primary_key": "pk", "partition_key": "pk", "sort_key": "ordering",
            "value": {"mode": "dynamic", "nullable": true}
        })).unwrap();
    db.catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity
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
        let id = events(&db).await;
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
            timeout: None,
        })
        .await
        .unwrap();
        if base {
            checkpoint(&w).await;
            crate::query::cache_tests::clear(&w.inner.service.queries).await;
        } else {
            assert!(w.read_view().unwrap().indexed_csn() < w.watermarks().unwrap().committed().csn);
        }
        objects.ranges.lock().unwrap().requests.clear();
        let left = w
            .try_submit_update(Update {
                records: cols(&[1, 99, 1], Some(&[6, 2, 7]), None),
                timeout: None,
            })
            .unwrap();
        let right = w
            .try_submit_update(Update {
                records: cols(&[1], None, Some(&[Some("new")])),
                timeout: None,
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
                timeout: None,
            })
            .await
            .unwrap();
        let before = w.watermarks().unwrap().committed();
        assert!(
            w.delete(Delete {
                keys: cols(&[2], Some(&[9]), None),
                timeout: None
            })
            .await
            .is_err()
        );
        assert!(
            w.update(Update {
                records: cols(&[2], None, None),
                timeout: None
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
        assert!(
            w.update(Update {
                records: invalid,
                timeout: None
            })
            .await
            .is_err()
        );
        assert_eq!(w.watermarks().unwrap().committed(), before);
        let deleted = w
            .delete(Delete {
                keys: cols(&[3, 3, 99], None, None),
                timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(deleted.original.affected_rows, 1);
        let noop = w
            .update(Update {
                records: cols(&[3], Some(&[6]), None),
                timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(noop.original.affected_rows, 0);
        let noop_delete = w
            .delete(Delete {
                keys: cols(&[99], None, None),
                timeout: None,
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
            timeout: None,
        })
        .await
        .unwrap();
        assert_eq!(
            rows(&w, "WHERE tenant=1 AND id=3").await,
            vec![(3, 7, Some("back".into()))]
        );
        // Either commit order is legal. The receipts specify the serial outcome.
        let erase = w
            .try_submit_delete(Delete {
                keys: cols(&[3], None, None),
                timeout: None,
            })
            .unwrap();
        let patch = w
            .try_submit_update(Update {
                records: cols(&[3], Some(&[9]), None),
                timeout: None,
            })
            .unwrap();
        let (erase, patch) = tokio::join!(erase.wait(), patch.wait());
        let erase = erase.unwrap().original;
        let patch = patch.unwrap().original;
        assert_eq!(erase.affected_rows, 1);
        assert_eq!(patch.affected_rows, u64::from(patch.csn < erase.csn));
        assert!(rows(&w, "WHERE tenant=1 AND id=3").await.is_empty());
        db.close().await.unwrap();
    }
}

fn with_ids(batch: &RecordBatch, ids: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter(batch.schema_ref().fields().iter().zip(batch.columns()).map(
        |(f, a)| {
            (
                f.name().as_str(),
                if f.name() == "id" {
                    ids.clone()
                } else {
                    a.clone()
                },
            )
        },
    ))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn correctness_dictionary_keys_survive_wal_and_checkpoint() {
    use arrow_array::types::Int8Type;
    use arrow_array::{DictionaryArray, Int8Array};

    use crate::api::EngineError;
    let dict = |indices: Vec<Option<i8>>, values: ArrayRef| -> ArrayRef {
        Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(indices), values).unwrap())
    };
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = configured(&dir);
    config.checkpoint.interval = std::time::Duration::ZERO;
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let values = Arc::new(Int64Array::from(vec![2, 1]));
    let batch = cols(
        &[1, 2, 1],
        Some(&[10, 20, 30]),
        Some(&[Some("a"), Some("b"), Some("c")]),
    );
    let before = w.watermarks().unwrap().committed();
    for bad in [
        dict(vec![Some(0), None, Some(1)], values.clone()),
        dict(
            vec![Some(0), Some(1), Some(0)],
            Arc::new(StringArray::from(vec!["1", "2"])),
        ),
    ] {
        let err = w
            .put(Put {
                records: with_ids(&batch, bad),
                timeout: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, EngineError::InvalidInput { .. }), "{err:?}");
    }
    let oversized = dict(
        vec![Some(0); 3],
        Arc::new(Int64Array::from(vec![0; 1_000_000])),
    );
    let err = w
        .put(Put {
            records: with_ids(&batch, oversized),
            timeout: None,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(err, EngineError::ReservationRejected(_)),
        "{err:?}"
    );
    assert_eq!(w.watermarks().unwrap().committed(), before);
    assert!(rows(&w, "").await.is_empty());
    let expected = vec![(1, 30, Some("c".into())), (2, 20, Some("b".into()))];
    for records in [
        with_ids(
            &batch,
            dict(vec![Some(1), Some(0), Some(1)], values.clone()),
        ),
        with_ids(
            &batch,
            dict(
                vec![Some(0), Some(1), Some(0)],
                Arc::new(Int64Array::from(vec![1, 2])),
            ),
        ),
        batch,
    ] {
        let result = w
            .put(Put {
                records,
                timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(result.original.affected_rows, 3);
        w.await_indexed(result.commit_point()).await.unwrap();
        assert_eq!(rows(&w, "").await, expected);
        assert_eq!(rows(&w, "WHERE tenant=1 AND id=2").await, expected[1..]);
    }
    // Recover the dictionary write itself as the last version of key 1.
    let r = w
        .put(Put {
            records: with_ids(
                &cols(&[1], Some(&[30]), Some(&[Some("c")])),
                dict(vec![Some(1)], values.clone()),
            ),
            timeout: None,
        })
        .await
        .unwrap();
    db.close().await.unwrap();
    let db = Database::open(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(w.watermarks().unwrap().checkpointed().csn, 0);
    assert!(
        matches!(w.resolve_operation(r.operation.clone()).await.unwrap().state,OperationState::Committed(found) if found.result==r)
    );
    assert_eq!(rows(&w, "").await, expected);
    checkpoint(&w).await;
    db.close().await.unwrap();
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(rows(&w, "").await, expected);
    let keys = dict(vec![Some(1)], values);
    let r = w
        .update(Update {
            records: with_ids(&cols(&[1], Some(&[42]), None), keys.clone()),
            timeout: None,
        })
        .await
        .unwrap();
    assert_eq!(r.original.affected_rows, 1);
    assert_eq!(rows(&w, "WHERE tenant=1 AND id=1").await[0].1, 42);
    w.await_indexed(r.commit_point()).await.unwrap();
    {
        let definition = &w.inner.definition;
        let codec = crate::index::KeyCodec::new(definition.limits());
        let model = cols(&[1], Some(&[42]), Some(&[Some("c")]));
        let expected = codec
            .bind(definition, &model)
            .unwrap()
            .encode_row(0)
            .unwrap();
        let view = w.read_view().unwrap();
        let actual = view
            .roots()
            .winner(expected.primary.as_bytes())
            .unwrap()
            .keys
            .as_ref()
            .unwrap();
        assert_eq!(actual.named, expected.named);
        assert_eq!(actual.timeline, expected.timeline);
    }
    let r = w
        .delete(Delete {
            keys: with_ids(&cols(&[1], None, None), keys),
            timeout: None,
        })
        .await
        .unwrap();
    assert_eq!(r.original.affected_rows, 1);
    assert_eq!(rows(&w, "").await, expected[1..]);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_lookup_does_not_block_concurrent_put() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use tokio::time;

    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    w.put(Put {
        records: cols(&[1], Some(&[10]), Some(&[Some("init")])),
        timeout: None,
    })
    .await
    .unwrap();
    w.inner
        .hooks
        .pause_mutation_lookup
        .store(true, Ordering::Release);
    let update = w
        .try_submit_update(Update {
            records: cols(&[1], Some(&[20]), None),
            timeout: None,
        })
        .unwrap();
    time::timeout(Duration::from_secs(5), async {
        while !w
            .inner
            .hooks
            .mutation_lookup_entered
            .load(Ordering::Acquire)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("update must reach mutation lookup hook");
    let put_result = time::timeout(
        Duration::from_secs(2),
        w.put(Put {
            records: cols(&[2], Some(&[30]), Some(&[Some("two")])),
            timeout: None,
        }),
    )
    .await;
    w.inner.hooks.mutation_lookup_resume.notify_waiters();
    put_result
        .expect("Put must commit while Update is paused outside commit loop")
        .unwrap();
    update.wait().await.unwrap();
    assert_eq!(w.write_totals().mutation_relookups, 0);
    assert_eq!(
        rows(&w, "").await,
        vec![(1, 20, Some("init".into())), (2, 30, Some("two".into()))]
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_assignment_repairs_membership_and_recaptures_trimmed_intervals() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use tokio::time;

    for trim in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let config = configured(&dir);
        let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
            .await
            .unwrap();
        let id = events(&db).await;
        let w = db.writer(&id).unwrap();
        w.put(Put {
            records: cols(&[1], Some(&[10]), Some(&[Some("init")])),
            timeout: None,
        })
        .await
        .unwrap();
        // Pause M2 right after it prefetches key 1 at I0 (rank=10, value="init").
        w.inner
            .hooks
            .pause_mutation_lookup
            .store(true, Ordering::Release);
        w.inner
            .service
            .queries
            .hooks
            .mutation
            .lock()
            .unwrap()
            .projections = Some(Vec::new());
        let m2 = w
            .try_submit_update(Update {
                records: cols(&[1], None, Some(&[Some("from-m2")])),
                timeout: None,
            })
            .unwrap();
        time::timeout(Duration::from_secs(5), async {
            while !w
                .inner
                .hooks
                .mutation_lookup_entered
                .load(Ordering::Acquire)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("M2 must pause after prefetch");
        // Commit M1 on the same key modifying a different column (rank=99).
        w.update(Update {
            records: cols(&[1], Some(&[99]), None),
            timeout: None,
        })
        .await
        .unwrap();
        if trim {
            checkpoint(&w).await;
            assert_eq!(w.watermarks().unwrap().checkpointed().csn, 2);
        }
        // Only an interval trimmed by the advancing checkpoint needs recapture.
        w.inner.hooks.mutation_lookup_resume.notify_waiters();
        m2.wait().await.unwrap();
        assert_eq!(rows(&w, "").await, vec![(1, 99, Some("from-m2".into()))]);
        assert_eq!(w.write_totals().mutation_relookups, u64::from(trim));
        let projections = w
            .inner
            .service
            .queries
            .hooks
            .mutation
            .lock()
            .unwrap()
            .projections
            .take()
            .unwrap();
        // Only the rank relocation needs the old value.
        assert_eq!(projections.len(), 1);
        assert!(projections[0].iter().any(|name| name == "value"));
        assert!(!projections[0].iter().any(|name| name == "rank"));
        db.close().await.unwrap();
    }
}

#[path = "mutation_projection_tests.rs"]
mod projection;

#[path = "group_commit/tests.rs"]
mod group_commit_tests;

mod gc_lineage_tests;

#[path = "tests/physical_completion.rs"]
mod physical_completion;
