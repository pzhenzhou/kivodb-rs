//! Admission must exert pressure before the caller receives a ticket.
use super::*;

enum Change {
    Body,
    Member,
}

async fn submit(
    w: &WriteTable,
    change: &Change,
    id: i64,
    payload: &str,
) -> Result<PendingWrite, EngineError> {
    match change {
        Change::Body => {
            w.submit_update(Update::new(
                RecordBatch::try_from_iter([("id", ints(&[id])), ("body", strings(payload, 1))])
                    .unwrap(),
            ))
            .await
        }
        Change::Member => w.submit_update_paths(paths(&[id], "edited", payload)).await,
    }
}

async fn sequential(change: Change, expire: bool) {
    let dir = tempfile::tempdir().unwrap();
    let db = database(config(&dir)).await;
    let w = items(&db, "items").await;
    let clock = w.inner.service.resources.pause_credit_clock();
    let ids = (1..=8).collect::<Vec<_>>();
    let seed = match change {
        Change::Body => batch(&ids, "initial"),
        Change::Member => {
            let member = arrow_schema::Field::new("sibling", arrow_schema::DataType::Utf8, false);
            let root = arrow_array::StructArray::new(
                vec![member].into(),
                vec![strings("keep", ids.len())],
                None,
            );
            RecordBatch::try_from_iter([
                ("id", ints(&ids)),
                ("body", strings("initial", ids.len())),
                ("value", Arc::new(root) as ArrayRef),
            ])
            .unwrap()
        }
    };
    w.put(Put::new(seed)).await.unwrap();
    mutation_tests::checkpoint(&w).await;
    let base = checkpoint(&w);
    assert_eq!(base, 1);
    assert_eq!(w.golden_retained_bytes(), 0);
    w.inner.checkpoint_hooks.hold();
    let payload = "u".repeat(180 << 10);
    let mut waited = false;
    for id in ids {
        idle(&w).await;
        let before = committed(&w);
        let future = submit(&w, &change, id, &payload);
        tokio::pin!(future);
        let ticket = match futures_util::poll!(&mut future) {
            std::task::Poll::Ready(ticket) => ticket.unwrap(),
            std::task::Poll::Pending if waited => future.await.unwrap(),
            std::task::Poll::Pending => {
                assert_eq!(waiters(&w), 1);
                pending_empty(&w);
                until(|| w.inner.checkpoint_hooks.entered()).await;
                assert_eq!(committed(&w), before);
                waited = true;
                if expire {
                    clock.send_modify(|now| *now += Duration::from_secs(5));
                    let result = future.await;
                    w.inner.checkpoint_hooks.release();
                    assert!(
                        matches!(result, Err(EngineError::AdmissionTimeout { .. })),
                        "{result:?}"
                    );
                    pending_empty(&w);
                    assert_eq!(committed(&w), before);
                    assert_eq!(waiters(&w), 0);
                    break;
                }
                w.inner.checkpoint_hooks.release();
                future.await.unwrap()
            }
        };
        let result = ticket.wait().await.unwrap();
        assert_eq!(result.original.affected_rows, 1);
        w.await_indexed(result.commit_point()).await.unwrap();
    }
    assert!(waited);
    if !expire {
        assert_eq!(committed(&w), base + 8);
        assert!(checkpoint(&w) > base);
        let sql = match change {
            Change::Body => {
                "SELECT body FROM items WHERE try_variant_get(value,'$','VARCHAR')='old'"
            }
            Change::Member => {
                "SELECT try_variant_get(value,'$.edited','VARCHAR') FROM items WHERE try_variant_get(value,'$.sibling','VARCHAR')='keep' AND body='initial'"
            }
        };
        let mut cursor = w.query(QueryRequest::new(sql)).await.unwrap();
        let mut seen = 0;
        while let Some(batch) = cursor.next().await.unwrap() {
            let text = arrow_cast::cast(batch.column(0), &arrow_schema::DataType::Utf8).unwrap();
            let values = text.as_any().downcast_ref::<StringArray>().unwrap();
            assert!(values.iter().all(|v| v == Some(payload.as_str())));
            seen += batch.num_rows();
        }
        assert_eq!(seen, 8);
    }
    close(db, [w]).await;
}

#[tokio::test]
async fn put_checkpoint_control() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(config(&dir)).await;
    let w = items(&db, "puts").await;
    for round in 0..8 {
        let ids = (round * 150..round * 150 + 150).collect::<Vec<_>>();
        let result = w.put(Put::new(batch(&ids, "s"))).await.unwrap();
        w.await_indexed(result.commit_point()).await.unwrap();
    }
    assert!(checkpoint(&w) > 0);
    close(db, [w]).await;
}

#[tokio::test]
async fn sparse_admission_progress() {
    sequential(Change::Body, false).await;
}
#[tokio::test]
async fn paths_admission_progress() {
    sequential(Change::Member, false).await;
}
#[tokio::test]
async fn sparse_admission_timeout() {
    sequential(Change::Body, true).await;
}
#[tokio::test]
async fn paths_admission_timeout() {
    sequential(Change::Member, true).await;
}

fn wide_batch(seed: bool) -> RecordBatch {
    let mut columns = vec![("id".to_string(), ints(&(0..1000).collect::<Vec<_>>()))];
    for i in 0..16 {
        columns.push((
            format!("m{i}"),
            ints(&vec![if seed { 0 } else { i + 1 }; 1000]),
        ));
    }
    if seed {
        columns.push(("value".into(), strings("kept", 1000)));
    }
    RecordBatch::try_from_iter(columns).unwrap()
}

async fn wide(q: u64, workspace: u64, expected: Option<&str>) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.write.index_retained_bytes = q << 20;
    cfg.write.index_retained_global_bytes = q << 20;
    cfg.write.index_workspace_bytes = workspace << 20;
    let db = database(cfg).await;
    let mut spec = json!({"name":"metrics","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"});
    for i in 0..16 {
        spec["columns"][format!("m{i}")] = json!({"type":"int64"});
    }
    let w = create(&db, spec).await;
    w.put(Put::new(wide_batch(true))).await.unwrap();
    mutation_tests::checkpoint(&w).await;
    assert_eq!(w.golden_retained_bytes(), 0);
    let patch = || Update::new(wide_batch(false));
    if let Some(dimension) = expected {
        let error = w.submit_update(patch()).await.unwrap_err();
        let EngineError::ReservationRejected(reason) = error else {
            panic!("{error:?}")
        };
        assert_eq!((reason.dimension, reason.phase), (dimension, "submit"));
        assert!(reason.required > reason.limit);
        assert_eq!(committed(&w), 1);
        pending_empty(&w);
    } else {
        // A measured primary alone fits easily. The 16 patch tiles per
        // input row must still block the measured retry.
        let pin = pin_global(&w, 12 << 20);
        let clock = w.inner.service.resources.pause_credit_clock();
        {
            let submission = w.submit_update(patch());
            tokio::pin!(submission);
            assert!(futures_util::poll!(&mut submission).is_pending());
            assert_eq!(waiters(&w), 1);
            pending_empty(&w);
            clock.send_modify(|now| *now += Duration::from_secs(5));
            assert!(matches!(
                submission.await,
                Err(EngineError::AdmissionTimeout { .. })
            ));
        }
        drop(pin);
        let result = w.update(patch()).await.unwrap();
        assert_eq!(result.original.affected_rows, 1000);
        w.await_indexed(result.commit_point()).await.unwrap();
        let predicate = (0..16)
            .map(|i| format!("m{i}={}", i + 1))
            .collect::<Vec<_>>()
            .join(" AND ");
        let sql = format!(
            "SELECT count(*) FROM metrics WHERE {predicate} AND try_variant_get(value,'$','VARCHAR')='kept'"
        );
        assert_eq!(count(&w, &sql).await, 1000);
        mutation_tests::checkpoint(&w).await;
        assert_eq!(w.golden_retained_bytes(), 0);
    }
    close(db, [w]).await;
}

#[tokio::test]
async fn wide_patch_retained() {
    wide(12, 64, Some(Q_RETAINED)).await;
}
#[tokio::test]
async fn wide_patch_workspace() {
    wide(32, 12, Some("Q workspace")).await;
}
#[tokio::test]
async fn wide_patch_measured_and_fitting() {
    wide(32, 32, None).await;
}

#[tokio::test]
async fn omitted_secondary_does_not_price_the_body_as_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(config(&dir)).await;
    let w=create(&db, json!({
        "name":"tagged","columns":{"id":{"type":"int64"},"body":{"type":"utf8"},"tag":{"type":"utf8"}},
        "keys":{"pk":["id"],"secondary":["tag"]},"primary_key":"pk"
    })).await;
    let seed = RecordBatch::try_from_iter([
        ("id", ints(&[1])),
        ("body", strings("old", 1)),
        ("tag", strings("retained", 1)),
        ("value", strings("old", 1)),
    ])
    .unwrap();
    w.put(Put::new(seed)).await.unwrap();
    mutation_tests::checkpoint(&w).await;
    let data = "z".repeat(180 << 10);
    let patch =
        RecordBatch::try_from_iter([("id", ints(&[1])), ("body", strings(&data, 1))]).unwrap();
    let cfg = &w.inner.service.config.write;
    assert!(
        crate::write::input::update_input_cost(
            &w.inner.definition,
            &patch,
            cfg.index_retained_bytes,
            cfg.retained_bytes
        )
        .is_err()
    );
    let ticket = w.try_submit_update(Update::new(patch)).unwrap();
    let result = ticket.wait().await.unwrap();
    w.await_indexed(result.commit_point()).await.unwrap();
    assert!(w.inner.hooks.mutation_credit.lock().unwrap().is_none());
    assert_eq!(
        count(
            &w,
            "SELECT count(*) FROM tagged WHERE tag='retained' AND length(body)=184320"
        )
        .await,
        1
    );
    close(db, [w]).await;
}

#[tokio::test]
async fn put_and_delete_keep_original_admission_claims() {
    use crate::api::Delete;
    use crate::domain::record::RemapDemand;
    use crate::storage::batch_validation_probe;
    use crate::write::input;
    let dir = tempfile::tempdir().unwrap();
    let db = database(config(&dir)).await;
    let w = items(&db, "controls").await;
    let cfg = &w.inner.service.config;
    let ids = [1, 2, 3];
    for delete in [false, true] {
        let records = if delete {
            RecordBatch::try_from_iter([("id", ints(&ids))]).unwrap()
        } else {
            batch(&ids, "body")
        };
        let shape =
            input::shape(&w.inner.definition, &records, input::input_bytes(&records)).unwrap();
        let bytes = shape.reservation(true, 1, cfg.wal.max_record_bytes);
        let keys = (shape.expanded * 2 + shape.rows * 128) * 4;
        let fields = u64::from(!delete);
        let (state, _) = crate::common::config::index_revision_cost(
            shape.rows,
            keys,
            fields,
            fields,
            fields,
            cfg.write.index_retained_bytes,
            cfg.write.retained_bytes,
        );
        let expected = state + crate::index::snapshot::FileOverlay::reservation(shape.rows);
        let cpu = w
            .inner
            .service
            .cpu
            .clone()
            .acquire_many_owned(cfg.write.prepare_workers as u32)
            .await
            .unwrap();
        let before = batch_validation_probe::conversions();
        let (ticket, work) = crate::domain::key::work::measure(|| {
            if delete {
                w.try_submit_delete(Delete::new(records))
            } else {
                w.try_submit_put(Put::new(records))
            }
        });
        let ticket = ticket.unwrap();
        assert_eq!(work, Default::default());
        assert_eq!(batch_validation_probe::conversions(), before);
        assert_eq!(held(&w, RAW_RETAINED), bytes);
        assert_eq!(w.golden_retained_bytes(), expected);
        assert_eq!(w.inner.service.resources.used(Q_RETAINED), expected);
        assert_eq!(w.inner.service.resources.used("accepted bytes"), bytes);
        {
            let gate = w.inner.gate.lock().unwrap();
            assert_eq!(gate.pending_bytes, bytes);
            assert_eq!(gate.pending_remap, RemapDemand::replacements(shape.rows));
        }
        drop(cpu);
        let result = ticket.wait().await.unwrap();
        assert_eq!(result.original.affected_rows, shape.rows);
        mutation_tests::checkpoint(&w).await;
        idle(&w).await;
        assert_eq!(w.golden_retained_bytes(), 0);
    }
    assert_eq!(w.write_totals().mutation_relookups, 0);
    close(db, [w]).await;
}
