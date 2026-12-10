//! Exact admission across a memory-only and a disk-backed database.
use super::*;

fn selected_values(batches: &[RecordBatch]) -> [Vec<ScalarValue>; 2] {
    [cells(batches, 0), cells(batches, 1)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_exact_demand_serves_hot_block_without_vortex() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::write::publication_tests::configured(&dir);
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 0;
    let db = Database::initialize(Arc::new(Memory::default()), config, "exact".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "samples").await;
    let ids: Vec<_> = (0..256).collect();
    let values = ids
        .iter()
        .map(|id| Some(json!({"reading": id})))
        .collect::<Vec<_>>();
    let revision = put(&table, ids, encoded_json(&values)).await;
    table.await_queryable(revision).await.unwrap();
    checkpoint(&table).await;
    let sql = "SELECT id,value FROM samples WHERE id IN (7,113) ORDER BY id";
    let before = table.read_sample();
    let expected = selected_values(&run(&table, sql).await.unwrap());
    assert_eq!(expected[0].len(), 2);
    assert_eq!(table.read_sample().scan_opens - before.scan_opens, 1);
    for _ in 0..16 {
        assert_eq!(selected_values(&run(&table, sql).await.unwrap()), expected);
    }
    let before = table.read_sample();
    assert_eq!(selected_values(&run(&table, sql).await.unwrap()), expected);
    let after = table.read_sample();
    assert_eq!(
        after.scan_opens - before.scan_opens,
        0,
        "repeated exact demand"
    );
    assert_eq!(after.scan_segment_requests, before.scan_segment_requests);
    assert_eq!(after.scan_bytes, before.scan_bytes);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_demand_displaces_disk_eligible_verified_entries() {
    use crate::query::cache_tests::{occupy_verified, reload_displaced};
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::write::publication_tests::configured(&dir);
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 128 << 20;
    let size = (config.cache_limits().disk_entry_limit / 2).min(8192);
    let db = Database::initialize(Arc::new(Memory::default()), config, "hybrid".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "samples").await;
    let ids: Vec<_> = (0..2048).collect();
    let values = ids
        .iter()
        .map(|id| Some(json!({"reading": id})))
        .collect::<Vec<_>>();
    let revision = put(&table, ids, encoded_json(&values)).await;
    table.await_queryable(revision).await.unwrap();
    checkpoint(&table).await;
    let sql = "SELECT id,value FROM samples WHERE id IN (7,113) ORDER BY id";
    let expected = selected_values(&run(&table, sql).await.unwrap());
    let cold = occupy_verified(&table.inner.service.queries, size).await;
    let before = db.cache_sample().work.leave_events_by_class.unwrap();
    for _ in 0..16 {
        assert_eq!(selected_values(&run(&table, sql).await.unwrap()), expected);
    }
    let opens = table.read_sample().scan_opens;
    assert_eq!(selected_values(&run(&table, sql).await.unwrap()), expected);
    assert_eq!(table.read_sample().scan_opens, opens);
    let after = db.cache_sample().work.leave_events_by_class.unwrap();
    assert!(after[0][0] > before[0][0]);
    assert_eq!(after[1][0], before[1][0]);
    reload_displaced(&table.inner.service.queries, &cold).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_demand_under_pressure_preserves_narrow_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::write::publication_tests::configured(&dir);
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 0;
    let db = Database::initialize(Arc::new(Memory::default()), config, "pressure".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "samples").await;
    let ids = (0..256).collect::<Vec<_>>();
    let values = ids
        .iter()
        .map(|id| Some(json!({"reading":id})))
        .collect::<Vec<_>>();
    let revision = put(&table, ids, encoded_json(&values)).await;
    table.await_queryable(revision).await.unwrap();
    checkpoint(&table).await;
    let held = crate::query::cache_tests::hold_capacity(&table.inner.service.queries, 4096);
    let sql = "SELECT id,value FROM samples WHERE id IN (7,113) ORDER BY id";
    let expected = selected_values(&run(&table, sql).await.unwrap());
    let measured = table.read_sample();
    assert_eq!(selected_values(&run(&table, sql).await.unwrap()), expected);
    let first = table.read_sample();
    let segments = first.scan_segment_requests - measured.scan_segment_requests;
    let bytes = first.scan_bytes - measured.scan_bytes;
    assert!(segments > 0 && bytes > 0);
    let before = db.cache_sample();
    for _ in 0..16 {
        let start = table.read_sample();
        assert_eq!(selected_values(&run(&table, sql).await.unwrap()), expected);
        let end = table.read_sample();
        assert_eq!(end.scan_opens - start.scan_opens, 1);
        assert_eq!(
            end.scan_segment_requests - start.scan_segment_requests,
            segments
        );
        assert_eq!(end.scan_bytes - start.scan_bytes, bytes);
    }
    let after = db.cache_sample();
    assert_eq!(before.work.fill_rows, after.work.fill_rows);
    assert_eq!(
        before.work.leave_events_by_class.unwrap()[1][0],
        after.work.leave_events_by_class.unwrap()[1][0]
    );
    drop(held);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_promotions_serve_update_and_preserve_the_stored_dynamic_value() {
    use crate::api::Update;
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::write::publication_tests::configured(&dir);
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 0;
    let db = Database::initialize(Arc::new(Memory::default()), config, "shared".into())
        .await
        .unwrap();
    let spec: TableSpec = serde_json::from_value(json!({
        "name":"events", "columns":{"id":{"type":"int64"},"marker":{"type":"int64"}},
        "keys":{"pk":["id"]}, "primary_key":"pk", "value":{"nullable":true}
    }))
    .unwrap();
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
    let ids = (0..128).collect::<Vec<i64>>();
    let values = ids
        .iter()
        .map(|id| Some(json!({"reading":id})))
        .collect::<Vec<_>>();
    let input = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("marker", DataType::Int64, false),
            storage::variant_field("value", true),
        ])),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vec![0; 128])),
            encoded_json(&values),
        ],
    )
    .unwrap();
    let ack = table.put(Put::new(input)).await.unwrap();
    table.await_queryable(ack.revision()).await.unwrap();
    checkpoint(&table).await;
    let sql = "SELECT id,marker,value FROM events WHERE id IN (7,113) ORDER BY id";
    for _ in 0..16 {
        assert_eq!(
            cells(&run(&table, sql).await.unwrap(), 0),
            [ScalarValue::Int64(Some(7)), ScalarValue::Int64(Some(113))]
        );
    }
    let patch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![9, 117])) as ArrayRef),
        (
            "marker",
            Arc::new(Int64Array::from(vec![19, 23])) as ArrayRef,
        ),
    ])
    .unwrap();
    let files = table.write_totals().mutation_base_files;
    let delivered = db.cache_sample().work.delivery_bytes[1];
    let ack = table.update(Update::new(patch)).await.unwrap();
    assert_eq!(ack.original.affected_rows, 2);
    assert_eq!(table.write_totals().mutation_base_files - files, 1);
    assert_eq!(db.cache_sample().work.delivery_bytes[1], delivered);
    table.await_queryable(ack.revision()).await.unwrap();
    let changed = run(&table, "SELECT marker,try_variant_get(value,'$.reading','BIGINT') FROM events WHERE id IN (9,117) ORDER BY id").await.unwrap();
    assert_eq!(
        cells(&changed, 0),
        [ScalarValue::Int64(Some(19)), ScalarValue::Int64(Some(23))]
    );
    assert_eq!(
        cells(&changed, 1),
        [ScalarValue::Int64(Some(9)), ScalarValue::Int64(Some(117))]
    );
    db.close().await.unwrap();
}
