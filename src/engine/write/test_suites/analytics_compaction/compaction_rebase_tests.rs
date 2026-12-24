//! Race whole-document replacements with an uploaded physical proposal.
use std::sync::atomic::Ordering;

use super::*;
use crate::write::lanes::MaintenanceHost;

async fn assign(table: &WriteTable, values: &[Option<Value>]) {
    let records = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            storage::variant_field("value", true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..values.len() as i64)),
            encoded_json(values),
        ],
    )
    .unwrap();
    let result = table
        .update(crate::api::Update::new(records))
        .await
        .unwrap();
    table.await_indexed(result.commit_point()).await.unwrap();
    checkpoint(table).await;
}

#[tokio::test(start_paused = true)]
async fn m9_s8_s9_absorb_revert_and_query_whole_documents() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = crate::write::publication_tests::packing_config(&dir);
    cfg.compaction.enabled = false;
    cfg.gc.enabled = true;
    // Allow concurrent GC metadata and physical encoding while reserving
    // one slot for an advancing cut. The compaction worker count stays one.
    cfg.analytics_write.jobs = 3;
    cfg.write.maintenance_bytes += 2 * cfg.gc.scan_bytes;
    cfg.compaction.fan_in = 2;
    cfg.checkpoint.rows_per_file = 128;
    cfg.compaction.target_rows = 256;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    cfg.analytics_write.shred_min_percent = 1;
    let objects = Arc::new(Memory::default());
    let db = crate::database::Database::initialize(objects.clone(), cfg, "remap".into())
        .await
        .unwrap();
    let spec: TableSpec = serde_json::from_value(json!({
        "name":"docs","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},
        "primary_key":"pk","value":{"nullable":true}
    }))
    .unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create-docs".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&receipt.identity).unwrap();
    let original = Some(json!({"x":10,"old":true}));
    for start in [0, 1] {
        let point = put(
            &table,
            (start..128).step_by(2).collect(),
            encoded_json(&vec![original.clone(); 64]),
        )
        .await;
        table.await_indexed(point).await.unwrap();
        checkpoint(&table).await;
    }
    while !table.inner.try_claim_maintenance() {
        tokio::task::yield_now().await;
    }
    table.inner.begin_maintenance_turn();
    let old = table.read_view().unwrap();
    let mut retired = old
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap()
        .iter()
        .map(|f| crate::object_store::ObjectKey::new(f.data().data().key()).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(retired.len(), 2);
    let sql = "SELECT id,value FROM docs ORDER BY id";
    let mut pinned = table.query(QueryRequest::new(sql)).await.unwrap();
    table.set_compaction_enabled(true).unwrap();
    let built = table.request_compaction().unwrap().wait().await.unwrap();
    let id = built
        .publication
        .unwrap_or_else(|| panic!("{:?}", table.maintenance_sample().compaction));
    let work = crate::write::compaction::work(&table.inner).unwrap();
    let job = work
        .lock()
        .unwrap()
        .directory_mut()
        .unwrap()
        .job()
        .unwrap()
        .clone();
    let deadline = job.deadline();
    let mut values = vec![
        Some(json!({"x":20})),
        None,
        Some(Value::Null),
        Some(json!({})),
        Some(json!([])),
        Some(json!({"x":null})),
    ];
    assign(&table, &values).await;
    let parent = table.read_view().unwrap();
    assert!(
        parent
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
            .iter()
            .any(|f| f.patches().objects().next().is_some())
    );
    let collect = || {
        table.collect_garbage(
            objects.clone(),
            Arc::new(crate::write::analytics_checkpoint_tests::gc_tests::CachedGraph),
        )
    };
    // Sweep while both the old view and unpublished proposal remain pinned.
    collect().await.unwrap();
    job.patch_workspace.store(0, Ordering::Relaxed);
    let first = table.publish_checkpoint().unwrap();
    tokio::select! {
        _ = async { while !work.lock().unwrap().ready() { tokio::task::yield_now().await; } } => {},
        result = first.clone().wait() => panic!("premature first completion {result:?}"),
    }
    assert_eq!(job.deadline(), deadline);
    let life = table.maintenance_sample().compaction.lifecycle;
    assert_eq!(
        (life.absorbed_rows, life.abandoned, life.lane_exits),
        (128, 0, 1)
    );
    assert!(life.abandoned_bytes > 0);
    job.patch_workspace.store(u64::MAX, Ordering::Relaxed);
    values[0] = original.clone();
    assign(&table, &values[..1]).await;
    collect().await.unwrap();
    let second = table.publish_checkpoint().unwrap();
    tokio::select! {
        _ = async { while !work.lock().unwrap().ready() { tokio::task::yield_now().await; } } => {},
        result = second.clone().wait() => panic!("premature second completion {result:?}"),
    }
    let last = table.publish_checkpoint().unwrap();
    let point = last.wait().await.unwrap();
    assert_eq!(first.wait().await.unwrap(), point);
    assert_eq!(second.wait().await.unwrap(), point);
    let view = table.read_view().unwrap();
    let files = view
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].patches().packs().map(|p| p.rows()).sum::<u64>(), 1);
    let prefix = format!("/{id}/data-");
    let keys = objects
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| k.as_str().contains(&prefix) && !k.as_str().contains("data-block-"))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(keys.len(), 2);
    assert!(
        keys.iter()
            .any(|k| k.as_str() == files[0].data().data().key())
    );
    assert!(
        !objects
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|key| keys.contains(key))
    );
    assert!(
        !objects
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .any(|r| keys.contains(&r.key))
    );
    let expected = encoded_json(&values);
    let batches = run(&table, "SELECT value FROM docs WHERE id < 6 ORDER BY id")
        .await
        .unwrap();
    let mut n = 0;
    for batch in batches {
        for row in 0..batch.num_rows() {
            assert_eq!(batch.column(0).is_null(row), expected.is_null(n));
            if expected.is_valid(n) {
                assert_eq!(variant_at(batch.column(0), row), variant_at(&expected, n));
            }
            n += 1;
        }
    }
    assert_eq!(n, 6);
    let exact = run(&table, "SELECT value FROM docs WHERE id=0")
        .await
        .unwrap();
    assert_eq!(variant_at(exact[0].column(0), 0), variant_at(&expected, 0));
    let life = table.maintenance_sample().compaction.lifecycle;
    assert_eq!(
        (life.pk_sorts, life.publications, life.index_pause_count),
        (1, 1, 0)
    );
    let installed = files[0].data().data().key().to_owned();
    let superseded = keys
        .into_iter()
        .find(|key| key.as_str() != installed)
        .unwrap();
    drop(parent);
    table.discard_local_checkpoint().await.unwrap();
    collect().await.unwrap();
    assert!(
        retired
            .iter()
            .all(|key| objects.objects.lock().unwrap().contains_key(key))
    );
    let check = |batches: Vec<RecordBatch>, initial: bool| {
        let mut row = 0;
        let base = encoded_json(std::slice::from_ref(&original));
        for batch in batches {
            for i in 0..batch.num_rows() {
                assert_eq!(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(i),
                    row as i64
                );
                let (a, j) = if initial || row >= values.len() {
                    (&base, 0)
                } else {
                    (&expected, row)
                };
                assert_eq!(batch.column(1).is_valid(i), a.is_valid(j));
                if a.is_valid(j) {
                    assert_eq!(variant_at(batch.column(1), i), variant_at(a, j));
                }
                row += 1;
            }
        }
        assert_eq!(row, 128);
    };
    check(drain(&mut pinned).await.unwrap(), true);
    check(run(&table, sql).await.unwrap(), false);
    drop((old, pinned));
    retired.push(superseded);
    for _ in 0..8 {
        collect().await.unwrap();
        if retired
            .iter()
            .all(|key| !objects.objects.lock().unwrap().contains_key(key))
        {
            break;
        }
    }
    for key in retired {
        assert!(
            !objects.objects.lock().unwrap().contains_key(&key),
            "retained {key:?}"
        );
    }
    check(run(&table, sql).await.unwrap(), false);
    drop(view);
    let service = &table.inner.service;
    assert_eq!(service.compaction_space.available_permits(), 1);
    for dimension in [
        "file upload",
        "file encoding jobs",
        "file temporary",
        "GC construction proof",
    ] {
        assert_eq!(service.resources.used(dimension), 0, "{dimension}");
    }
    table.inner.release_maintenance();
    db.close().await.unwrap();
}
