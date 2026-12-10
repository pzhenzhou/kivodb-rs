//! Foreground Update projection, integrity and resource boundaries.
use super::*;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projected_update_rejects_inconsistent_hits_before_wal() {
    use crate::domain::error::EngineError;
    use crate::query::tests::MutationFault;

    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    crate::query::cache_tests::ready(&w.inner.service.queries).await;
    let committed = w
        .put(Put::new(cols(
            &[1, 2, 3],
            Some(&[10, 20, 30]),
            Some(&[Some("a"), Some("b"), Some("c")]),
        )))
        .await
        .unwrap()
        .revision();
    w.await_queryable(committed.clone()).await.unwrap();
    for fault in [
        MutationFault::DuplicateTail,
        MutationFault::Missing,
        MutationFault::WrongOrdinal,
    ] {
        if matches!(fault, MutationFault::WrongOrdinal) {
            checkpoint(&w).await;
        }
        w.inner.service.queries.hooks.mutation.lock().unwrap().fault = Some(fault);
        let result = w
            .update(Update::new(cols(&[1], Some(&[999]), Some(&[None]))))
            .await;
        assert!(
            matches!(result, Err(EngineError::Corruption { .. })),
            "{result:?}"
        );
        assert_eq!(w.progress().unwrap().ingested(), committed);
        assert_eq!(db.cache_sample().work.query_retained_bytes, Some(0));
        crate::write::tests::until(|| w.backlog_sample().pending_bytes == 0).await;
    }
    db.close().await.unwrap();
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(w.progress().unwrap().ingested(), committed);
    assert_eq!(
        rows(&w, "").await,
        [
            (1, 10, Some("a".into())),
            (2, 20, Some("b".into())),
            (3, 30, Some("c".into()))
        ]
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_patch_preserves_composite_locator_siblings() {
    use arrow_array::StructArray;
    use arrow_schema::{DataType, Field};
    let dir = tempfile::tempdir().unwrap();
    use crate::api::ServiceLifecycle;
    use crate::catalog::persistence::Limits;
    use crate::common::schema::{FieldPath, LogicalType, TableDef};
    use crate::wal::{SchemaDefinition, WalStorage, WalStore};
    let config = configured(&dir);
    let identity = crate::common::identity::LogIdentity {
        table_id: "profiles".into(),
        history_epoch: "nested".into(),
    };
    // Catalog names are top-level. The validated storage definition also accepts nested key paths.
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"profiles","columns":{"tenant":{"type":"int64"},"profile":{"type":"struct","fields":{
        "id":{"type":"int64"},"kind":{"type":"int64"},"label":{"type":"utf8","nullable":true}}}},
        "keys":{"pk":["tenant"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}
    }))
    .unwrap();
    let compiled = spec.compile(identity.clone(), &Default::default()).unwrap();
    let mut def = compiled.definition();
    let profile = def.fields.iter().find(|f| f.name == "profile").unwrap();
    let LogicalType::Struct { fields: children } = &profile.logical_type else {
        panic!("expected Struct")
    };
    let path = |name: &str| {
        FieldPath(vec![
            profile.id,
            children.iter().find(|f| f.name == name).unwrap().id,
        ])
    };
    def.keys[0].fields.extend([path("id"), path("kind")]);
    def.history_format = None;
    let def = TableDef::new(def, compiled.limits()).unwrap();
    let layout = crate::catalog::PhysicalLayoutSpec::default()
        .compile(&def)
        .unwrap();
    let def = Arc::new(
        crate::format::HistoryFormat::bind_table(
            def,
            layout,
            crate::common::config::AnalyticsFormatLimits::correctness_profile(),
        )
        .unwrap(),
    );
    let store = Arc::new(WalStore::initialize(config.wal.clone(), "nested".into()).unwrap());
    let objects = crate::RuntimeObjects::new(Arc::new(Memory::default())).unwrap();
    let queries = crate::query::QueryObjects {
        source: Arc::new(crate::storage::analytics::read::ObjectRangeSource::new(
            objects.read.clone(),
        )),
        retry_quota: objects.retry_quota.clone(),
    };
    let service = crate::write::WriteService::with_executors(
        store,
        &config,
        Arc::new(crate::write::operation_id::TimeOrderedIds::new().unwrap()),
        crate::runtime::Executors::current(),
        queries,
    )
    .unwrap();
    service.open_query_storage().await.unwrap();
    service
        .wal
        .create_history(
            identity,
            SchemaDefinition {
                format_version: 1,
                definition: serde_json::to_value(def.as_ref()).unwrap(),
            },
        )
        .await
        .unwrap();
    let w = WriteTable::prepared(def, service.clone());
    let limits = Limits {
        catalog: config.catalog.clone(),
        objects: config.objects.clone(),
        schema: Default::default(),
    };
    let head = crate::authority::initialize(objects.write.as_ref(), &w.inner.definition, &limits)
        .await
        .unwrap();
    w.bind_base(&head).unwrap();
    w.bind_remote(
        objects.checkpoint.clone(),
        crate::lifecycle::remote_bounds(&limits),
        head,
    );
    WriteTable::install_readers(&w, &objects).unwrap();
    w.activate().unwrap();
    let batch = |label: Option<&str>, value: Option<&str>| {
        let fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("kind", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
        ]
        .into();
        let profile = StructArray::new(
            fields,
            vec![
                Arc::new(Int64Array::from(vec![9])),
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringArray::from(vec![label])),
            ],
            None,
        );
        RecordBatch::try_from_iter([
            (
                "value",
                Arc::new(StringArray::from(vec![value])) as ArrayRef,
            ),
            ("profile", Arc::new(profile)),
            ("tenant", Arc::new(Int64Array::from(vec![7]))),
        ])
        .unwrap()
    };
    w.put(Put::new(batch(Some("stored"), Some("old"))))
        .await
        .unwrap();
    w.inner
        .service
        .queries
        .hooks
        .mutation
        .lock()
        .unwrap()
        .projections = Some(Vec::new());
    for base in [false, true] {
        if base {
            checkpoint(&w).await;
        }
        let patch = Update::new(batch(None, None));
        let r = if base {
            use std::sync::atomic::Ordering;
            w.inner
                .hooks
                .pause_mutation_lookup
                .store(true, Ordering::Release);
            let pending = w.try_submit_update(patch).unwrap();
            crate::write::tests::until(|| {
                w.inner
                    .hooks
                    .mutation_lookup_entered
                    .load(Ordering::Acquire)
            })
            .await;
            w.put(Put::new(batch(Some("concurrent"), Some("intervening"))))
                .await
                .unwrap();
            w.inner.hooks.mutation_lookup_resume.notify_one();
            pending.wait().await.unwrap()
        } else {
            w.update(patch).await.unwrap()
        };
        assert_eq!(r.original.affected_rows, 1);
        let expected = w
            .inner
            .definition
            .fields()
            .iter()
            .filter(|f| f.name != "value")
            .map(|f| f.name.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            w.inner
                .service
                .queries
                .hooks
                .mutation
                .lock()
                .unwrap()
                .projections
                .as_mut()
                .unwrap()
                .pop()
                .unwrap(),
            expected
        );
        let mut cursor = w
            .query(QueryRequest::new(
                "SELECT profile.label FROM profiles WHERE value IS NULL",
            ))
            .await
            .unwrap();
        let b = cursor.next().await.unwrap().unwrap();
        let label = datafusion::common::ScalarValue::try_from_array(b.column(0), 0).unwrap();
        assert_eq!(
            label.try_as_str().unwrap(),
            Some(if base { "concurrent" } else { "stored" })
        );
        assert_eq!(w.write_totals().mutation_relookups, u64::from(base));
        assert!(cursor.next().await.unwrap().is_none());
    }
    w.close().await.unwrap();
    service.seal_queries();
    service.queries_drained().await;
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projected_update_keeps_full_replacement_headroom() {
    use crate::domain::error::EngineError;
    use crate::write::input;
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let old = w
        .put(Put::new(cols(&[1], Some(&[10]), Some(&[Some("old")]))))
        .await
        .unwrap()
        .revision();
    w.await_queryable(old.clone()).await.unwrap();
    let large = "x".repeat(32 * 1024);
    let patch = cols(&[1], Some(&[20]), Some(&[Some(&large)]));
    let definition = &w.inner.definition;
    let keys = definition
        .keys()
        .iter()
        .map(|key| key.fields.len() as u64)
        .sum();
    let initial = input::shape(definition, &patch, input::input_bytes(&patch))
        .unwrap()
        .reservation(true, keys, config.wal.max_record_bytes);
    let hold = w.hold_accepted_for_test(initial);
    let result = w
        .try_submit_update(Update::new(patch.clone()))
        .unwrap()
        .wait()
        .await;
    assert!(
        matches!(&result,Err(EngineError::ReservationRejected(r)) if r.phase=="update materialization"),
        "{result:?}"
    );
    assert_eq!(w.progress().unwrap().ingested(), old);
    crate::write::tests::until(|| w.backlog_sample().pending_bytes == 0).await;
    drop(hold);
    let result = w.update(Update::new(patch.clone())).await.unwrap();
    assert_eq!(result.original.affected_rows, 1);
    assert_eq!(rows(&w, "").await, [(1, 20, Some(large))]);
    db.close().await.unwrap();
    let mut bounded = config;
    bounded.backlog.enabled = true;
    bounded.backlog.pending_bytes = initial;
    let db = Database::open(objects, bounded, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    let before = w.progress().unwrap().ingested();
    let result = w
        .try_submit_update(Update::new(patch))
        .unwrap()
        .wait()
        .await;
    assert!(
        matches!(
            result,
            Err(EngineError::Backlog {
                reason: "update materialization headroom"
            })
        ),
        "{result:?}"
    );
    assert_eq!(w.progress().unwrap().ingested(), before);
    crate::write::tests::until(|| w.backlog_sample().pending_bytes == 0).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overwritten_value_stays_cold_and_delete_only_checks_presence() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::initialize(Arc::new(Memory::default()), configured(&dir), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (1..=32).collect::<Vec<_>>();
    w.put(Put::new(cols(
        &keys,
        Some(&keys),
        Some(&[Some("initial"); 32]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    for _ in 0..4 {
        let mut c = w
            .query(QueryRequest::new("SELECT tenant,id,rank FROM events"))
            .await
            .unwrap();
        let mut n = 0;
        while let Some(batch) = c.next().await.unwrap() {
            n += batch.num_rows();
        }
        assert_eq!(n, 32);
    }
    w.inner
        .service
        .queries
        .hooks
        .mutation
        .lock()
        .unwrap()
        .projections = Some(Vec::new());
    let before = db.cache_sample().work;
    let totals = w.write_totals();
    for id in 1..=8 {
        let r = w
            .update(Update::new(cols(&[id], None, Some(&[None]))))
            .await
            .unwrap();
        assert_eq!(r.original.affected_rows, 1);
    }
    let after = db.cache_sample().work;
    assert_eq!(after.delivery_bytes[1], before.delivery_bytes[1]);
    assert_eq!(after.fill_rows, before.fill_rows);
    assert_eq!(
        w.write_totals().mutation_base_rows - totals.mutation_base_rows,
        8
    );
    let deleted = w
        .delete(Delete {
            keys: cols(&[32, 99], None, None),
            timeout: None,
        })
        .await
        .unwrap();
    assert_eq!(deleted.original.affected_rows, 1);
    assert_eq!(
        w.write_totals().mutation_base_files - totals.mutation_base_files,
        9
    );
    assert_eq!(
        w.write_totals().mutation_base_rows - totals.mutation_base_rows,
        9
    );
    let observed = w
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
    let expected = w
        .inner
        .definition
        .fields()
        .iter()
        .filter(|f| f.name != "value")
        .map(|f| f.name.clone())
        .collect::<Vec<_>>();
    assert_eq!(observed, vec![expected; 8]);
    assert_eq!(rows(&w, "WHERE id=1").await, [(1, 1, None)]);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_update_ticket_preserves_prefetched_rows_until_completion() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::initialize(Arc::new(Memory::default()), configured(&dir), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let initial = w
        .put(Put::new(cols(&[1], Some(&[10]), Some(&[Some("kept")]))))
        .await
        .unwrap()
        .revision();
    w.inner
        .hooks
        .pause_mutation_lookup
        .store(true, Ordering::Release);
    let ticket = w
        .try_submit_update(Update::new(cols(&[1], Some(&[11]), None)))
        .unwrap();
    crate::write::tests::until(|| {
        w.inner
            .hooks
            .mutation_lookup_entered
            .load(Ordering::Acquire)
    })
    .await;
    drop(ticket);
    assert!(w.backlog_sample().pending_bytes > 0);
    assert_eq!(w.progress().unwrap().ingested(), initial);
    w.inner.hooks.mutation_lookup_resume.notify_one();
    crate::write::tests::until(|| w.backlog_sample().pending_bytes == 0).await;
    assert_eq!(
        w.progress().unwrap().ingested().revision,
        initial.revision + 1
    );
    assert_eq!(rows(&w, "").await, [(1, 11, Some("kept".into()))]);
    db.close().await.unwrap();
}
