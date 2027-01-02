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
        .commit_point();
    w.await_indexed(committed.clone()).await.unwrap();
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
        assert_eq!(w.watermarks().unwrap().committed(), committed);
        assert_eq!(db.cache_sample().work.query_retained_bytes, Some(0));
        crate::write::tests::until(|| w.backlog_sample().pending_bytes == 0).await;
    }
    db.close().await.unwrap();
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(w.watermarks().unwrap().committed(), committed);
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
    let identity = crate::common::identity::TableHistory {
        table_id: "profiles".into(),
        history_id: "nested".into(),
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
        assert!(
            w.inner
                .service
                .queries
                .hooks
                .mutation
                .lock()
                .unwrap()
                .projections
                .as_ref()
                .unwrap()
                .is_empty()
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
        assert_eq!(w.write_totals().mutation_relookups, 0);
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
        .commit_point();
    w.await_indexed(old.clone()).await.unwrap();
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
    assert_eq!(w.watermarks().unwrap().committed(), old);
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
    let before = w.watermarks().unwrap().committed();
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
    assert_eq!(w.watermarks().unwrap().committed(), before);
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
    assert!(observed.is_empty());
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
        .commit_point();
    w.inner
        .hooks
        .pause_mutation_lookup
        .store(true, Ordering::Release);
    let observer = w
        .try_submit_update(Update::new(cols(&[1], Some(&[11]), None)))
        .unwrap();
    crate::write::tests::until(|| {
        w.inner
            .hooks
            .mutation_lookup_entered
            .load(Ordering::Acquire)
    })
    .await;
    drop(observer);
    assert!(w.backlog_sample().pending_bytes > 0);
    assert_eq!(w.watermarks().unwrap().committed(), initial);
    w.inner.hooks.mutation_lookup_resume.notify_one();
    crate::write::tests::until(|| w.backlog_sample().pending_bytes == 0).await;
    assert_eq!(w.watermarks().unwrap().committed().csn, initial.csn + 1);
    assert_eq!(rows(&w, "").await, [(1, 11, Some("kept".into()))]);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_materialization_reuses_checked_columns_and_hit_slots() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let config = configured(&dir);
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    w.put(Put::new(cols(
        &[1, 2],
        Some(&[1, 2]),
        Some(&[Some("old"), None]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    w.put(Put::new(cols(&[3], Some(&[3]), Some(&[Some("tail")]))))
        .await
        .unwrap();
    let result = w
        .update(Update::new(cols(
            &[3, 1, 99, 2, 1],
            Some(&[30, 10, 0, 20, 11]),
            None,
        )))
        .await
        .unwrap();
    assert_eq!(result.original.affected_rows, 4);
    let work = w.inner.hooks.mutation_work.lock().unwrap().take().unwrap();
    // Four decided full-row PK tuples. No extra tuple per fetched hit.
    assert_eq!((work.validations, work.conversions, work.tuples), (0, 0, 4));
    db.close().await.unwrap();
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(
        rows(&w, "").await,
        [
            (1, 11, Some("old".into())),
            (2, 20, None),
            (3, 30, Some("tail".into()))
        ]
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_hits_still_obey_the_gathered_dynamic_budget() {
    use crate::domain::error::EngineError;
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.dynamic.max_nodes = 1;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let initial = w
        .put(Put::new(cols(&[1], Some(&[10]), Some(&[Some("one")]))))
        .await
        .unwrap()
        .commit_point();
    let result = w
        .update(Update::new(cols(&[1, 1], Some(&[11, 12]), None)))
        .await;
    assert!(
        matches!(
            result,
            Err(EngineError::ResourceExhausted {
                resource: "Dynamic conversion"
            })
        ),
        "{result:?}"
    );
    assert_eq!(w.watermarks().unwrap().committed(), initial);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poisoned_publication_fails_prefetched_update_before_wal() {
    use std::sync::atomic::Ordering;

    use crate::domain::error::EngineError;
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let initial = w
        .put(Put::new(cols(&[1], Some(&[10]), Some(&[None]))))
        .await
        .unwrap()
        .commit_point();
    w.await_indexed(initial.clone()).await.unwrap();
    w.inner
        .hooks
        .pause_mutation_lookup
        .store(true, Ordering::Release);
    let observer = w
        .try_submit_update(Update::new(cols(&[1], Some(&[11]), None)))
        .unwrap();
    crate::write::tests::until(|| {
        w.inner
            .hooks
            .mutation_lookup_entered
            .load(Ordering::Acquire)
    })
    .await;
    let table = w.inner.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = table.publication.lock().unwrap();
            panic!("injected publication poison");
        })
        .join()
        .is_err()
    );
    w.inner.hooks.mutation_lookup_resume.notify_one();
    assert!(matches!(
        observer.wait().await,
        Err(EngineError::ComponentFailed { .. })
    ));
    assert!(w.inner.service.health.is_failed());
    let _report = db.close().await;
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    assert_eq!(
        db.writer(&id).unwrap().watermarks().unwrap().committed(),
        initial
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_assignment_resolves_presence_without_fetching_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    w.put(Put::new(cols(
        &[1, 2],
        Some(&[10, 20]),
        Some(&[Some("one"), Some("two")]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    w.put(Put::new(cols(&[3], Some(&[30]), Some(&[Some("three")]))))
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
    objects.reads.lock().unwrap().clear();
    let result = w
        .update(Update::new(cols(
            &[1, 3, 99, 1],
            None,
            Some(&[Some("first"), None, Some("miss"), Some("last")]),
        )))
        .await
        .unwrap();
    assert_eq!(result.original.affected_rows, 3);
    assert_eq!(
        w.inner
            .service
            .queries
            .hooks
            .mutation
            .lock()
            .unwrap()
            .projections
            .take()
            .unwrap(),
        Vec::<Vec<String>>::new()
    );
    assert!(
        objects.reads.lock().unwrap().is_empty(),
        "covered assignment must not fetch remote metadata"
    );
    let expected = [
        (1, 10, Some("last".to_string())),
        (2, 20, Some("two".to_string())),
        (3, 30, None),
    ];
    assert_eq!(rows(&w, "").await, expected);
    w.await_indexed(result.commit_point()).await.unwrap();
    assert_eq!(rows(&w, "").await, expected);
    db.close().await.unwrap();
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(rows(&w, "").await, expected);
    checkpoint(&w).await;
    assert_eq!(rows(&w, "").await, expected);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advancing_cut_rebinds_assignment_only_suffix_and_preserves_pinned_read() {
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    w.put(Put::new(cols(&[1], Some(&[9]), Some(&[Some("base")]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    let update = |s| Update::new(cols(&[1], None, Some(&[Some(s)])));
    let cut = w.update(update("at-cut")).await.unwrap();
    w.await_indexed(cut.commit_point()).await.unwrap();
    w.request_checkpoint().unwrap().wait().await.unwrap();
    let old = w.read_view().unwrap();
    let last = w.update(update("survivor")).await.unwrap();
    w.await_indexed(last.commit_point()).await.unwrap();
    w.publish_checkpoint().unwrap().wait().await.unwrap();
    let latest = w.read_view().unwrap();
    assert_eq!(latest.checkpoint_csn(), cut.original.csn);
    assert_eq!(latest.indexed_csn(), last.original.csn);
    assert!(latest.roots().has_no_winners());
    assert_ne!(
        old.roots().updates().base_files().next().unwrap().0,
        latest.roots().updates().base_files().next().unwrap().0
    );
    drop(old);
    drop(latest);
    assert_eq!(
        rows(&w, "WHERE id=1").await,
        [(1, 9, Some("survivor".into()))]
    );
    db.close().await.unwrap();
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    assert_eq!(
        rows(&db.writer(&id).unwrap(), "").await,
        [(1, 9, Some("survivor".into()))]
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bloom_assignment_prunes_absent_values_and_limit_reaches_the_second_window() {
    use crate::catalog::{AnalyticsSpec, PhysicalLayoutSpec};
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), configured(&dir), "db".into())
        .await
        .unwrap();
    let mut spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"scores","columns":{"id":{"type":"int64"},"score":{"type":"int64"}},
        "keys":{"pk":["id"],"by_score":["score"]},"primary_key":"pk"
    }))
    .unwrap();
    let def = spec
        .clone()
        .compile(
            crate::common::identity::TableHistory {
                table_id: "scores".into(),
                history_id: "h".into(),
            },
            &Default::default(),
        )
        .unwrap();
    let key = def.keys().iter().find(|k| k.name == "by_score").unwrap().id;
    spec.analytics = Some(AnalyticsSpec {
        layout: PhysicalLayoutSpec {
            bloom_keys: vec![key],
            ..Default::default()
        },
        limits: crate::common::config::AnalyticsFormatLimits::correctness_profile(),
    });
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "scores".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    let _scan = crate::query::pk_tests::ScanOnly::new(w.identity());
    crate::query::cache_tests::ready(&w.inner.service.queries).await;
    let count = 8300;
    for start in (0..count).step_by(500) {
        let ids = (start..count.min(start + 500)).collect::<Vec<i64>>();
        let n = ids.len();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            ("score", Arc::new(Int64Array::from(vec![0; n]))),
            ("value", Arc::new(StringArray::from(vec!["payload"; n]))),
        ])
        .unwrap();
        w.put(Put::new(batch)).await.unwrap();
    }
    checkpoint(&w).await;
    for value in [35, 88] {
        let patch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![8299])) as ArrayRef),
            ("score", Arc::new(Int64Array::from(vec![value]))),
        ])
        .unwrap();
        let result = w.update(Update::new(patch)).await.unwrap();
        w.await_indexed(result.commit_point()).await.unwrap();
    }
    assert!(w.read_view().unwrap().roots().has_no_winners());
    let updated = {
        let view = w.read_view().unwrap();
        let updates = view.roots().updates();
        updates.base_files().next().unwrap().0.to_owned()
    };
    let base = || {
        let v = w.read_view().unwrap();
        v.directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
    };
    let directory = || {
        let view = w.read_view().unwrap();
        view.directories()
            .unwrap()
            .exact
            .as_ref()
            .unwrap()
            .scan_prefix(&[], 8 << 20)
            .map(|e| {
                let e = e.unwrap();
                (e.key, e.value)
            })
            .collect::<Vec<_>>()
    };
    let locations = directory();
    assert_eq!(locations.len(), count as usize);
    let mut before = base();
    let index = before
        .iter()
        .position(|file| file.data().file_id() == updated)
        .unwrap();
    let shredded = w.checkpoint_sample().shredded_data_files;
    for persisted in [false, true] {
        if persisted {
            let built = w.request_checkpoint().unwrap().wait().await.unwrap();
            assert_eq!(built.utilization.winners, 0);
            assert_eq!(built.utilization.artifact_count, 1);
            w.publish_checkpoint().unwrap().wait().await.unwrap();
            w.discard_local_checkpoint().await.unwrap();
            assert_eq!(locations, directory());
            let after = base();
            assert_eq!(before.len(), after.len());
            // Only the file losing its Bloom gets a new metadata descriptor.
            let old = &mut before[index];
            let live = after[index].data().metadata();
            assert!(
                old.data()
                    .metadata()
                    .key()
                    .ends_with(&format!("/metadata-{updated}"))
            );
            assert!(live.key().ends_with(&format!("/metadata-live-{updated}")));
            old.replace_metadata(live.clone());
            for (expected, actual) in before.iter().zip(&after) {
                assert_eq!(
                    expected.data(),
                    actual.data(),
                    "Fixed update wrote a Base file"
                );
                assert_eq!(expected.deleted(), actual.deleted());
            }
            assert_eq!(shredded, w.checkpoint_sample().shredded_data_files);
            assert!(
                w.read_view()
                    .unwrap()
                    .directories()
                    .unwrap()
                    .files
                    .as_ref()
                    .unwrap()
                    .files()
                    .unwrap()
                    .iter()
                    .any(|f| f.patches().packs().any(|p| !p.dense()))
            );
        }
        if persisted {
            objects.ranges.lock().unwrap().requests.clear();
            let mut cursor = w
                .query(QueryRequest::new("SELECT id FROM scores WHERE id >= 8290"))
                .await
                .unwrap();
            let mut count = 0;
            while let Some(batch) = cursor.next().await.unwrap() {
                count += batch.num_rows();
            }
            assert_eq!(count, 10);
            assert!(
                !objects
                    .ranges
                    .lock()
                    .unwrap()
                    .requests
                    .iter()
                    .any(|r| r.key.as_str().contains("/data-block-"))
            );
        }
        if persisted {
            let view = w.read_view().unwrap();
            let files = view.directories().unwrap().files.as_ref().unwrap();
            for stored in &files.directory.test_shards() {
                for row in 0..stored.shard.len() {
                    let entry = stored.shard.entry(&files.layout, row, usize::MAX).unwrap();
                    assert_eq!(
                        entry.blooms.contains_key(&key),
                        entry.patches.packs().next().is_none()
                    );
                }
            }
        }
        for score in [88, 88, 88, 88, 53, 35, 89] {
            let before = w.read_sample();
            let mut cursor = w
                .query(QueryRequest::new(format!(
                    "SELECT id FROM scores WHERE score={score} LIMIT 1"
                )))
                .await
                .unwrap();
            let batch = cursor.next().await.unwrap();
            if score == 88 {
                let batch = batch.unwrap();
                assert_eq!(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .as_ref(),
                    [8299]
                );
                assert!(cursor.next().await.unwrap().is_none());
            } else {
                assert!(batch.is_none());
                drop(cursor);
                // A patched file loses the stale Bloom. Its widened interval
                // includes both interior misses. The other file still prunes.
                if persisted && score < 88 {
                    assert!(w.read_sample().scan_files - before.scan_files <= 1);
                } else {
                    assert_eq!(w.read_sample().scan_files, before.scan_files);
                }
            }
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn composite_miss_recaptures_sibling_and_large_omission_relocates_whole_batch() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.dynamic.max_input_bytes = 5 << 20;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"pairs","columns":{"id":{"type":"int64"},"a":{"type":"utf8"},
        "b":{"type":"utf8"},"extra":{"type":"utf8"}},
        "keys":{"pk":["id"],"pair":["a","b"]},"primary_key":"pk"
    }))
    .unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "pairs".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    crate::query::cache_tests::ready(&w.inner.service.queries).await;
    let put = |id: i64, extra: &str| {
        Put::new(
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
                ("a", Arc::new(StringArray::from(vec!["initial"]))),
                ("b", Arc::new(StringArray::from(vec!["old"]))),
                ("extra", Arc::new(StringArray::from(vec![extra]))),
                ("value", Arc::new(StringArray::from(vec!["doc"]))),
            ])
            .unwrap(),
        )
    };
    let assign = |ids: Vec<i64>, name: &str, value: &str| {
        let n = ids.len();
        Update::new(
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
                (name, Arc::new(StringArray::from(vec![value; n]))),
            ])
            .unwrap(),
        )
    };
    w.inner
        .service
        .queries
        .hooks
        .mutation
        .lock()
        .unwrap()
        .projections = Some(Vec::new());
    w.inner
        .hooks
        .pause_mutation_lookup
        .store(true, Ordering::Release);
    let pending = w.try_submit_update(assign(vec![1], "a", "latest")).unwrap();
    crate::write::tests::until(|| {
        w.inner
            .hooks
            .mutation_lookup_entered
            .load(Ordering::Acquire)
    })
    .await;
    w.put(put(1, "tiny")).await.unwrap();
    w.update(assign(vec![1], "b", "new")).await.unwrap();
    w.inner.hooks.mutation_lookup_resume.notify_one();
    assert_eq!(pending.wait().await.unwrap().original.affected_rows, 1);
    let log = w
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
    assert_eq!(log.last().unwrap(), &["b"]);
    assert_eq!(w.write_totals().mutation_relookups, 1);
    let mut cursor = w
        .query(QueryRequest::new(
            "SELECT id FROM pairs WHERE a='latest' AND b='new'".to_owned(),
        ))
        .await
        .unwrap();
    assert_eq!(cursor.next().await.unwrap().unwrap().num_rows(), 1);
    drop(cursor);
    w.put(put(2, &"x".repeat(4090 * 1024))).await.unwrap();
    checkpoint(&w).await;
    let result = w.update(assign(vec![1, 2], "a", "both")).await.unwrap();
    assert_eq!(result.original.affected_rows, 2);
    w.await_indexed(result.commit_point()).await.unwrap();
    let view = w.read_view().unwrap();
    assert!(
        !view
            .tail()
            .record(view.indexed_csn())
            .unwrap()
            .record
            .is_patch()
    );
    drop(view);
    checkpoint(&w).await;
    db.close().await.unwrap();
}

#[path = "tests/assignment_cut_tests.rs"]
mod cuts;
