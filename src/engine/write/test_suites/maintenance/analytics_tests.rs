//! Controlled read inputs exercise the production Q consumer, not a remote reader.
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;

use super::tests::{batch, config, until};
use super::*;
use crate::api::{QueryableTracker, ServiceLifecycle, Writer};
use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::index::base::*;
use crate::resources::Retained;
use crate::storage::analytics::*;
use crate::wal::{LogIdentity, WalStorage, WalStore};

pub(super) struct Source {
    values: Mutex<BTreeMap<crate::index::EncodedKey, BaseLocation>>,
    requests: Mutex<Vec<Vec<crate::index::EncodedKey>>>,
    error: Mutex<Option<EngineError>>,
    hold: AtomicBool,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}
impl Default for Source {
    fn default() -> Self {
        Self {
            values: Mutex::new(BTreeMap::new()),
            requests: Mutex::new(Vec::new()),
            error: Mutex::new(None),
            hold: AtomicBool::new(false),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}
impl PkSnapshot for Source {
    fn lookup_batch(
        &self,
        request: PkRequest,
    ) -> futures_util::future::BoxFuture<
        '_,
        Result<Vec<(crate::index::EncodedKey, Option<BaseLocation>)>, EngineError>,
    > {
        Box::pin(async move {
            self.requests.lock().unwrap().push(request.keys.clone());
            if self.hold.load(Ordering::Acquire) {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
            if let Some(error) = self.error.lock().unwrap().clone() {
                return Err(error);
            }
            let values = self.values.lock().unwrap();
            Ok(request
                .keys
                .into_iter()
                .map(|key| {
                    let value = values.get(&key).cloned();
                    (key, value)
                })
                .collect())
        })
    }
}
pub(super) async fn fixture(c: &KivoConfig) -> (Arc<WriteService>, WriteTable, Arc<Source>) {
    fixture_with_limits(
        c,
        crate::common::config::AnalyticsFormatLimits::correctness_profile(),
    )
    .await
}

pub(super) async fn fixture_with_limits(
    c: &KivoConfig,
    limits: crate::common::config::AnalyticsFormatLimits,
) -> (Arc<WriteService>, WriteTable, Arc<Source>) {
    fixture_with_layout(c, limits, crate::catalog::PhysicalLayoutSpec::default()).await
}

pub(super) async fn fixture_with_layout(
    c: &KivoConfig,
    limits: crate::common::config::AnalyticsFormatLimits,
    layout: crate::catalog::PhysicalLayoutSpec,
) -> (Arc<WriteService>, WriteTable, Arc<Source>) {
    fixture_with_executors(c, limits, layout, crate::runtime::Executors::current()).await
}

pub(super) async fn fixture_with_executors(
    c: &KivoConfig,
    limits: crate::common::config::AnalyticsFormatLimits,
    layout: crate::catalog::PhysicalLayoutSpec,
    executors: crate::runtime::Executors,
) -> (Arc<WriteService>, WriteTable, Arc<Source>) {
    let mut spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({"name":"analytics", "columns":{"id":{"type":"int64"}}, "keys":{"pk":["id"]}, "primary_key":"pk", "value":{"nullable":true}})).unwrap();
    spec.analytics = Some(crate::catalog::AnalyticsSpec { layout, limits });
    let definition = Arc::new(
        spec.compile(
            LogIdentity {
                table_id: "analytics".into(),
                history_epoch: "history".into(),
            },
            &Default::default(),
        )
        .unwrap(),
    );
    let wal_config = c.wal.clone();
    let store = Arc::new(
        tokio::task::spawn_blocking(move || {
            WalStore::initialize(wal_config, "test".into()).unwrap()
        })
        .await
        .unwrap(),
    );
    let service = WriteService::with_executors(
        store,
        c,
        Arc::new(operation_id::TimeOrderedIds::new().unwrap()),
        executors,
        crate::query::QueryObjects::unavailable(),
    )
    .unwrap();
    service
        .wal
        .create_history(
            definition.identity().clone(),
            crate::wal::SchemaDefinition {
                format_version: 1,
                definition: serde_json::to_value(definition.as_ref()).unwrap(),
            },
        )
        .await
        .unwrap();
    let table = WriteTable::prepared(definition, service.clone());
    let source = Arc::new(Source {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
        ..Default::default()
    });
    *table.inner.pk_source.lock().unwrap() = source.clone();
    table.activate().unwrap();
    (service, table, source)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_unrepresentable_row_is_rejected_before_decision() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.analytics_write.target_bytes = 1;
    c.analytics_write.file_bytes = 1;
    let (service, table, _) = fixture(&c).await;
    let before = table.progress().unwrap().ingested();
    assert!(matches!(
        table.put(batch(vec![7])).await,
        Err(EngineError::ResourceExhausted {
            resource: "analytics single-row representation"
        })
    ));
    assert_eq!(table.progress().unwrap().ingested(), before);
    // Outcome observation does not join the preparation task's final owner.
    table.close().await.unwrap();
    assert_eq!(
        table.inner.hooks.accepted_at_drain.load(Ordering::Acquire),
        0
    );
    assert_eq!(service.resources.used("accepted requests"), 0);
    assert_eq!(service.resources.used("accepted bytes"), 0);
}
fn object(kind: ObjectKind) -> Arc<ObjectRef> {
    Arc::new(
        ObjectRef::new(
            format!("rust-analytics-1/fixture-{}", kind as u8),
            "v1".into(),
            128,
            [1; 32],
            kind,
        )
        .unwrap(),
    )
}
fn location(def: &TableDef) -> BaseLocation {
    let data = Arc::new(
        DataFileRef::new(
            "file".into(),
            object(ObjectKind::Data),
            3,
            *def.fingerprint(),
            1,
            [1; 32],
            vec![1],
            vec![3],
            object(ObjectKind::FileMetadata),
            def.limits().max_key_bytes,
        )
        .unwrap(),
    );
    let deleted = Arc::new(
        SelectionRoot::new(
            def.identity().table_id.clone(),
            def.identity().history_epoch.clone(),
            "file".into(),
            3,
            0,
            SelectionMode::None,
        )
        .unwrap(),
    );
    BaseLocation {
        stamp: crate::common::identity::VersionStamp {
            revision: 1,
            mutation_ordinal: 0,
        },
        file_key: FileKey::from_file(&data),
        state: FileState::new(
            &def.identity().table_id,
            &def.identity().history_epoch,
            data,
            deleted,
        )
        .unwrap(),
        ordinal: 0,
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_q_lookup_overlay_atomicity_retries_and_old_pins() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(10);
    c.checkpoint.retry_backoff_max = Duration::from_millis(20);
    let (service, table, source) = fixture(&c).await;
    let first = table.put(batch(vec![7])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    let before = table.read_view().unwrap();
    assert!(before.history_format().is_some());
    let key = before.roots().primary().keys().next().unwrap().clone();
    let base_location = location(&table.inner.definition);
    let file_key = base_location.file_key.clone();
    source
        .values
        .lock()
        .unwrap()
        .insert(key.clone(), base_location);
    // Install a controlled C=1 directory capture. This is not a checkpoint writer.
    {
        let mut p = table.inner.publication.lock().unwrap();
        let mut view = (*p.index.view).clone();
        let mut dirs = (**view.directories.as_ref().unwrap()).clone();
        dirs.checkpoint = 1;
        dirs.generation = 1;
        dirs.manifest = Some(object(ObjectKind::FileMetadata));
        view.directories = Some(Arc::new(dirs));
        view.roots = Arc::new(crate::index::IndexSnapshot::empty(&view.schema));
        view.tail = p.runs.pin(table.identity().clone(), 1, 1).unwrap();
        view.epoch += 1;
        p.runs.set_covered_for_test(1);
        p.index.view = Arc::new(view);
    }
    let old = table.read_view().unwrap();
    source.requests.lock().unwrap().clear();
    source.hold.store(true, Ordering::Release);
    let second = table.put(batch(vec![7, 7, 9])).await.unwrap();
    source.entered.acquire().await.unwrap().forget();
    // Put completed at I while Q's base read remains blocked.
    assert_eq!(table.progress().unwrap().ingested().revision, 2);
    assert_eq!(table.read_view().unwrap().queryable(), 1);
    assert!(old.roots().base_overlay().is_empty());
    assert_eq!(source.requests.lock().unwrap()[0].len(), 2);
    source.hold.store(false, Ordering::Release);
    source.release.add_permits(1);
    table.await_queryable(second.revision()).await.unwrap();
    let current = table.read_view().unwrap();
    assert_eq!(current.roots().base_overlay()[&file_key].cardinality(), 1);
    assert!(current.roots().base_overlay()[&file_key].page_mask(0)(0).unwrap());
    assert_eq!(
        current
            .roots()
            .live()
            .values()
            .map(|p| p.cardinality())
            .sum::<u64>(),
        2
    );
    assert!(old.roots().base_overlay().is_empty());
    let calls = source.requests.lock().unwrap().len();
    let third = table.put(batch(vec![7])).await.unwrap();
    table.await_queryable(third.revision()).await.unwrap();
    assert_eq!(
        source.requests.lock().unwrap().len(),
        calls,
        "known Tail PK must not query base again"
    );
    assert_eq!(
        current
            .roots()
            .live()
            .values()
            .map(|p| p.cardinality())
            .sum::<u64>(),
        2
    );
    // Persistent typed read failures cross rounds without another Put or resume.
    *source.error.lock().unwrap() = Some(EngineError::Object(
        crate::object_store::ObjectError::Transient("read outage".into()),
    ));
    let fourth = table.put(batch(vec![11])).await.unwrap();
    until(|| table.index_sample().retry.rounds >= 2).await;
    let failed = table.await_queryable(fourth.revision()).await;
    assert!(failed.is_err());
    assert_eq!(table.read_view().unwrap().queryable(), 3);
    assert_eq!(table.index_sample().failure_phase, Some("Q lookup"));
    *source.error.lock().unwrap() = None;
    until(|| table.read_view().unwrap().queryable() == 4).await;
    assert!(failed.is_err());
    assert!(table.index_sample().failed_interval.is_none());
    // The unavailable skeleton cannot turn a previously unseen PK into absence.
    *table.inner.pk_source.lock().unwrap() = Arc::new(UnavailablePkSnapshot);
    let fifth = table.put(batch(vec![12])).await.unwrap();
    until(|| table.index_sample().retry.failure.is_some()).await;
    let epoch = table.index_sample().failure_epoch;
    assert!(matches!(
        table.resume_indexing_at(epoch - 1),
        Err(EngineError::Conflict { .. })
    ));
    assert!(matches!(
        table.resume_indexing_at(epoch),
        Err(EngineError::Unsupported { .. })
    ));
    *table.inner.pk_source.lock().unwrap() = source;
    table.resume_indexing_at(epoch).unwrap();
    until(|| table.read_view().unwrap().queryable() == 5).await;
    table.await_queryable(fifth.revision()).await.unwrap();
    table.close().await.unwrap();
    assert_eq!(current.roots().base_overlay()[&file_key].cardinality(), 1);
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_q_failure_interval_model_stale_capture_and_close() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.index_max_revisions = 1;
    let (service, table, source) = fixture(&c).await;
    source.hold.store(true, Ordering::Release);
    table.put(batch(vec![1])).await.unwrap();
    source.entered.acquire().await.unwrap().forget();
    table.put(batch(vec![2])).await.unwrap();
    *source.error.lock().unwrap() = Some(EngineError::ResourceExhausted {
        resource: "fixture reader",
    });
    source.release.add_permits(1);
    until(|| table.index_sample().failed_interval == Some((1, 2))).await;
    until(|| !table.inner.index_scheduled.load(Ordering::Acquire)).await;
    *source.error.lock().unwrap() = None;
    table
        .resume_indexing_at(table.index_sample().failure_epoch)
        .unwrap();
    source.entered.acquire().await.unwrap().forget();
    source.release.add_permits(1);
    until(|| table.read_view().unwrap().queryable() == 1).await;
    assert_eq!(table.index_sample().failed_interval, Some((1, 2)));
    assert!(table.put(batch(vec![3])).await.is_err());
    source.entered.acquire().await.unwrap().forget();
    source.hold.store(false, Ordering::Release);
    source.release.add_permits(1);
    until(|| table.read_view().unwrap().queryable() == 2).await;
    assert!(table.index_sample().failed_interval.is_none());

    // Independent integer-key winner model. Revisions contain duplicate keys.
    let mut model = BTreeMap::from([(1i64, (1u64, 0u64)), (2, (2, 0))]);
    for round in 0..20u64 {
        let ids = vec![
            (round % 7) as i64,
            ((round * 3) % 7) as i64,
            (round % 7) as i64,
        ];
        let result = table.put(batch(ids.clone())).await.unwrap();
        table.await_queryable(result.revision()).await.unwrap();
        let view = table.read_view().unwrap();
        for (ordinal, id) in ids.into_iter().enumerate() {
            model.insert(id, (view.queryable(), ordinal as u64));
        }
        let actual = view
            .roots()
            .primary()
            .iter()
            .map(|(key, v)| {
                let raw: [u8; 8] = key.as_bytes()[2..10].try_into().unwrap();
                let id = (u64::from_be_bytes(raw) ^ (1 << 63)) as i64;
                assert!(view.contains_tail(key, v.stamp, v.location.unwrap()));
                (id, (v.stamp.revision, v.stamp.mutation_ordinal))
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual, model);
        assert_eq!(
            view.roots()
                .live()
                .values()
                .map(|p| p.cardinality())
                .sum::<u64>(),
            model.len() as u64
        );
    }
    source.hold.store(true, Ordering::Release);
    let old = table.read_view().unwrap();
    table.put(batch(vec![100])).await.unwrap();
    source.entered.acquire().await.unwrap().forget();
    let reserved = table.inner.service.resources.used("Q retained");
    let pending = table
        .inner
        .service
        .resources
        .used(crate::write::suffix::KEYS);
    {
        let mut p = table.inner.publication.lock().unwrap();
        let mut view = (*p.index.view).clone();
        // Change only the fixed directory identity, preserving Q and epoch.
        view.directories = Some(Arc::new((**view.directories.as_ref().unwrap()).clone()));
        p.index.view = Arc::new(view);
    }
    source.release.add_permits(1);
    source.entered.acquire().await.unwrap().forget();
    assert_eq!(table.read_view().unwrap().queryable(), old.queryable());
    assert!(table.index_sample().stale_builds > 0);
    assert_eq!(table.inner.service.resources.used("Q retained"), reserved);
    assert_eq!(
        table
            .inner
            .service
            .resources
            .used(crate::write::suffix::KEYS),
        pending
    );
    let closing = table.clone();
    let close = tokio::spawn(async move { closing.close().await });
    tokio::task::yield_now().await;
    assert!(!close.is_finished());
    source.hold.store(false, Ordering::Release);
    source.release.add_permits(1);
    close.await.unwrap().unwrap();
    assert_eq!(old.roots().primary().len(), model.len());
    service.wal.close().await.unwrap();
}

#[tokio::test]
async fn descriptor_fixture_retains_capture_and_batch_lease_and_skeleton_fails() {
    struct Cursor(Option<DescriptorBatch>);
    impl DescriptorStream for Cursor {
        fn next(
            &mut self,
        ) -> futures_util::future::BoxFuture<'_, Result<Option<DescriptorBatch>, EngineError>>
        {
            Box::pin(async move { Ok(self.0.take()) })
        }
    }
    struct Descriptors(FileState);
    impl DescriptorSource for Descriptors {
        fn open(
            &self,
            request: DescriptorRequest,
        ) -> futures_util::future::BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>>
        {
            Box::pin(async move {
                if request.max_files < 1 || request.output_bytes < 4096 {
                    return Err(EngineError::ResourceExhausted {
                        resource: "fixture descriptors",
                    });
                }
                Ok(Box::new(Cursor(Some(DescriptorBatch {
                    snapshot: request.snapshot,
                    files: vec![self.0.clone()],
                    lease: request.lease,
                }))) as Box<dyn DescriptorStream>)
            })
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (service, table, _) = fixture(&c).await;
    let snapshot = table
        .read_view()
        .unwrap()
        .directories
        .as_ref()
        .unwrap()
        .clone();
    let lease = Arc::new(());
    let weak = Arc::downgrade(&lease);
    let request = || DescriptorRequest {
        snapshot: snapshot.clone(),
        max_files: 1,
        output_bytes: 4096,
        deadline: tokio::time::Instant::now() + Duration::from_secs(1),
        lease: Retained::from_arc(lease.clone()),
    };
    assert!(matches!(
        UnavailableDescriptorSource.open(request()).await,
        Err(EngineError::Unsupported { .. })
    ));
    let source = Descriptors(location(&table.inner.definition).state);
    let mut cursor = source.open(request()).await.unwrap();
    let batch = cursor.next().await.unwrap().unwrap();
    assert_eq!(batch.files.len(), 1);
    assert!(Arc::ptr_eq(&batch.snapshot, &snapshot));
    assert!(cursor.next().await.unwrap().is_none());
    drop(cursor);
    drop(lease);
    assert!(weak.upgrade().is_some());
    drop(batch);
    assert!(weak.upgrade().is_none());
    table.close().await.unwrap();
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t_resolve_base_looks_up_only_new_keys_and_rebased_resolves_all() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (service, table, source) = fixture(&c).await;
    // Populate 50 existing keys in Q.
    let initial: Vec<i64> = (1..=50).collect();
    let first = table.put(batch(initial)).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    let first_count: usize = source.requests.lock().unwrap().iter().map(Vec::len).sum();
    assert_eq!(first_count, 50);

    // Clear recorded lookups, then write 5 brand-new keys + 3 updates to keys already in Q.
    source.requests.lock().unwrap().clear();
    let next = table
        .put(batch(vec![1, 2, 3, 51, 52, 53, 54, 55]))
        .await
        .unwrap();
    table.await_queryable(next.revision()).await.unwrap();
    let looked_up: usize = source.requests.lock().unwrap().iter().map(Vec::len).sum();
    assert_eq!(
        looked_up, 5,
        "resolve_base must look up only the 5 keys absent from previous.primary()"
    );

    // A new base resolves all distinct winners, even those unchanged by the last turn.
    source.requests.lock().unwrap().clear();
    let view = table.read_view().unwrap();
    let mut roots = view.roots.rebase_survivors(view.checkpoint());
    let workspace = table
        .inner
        .service
        .handoff_workspace
        .borrow(table.inner.service.config.write.index_workspace_bytes)
        .await
        .unwrap();
    crate::write::indexing::resolve_base(
        &table.inner,
        crate::index::snapshot::BaseInput::Rebased,
        view.directories.clone().unwrap(),
        &mut roots,
        std::sync::Arc::new(workspace),
        std::time::Instant::now() + std::time::Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert_eq!(
        source
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(Vec::len)
            .sum::<usize>(),
        55
    );
    drop(view);
    drop(roots);

    table.close().await.unwrap();
    service.wal.close().await.unwrap();
}
