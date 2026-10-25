//! Controlled read inputs exercise the production Q consumer, not a remote reader.
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;

use super::tests::{batch, config, until};
use super::*;
use crate::api::{EngineError, QueryableTracker, ServiceLifecycle, Writer};
use crate::common::config::KivoConfig;
use crate::index::base::*;
use crate::storage::analytics::page::FileKey;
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
    let service = WriteService::new_with_ids(
        store,
        c,
        Arc::new(operation_id::TimeOrderedIds::new().unwrap()),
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
            object(ObjectKind::Integrity),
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
        p.runs.covered = 1;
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
    assert_eq!(
        current.roots().base_overlay()[&file_key].pages[&0].cardinality(),
        1
    );
    assert!(
        current.roots().base_overlay()[&file_key].pages[&0]
            .contains(0)
            .unwrap()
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
    assert_eq!(
        current.roots().base_overlay()[&file_key].pages[&0].cardinality(),
        1
    );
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
        lease: lease.clone(),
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

/// Measures the production Q owner with a controlled numeric-to-physical-key
/// adapter. This is not a Query or remote-reader benchmark.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in F3 Q cost experiment"]
async fn f3_q_cost() {
    use crate::storage::analytics::tree::profile;
    use crate::storage::analytics::tree::scheduler::Scheduler;
    /// Batched lookup through the production scheduler over the fixed base.
    struct NumericSource {
        tree: crate::storage::analytics::tree::Tree,
        scheduler: Arc<Scheduler>,
    }
    impl PkSnapshot for NumericSource {
        fn lookup_batch(
            &self,
            request: PkRequest,
        ) -> futures_util::future::BoxFuture<'_, Result<PkResults, EngineError>> {
            Box::pin(async move {
                let mut keys = request
                    .keys
                    .iter()
                    .map(|key| {
                        let bytes = key.as_bytes();
                        let n = u64::from_be_bytes(bytes[bytes.len() - 8..].try_into().unwrap())
                            ^ (1 << 63);
                        profile::key(n, 16)
                    })
                    .collect::<Vec<_>>();
                keys.sort();
                let values = self
                    .scheduler
                    .lookup(
                        &self.tree,
                        &keys,
                        request.deadline,
                        &crate::storage::analytics::read::ReadCancellation::default(),
                    )
                    .await
                    .map_err(|e| EngineError::ComponentFailed {
                        component: "F3 lookup",
                        reason: e.to_string(),
                    })?;
                // This experiment inserts absent odd keys. A live result
                // would require a same-manifest FileState, not fake absence.
                assert!(values.iter().all(Option::is_none));
                Ok(request.keys.into_iter().map(|key| (key, None)).collect())
            })
        }
    }
    let rows = std::env::var("F3_ROWS")
        .unwrap_or_else(|_| "10000000".into())
        .parse::<u64>()
        .unwrap();
    let (tree, pages) = profile::fixture(
        rows,
        16,
        1,
        crate::common::config::AnalyticsFormatLimits::correctness_profile(),
    );
    for delta in [1, 1000, 32000] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config(&dir);
        c.dynamic.max_input_bytes = 8 << 20;
        c.dynamic.max_output_bytes = 8 << 20;
        c.write.index_workspace_bytes = 2 << 30;
        c.write.maintenance_bytes = 8 << 30;
        c.write.index_retained_bytes = 16 << 30;
        c.write.index_retained_global_bytes = 32 << 30;
        c.write.index_handoff_bytes = 17 << 30;
        c.write.index_handoff_pool_bytes = 64 << 30;
        let (service, table, _) = fixture(&c).await;
        let first = table.put(batch(vec![0])).await.unwrap();
        table.await_queryable(first.revision()).await.unwrap();
        // A controlled fixed C=1 capture. This does not publish a checkpoint.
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
            p.runs.covered = 1;
            p.index.view = Arc::new(view);
        }
        pages.reset(48 << 20, true);
        *table.inner.pk_source.lock().unwrap() = Arc::new(NumericSource {
            tree: tree.clone(),
            scheduler: Scheduler::new(
                Arc::new(crate::resources::Ledger::default()),
                crate::common::config::TreeBuildConfig::default(),
                pages.clone(),
                profile::reference_bound(),
            )
            .unwrap(),
        });
        let ids = (0..delta)
            .map(|i| (((i * 104729 + 71) % rows) * 2 + 1) as i64)
            .collect();
        let input = batch(ids);
        let begin = std::time::Instant::now();
        let result = table.put(input).await.unwrap();
        let returned = std::time::Instant::now();
        table.await_queryable(result.revision()).await.unwrap();
        let return_to_observation_us = returned.elapsed().as_micros();
        let view = table.read_view().unwrap();
        let raw = view
            .tail()
            .records()
            .find(|raw| raw.record.revision == result.revision().revision)
            .unwrap();
        let ingestion_to_observation_us = raw.ingested_at.elapsed().as_micros();
        let upper_us = begin.elapsed().as_micros();
        let (gets, bytes) = pages.report();
        println!(
            "F3_Q rows={rows} delta={delta} put_return_to_observation_us={return_to_observation_us} put_to_observation_us={upper_us} ingestion_to_observation_us={ingestion_to_observation_us} gets={gets} bytes={bytes} c={} q={} i={}",
            table.read_view().unwrap().checkpoint(),
            table.read_view().unwrap().queryable(),
            table.progress().unwrap().ingested().revision
        );
        table.close().await.unwrap();
        service.wal.close().await.unwrap();
    }
}
