//! Explicit analytics adapters for the existing database protocol tests.
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;

use super::compaction_exact::RemoteRoots;
use super::reader::Reader;
use crate::RuntimeObjects;
use crate::catalog::{CatalogError, MetadataObjects};
use crate::common::config::KivoConfig;
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::storage::analytics::HistoryFormat;
use crate::storage::analytics::file_write::DataObjects;
use crate::write::WriteTable;
use crate::write::recovery::{RecoveryRequest, RecoveryRoots, RecoverySource};

struct Recovery<S>(RuntimeObjects<S>);
impl<S: MetadataObjects + 'static> RecoverySource for Recovery<S> {
    fn load(&self, request: RecoveryRequest) -> BoxFuture<'_, Result<RecoveryRoots, EngineError>> {
        Box::pin(async move {
            let reader = Arc::new(Reader {
                objects: self.0.write.clone(),
                definition: request.schema.clone(),
                format: Arc::new(
                    HistoryFormat::from_definition(&request.schema)
                        .unwrap()
                        .unwrap(),
                ),
                fail: AtomicBool::new(false),
                reads: Mutex::new(Vec::new()),
                pk_reads: AtomicUsize::new(0),
            });
            let index = Arc::new(Reader {
                objects: self.0.index.clone(),
                definition: reader.definition.clone(),
                format: reader.format.clone(),
                fail: AtomicBool::new(false),
                reads: Mutex::new(Vec::new()),
                pk_reads: AtomicUsize::new(0),
            });
            let mut roots = RemoteRoots(reader).load(request).await?;
            roots.primary = index;
            Ok(roots)
        })
    }
}

pub(in crate::write) struct Database<S: MetadataObjects> {
    database: crate::database::Database<S>,
}
impl<S: MetadataObjects> Clone for Database<S> {
    fn clone(&self) -> Self {
        Self {
            database: self.database.clone(),
        }
    }
}
impl<S: MetadataObjects> Deref for Database<S> {
    type Target = crate::database::Database<S>;

    fn deref(&self) -> &Self::Target {
        &self.database
    }
}
impl<S: MetadataObjects + DataObjects + 'static> Database<S> {
    pub async fn initialize(
        objects: Arc<S>,
        config: KivoConfig,
        id: String,
    ) -> Result<Self, CatalogError> {
        let clients = RuntimeObjects::new(objects).map_err(CatalogError::Object)?;
        let database = crate::database::Database::initialize_with_analytics_recovery(
            clients.clone(),
            config,
            id,
            Arc::new(Recovery(clients)),
        )
        .await?;
        Ok(Self { database })
    }

    pub async fn open(
        objects: Arc<S>,
        config: KivoConfig,
        id: String,
    ) -> Result<Self, CatalogError> {
        let clients = RuntimeObjects::new(objects).map_err(CatalogError::Object)?;
        let database = crate::database::Database::open_with_analytics_recovery(
            clients.clone(),
            config,
            id,
            Arc::new(Recovery(clients)),
        )
        .await?;
        Ok(Self { database })
    }

    pub fn writer(&self, identity: &TableHistory) -> Result<WriteTable, EngineError> {
        let table = self.database.writer(identity)?;
        let available = table
            .inner
            .checkpoint
            .lock()
            .unwrap()
            .compaction_backend()
            .is_ok();
        if !available {
            let clients = self.database.object_clients();
            let reader = |objects: Arc<S>| {
                Arc::new(Reader {
                    objects,
                    definition: table.inner.definition.clone(),
                    format: table.inner.history_format.clone().unwrap(),
                    fail: AtomicBool::new(false),
                    reads: Mutex::new(Vec::new()),
                    pk_reads: AtomicUsize::new(0),
                })
            };
            let checkpoint = reader(clients.checkpoint.clone());
            let index = reader(clients.index.clone());
            table.bind_analytics_checkpoint(
                clients,
                checkpoint.clone(),
                checkpoint,
                index.clone(),
                index,
                reader(clients.write.clone()),
            )?;
        }
        Ok(table)
    }
}

#[cfg(test)]
mod routing_tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::api::{IndexTracker, OperationState, OperationTracker, Put, Writer};
    use crate::catalog::{CreateOptions, TableSpec};
    use crate::object_store::{
        Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget, VerifiedBytes,
        WriteCondition,
    };
    use crate::write::publication_tests::{self, Memory};

    struct PausedOperation {
        source: Arc<dyn crate::index::base::OperationSource>,
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
        finished: tokio::sync::Semaphore,
    }
    impl crate::index::base::OperationSource for PausedOperation {
        fn lookup(
            &self,
            request: crate::index::base::OperationRequest,
        ) -> BoxFuture<'_, Result<Option<crate::storage::analytics::RevisionRecord>, EngineError>>
        {
            Box::pin(async move {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                let result = self.source.lookup(request).await;
                self.finished.add_permits(1);
                result
            })
        }
    }

    async fn cancelled_lookup_retains_its_budget(
        table: &WriteTable,
        operation: crate::common::identity::OperationId,
    ) {
        let source = table
            .inner
            .operation_source
            .lock()
            .unwrap()
            .clone()
            .unwrap();
        let paused = Arc::new(PausedOperation {
            source: source.clone(),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            finished: tokio::sync::Semaphore::new(0),
        });
        *table.inner.operation_source.lock().unwrap() = Some(paused.clone());
        let owner = table.clone();
        let observer = tokio::spawn(async move { owner.resolve_operation(operation).await });
        paused.entered.acquire().await.unwrap().forget();
        let retained = table.inner.service.resources.used("result lookup");
        assert!(retained > 0);
        observer.abort();
        assert!(observer.await.unwrap_err().is_cancelled());
        assert_eq!(
            table.inner.service.resources.used("result lookup"),
            retained
        );
        paused.release.add_permits(1);
        paused.finished.acquire().await.unwrap().forget();
        assert_eq!(table.inner.service.resources.used("result lookup"), 0);
        *table.inner.operation_source.lock().unwrap() = Some(source);
    }

    struct Routed {
        store: Arc<Memory>,
        role: usize,
        siblings: Arc<AtomicUsize>,
        calls: Arc<[AtomicUsize; 5]>,
    }
    impl Routed {
        fn check(&self) {
            let thread = std::thread::current();
            let expected = [
                "kivodb-write",
                "kivodb-index",
                "kivodb-checkpoint",
                "kivodb-maintenance",
                "kivodb-read",
            ][self.role];
            assert_eq!(
                thread.name(),
                Some(expected),
                "object client used on the wrong executor"
            );
            self.calls[self.role].fetch_add(1, Ordering::Relaxed);
        }
    }
    impl MetadataObjects for Routed {
        fn sibling(self: &Arc<Self>) -> Result<Arc<Self>, ObjectError> {
            let role = self.siblings.fetch_add(1, Ordering::Relaxed) + 1;
            assert!(role < 5, "clients must be allocated once per database");
            Ok(Arc::new(Self {
                store: self.store.clone(),
                role,
                siblings: self.siblings.clone(),
                calls: self.calls.clone(),
            }))
        }

        async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
            self.check();
            self.store.read(target, limit).await
        }

        async fn put(
            &self,
            key: ObjectKey,
            bytes: ObjectBytes,
            condition: WriteCondition,
        ) -> Result<ObjectIdentity, ObjectError> {
            self.check();
            self.store.put(key, bytes, condition).await
        }

        async fn close(&self) {
            self.check();
        }
    }
    impl DataObjects for Routed {
        async fn put_data(
            &self,
            key: ObjectKey,
            bytes: VerifiedBytes,
        ) -> Result<ObjectIdentity, ObjectError> {
            self.check();
            self.store.put_data(key, bytes).await
        }

        async fn verify_data(
            &self,
            key: ObjectKey,
            length: u64,
            sha256: [u8; 32],
        ) -> Result<ObjectIdentity, ObjectError> {
            self.check();
            self.store.verify_data(key, length, sha256).await
        }

        fn version_bytes(&self) -> usize {
            self.store.version_bytes()
        }
    }

    #[tokio::test]
    async fn database_reuses_clients_and_routes_catalog_index_and_checkpoint_io() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&dir);
        config.compaction.enabled = true;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let calls = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
        let objects = Arc::new(Routed {
            store: Arc::new(Memory::default()),
            role: 0,
            siblings: Arc::new(AtomicUsize::new(0)),
            calls: calls.clone(),
        });
        let db = Database::initialize(objects.clone(), config, "routing".into())
            .await
            .unwrap();
        for name in ["first", "second"] {
            let spec: TableSpec = serde_json::from_value(serde_json::json!({"name":name,"columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"})).unwrap();
            let receipt = db
                .catalog()
                .create_table(
                    spec,
                    CreateOptions {
                        operation_id: name.into(),
                        if_not_exists: false,
                    },
                )
                .await
                .unwrap();
            let table = db.writer(&receipt.identity).unwrap();
            for values in [vec![1, 2, 3], vec![2, 3]] {
                let put = table
                    .put(Put {
                        records: crate::write::tests::batch(values).records,
                        timeout: None,
                    })
                    .await
                    .unwrap();
                table.await_indexed(put.commit_point()).await.unwrap();
                table.request_checkpoint().unwrap().wait().await.unwrap();
                table.publish_checkpoint().unwrap().wait().await.unwrap();
                table.discard_local_checkpoint().await.unwrap();
                drop(
                    table
                        .inner
                        .publication
                        .lock()
                        .unwrap()
                        .runs
                        .trim_results(put.original.csn),
                );
                cancelled_lookup_retains_its_budget(&table, put.operation.clone()).await;
                let resolved = table
                    .resolve_operation(put.operation.clone())
                    .await
                    .unwrap();
                assert!(
                    matches!(resolved.state, OperationState::Committed(result) if result.result == put)
                );
            }
            // Force an uncovered file capture so the PK source must read S3.
            let view = table.read_view().unwrap();
            let snapshot = view.directories().unwrap().clone();
            let keys = snapshot
                .exact
                .as_ref()
                .unwrap()
                .scan_prefix(&[], 1 << 20)
                .map(|entry| entry.unwrap().key)
                .collect();
            let source = table.inner.pk_source.lock().unwrap().clone();
            let uncovered = super::super::exact::changed_files(&snapshot, false, false);
            table
                .inner
                .service
                .executors
                .index
                .spawn(async move {
                    let found = source
                        .lookup_batch(crate::index::base::PkRequest {
                            snapshot: uncovered,
                            keys,
                            output_bytes: 1 << 20,
                            deadline: tokio::time::Instant::now()
                                + std::time::Duration::from_secs(30),
                            lease: crate::resources::Retained::new(()),
                        })
                        .await
                        .unwrap();
                    assert!(found.iter().all(|(_, entry)| entry.is_some()));
                })
                .await
                .unwrap();
            let reader = Arc::new(Reader {
                objects: db.object_clients().maintenance.clone(),
                definition: table.inner.definition.clone(),
                format: table.inner.history_format.clone().unwrap(),
                fail: AtomicBool::new(false),
                reads: Mutex::new(Vec::new()),
                pk_reads: AtomicUsize::new(0),
            });
            let files = super::super::fixtures::fixture_files(&reader, snapshot.clone()).await;
            table
                .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                    files: Arc::new(super::super::fixtures::FilesFixture { snapshot, files }),
                    rows: reader,
                })
                .await
                .unwrap();
            let compacted = table.request_compaction().unwrap().wait().await.unwrap();
            assert!(compacted.publication.is_some());
            table.publish_checkpoint().unwrap().wait().await.unwrap();
        }
        db.close().await.unwrap();
        assert_eq!(objects.siblings.load(Ordering::Relaxed), 4);
        for role in 0..4 {
            assert!(
                calls[role].load(Ordering::Relaxed) > 0,
                "missing I/O for role {role}"
            );
        }
        // This test runs no query, so no other component may use the read client.
        assert_eq!(calls[4].load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exact_pk_deletions_hit_read_cache_and_repopulate_on_cold_miss() {
        let dir = tempfile::tempdir().unwrap();
        let objects = Arc::new(Memory::default());
        let mut config = crate::write::publication_tests::configured(&dir);
        config.write.index_workspace_bytes = 128 << 20;
        config.write.maintenance_bytes = 1 << 30;
        use crate::write::indexing::LookupBudget;
        let mut budget = LookupBudget::new(&config, 1 << 20).unwrap();
        assert!(budget.try_add(1 << 20));
        assert!(!budget.try_add(1 << 20));
        config.compaction.enabled = false;
        let db = crate::database::Database::initialize(
            objects.clone(),
            config,
            "exact-selection-cache".into(),
        )
        .await
        .unwrap();
        let spec: TableSpec = serde_json::from_value(serde_json::json!({
            "name": "cached_deletions",
            "columns": {"id": {"type": "int64"}},
            "keys": {"pk": ["id"]},
            "primary_key": "pk"
        }))
        .unwrap();
        let receipt = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "create-cached-deletions".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = db.writer(&receipt.identity).unwrap();
        crate::query::cache_tests::ready(&table.inner.service.queries).await;
        // Checkpoint 1 writes file 1 with keys [1, 2, 3]; checkpoint 2 overwrites
        // key 2 so file 1 gets a persistent SelectionMode::Flat deletion object
        // warmed into ReadCache.
        for values in [vec![1, 2, 3], vec![2]] {
            let put = table
                .put(Put {
                    records: crate::write::tests::batch(values).records,
                    timeout: None,
                })
                .await
                .unwrap();
            table.await_indexed(put.commit_point()).await.unwrap();
            table.request_checkpoint().unwrap().wait().await.unwrap();
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            table.discard_local_checkpoint().await.unwrap();
        }
        let view = table.read_view().unwrap();
        let snapshot = view.directories().unwrap().clone();
        let codec = crate::index::KeyCodec::new(table.inner.definition.limits());
        let key_one = codec
            .bind(
                &table.inner.definition,
                &crate::write::tests::batch(vec![1]).records,
            )
            .unwrap()
            .primary_at(0)
            .unwrap();
        let source = table.inner.pk_source.lock().unwrap().clone();
        let lookup = || {
            let source = source.clone();
            let snapshot = snapshot.clone();
            let key = key_one.clone();
            async move {
                let found = source
                    .lookup_batch(crate::index::base::PkRequest {
                        snapshot,
                        keys: vec![key],
                        output_bytes: 1 << 20,
                        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                        lease: crate::resources::Retained::new(()),
                    })
                    .await
                    .unwrap();
                let location = found[0].1.as_ref().expect("key 1 must exist in base");
                assert!(matches!(
                    location.state.deleted().mode(),
                    crate::storage::analytics::SelectionMode::Flat(_)
                ));
            }
        };

        // Warmed Selection object hits ReadCache with zero remote object reads.
        objects.reads.lock().unwrap().clear();
        lookup().await;
        let warm_reads = objects.reads.lock().unwrap().clone();
        assert!(
            warm_reads.is_empty(),
            "warmed Selection object must hit ReadCache without origin reads: reads={warm_reads:?}, cache={:?}",
            table.inner.service.queries.cache_sample()
        );

        // Cold miss fetches origin once on objects.index and repopulates ReadCache.
        crate::query::cache_tests::clear(&table.inner.service.queries).await;
        objects.reads.lock().unwrap().clear();
        lookup().await;
        assert_eq!(
            objects.reads.lock().unwrap().len(),
            1,
            "cold Selection miss must fetch origin exactly once"
        );
        lookup().await;
        assert_eq!(
            objects.reads.lock().unwrap().len(),
            1,
            "repopulated SelectionPages must serve subsequent lookups with zero origin reads"
        );
        crate::query::cache_tests::clear(&table.inner.service.queries).await;
        objects.reads.lock().unwrap().clear();
        cold_maximum_descriptor(&table, &snapshot).await;
        assert_eq!(objects.reads.lock().unwrap().len(), 1);
        db.close().await.unwrap();
    }

    // Keep the real deletion object, file ID and row domain. Expand the
    // physical bounds and both object references to their format limits.
    async fn cold_maximum_descriptor(
        table: &WriteTable,
        snapshot: &crate::directory::DirectorySnapshot,
    ) {
        use crate::directory::{ExactDirectory, ExactLocation, ExactMutation, Generation};
        use crate::format::{DataFileRef, ObjectRef, SelectionMode, zonemap};
        use crate::index::exact_tests::MemoryExact;
        let mut snap = snapshot.clone();
        let files = snap.files.as_ref().unwrap();
        let roots = files.test_roots();
        let (id, _) = roots
            .iter()
            .find(|(_, r)| matches!(r.mode(), SelectionMode::Flat(_)))
            .unwrap();
        let pos = files.directory.position(id).unwrap();
        let stored = &files.directory.stored(pos.shard).unwrap();
        let mut entry = stored
            .shard
            .entry(&files.layout, pos.row, usize::MAX)
            .unwrap();
        let long = |obj: &ObjectRef| {
            let prefix = "rust-analytics-1/";
            Arc::new(
                ObjectRef::new(
                    format!("{prefix}{}", "x".repeat(4096 - prefix.len())),
                    "v".repeat(4096),
                    obj.length(),
                    *obj.digest(),
                    obj.kind(),
                )
                .unwrap(),
            )
        };
        let f = &entry.file;
        let max = 1 << 20;
        entry.file = Arc::new(
            DataFileRef::new(
                id.clone(),
                long(f.data()),
                f.row_count(),
                *f.schema(),
                1,
                *f.comparator(),
                vec![1; max],
                vec![2; max],
                long(f.metadata()),
                max,
            )
            .unwrap(),
        );
        let file = crate::format::page::FileKey::from_file(&entry.file);
        let shard = zonemap::StoredShard {
            shard: Arc::new(zonemap::Shard::build(&files.layout, &[entry]).unwrap()),
            object: stored.object.clone(),
        };
        snap.files = Some(Arc::new(zonemap::Snapshot {
            index: files.index.clone(),
            deletions: files.deletions.clone(),
            directory: zonemap::Directory::new(vec![shard]).unwrap(),
            layout: files.layout.clone(),
            roots: files.test_roots(),
            retention: files.retention.clone(),
        }));
        let key = crate::index::EncodedKey::from_record(&vec![1; max]).unwrap();
        let stamp = crate::common::identity::MutationStamp {
            csn: 1,
            mutation_ordinal: 0,
        };
        let exact = MemoryExact::empty(snap.identity.clone(), Generation(snap.generation - 1));
        snap.exact = Some(
            exact
                .batch_upsert(
                    Generation(snap.generation),
                    &[ExactMutation {
                        key: key.clone(),
                        value: Some(ExactLocation {
                            stamp,
                            file,
                            ordinal: 0,
                        }),
                    }],
                )
                .unwrap(),
        );
        let source = table.inner.pk_source.lock().unwrap().clone();
        let loan = table
            .inner
            .service
            .handoff_workspace
            .borrow(128 << 20)
            .await
            .unwrap();
        let got = source
            .lookup_batch(crate::index::base::PkRequest {
                snapshot: Arc::new(snap),
                keys: vec![key],
                output_bytes: 128 << 20,
                deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                lease: crate::resources::Retained::new(loan),
            })
            .await
            .unwrap();
        assert_eq!(got[0].1.as_ref().unwrap().file_key.cluster_min().len(), max);
    }
}
