//! Local exact-PK directory installation, recovery, and close cleanup.
use std::mem;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;
use tokio::task;

use super::checkpoint_state::RemoteBounds;
use super::table_core::Table;
use crate::checkpoint;
use crate::common::config::KivoConfig;
use crate::directory::bbtree::{BbtreeDirectory, local, persist, recover};
use crate::domain::error::EngineError;
use crate::object_store::{self, ObjectBytes, ReadTarget, control};
use crate::resources::{Claim, Ledger, Retained};
use crate::storage::analytics::{ObjectKind, ObjectRef, references};
use crate::write::failed;

/// Physical compaction already owns its worker through the local switch.
async fn local_work<T: Send + 'static>(
    table: &Arc<Table>,
    physical: bool,
    work: impl FnOnce() -> Result<T, EngineError> + Send + 'static,
) -> Result<T, EngineError> {
    let permit = if physical {
        None
    } else {
        Some(
            table
                .service
                .exact_work
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| EngineError::Closed)?,
        )
    };
    let _timer =
        crate::common::metrics::ElapsedMicros::start(&table.checkpoint_timings.exact_install_us);
    task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(checkpoint::worker_error)?
}

pub(super) async fn stage(
    table: &Arc<Table>,
    snapshot: &crate::directory::DirectorySnapshot,
    physical: bool,
) -> Result<Option<Arc<local::Installation>>, EngineError> {
    let Some(directory) = snapshot.exact.clone() else {
        return Ok(None);
    };
    local_work(table, physical, move || {
        Ok(Some(Arc::new(crate::directory::checkpoint::installation(
            directory.as_ref(),
        )?)))
    })
    .await
}

pub(super) async fn install(
    table: &Arc<Table>,
    prepared: Option<Arc<local::Installation>>,
    physical: bool,
) -> Result<(), EngineError> {
    let Some(prepared) = prepared else {
        return Ok(());
    };
    local_work(table, physical, move || prepared.install()).await
}

struct RemoteSource<'a, S> {
    objects: &'a S,
    bounds: RemoteBounds,
    config: &'a KivoConfig,
    ledger: &'a Arc<Ledger>,
    work: Arc<Semaphore>,
}
struct RecoveryBytes {
    bytes: ObjectBytes,
    _lease: Retained,
}
impl AsRef<[u8]> for RecoveryBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}
impl<S: crate::catalog::MetadataObjects> recover::Source for RemoteSource<'_, S> {
    fn reserve(&self, bytes: u64) -> Result<Retained, EngineError> {
        let lease = self.ledger.reserve(
            &mut self.ledger.lock(),
            vec![Claim::global(
                "PK recovery workspace",
                bytes,
                self.config.write.maintenance_bytes,
            )],
            "PK recovery",
        )?;
        Ok(Retained::new(lease))
    }

    fn read(&self, object: Arc<ObjectRef>) -> BoxFuture<'_, Result<Bytes, EngineError>> {
        Box::pin(async move {
            let identity = references::identity(&object)?;
            let limit = match object.kind() {
                ObjectKind::PkShard => self.config.exact_limits().shard,
                ObjectKind::PkIndex | ObjectKind::PkDelta => {
                    self.config.exact_limits().read_ipc.encoded
                }
                _ => return Err(checkpoint::corrupt("PK recovery object kind")),
            };
            if identity.length > limit {
                return Err(EngineError::ResourceExhausted {
                    resource: "PK recovery object",
                });
            }
            let lease = self.reserve(identity.length)?;
            let value = control::read(
                self.objects,
                ReadTarget::Pinned(identity.clone()),
                identity.length as usize,
                &self.bounds.control,
                self.bounds.deadline(),
            )
            .await?;
            let permit = self
                .work
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| EngineError::Closed)?;
            {
                let _permit = permit;
                if value.identity != identity
                    || value.bytes.len() as u64 != identity.length
                    || object_store::digest(value.bytes.as_slice()) != identity.sha256
                {
                    return Err(checkpoint::corrupt("PK recovery object identity"));
                }
                Ok(Bytes::from_owner(RecoveryBytes {
                    bytes: value.bytes,
                    _lease: lease,
                }))
            }
        })
    }
}

pub(super) async fn recover(
    table: &Arc<Table>,
    objects: &impl crate::catalog::MetadataObjects,
    bounds: RemoteBounds,
    value: &serde_json::Value,
    generation: u64,
    checkpoint: u64,
) -> Result<BbtreeDirectory, EngineError> {
    let remote_pk: persist::Remote =
        serde_json::from_value(value.clone()).map_err(checkpoint::corrupt)?;
    let source = RemoteSource {
        objects,
        bounds,
        config: &table.service.config,
        ledger: &table.service.resources,
        work: table.service.exact_work.clone(),
    };
    let directory = recover::Request {
        identity: table.definition.identity().clone(),
        generation,
        checkpoint,
        remote: remote_pk,
        directory: local::directory(
            Path::new(&table.service.config.checkpoint.directory),
            table.definition.identity(),
        ),
        resources: table.service.exact_resources.clone(),
        caps: table.service.config.exact_limits().read_ipc,
        work: table.service.exact_work.clone(),
    }
    .load(&source)
    .await?;
    Ok(directory)
}

/// Close releases the table's ownership. Pinned readers keep their immutable maps.
pub(super) async fn close(table: &Arc<Table>) -> Result<(), EngineError> {
    let view = table
        .publication
        .lock()
        .map_err(|_| failed())?
        .index
        .view
        .clone();
    let mut replacement = (*view).clone();
    if let Some(snapshot) = &view.directories {
        let mut snapshot = (**snapshot).clone();
        snapshot.exact = None;
        replacement.directories = Some(Arc::new(snapshot));
    }
    let old = {
        let mut publication = table.publication.lock().map_err(|_| failed())?;
        mem::replace(&mut publication.index.view, Arc::new(replacement))
    };
    task::spawn_blocking(move || {
        drop(old);
        drop(view);
    })
    .await
    .map_err(checkpoint::worker_error)
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::{task, time};

    use crate::api::ServiceLifecycle;
    use crate::catalog::DropOptions;
    use crate::directory::DirectorySnapshot;
    use crate::directory::bbtree::release_tests::Fixture;
    use crate::directory::bbtree::{local, release_tests};
    use crate::write::analytics_checkpoint_tests::database::Database;
    use crate::write::{analytics_checkpoint_tests, maintenance_tests, publication_tests};

    #[tokio::test]
    async fn close_releases_exact_layers_maps_and_private_files() {
        let temporary = tempfile::tempdir().unwrap();
        let config = publication_tests::configured(&temporary);
        let (service, table, _, _) = analytics_checkpoint_tests::setup(&config).await;
        let path = local::directory(Path::new(&config.checkpoint.directory), table.identity());
        let Fixture {
            directory: exact,
            probe,
        } = release_tests::fixture(
            &path,
            table.identity().clone(),
            service.exact_resources.clone(),
        );
        let mut view = (*table.inner.publication.lock().unwrap().index.view).clone();
        view.directories = Some(Arc::new(DirectorySnapshot {
            identity: table.identity().clone(),
            manifest: None,
            generation: 6,
            checkpoint: 0,
            exact: Some(Arc::new(exact)),
            files: None,
            operations: None,
            revisions: None,
            format: table.inner.history_format.clone().unwrap(),
            lease: None,
        }));
        table.inner.publication.lock().unwrap().index.view = Arc::new(view);
        assert!(table.close().await.unwrap().failures.is_empty());
        probe.assert_released();
        probe.assert_installed_retained();
        // Repeated Close must not delete the retained installed files.
        assert!(table.close().await.unwrap().failures.is_empty());
        probe.assert_installed_retained();
        service.retire_exact(table.identity()).await.unwrap();
        probe.assert_disk_released();
        service.wal.close().await.unwrap();
    }

    #[tokio::test]
    async fn drop_releases_exact_layers_maps_and_local_directory() {
        let temporary = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&temporary);
        config.catalog.drop_retention = Duration::ZERO;
        let database = Database::initialize(
            Arc::new(publication_tests::Memory::default()),
            config.clone(),
            "exact-release".into(),
        )
        .await
        .unwrap();
        let table = maintenance_tests::create(&database, "records").await;
        let service = table.inner.service.clone();
        let path = local::directory(Path::new(&config.checkpoint.directory), table.identity());
        let Fixture {
            directory: exact,
            probe,
        } = release_tests::fixture(
            &path,
            table.identity().clone(),
            service.exact_resources.clone(),
        );
        let mut view = (*table.inner.publication.lock().unwrap().index.view).clone();
        view.directories = Some(Arc::new(DirectorySnapshot {
            identity: table.identity().clone(),
            manifest: None,
            generation: 6,
            checkpoint: 0,
            exact: Some(Arc::new(exact)),
            files: None,
            operations: None,
            revisions: None,
            format: table.inner.history_format.clone().unwrap(),
            lease: None,
        }));
        table.inner.publication.lock().unwrap().index.view = Arc::new(view);
        database
            .catalog()
            .drop_table(
                "records",
                DropOptions {
                    operation_id: "drop-records".into(),
                    if_exists: false,
                },
            )
            .await
            .unwrap();
        // The directory removal is a completion condition, not a timed delay.
        time::timeout(Duration::from_secs(10), async {
            while path.exists() {
                task::yield_now().await;
            }
        })
        .await
        .expect("retirement must finish exact cleanup");
        probe.assert_released();
        probe.assert_disk_released();
        assert!(!path.exists());
        assert!(table.retirement_ready());
        database.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn m9_exact_recovery_cold_legacy_body() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Semaphore;

        use super::{BbtreeDirectory, RemoteBounds, RemoteSource, persist, recover};
        use crate::common::identity::{MutationStamp, TableHistory};
        use crate::directory::bbtree::ExactResources;
        use crate::directory::{ExactDirectory, ExactLocation, ExactMutation, Generation};
        use crate::format::page::FileKey;
        use crate::format::{ObjectKind, ObjectRef};
        use crate::index::EncodedKey;
        use crate::object_store::control::ControlBounds;
        use crate::object_store::{self, ObjectKey, ReadTarget, S3Credentials, S3Store};
        use crate::resources::Ledger;

        let dir = tempfile::tempdir().unwrap();
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = publication_tests::configured(&dir);
        config.resources.memory_limit = Some(512 << 20);
        config.objects.max_object_bytes = 256 << 20;
        config.objects.io_bytes = 256 << 20;
        config.objects.timeout = Duration::from_secs(30);
        config.s3.endpoint = format!("http://{}", server.local_addr().unwrap());
        config.s3.force_path_style = true;
        config.s3.region = "us-east-1".into();
        config.resolve_resources().unwrap();
        config.validate().unwrap();
        let store = S3Store::new(
            &config.s3,
            config.objects.clone(),
            Some(S3Credentials {
                access_key: "local".into(),
                secret_key: "local".into(),
                token: None,
            }),
        )
        .unwrap();
        let identity = TableHistory {
            table_id: "legacy".into(),
            history_id: "h".into(),
        };
        // Construct the single legacy object with its original admission limit.
        let resources = ExactResources::with_limit(config.exact.clone(), 128 << 20).unwrap();
        let mutations: Vec<_> = (0..1452_u64)
            .map(|ordinal| {
                let mut bytes = vec![1; 65_536];
                bytes[1..9].copy_from_slice(&ordinal.to_be_bytes());
                ExactMutation {
                    key: EncodedKey::from_record(&bytes).unwrap(),
                    value: Some(ExactLocation {
                        stamp: MutationStamp {
                            csn: 1,
                            mutation_ordinal: ordinal,
                        },
                        file: FileKey::new(vec![1], "file-1".into()).unwrap(),
                        ordinal,
                    }),
                }
            })
            .collect();
        let mut base = BbtreeDirectory::from_entries(
            identity.clone(),
            Generation(1),
            dir.path().join("source"),
            resources.clone(),
            &mutations,
        )
        .unwrap();
        let expected = mutations.last().unwrap().clone();
        drop(mutations);
        let ledger = Arc::new(Ledger::default());
        let (send, recv) =
            tokio::sync::oneshot::channel::<(Vec<u8>, crate::directory::bbtree::MappedShard)>();
        let observed = ledger.clone();
        let server = tokio::spawn(async move {
            async fn reply(listener: &TcpListener, data: &[u8], ledger: &Ledger) {
                let (mut connection, _) = listener.accept().await.unwrap();
                let mut line = Vec::new();
                while !line.ends_with(b"\r\n\r\n") {
                    line.push(connection.read_u8().await.unwrap());
                    assert!(line.len() <= 65536);
                }
                if data.len() > 1 {
                    assert_eq!(ledger.used("PK recovery workspace"), data.len() as u64);
                    assert!(
                        String::from_utf8(line)
                            .unwrap()
                            .to_lowercase()
                            .contains("if-match:")
                    );
                }
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"fixture\"\r\nLast-Modified: Sat, 07 Nov 2026 00:00:00 GMT\r\nConnection: close\r\n\r\n",
                    data.len()
                );
                connection.write_all(header.as_bytes()).await.unwrap();
                for chunk in data.chunks(80 << 10) {
                    connection.write_all(chunk).await.unwrap();
                }
            }
            // Obtain the adapter's own condition token before serving pinned GETs.
            reply(&server, b"x", &observed).await;
            let (index, shard) = recv.await.unwrap();
            reply(&server, &index, &observed).await;
            reply(&server, shard.as_ref(), &observed).await;
            // A lower cap only affects downloads. Both reopens read the index.
            reply(&server, &index, &observed).await;
            reply(&server, &index, &observed).await;
        });
        let token = store
            .read(ReadTarget::Latest(ObjectKey::new("test").unwrap()), 1)
            .await
            .unwrap()
            .identity
            .version;
        let reference = |name: &str, kind, data: &[u8]| {
            Arc::new(
                ObjectRef::new(
                    format!("rust-analytics-1/checkpoint/test/{name}"),
                    token.0.clone(),
                    data.len() as u64,
                    object_store::digest(data),
                    kind,
                )
                .unwrap(),
            )
        };
        let shard = base.shard_mapping(0);
        let length = shard.len();
        assert!((95_000_000..97_000_000).contains(&length));
        base.bind_shards(vec![reference(
            "pk-shard-0",
            ObjectKind::PkShard,
            shard.as_ref(),
        )])
        .unwrap();
        let caps = config.exact_limits().read_ipc;
        let index = base
            .snapshot_bytes(1, config.exact_limits().write_ipc)
            .unwrap();
        let remote = persist::Remote {
            snapshot: Some(reference("pk-index", ObjectKind::PkIndex, &index)),
            snapshot_generation: 1,
            ..Default::default()
        };
        assert!(send.send((index, shard)).is_ok());
        drop(base);
        let bounds = RemoteBounds {
            control: ControlBounds {
                attempts: 1,
                io_timeout: config.objects.timeout,
            },
            operation_timeout: Duration::from_secs(60),
        };
        let work = Arc::new(Semaphore::new(1));
        let source = RemoteSource {
            objects: &store,
            bounds,
            config: &config,
            ledger: &ledger,
            work: work.clone(),
        };
        let request = |name: &str| recover::Request {
            identity: identity.clone(),
            generation: 1,
            checkpoint: 1,
            remote: remote.clone(),
            directory: dir.path().join(name),
            resources: resources.clone(),
            caps,
            work: work.clone(),
        };
        let restored = request("cold").load(&source).await.unwrap();
        restored.install_local().unwrap();
        let (capacity, chunk) = store.read_peaks();
        eprintln!(
            "legacy bytes={length} body_capacity={capacity} max_chunk={chunk} body_plus_chunk={} M={}",
            capacity + chunk,
            config.write.maintenance_bytes
        );
        assert_eq!(capacity, length);
        assert!(capacity + chunk <= config.write.maintenance_bytes as usize);
        assert_eq!(ledger.used("PK recovery workspace"), 0);
        assert_eq!(
            restored.lookup_batch(&[expected.key], 1 << 20).unwrap(),
            vec![expected.value]
        );
        drop(restored);
        let mut lowered = config.clone();
        lowered.objects.max_object_bytes = 64 << 20;
        let source = RemoteSource {
            config: &lowered,
            ..source
        };
        let local = request("cold").load(&source).await.unwrap();
        drop(local);
        assert!(matches!(
            request("absent").load(&source).await,
            Err(super::EngineError::ResourceExhausted {
                resource: "PK recovery object"
            })
        ));
        assert_eq!(ledger.used("PK recovery workspace"), 0);
        server.await.unwrap();
        store.close().await;
    }
    #[tokio::test]
    async fn m9_exact_recovery_admission_and_body_lifetime() {
        use tokio::sync::Semaphore;

        use super::recover::Source;
        use super::{EngineError, RemoteBounds, RemoteSource, references};
        use crate::format::{ObjectKind, ObjectRef};
        use crate::object_store::control::ControlBounds;
        use crate::object_store::{self, Object, ObjectBytes};
        use crate::resources::Ledger;

        let dir = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&dir);
        config.write.maintenance_bytes = 128 << 20;
        config.objects.max_object_bytes = 64 << 20;
        let objects = publication_tests::Memory::default();
        let ledger = Arc::new(Ledger::default());
        let bounds = RemoteBounds {
            control: ControlBounds {
                attempts: 1,
                io_timeout: config.objects.timeout,
            },
            operation_timeout: Duration::from_secs(60),
        };
        let work = Arc::new(Semaphore::new(0));
        let source = RemoteSource {
            objects: &objects,
            bounds,
            config: &config,
            ledger: &ledger,
            work: work.clone(),
        };
        let data = b"shard";
        let length = data.len() as u64;
        let reference = |name: &str, kind, length| {
            Arc::new(
                ObjectRef::new(
                    format!("rust-analytics-1/checkpoint/test/{name}"),
                    "v1".into(),
                    length,
                    object_store::digest(data),
                    kind,
                )
                .unwrap(),
            )
        };
        for (name, kind, limit) in [
            ("pk-index", ObjectKind::PkIndex, 64 << 20),
            ("pk-delta-2", ObjectKind::PkDelta, 64 << 20),
            ("pk-shard-0", ObjectKind::PkShard, 64 << 20),
        ] {
            assert!(matches!(
                source.read(reference(name, kind, limit + 1)).await,
                Err(EngineError::ResourceExhausted {
                    resource: "PK recovery object"
                })
            ));
        }
        let shard = reference("pk-shard-0", ObjectKind::PkShard, length);
        let blocker = source.reserve(config.write.maintenance_bytes).unwrap();
        assert!(matches!(
            source.read(shard.clone()).await,
            Err(EngineError::ReservationRejected(_))
        ));
        assert!(objects.reads.lock().unwrap().is_empty());
        drop(blocker);
        let identity = references::identity(&shard).unwrap();
        let put = |bytes: &[u8]| {
            objects.objects.lock().unwrap().insert(
                identity.key.clone(),
                Object {
                    identity: identity.clone(),
                    bytes: ObjectBytes::new(bytes.to_vec(), data.len()).unwrap(),
                },
            );
        };
        put(data);
        let used = || ledger.used("PK recovery workspace");
        let mut read = source.read(shard.clone());
        assert!(futures_util::poll!(&mut read).is_pending());
        assert_eq!(used(), length);
        drop(read);
        assert_eq!(used(), 0);
        work.add_permits(1);
        let body = source.read(shard.clone()).await.unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let job = task::spawn_blocking(move || {
            receive.recv().unwrap();
            assert_eq!(body.as_ref(), data);
        });
        assert_eq!(used(), length);
        send.send(()).unwrap();
        job.await.unwrap();
        assert_eq!(used(), 0);
        put(b"wrong");
        assert!(matches!(
            source.read(shard).await,
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(used(), 0);

        // Simulate a legacy delta and the pre-decode reservation on its page.
        let encoded = 40 << 20;
        let limits = config.exact_limits();
        assert!(encoded > limits.write_ipc.encoded && encoded <= limits.read_ipc.encoded);
        assert_eq!(limits.read_ipc.decoded, 128 << 20);
        let delta = reference("pk-delta-2", ObjectKind::PkDelta, encoded);
        let held = source.reserve(config.write.maintenance_bytes).unwrap();
        assert!(matches!(
            source.read(delta).await,
            Err(EngineError::ReservationRejected(_))
        ));
        drop(held);
        let body = source.reserve(encoded).unwrap();
        let page = source.reserve(60 << 20).unwrap();
        assert_eq!(used(), 100 << 20);
        drop(page);
        assert!(matches!(
            source.reserve((88 << 20) + 1),
            Err(EngineError::ReservationRejected(_))
        ));
        drop(body);
        assert_eq!(used(), 0);
    }
}
