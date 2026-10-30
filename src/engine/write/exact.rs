//! Coalesced cross-history requests reuse the checkpoint maintenance owner.
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::mem;
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;
use tokio::task;
use tokio::time::Instant;

use super::publication::{self, Remote};
use super::{ReadView, Table, WriteService, WriteTable};
use crate::api::{EngineError, LogIdentity};
use crate::catalog::persistence;
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::object_store::{self, ObjectBytes, ReadTarget};
use crate::resources::{Claim, Lease};
use crate::storage::analytics::exact::{BbtreeDirectory, local, persist, recover};
use crate::storage::analytics::{ObjectRef, references};

#[derive(Default)]
struct State {
    tables: HashMap<LogIdentity, Weak<Table>>,
    requested: HashSet<LogIdentity>,
}
#[derive(Default)]
pub(super) struct Coordinator(Mutex<State>);
impl Coordinator {
    pub fn register(&self, table: &Arc<Table>) -> Result<(), EngineError> {
        let mut state = self.0.lock().map_err(|_| super::failed())?;
        state.tables.retain(|_, table| table.strong_count() != 0);
        state
            .tables
            .insert(table.definition.identity().clone(), Arc::downgrade(table));
        Ok(())
    }

    pub fn requested(&self, identity: &LogIdentity) -> Result<bool, EngineError> {
        Ok(self
            .0
            .lock()
            .map_err(|_| super::failed())?
            .requested
            .contains(identity))
    }

    pub fn request(&self, identity: &LogIdentity) -> Result<(), EngineError> {
        let table = {
            let mut state = self.0.lock().map_err(|_| super::failed())?;
            let table = state
                .tables
                .get(identity)
                .and_then(Weak::upgrade)
                .ok_or(EngineError::Closed)?;
            state.requested.insert(identity.clone());
            table
        };
        WriteTable { inner: table }.request_maintenance()?;
        Ok(())
    }

    pub fn installed(&self, view: &ReadView) -> Result<(), EngineError> {
        let rewritten = view
            .directories()
            .and_then(|snapshot| snapshot.exact.as_ref())
            .and_then(|directory| {
                (directory.as_ref() as &dyn Any).downcast_ref::<BbtreeDirectory>()
            })
            .is_some_and(|directory| directory.layer_counts() == (0, 0));
        if rewritten {
            self.0
                .lock()
                .map_err(|_| super::failed())?
                .requested
                .remove(view.identity());
        }
        Ok(())
    }
}
impl WriteTable {
    pub(crate) fn index_metadata_requested(&self, view: &ReadView) -> Result<bool, EngineError> {
        if self.exact_rewrite_requested()? {
            return Ok(true);
        }
        view.directories()
            .and_then(|snapshot| snapshot.files.as_ref())
            .map_or(Ok(false), |files| {
                files.has_uncovered_files().map_err(checkpoint::corrupt)
            })
    }

    pub(crate) fn exact_rewrite_requested(&self) -> Result<bool, EngineError> {
        self.inner
            .service
            .exact_maintenance
            .requested(self.identity())
    }

    pub(crate) fn request_exact_rewrite(&self, identity: &LogIdentity) -> Result<(), EngineError> {
        self.inner.service.exact_maintenance.request(identity)
    }
}

/// Durable local bookkeeping runs outside the publication lock.
pub(super) async fn install_local(table: &Arc<Table>, view: &ReadView) -> Result<(), EngineError> {
    let Some(directory) = view
        .directories()
        .and_then(|snapshot| snapshot.exact.as_ref())
    else {
        return Ok(());
    };
    let directory = (directory.as_ref() as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .ok_or_else(|| checkpoint::corrupt("installed exact backend"))?
        .clone();
    let permit = table
        .service
        .exact_work
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| EngineError::Closed)?;
    task::spawn_blocking(move || {
        let _permit = permit;
        directory.install_local()
    })
    .await
    .map_err(checkpoint::worker_error)?
}

struct RemoteSource {
    remote: Arc<Remote>,
    deadline: Instant,
    limit: usize,
    lease: Arc<Lease>,
    work: Arc<Semaphore>,
}
struct RecoveryBytes {
    bytes: ObjectBytes,
    _lease: Arc<Lease>,
}
impl AsRef<[u8]> for RecoveryBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}
impl recover::Source for RemoteSource {
    fn read(&self, object: Arc<ObjectRef>) -> BoxFuture<'_, Result<Bytes, EngineError>> {
        Box::pin(async move {
            let identity = references::identity(&object)?;
            checkpoint::bound("PK recovery object", identity.length, self.limit as u64)?;
            let value = persistence::read(
                self.remote.as_ref(),
                ReadTarget::Pinned(identity.clone()),
                self.limit,
                &self.remote.limits,
                self.deadline,
            )
            .await
            .map_err(publication::remote_error)?;
            let lease = self.lease.clone();
            let permit = self
                .work
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| EngineError::Closed)?;
            task::spawn_blocking(move || {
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
            })
            .await
            .map_err(checkpoint::worker_error)?
        })
    }
}

pub(super) async fn recover(
    table: &Arc<Table>,
    remote: Arc<Remote>,
    value: &serde_json::Value,
    generation: u64,
    checkpoint: u64,
    deadline: Instant,
) -> Result<BbtreeDirectory, EngineError> {
    let remote_pk: persist::Remote =
        serde_json::from_value(value.clone()).map_err(checkpoint::corrupt)?;
    let object_bytes = table.service.config.objects.max_object_bytes as u64;
    // One encoded body, decoded IPC workspace, and one local write/copy buffer.
    // Recovery reads whole immutable shards, independently of flush batch size.
    let budget = object_bytes.saturating_mul(4);
    let lease = Arc::new(table.service.resources.reserve(
        &mut table.service.resources.lock(),
        vec![Claim::global(
            "PK recovery workspace",
            budget,
            table.service.config.write.maintenance_bytes,
        )],
        "PK recovery",
    )?);
    let source = RemoteSource {
        remote,
        deadline,
        limit: object_bytes as usize,
        lease,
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
        caps: ArtifactCaps {
            encoded: object_bytes,
            decoded: object_bytes.saturating_mul(2),
        },
        work: table.service.exact_work.clone(),
    }
    .load(&source)
    .await?;
    if Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "PK recovery",
        });
    }
    let installed = directory.clone();
    let permit = table
        .service
        .exact_work
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| EngineError::Closed)?;
    task::spawn_blocking(move || {
        let _permit = permit;
        installed.install_local()
    })
    .await
    .map_err(checkpoint::worker_error)??;
    Ok(directory)
}

/// Close releases the table's ownership. Pinned readers keep their immutable maps.
pub(super) async fn close(table: &Arc<Table>) -> Result<(), EngineError> {
    let view = table
        .publication
        .lock()
        .map_err(|_| super::failed())?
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
        let mut publication = table.publication.lock().map_err(|_| super::failed())?;
        mem::replace(&mut publication.index.view, Arc::new(replacement))
    };
    task::spawn_blocking(move || {
        drop(old);
        drop(view);
    })
    .await
    .map_err(checkpoint::worker_error)
}

impl WriteService {
    pub(crate) async fn retire_exact(&self, identity: &LogIdentity) -> Result<(), EngineError> {
        let directory = local::directory(Path::new(&self.config.checkpoint.directory), identity);
        let resources = self.exact_resources.clone();
        let permit = self
            .exact_work
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| EngineError::Closed)?;
        task::spawn_blocking(move || {
            let _permit = permit;
            resources.retire_directory(&directory)
        })
        .await
        .map_err(checkpoint::worker_error)?
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::{task, time};

    use crate::api::ServiceLifecycle;
    use crate::catalog::DropOptions;
    use crate::index::base::DirectorySnapshot;
    use crate::storage::analytics::exact::release_tests::Fixture;
    use crate::storage::analytics::exact::{local, release_tests};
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
}
