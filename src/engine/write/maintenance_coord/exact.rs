//! Local exact-PK directory installation, recovery, and close cleanup.
use std::mem;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;
use tokio::task;
use tokio::time::Instant;

use super::checkpoint_state::RemoteBounds;
use super::table_core::{Table, failed};
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::directory::bbtree::{BbtreeDirectory, local, persist, recover};
use crate::domain::error::EngineError;
use crate::object_store::{self, ObjectBytes, ReadTarget, control};
use crate::resources::{Claim, Lease};
use crate::storage::analytics::{ObjectRef, references};
use crate::visibility::ReadView;

/// Durable local bookkeeping runs outside the publication lock.
pub(super) async fn install_local(table: &Arc<Table>, view: &ReadView) -> Result<(), EngineError> {
    match view.directories() {
        Some(snapshot) => install_snapshot(table, snapshot).await,
        None => Ok(()),
    }
}

pub(super) async fn install_snapshot(
    table: &Arc<Table>,
    snapshot: &crate::directory::DirectorySnapshot,
) -> Result<(), EngineError> {
    let Some(directory) = snapshot.exact.as_ref() else {
        return Ok(());
    };
    let install = crate::directory::checkpoint::installation(directory.as_ref())?;
    let install_started = std::time::Instant::now();
    let permit = table
        .service
        .exact_work
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| EngineError::Closed)?;
    let outcome = task::spawn_blocking(move || {
        let _permit = permit;
        install()
    })
    .await
    .map_err(checkpoint::worker_error)?;
    table
        .checkpoint_timings
        .record_exact_install(install_started.elapsed());
    outcome
}

struct RemoteSource<'a, S> {
    objects: &'a S,
    bounds: RemoteBounds,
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
impl<S: crate::catalog::MetadataObjects> recover::Source for RemoteSource<'_, S> {
    fn read(&self, object: Arc<ObjectRef>) -> BoxFuture<'_, Result<Bytes, EngineError>> {
        Box::pin(async move {
            let identity = references::identity(&object)?;
            checkpoint::bound("PK recovery object", identity.length, self.limit as u64)?;
            let value = control::read(
                self.objects,
                ReadTarget::Pinned(identity.clone()),
                self.limit,
                &self.bounds.control,
                self.deadline,
            )
            .await?;
            let lease = self.lease.clone();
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
        objects,
        bounds,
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
            decoded: object_bytes.saturating_mul(3),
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
}
