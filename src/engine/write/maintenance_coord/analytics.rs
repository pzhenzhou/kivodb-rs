//! Resource bridges for local analytics builders. These do not activate a format.
use std::path::PathBuf;

use super::*;
use crate::domain::error::EngineError;
use crate::index::exact_source::ExactPkSource;
use crate::index::pk_files::{Binding, PkFiles};
use crate::runtime::RuntimeObjects;
use crate::storage::analytics::file_write::{DataObjects, FileWriter, Registry};

impl WriteTable {
    /// Create a directory builder on the service ledger. Table Close drains it.
    /// `reference` comes from the adapter that will upload the directory packs
    /// (`DataObjects::version_bytes`).
    pub fn tree_scheduler(
        &self,
        source: Arc<dyn crate::storage::analytics::tree::scheduler::PageSource>,
        reference: crate::storage::analytics::ReferenceBound,
    ) -> Result<Arc<crate::storage::analytics::tree::scheduler::Scheduler>, EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        check_available(&self.inner, &gate)?;
        let scheduler = crate::storage::analytics::tree::scheduler::Scheduler::new_shared(
            self.inner.service.resources.clone(),
            self.inner.service.config.analytics_tree.clone(),
            source,
            self.inner.service.directory_workspace.clone(),
            reference,
        )?;
        let mut owners = self
            .inner
            .file_writers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        owners.retain(|owner| Arc::strong_count(owner) != 1 || !owner.releasable());
        if owners.len() >= self.inner.service.config.analytics_write.jobs {
            return Err(EngineError::ResourceExhausted {
                resource: "artifact owners",
            });
        }
        owners.push(scheduler.registry());
        Ok(scheduler)
    }

    /// Construct an owned local writer on this service's resource ledger.
    /// Table Close drains accepted file work. The caller publishes confirmed artifacts separately.
    pub fn file_writer<S: crate::storage::analytics::file_write::DataObjects>(
        &self,
        objects: Arc<S>,
        directory: std::path::PathBuf,
    ) -> Result<Arc<crate::storage::analytics::file_write::FileWriter<S>>, EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        check_available(&self.inner, &gate)?;
        let writer = crate::storage::analytics::file_write::FileWriter::new(
            objects,
            self.inner.service.resources.clone(),
            self.inner.service.config.analytics_write.clone(),
            directory,
            self.identity().clone(),
        )?;
        let mut owners = self
            .inner
            .file_writers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        owners.retain(|owner| Arc::strong_count(owner) != 1 || !owner.releasable());
        if owners.len() >= self.inner.service.config.analytics_write.jobs {
            return Err(EngineError::ResourceExhausted {
                resource: "file writer owners",
            });
        }
        owners.push(writer.registry());
        Ok(writer)
    }

    /// Reserve a local tree build's node capacity in this history's resource ledger.
    /// This does not accept a Put, allocate a revision or publish an index root.
    pub fn reserve_index_nodes(
        &self,
        limits: &crate::common::config::AnalyticsFormatLimits,
        nodes: u64,
    ) -> Result<crate::storage::analytics::tree::NodeReservation, EngineError> {
        limits.validate().map_err(input::invalid)?;
        let node_bytes = crate::common::config::index_node_charge(limits.directory_page.decoded)
            .map_err(input::invalid)?;
        let bytes = node_bytes
            .checked_mul(nodes)
            .ok_or_else(|| input::invalid("node reservation overflow"))?;
        let mut resources = self.inner.service.resources.lock();
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        check_available(&self.inner, &gate)?;
        let lease = self.inner.service.resources.reserve(
            &mut resources,
            vec![
                crate::resources::Claim::global(
                    "Q retained",
                    bytes,
                    self.inner.service.config.write.index_retained_global_bytes,
                ),
                crate::resources::Claim::history(
                    "Q retained",
                    self.identity(),
                    bytes,
                    self.inner.service.config.write.index_retained_bytes,
                ),
            ],
            "local index build",
        )?;
        Ok(crate::storage::analytics::tree::NodeReservation::new(
            self.identity().clone(),
            node_bytes,
            lease,
        ))
    }
}

impl WriteTable {
    /// Supply analytics checkpoint dependencies explicitly. This does not change
    /// a history's format or provide a production reader. The caller supplies
    /// readers that authenticate immutable captures, including newly built roots.
    /// `ExactPkSource` accepts the exact version pinned in each directory capture;
    /// its deletion reader must use that same capture.
    /// Pages and `deletions` use the checkpoint client. `index_deletions` and
    /// `primary` use the index client. `operations` uses the write client.
    pub fn bind_analytics_checkpoint<
        S: crate::storage::analytics::file_write::DataObjects + 'static,
    >(
        &self,
        objects: &RuntimeObjects<S>,
        pages: Arc<dyn crate::storage::analytics::tree::scheduler::PageSource>,
        deletions: Arc<dyn crate::index::base::DeletionSource>,
        index_deletions: Arc<dyn crate::index::base::DeletionSource>,
        primary: Arc<dyn crate::index::base::PkSnapshot>,
        operations: Arc<dyn crate::index::base::OperationSource>,
    ) -> Result<(), EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.active {
            check_available(&self.inner, &gate)?;
        } else if gate.closed || gate.dropped || self.inner.service.health.is_failed() {
            return Err(EngineError::Closed);
        }
        if self.inner.history_format.is_none() {
            return Err(EngineError::Unsupported {
                operation: "analytics checkpoint on legacy history",
            });
        }
        if !primary.available()
            || !deletions.available()
            || !index_deletions.available()
            || !operations.available()
        {
            return Err(EngineError::Unsupported {
                operation: "analytics checkpoint readers",
            });
        }
        let mut state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.check_backend_bindable()?;
        let reference =
            crate::storage::analytics::ReferenceBound::new(objects.checkpoint.version_bytes())
                .map_err(input::invalid)?;
        let limits = self
            .inner
            .service
            .config
            .maintenance_limits()
            .map_err(input::invalid)?;
        let warmer = self.inner.service.queries.cache_warmer();
        let compaction_writer = FileWriter::new(
            objects.maintenance.clone(),
            self.inner.service.resources.clone(),
            limits.compaction_writer,
            PathBuf::from(&self.inner.service.config.checkpoint.directory).join("compaction-files"),
            self.identity().clone(),
        )?
        .with_cache_warmer(warmer.clone());
        let pk_registry = Arc::new(Registry::default());
        let pk_files = Arc::new(PkFiles {
            objects: objects.index.clone(),
            schema: self.inner.definition.clone(),
            deletions: index_deletions.clone(),
            ledger: self.inner.service.resources.clone(),
            limits: self.inner.service.config.analytics_write.clone(),
            work: self.inner.service.exact_lookups.clone(),
            registry: pk_registry.clone(),
        });
        let primary = Arc::new(Binding {
            initial: primary,
            exact: ExactPkSource::new(index_deletions, self.inner.service.exact_lookups.clone())
                .with_uncovered(pk_files)
                .with_wait_counter(self.inner.exact_work_wait_us.clone()),
        });
        let writer = crate::storage::analytics::file_write::FileWriter::new(
            objects.checkpoint.clone(),
            self.inner.service.resources.clone(),
            self.inner.service.config.analytics_write.clone(),
            std::path::PathBuf::from(&self.inner.service.config.checkpoint.directory)
                .join("analytics-files"),
            self.identity().clone(),
        )?
        .with_cache_warmer(warmer);
        let scheduler = crate::storage::analytics::tree::scheduler::Scheduler::new_shared(
            self.inner.service.resources.clone(),
            self.inner.service.config.analytics_tree.clone(),
            pages,
            self.inner.service.directory_workspace.clone(),
            reference,
        )?;
        self.inner
            .checkpoint_writers
            .lock()
            .map_err(|_| super::failed())?
            .extend([
                writer.registry(),
                compaction_writer.registry(),
                scheduler.registry(),
                pk_registry,
            ]);
        *self
            .inner
            .pk_source
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = primary;
        *self
            .inner
            .operation_source
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(operations);
        self.inner
            .service
            .exact_maintenance
            .register(self.identity().clone(), &self.inner)?;
        state.install_backend(Arc::new(crate::write::checkpoint_build::Builder {
            table: Arc::downgrade(&self.inner),
            compaction_publication_writer: compaction_writer.for_publication(&writer),
            writer,
            compaction_writer,
            scheduler,
            deletions,
            exact_resources: self.inner.service.exact_resources.clone(),
            exact_work: self.inner.service.exact_work.clone(),
            exact_directory: crate::directory::bbtree::local::directory(
                std::path::Path::new(&self.inner.service.config.checkpoint.directory),
                self.identity(),
            ),
        }))?;
        Ok(())
    }
}

impl WriteTable {
    /// Bind fixed-C file enumeration and live-row streams for physical maintenance.
    pub async fn bind_analytics_compaction(
        &self,
        readers: crate::checkpoint::compaction::Readers,
    ) -> Result<(), EngineError> {
        {
            let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
            check_available(&self.inner, &gate)?;
            self.inner
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .check_compaction_bindable(self.inner.history_format.is_some())?;
        }
        let snapshot = self
            .read_view()?
            .directories()
            .cloned()
            .ok_or_else(|| crate::checkpoint::corrupt("compaction directory missing"))?;
        super::compaction::ensure_catalog(&self.inner, snapshot.clone(), &readers).await?;
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        check_available(&self.inner, &gate)?;
        let work = super::table_core::compaction_work(&self.inner)?;
        work.lock()
            .map_err(|_| super::failed())?
            .bind_readers(readers)?;
        Ok(())
    }
}

use crate::write::readers::{InitialPrimary, Reader, Recovery};
use crate::write::recovery::RecoverySource;
impl WriteTable {
    pub(crate) fn install_readers<S: DataObjects>(
        &self,
        objects: &RuntimeObjects<S>,
    ) -> Result<Arc<dyn RecoverySource>, EngineError> {
        let format = self
            .inner
            .history_format
            .clone()
            .ok_or_else(|| crate::domain::failure::corrupt("missing analytics format"))?;
        let reader = |objects: Arc<S>, selection_cache: Option<Arc<crate::query::ReadCache>>| {
            Arc::new(Reader {
                objects,
                schema: self.inner.definition.clone(),
                format: format.clone(),
                selection_cache,
            })
        };
        let checkpoint = reader(objects.checkpoint.clone(), None);
        let index = reader(
            objects.index.clone(),
            Some(self.inner.service.queries.read_cache()),
        );
        let write = reader(objects.write.clone(), None);
        self.bind_analytics_checkpoint(
            objects,
            checkpoint.clone(),
            checkpoint,
            index,
            Arc::new(InitialPrimary),
            write.clone(),
        )?;
        let maintenance = reader(
            objects.maintenance.clone(),
            Some(self.inner.service.queries.read_cache()),
        );
        let work = crate::write::table_core::compaction_work(&self.inner)?;
        work.lock()
            .map_err(|_| crate::write::failed())?
            .bind_readers(crate::checkpoint::compaction::Readers {
                files: maintenance.clone(),
                rows: maintenance,
            })?;
        let primary = self
            .inner
            .pk_source
            .lock()
            .map_err(|_| crate::write::failed())?
            .clone();
        Ok(Arc::new(Recovery {
            resources: self.inner.service.exact_resources.clone(),
            work: self.inner.service.exact_work.clone(),
            directory: crate::directory::bbtree::local::directory(
                std::path::Path::new(&self.inner.service.config.checkpoint.directory),
                self.identity(),
            ),
            reader: write,
            primary,
            ledger: self.inner.service.resources.clone(),
            limits: self.inner.service.config.write.clone(),
        }))
    }
}
