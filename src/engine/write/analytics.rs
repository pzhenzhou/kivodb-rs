//! Resource bridges for local analytics builders. These do not activate a format.
use super::*;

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
            self.inner.service.q_workspace.clone(),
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
