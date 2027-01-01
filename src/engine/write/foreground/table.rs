//! Public `WriteTable` facade delegating downward into foreground and maintenance layers.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, mpsc, watch};

use super::checkpoint_state::{
    CheckpointSample, CheckpointState, PendingCheckpointBuild, PublicationWaiter, RemoteBounds,
};
use super::compaction_state::State as CompactionState;
use super::lanes::{GarbageState, IndexSample, IndexState};
use super::maintenance_state::{MaintenanceSample, MaintenanceState};
use super::registry::TableRegistry;
use super::runs::{self, RunPin, RunStore};
use super::service::WriteService;
#[cfg(test)]
use super::table_core::request_exact_rewrite;
use super::table_core::{
    CheckpointTimings, Gate, PublicationState, Table, WriteSample, WriteTotals,
    WriteTotalsCounters, admission_sample, available, compaction_update, mark_service_failed,
    pin_active_write, request_maintenance,
};
use super::{
    backlog, checkpointing, compaction, garbage, indexing, input, maintenance, mutation,
    publication, worker,
};
#[cfg(test)]
use super::{checkpoint_tests, index_tests, publication_tests, tests};
use crate::authority::Head;
use crate::common::identity::{CommitPoint, TableHistory};
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::gc::{GcReport, GraphSource};
use crate::index::base::UnavailablePkSnapshot;
use crate::object_store::{MaintenanceObjects, MetadataObjects};
use crate::query::{Increment, QuerySnapshot, ReadSample, Visibility};
use crate::resources::Claim;
use crate::storage::analytics::{HistoryFormat, file_write};
use crate::visibility::ReadView;
use crate::wal::{CommitBody, CommitRecord};

/// Immutable history handle. Preparation completion order determines commit order.
#[derive(Clone)]
pub struct WriteTable {
    pub(crate) inner: Arc<Table>,
    pub(in crate::write) tables: Arc<TableRegistry>,
}

impl WriteTable {
    pub(crate) fn prepared(definition: Arc<TableDef>, service: Arc<WriteService>) -> Self {
        let (sender, receiver) = mpsc::channel(service.config.write.pending_capacity);
        let runs = RunStore::default();
        let pin = runs
            .pin(definition.identity().clone(), 0, 0)
            .expect("empty private pin");
        let history_format = HistoryFormat::from_definition(&definition)
            .expect("TableDef construction validates immutable history control")
            .map(Arc::new);
        let indexes = IndexState::new(definition.clone(), pin, history_format.clone());
        let inner = Arc::new(Table {
            gc_owner: Arc::new(file_write::Registry::default()),
            garbage: Mutex::new(GarbageState::default()),
            history_format,
            file_writers: Mutex::new(Vec::new()),
            checkpoint_writers: Mutex::new(Vec::new()),
            backlog: Mutex::new(backlog::State::default()),
            readers: Arc::new(AtomicUsize::new(0)),
            query_metrics: Arc::default(),
            drop_started: watch::Sender::default(),
            definition,
            service: service.core(),
            gate: Mutex::new(Gate {
                active: false,
                closed: false,
                dropped: false,
                drop_pending: None,
                sender: Some(sender),
                pending: HashMap::new(),
                accepted: 0,
                pending_bytes: 0,
                pending_remap: Default::default(),
                suffix: Default::default(),
            }),
            publication: Mutex::new(PublicationState {
                runs,
                last_write: WriteSample::default(),
                index: indexes,
            }),
            #[cfg(test)]
            analytics_full_rebases: AtomicU64::new(0),
            #[cfg(test)]
            analytics_overlay_rows: AtomicU64::new(0),
            checkpoint: Mutex::new(CheckpointState::new(
                service.pressure.clone(),
                service.health.clone(),
            )),
            compaction: Mutex::new(Arc::new(CompactionState::default())),
            checkpoint_idle: watch::channel(true).0,
            checkpoint_tasks: watch::channel(0).0,
            maintenance: Mutex::new(MaintenanceState::default()),
            credit_pressure_generation: AtomicU64::new(0),
            maintenance_scheduled: AtomicBool::new(false),
            maintenance_idle: watch::channel(true).0,
            timer_done: watch::channel(true).0,
            index_scheduled: AtomicBool::new(false),
            index_stopped: AtomicBool::new(false),
            pk_source: Mutex::new(Arc::new(UnavailablePkSnapshot)),
            operation_source: Mutex::new(None),
            index_idle: watch::channel(true).0,
            index_changed: watch::channel(0).0,
            index_notifications: AtomicU64::new(0),
            index_base_lookup_us: AtomicU64::new(0),
            exact_work_wait_us: Arc::new(AtomicU64::new(0)),
            write_totals: WriteTotalsCounters::default(),
            checkpoint_timings: CheckpointTimings::default(),
            #[cfg(test)]
            checkpoint_hooks: checkpoint_tests::Hooks::default(),
            #[cfg(test)]
            cleanup_hooks: checkpoint_tests::Hooks::default(),
            #[cfg(test)]
            publication_hooks: publication_tests::Hooks::default(),
            #[cfg(test)]
            index_hooks: index_tests::Hooks::default(),
            drained: Notify::new(),
            worker_done: watch::channel(false).0,
            close_done: watch::channel(None).0,
            closing: AtomicBool::new(false),
            #[cfg(test)]
            hooks: tests::Hooks::default(),
        });
        let tables = service.tables();
        tables.register(inner.definition.identity().clone(), &inner);
        inner
            .service
            .resources
            .register_write_table(inner.definition.identity().clone());
        let owner = inner.clone();
        owner.service.executors.write.clone().spawn(async move {
            let child = owner.clone();
            if tokio::spawn(worker::run(child, receiver)).await.is_err() {
                mark_service_failed(&owner.service);
            }
            owner.worker_done.send_replace(true);
        });
        Self { inner, tables }
    }

    pub(crate) fn activate(&self) -> Result<(), EngineError> {
        let mut gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.closed {
            return Err(EngineError::Closed);
        }
        let first = !gate.active;
        gate.active = true;
        drop(gate);
        self.inner.service.index_lane.request(&self.inner);
        if first {
            maintenance::start_timer(&self.inner);
        }
        Ok(())
    }

    pub(crate) fn bind_base(&self, head: &Head) -> Result<(), EngineError> {
        let authority = head
            .bootstrap
            .as_ref()
            .ok_or_else(|| crate::checkpoint::corrupt("missing bootstrap authority"))?;
        let root = self.inner.service.protection.bootstrap(authority)?;
        if !root.matches_manifest(&head.current.manifest) {
            return Err(crate::checkpoint::corrupt("bootstrap head identity"));
        }
        self.inner
            .service
            .protection
            .authority(self.identity(), &root)?;
        let mut publication = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut view = (*publication.index.view).clone();
        view.base = Some(head.current.manifest.clone());
        view.protection = Some(root);
        view.view_generation += 1;
        publication.index.view = Arc::new(view);
        Ok(())
    }

    pub(crate) fn withdraw_bootstrap(&self) -> Result<(), EngineError> {
        let manifest = self
            .inner
            .publication
            .lock()
            .map_err(|_| EngineError::Closed)?
            .index
            .view
            .base
            .clone();
        if let Some(manifest) = manifest {
            self.inner
                .service
                .protection
                .withdraw_bootstrap(self.identity(), &manifest)?;
        }
        Ok(())
    }

    pub(crate) fn registered(service: &WriteService) -> Vec<Self> {
        let tables = service.tables();
        tables
            .snapshot()
            .into_iter()
            .map(|inner| Self {
                inner,
                tables: tables.clone(),
            })
            .collect()
    }

    /// Keep sealed writers discoverable until the close owner drains them.
    pub(crate) fn seal(&self) {
        self.inner.gc_owner.seal();
        self.inner.index_stopped.store(true, Ordering::Release);
        compaction::stop_queued(&self.inner);
        match self.inner.maintenance.lock() {
            Ok(mut owner) => owner.pressure(false, &self.inner.service.pressure),
            Err(_) => mark_service_failed(&self.inner.service),
        }
        self.inner
            .index_changed
            .send_modify(|n| *n = n.wrapping_add(1));
        match self.inner.gate.lock() {
            Ok(mut gate) => gate.closed = true,
            Err(_) => mark_service_failed(&self.inner.service),
        }
        self.inner
            .service
            .resources
            .unregister_write_table(self.identity(), EngineError::Closed);
        let Ok(owners) = self.inner.file_writers.lock() else {
            mark_service_failed(&self.inner.service);
            return;
        };
        for owner in owners.iter() {
            owner.seal();
        }
    }

    /// Exact immutable table/history identity; names cannot rebind this handle.
    pub fn identity(&self) -> &TableHistory {
        self.inner.definition.identity()
    }

    /// Capture an ingestion interval. This does not expose a query capability.
    pub fn pin_committed(&self, after: u64, through: u64) -> Result<RunPin, EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        if gate.closed {
            return Err(EngineError::Closed);
        }
        if let Some(operation) = &gate.drop_pending {
            return Err(EngineError::DropPending {
                operation: operation.clone(),
            });
        }
        let mut pin = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .runs
            .pin(self.identity().clone(), after, through)?;
        pin.reader = Some(Arc::new(runs::ReaderLease::new(self.inner.readers.clone())));
        Ok(pin)
    }

    /// Pin the complete relation at Q. This does not execute a query.
    pub fn read_view(&self) -> Result<Arc<ReadView>, EngineError> {
        self.pin(Visibility::Indexed).map(|(view, _)| view)
    }

    /// Pin one query's relation. A real-time capture also pins (Q, I]
    /// in the same publication lock. No I/O or decoding happens here.
    pub(crate) fn capture(&self, visibility: Visibility) -> Result<QuerySnapshot, EngineError> {
        let (view, delta) = self.pin(visibility)?;
        Ok(QuerySnapshot::new(view, delta.map(Increment::new)))
    }

    /// Cumulative read metrics of this table.
    pub fn read_sample(&self) -> ReadSample {
        self.inner.query_metrics.sample()
    }

    /// The view at Q and, for real-time visibility, the non-empty (Q, I] pin.
    /// Both carry one reader lease.
    fn pin(&self, visibility: Visibility) -> Result<(Arc<ReadView>, Option<RunPin>), EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        if let Some(operation) = &gate.drop_pending {
            return Err(EngineError::DropPending {
                operation: operation.clone(),
            });
        }
        if !gate.active {
            return Err(EngineError::NotFound);
        }
        if gate.closed {
            return Err(EngineError::Closed);
        }
        pin_active_write(&self.inner, visibility)
    }

    /// Cumulative index work plus current unindexed debt, enumerated outside locks.
    pub fn index_sample(&self) -> IndexSample {
        let (mut sample, pin) = {
            let publication = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                {
                    let mut sample = publication.index.sample.clone();
                    sample.retry = publication.index.retry.snapshot();
                    sample
                },
                publication
                    .runs
                    .pin(
                        self.identity().clone(),
                        publication.index.view.indexed_csn,
                        publication.runs.committed_csn(),
                    )
                    .expect("publication bounds"),
            )
        };
        sample.notifications = self.inner.index_notifications.load(Ordering::Relaxed);
        sample.base_lookup =
            Duration::from_micros(self.inner.index_base_lookup_us.load(Ordering::Relaxed));
        sample.exact_work_wait =
            Duration::from_micros(self.inner.exact_work_wait_us.load(Ordering::Relaxed));
        for raw in pin.records() {
            sample.backlog_bytes = sample.backlog_bytes.saturating_add(raw.logical_bytes());
            sample.oldest_unindexed_age =
                sample.oldest_unindexed_age.max(raw.committed_at.elapsed());
        }
        sample
    }

    /// Retry a stopped resource/capability failure after the caller repairs its
    /// cause. Corruption requires fenced recovery. A running owner is coalesced.
    pub fn resume_indexing(&self) -> Result<(), EngineError> {
        let epoch = self.index_sample().failure_epoch;
        self.resume_indexing_at(epoch)
    }

    /// Resume only the failure observed by the caller. This does not clear the
    /// failed interval or change the outcome of an already completed waiter.
    pub fn resume_indexing_at(&self, expected_failure_epoch: u64) -> Result<(), EngineError> {
        indexing::resume_indexing_at(&self.inner, expected_failure_epoch)
    }

    /// Diagnostics for the most recent successful group, captured with I.
    pub fn last_write_sample(&self) -> WriteSample {
        self.inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_write
            .clone()
    }

    /// Cumulative write-path stage counters across committed groups and mutations.
    pub fn write_totals(&self) -> WriteTotals {
        self.inner.write_totals.snapshot()
    }

    pub(crate) fn recovered_reclaim(&self, through: u64) {
        self.inner
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_recovered(through);
    }

    #[cfg(test)]
    pub(crate) fn replay(&self, record: CommitRecord) -> Result<(), EngineError> {
        self.append_recovery(record, false)
    }

    /// Only the restore owner drives the inactive table. It can release
    /// excess credit on earlier records before reserving the next record.
    pub(crate) fn replay_private(&self, record: CommitRecord) -> Result<(), EngineError> {
        if self.replay_pending()?
            >= self.inner.service.config.write.index_max_revisions.min(64) as u64
        {
            self.index_recovery()?;
        }
        self.append_recovery(record, true)
    }

    fn replay_pending(&self) -> Result<u64, EngineError> {
        let mut state = self
            .inner
            .publication
            .lock()
            .map_err(|_| crate::write::failed())?;
        // Restore owns this inactive table. Consume the terminal error so
        // discard does not report the same failure as a cleanup error.
        if let Some(error) = state.index.failure.take() {
            return Err(error);
        }
        Ok(state.runs.committed_csn() - state.index.view.indexed_csn())
    }

    /// Called on the blocking WAL reader. Never schedule maintenance or
    /// expose a partially replayed table to normal admission.
    pub(crate) fn index_recovery(&self) -> Result<(), EngineError> {
        let mut remaining = self.replay_pending()?;
        while remaining > 0 {
            tokio::runtime::Handle::current()
                .block_on(indexing::turn(&self.inner, indexing::Mode::Recovery));
            let next = self.replay_pending()?;
            if next >= remaining {
                return Err(crate::write::failed());
            }
            remaining = next;
        }
        Ok(())
    }

    fn append_recovery(&self, record: CommitRecord, private: bool) -> Result<(), EngineError> {
        if let CommitBody::Data {
            path_effect: Some(effect),
            payload,
            mutations,
            effect_digest,
            result,
            ..
        } = &record.body
        {
            let config = &self.inner.service.config;
            if payload
                .as_ref()
                .is_some_and(|batch| input::input_bytes(batch) > config.write.index_workspace_bytes)
            {
                return Err(EngineError::ResourceExhausted {
                    resource: "path replay workspace",
                });
            }
            let def = &self.inner.definition;
            input::assignment::verify_paths(def, effect, payload.as_ref(), &config.dynamic)
                .map_err(crate::checkpoint::corrupt)?;
            if result.affected_rows != mutations.len() as u64
                || *effect_digest
                    != Some(
                        input::assignment::path_digest(
                            def,
                            effect,
                            mutations,
                            payload.as_ref(),
                            false,
                        )
                        .map_err(crate::checkpoint::corrupt)?,
                    )
            {
                return Err(crate::checkpoint::corrupt("path replay mismatch"));
            }
        } else if let CommitBody::Data {
            payload: Some(batch),
            mutations,
            request_digest,
            effect_digest,
            result,
            ..
        } = &record.body
        {
            let config = &self.inner.service.config;
            let workspace = config.write.index_workspace_bytes;
            if input::input_bytes(batch) > workspace {
                return Err(EngineError::ResourceExhausted {
                    resource: "replay validation workspace",
                });
            }
            if mutations
                .first()
                .is_some_and(|m| m.kind == crate::wal::MutationKind::Patch)
            {
                let def = &self.inner.definition;
                input::assignment::verify(
                    def,
                    batch,
                    &config.dynamic,
                    self.inner.history_format.as_ref().map(|f| f.layout()),
                )
                .map_err(crate::checkpoint::corrupt)?;
                if result.affected_rows != mutations.len() as u64
                    || batch.num_rows() != mutations.len()
                    || mutations.iter().enumerate().any(|(i, m)| {
                        m.kind != crate::wal::MutationKind::Patch || m.payload_row != Some(i as u64)
                    })
                    || Some(
                        input::assignment::digest(def, mutations, Some(batch))
                            .map_err(crate::checkpoint::corrupt)?,
                    ) != *effect_digest
                {
                    return Err(crate::checkpoint::corrupt("assignment replay mismatch"));
                }
            } else {
                let (checked, digest) =
                    input::recovered_effects(&self.inner.definition, batch, &config.dynamic)?;
                if checked != *mutations
                    || digest != *effect_digest.as_ref().unwrap_or(request_digest)
                    || (effect_digest.is_some() && result.affected_rows != mutations.len() as u64)
                {
                    return Err(EngineError::Corruption {
                        reason: "recovered payload/key mismatch".into(),
                    });
                }
            }
        }
        if let CommitBody::Data {
            path_effect: None,
            payload: None,
            mutations,
            effect_digest: Some(effect),
            result,
            ..
        } = &record.body
            && ((*effect != mutation::delete_digest(mutations)
                && !(mutations.is_empty()
                    && *effect == input::assignment::digest(&self.inner.definition, &[], None)?))
                || result.affected_rows != mutations.len() as u64)
        {
            return Err(EngineError::Corruption {
                reason: "recovered deletion effect differs".into(),
            });
        }
        if record.schema_version != self.inner.definition.schema_version() {
            return Err(EngineError::Unsupported {
                operation: "schema evolution replay",
            });
        }
        if let CommitBody::Schema { definition } = &record.body
            && serde_json::to_value(self.inner.definition.as_ref()).map_err(input::invalid)?
                != definition.definition
        {
            return Err(EngineError::Corruption {
                reason: "recovered schema mismatch".into(),
            });
        }
        let config = &self.inner.service.config;
        let (raw, state, workspace) = match &record.body {
            CommitBody::Data {
                payload,
                mutations,
                path_effect,
                ..
            } => {
                let raw = runs::raw_bytes(payload.as_ref(), mutations)
                    .saturating_add(path_effect.as_ref().map_or(0, |p| p.retained()));
                let (state, scratch) = if let Some(effect) = path_effect {
                    // Replay must see the same predecessor coordinates as Q.
                    if private && self.replay_pending()? > 0 {
                        self.index_recovery()?;
                    }
                    let view = self
                        .inner
                        .publication
                        .lock()
                        .map_err(|_| crate::write::failed())?
                        .index
                        .view
                        .clone();
                    let credit = view.roots().replay_member_credit(
                        &self.inner.definition,
                        view.directories().map(AsRef::as_ref),
                        effect,
                        mutations,
                        config.write.index_workspace_bytes,
                    )?;
                    mutation::path_cost(credit, payload.as_ref(), mutations, &config.write)
                } else if let Some(batch) = payload
                    && mutations
                        .first()
                        .is_some_and(|m| m.kind == crate::wal::MutationKind::Patch)
                {
                    mutation::patch_cost(batch, mutations, &config.write)
                } else if let Some(batch) = payload {
                    input::index_cost(
                        &self.inner.definition,
                        batch,
                        config.write.index_retained_bytes,
                        config.write.retained_bytes,
                    )?
                } else {
                    input::delete_index_cost(
                        mutations,
                        config.write.index_retained_bytes,
                        config.write.retained_bytes,
                    )
                };
                (raw, state, scratch.saturating_add(raw))
            }
            CommitBody::Schema { .. } => (2048, 4096, 4096),
        };
        if workspace > config.write.index_workspace_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "replay Q workspace",
            });
        }
        let reserve = || {
            // Recovery knows its winning base. At C=0 no key can mask a
            // predecessor. Already indexed keys also keep their original mask.
            let roots = self
                .inner
                .publication
                .lock()
                .map_err(|_| crate::write::failed())?
                .index
                .view
                .clone();
            let mut state = state;
            if roots.checkpoint_csn() > 0
                && !record.is_patch()
                && let CommitBody::Data { mutations, .. } = &record.body
            {
                let mut fresh = 0;
                for m in mutations {
                    if roots.roots().winner(m.primary_key.as_slice()).is_none() {
                        fresh += 1;
                    }
                }
                // A small winning base cannot hide more rows than it owns.
                // Stop at the admitted revision size even for a large base.
                if let Some(files) = roots.directories().and_then(|d| d.files.as_ref()) {
                    let mut rows = 0u64;
                    for root in files.roots.values() {
                        if rows >= fresh {
                            break;
                        }
                        rows = rows.saturating_add(root.domain().3);
                    }
                    fresh = fresh.min(rows);
                }
                state =
                    state.saturating_add(crate::index::snapshot::FileOverlay::reservation(fresh));
            }
            let claims = vec![
                Claim::history(
                    "raw retained",
                    self.identity(),
                    raw,
                    config.write.retained_bytes,
                ),
                Claim::history(
                    "Q retained",
                    self.identity(),
                    state,
                    config.write.index_retained_bytes,
                ),
                Claim::global(
                    "Q retained",
                    state,
                    config.write.index_retained_global_bytes,
                ),
            ];
            self.inner.service.resources.reserve(
                &mut self.inner.service.resources.lock(),
                claims,
                "replay",
            )
        };
        let mut lease = match reserve() {
            Err(EngineError::ReservationRejected(_)) if private && self.replay_pending()? > 0 => {
                self.index_recovery()?;
                reserve()?
            }
            result => result?,
        };
        let reservation = runs::RevisionReservation {
            admitted: None,
            raw: Some(lease.take("raw retained")),
            q: Some(Arc::new(lease.take("Q retained"))),
            workspace,
        };
        // Restore is the only writer. A rejected append can release charged
        // claims, so finish the private candidate outside publication.
        let mut next = self
            .inner
            .publication
            .lock()
            .map_err(|_| crate::write::failed())?
            .runs
            .clone();
        next.append_reserved(
            self.identity(),
            record,
            self.inner.service.config.write.retained_bytes,
            reservation,
        )?;
        let old = {
            let mut publication = self
                .inner
                .publication
                .lock()
                .map_err(|_| crate::write::failed())?;
            std::mem::replace(&mut publication.runs, next)
        };
        drop(old);
        Ok(())
    }

    pub(super) fn available(&self) -> Result<(), EngineError> {
        available(&self.inner)
    }

    pub fn backlog_sample(&self) -> backlog::BacklogSample {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        let b = self.inner.backlog.lock().unwrap_or_else(|e| e.into_inner());
        b.sample(gate.pending_bytes)
    }

    pub(super) fn admit_backlog(&self, gate: &Gate, charge: u64) -> Result<(), EngineError> {
        let cfg = &self.inner.service.config;
        if !cfg.backlog.enabled {
            return Ok(());
        }
        let m = admission_sample(&self.inner);
        let outcome = self
            .inner
            .backlog
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .admit(
                cfg,
                gate.pending_bytes,
                charge,
                m.uncheckpointed_bytes,
                m.retained_view_bytes,
            );
        match outcome {
            backlog::AdmitOutcome::Allowed => Ok(()),
            backlog::AdmitOutcome::Paused { reason } => {
                self.inner.service.maintenance_lane.request(&self.inner);
                Err(EngineError::Backlog { reason })
            }
            backlog::AdmitOutcome::Rejected(error) => Err(error),
        }
    }

    /// Capture T=Q once. Repeated requests coalesce through LocalReady. This
    /// method neither waits for I nor publishes remote checkpoint authority.
    pub fn request_checkpoint(&self) -> Result<PendingCheckpointBuild, EngineError> {
        checkpointing::request_build(&self.inner, checkpointing::BuildIntent::Normal)
    }

    /// Check immediately for structurally eligible maintenance at fixed C.
    /// The ticket completes without a publication when no work qualifies.
    pub fn request_compaction(&self) -> Result<PendingCheckpointBuild, EngineError> {
        compaction::request(&self.inner, compaction::Request::Explicit)
    }

    pub fn checkpoint_sample(&self) -> CheckpointSample {
        checkpointing::sample(&self.inner)
    }

    /// Discard only a completed local proposal. A failed cleanup keeps its
    /// reservation and visible debt. This never permits WAL reclamation.
    pub async fn discard_local_checkpoint(&self) -> Result<(), EngineError> {
        checkpointing::discard_local(&self.inner).await
    }

    pub(crate) fn bind_remote<O: MetadataObjects>(
        &self,
        objects: Arc<O>,
        bounds: RemoteBounds,
        head: Head,
    ) {
        publication::bind_remote(&self.inner, objects, bounds, head)
    }

    /// Publish the already frozen LocalReady proposal. No new target is captured.
    /// This is explicit maintenance; it does not enable automatic checkpoints.
    pub fn publish_checkpoint(&self) -> Result<PublicationWaiter, EngineError> {
        publication::publish(&self.inner)
    }

    /// Start one bounded resolution window for the exact retained publication.
    pub fn resume_publication(
        &self,
        publication_id: &str,
    ) -> Result<PublicationWaiter, EngineError> {
        publication::resume(&self.inner, publication_id, false)
    }

    /// Resolve the retained proposal, then conditionally fence only its exact
    /// original parent. Automatic maintenance uses this same live-history owner.
    /// Concurrent calls join the active round and cannot reset its budget.
    /// A confirmed fence excludes delayed CAS attempts; it does not advance C.
    /// This is not general nonempty-base startup or permission to retry Put.
    pub fn recover_publication(
        &self,
        publication_id: &str,
    ) -> Result<PublicationWaiter, EngineError> {
        publication::resume(&self.inner, publication_id, true)
    }

    /// Coalesce a full maintenance request through the captured I. A later I is
    /// a follow-up target, never a mutation of an in-progress checkpoint input.
    /// Observe completion with await_checkpointed. Dropping the observer cancels nothing.
    pub fn request_maintenance(&self) -> Result<CommitPoint, EngineError> {
        request_maintenance(&self.inner)
    }

    pub fn retain_wal(&self, safe: CommitPoint) -> Result<maintenance::WalRetention, EngineError> {
        maintenance::retain_wal(&self.inner, safe)
    }

    pub fn maintenance_sample(&self) -> MaintenanceSample {
        maintenance::sample(&self.inner)
    }

    /// A switch stops new jobs and is checked before output and publication.
    /// It preserves valid failure records. It does not cancel an uncertain CAS.
    pub fn set_compaction_enabled(&self, enabled: bool) -> Result<(), EngineError> {
        if enabled {
            // Runtime enable uses the same capacity validation as startup enable.
            let mut config = self.inner.service.config.clone();
            config.compaction.enabled = true;
            config.maintenance_limits().map_err(input::invalid)?;
        }
        compaction_update(&self.inner, |state| {
            state.set_enabled(enabled, &self.inner.service.config.compaction);
            Ok(())
        })?;
        if !enabled {
            compaction::stop_queued(&self.inner);
        }
        Ok(())
    }

    /// Resume finite attempts without erasing valid no-benefit records.
    pub fn resume_compaction(&self) -> Result<(), EngineError> {
        let config = &self.inner.service.config.compaction;
        compaction_update(&self.inner, |state| state.resume(config))
    }

    /// Explicitly discard only this history's no-benefit attempt round.
    pub fn reset_compaction_no_benefit(&self) -> Result<(), EngineError> {
        compaction_update(&self.inner, |state| {
            state.reset_no_benefit();
            Ok(())
        })
    }

    /// Composition binds the collector on one active history for this database.
    /// The source must authenticate the complete graph, including shared packs.
    pub fn bind_garbage_collector(
        &self,
        objects: Arc<dyn MaintenanceObjects>,
        graph: Arc<dyn GraphSource>,
    ) -> Result<(), EngineError> {
        garbage::bind(&self.inner, objects, graph)
    }

    /// Capacity/capability repair requires explicit resume. Corruption requires
    /// a fenced reopen and cannot be cleared by this method.
    pub fn resume_garbage_collection(&self) -> Result<(), EngineError> {
        garbage::resume(&self.inner)
    }

    /// The engine owns an accepted turn. Dropping this observer cancels no I/O.
    pub async fn collect_garbage(
        &self,
        objects: Arc<dyn MaintenanceObjects>,
        graph: Arc<dyn GraphSource>,
    ) -> Result<GcReport, EngineError> {
        garbage::collect(&self.inner, objects, graph).await
    }

    #[cfg(test)]
    pub(crate) fn request_exact_rewrite(&self, identity: &TableHistory) -> Result<(), EngineError> {
        request_exact_rewrite(&self.inner, identity)
    }

    #[cfg(test)]
    pub(crate) fn compaction_config(&self) -> crate::common::config::CompactionConfig {
        self.inner.service.config.compaction.clone()
    }

    #[cfg(test)]
    /// Keep this test history's newly written files uncovered until the guard drops.
    pub(in crate::write) fn uncovered_fixture(&self) -> super::checkpoint_build::UncoveredFixture {
        super::checkpoint_build::register_uncovered_fixture(self.identity())
    }
}
