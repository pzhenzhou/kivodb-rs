//! Database-owned graph maintenance and recoverable physical reclamation.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use tokio::sync::{mpsc, oneshot, watch};

use super::collector::Collector;
use super::snapshot::Recovered;
use super::transaction::{Changes, Transaction};
use super::{GcReport, Registry, discovery, graph, poisoned, source};
use crate::common::config::GcConfig;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::gc_graph::{Coverage, GraphValue};
use crate::format::page::gc_graph_job::JobPhase;
use crate::format::page::gc_sweep::{SweepPrefix, SweepState};
use crate::format::page::gc_work::{WorkSource, WorkState};
use crate::format::page::{LeafEntry, LeafValue};
use crate::object_store::{MaintenanceObjects, ObjectIdentity};
use crate::storage::analytics::file_write::{DataObjects, FileWriter};
use crate::storage::analytics::tree::{Expectation, Mutation};

/// Return responsibility to the checkpoint sweep in the same CURRENT change.
/// A crash can expose the original work or the rescan, never a gap between them.
pub(super) async fn transfer<S: DataObjects>(
    transaction: &mut Transaction<S>,
    collector: &Collector,
    rows: &[LeafEntry],
) -> Result<usize, EngineError> {
    if transaction.has_pending() {
        return Ok(0);
    }
    let mut changes = Changes::default();
    let mut previous = 0;
    for row in rows {
        let LeafValue::GcWork(work) = &row.value else {
            return Err(failure::corrupt("transfer work row"));
        };
        let WorkSource::Sweep { sweep_id } = work.source else {
            continue;
        };
        if !source::is_manifest(&work.object)
            || !matches!(work.state, WorkState::Discovered | WorkState::Protected)
            || work.attempts != 0
            || collector.reserved(work.object.key.as_str())
        {
            continue;
        }
        previous = previous.max(sweep_id);
        changes.work.push(Mutation {
            key: row.key.clone(),
            expected: Expectation::Value(row.value.clone()),
            value: None,
        });
    }
    let transferred = changes.work.len();
    if transferred == 0 {
        return Ok(0);
    }
    let prefix = SweepPrefix::Checkpoint;
    let key = vec![prefix as u8];
    let old = transaction
        .lookup(transaction.current.sweep(), key.clone())
        .await?;
    let restart = match &old {
        Some(LeafValue::GcSweep(record)) if record.state == SweepState::Paused => return Ok(0),
        Some(LeafValue::GcSweep(record)) => {
            previous = previous.max(record.sweep.0);
            record.state != SweepState::Scanning
                || record.after_key.is_some()
                || record.retry_at_ms != 0
                || record.attempts != 0
                || record.error_code != 0
        }
        None => true,
        _ => return Err(failure::corrupt("transfer sweep row")),
    };
    if restart {
        changes.sweep.push(Mutation {
            key,
            expected: old.map_or(Expectation::Absent, Expectation::Value),
            value: Some(LeafValue::GcSweep(Arc::new(discovery::restart(
                prefix, previous,
            )?))),
        });
    }
    let used = transaction.durable_bytes().await?;
    if transaction
        .project_bytes(&[&changes.work, &changes.sweep])
        .await?
        >= used
    {
        return Ok(0);
    }
    transaction.commit(changes).await?;
    Ok(transferred)
}

struct RecoveredCoverage {
    object: ObjectIdentity,
    expected: u64,
    observed: u64,
}
pub(crate) struct Request {
    #[cfg(test)]
    pub inspect: Option<ObjectIdentity>,
    pub objects: Arc<dyn MaintenanceObjects>,
    pub completion: oneshot::Sender<Result<GcReport, EngineError>>,
}
struct Driver<S: DataObjects> {
    transaction: Transaction<S>,
    registry: Arc<Registry>,
    // Present only after a complete reconciliation. Never accumulate a union
    // of stale captures across crashes or interrupted additions.
    roots: Option<BTreeMap<String, ObjectIdentity>>,
    imported: BTreeMap<String, ObjectIdentity>,
    collector: Collector,
    objects: Option<Arc<dyn MaintenanceObjects>>,
    epoch: Option<u64>,
    sources_ready: bool,
    resume_sources: bool,
    cleanup_sources: bool,
    follow_up: bool,
    // Epoch at which each data namespace skipped a transient pin. The
    // ordinary durable sweep interval still applies after a cold restart.
    rescan_after_epoch: [Option<u64>; 2],
}
impl<S: DataObjects> Driver<S> {
    /// Bound each transfer to one page. Search past non-transferable work
    /// without wrapping if no page can release capacity.
    async fn relieve(&mut self) -> Result<usize, EngineError> {
        let mut cursor = None;
        loop {
            let rows = self
                .transaction
                .scan(
                    self.transaction.current.work(),
                    cursor,
                    self.transaction.config.list_page,
                )
                .await?;
            let Some(last) = rows.last() else {
                return Ok(0);
            };
            let count = transfer(&mut self.transaction, &self.collector, &rows).await?;
            if count != 0 {
                return Ok(count);
            }
            let mut next = last.key.clone();
            next.push(0);
            cursor = Some(next);
        }
    }

    async fn drain(&mut self) -> Result<(), EngineError> {
        self.collector.settle(&mut self.transaction).await?;
        while graph::step(&mut self.transaction).await? {}
        Ok(())
    }

    async fn bootstrap(&mut self) -> Result<(), EngineError> {
        self.drain().await?;
        let mut cursor = None;
        let mut coverage: Option<RecoveredCoverage> = None;
        loop {
            let rows = self
                .transaction
                .scan(
                    self.transaction.current.graph(),
                    cursor,
                    self.transaction.config.list_page,
                )
                .await?;
            if rows.is_empty() {
                break;
            }
            for row in &rows {
                let LeafValue::GcGraph(record) = &row.value else {
                    return Err(failure::corrupt("recovered graph row"));
                };
                match &record.value {
                    GraphValue::Node(node) => {
                        if let Some(previous) = &coverage
                            && (previous.expected != previous.observed
                                || previous.object.key == record.object.key)
                        {
                            return Err(failure::corrupt(
                                "recovered graph coverage or conflicting identity",
                            ));
                        }
                        let Coverage::Complete { edges } = node.coverage else {
                            return Err(failure::corrupt("recovered graph lacks completion job"));
                        };
                        if node.roots > 1
                            || node
                                .incoming
                                .checked_add(node.roots)
                                .is_none_or(|count| count == 0)
                        {
                            return Err(failure::corrupt("recovered graph root or count"));
                        }
                        coverage = Some(RecoveredCoverage {
                            object: record.object.clone(),
                            expected: edges,
                            observed: 0,
                        });
                    }
                    GraphValue::Edge { ordinal, child } => {
                        let Some(parent) = &mut coverage else {
                            return Err(failure::corrupt("edge without graph node"));
                        };
                        if parent.object != record.object
                            || ordinal.0 != parent.observed
                            || parent.observed >= parent.expected
                        {
                            return Err(failure::corrupt("recovered edge coverage"));
                        }
                        graph::check_child(&self.transaction, child).await?;
                        parent.observed += 1;
                    }
                }
            }
            let mut next = rows.last().expect("nonempty graph page").key.clone();
            next.push(0);
            cursor = Some(next);
        }
        if coverage.is_some_and(|coverage| coverage.expected != coverage.observed) {
            return Err(failure::corrupt("recovered graph missing final edges"));
        }
        match self.reconcile().await {
            Err(EngineError::CheckpointCapacity {
                resource: "GC retirement candidates" | "GC durable records",
                ..
            }) if self.epoch.is_some() => Ok(()),
            result => result,
        }
    }

    async fn resume_sources(&mut self) -> Result<(), EngineError> {
        if !self.resume_sources {
            return Ok(());
        }
        // A retired history can have a source cursor even when no table head
        // remains in the live registry. Resume that durable responsibility too.
        let mut cursor = None;
        loop {
            let rows = self
                .transaction
                .scan(
                    self.transaction.current.source(),
                    cursor,
                    self.transaction.config.list_page,
                )
                .await?;
            if rows.is_empty() {
                break;
            }
            for row in &rows {
                let LeafValue::GcSource(record) = &row.value else {
                    return Err(failure::corrupt("recovered source row"));
                };
                if let Some(active) = &record.traversal {
                    source::import(&mut self.transaction, &active.target_head).await?;
                    self.cleanup_sources = true;
                }
            }
            let mut next = rows.last().expect("nonempty source page").key.clone();
            next.push(0);
            cursor = Some(next);
        }
        self.resume_sources = false;
        Ok(())
    }

    async fn prune_sources(&mut self) -> Result<(), EngineError> {
        // Work stores original manifest provenance. Keep retired-history
        // source ownership until that responsibility has drained as well.
        if !self.cleanup_sources || self.transaction.current.work().root().is_some() {
            return Ok(());
        }
        let mut cursor = None;
        loop {
            let rows = self
                .transaction
                .scan(
                    self.transaction.current.source(),
                    cursor,
                    self.transaction.config.list_page,
                )
                .await?;
            if rows.is_empty() {
                self.cleanup_sources = false;
                return Ok(());
            }
            let mut changes = Changes::default();
            for row in &rows {
                let LeafValue::GcSource(source) = &row.value else {
                    return Err(failure::corrupt("source cleanup row"));
                };
                if source.traversal.is_none()
                    && source
                        .completed_through
                        .as_ref()
                        .is_some_and(|head| !self.imported.contains_key(head.key.as_str()))
                {
                    changes.source.push(Mutation {
                        key: row.key.clone(),
                        expected: Expectation::Value(row.value.clone()),
                        value: None,
                    });
                }
            }
            cursor = rows.last().map(|row| {
                let mut next = row.key.clone();
                next.push(0);
                next
            });
            if !changes.source.is_empty() {
                self.transaction.commit(changes).await?;
            }
        }
    }

    async fn change(&mut self, root: ObjectIdentity, phase: JobPhase) -> Result<(), EngineError> {
        graph::begin(&mut self.transaction, root, phase).await?;
        self.drain().await
    }

    async fn installed_root(&self, root: &ObjectIdentity) -> Result<bool, EngineError> {
        let tx = &self.transaction;
        match tx
            .lookup(tx.current.graph(), graph::node_key(root)?)
            .await?
        {
            Some(LeafValue::GcGraph(record)) if record.object == *root => match &record.value {
                GraphValue::Node(node) => Ok(node.roots == 1),
                _ => Err(failure::corrupt("expected root node")),
            },
            None => Ok(false),
            _ => Err(failure::corrupt("graph root identity")),
        }
    }

    /// After interrupted reconciliation, the old roots can span many captures.
    /// All additions have completed. Removal only erases records or decreases
    /// counts, so the exclusive key cursor stays valid across each transaction.
    async fn release_stale(
        &mut self,
        live: &BTreeMap<String, ObjectIdentity>,
    ) -> Result<(), EngineError> {
        let mut cursor = None;
        loop {
            let tx = &self.transaction;
            let page = tx
                .scan(tx.current.graph(), cursor, tx.config.list_page)
                .await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            let mut next = last.key.clone();
            next.push(0);
            cursor = Some(next);
            for row in page {
                let LeafValue::GcGraph(record) = row.value else {
                    return Err(failure::corrupt("expected graph record"));
                };
                if matches!(&record.value, GraphValue::Node(node) if node.roots == 1)
                    && !live.contains_key(record.object.key.as_str())
                {
                    self.change(record.object.clone(), JobPhase::Remove).await?;
                }
            }
        }
    }

    async fn reconcile(&mut self) -> Result<(), EngineError> {
        self.epoch = None;
        self.drain().await?;
        let capture = self.registry.capture()?;
        // Complete all additions before starting any release. Existing readers
        // appear independently of the current authority head in this capture.
        let previous = self.roots.take();
        for (key, root) in &capture.roots {
            let installed = match &previous {
                Some(roots) => match roots.get(key) {
                    Some(old) if old != root => {
                        return Err(failure::corrupt("root identity changed"));
                    }
                    old => old.is_some(),
                },
                None => self.installed_root(root).await?,
            };
            if !installed {
                self.change(root.clone(), JobPhase::Add).await?;
            }
        }
        if let Some(roots) = previous {
            for (key, root) in roots {
                if !capture.roots.contains_key(&key) {
                    self.change(root, JobPhase::Remove).await?;
                }
            }
        } else {
            self.release_stale(&capture.roots).await?;
        }
        self.roots = Some(capture.roots);
        self.epoch = Some(capture.epoch);
        self.sources_ready = false;
        self.resume_sources().await?;
        for (key, root) in &capture.heads {
            if self.imported.get(key) != Some(root) {
                if let Err(error) = source::import(&mut self.transaction, root).await {
                    self.resume_sources = true;
                    return Err(error);
                }
                self.imported.insert(key.clone(), root.clone());
            }
        }
        let previous_sources = self.imported.len();
        self.imported
            .retain(|key, _| capture.heads.contains_key(key));
        self.cleanup_sources |= previous_sources != self.imported.len();
        self.prune_sources().await?;
        self.sources_ready = true;
        Ok(())
    }

    async fn turn(&mut self) -> Result<GcReport, EngineError> {
        self.follow_up = false;
        let pressure = match self.reconcile().await {
            Ok(()) => None,
            Err(
                error @ EngineError::CheckpointCapacity {
                    resource: "GC retirement candidates" | "GC durable records",
                    ..
                },
            ) if self.epoch.is_some() => Some(error),
            Err(error) => return Err(error),
        };
        let Some(objects) = self.objects.clone() else {
            return pressure.map_or_else(|| Ok(GcReport::default()), Err);
        };
        let epoch = self
            .epoch
            .ok_or_else(|| failure::corrupt("missing GC capture"))?;
        let before = if pressure.is_some() {
            self.transaction.durable_bytes().await?
        } else {
            0
        };
        let deletion = self
            .collector
            .turn(
                &mut self.transaction,
                &self.registry,
                objects.clone(),
                epoch,
                self.sources_ready,
            )
            .await;
        self.collector.settle(&mut self.transaction).await?;
        let mut collection = deletion?;
        let mut report = collection.report;
        if let Some(error) = pressure {
            let insufficient = match &error {
                EngineError::CheckpointCapacity {
                    resource: "GC durable records",
                    required,
                    ..
                } => {
                    let after = self.transaction.durable_bytes().await?;
                    required.saturating_sub(before.saturating_sub(after))
                        > after.max(self.transaction.config.durable_record_bytes)
                }
                _ => {
                    self.transaction.work_count()? >= self.transaction.config.durable_objects as u64
                }
            };
            let transferred = if insufficient {
                self.relieve().await?
            } else {
                0
            };
            let made_progress = report.deleted > 0 || transferred > 0;
            if !made_progress && !report.epoch_changed {
                return Err(error);
            }
            self.follow_up = !self.sources_ready && made_progress;
        } else if self.sources_ready {
            if self.cleanup_sources {
                collection.idle_manifests.retain(|row| matches!(&row.value,
                    LeafValue::GcWork(work) if !self.imported.contains_key(work.object.key.as_str())));
                transfer(
                    &mut self.transaction,
                    &self.collector,
                    &collection.idle_manifests,
                )
                .await?;
                self.prune_sources().await?;
            }
            let force_rescan = self
                .rescan_after_epoch
                .map(|hint| hint.is_some_and(|seen| seen != epoch));
            let scan = discovery::step(
                &mut self.transaction,
                objects,
                &self.registry,
                epoch,
                discovery::now_ms()?,
                force_rescan,
            )
            .await?;
            // Keep a pending rescan while the old sweep finishes its remaining pages.
            for (index, hint) in self.rescan_after_epoch.iter_mut().enumerate() {
                if scan.skipped_in_flight[index] {
                    *hint = Some(epoch);
                } else if scan.restarted[index] {
                    *hint = None;
                }
            }
            report.scanned = scan.scanned;
            report.epoch_changed |= scan.epoch_changed;
        }
        Ok(report)
    }
}
#[must_use]
pub(crate) struct Owner {
    pub current: Arc<Mutex<Option<Recovered>>>,
    stop: Mutex<Option<oneshot::Sender<()>>>,
    completed: watch::Receiver<Option<Result<(), EngineError>>>,
}
impl Owner {
    pub fn close(&self) -> BoxFuture<'_, Result<(), EngineError>> {
        Box::pin(async move {
            let stop = self.stop.lock().map_err(poisoned)?.take();
            if let Some(stop) = stop {
                let _ = stop.send(());
            }
            let mut completed = self.completed.clone();
            loop {
                if let Some(result) = completed.borrow().clone() {
                    return result;
                }
                completed
                    .changed()
                    .await
                    .map_err(|_| failure::corrupt("GC owner completion lost"))?;
            }
        })
    }
}
pub(crate) async fn start<S: DataObjects>(
    current: Recovered,
    writer: Arc<FileWriter<S>>,
    objects: Arc<S>,
    ledger: Arc<crate::resources::Ledger>,
    registry: Arc<Registry>,
    client: Arc<super::Client>,
    config: GcConfig,
) -> Result<Owner, EngineError> {
    let interval = config.interval;
    let maintenance = config
        .enabled
        .then(|| objects.clone().maintenance())
        .flatten();
    let transaction = Transaction::new(current, writer, objects, ledger, config)?;
    let mut driver = Driver {
        transaction,
        registry,
        roots: None,
        imported: BTreeMap::new(),
        collector: Collector::default(),
        objects: maintenance,
        epoch: None,
        sources_ready: false,
        resume_sources: true,
        cleanup_sources: true,
        follow_up: false,
        rescan_after_epoch: [None; 2],
    };
    // Bootstrap consumes the protection changes that predate its capture.
    // Changes during bootstrap retain their notification for the next turn.
    let _ = driver.registry.notified().now_or_never();
    if let Err(error) = driver.bootstrap().await {
        driver.transaction.close().await?;
        return Err(error);
    }
    let (requests, mut requested) = mpsc::channel::<Request>(1);
    *client.sender.lock().map_err(poisoned)? = Some(requests);
    driver.registry.recovered();
    let current = Arc::new(Mutex::new(Some(driver.transaction.current.clone())));
    let published = current.clone();
    let (stop, mut stopped) = oneshot::channel();
    let (completion, completed) = watch::channel(None);
    tokio::spawn(async move {
        let mut timer = tokio::time::interval(interval);
        // Consume the immediate tick. Discovery starts at the configured turn,
        // or at an explicit request, so startup itself does not dispatch DELETE.
        timer.tick().await;
        let result = loop {
            // Stop and queued requests take priority between completed turns.
            // The single notification consumer recaptures all pins each turn.
            let request = tokio::select! {
                biased;
                _ = &mut stopped => {
                    requested.close();
                    while let Some(request) = requested.recv().await {
                        driver.objects = Some(request.objects);
                        let result = driver.turn().await;
                        let _ = request.completion.send(result);
                    }
                    let resolved = driver.drain().await;
                    let joined = driver.transaction.close().await;
                    // Queued turns and the final resolution can advance CURRENT
                    // after the last normal turn published its local snapshot.
                    match published.lock() {
                        Ok(mut current) => {
                            let old = current.replace(driver.transaction.current.clone());
                            drop(current);
                            drop(old);
                        }
                        Err(_) => break Err(failure::corrupt("GC snapshot retention poisoned")),
                    }
                    break resolved.and(joined);
                },
                request = requested.recv() => request,
                _ = std::future::ready(()), if driver.follow_up => None,
                _ = timer.tick() => None,
                _ = driver.registry.notified() => None,
            };
            if let Some(request) = &request {
                driver.objects = Some(request.objects.clone());
            }
            let result = driver.turn().await;
            if let Some(request) = request {
                #[cfg(test)]
                let result = async {
                    let mut report = result?;
                    if let Some(id) = request.inspect {
                        let txn = &driver.transaction;
                        report.graph_and_work = Some((
                            txn.lookup(txn.current.graph(), graph::node_key(&id)?)
                                .await?
                                .is_some(),
                            txn.lookup(txn.current.work(), id.key.as_str().as_bytes().to_vec())
                                .await?
                                .is_some(),
                        ));
                    }
                    Ok(report)
                }
                .await;
                let _ = request.completion.send(result);
            } else if let Err(error) = result {
                log::warn!(target: "kivodb::gc", error:display = error; "GC turn failed");
            }
            match published.lock() {
                Ok(mut current) => {
                    let old = current.replace(driver.transaction.current.clone());
                    drop(current);
                    drop(old);
                }
                Err(_) => break Err(failure::corrupt("GC snapshot retention poisoned")),
            }
        };
        if let Ok(mut sender) = client.sender.lock() {
            sender.take();
        }
        drop(driver);
        completion.send_replace(Some(result));
    });
    Ok(Owner {
        current,
        stop: Mutex::new(Some(stop)),
        completed,
    })
}
