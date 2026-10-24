//! Database-owned graph maintenance and recoverable physical reclamation.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use tokio::sync::{mpsc, oneshot, watch};

use super::collector::Collector;
use super::snapshot::Recovered;
use super::transaction::{Changes, Transaction};
use super::{GcReport, Protection, Registry, discovery, graph, output, source};
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::GcConfig;
use crate::object_store::{MaintenanceObjects, ObjectIdentity};
use crate::storage::analytics::file_write::{DataObjects, FileWriter};
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::page::gc_graph::{Coverage, GraphValue};
use crate::storage::analytics::page::gc_graph_job::JobPhase;
use crate::storage::analytics::tree::{Expectation, Mutation};

struct Capture {
    epoch: u64,
    roots: BTreeMap<String, ObjectIdentity>,
    heads: BTreeMap<String, ObjectIdentity>,
}
enum Captured {
    Head(Arc<ObjectIdentity>),
    Pin(Arc<ObjectIdentity>),
}
impl Registry {
    fn capture(&self) -> Result<Capture, EngineError> {
        for _ in 0..3 {
            let count = {
                let state = self.state.lock().map_err(output::poisoned)?;
                state.authorities.len().saturating_add(state.pins.len())
            };
            checkpoint::bound(
                "GC capture handles",
                count as u64,
                self.limits.max_objects as u64,
            )?;
            let mut captured = Vec::with_capacity(count);
            let epoch;
            {
                let state = self.state.lock().map_err(output::poisoned)?;
                epoch = state.epoch;
                if state.authorities.len().saturating_add(state.pins.len()) > captured.capacity() {
                    continue;
                }
                let mut bytes = 0u64;
                for object in state.authorities.values() {
                    bytes = bytes.saturating_add(super::identity_bytes(object) + 256);
                    captured.push(Captured::Head(object.clone()));
                }
                for pin in state.pins.values() {
                    if let Protection::Root(object) = pin {
                        bytes = bytes.saturating_add(super::identity_bytes(object) + 256);
                        captured.push(Captured::Pin(object.clone()));
                    }
                }
                checkpoint::bound("GC root capture", bytes, self.limits.scan_bytes / 4)?;
            }
            let mut roots = BTreeMap::new();
            let mut heads = BTreeMap::new();
            for captured in captured {
                let object = match captured {
                    Captured::Head(object) => {
                        if object.key.as_str().starts_with("rust-analytics-1/") {
                            heads.insert(object.key.as_str().to_owned(), object.as_ref().clone());
                        }
                        object
                    }
                    Captured::Pin(object) => object,
                };
                if object.key.as_str().starts_with("rust-analytics-1/")
                    && let Some(old) =
                        roots.insert(object.key.as_str().to_owned(), object.as_ref().clone())
                    && old != *object
                {
                    return Err(checkpoint::corrupt("captured root identity conflict"));
                }
            }
            return Ok(Capture {
                epoch,
                roots,
                heads,
            });
        }
        Err(EngineError::ResourceExhausted {
            resource: "GC root capture changed",
        })
    }
}
struct Transition {
    root: ObjectIdentity,
    phase: JobPhase,
}
struct RecoveredCoverage {
    object: ObjectIdentity,
    expected: u64,
    observed: u64,
}
pub(crate) struct Request {
    pub objects: Arc<dyn MaintenanceObjects>,
    pub completion: oneshot::Sender<Result<GcReport, EngineError>>,
}
struct Driver<S: DataObjects> {
    transaction: Transaction<S>,
    registry: Arc<Registry>,
    roots: BTreeMap<String, ObjectIdentity>,
    imported: BTreeMap<String, ObjectIdentity>,
    transition: Option<Transition>,
    collector: Collector,
    objects: Option<Arc<dyn MaintenanceObjects>>,
    epoch: Option<u64>,
    sources_ready: bool,
    resume_sources: bool,
    cleanup_sources: bool,
}
impl<S: DataObjects> Driver<S> {
    async fn drain(&mut self) -> Result<(), EngineError> {
        self.collector.settle(&mut self.transaction).await?;
        while graph::step(&mut self.transaction).await? {}
        if let Some(Transition { root, phase }) = self.transition.take() {
            match phase {
                JobPhase::Add => {
                    self.roots.insert(root.key.as_str().into(), root);
                }
                JobPhase::Remove => {
                    self.roots.remove(root.key.as_str());
                }
            }
        }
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
                    return Err(checkpoint::corrupt("recovered graph row"));
                };
                match &record.value {
                    GraphValue::Node(node) => {
                        if let Some(previous) = &coverage
                            && (previous.expected != previous.observed
                                || previous.object.key == record.object.key)
                        {
                            return Err(checkpoint::corrupt(
                                "recovered graph coverage or conflicting identity",
                            ));
                        }
                        let Coverage::Complete { edges } = node.coverage else {
                            return Err(checkpoint::corrupt(
                                "recovered graph lacks completion job",
                            ));
                        };
                        if node.roots > 1
                            || node
                                .incoming
                                .checked_add(node.roots)
                                .is_none_or(|count| count == 0)
                        {
                            return Err(checkpoint::corrupt("recovered graph root or count"));
                        }
                        coverage = Some(RecoveredCoverage {
                            object: record.object.clone(),
                            expected: edges,
                            observed: 0,
                        });
                        if node.roots == 1 {
                            self.roots
                                .insert(record.object.key.as_str().into(), record.object.clone());
                        }
                    }
                    GraphValue::Edge { ordinal, child } => {
                        let Some(parent) = &mut coverage else {
                            return Err(checkpoint::corrupt("edge without graph node"));
                        };
                        if parent.object != record.object
                            || ordinal.0 != parent.observed
                            || parent.observed >= parent.expected
                        {
                            return Err(checkpoint::corrupt("recovered edge coverage"));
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
            return Err(checkpoint::corrupt("recovered graph missing final edges"));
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
                    return Err(checkpoint::corrupt("recovered source row"));
                };
                if let Some(active) = &record.traversal {
                    source::import(&mut self.transaction, &active.target_head).await?;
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
                    return Err(checkpoint::corrupt("source cleanup row"));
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
        let result = graph::begin(&mut self.transaction, root.clone(), phase).await;
        if result.is_ok() || self.transaction.has_pending() {
            self.transition = Some(Transition { root, phase });
        }
        result?;
        self.drain().await
    }

    async fn reconcile(&mut self) -> Result<(), EngineError> {
        self.epoch = None;
        self.drain().await?;
        let capture = self.registry.capture()?;
        // Complete all additions before starting any release. Existing readers
        // appear independently of the current authority head in this capture.
        for (key, root) in &capture.roots {
            if let Some(old) = self.roots.get(key) {
                if old != root {
                    return Err(checkpoint::corrupt("root identity changed"));
                }
            } else {
                checkpoint::bound(
                    "GC retained roots",
                    self.roots.len() as u64 + 1,
                    self.transaction.config.max_objects as u64,
                )?;
                self.change(root.clone(), JobPhase::Add).await?;
            }
        }
        let removed: Vec<_> = self
            .roots
            .iter()
            .filter(|(key, _)| !capture.roots.contains_key(*key))
            .map(|(_, root)| root.clone())
            .collect();
        for root in removed {
            self.change(root, JobPhase::Remove).await?;
        }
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
        let reconciled = self.reconcile().await;
        // A completed capture remains usable when only source admission is
        // blocked by capacity. Other failures never authorize retirement.
        if let Err(error) = &reconciled
            && !(self.epoch.is_some()
                && matches!(
                    error,
                    EngineError::CheckpointCapacity {
                        resource: "GC retirement candidates" | "GC durable records",
                        ..
                    }
                ))
        {
            return reconciled.map(|()| GcReport::default());
        }
        let Some(objects) = self.objects.clone() else {
            return reconciled.map(|()| GcReport::default());
        };
        let deletion = self
            .collector
            .turn(
                &mut self.transaction,
                &self.registry,
                objects.clone(),
                self.epoch
                    .ok_or_else(|| checkpoint::corrupt("missing GC capture"))?,
            )
            .await;
        // Resolve all accepted completion work before running metadata discovery.
        self.collector.settle(&mut self.transaction).await?;
        if self.sources_ready {
            self.prune_sources().await?;
        }
        let scan = if deletion.is_ok() {
            discovery::step(
                &mut self.transaction,
                objects,
                self.sources_ready,
                discovery::now_ms()?,
            )
            .await
        } else {
            Ok(0)
        };
        let mut report = deletion?;
        report.scanned = scan?;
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
            let stop = self.stop.lock().map_err(output::poisoned)?.take();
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
                    .map_err(|_| checkpoint::corrupt("GC owner completion lost"))?;
            }
        })
    }
}
pub(crate) async fn start<S: DataObjects>(
    current: Recovered,
    writer: Arc<FileWriter<S>>,
    objects: Arc<S>,
    registry: Arc<Registry>,
    config: GcConfig,
) -> Result<Owner, EngineError> {
    let interval = config.interval;
    let maintenance = config
        .enabled
        .then(|| objects.clone().maintenance())
        .flatten();
    let transaction = Transaction::new(current, writer, objects, registry.ledger.clone(), config)?;
    let mut driver = Driver {
        transaction,
        registry,
        roots: BTreeMap::new(),
        imported: BTreeMap::new(),
        transition: None,
        collector: Collector::default(),
        objects: maintenance,
        epoch: None,
        sources_ready: false,
        resume_sources: true,
        cleanup_sources: true,
    };
    // Bootstrap consumes the protection changes that predate its capture.
    // Changes during bootstrap retain their notification for the next turn.
    let _ = driver.registry.changed.notified().now_or_never();
    if let Err(error) = driver.bootstrap().await {
        driver.transaction.close().await?;
        return Err(error);
    }
    let (requests, mut requested) = mpsc::channel::<Request>(1);
    *driver.registry.collector.lock().map_err(output::poisoned)? = Some(requests);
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
            let request = tokio::select! {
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
                        Err(_) => break Err(checkpoint::corrupt("GC snapshot retention poisoned")),
                    }
                    break resolved.and(joined);
                },
                request = requested.recv() => request,
                _ = timer.tick() => None,
                _ = driver.registry.changed.notified() => None,
            };
            if let Some(request) = &request {
                driver.objects = Some(request.objects.clone());
            }
            let result = driver.turn().await;
            if let Some(request) = request {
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
                Err(_) => break Err(checkpoint::corrupt("GC snapshot retention poisoned")),
            }
        };
        if let Ok(mut sender) = driver.registry.collector.lock() {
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
