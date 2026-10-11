//! Coalesced maintenance turns and atomic queryable-prefix publication.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::{RunPin, Table};
use crate::api::{EngineError, LogIdentity};
use crate::common::identity::VersionStamp;
use crate::common::schema::TableDef;
use crate::index::{EncodedKey, IndexSnapshot, MemRef};
use crate::object_store::ObjectIdentity;

/// Fixed relation ownership at Q. Accessors expose contracts, not query execution.
#[derive(Clone)]
pub struct ReadView {
    pub(super) reader: Option<Arc<super::runs::ReaderLease>>,
    pub(crate) schema: Arc<TableDef>,
    pub(crate) base: Option<ObjectIdentity>,
    pub(crate) resident: Option<Arc<crate::checkpoint::BaseState>>,
    pub(crate) epoch: u64,
    pub(crate) queryable: u64,
    pub(crate) roots: Arc<IndexSnapshot>,
    pub(crate) tail: RunPin,
}
impl ReadView {
    pub fn identity(&self) -> &LogIdentity {
        self.schema.identity()
    }

    pub fn schema(&self) -> &Arc<TableDef> {
        &self.schema
    }

    /// The confirmed installed manifest. None only for a private, unbound runtime.
    pub fn base_manifest(&self) -> Option<&ObjectIdentity> {
        self.base.as_ref()
    }

    pub fn checkpoint(&self) -> u64 {
        self.resident.as_ref().map_or(0, |b| b.manifest.target)
    }

    pub fn resident_base(&self) -> Option<&Arc<crate::checkpoint::BaseState>> {
        self.resident.as_ref()
    }

    pub fn queryable(&self) -> u64 {
        self.queryable
    }

    pub fn roots(&self) -> &IndexSnapshot {
        &self.roots
    }

    pub fn tail(&self) -> &RunPin {
        &self.tail
    }

    /// A base candidate is hidden by any tail mutation, including a tombstone.
    pub fn screens_base(&self, primary: &EncodedKey) -> bool {
        self.roots.primary().contains_key(primary)
    }

    /// Candidate screening uses this view only. Raw ingestion after Q is ineligible.
    pub fn contains_tail(
        &self,
        primary: &EncodedKey,
        stamp: VersionStamp,
        location: MemRef,
    ) -> bool {
        self.roots.primary().get(primary).is_some_and(|v| {
            v.stamp == stamp
                && v.location == Some(location)
                && v.kind == crate::wal::MutationKind::Put
        })
    }
}
#[derive(Clone, Debug, Default)]
pub struct IndexSample {
    pub notifications: u64,
    pub publications: u64,
    pub stale_builds: u64,
    pub revisions: u64,
    pub mutations: u64,
    pub input_bytes: u64,
    pub cpu: Duration,
    pub dispatch: Duration,
    pub publication: Duration,
    pub max_microbatch: usize,
    pub last_microbatch: usize,
    pub soft_overruns: u64,
    pub backlog_bytes: u64,
    pub oldest_unindexed_age: Duration,
}
pub(super) struct State {
    pub queryable_raw_bytes: u64,
    pub checkpoint_raw_bytes: u64,
    pub view: Arc<ReadView>,
    pub pause: Option<String>,
    pub failure: Option<EngineError>,
    pub sample: IndexSample,
}
impl State {
    pub fn new(schema: Arc<TableDef>, tail: RunPin) -> Self {
        let roots = Arc::new(IndexSnapshot::empty(&schema));
        Self {
            queryable_raw_bytes: 0,
            checkpoint_raw_bytes: 0,
            view: Arc::new(ReadView {
                reader: None,
                schema,
                base: None,
                resident: None,
                epoch: 0,
                queryable: 0,
                roots,
                tail,
            }),
            pause: None,
            failure: None,
            sample: IndexSample::default(),
        }
    }
}
#[derive(Default)]
struct Queue {
    ready: VecDeque<Arc<Table>>,
    workers: usize,
}
#[derive(Default)]
pub(super) struct Scheduler {
    pub(super) maintenance: Mutex<super::maintenance::Queue>,
    pub(super) checkpoints: Mutex<super::checkpointing::Queue>,
    queue: Mutex<Queue>,
}
impl Scheduler {
    #[cfg(test)]
    pub fn ready_len(&self) -> usize {
        self.queue.lock().unwrap().ready.len()
    }

    /// At most one slot per live history, including a running turn. The lifecycle
    /// holds a max_open_logs permit for each such history until its Close joins.
    pub fn request(self: &Arc<Self>, table: &Arc<Table>) {
        table.index_notifications.fetch_add(1, Ordering::Relaxed);
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        if table.index_stopped.load(Ordering::Acquire)
            || table.index_scheduled.swap(true, Ordering::AcqRel)
        {
            return;
        }
        table.index_idle.send_replace(false);
        queue.ready.push_back(table.clone());
        if queue.workers < table.service.config.write.index_workers {
            queue.workers += 1;
            let owner = self.clone();
            tokio::spawn(async move {
                owner.run().await;
            });
        }
    }

    async fn run(self: Arc<Self>) {
        loop {
            let table = {
                let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                match q.ready.pop_front() {
                    Some(t) => t,
                    None => {
                        q.workers -= 1;
                        return;
                    }
                }
            };
            turn(&table).await;
            // Queue -> publication is the only scheduler lock order. I producers
            // notify after dropping publication. This closes the empty-queue race.
            let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
            if !table.index_stopped.load(Ordering::Acquire)
                && p.2.failure.is_none()
                && p.2.pause.is_none()
                && p.2.view.queryable < p.0.ingested
            {
                queue.ready.push_back(table.clone());
            } else {
                table.index_scheduled.store(false, Ordering::Release);
                table.index_idle.send_replace(true);
            }
        }
    }
}

pub(super) async fn turn(table: &Arc<Table>) {
    if table.index_stopped.load(Ordering::Acquire) {
        return;
    }
    let captured = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.2.pause.is_some() || p.2.failure.is_some() || p.2.view.queryable == p.0.ingested {
            return;
        }
        let view = p.2.view.clone();
        let pin = p.0.pin(
            table.definition.identity().clone(),
            view.queryable,
            p.0.ingested,
        );
        (view, pin, p.0.ingested)
    };
    let (previous, pin, captured_i) = captured;
    let pin = match pin {
        Ok(p) => p,
        Err(e) => {
            fail(table, e);
            return;
        }
    };
    let owner = table.clone();
    let old = previous.clone();
    let submitted = Instant::now();
    let result = tokio::task::spawn_blocking(move || {
        let dispatch = submitted.elapsed();
        #[cfg(test)]
        owner.index_hooks.before_build();
        let result = crate::index::snapshot::build(
            &old.roots,
            &old.schema,
            &pin,
            &owner.service.config.write,
            || owner.index_stopped.load(Ordering::Acquire),
        );
        result.map(|built| (built, dispatch))
    })
    .await;
    let (built, dispatch) = match result {
        Ok(Ok(b)) => b,
        Ok(Err(EngineError::Closed)) if table.index_stopped.load(Ordering::Acquire) => return,
        Ok(Err(e)) => {
            fail(table, e);
            return;
        }
        Err(e) => {
            fail(
                table,
                EngineError::ComponentFailed {
                    component: "index",
                    reason: e.to_string(),
                },
            );
            return;
        }
    };
    #[cfg(test)]
    if table.index_hooks.fail.swap(false, Ordering::AcqRel) {
        fail(
            table,
            EngineError::Corruption {
                reason: "injected field build failure".into(),
            },
        );
        let _ = tokio::task::spawn_blocking(move || drop((built, previous))).await;
        return;
    }
    match publish(table, &previous, captured_i, built, dispatch) {
        Ok(replaced) => {
            table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
            table.service.scheduler.request_maintenance(table);
            let _ = tokio::task::spawn_blocking(move || drop((replaced, previous))).await;
        }
        Err(rejected) => {
            let (error, built) = *rejected;
            if let Some(error) = error {
                fail(table, error);
            }
            let _ = tokio::task::spawn_blocking(move || drop((built, previous))).await;
        }
    }
}
// Return all rejected owners to the caller for release outside the publication
// lock and on the blocking lane. No publication field is changed on rejection.
fn publish(
    table: &Table,
    previous: &ReadView,
    captured_i: u64,
    built: crate::index::snapshot::Built,
    dispatch: Duration,
) -> Result<Arc<ReadView>, Box<(Option<EngineError>, crate::index::snapshot::Built)>> {
    let publish_start = Instant::now();
    let replaced = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if table.index_stopped.load(Ordering::Acquire)
            || p.2.pause.is_some()
            || !same_input(&p.2.view, previous)
            || built.through <= previous.queryable
            || built.through > captured_i
            || captured_i > p.0.ingested
        {
            p.2.sample.stale_builds += 1;
            return Err(Box::new((None, built)));
        }
        let tail = match p.0.pin(
            table.definition.identity().clone(),
            previous.checkpoint(),
            built.through,
        ) {
            Ok(p) => p,
            Err(e) => return Err(Box::new((Some(e), built))),
        };
        let view = Arc::new(ReadView {
            reader: None,
            schema: previous.schema.clone(),
            base: previous.base.clone(),
            resident: previous.resident.clone(),
            epoch: previous.epoch + 1,
            queryable: built.through,
            roots: Arc::new(built.roots),
            tail,
        });
        let sample = &mut p.2.sample;
        sample.publications += 1;
        sample.revisions += built.revisions as u64;
        sample.mutations += built.rows;
        sample.input_bytes += built.bytes;
        sample.cpu += built.cpu;
        sample.dispatch += dispatch;
        sample.max_microbatch = sample.max_microbatch.max(built.revisions);
        sample.last_microbatch = built.revisions;
        sample.soft_overruns += u64::from(built.overrun);
        p.2.queryable_raw_bytes = p.0.prefix_bytes(view.queryable());
        let old = std::mem::replace(&mut p.2.view, view);
        p.2.sample.publication += publish_start.elapsed();
        old
    };
    Ok(replaced)
}
fn same_input(current: &ReadView, expected: &ReadView) -> bool {
    current.identity() == expected.identity()
        && current.schema == expected.schema
        && current.base == expected.base
        && current.epoch == expected.epoch
        && current.queryable == expected.queryable
}
fn fail(table: &Table, error: EngineError) {
    let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    p.2.failure = Some(EngineError::ComponentFailed {
        component: "index",
        reason: error.to_string(),
    });
    drop(p);
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
}

pub(super) fn channel() -> watch::Sender<u64> {
    watch::channel(0).0
}
pub(super) fn counter() -> AtomicU64 {
    AtomicU64::new(0)
}
