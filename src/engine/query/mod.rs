//! Query entry: registration, admission, snapshot, planning and the
//! read-runtime task.
//!
//! The caller's task only registers the query and waits for the planning
//! outcome. All query work runs on kivodb's read runtime.
mod access;
mod cache;
mod dynamic;
mod error;
mod exec;
mod memory;
mod objects;
mod ordering;
use self::exec::session::{PlanningDefaults, plan_cache};
mod registry;
mod request;
mod sample;
mod snapshot;
mod source;

use std::sync::{Arc, OnceLock};
use std::time::Instant;

use arrow_array::RecordBatch;
use datafusion::execution::disk_manager::DiskManager;
#[cfg(test)]
use datafusion::execution::disk_manager::SpillingProgress;
use futures_util::stream::BoxStream;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

#[cfg(test)]
pub(crate) use self::cache::tests as cache_tests;
pub(crate) use self::cache::{Metadata, ReadCache, SelectionLoad};
#[cfg(test)]
pub(crate) use self::dynamic::probe as path_probe;
pub use self::exec::QueryCursor;
pub(crate) use self::exec::RESULT_QUEUE;
#[cfg(test)]
pub(crate) use self::exec::tail::{
    reset_test_counters as reset_tail_counters, test_counters as tail_counters,
};
use self::exec::tail_cache::TailCache;
use self::exec::{Message, ScanContext, cursor, session, table};
#[cfg(test)]
pub(crate) use self::exec::{pk_tests, tail_tests};
use self::memory::QueryMemory;
use self::memory::spill::Spill;
use self::objects::{QueryReads, ReadRetry};
pub use self::registry::{QueryId, QueryInfo, QueryState};
use self::registry::{Registering, Registration, Registry};
use self::request::QueryLimits;
pub(crate) use self::sample::QueryMetrics;
pub use self::sample::{CacheSample, QueryErrorCounts, ReadSample};
pub(crate) use self::snapshot::{Increment, IncrementCache, QuerySnapshot};
use self::source::{BaseScan, QueryExecutor, SchemaInference};
#[cfg(test)]
pub(crate) use self::source::{covered_calls, reset_covered_calls};
pub use crate::api::{QueryRequest, Visibility};
use crate::common::config::KivoConfig;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::object_store::RetryQuota;
use crate::resources::volume::{Volume, Volumes};
use crate::runtime::Executors;
use crate::storage::analytics::read::RangeSource;
use crate::storage::relation;

type BatchStream = BoxStream<'static, Result<RecordBatch, EngineError>>;
type Planned = Result<mpsc::Receiver<Message>, EngineError>;

/// Object access that composition gives to queries.
pub(crate) struct QueryObjects {
    /// Positioned reads of pinned objects.
    pub source: Arc<dyn RangeSource>,
    /// The retry quota of the store.
    pub retry_quota: Arc<RetryQuota>,
}

#[cfg(test)]
impl QueryObjects {
    /// Composition for test services that have no object store.
    pub(crate) fn unavailable() -> Self {
        Self {
            source: Arc::new(crate::storage::analytics::read::UnavailableRangeSource),
            retry_quota: Arc::default(),
        }
    }
}

/// Query state shared by all tables of one database.
pub(crate) struct QueryService {
    spill_volume: Option<Arc<Volume>>,
    config: KivoConfig,
    registry: Arc<Registry>,
    // Checkpoint workers bound consolidation. Keep it out of foreground
    // listings, queue permits and demand while sharing seal and drain.
    consolidations: Arc<Registry>,
    pending: Arc<Semaphore>,
    planning: Semaphore,
    plans: plan_cache::PlanCache,
    defaults: PlanningDefaults,
    memory: QueryMemory,
    read: Handle,
    source: Arc<dyn RangeSource>,
    retry: Arc<ReadRetry>,
    cache: Arc<ReadCache>,
    schemas: Arc<SchemaInference>,
    tail_cache: Arc<TailCache>,
    increments: Arc<IncrementCache>,
    spill: OnceLock<Spill>,
    #[cfg(test)]
    pub(crate) probe: Arc<crate::runtime::probe::Probe>,
    #[cfg(test)]
    pub(crate) hooks: tests::Hooks,
}

impl QueryService {
    pub(crate) fn new(
        config: &KivoConfig,
        executors: &Executors,
        objects: QueryObjects,
        volumes: &Volumes,
    ) -> Result<Self, EngineError> {
        let read_workers = config
            .threads
            .groups()
            .map_err(|e| EngineError::InvalidInput {
                reason: e.to_string(),
            })?
            .read;
        let cache = Arc::new(ReadCache::with_volume(
            config,
            executors.read.clone(),
            volumes.cache.clone(),
        ));
        #[cfg(test)]
        let hooks = tests::Hooks::default();
        let defaults = PlanningDefaults::new(
            read_workers,
            config.query.operator_min_bytes as usize,
            #[cfg(test)]
            &hooks.work,
        )?;
        Ok(Self {
            spill_volume: volumes.spill.clone(),
            config: config.clone(),
            registry: Arc::default(),
            consolidations: Arc::default(),
            pending: Arc::new(Semaphore::new(config.query.queue_limit)),
            planning: Semaphore::new(config.query.queue_limit.min(read_workers)),
            spill: OnceLock::new(),
            defaults,
            plans: plan_cache::PlanCache::new(config.cache_limits().plan_bytes),
            memory: QueryMemory::new(&config.query)?,
            read: executors.read.clone(),
            source: objects.source,
            retry: Arc::new(ReadRetry::new(
                config.query.read_retry.clone(),
                objects.retry_quota,
            )),
            tail_cache: Arc::new(TailCache::shared(cache.store.clone())),
            schemas: Arc::default(),
            cache,
            increments: Arc::new(IncrementCache::default()),
            #[cfg(test)]
            probe: executors.probe.clone(),
            #[cfg(test)]
            hooks,
        })
    }

    /// Register, admit and plan one query. Errors before execution return
    /// here; execution errors return from the cursor.
    ///
    /// Dropping a polled future signals cancellation until the cursor takes over.
    pub(crate) async fn query(
        self: &Arc<Self>,
        table: Arc<TableDef>,
        metrics: Arc<QueryMetrics>,
        mut request: QueryRequest,
        mut drop_started: watch::Receiver<String>,
        capture: impl FnMut(Visibility) -> Result<QuerySnapshot, EngineError> + Send + 'static,
    ) -> Result<QueryCursor, EngineError> {
        let (limits, pending, registration) = self
            .register(&table, metrics, &mut request)
            .inspect_err(|error| {
                crate::common::log::failure(
                    "kivodb::query",
                    "query -> register",
                    table.identity(),
                    "admission",
                    error,
                )
            })?;
        log::debug!(target: "kivodb::query", table:debug = table.identity(),
            query_id:display = registration.id(), visibility:debug = request.visibility;
            "registered query");
        let mut observer = Observer(Some(registration.clone()));
        let (planned, outcome) = oneshot::channel();
        let service = self.clone();
        let owner = registration.clone();
        let spawned_at = Instant::now();
        self.read.spawn(async move {
            owner.record_read_async_spawn_to_poll(spawned_at.elapsed());
            let binding = service
                .plan_request(&owner, &table, request, limits, &mut drop_started, pending)
                .await;
            match binding {
                Err(error) => {
                    owner.fail("query -> plan_request", &error);
                    let _ = planned.send(Err(owner.stop_reason()));
                }
                Ok(bound) => {
                    service
                        .run(owner, drop_started, capture, planned, bound)
                        .await
                }
            }
        });
        match outcome.await {
            Ok(Ok(receiver)) => {
                let cursor = QueryCursor::new(receiver, registration);
                observer.0.take();
                Ok(cursor)
            }
            Ok(Err(error)) => Err(error),
            Err(_) => {
                let error = EngineError::ComponentFailed {
                    component: "query task",
                    reason: "ended without a planning outcome".into(),
                };
                registration.fail("query -> planning outcome", &error);
                Err(error)
            }
        }
    }

    fn register(
        &self,
        table: &TableDef,
        metrics: Arc<QueryMetrics>,
        request: &mut QueryRequest,
    ) -> Result<(QueryLimits, OwnedSemaphorePermit, Arc<Registration>), EngineError> {
        if self.registry.is_sealed() {
            return Err(EngineError::Closed);
        }
        let limits = QueryLimits::for_request(request, &self.config)?;
        let pending = self.pending.clone().try_acquire_owned().map_err(|_| {
            EngineError::ResourceExhausted {
                resource: "query admission queue",
            }
        })?;
        request::own_parameters(request, self.config.query.max_parameter_bytes)?;
        let id = self.registry.next_id();
        let registration = self.registry.register(
            id,
            Registering {
                table: table.identity().clone(),
                visibility: request.visibility,
                memory: self.memory.view(format!("query {id}"), limits.memory_bytes),
                metrics,
            },
        )?;
        Ok((limits, pending, registration))
    }

    async fn plan_request(
        &self,
        owner: &Arc<Registration>,
        table: &Arc<TableDef>,
        request: QueryRequest,
        limits: QueryLimits,
        drop_started: &mut watch::Receiver<String>,
        pending: OwnedSemaphorePermit,
    ) -> Result<BoundQuery, EngineError> {
        let _permit = tokio::select! {
            biased;
            _ = owner.cancelled() => return Err(owner.stop_reason()),
            changed = drop_started.changed() => {
                changed.map_err(|_| EngineError::Closed)?;
                return Err(EngineError::DropPending { operation:drop_started.borrow().clone() });
            }
            permit = self.planning.acquire() => permit.map_err(|_| EngineError::Closed)?,
        };
        let check = || {
            if owner.is_cancelled() {
                return Err(owner.stop_reason());
            }
            if drop_started
                .has_changed()
                .map_err(|_| EngineError::Closed)?
            {
                return Err(EngineError::DropPending {
                    operation: drop_started.borrow().clone(),
                });
            }
            Ok(())
        };
        #[cfg(test)]
        self.hooks.planning().await;
        check()?;
        #[cfg(test)]
        self.hooks
            .sessions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let provider = table::KivoTable::unbound(relation::table_schema(table));
        #[cfg(test)]
        let provider = provider.with_work(self.hooks.work.clone());
        let provider = Arc::new(provider);
        let memory = Arc::new(memory::GrantedQueryPool::new(
            owner.clone(),
            self.config.query.operator_min_bytes as usize,
        ));
        let mut frame = session::bind(
            &self.defaults,
            provider.clone(),
            table,
            &request.sql,
            &request.params,
            memory.clone(),
            self.defaults.config(limits.threads),
            self.spill_for_query(owner.clone())?,
            Some(session::CacheAccess {
                cache: &self.plans,
                live: &check,
            }),
        )
        .await?;
        check()?;
        let instances = session::operator_instances(&mut frame, table).await?;
        #[cfg(test)]
        self.hooks
            .work
            .grant
            .store(instances as usize, std::sync::atomic::Ordering::Relaxed);
        check()?;
        Ok(BoundQuery {
            pending,
            visibility: request.visibility,
            limits,
            provider,
            memory,
            frame,
            instances,
        })
    }

    pub(crate) fn stop_table(
        &self,
        table: &crate::common::identity::TableHistory,
        reason: &EngineError,
    ) {
        self.increments.remove_table(table);
        self.registry.stop_table(table, reason);
        self.consolidations.stop_table(table, reason);
        self.plans.stop_table(table);
    }

    #[cfg(test)]
    pub(crate) fn memory(&self) -> &QueryMemory {
        &self.memory
    }

    pub(crate) fn cache_sample(&self) -> CacheSample {
        self.cache.sample()
    }

    pub(crate) fn cache_warmer(
        &self,
    ) -> Arc<dyn crate::storage::analytics::file_write::ObjectCacheWarm> {
        Arc::new(cache::CacheWarmer(self.cache.clone()))
    }

    pub(crate) fn read_cache(&self) -> Arc<ReadCache> {
        self.cache.clone()
    }

    pub(crate) fn list(&self) -> Result<Vec<QueryInfo>, EngineError> {
        self.registry.list()
    }

    pub(crate) fn cancel(&self, id: QueryId) -> Result<(), EngineError> {
        self.registry.cancel(id)
    }

    /// Reject new queries. Running queries continue; queued queries return Closed.
    pub(crate) fn seal(&self) {
        self.registry.seal();
        self.consolidations.seal();
    }

    /// Create the read cache when the database opens. A directory
    /// that cannot hold the disk tier fails the open.
    pub(crate) async fn open_cache(&self) -> Result<(), EngineError> {
        self.cache.open().await
    }

    /// Create the instance spill directory and ledger before admission opens.
    pub(crate) async fn open_spill(&self) -> Result<(), EngineError> {
        let config = self.config.clone();
        let volume = self.spill_volume.clone();
        let spill = self
            .read
            .spawn_blocking(move || Spill::open(&config, volume))
            .await
            .map_err(|error| EngineError::ComponentFailed {
                component: "query spill open",
                reason: error.to_string(),
            })??;
        self.spill
            .set(spill)
            .map_err(|_| EngineError::ComponentFailed {
                component: "query spill open",
                reason: "spill was already initialized".into(),
            })
    }

    #[cfg(test)]
    pub(crate) fn spill_progress(&self) -> SpillingProgress {
        self.spill.get().unwrap().manager().spilling_progress()
    }

    pub(crate) fn demand(&self) -> (watch::Receiver<usize>, watch::Receiver<usize>) {
        self.registry.demand()
    }

    #[cfg(test)]
    pub(crate) fn active_queries(&self) -> usize {
        self.registry.active_queries()
    }

    #[cfg(test)]
    pub(crate) async fn foreground_idle(&self) {
        self.registry.foreground_idle().await;
    }

    #[cfg(test)]
    pub(crate) fn registry(&self) -> &Arc<Registry> {
        &self.registry
    }

    /// Bind spill files to a query after database spill initialization.
    pub(crate) fn spill_for_query(
        &self,
        registration: Arc<Registration>,
    ) -> Result<Arc<DiskManager>, EngineError> {
        self.spill
            .get()
            .ok_or_else(|| EngineError::ComponentFailed {
                component: "query spill",
                reason: "database spill directory is not open".into(),
            })?
            .for_query(registration)
    }

    /// Wait until every registered query and result stream has ended.
    pub(crate) async fn drained(&self) {
        self.registry.drained().await;
        self.consolidations.drained().await;
        #[cfg(test)]
        {
            self.probe.record("query drained");
            self.probe.shutdown.lock().unwrap().push("queries");
            self.probe.drained.notify_one();
        }
    }

    /// The last cache users are accepted mutations and checkpoint uploads.
    pub(crate) async fn close_cache(&self) {
        self.cache.close().await;
        #[cfg(test)]
        self.probe.shutdown.lock().unwrap().push("cache");
    }

    /// The query task. It owns the snapshot and the grant until it ends.
    async fn run(
        self: Arc<Self>,
        registration: Arc<Registration>,
        drop_started: tokio::sync::watch::Receiver<String>,
        capture: impl FnMut(Visibility) -> Result<QuerySnapshot, EngineError>,
        planned: oneshot::Sender<Planned>,
        bound: BoundQuery,
    ) {
        #[cfg(test)]
        self.probe.record("query");
        match self
            .prepare(&registration, drop_started, capture, bound)
            .await
        {
            Err(error) => {
                registration.fail("query -> run -> prepare", &error);
                let _ = planned.send(Err(registration.stop_reason()));
            }
            Ok(Prepared {
                stream,
                snapshot,
                operators,
            }) => {
                let (sender, receiver) = mpsc::channel(RESULT_QUEUE);
                if planned.send(Ok(receiver)).is_err() {
                    registration.fail("query -> run -> cursor handoff", &EngineError::Cancelled);
                    return;
                }
                // The stream holds the plan, which holds the snapshot. The
                // snapshot releases its parts when the last holder drops.
                #[cfg(test)]
                let stream = {
                    use std::sync::atomic::Ordering;

                    use futures_util::StreamExt;
                    let service = self.clone();
                    stream
                        .inspect(move |_| {
                            service.hooks.spill_files.fetch_max(
                                service.spill_progress().active_files_count,
                                Ordering::Relaxed,
                            );
                        })
                        .boxed()
                };
                let result = cursor::forward(stream, &sender, &registration).await;
                // EOS promises that the execution stream and its grants are gone.
                drop((snapshot, operators));
                if let Err(error) = result {
                    registration.fail("query -> forward", &error);
                } else {
                    cursor::finish(&sender, registration).await;
                }
            }
        }
    }

    /// Pin the snapshot under the memory grant before binding it to the physical plan.
    async fn prepare(
        &self,
        registration: &Arc<Registration>,
        mut drop_started: tokio::sync::watch::Receiver<String>,
        mut capture: impl FnMut(Visibility) -> Result<QuerySnapshot, EngineError>,
        bound: BoundQuery,
    ) -> Result<Prepared, EngineError> {
        let cancelled = || {
            if registration.is_cancelled() {
                Err(EngineError::Cancelled)
            } else {
                Ok(())
            }
        };
        cancelled()?;
        let waiting = Instant::now();

        let (snapshot, grant) = tokio::select! {
            biased;
            changed = drop_started.changed() => {
                changed.map_err(|_| EngineError::Closed)?;
                return Err(EngineError::DropPending { operation: drop_started.borrow().clone() });
            }
            admitted = self.memory.admit(registration.memory(), registration, bound.instances, || capture(bound.visibility)) => admitted?,
        };
        registration.start_running()?;
        drop(bound.pending);
        registration.record_admitted(waiting.elapsed());
        #[cfg(test)]
        self.hooks.admitted().await;
        cancelled()?;
        let cancellation = registration.clone();
        #[cfg(test)]
        let resolution = self.hooks.resolution_probe();
        let snapshot = self
            .increments
            .resolve(
                snapshot.with_grant(grant.delta),
                &self.read,
                &self.config.write,
                Some(registration.clone()),
                move || {
                    #[cfg(test)]
                    resolution.check();
                    cancellation.is_cancelled()
                },
            )
            .await?;
        // Report the pinned revision here. A later read of the table's live
        // watermarks could describe a different snapshot.
        log::debug!(target: "kivodb::query", query_id:display = registration.id(),
            revision = snapshot.view().indexed_csn(), checkpoint = snapshot.view().checkpoint_csn(),
            visibility:debug = bound.visibility; "resolved query snapshot");
        let snapshot = Arc::new(snapshot);
        cancelled()?;
        bound
            .provider
            .bind(self.context(registration, &snapshot, bound.limits))?;
        bound.memory.install(grant.operators);
        cancelled()?;
        let stream = session::execute(bound.frame, registration).await?;
        Ok(Prepared {
            stream,
            snapshot,
            operators: bound.memory,
        })
    }
}

struct Observer(Option<Arc<Registration>>);
impl Drop for Observer {
    fn drop(&mut self) {
        if let Some(owner) = self.0.take() {
            owner.cancel();
        }
    }
}

struct BoundQuery {
    pending: OwnedSemaphorePermit,
    visibility: Visibility,
    limits: QueryLimits,
    provider: Arc<table::KivoTable>,
    memory: Arc<memory::GrantedQueryPool>,
    frame: session::BoundFrame,
    instances: u64,
}

struct Prepared {
    operators: Arc<memory::GrantedQueryPool>,
    stream: BatchStream,
    snapshot: Arc<QuerySnapshot>,
}

impl QueryService {
    /// What the operators of one query share.
    fn context(
        &self,
        registration: &Arc<Registration>,
        snapshot: &Arc<QuerySnapshot>,
        limits: QueryLimits,
    ) -> Arc<ScanContext> {
        let executor = QueryExecutor::new(
            self.read.clone(),
            registration.clone(),
            snapshot.clone(),
            #[cfg(test)]
            self.hooks.vortex_sessions.clone(),
        );
        Arc::new(ScanContext {
            snapshot: snapshot.clone(),
            schema: relation::table_schema(snapshot.view().schema()),
            base: BaseScan {
                reads: QueryReads {
                    source: self.source.clone(),
                    retry: self.retry.clone(),
                    registration: registration.clone(),
                    concurrency: self.config.objects.concurrent_requests,
                },
                cache: self.cache.clone(),
                executor: executor.clone(),
                schemas: self.schemas.clone(),
            },
            tail_cache: self.tail_cache.clone(),
            _executor: executor,
            partitions: limits.threads.get(),
            #[cfg(test)]
            probe: self.probe.clone(),
        })
    }

    /// Run the PK operator directly on a controlled snapshot for fault tests.
    #[cfg(test)]
    pub(crate) async fn lookup(
        &self,
        snapshot: QuerySnapshot,
        keys: Vec<crate::index::EncodedKey>,
    ) -> Result<Vec<RecordBatch>, EngineError> {
        use datafusion::execution::TaskContext;
        use datafusion::physical_plan::ExecutionPlan;
        use futures_util::TryStreamExt;

        let registration = tests::registration();
        let limits = QueryLimits {
            memory_bytes: 1 << 20,
            threads: std::num::NonZeroUsize::MIN,
        };
        let context = self.context(&registration, &Arc::new(snapshot), limits);
        let schema = context.schema.clone();
        let plan = exec::pk::PkLookupExec::new(
            context,
            access::PkKeys { keys },
            schema,
            access::FileProjection::from_indices(None, None),
        );
        plan.execute(0, Arc::new(TaskContext::default()))
            .map_err(error::from_datafusion)?
            .map_err(error::from_datafusion)
            .try_collect()
            .await
    }

    /// The table's scan plan at `snapshot`, without a SQL session, for tests
    /// that execute one plan more than once.
    #[cfg(test)]
    pub(crate) async fn scan_plan(
        &self,
        snapshot: QuerySnapshot,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>, EngineError> {
        use datafusion::catalog::TableProvider;
        use datafusion::execution::SessionStateBuilder;

        let registration = tests::registration();
        let limits = QueryLimits {
            memory_bytes: 1 << 20,
            threads: std::num::NonZeroUsize::MIN,
        };
        let context = self.context(&registration, &Arc::new(snapshot), limits);
        table::KivoTable::new(context)
            .scan(&SessionStateBuilder::new().build(), None, &[], None)
            .await
            .map_err(error::from_datafusion)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::{Cell, RefCell};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread::{self, ThreadId};

    use tokio::runtime::{Handle, Id as RuntimeId};
    use tokio::sync::oneshot;

    use super::Visibility;
    pub(crate) use super::memory::QueryMemory;
    pub(crate) use super::registry::{Registering, Registration, Registry};
    use crate::common::config::QueryConfig;
    use crate::common::identity::TableHistory;

    /// A registration outside a query service, for component tests.
    pub(crate) fn registration() -> Arc<Registration> {
        let registry = Arc::new(Registry::default());
        let memory = QueryMemory::new(&QueryConfig::default()).unwrap();
        registry
            .register(
                registry.next_id(),
                Registering {
                    table: TableHistory {
                        table_id: "t".into(),
                        history_id: "h".into(),
                    },
                    visibility: Visibility::Indexed,
                    memory: memory.view("test".into(), 1 << 20),
                    metrics: Arc::default(),
                },
            )
            .unwrap()
    }

    pub(crate) enum MutationFault {
        WrongOrdinal,
        DuplicateTail,
        Missing,
    }

    #[derive(Default)]
    pub(crate) struct MutationProbe {
        pub fault: Option<MutationFault>,
        pub projections: Option<Vec<Vec<String>>>,
    }

    /// Test-only control points in the query task. No wall-clock waits.
    #[derive(Default)]
    pub(crate) struct Hooks {
        pub(crate) work: Arc<super::plan_cache::PlanningWork>,
        pub spill_files: AtomicUsize,
        pub mutation: Mutex<MutationProbe>,
        pub consolidation: tokio::sync::watch::Sender<std::sync::Weak<Registration>>,
        pub consolidation_reads: AtomicUsize,
        pub planners: Mutex<std::collections::VecDeque<Hold>>,
        pub sessions: AtomicUsize,
        pub vortex_sessions: Arc<AtomicUsize>,
        pub hold: Mutex<Option<Hold>>,
        pub panic: AtomicBool,
        pub resolution: Mutex<Option<ResolutionHold>>,
    }

    pub(crate) struct Hold {
        pub entered: oneshot::Sender<()>,
        pub release: oneshot::Receiver<()>,
    }

    pub(crate) struct ResolutionHold {
        pub entered: oneshot::Sender<ResolutionThread>,
        pub release: mpsc::Receiver<()>,
    }

    pub(crate) struct ResolutionThread {
        pub worker: ThreadId,
        pub blocking: ThreadId,
        pub read_runtime: RuntimeId,
        pub actual_runtime: RuntimeId,
    }

    pub(crate) struct ResolutionProbe {
        checks: Cell<usize>,
        hold: RefCell<Option<ResolutionHold>>,
        worker: ThreadId,
        runtime: RuntimeId,
    }

    impl ResolutionProbe {
        pub(super) fn check(&self) {
            self.checks.set(self.checks.get() + 1);
            // One-row first revision: record check, mutation check, then the
            // second record check. The first revision is complete at this hook.
            if self.checks.get() == 3 {
                let hold = self.hold.borrow_mut().take();
                if let Some(hold) = hold {
                    let _ = hold.entered.send(ResolutionThread {
                        worker: self.worker,
                        blocking: thread::current().id(),
                        read_runtime: self.runtime,
                        actual_runtime: Handle::current().id(),
                    });
                    let _ = hold.release.recv();
                }
            }
        }
    }

    impl Hooks {
        pub(super) async fn planning(&self) {
            let hold = self.planners.lock().unwrap().pop_front();
            if let Some(hold) = hold {
                let _ = hold.entered.send(());
                let _ = hold.release.await;
            }
        }

        pub(super) fn resolution_probe(&self) -> ResolutionProbe {
            ResolutionProbe {
                checks: Cell::new(0),
                hold: RefCell::new(self.resolution.lock().unwrap().take()),
                worker: thread::current().id(),
                runtime: Handle::current().id(),
            }
        }

        /// Runs after admission, while the query holds its snapshot and grant.
        pub(crate) async fn admitted(&self) {
            if self.panic.swap(false, Ordering::AcqRel) {
                panic!("injected query task panic");
            }
            let hold = self.hold.lock().unwrap().take();
            if let Some(hold) = hold {
                let _ = hold.entered.send(());
                // A dropped release sender also resumes the task.
                let _ = hold.release.await;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod base_tests;

pub(crate) use self::exec::{MutationMatches, MutationProjection, MutationRows};

/// A stored top-level field bound against the write's accepted schema.
pub(crate) struct MutationField {
    pub index: usize,
    pub id: crate::common::schema::FieldId,
}

#[cfg(test)]
pub(crate) fn sql_functions() -> [datafusion::logical_expr::ScalarUDF; 3] {
    dynamic::functions()
}
