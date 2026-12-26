//! Service demand and the lifetime of a discretionary build.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::{self, Instant};

use crate::common::config::ThreadGroups;
use crate::domain::error::EngineError;

const QUANTUM: Duration = Duration::from_millis(4);
const MIN_YIELD: Duration = Duration::from_millis(1);
const MAX_YIELD: Duration = Duration::from_millis(350);

fn delay(work: Duration) -> Duration {
    (work.max(QUANTUM).saturating_mul(1024) / 110).clamp(MIN_YIELD, MAX_YIELD)
}

#[derive(Clone, Debug)]
pub(crate) struct Pressure {
    reads: watch::Receiver<usize>,
    queued_reads: watch::Receiver<usize>,
    queued_writes: watch::Sender<usize>,
    cores: usize,
    groups: ThreadGroups,
    indexes: watch::Sender<usize>,
    demand: watch::Sender<usize>,
    checkpoints: watch::Sender<usize>,
    last_write: watch::Sender<Option<Instant>>,
}

/// One queued or accepted write, advancing checkpoint or backlog owner.
#[must_use]
pub(crate) struct Demand(watch::Sender<usize>, Option<watch::Sender<Option<Instant>>>);

impl Drop for Demand {
    fn drop(&mut self) {
        if let Some(last) = &self.1 {
            last.send_replace(Some(Instant::now()));
        }
        self.0.send_modify(|n| *n -= 1);
    }
}

impl Pressure {
    pub(crate) fn for_host(
        (reads, queued_reads): (watch::Receiver<usize>, watch::Receiver<usize>),
        groups: ThreadGroups,
    ) -> Self {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        Self {
            reads,
            queued_reads,
            cores,
            groups,
            indexes: watch::channel(0).0,
            queued_writes: watch::channel(0).0,
            demand: watch::channel(0).0,
            checkpoints: watch::channel(0).0,
            last_write: watch::channel(None).0,
        }
    }

    #[cfg(test)]
    fn new(reads: watch::Receiver<usize>) -> Self {
        Self::simulated(reads, 1, 5)
    }

    #[cfg(test)]
    fn simulated(reads: watch::Receiver<usize>, cores: usize, total: usize) -> Self {
        let groups = crate::common::config::ThreadConfig {
            total,
            read_ratio: 0.75,
        }
        .groups()
        .unwrap();
        Self {
            cores,
            ..Self::for_host((reads, watch::channel(0).1), groups)
        }
    }

    pub(crate) fn indexing(&self) -> Demand {
        self.indexes.send_modify(|n| *n += 1);
        Demand(self.indexes.clone(), None)
    }

    pub(crate) fn waiting(&self) -> Demand {
        self.queued_writes.send_modify(|n| *n += 1);
        Demand(self.queued_writes.clone(), None)
    }

    pub(crate) fn enter(&self) -> Demand {
        self.demand.send_modify(|n| *n += 1);
        Demand(self.demand.clone(), Some(self.last_write.clone()))
    }

    pub(crate) fn last_write(&self) -> Option<Instant> {
        *self.last_write.borrow()
    }

    pub(crate) fn checkpoint(&self) -> Demand {
        self.checkpoints.send_modify(|n| *n += 1);
        Demand(self.checkpoints.clone(), None)
    }

    pub(crate) fn idle(&self) -> bool {
        !self.contended()
            && *self.reads.borrow() == 0
            && *self.demand.borrow() == 0
            && *self.indexes.borrow() == 0
            && *self.checkpoints.borrow() == 0
    }

    pub(crate) fn contended(&self) -> bool {
        // One partitioned query can occupy the full read pool. A WAL group
        // can complete its tickets before its independent Q build finishes.
        let reads = if *self.reads.borrow() == 0 {
            0
        } else {
            self.groups.read
        };
        let active = reads
            + (*self.demand.borrow()).min(self.groups.write)
            + (*self.indexes.borrow()).min(self.groups.index)
            + (*self.checkpoints.borrow()).min(self.groups.checkpoint);
        *self.queued_reads.borrow() != 0
            || *self.queued_writes.borrow() != 0
            || active >= self.cores
    }

    async fn relief(&self) -> Result<(), EngineError> {
        let mut reads = self.reads.clone();
        let mut queued = self.queued_reads.clone();
        let mut writes = self.demand.subscribe();
        let mut waiting = self.queued_writes.subscribe();
        let mut indexes = self.indexes.subscribe();
        let mut cuts = self.checkpoints.subscribe();
        loop {
            // Mark before inspecting demand. A transition after the read
            // remains observable even if another owner clears the last wait.
            reads.borrow_and_update();
            queued.borrow_and_update();
            if !self.contended() {
                return Ok(());
            }
            tokio::select! {
                r=reads.changed(), if reads.has_changed().is_ok() => r.map_err(|_|EngineError::Closed)?,
                r=queued.changed(), if queued.has_changed().is_ok() => r.map_err(|_|EngineError::Closed)?,
                _=writes.changed()=>{},
                _=waiting.changed()=>{},
                _=indexes.changed()=>{},
                _=cuts.changed()=>{},
            }
        }
    }
}

/// Shared with cursor producers and the encoder. The deadline never moves.
#[derive(Debug)]
pub(crate) struct Job {
    pressure: Pressure,
    deadline: Instant,
    stopped: watch::Sender<bool>,
    handoffs: watch::Sender<()>,
    #[cfg(test)]
    pub(crate) patch_workspace: AtomicU64,
    #[cfg(test)]
    prefetches: AtomicU64,
    stream: Arc<Semaphore>,
    slice: Mutex<Slice>,
    #[cfg(test)]
    peak: AtomicU64,
    encoder_yields: AtomicU64,
    pauses: AtomicU64,
    steps: AtomicU64,
}

impl Job {
    pub(crate) fn new(pressure: Pressure, deadline: Instant) -> Arc<Self> {
        Arc::new(Self {
            pressure,
            deadline,
            stopped: watch::channel(false).0,
            handoffs: watch::channel(()).0,
            #[cfg(test)]
            patch_workspace: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            prefetches: AtomicU64::new(0),
            stream: Arc::new(Semaphore::new(1)),
            slice: Mutex::default(),
            #[cfg(test)]
            peak: AtomicU64::new(0),
            encoder_yields: AtomicU64::new(0),
            pauses: AtomicU64::new(0),
            steps: AtomicU64::new(0),
        })
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) fn ready_watcher(&self) -> watch::Receiver<()> {
        self.handoffs.subscribe()
    }

    pub(crate) fn handoff(&self) {
        self.handoffs.send_replace(());
    }

    pub(crate) fn cancel(&self) {
        self.stopped.send_replace(true);
    }

    pub(crate) fn record_encoder_yields(&self, count: u64) {
        self.encoder_yields.fetch_add(count, Ordering::Relaxed);
    }

    pub(crate) fn encoder_yields(&self) -> u64 {
        self.encoder_yields.load(Ordering::Relaxed)
    }

    pub(crate) fn counts(&self) -> (u64, u64) {
        (
            self.steps.load(Ordering::Relaxed),
            self.pauses.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn check(&self) -> Result<(), EngineError> {
        if *self.stopped.borrow() {
            return Err(EngineError::Closed);
        }
        if Instant::now() >= self.deadline {
            return Err(expired());
        }
        Ok(())
    }

    pub(crate) async fn stopped(&self) -> EngineError {
        let mut stop = self.stopped.subscribe();
        tokio::select! {
            _ = stop.wait_for(|closed| *closed) => EngineError::Closed,
            _ = time::sleep_until(self.deadline) => expired(),
        }
    }

    /// Call only between completed steps. No permit or pending I/O is cancelled.
    pub(crate) async fn step(&self) -> Result<(), EngineError> {
        self.steps.fetch_add(1, Ordering::Relaxed);
        self.check()?;
        loop {
            let until = self
                .slice
                .lock()
                .map_err(|_| failed())?
                .boundary(self.pressure.contended());
            let Some(until) = until else { return Ok(()) };
            self.pauses.fetch_add(1, Ordering::Relaxed);
            tokio::select! {
                _=time::sleep_until(until)=>{},
                relief=self.pressure.relief()=>relief?,
                error=self.stopped()=>return Err(error),
            }
            self.check()?;
            let mut slice = self.slice.lock().map_err(|_| failed())?;
            // A cursor can wake after another producer has already spent
            // this grant. Recheck the shared credit before issuing its read.
            if slice.grant(until, self.pressure.contended()) {
                return Ok(());
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn record_prefetch(&self) {
        self.prefetches.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn prefetches(&self) -> u64 {
        self.prefetches.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn peak_compute(&self) -> u64 {
        self.peak.load(Ordering::Relaxed)
    }

    pub(crate) async fn acquire(self: &Arc<Self>) -> Compute {
        let permit = self
            .stream
            .clone()
            .acquire_owned()
            .await
            .expect("private compute stream");
        if let Ok(mut slice) = self.slice.lock() {
            slice.start(
                #[cfg(test)]
                &self.peak,
            );
        }
        Compute {
            job: self.clone(),
            _permit: permit,
        }
    }

    /// One poll can submit children. Always return the stream on Pending.
    pub(crate) async fn run<F: Future>(self: &Arc<Self>, work: F) -> F::Output {
        let mut work = std::pin::pin!(work);
        let mut next = std::pin::pin!(self.acquire());
        CURRENT
            .scope(
                self.clone(),
                std::future::poll_fn(|cx| {
                    let _compute = std::task::ready!(next.as_mut().poll(cx));
                    let result = work.as_mut().poll(cx);
                    if result.is_pending() {
                        next.set(self.acquire());
                    }
                    result
                }),
            )
            .await
    }

    /// A synchronous spill may cross multiple sort boundaries. Release its
    /// stream while parked just as the async poll driver does.
    pub(crate) fn blocking_step(self: &Arc<Self>) -> Result<(), EngineError> {
        let runtime = tokio::runtime::Handle::current();
        let scoped = LEAF
            .try_with(std::cell::Cell::take)
            .ok()
            .flatten()
            .is_some();
        runtime.block_on(self.step())?;
        if scoped {
            let next = runtime.block_on(self.acquire());
            LEAF.with(|leaf| leaf.set(Some(next)));
        }
        Ok(())
    }
}

fn failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "compaction",
        reason: "poisoned service clock".into(),
    }
}

/// Service accrues only while polling compute or executing a blocking leaf.
/// Concurrent producers observe one shared wake time and one credit grant.
#[derive(Default, Debug)]
struct Slice {
    started: Option<Instant>,
    work: Duration,
    credited: bool,
    until: Option<Instant>,
}
impl Slice {
    fn start(&mut self, #[cfg(test)] peak: &AtomicU64) {
        #[cfg(test)]
        peak.fetch_max(1 + u64::from(self.started.is_some()), Ordering::Relaxed);
        self.started = Some(Instant::now());
    }

    fn charge(&mut self) {
        if let Some(start) = self.started.take() {
            self.work = self.work.saturating_add(start.elapsed());
        }
    }

    fn boundary(&mut self, contended: bool) -> Option<Instant> {
        if !contended {
            self.work = Duration::ZERO;
            self.credited = false;
            self.until = None;
            return None;
        }
        if self.started.is_some() {
            self.charge();
            self.started = Some(Instant::now());
        }
        if self.credited && self.work < QUANTUM {
            return None;
        }
        let sleep = delay(self.work);
        Some(*self.until.get_or_insert_with(|| Instant::now() + sleep))
    }

    fn grant(&mut self, until: Instant, contended: bool) -> bool {
        if self.until == Some(until) {
            self.work = Duration::ZERO;
            self.credited = contended;
            self.until = None;
            if self.started.is_some() {
                self.started = Some(Instant::now());
            }
            return true;
        }
        false
    }
}

#[must_use]
pub(crate) struct Compute {
    job: Arc<Job>,
    _permit: OwnedSemaphorePermit,
}
impl Drop for Compute {
    fn drop(&mut self) {
        if let Ok(mut slice) = self.job.slice.lock() {
            slice.charge();
        }
    }
}

tokio::task_local! {
    static CURRENT: Arc<Job>;
    static LEAF: std::cell::Cell<Option<Compute>>;
}

/// Acquire from a separate task. The parent poll must end before this leaf
/// can own the stream. The blocking closure retains it through completion.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    if let Ok(job) = CURRENT.try_with(Arc::clone) {
        return tokio::spawn(async move {
            let permit = job.acquire().await;
            tokio::task::spawn_blocking(move || {
                LEAF.sync_scope(std::cell::Cell::new(Some(permit)), work)
            })
            .await
        })
        .await?;
    }
    tokio::task::spawn_blocking(work).await
}

fn expired() -> EngineError {
    EngineError::MaintenanceDeadline {
        phase: "compaction retention watchdog",
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn m9_s1d_sixteen_writers_fit_eight_workers() {
        let (_reads, rx) = watch::channel(1);
        let pressure = Pressure::simulated(rx, 8, 8);
        let _index = pressure.indexing();
        let _cut = pressure.checkpoint();
        let _writers: Vec<_> = (0..16).map(|_| pressure.enter()).collect();
        let job = Job::new(pressure.clone(), Instant::now() + Duration::from_secs(3));
        job.step().await.unwrap();
        assert_eq!(job.counts(), (1, 0));
        let wait = pressure.waiting();
        let mut paced = Box::pin(job.step());
        assert!(futures_util::poll!(&mut paced).is_pending());
        drop(wait);
        paced.await.unwrap();
        assert_eq!(job.counts(), (2, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1d_oversubscribed_workers_grant_credit() {
        let (_reads, rx) = watch::channel(1);
        let pressure = Pressure::simulated(rx, 4, 5);
        let writers: Vec<_> = (0..16).map(|_| pressure.enter()).collect();
        let _cut = pressure.checkpoint();
        let job = Job::new(pressure.clone(), Instant::now() + Duration::from_secs(3));
        job.step().await.unwrap();
        assert_eq!(job.counts(), (1, 0));
        let index = pressure.indexing();
        let mut paced = Box::pin(job.step());
        assert!(futures_util::poll!(&mut paced).is_pending());
        time::advance(delay(QUANTUM) + MIN_YIELD).await;
        paced.await.unwrap();
        assert_eq!(job.counts(), (2, 1));
        drop(writers);
        assert!(!pressure.contended());
        // A single read fans out to three partitions on a seven-worker host.
        let (_reads, rx) = watch::channel(1);
        let wide = Pressure::simulated(rx, 4, 7);
        let write = wide.enter();
        assert!(wide.contended());
        let q = wide.indexing();
        drop(write);
        assert!(wide.contended());
        drop((index, q));
        assert!(!wide.contended());
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1d_pace_before_sole_encoder_reservation() {
        use crate::resources::encoding::{self, EncodingRound, JOBS};
        use crate::resources::{Claim, Ledger};
        let (_reads, rx) = watch::channel(1);
        let job = Job::new(Pressure::new(rx), Instant::now() + Duration::from_secs(3));
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let round = EncodingRound::compaction(job.clone());
        let mut pending = Box::pin(
            encoding::admit(
                &ledger,
                Some(&round),
                vec![Claim::global(JOBS, 1, 1)],
                "test",
            )
            .unwrap()
            .acquire(),
        );
        let first = futures_util::poll!(&mut pending);
        assert_eq!(ledger.used(JOBS), 0, "encoder reserved during yield");
        assert!(first.is_pending());
        time::advance(delay(QUANTUM) + MIN_YIELD).await;
        let held = pending.await.unwrap();
        assert_eq!(ledger.used(JOBS), 1);
        let compute = round
            .compute(true, || ledger.mandatory_encoder_waiting())
            .await
            .unwrap();
        time::advance(QUANTUM * 2).await;
        drop(compute);
        // A digest boundary after overrun must run immediately with the lease.
        let start = Instant::now();
        drop(
            round
                .compute(true, || ledger.mandatory_encoder_waiting())
                .await
                .unwrap(),
        );
        assert_eq!(start, Instant::now());
        assert_eq!(job.counts().1, 1);
        drop(held);
        let mut next = Box::pin(job.step());
        assert!(futures_util::poll!(&mut next).is_pending());
        assert_eq!(ledger.used(JOBS), 0);
        time::advance(delay(QUANTUM * 2) + MIN_YIELD).await;
        next.await.unwrap();
        assert_eq!(job.counts().1, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1d_optional_retry_stays_behind_cuts_and_respects_bytes() {
        use crate::resources::encoding::{EncodingRound, JOBS, admit, waiters};
        use crate::resources::{Claim, Ledger};
        let (_reads, rx) = watch::channel(0);
        let job = Job::new(Pressure::new(rx), Instant::now() + Duration::from_secs(1));
        let build = EncodingRound::compaction(job.clone());
        let cut = EncodingRound::new(job.deadline());
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let request = |round: &Arc<EncodingRound>| {
            admit(
                &ledger,
                Some(round),
                vec![
                    Claim::global(JOBS, 1, 1),
                    Claim::global("file temporary", 16, 64),
                    Claim::global("file metadata", 8, 32),
                ],
                "test",
            )
            .unwrap()
            .acquire()
        };
        let first = request(&build).await.unwrap();
        let old = first.take_many(&["file temporary", "file metadata"]);
        drop(first);
        let held = request(&cut).await.unwrap();
        let mut second = Box::pin(request(&build));
        assert!(futures_util::poll!(&mut second).is_pending());
        assert_eq!(waiters(&ledger), 0);
        let mandatory = request(&cut);
        assert_eq!(waiters(&ledger), 1);
        drop(held);
        assert!(futures_util::poll!(&mut second).is_pending());
        let advancing = mandatory.await.unwrap();
        assert!(futures_util::poll!(&mut second).is_pending());
        let span = ledger.enter_mandatory_encode();
        let other = ledger.enter_mandatory_encode();
        drop(advancing);
        assert!(futures_util::poll!(&mut second).is_pending());
        drop(span);
        drop(request(&cut).await.unwrap());
        assert!(futures_util::poll!(&mut second).is_pending());
        assert_eq!(waiters(&ledger), 0);
        drop(other);
        let mut held = second.await.unwrap();
        let temp = held.take("file temporary");
        let metadata = held.take("file metadata");
        drop(held);
        assert!(
            matches!(request(&build).await,Err(EngineError::ReservationRejected(e)) if e.dimension=="file temporary" && e.limit==32)
        );
        drop(temp);
        assert!(
            matches!(request(&build).await,Err(EngineError::ReservationRejected(e)) if e.dimension=="file metadata" && e.limit==16)
        );
        drop((metadata, old));
        let held = request(&cut).await.unwrap();
        let mut pending = Box::pin(request(&build));
        assert!(futures_util::poll!(&mut pending).is_pending());
        job.cancel();
        assert!(matches!(pending.await, Err(EngineError::Closed)));
        drop(held);
        assert_eq!(ledger.used(JOBS), 0);
        assert_eq!(waiters(&ledger), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1d_busy_slot_expires_without_a_fifo_entry() {
        use crate::resources::encoding::{EncodingRound, JOBS, admit, waiters};
        use crate::resources::{Claim, Ledger};
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(1));
        let claims = || vec![Claim::global(JOBS, 1, 1)];
        let held = admit(&ledger, None, claims(), "cut")
            .unwrap()
            .acquire()
            .await
            .unwrap();
        let (_reads, rx) = watch::channel(0);
        let job = Job::new(Pressure::new(rx), Instant::now() + QUANTUM);
        let round = EncodingRound::compaction(job.clone());
        let mut pending = Box::pin(
            admit(&ledger, Some(&round), claims(), "build")
                .unwrap()
                .acquire(),
        );
        assert!(futures_util::poll!(&mut pending).is_pending());
        assert_eq!(waiters(&ledger), 0);
        time::advance(QUANTUM).await;
        assert!(matches!(
            pending.await,
            Err(EngineError::MaintenanceDeadline {
                phase: "compaction retention watchdog"
            })
        ));
        drop(held);
        assert_eq!(ledger.used(JOBS), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1d_checkpoint_activity_is_not_an_encoder_waiter() {
        use crate::resources::encoding::{EncodingRound, JOBS, admit};
        use crate::resources::{Claim, Ledger};
        let (_reads, rx) = watch::channel(0);
        let pressure = Pressure::simulated(rx, 8, 8);
        let _upload = pressure.checkpoint();
        let job = Job::new(pressure, Instant::now() + Duration::from_secs(3));
        let round = EncodingRound::compaction(job.clone());
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let request = |round: &Arc<EncodingRound>| {
            admit(
                &ledger,
                Some(round),
                vec![Claim::global(JOBS, 1, 1)],
                "test",
            )
            .unwrap()
            .acquire()
        };
        let held = request(&round).await.unwrap();
        drop(
            round
                .compute(true, || ledger.mandatory_encoder_waiting())
                .await
                .unwrap(),
        );
        let short = EncodingRound::new(Instant::now() + QUANTUM);
        let expired = request(&short);
        time::advance(QUANTUM).await;
        drop(
            round
                .compute(true, || ledger.mandatory_encoder_waiting())
                .await
                .unwrap(),
        );
        assert!(matches!(
            expired.await,
            Err(EngineError::MaintenanceDeadline { .. })
        ));
        let cut = EncodingRound::new(job.deadline());
        let queued = request(&cut);
        assert!(matches!(
            round
                .compute(true, || ledger.mandatory_encoder_waiting())
                .await,
            Err(EngineError::ResourceExhausted {
                resource: "checkpoint encoder reserve"
            })
        ));
        drop(held);
        drop(queued.await.unwrap());
        assert_eq!(job.counts().1, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1c_dedicated_stream_serializes_pending_children() {
        let (_reads, rx) = watch::channel(3);
        let job = Job::new(
            Pressure::simulated(rx, 4, 7),
            Instant::now() + Duration::from_secs(10),
        );
        let start = Instant::now();
        let mut children = tokio::task::JoinSet::new();
        let rendezvous = Arc::new(tokio::sync::Barrier::new(4));
        for _ in 0..4 {
            let worker = job.clone();
            let barrier = rendezvous.clone();
            children.spawn(async move {
                worker
                    .run(async {
                        worker.step().await.unwrap();
                        barrier.wait().await;
                        let leaf = worker.clone();
                        blocking(move || leaf.blocking_step())
                            .await
                            .unwrap()
                            .unwrap();
                    })
                    .await;
            });
        }
        while let Some(result) = children.join_next().await {
            result.unwrap();
        }
        assert_eq!(job.peak_compute(), 1);
        assert_eq!(job.counts(), (8, 0));
        assert_eq!(Instant::now(), start);
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1c_credit_relief_and_watchdog() {
        let (reads, rx) = watch::channel(3);
        let pressure = Pressure::simulated(rx, 4, 7);
        let job = Job::new(pressure.clone(), Instant::now() + Duration::from_secs(2));
        job.step().await.unwrap();
        assert_eq!(job.counts(), (1, 0));
        let wait = pressure.waiting();
        let mut parked = Box::pin(job.step());
        assert!(futures_util::poll!(&mut parked).is_pending());
        time::advance(Duration::from_millis(2)).await;
        drop(wait);
        assert!(futures_util::poll!(&mut parked).is_ready());
        reads.send_replace(1);
        let _writer = pressure.enter();
        let mut paced = Box::pin(job.step());
        assert!(futures_util::poll!(&mut paced).is_pending());
        time::advance(delay(QUANTUM) + MIN_YIELD).await;
        paced.await.unwrap();
        job.step().await.unwrap();
        assert_eq!(job.counts(), (4, 2));
        // A pending remote read cannot hold the stream or consume credit.
        let (release, remote) = tokio::sync::oneshot::channel();
        let mut pending = Box::pin(job.run(remote));
        assert!(futures_util::poll!(&mut pending).is_pending());
        time::advance(Duration::from_millis(50)).await;
        job.run(job.step()).await.unwrap();
        assert_eq!(job.counts().1, 2);
        release.send(()).unwrap();
        pending.await.unwrap();
        let permit = job.acquire().await;
        time::advance(QUANTUM * 2).await;
        drop(permit);
        let mut overrun = Box::pin(job.step());
        assert!(futures_util::poll!(&mut overrun).is_pending());
        let _cut = pressure.checkpoint();
        assert!(futures_util::poll!(&mut overrun).is_pending());
        overrun.await.unwrap();
        let expiring = Job::new(pressure, Instant::now() + MIN_YIELD);
        assert!(matches!(
            expiring.step().await,
            Err(EngineError::MaintenanceDeadline { .. })
        ));
        assert_eq!(job.peak_compute(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1c_overrun_delays_all_producers_once() {
        let (_reads, rx) = watch::channel(1);
        let job = Job::new(Pressure::new(rx), Instant::now() + Duration::from_secs(2));
        job.step().await.unwrap();
        let mut late = Box::pin(job.step());
        let work = QUANTUM * 2;
        let permit = job.acquire().await;
        time::advance(work).await;
        drop(permit);
        assert!(futures_util::poll!(&mut late).is_pending());
        let mut next = Box::pin(job.step());
        assert!(futures_util::poll!(&mut next).is_pending());
        time::advance(delay(work) - MIN_YIELD).await;
        assert!(futures_util::poll!(&mut next).is_pending());
        time::advance(2 * MIN_YIELD).await;
        assert!(matches!(
            futures_util::poll!(&mut next),
            std::task::Poll::Ready(Ok(()))
        ));
        let permit = job.acquire().await;
        time::advance(QUANTUM).await;
        drop(permit);
        assert!(futures_util::poll!(&mut late).is_pending());
        time::advance(delay(QUANTUM) + MIN_YIELD).await;
        late.await.unwrap();
        assert_eq!(job.counts(), (3, 4));
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1c_continuous_load_grants_work_before_expiry() {
        let (_reads, rx) = watch::channel(usize::MAX);
        let job = Job::new(Pressure::new(rx), Instant::now() + Duration::from_secs(3));
        let mut step = Box::pin(job.step());
        assert!(futures_util::poll!(&mut step).is_pending());
        time::advance(Duration::from_millis(500)).await;
        assert!(matches!(
            futures_util::poll!(&mut step),
            std::task::Poll::Ready(Ok(()))
        ));
        assert_eq!(job.counts(), (1, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1a_pause_wakes_for_relief_cancel_and_original_deadline() {
        let (reads, rx) = watch::channel(1);
        let pressure = Pressure::new(rx);
        let deadline = Instant::now() + Duration::from_secs(3);
        let job = Job::new(pressure.clone(), deadline);
        let write = pressure.enter();
        let mut step = Box::pin(job.step());
        assert!(futures_util::poll!(&mut step).is_pending());
        reads.send_replace(0);
        assert!(futures_util::poll!(&mut step).is_pending());
        drop(write);
        step.await.unwrap();
        time::advance(Duration::from_secs(2)).await;
        let _checkpoint = pressure.checkpoint();
        let cancelled = Job::new(pressure, deadline);
        let mut wait = Box::pin(cancelled.step());
        assert!(futures_util::poll!(&mut wait).is_pending());
        cancelled.cancel();
        assert!(matches!(wait.await, Err(EngineError::Closed)));
        time::advance(Duration::from_secs(1)).await;
        assert!(matches!(
            job.step().await,
            Err(EngineError::MaintenanceDeadline { .. })
        ));
        assert_eq!(Instant::now(), deadline);
        assert_eq!(job.counts(), (2, 1));
    }
}
