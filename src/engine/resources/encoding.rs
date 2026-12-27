//! FIFO admission for encoding under the service ledger's slot and byte limits.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;
use tokio::time::{self, Instant};

use super::{Claim, Lease, Ledger};
use crate::domain::error::{EngineError, ResourceRejection};

pub(crate) const JOBS: &str = "file encoding jobs";

/// One directory reservation goes through build and then publication. Each stage
/// sets its absolute deadline before issuing any encoding requests.
#[derive(Debug)]
pub(crate) struct EncodingRound {
    deadline: Mutex<Instant>,
    mode: Mode,
    jobs_wait_us: AtomicU64,
}

#[derive(Debug)]
enum Mode {
    Checkpoint,
    Gc,
    Compaction(Arc<super::pressure::Job>),
    Publication(Option<Arc<super::pressure::Job>>),
}

impl EncodingRound {
    pub fn new(deadline: Instant) -> Arc<Self> {
        Arc::new(Self {
            deadline: Mutex::new(deadline),
            jobs_wait_us: AtomicU64::default(),
            mode: Mode::Checkpoint,
        })
    }

    pub fn compaction(job: Arc<super::pressure::Job>) -> Arc<Self> {
        Arc::new(Self {
            deadline: Mutex::new(job.deadline()),
            jobs_wait_us: AtomicU64::default(),
            mode: Mode::Compaction(job),
        })
    }

    pub fn publication(deadline: Instant, lane: Option<Arc<super::pressure::Job>>) -> Arc<Self> {
        Arc::new(Self {
            deadline: Mutex::new(deadline),
            jobs_wait_us: AtomicU64::default(),
            mode: Mode::Publication(lane),
        })
    }

    pub(crate) fn gc(deadline: Instant) -> Arc<Self> {
        Arc::new(Self {
            deadline: Mutex::new(deadline),
            jobs_wait_us: AtomicU64::default(),
            mode: Mode::Gc,
        })
    }

    pub(crate) fn jobs_wait_us(&self) -> u64 {
        self.jobs_wait_us.load(Ordering::Relaxed)
    }

    pub fn optional(&self) -> bool {
        matches!(self.mode, Mode::Compaction(_) | Mode::Publication(_))
    }

    fn deadline(&self) -> Result<Instant, EngineError> {
        self.deadline.lock().map(|d| *d).map_err(|_| failed())
    }

    pub fn job(&self) -> Option<&Arc<super::pressure::Job>> {
        match &self.mode {
            Mode::Compaction(job) => Some(job),
            _ => None,
        }
    }

    /// Publication keeps serialization but does not yield for foreground load.
    pub(crate) async fn compute(
        &self,
        encoder: bool,
        must_release: impl Fn() -> bool,
    ) -> Result<Option<super::pressure::Compute>, EngineError> {
        match &self.mode {
            Mode::Compaction(job) => {
                // Encoder admission already paid for its slice. A holder can
                // yield the slot to a real checkpoint waiter, but never sleep
                // on the foreground timer while holding the lease.
                if !encoder {
                    job.step().await?;
                }
                let check = || {
                    job.check()?;
                    if encoder && must_release() {
                        return Err(EngineError::ResourceExhausted {
                            resource: "checkpoint encoder reserve",
                        });
                    }
                    Ok(())
                };
                check()?;
                let compute = job.acquire().await;
                check()?;
                Ok(Some(compute))
            }
            Mode::Publication(Some(job)) => Ok(Some(job.acquire().await)),
            Mode::Checkpoint | Mode::Gc | Mode::Publication(None) => Ok(None),
        }
    }

    pub fn publishing(&self, deadline: Instant) -> Result<(), EngineError> {
        *self.deadline.lock().map_err(|_| failed())? = deadline;
        Ok(())
    }
}

fn failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "encoding admission",
        reason: "poisoned round".into(),
    }
}

fn expired() -> EngineError {
    EngineError::MaintenanceDeadline {
        phase: "file encoding admission",
    }
}

#[derive(Debug)]
pub(super) struct Waiter {
    round: Arc<EncodingRound>,
    deadline: Instant,
    ready: Notify,
}

#[derive(Debug, Default)]
pub(super) struct Queue(VecDeque<Arc<Waiter>>, Arc<Notify>);

impl Queue {
    pub(super) fn wake_front(&self) {
        if let Some(first) = self.0.front() {
            first.ready.notify_one();
        } else {
            self.1.notify_waiters();
        }
    }

    pub(super) fn released(&self) -> tokio::sync::futures::OwnedNotified {
        self.1.clone().notified_owned()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn is_front(&self, waiter: &Arc<Waiter>) -> bool {
        self.0
            .front()
            .is_some_and(|first| Arc::ptr_eq(first, waiter))
    }

    pub(super) fn enqueue(&mut self, waiter: Arc<Waiter>, limit: usize) -> Result<(), EngineError> {
        if self.0.len() >= limit
            || self
                .0
                .iter()
                .any(|entry| Arc::ptr_eq(&entry.round, &waiter.round))
        {
            return Err(EngineError::ResourceExhausted {
                resource: "encoding waiters",
            });
        }
        self.0.push_back(waiter);
        self.wake_front();
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    // A delayed executor must not let an expired head block a live successor.
    pub(super) fn expire(&mut self, now: Instant) {
        let head_expired = self.0.front().is_some_and(|head| head.deadline <= now);
        self.0.retain(|entry| entry.deadline > now);
        if head_expired {
            self.wake_front();
        }
    }

    pub(super) fn remove(&mut self, waiter: &Arc<Waiter>) {
        if let Some(index) = self.0.iter().position(|entry| Arc::ptr_eq(entry, waiter)) {
            self.0.remove(index);
            if index == 0 {
                self.wake_front();
            }
        }
    }
}

pub(crate) fn admit(
    ledger: &Arc<Ledger>,
    round: Option<&Arc<EncodingRound>>,
    mut claims: Vec<Claim>,
    phase: &'static str,
) -> Result<Admission, EngineError> {
    let jobs = claims[0].limit;
    if round.is_some_and(|r| r.optional()) {
        for claim in &mut claims {
            if jobs > 1 {
                claim.limit -= claim.limit / jobs;
            } else if matches!(claim.key.dimension, "file temporary" | "file metadata") {
                claim.limit /= 2;
            }
        }
    }
    let mut transaction = ledger.lock();
    let slot = &claims[0];
    debug_assert_eq!(slot.key.dimension, JOBS);
    for claim in &claims {
        if claim.amount > claim.limit {
            return Err(refused(claim, transaction.available(claim), phase));
        }
    }
    if let Some(job) = round.and_then(|round| round.job()) {
        return Ok(Admission::Paced {
            ledger: ledger.clone(),
            job: job.clone(),
            claims,
            phase,
            sole: jobs == 1,
        });
    }
    let deadline = round.map(|owner| owner.deadline()).transpose()?;
    let now = Instant::now();
    if deadline.is_some_and(|end| end <= now) {
        return Err(expired());
    }
    transaction.expire_encoding(now);
    if transaction.encoding_empty() && transaction.available(slot) >= slot.amount {
        return ledger
            .reserve(&mut transaction, claims, phase)
            .map(Admission::Granted);
    }
    let (Some(round), Some(deadline)) = (round, deadline) else {
        return Err(refused(slot, 0, phase));
    };
    // GC and publication can contend for the sole slot. Neither may queue
    // ahead of a checkpoint or hold a new byte claim while waiting.
    if !matches!(round.mode, Mode::Checkpoint) {
        if jobs > 1 {
            return Err(refused(slot, transaction.available(slot), phase));
        }
        return Ok(Admission::Publication {
            ledger: ledger.clone(),
            claims,
            phase,
            deadline,
        });
    }
    let waiter = Arc::new(Waiter {
        round: round.clone(),
        deadline,
        ready: Notify::new(),
    });
    transaction.enqueue_encoding(waiter.clone(), ledger.encoding_wait_limit)?;
    Ok(Admission::Queued(Waiting {
        ledger: ledger.clone(),
        waiter,
        queued: now,
        claims,
        phase,
    }))
}

#[cfg(test)]
pub(crate) fn waiters(ledger: &Ledger) -> usize {
    ledger.lock().encoding_len()
}

fn refused(claim: &Claim, available: u64, phase: &'static str) -> EngineError {
    EngineError::ReservationRejected(Arc::new(ResourceRejection {
        dimension: claim.key.dimension,
        history: None,
        required: claim.amount,
        available,
        limit: claim.limit,
        phase,
    }))
}

#[must_use]
pub(crate) enum Admission {
    Granted(Lease),
    Queued(Waiting),
    Publication {
        ledger: Arc<Ledger>,
        claims: Vec<Claim>,
        phase: &'static str,
        deadline: Instant,
    },
    Paced {
        ledger: Arc<Ledger>,
        job: Arc<super::pressure::Job>,
        sole: bool,
        claims: Vec<Claim>,
        phase: &'static str,
    },
}

impl Admission {
    pub async fn acquire(self) -> Result<Lease, EngineError> {
        match self {
            Self::Granted(lease) => Ok(lease),
            Self::Queued(mut waiting) => waiting.acquire().await,
            Self::Publication {
                ledger,
                claims,
                phase,
                deadline,
            } => loop {
                let released = {
                    let mut tx = ledger.lock();
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(expired());
                    }
                    tx.expire_encoding(now);
                    if tx.encoding_empty() && tx.available(&claims[0]) >= claims[0].amount {
                        return ledger.reserve(&mut tx, claims, phase);
                    }
                    tx.encoding_released()
                };
                time::timeout_at(deadline, released)
                    .await
                    .map_err(|_| expired())?;
            },
            Self::Paced {
                ledger,
                job,
                claims,
                phase,
                sole,
            } => loop {
                job.step().await?;
                let released = {
                    let mut tx = ledger.lock();
                    job.check()?;
                    tx.expire_encoding(Instant::now());
                    let slot = &claims[0];
                    if (!sole || tx.state.mandatory_encode_spans == 0)
                        && tx.encoding_empty()
                        && tx.available(slot) >= slot.amount
                    {
                        // A byte shortage fails immediately. Waiting on bytes
                        // retained by our own earlier files cannot make progress.
                        return ledger.reserve(&mut tx, claims, phase);
                    }
                    if !sole {
                        return Err(refused(slot, tx.available(slot), phase));
                    }
                    // Subscribe under the transaction lock. Discretionary work
                    // owns no new claims and never joins the mandatory FIFO.
                    tx.encoding_released()
                };
                tokio::select! {
                    _=released=>{},
                    error=job.stopped()=>return Err(error),
                }
            },
        }
    }
}

pub(crate) struct Waiting {
    ledger: Arc<Ledger>,
    waiter: Arc<Waiter>,
    queued: Instant,
    claims: Vec<Claim>,
    phase: &'static str,
}

impl Waiting {
    async fn acquire(&mut self) -> Result<Lease, EngineError> {
        loop {
            {
                let mut transaction = self.ledger.lock();
                let now = Instant::now();
                transaction.expire_encoding(now);
                if now >= self.waiter.deadline {
                    return Err(expired());
                }
                if transaction.is_encoding_front(&self.waiter)
                    && transaction.available(&self.claims[0]) >= self.claims[0].amount
                {
                    let claims = std::mem::take(&mut self.claims);
                    transaction.remove_encoding(&self.waiter);
                    return self.ledger.reserve(&mut transaction, claims, self.phase);
                }
            }
            time::timeout_at(self.waiter.deadline, self.waiter.ready.notified())
                .await
                .map_err(|_| expired())?;
        }
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let elapsed = Instant::now().min(self.waiter.deadline) - self.queued;
        self.waiter
            .round
            .jobs_wait_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
        self.ledger.lock().remove_encoding(&self.waiter);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn claims(scratch: u64) -> Vec<Claim> {
        vec![
            Claim::global(JOBS, 1, 1),
            Claim::global("file scratch", scratch, 64),
        ]
    }

    #[tokio::test(start_paused = true)]
    async fn m9_sole_encoder_publication_waits_behind_checkpoint() {
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let deadline = Instant::now() + Duration::from_secs(1);
        let request = |round: &Arc<EncodingRound>| {
            admit(&ledger, Some(round), claims(1), "binary artifact encoding")
        };
        for round in [
            EncodingRound::publication(deadline, None),
            EncodingRound::gc(deadline),
        ] {
            let cut = EncodingRound::new(deadline);
            let held = request(&cut).unwrap().acquire().await.unwrap();
            let waiting = request(&round).unwrap().acquire();
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            assert_eq!(waiters(&ledger), 0);
            let checkpoint = request(&cut).unwrap();
            drop(held);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            let grant = checkpoint.acquire().await.unwrap();
            assert_eq!(waiters(&ledger), 0);
            drop(grant);
            let lease = waiting.await.unwrap();
            assert_eq!(ledger.used(JOBS), 1);
            drop(lease);
        }
        let held = request(&EncodingRound::new(deadline))
            .unwrap()
            .acquire()
            .await
            .unwrap();
        let round = EncodingRound::publication(deadline, None);
        assert!(matches!(
            request(&round).unwrap().acquire().await,
            Err(EngineError::MaintenanceDeadline { .. })
        ));
        assert_eq!(Instant::now(), deadline);
        drop(held);
        assert_eq!(ledger.used(JOBS), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1a_optional_encoder_leaves_a_cut() {
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let deadline = Instant::now() + Duration::from_secs(2);
        let optional = EncodingRound::publication(deadline, None);
        let checkpoint = EncodingRound::new(deadline);
        let request = |round: &Arc<EncodingRound>| {
            admit(
                &ledger,
                Some(round),
                vec![
                    Claim::global(JOBS, 1, 2),
                    Claim::global("file scratch", 32, 64),
                    Claim::global("file temporary", 64, 128),
                    Claim::global("file metadata", 8, 16),
                ],
                "test",
            )
        };
        let parked = request(&optional).unwrap().acquire().await.unwrap();
        assert!(request(&optional).is_err());
        assert_eq!(waiters(&ledger), 0);
        let advancing = request(&checkpoint).unwrap().acquire().await.unwrap();
        assert_eq!(ledger.used(JOBS), 2);
        drop((parked, advancing));
        assert_eq!(ledger.used(JOBS), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn fifo_and_byte_limits_apply_to_the_same_grant() {
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let admit_fn = |round: Option<&Arc<EncodingRound>>, bytes| {
            admit(&ledger, round, claims(bytes), "test")
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        let holder = admit_fn(None, 32).unwrap().acquire().await.unwrap();
        let first = EncodingRound::new(deadline);
        let second = EncodingRound::new(deadline);
        let rejected = admit_fn(Some(&first), 65);
        assert!(
            matches!(rejected, Err(EngineError::ReservationRejected(e)) if e.dimension == "file scratch")
        );
        let one = admit_fn(Some(&first), 16).unwrap();
        assert!(matches!(
            admit_fn(Some(&first), 1),
            Err(EngineError::ResourceExhausted { .. })
        ));
        let two = admit_fn(Some(&second), 16).unwrap();
        assert!(matches!(
            admit_fn(Some(&EncodingRound::new(deadline)), 1),
            Err(EngineError::ResourceExhausted { .. })
        ));
        let two = two.acquire();
        tokio::pin!(two);
        drop(holder);
        assert!(
            matches!(admit_fn(None, 1), Err(EngineError::ReservationRejected(e)) if e.dimension == JOBS)
        );
        assert!(futures_util::poll!(&mut two).is_pending());
        time::advance(Duration::from_micros(37)).await;
        let mut held = one.acquire().await.unwrap();
        assert_eq!(first.jobs_wait_us(), 37);
        assert_eq!(second.jobs_wait_us(), 0);
        let retained = held.take("file scratch");
        assert!(futures_util::poll!(&mut two).is_pending());
        drop(held);
        time::advance(Duration::from_micros(13)).await;
        let last = two.await.unwrap();
        assert_eq!(second.jobs_wait_us(), 50);
        assert_eq!(first.jobs_wait_us(), 37);
        drop(last);
        assert!(
            matches!(admit_fn(Some(&second), 64), Err(EngineError::ReservationRejected(e)) if e.dimension == "file scratch" && e.available == 48)
        );
        drop(retained);
        assert_eq!(ledger.used(JOBS), 0);
        assert_eq!(ledger.used("file scratch"), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_and_cancellation_unlink_without_a_late_grant() {
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let admit_fn =
            |round: Option<&Arc<EncodingRound>>| admit(&ledger, round, claims(8), "test");
        let holder = admit_fn(None).unwrap().acquire().await.unwrap();
        let short = EncodingRound::new(Instant::now() + Duration::from_secs(1));
        let long = EncodingRound::new(Instant::now() + Duration::from_secs(5));
        let first = admit_fn(Some(&short)).unwrap();
        let cancelled = admit_fn(Some(&long)).unwrap();
        drop(cancelled);
        assert_eq!(waiters(&ledger), 1);
        let next = admit_fn(Some(&long)).unwrap();
        time::advance(Duration::from_secs(1)).await;
        drop(holder);
        assert!(matches!(
            admit_fn(None),
            Err(EngineError::ReservationRejected(_))
        ));
        let granted = next.acquire().await.unwrap();
        assert!(matches!(
            first.acquire().await,
            Err(EngineError::MaintenanceDeadline { .. })
        ));
        assert_eq!(waiters(&ledger), 0);
        time::advance(Duration::from_secs(5)).await;
        assert_eq!(ledger.used(JOBS), 1);
        drop(granted);
        assert_eq!(ledger.used(JOBS), 0);
    }
}
