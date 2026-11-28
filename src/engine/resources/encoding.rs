//! FIFO admission for encoding under the service ledger's slot and byte limits.
use std::collections::VecDeque;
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
}

impl EncodingRound {
    pub fn new(deadline: Instant) -> Arc<Self> {
        Arc::new(Self {
            deadline: Mutex::new(deadline),
        })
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
pub(super) struct Queue(VecDeque<Arc<Waiter>>);

impl Queue {
    pub(super) fn wake_front(&self) {
        if let Some(first) = self.0.front() {
            first.ready.notify_one();
        }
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
    claims: Vec<Claim>,
    phase: &'static str,
) -> Result<Admission, EngineError> {
    let mut transaction = ledger.lock();
    let slot = &claims[0];
    debug_assert_eq!(slot.key.dimension, JOBS);
    for claim in &claims {
        if claim.amount > claim.limit {
            return Err(refused(claim, transaction.available(claim), phase));
        }
    }
    let deadline = round
        .map(|owner| owner.deadline.lock().map(|d| *d).map_err(|_| failed()))
        .transpose()?;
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
    let waiter = Arc::new(Waiter {
        round: round.clone(),
        deadline,
        ready: Notify::new(),
    });
    transaction.enqueue_encoding(waiter.clone(), ledger.encoding_wait_limit)?;
    Ok(Admission::Queued(Waiting {
        ledger: ledger.clone(),
        waiter,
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
}

impl Admission {
    pub async fn acquire(self) -> Result<Lease, EngineError> {
        match self {
            Self::Granted(lease) => Ok(lease),
            Self::Queued(mut waiting) => waiting.acquire().await,
        }
    }
}

pub(crate) struct Waiting {
    ledger: Arc<Ledger>,
    waiter: Arc<Waiter>,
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
        let mut held = one.acquire().await.unwrap();
        let retained = held.take("file scratch");
        assert!(futures_util::poll!(&mut two).is_pending());
        drop(held);
        let last = two.await.unwrap();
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
