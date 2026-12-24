//! Bounded FIFO admission for file uploads under shared byte and metadata limits.
use std::collections::VecDeque;
use std::sync::Arc;

use tokio::sync::Notify;
use tokio::time::{self, Instant};

use super::{Claim, Lease, Ledger};
use crate::domain::error::{EngineError, ResourceRejection};

pub(crate) const BYTES: &str = "file upload";
pub(crate) const METADATA: &str = "file upload metadata";

fn expired() -> EngineError {
    EngineError::MaintenanceDeadline {
        phase: "file upload admission",
    }
}

#[derive(Debug)]
pub(super) struct Waiter {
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
        if self.0.len() >= limit {
            return Err(EngineError::ResourceExhausted {
                resource: "upload waiters",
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

/// Keep a transport ticket and half the byte window available for a cut.
/// A speculative upload must not block the checkpoint at the FIFO head.
pub(crate) fn file(
    ledger: &Arc<Ledger>,
    deadline: Option<Instant>,
    bytes: u64,
    limit: u64,
    optional: bool,
) -> Result<Admission, EngineError> {
    const TICKET: u64 = 1 << 20;
    if deadline.is_some_and(|end| end <= Instant::now()) {
        return Err(expired());
    }
    let metadata = ledger.upload_metadata_bytes();
    let (deadline, limit, metadata) = if optional {
        (None, limit / 2, metadata.saturating_sub(TICKET))
    } else {
        (deadline, limit, metadata)
    };
    admit(
        ledger,
        deadline,
        vec![
            Claim::global(BYTES, bytes, limit),
            Claim::global(METADATA, TICKET, metadata),
        ],
        "data upload",
    )
}

/// Reserve upload byte and metadata capacity atomically, or enqueue a bounded
/// FIFO waiter when `deadline` is provided.
///
/// - Any single claim exceeding its limit fails immediately with `ReservationRejected`.
/// - Callers without a `deadline` never wait and keep immediate rejection semantics.
/// - Callers with a `deadline` wait in FIFO order and return `MaintenanceDeadline`
///   (`RetryClass::Transient`) if the deadline elapses before both claims fit.
pub(crate) fn admit(
    ledger: &Arc<Ledger>,
    deadline: Option<Instant>,
    claims: Vec<Claim>,
    phase: &'static str,
) -> Result<Admission, EngineError> {
    let mut transaction = ledger.lock();
    for claim in &claims {
        if claim.amount > claim.limit {
            return Err(refused(claim, transaction.available(claim), phase));
        }
    }
    let now = Instant::now();
    if deadline.is_some_and(|end| end <= now) {
        return Err(expired());
    }
    transaction.expire_upload(now);
    if transaction.upload_empty() && transaction.claims_fit(&claims) {
        return ledger
            .reserve(&mut transaction, claims, phase)
            .map(Admission::Granted);
    }
    let Some(deadline) = deadline else {
        let blocked = claims
            .iter()
            .find(|claim| claim.amount > transaction.available(claim))
            .unwrap_or(&claims[0]);
        return Err(refused(blocked, transaction.available(blocked), phase));
    };
    let waiter = Arc::new(Waiter {
        deadline,
        ready: Notify::new(),
    });
    transaction.enqueue_upload(waiter.clone(), ledger.upload_wait_limit())?;
    Ok(Admission::Queued(Waiting {
        ledger: ledger.clone(),
        waiter,
        claims,
        phase,
    }))
}

#[cfg(test)]
pub(crate) fn waiters(ledger: &Ledger) -> usize {
    ledger.lock().upload_len()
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
                transaction.expire_upload(now);
                if now >= self.waiter.deadline {
                    return Err(expired());
                }
                if transaction.is_upload_front(&self.waiter) && transaction.claims_fit(&self.claims)
                {
                    let claims = std::mem::take(&mut self.claims);
                    transaction.remove_upload(&self.waiter);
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
        self.ledger.lock().remove_upload(&self.waiter);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn claims(bytes: u64, byte_limit: u64, meta_limit: u64) -> Vec<Claim> {
        vec![
            Claim::global(BYTES, bytes, byte_limit),
            Claim::global(METADATA, 1, meta_limit),
        ]
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s1a_upload_reserves_a_cut_without_head_of_line_blocking() {
        let ledger = Arc::new(Ledger::default());
        let deadline = Some(Instant::now() + Duration::from_secs(1));
        let held = file(&ledger, deadline, 32, 64, true)
            .unwrap()
            .acquire()
            .await
            .unwrap();
        assert!(file(&ledger, deadline, 1, 64, true).is_err());
        assert_eq!(waiters(&ledger), 0);
        let cut = file(&ledger, deadline, 32, 64, false)
            .unwrap()
            .acquire()
            .await
            .unwrap();
        assert_eq!(ledger.used(BYTES), 64);
        drop((held, cut));
        assert_eq!(ledger.used(METADATA), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn fifo_admission_enforces_bytes_and_metadata_atomically() {
        let ledger = Arc::new(Ledger::default().with_upload_limits(2, 4));
        let deadline = Instant::now() + Duration::from_secs(10);

        // Single oversize object rejects immediately with ReservationRejected.
        assert!(matches!(
            admit(&ledger, Some(deadline), claims(101, 100, 2), "test"),
            Err(EngineError::ReservationRejected(e)) if e.dimension == BYTES
        ));

        // Hold 70/100 bytes and 1/2 metadata slots.
        let held = admit(&ledger, Some(deadline), claims(70, 100, 2), "test")
            .unwrap()
            .acquire()
            .await
            .unwrap();

        // Waiter 1 needs 60 bytes (does not fit: 30 available) -> queued.
        let w1 = admit(&ledger, Some(deadline), claims(60, 100, 2), "test").unwrap();
        // Waiter 2 needs 20 bytes (would fit bytes & meta, but FIFO keeps it behind w1).
        let w2 = admit(&ledger, Some(deadline), claims(20, 100, 2), "test").unwrap();
        // No-deadline caller fails immediately while queue is non-empty.
        assert!(matches!(
            admit(&ledger, None, claims(10, 100, 2), "test"),
            Err(EngineError::ReservationRejected(_))
        ));

        let f1 = w1.acquire();
        let f2 = w2.acquire();
        tokio::pin!(f1);
        tokio::pin!(f2);
        assert!(futures_util::poll!(&mut f1).is_pending());
        assert!(futures_util::poll!(&mut f2).is_pending());

        // Releasing held (70 bytes) frees 100/100 bytes -> w1 acquires (60), cascades wake to w2 (20).
        drop(held);
        let l1 = f1.await.unwrap();
        let l2 = f2.await.unwrap();
        assert_eq!(ledger.used(BYTES), 80);
        assert_eq!(ledger.used(METADATA), 2);
        drop((l1, l2));
        assert_eq!(ledger.used(BYTES), 0);
        assert_eq!(ledger.used(METADATA), 0);
        assert_eq!(waiters(&ledger), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_and_drop_cancellation_wake_next_waiter() {
        let ledger = Arc::new(Ledger::default().with_upload_limits(1, 3));
        let held = admit(
            &ledger,
            Some(Instant::now() + Duration::from_secs(10)),
            claims(10, 100, 1),
            "test",
        )
        .unwrap()
        .acquire()
        .await
        .unwrap();

        let short = admit(
            &ledger,
            Some(Instant::now() + Duration::from_secs(1)),
            claims(10, 100, 1),
            "test",
        )
        .unwrap();
        let cancelled = admit(
            &ledger,
            Some(Instant::now() + Duration::from_secs(5)),
            claims(10, 100, 1),
            "test",
        )
        .unwrap();
        let survivor = admit(
            &ledger,
            Some(Instant::now() + Duration::from_secs(5)),
            claims(10, 100, 1),
            "test",
        )
        .unwrap();
        // Queue limit reached (3).
        assert!(matches!(
            admit(
                &ledger,
                Some(Instant::now() + Duration::from_secs(5)),
                claims(10, 100, 1),
                "test",
            ),
            Err(EngineError::ResourceExhausted {
                resource: "upload waiters"
            })
        ));

        drop(cancelled);
        assert_eq!(waiters(&ledger), 2);
        time::advance(Duration::from_secs(1)).await;
        drop(held);

        let granted = survivor.acquire().await.unwrap();
        assert!(matches!(
            short.acquire().await,
            Err(EngineError::MaintenanceDeadline {
                phase: "file upload admission"
            })
        ));
        drop(granted);
        assert_eq!(waiters(&ledger), 0);
        assert_eq!(ledger.used(BYTES), 0);
        assert_eq!(ledger.used(METADATA), 0);
    }
}
