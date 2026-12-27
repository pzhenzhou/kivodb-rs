//! Least-Attained-Service (LAS) CPU slot scheduler for concurrent queries.
//!
//! Heavy analytical scans and short PK or filtered queries share `kivodb-read`.
//! Each query accumulates its attained CPU time across bounded scan steps. When
//! CPU slots are contended, releasing a slot wakes the waiting query with the
//! smallest attained CPU time so short queries finish and vacate client slots
//! quickly without deadlocking downstream channels.
use std::cmp::Ordering as CmpOrdering;
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use arrow_array::RecordBatch;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::RecordBatchStream;
use futures_util::Stream;
use tokio::sync::oneshot;

use super::super::error::to_datafusion;
use crate::common::config::ThreadGroups;
use crate::domain::error::EngineError;
use crate::query::registry::Registration;

struct Waiter {
    attained_ns: u64,
    sequence: u64,
    sender: oneshot::Sender<SlotPermit>,
}

impl PartialEq for Waiter {
    fn eq(&self, other: &Self) -> bool {
        self.attained_ns == other.attained_ns && self.sequence == other.sequence
    }
}

impl Eq for Waiter {}

impl PartialOrd for Waiter {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for Waiter {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        // BinaryHeap is a max-heap; reverse so smallest attained_ns pops first.
        other
            .attained_ns
            .cmp(&self.attained_ns)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

struct SlotState {
    active: usize,
    next_sequence: u64,
    waiters: BinaryHeap<Waiter>,
}

/// Bounded CPU concurrency slots ordered by Least Attained Service.
pub(in crate::query) struct QueryCpuSlots {
    capacity: usize,
    state: Mutex<SlotState>,
}

struct SlotPermit {
    slots: Option<Arc<QueryCpuSlots>>,
}

impl SlotPermit {
    fn new(slots: Arc<QueryCpuSlots>) -> Self {
        Self { slots: Some(slots) }
    }

    fn disarm(mut self) {
        self.slots = None;
    }
}

impl Drop for SlotPermit {
    fn drop(&mut self) {
        if let Some(slots) = self.slots.take() {
            slots.release();
        }
    }
}

/// Active CPU turn for one bounded execution step. Never hold across cursor
/// channel sends or unrelated awaits that could wait on another query task.
#[must_use]
pub(in crate::query) struct CpuTurn {
    registration: Arc<Registration>,
    started: Instant,
    _permit: SlotPermit,
}

impl Drop for CpuTurn {
    fn drop(&mut self) {
        let elapsed_ns = u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.registration.record_attained_cpu_ns(elapsed_ns);
    }
}

impl QueryCpuSlots {
    pub(in crate::query) fn for_host(groups: ThreadGroups, host: usize) -> Arc<Self> {
        Self::new(
            groups
                .read
                .min(host.saturating_sub(groups.checkpoint).max(1)),
        )
    }

    pub(in crate::query) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            state: Mutex::new(SlotState {
                active: 0,
                next_sequence: 0,
                waiters: BinaryHeap::new(),
            }),
        })
    }

    /// Acquire one CPU turn, waking in lowest attained CPU time order when contended.
    pub(in crate::query) async fn acquire(
        self: &Arc<Self>,
        registration: &Arc<Registration>,
    ) -> Result<CpuTurn, EngineError> {
        if registration.is_cancelled() {
            return Err(registration.stop_reason());
        }
        let receiver = {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            if state.active < self.capacity && state.waiters.is_empty() {
                state.active += 1;
                return Ok(CpuTurn {
                    registration: registration.clone(),
                    started: Instant::now(),
                    _permit: SlotPermit::new(self.clone()),
                });
            }
            let (sender, receiver) = oneshot::channel();
            let sequence = state.next_sequence;
            state.next_sequence = state.next_sequence.wrapping_add(1);
            state.waiters.push(Waiter {
                attained_ns: registration.attained_cpu_ns(),
                sequence,
                sender,
            });
            receiver
        };
        let start = Instant::now();
        let permit = tokio::select! {
            biased;
            () = registration.cancelled() => Err(registration.stop_reason()),
            granted = receiver => granted.map_err(|_| poisoned()),
        };
        registration.record_slot_wait(start.elapsed());
        let permit = permit?;
        Ok(CpuTurn {
            registration: registration.clone(),
            started: Instant::now(),
            _permit: permit,
        })
    }

    /// Wrap a record-batch stream so each synchronous `poll_next` step runs under
    /// one LAS CPU turn and releases the turn immediately on `Pending` or `Ready`.
    /// Never holds a CPU slot across I/O waits or downstream channel sends.
    pub(in crate::query) fn gate_stream(
        self: &Arc<Self>,
        inner: SendableRecordBatchStream,
        registration: Arc<Registration>,
    ) -> SendableRecordBatchStream {
        Box::pin(LasGatedStream {
            schema: inner.schema(),
            inner,
            slots: self.clone(),
            registration,
            waiting: None,
        })
    }

    fn try_acquire_now(
        self: &Arc<Self>,
        registration: &Arc<Registration>,
    ) -> Result<Option<CpuTurn>, EngineError> {
        if registration.is_cancelled() {
            return Err(registration.stop_reason());
        }
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if state.active < self.capacity && state.waiters.is_empty() {
            state.active += 1;
            return Ok(Some(CpuTurn {
                registration: registration.clone(),
                started: Instant::now(),
                _permit: SlotPermit::new(self.clone()),
            }));
        }
        Ok(None)
    }

    fn release(self: &Arc<Self>) {
        loop {
            let next = {
                let Ok(mut state) = self.state.lock() else {
                    return;
                };
                let Some(waiter) = state.waiters.pop() else {
                    state.active = state.active.saturating_sub(1);
                    return;
                };
                waiter.sender
            };
            let permit = SlotPermit::new(self.clone());
            if let Err(returned) = next.send(permit) {
                returned.disarm();
                continue;
            }
            return;
        }
    }
}

fn poisoned() -> EngineError {
    EngineError::ComponentFailed {
        component: "query CPU slots",
        reason: "scheduler state unavailable".into(),
    }
}

type AcquireFuture = Pin<Box<dyn Future<Output = Result<CpuTurn, EngineError>> + Send>>;

struct LasGatedStream {
    schema: arrow_schema::SchemaRef,
    inner: SendableRecordBatchStream,
    slots: Arc<QueryCpuSlots>,
    registration: Arc<Registration>,
    waiting: Option<AcquireFuture>,
}

impl Stream for LasGatedStream {
    type Item = DataFusionResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        let turn = if let Some(waiting) = this.waiting.as_mut() {
            match waiting.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(turn)) => {
                    this.waiting = None;
                    turn
                }
                Poll::Ready(Err(error)) => {
                    this.waiting = None;
                    return Poll::Ready(Some(Err(to_datafusion(error))));
                }
            }
        } else {
            match this.slots.try_acquire_now(&this.registration) {
                Ok(Some(turn)) => turn,
                Ok(None) => {
                    let slots = this.slots.clone();
                    let registration = this.registration.clone();
                    let mut fut: AcquireFuture =
                        Box::pin(async move { slots.acquire(&registration).await });
                    match fut.as_mut().poll(cx) {
                        Poll::Pending => {
                            this.waiting = Some(fut);
                            return Poll::Pending;
                        }
                        Poll::Ready(Ok(turn)) => turn,
                        Poll::Ready(Err(error)) => {
                            return Poll::Ready(Some(Err(to_datafusion(error))));
                        }
                    }
                }
                Err(error) => return Poll::Ready(Some(Err(to_datafusion(error)))),
            }
        };
        let polled = Pin::new(&mut this.inner).poll_next(cx);
        drop(turn);
        polled
    }
}

impl RecordBatchStream for LasGatedStream {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::tests as query_tests;

    #[tokio::test]
    async fn host_budget_bounds_active_sql_turns() {
        use crate::common::config::ThreadConfig;

        let groups = ThreadConfig {
            total: 9,
            read_ratio: 0.67,
        }
        .groups()
        .unwrap();
        for (host, expected) in [(4, 3), (1, 1), (8, 4)] {
            let slots = QueryCpuSlots::for_host(groups, host);
            let query = query_tests::registration();
            let mut active = Vec::new();
            for _ in 0..expected {
                let mut turn = Box::pin(slots.acquire(&query));
                let Poll::Ready(Ok(turn)) = futures_util::poll!(&mut turn) else {
                    panic!("host budget underfilled");
                };
                active.push(turn);
            }
            let mut next = Box::pin(slots.acquire(&query));
            assert!(futures_util::poll!(&mut next).is_pending());
            drop(active.pop());
            assert!(matches!(futures_util::poll!(&mut next), Poll::Ready(Ok(_))));
        }
    }

    #[tokio::test]
    async fn pending_poll_releases_turn_and_records_wait() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures_util::StreamExt;

        let slots = QueryCpuSlots::new(1);
        let holder = query_tests::registration();
        let query = query_tests::registration();
        let first = slots.acquire(&holder).await.unwrap();
        let pending = RecordBatchStreamAdapter::new(
            Arc::new(arrow_schema::Schema::empty()),
            futures_util::stream::pending(),
        );
        let mut stream = slots.gate_stream(Box::pin(pending), query.clone());
        assert!(futures_util::poll!(stream.next()).is_pending());
        drop(first);
        assert!(futures_util::poll!(stream.next()).is_pending());
        assert!(query.metrics_sample().cpu_slot_wait_ns > 0);
        assert!(slots.try_acquire_now(&holder).unwrap().is_some());
    }

    #[tokio::test]
    async fn las_wakes_smallest_attained_cpu_query_first() {
        let slots = QueryCpuSlots::new(1);
        let holder = query_tests::registration();
        let heavy = query_tests::registration();
        let light = query_tests::registration();
        heavy.record_attained_cpu_ns(50_000_000);
        light.record_attained_cpu_ns(1_000);

        let first = slots.acquire(&holder).await.unwrap();
        let mut heavy_fut = Box::pin(slots.acquire(&heavy));
        assert!(futures_util::poll!(&mut heavy_fut).is_pending());
        let mut light_fut = Box::pin(slots.acquire(&light));
        assert!(futures_util::poll!(&mut light_fut).is_pending());

        drop(first);
        let light_turn = light_fut.await.unwrap();
        assert!(futures_util::poll!(&mut heavy_fut).is_pending());
        drop(light_turn);
        let _heavy_turn = heavy_fut.await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_leak_slot() {
        let slots = QueryCpuSlots::new(1);
        let holder = query_tests::registration();
        let cancelled = query_tests::registration();
        let next = query_tests::registration();
        next.record_attained_cpu_ns(10_000);

        let first = slots.acquire(&holder).await.unwrap();
        let mut cancelled_fut = Box::pin(slots.acquire(&cancelled));
        assert!(futures_util::poll!(&mut cancelled_fut).is_pending());
        let mut next_fut = Box::pin(slots.acquire(&next));
        assert!(futures_util::poll!(&mut next_fut).is_pending());

        cancelled.cancel();
        assert!(matches!(cancelled_fut.await, Err(EngineError::Cancelled)));

        drop(first);
        let next_turn = next_fut.await.unwrap();
        drop(next_turn);
        let final_turn = slots.acquire(&holder).await.unwrap();
        drop(final_turn);
    }
}
