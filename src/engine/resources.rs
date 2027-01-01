//! One reservation ledger for service and history resource dimensions.
//! A lease releases capacity only when its last actual owner releases it.
pub(crate) mod arrow_memory;
pub(crate) mod encoding;
pub(crate) mod pressure;
pub(crate) mod upload;
pub(crate) mod write_credit;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::common::identity::TableHistory;
use crate::domain::error::{EngineError, ResourceRejection};

/// Opaque ownership of a resource charge, such as a `Lease`, a `Loan` or a
/// reservation. It exposes no ledger operation. Clones share the same charge,
/// and the charge is released when the last clone drops.
#[must_use]
#[derive(Clone)]
pub struct Retained {
    _resource: Arc<dyn Send + Sync>,
}
impl Retained {
    /// Take ownership of `resource` and share it from now on.
    pub fn new<T: Send + Sync + 'static>(resource: T) -> Self {
        Self {
            _resource: Arc::new(resource),
        }
    }

    /// Share a resource that other owners can already hold.
    pub fn from_arc<T: Send + Sync + 'static>(resource: Arc<T>) -> Self {
        Self {
            _resource: resource,
        }
    }
}
impl std::fmt::Debug for Retained {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Retained")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Key {
    pub dimension: &'static str,
    pub history: Option<TableHistory>,
}
#[derive(Clone, Debug)]
pub(crate) struct Claim {
    pub key: Key,
    pub amount: u64,
    pub limit: u64,
}
impl Claim {
    pub fn history(
        dimension: &'static str,
        history: &TableHistory,
        amount: u64,
        limit: u64,
    ) -> Self {
        Self {
            key: Key {
                dimension,
                history: Some(history.clone()),
            },
            amount,
            limit,
        }
    }

    pub fn global(dimension: &'static str, amount: u64, limit: u64) -> Self {
        Self {
            key: Key {
                dimension,
                history: None,
            },
            amount,
            limit,
        }
    }
}
#[derive(Debug)]
pub(crate) struct Ledger {
    state: Mutex<State>,
    encoding_wait_limit: usize,
    upload_metadata_bytes: u64,
    upload_wait_limit: usize,
}

impl Default for Ledger {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            encoding_wait_limit: 0,
            upload_metadata_bytes: (crate::common::config::COMPACTION_UPLOADS as u64) << 20,
            upload_wait_limit: 16,
        }
    }
}

#[derive(Default, Debug)]
struct State {
    charges: HashMap<Key, u64>,
    encoding: encoding::Queue,
    mandatory_encode_spans: usize,
    upload: upload::Queue,
    write_credit: write_credit::WriteCreditState,
}
/// A counter transaction. Callers can inspect usage and reserve atomically,
/// but cannot insert, remove, or change counters directly.
#[must_use]
pub(crate) struct Transaction<'a> {
    ledger: &'a Ledger,
    state: MutexGuard<'a, State>,
}
impl Transaction<'_> {
    pub(crate) fn register_write_table(&mut self, identity: TableHistory) {
        self.state.write_credit.register_table(identity);
    }

    pub fn available(&self, claim: &Claim) -> u64 {
        claim
            .limit
            .saturating_sub(self.get(&claim.key).copied().unwrap_or(0))
    }

    pub fn get(&self, key: &Key) -> Option<&u64> {
        self.state.charges.get(key)
    }

    pub(super) fn claims_fit(&self, claims: &[Claim]) -> bool {
        claims
            .iter()
            .all(|claim| claim.amount <= self.available(claim))
    }

    fn expire_encoding(&mut self, now: tokio::time::Instant) {
        self.state.encoding.expire(now);
    }

    fn encoding_released(&self) -> tokio::sync::futures::OwnedNotified {
        self.state.encoding.released()
    }

    fn encoding_empty(&self) -> bool {
        self.state.encoding.is_empty()
    }

    fn enqueue_encoding(
        &mut self,
        waiter: Arc<encoding::Waiter>,
        limit: usize,
    ) -> Result<(), EngineError> {
        self.state.encoding.enqueue(waiter, limit)
    }

    fn is_encoding_front(&self, waiter: &Arc<encoding::Waiter>) -> bool {
        self.state.encoding.is_front(waiter)
    }

    fn remove_encoding(&mut self, waiter: &Arc<encoding::Waiter>) {
        self.state.encoding.remove(waiter);
    }

    #[cfg(test)]
    fn encoding_len(&self) -> usize {
        self.state.encoding.len()
    }

    fn expire_upload(&mut self, now: tokio::time::Instant) {
        self.state.upload.expire(now);
    }

    fn upload_empty(&self) -> bool {
        self.state.upload.is_empty()
    }

    fn enqueue_upload(
        &mut self,
        waiter: Arc<upload::Waiter>,
        limit: usize,
    ) -> Result<(), EngineError> {
        self.state.upload.enqueue(waiter, limit)
    }

    fn is_upload_front(&self, waiter: &Arc<upload::Waiter>) -> bool {
        self.state.upload.is_front(waiter)
    }

    fn remove_upload(&mut self, waiter: &Arc<upload::Waiter>) {
        self.state.upload.remove(waiter);
    }

    #[cfg(test)]
    fn upload_len(&self) -> usize {
        self.state.upload.len()
    }
}
/// Keep paced work out of gaps between artifacts of a mandatory checkpoint.
pub(crate) struct MandatoryEncode<'a>(&'a Ledger);

impl Drop for MandatoryEncode<'_> {
    fn drop(&mut self) {
        let mut tx = self.0.lock();
        tx.state.mandatory_encode_spans -= 1;
        if tx.state.mandatory_encode_spans == 0 && tx.encoding_empty() {
            tx.state.encoding.wake_front();
        }
    }
}

impl Ledger {
    pub(crate) fn enter_mandatory_encode(&self) -> MandatoryEncode<'_> {
        self.lock().state.mandatory_encode_spans += 1;
        MandatoryEncode(self)
    }

    /// Only mandatory encoders enter the FIFO. An expired reservation
    /// must not displace an active optional encoder.
    pub(crate) fn mandatory_encoder_waiting(&self) -> bool {
        let mut tx = self.lock();
        tx.expire_encoding(tokio::time::Instant::now());
        !tx.encoding_empty()
    }

    #[cfg(test)]
    pub(crate) fn with_encoding_wait_limit(limit: usize) -> Self {
        Self {
            encoding_wait_limit: limit,
            ..Self::default()
        }
    }

    pub(crate) fn with_upload_limits(
        mut self,
        upload_metadata_bytes: u64,
        upload_wait_limit: usize,
    ) -> Self {
        self.upload_metadata_bytes = upload_metadata_bytes;
        self.upload_wait_limit = upload_wait_limit;
        self
    }

    pub(crate) fn upload_metadata_bytes(&self) -> u64 {
        self.upload_metadata_bytes
    }

    pub(crate) fn upload_wait_limit(&self) -> usize {
        self.upload_wait_limit
    }

    pub(crate) fn with_write_credit(
        encoding_wait_limit: usize,
        credit: write_credit::WriteCreditConfig,
    ) -> Self {
        Self {
            state: Mutex::new(State {
                charges: HashMap::new(),
                encoding: encoding::Queue::default(),
                mandatory_encode_spans: 0,
                upload: upload::Queue::default(),
                write_credit: write_credit::WriteCreditState::new(credit),
            }),
            encoding_wait_limit,
            ..Self::default()
        }
    }

    pub(crate) fn credit_changes(&self) -> Arc<tokio::sync::Notify> {
        self.lock().state.write_credit.changes()
    }

    pub(crate) fn credit_pressure(&self, id: &TableHistory, selected: u64) -> bool {
        self.lock().state.write_credit.pressure(id, selected)
    }

    pub(crate) fn credit_demand(
        &self,
    ) -> Option<(write_credit::CreditDemand, Vec<write_credit::Borrower>)> {
        let mut tx = self.lock();
        let state = &mut *tx.state;
        state
            .write_credit
            .demand(&mut state.charges, tokio::time::Instant::now())
    }

    pub(crate) fn register_write_table(&self, identity: TableHistory) {
        self.lock().register_write_table(identity);
    }

    pub(crate) fn unregister_write_table(&self, identity: &TableHistory, reason: EngineError) {
        let mut tx = self.lock();
        let state = &mut *tx.state;
        state
            .write_credit
            .unregister_table(identity, reason, &mut state.charges);
    }

    #[cfg(test)]
    pub(crate) fn write_credit_snapshot(
        &self,
        identity: &TableHistory,
    ) -> write_credit::CreditSnapshot {
        self.lock().state.write_credit.snapshot_for_test(identity)
    }

    /// Acquire before a history gate. The guard only checks or moves counters.
    pub fn lock(&self) -> Transaction<'_> {
        Transaction {
            ledger: self,
            state: self.state.lock().unwrap_or_else(|e| e.into_inner()),
        }
    }

    pub fn reserve(
        self: &Arc<Self>,
        transaction: &mut Transaction<'_>,
        claims: Vec<Claim>,
        phase: &'static str,
    ) -> Result<Lease, EngineError> {
        assert!(
            std::ptr::eq(self.as_ref(), transaction.ledger),
            "reservation ledger mismatch"
        );
        // Validate the whole vector before modifying any counter. Callers use
        // one claim per key so a dimension is never sold twice in one vector.
        for (index, claim) in claims.iter().enumerate() {
            if claims[..index].iter().any(|c| c.key == claim.key) {
                return Err(EngineError::InvalidInput {
                    reason: "duplicate reservation dimension".into(),
                });
            }
            let available = transaction.available(claim);
            if claim.amount > available {
                return Err(EngineError::ReservationRejected(Arc::new(
                    ResourceRejection {
                        dimension: claim.key.dimension,
                        history: claim.key.history.clone(),
                        required: claim.amount,
                        available,
                        limit: claim.limit,
                        phase,
                    },
                )));
            }
        }
        if let Some((history, required)) = write_credit::credit_bytes_for_claims(&claims) {
            match transaction.try_admission(
                &history,
                &claims,
                required,
                phase,
                tokio::time::Instant::now(),
            )? {
                write_credit::Immediate::Granted => {
                    return Ok(Lease::from_reserved(self.clone(), claims));
                }
                write_credit::Immediate::Blocked { table_limit } => {
                    return Err(EngineError::ReservationRejected(Arc::new(
                        ResourceRejection {
                            dimension: "write credit",
                            available: transaction.available_write_credit(&history),
                            history: Some(history),
                            required,
                            limit: table_limit,
                            phase,
                        },
                    )));
                }
            }
        }
        for claim in &claims {
            *transaction
                .state
                .charges
                .entry(claim.key.clone())
                .or_default() += claim.amount;
        }
        Ok(Lease::from_reserved(self.clone(), claims))
    }

    #[cfg(test)]
    pub fn used(&self, dimension: &'static str) -> u64 {
        self.lock()
            .get(&Key {
                dimension,
                history: None,
            })
            .copied()
            .unwrap_or(0)
    }
}
#[must_use]
#[derive(Debug)]
pub(crate) struct Lease {
    ledger: Arc<Ledger>,
    claims: Mutex<Vec<Claim>>,
}

/// A named capacity in the service ledger. This contains no separate counters.
pub(crate) struct Pool {
    ledger: Arc<Ledger>,
    dimension: &'static str,
    limit: u64,
}
impl Pool {
    pub fn new(ledger: Arc<Ledger>, dimension: &'static str, limit: u64) -> Self {
        Self {
            ledger,
            dimension,
            limit,
        }
    }

    pub fn available_permits(&self) -> usize {
        let used = self
            .ledger
            .lock()
            .get(&Key {
                dimension: self.dimension,
                history: None,
            })
            .copied()
            .unwrap_or(0);
        self.limit.saturating_sub(used) as usize
    }
}
impl Lease {
    pub(super) fn from_reserved(ledger: Arc<Ledger>, claims: Vec<Claim>) -> Self {
        Self {
            ledger,
            claims: Mutex::new(claims),
        }
    }

    /// Return a split lease to its original owner without releasing ledger capacity.
    pub(crate) fn merge(&mut self, other: Self) {
        assert!(Arc::ptr_eq(&self.ledger, &other.ledger));
        let mut mine = self.claims.lock().unwrap_or_else(|e| e.into_inner());
        let mut theirs = other.claims.lock().unwrap_or_else(|e| e.into_inner());
        for claim in theirs.drain(..) {
            let target = mine
                .iter_mut()
                .find(|c| c.key == claim.key)
                .expect("split lease dimension");
            target.amount += claim.amount;
        }
    }

    /// Divide an existing reservation without an intervening release.
    pub fn split_amount(&self, dimension: &'static str, amount: u64) -> Self {
        let mut mine = self.claims.lock().unwrap_or_else(|e| e.into_inner());
        let mut claims = Vec::new();
        for claim in mine.iter_mut().filter(|c| c.key.dimension == dimension) {
            assert!(amount <= claim.amount, "split exceeds reservation");
            let mut part = claim.clone();
            part.amount = amount;
            claim.amount -= amount;
            claims.push(part);
        }
        Self {
            ledger: self.ledger.clone(),
            claims: Mutex::new(claims),
        }
    }

    pub fn amount(&self, dimension: &'static str) -> u64 {
        self.claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|c| c.key.dimension == dimension)
            .map(|c| c.amount)
            .max()
            .unwrap_or(0)
    }

    /// Move ownership without returning capacity to the ledger.
    pub fn take(&mut self, dimension: &'static str) -> Self {
        self.take_many(&[dimension])
    }

    pub fn take_many(&self, dimensions: &[&'static str]) -> Self {
        let mut mine = self.claims.lock().unwrap_or_else(|e| e.into_inner());
        let mut taken = Vec::new();
        let mut kept = Vec::new();
        for claim in mine.drain(..) {
            if dimensions.contains(&claim.key.dimension) {
                taken.push(claim);
            } else {
                kept.push(claim);
            }
        }
        *mine = kept;
        Self {
            ledger: self.ledger.clone(),
            claims: Mutex::new(taken),
        }
    }

    /// Release excess capacity above `max_amount` for `dimension` through a shared lease.
    /// Never increases a reservation and cannot fail.
    pub fn shrink(&self, dimension: &'static str, max_amount: u64) {
        let mut mine = self.claims.lock().unwrap_or_else(|e| e.into_inner());
        let mut transaction = self.ledger.lock();
        let state = &mut *transaction.state;
        let mut released_table: Option<TableHistory> = None;
        let mut any_write_released = false;
        for claim in mine.iter_mut().filter(|c| c.key.dimension == dimension) {
            if max_amount < claim.amount {
                let delta = claim.amount - max_amount;
                let used = state.charges.get_mut(&claim.key).expect("live reservation");
                *used -= delta;
                if *used == 0 {
                    state.charges.remove(&claim.key);
                }
                if write_credit::is_write_credit_key(&claim.key)
                    && let Some(history) = &claim.key.history
                {
                    state.write_credit.release_bytes(history, delta);
                    released_table = Some(history.clone());
                    any_write_released = true;
                } else if is_write_dimension(claim.key.dimension) {
                    any_write_released = true;
                }
                claim.amount = max_amount;
            }
        }
        if any_write_released {
            state.write_credit.wake_waiters(
                &mut state.charges,
                released_table.as_ref(),
                tokio::time::Instant::now(),
            );
        }
    }

    fn poisoned_claims() -> EngineError {
        EngineError::ComponentFailed {
            component: "reservation ledger",
            reason: "lease claims poisoned".into(),
        }
    }

    pub fn resize(
        &mut self,
        dimension: &'static str,
        amount: u64,
        phase: &'static str,
    ) -> Result<(), EngineError> {
        let mine = self
            .claims
            .get_mut()
            .map_err(|_| Lease::poisoned_claims())?;
        let mut tx = self.ledger.lock();
        let targets = [(dimension, amount)];
        if let Some(short) = tx.reserve_resize(mine, &targets, phase)? {
            return Err(EngineError::ReservationRejected(Arc::new(short)));
        }
        tx.apply_resize(mine, &targets);
        Ok(())
    }
}

impl Transaction<'_> {
    /// Validate all dimensions before charging the net retained change.
    /// Only a credit shortfall can be deferred by the write owner.
    fn reserve_resize(
        &mut self,
        mine: &[Claim],
        targets: &[(&'static str, u64)],
        phase: &'static str,
    ) -> Result<Option<ResourceRejection>, EngineError> {
        let mut history = None;
        let mut before = 0;
        let mut after = 0;
        for &(dimension, amount) in targets {
            for claim in mine.iter().filter(|c| c.key.dimension == dimension) {
                let used = self.get(&claim.key).copied().unwrap_or(0);
                let available = claim.limit.saturating_sub(used - claim.amount);
                if amount > available {
                    return Err(EngineError::ReservationRejected(Arc::new(
                        ResourceRejection {
                            dimension,
                            history: claim.key.history.clone(),
                            required: amount,
                            available,
                            limit: claim.limit,
                            phase,
                        },
                    )));
                }
                if write_credit::is_write_credit_key(&claim.key) {
                    history = claim.key.history.as_ref();
                    before += claim.amount;
                    after += amount;
                }
            }
        }
        if let Some(id) = history {
            if after < before {
                self.state.write_credit.release_bytes(id, before - after);
            } else if after > before
                && let Err((available, limit)) =
                    self.state.write_credit.try_charge(id, after - before)
            {
                return Ok(Some(ResourceRejection {
                    dimension: "write credit",
                    history: Some(id.clone()),
                    required: after - before,
                    available,
                    limit,
                    phase,
                }));
            }
        }
        Ok(None)
    }

    fn apply_resize(&mut self, mine: &mut [Claim], targets: &[(&'static str, u64)]) {
        let state = &mut *self.state;
        let mut released_table = None;
        let mut any_write_released = false;
        let mut any_upload_released = false;
        for claim in mine {
            let dimension = claim.key.dimension;
            let Some(&(_, amount)) = targets.iter().find(|(d, _)| *d == dimension) else {
                continue;
            };
            let used = state.charges.entry(claim.key.clone()).or_default();
            *used = *used - claim.amount + amount;
            if *used == 0 {
                state.charges.remove(&claim.key);
            }
            if amount < claim.amount {
                if write_credit::is_write_credit_key(&claim.key) {
                    released_table = claim.key.history.as_ref();
                }
                any_write_released |= is_write_dimension(dimension);
                any_upload_released |= matches!(dimension, upload::BYTES | upload::METADATA);
            }
            claim.amount = amount;
        }
        if any_upload_released {
            state.upload.wake_front();
        }
        if any_write_released {
            state.write_credit.wake_waiters(
                &mut state.charges,
                released_table,
                tokio::time::Instant::now(),
            );
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mine = self.claims.get_mut().unwrap_or_else(|e| e.into_inner());
        if mine.is_empty() {
            return;
        }
        let mut transaction = self.ledger.lock();
        let state = &mut *transaction.state;
        let mut released_table: Option<TableHistory> = None;
        let mut any_write_released = false;
        for claim in mine.iter() {
            if claim.amount == 0 {
                continue;
            }
            let used = state.charges.get_mut(&claim.key).expect("live reservation");
            *used -= claim.amount;
            if *used == 0 {
                state.charges.remove(&claim.key);
            }
            if write_credit::is_write_credit_key(&claim.key)
                && let Some(history) = &claim.key.history
            {
                state.write_credit.release_bytes(history, claim.amount);
                released_table = Some(history.clone());
                any_write_released = true;
            } else if is_write_dimension(claim.key.dimension) {
                any_write_released = true;
            }
        }
        if mine
            .iter()
            .any(|claim| claim.key.dimension == encoding::JOBS && claim.amount > 0)
        {
            state.encoding.wake_front();
        }
        if mine.iter().any(|claim| {
            matches!(claim.key.dimension, upload::BYTES | upload::METADATA) && claim.amount > 0
        }) {
            state.upload.wake_front();
        }
        if any_write_released {
            state.write_credit.wake_waiters(
                &mut state.charges,
                released_table.as_ref(),
                tokio::time::Instant::now(),
            );
        }
    }
}

fn is_write_dimension(dimension: &str) -> bool {
    matches!(
        dimension,
        "accepted requests"
            | "accepted bytes"
            | write_credit::RAW_RETAINED
            | write_credit::Q_RETAINED
    )
}

/// A service completion reservation divided among actual workers. Its lease is
/// the only counter; borrowing does not reserve the same bytes a second time.
#[derive(Debug)]
pub(crate) struct ReservedPool {
    lease: Mutex<Lease>,
    dimension: &'static str,
    capacity: u64,
    changed: tokio::sync::watch::Sender<u64>,
}
#[must_use]
#[derive(Debug)]
pub(crate) struct Loan {
    lease: Option<Lease>,
    pool: Arc<ReservedPool>,
}
impl ReservedPool {
    #[cfg(test)]
    pub(crate) fn waiting_borrows(&self) -> usize {
        self.changed.receiver_count()
    }

    pub(crate) fn available_bytes(&self) -> Result<u64, EngineError> {
        self.lease
            .lock()
            .map(|lease| lease.amount(self.dimension))
            .map_err(|_| EngineError::ComponentFailed {
                component: "reserved pool",
                reason: "poisoned capacity".into(),
            })
    }

    pub fn try_borrow(self: &Arc<Self>, bytes: u64) -> Result<Loan, EngineError> {
        let lease = self.lease.lock().unwrap_or_else(|e| e.into_inner());
        if lease.amount(self.dimension) < bytes {
            return Err(EngineError::ResourceExhausted {
                resource: self.dimension,
            });
        }
        Ok(Loan {
            lease: Some(lease.split_amount(self.dimension, bytes)),
            pool: self.clone(),
        })
    }

    pub fn new(lease: Lease, dimension: &'static str) -> Arc<Self> {
        Arc::new(Self {
            capacity: lease.amount(dimension),
            lease: Mutex::new(lease),
            dimension,
            changed: tokio::sync::watch::channel(0).0,
        })
    }

    pub async fn borrow(self: &Arc<Self>, bytes: u64) -> Result<Loan, EngineError> {
        if bytes > self.capacity {
            return Err(EngineError::ResourceExhausted {
                resource: self.dimension,
            });
        }
        let mut changed = self.changed.subscribe();
        loop {
            {
                let lease = self.lease.lock().unwrap_or_else(|e| e.into_inner());
                if lease.amount(self.dimension) >= bytes {
                    return Ok(Loan {
                        lease: Some(lease.split_amount(self.dimension, bytes)),
                        pool: self.clone(),
                    });
                }
            }
            changed.changed().await.map_err(|_| EngineError::Closed)?;
        }
    }
}
impl Drop for Loan {
    fn drop(&mut self) {
        self.pool
            .lease
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .merge(self.lease.take().unwrap());
        self.pool.changed.send_modify(|n| *n = n.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_zero_resize_and_concurrent_reservations_conserve_capacity() {
        let ledger = Arc::new(Ledger::default());
        let first = ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("bytes", 8, 8)],
                "test",
            )
            .unwrap();
        let second = first.split_amount("bytes", 8);
        drop(first);
        assert_eq!(ledger.used("bytes"), 8);
        drop(second);
        let mut zero = ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("bytes", 0, 8)],
                "test",
            )
            .unwrap();
        let other_zero = ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("bytes", 0, 8)],
                "test",
            )
            .unwrap();
        drop(other_zero);
        zero.resize("bytes", 8, "expand").unwrap();
        assert!(zero.resize("bytes", 9, "expand").is_err());
        assert_eq!(ledger.used("bytes"), 8);
        drop(zero);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..1000 {
                        let reserved = ledger.reserve(
                            &mut ledger.lock(),
                            vec![Claim::global("bytes", 1, 8)],
                            "race",
                        );
                        if let Ok(lease) = reserved {
                            assert!(ledger.used("bytes") <= 8);
                            drop(lease);
                        }
                    }
                });
            }
        });
        assert_eq!(ledger.used("bytes"), 0);
    }

    #[test]
    fn vector_failure_rolls_back_and_last_owner_releases() {
        let ledger = Arc::new(Ledger::default());
        let lease = ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("slots", 1, 2), Claim::global("bytes", 8, 10)],
                "submit",
            )
            .unwrap();
        let result = ledger.reserve(
            &mut ledger.lock(),
            vec![Claim::global("slots", 1, 2), Claim::global("bytes", 3, 10)],
            "submit",
        );
        assert!(
            matches!(result, Err(EngineError::ReservationRejected(e)) if e.dimension == "bytes" && e.available == 2)
        );
        assert_eq!(ledger.used("slots"), 1);
        let owner = Arc::new(lease);
        let observer = owner.clone();
        drop(owner);
        assert_eq!(ledger.used("bytes"), 8);
        drop(observer);
        assert_eq!(ledger.used("slots"), 0);
        assert_eq!(ledger.used("bytes"), 0);
    }
}

/// A shared, non-renewable work allowance. Charge before dispatch, including retries.
#[derive(Debug)]
pub(crate) struct WorkLimit {
    remaining: std::sync::atomic::AtomicU64,
    resource: &'static str,
}
impl WorkLimit {
    pub fn new(resource: &'static str, limit: u64) -> Self {
        Self {
            remaining: std::sync::atomic::AtomicU64::new(limit),
            resource,
        }
    }

    /// A later phase can lower the remaining allowance but cannot refill it.
    pub(crate) fn tighten(&self, remaining: u64) {
        self.remaining
            .fetch_min(remaining, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn charge(&self, amount: u64) -> Result<(), EngineError> {
        self.remaining
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |remaining| remaining.checked_sub(amount),
            )
            .map(|_| ())
            .map_err(|_| EngineError::ResourceExhausted {
                resource: self.resource,
            })
    }
}
