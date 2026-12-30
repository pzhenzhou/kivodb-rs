//! Process-wide credit-based write backpressure pool (exclusive + floating credits).
//!
//! All state lives under `Ledger`'s `std::sync::Mutex` (LockRank 0).
//! Waiting writers block asynchronously outside the mutex with a bounded
//! raw-byte waiter cap (`W_wait`) and RAII cancellation safety.
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::{self, Instant};

use super::{Claim, Key, Lease, Ledger, Transaction};
use crate::common::identity::TableHistory;
use crate::domain::error::{EngineError, ResourceRejection};

pub(crate) const RAW_RETAINED: &str = "raw retained";
pub(crate) const Q_RETAINED: &str = "Q retained";

/// Returns the total write-credit bytes represented by history-scoped retained
/// claims in `claims`. Every live `"raw retained"` and history `"Q retained"`
/// byte maps 1:1 to `WriteCreditState` so splits (`Lease::take`) and shrinks
/// (`Lease::shrink` / `Lease::resize`) never drift.
pub(super) fn credit_bytes_for_claims(claims: &[Claim]) -> Option<(TableHistory, u64)> {
    let mut history: Option<TableHistory> = None;
    let mut total = 0u64;
    for claim in claims {
        if is_write_credit_key(&claim.key)
            && let Some(id) = &claim.key.history
        {
            history.get_or_insert_with(|| id.clone());
            total = total.saturating_add(claim.amount);
        }
    }
    history.map(|id| (id, total))
}

pub(super) fn is_write_credit_key(key: &Key) -> bool {
    key.history.is_some() && matches!(key.dimension, RAW_RETAINED | Q_RETAINED)
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct WriteCreditConfig {
    pub total_write_limit: u64,
    pub exclusive_pool_limit: u64,
    pub exclusive_per_table_cap: u64,
    pub wait_bytes_limit: u64,
}

impl WriteCreditConfig {
    pub(crate) fn from_limits(
        total_write_limit: u64,
        max_open_logs: usize,
        wait_bytes_limit: u64,
    ) -> Self {
        let exclusive_pool_limit = total_write_limit / 5;
        let logs = (max_open_logs.max(1)) as u64;
        let exclusive_per_table_cap = (8 << 20).min(exclusive_pool_limit / logs);
        Self {
            total_write_limit,
            exclusive_pool_limit,
            exclusive_per_table_cap,
            wait_bytes_limit,
        }
    }
}

type GrantReceiver = oneshot::Receiver<Result<Vec<Claim>, EngineError>>;

#[derive(Debug)]
struct WriteWaiter {
    id: u64,
    credit_needed: u64,
    raw_bytes: u64,
    claims: Vec<Claim>,
    deadline: Instant,
    grant: oneshot::Sender<Result<Vec<Claim>, EngineError>>,
}

#[derive(Debug)]
struct TableCredit {
    exclusive_limit: u64,
    exclusive_used: u64,
    floating_used: u64,
    closed: bool,
    waiters: VecDeque<WriteWaiter>,
}

impl TableCredit {
    fn excl_avail(&self) -> u64 {
        self.exclusive_limit.saturating_sub(self.exclusive_used)
    }

    fn charge(&mut self, amount: u64, floating_used: &mut u64) {
        let take_excl = amount.min(self.excl_avail());
        let take_float = amount - take_excl;
        self.exclusive_used += take_excl;
        self.floating_used += take_float;
        *floating_used += take_float;
    }

    /// Return freed bytes to the global floating pool first so hot tables
    /// cannot hoard floating credits after checkpoints.
    fn release(&mut self, amount: u64, floating_used: &mut u64) {
        let rel_float = amount.min(self.floating_used);
        self.floating_used -= rel_float;
        *floating_used -= rel_float;
        let rel_excl = (amount - rel_float).min(self.exclusive_used);
        self.exclusive_used -= rel_excl;
    }
}

#[derive(Default, Debug)]
pub(super) struct WriteCreditState {
    enabled: bool,
    config: Option<WriteCreditConfig>,
    exclusive_allocated: u64,
    floating_limit: u64,
    floating_used: u64,
    waiting_bytes: u64,
    next_waiter_id: u64,
    tables: HashMap<TableHistory, TableCredit>,
    rr_order: VecDeque<TableHistory>,
}

impl WriteCreditState {
    pub(super) fn new(config: WriteCreditConfig) -> Self {
        Self {
            enabled: config.total_write_limit > 0,
            floating_limit: config.total_write_limit,
            config: Some(config),
            ..Self::default()
        }
    }

    pub(super) fn float_avail(&self) -> u64 {
        self.floating_limit.saturating_sub(self.floating_used)
    }

    pub(super) fn register_table(&mut self, identity: TableHistory) {
        let Some(cfg) = self.config else {
            return;
        };
        if let Some(existing) = self.tables.get_mut(&identity) {
            existing.closed = false;
            return;
        }
        let remaining_excl = cfg
            .exclusive_pool_limit
            .saturating_sub(self.exclusive_allocated);
        let excl = cfg.exclusive_per_table_cap.min(remaining_excl);
        self.exclusive_allocated += excl;
        self.floating_limit = cfg
            .total_write_limit
            .saturating_sub(self.exclusive_allocated);
        self.tables.insert(
            identity,
            TableCredit {
                exclusive_limit: excl,
                exclusive_used: 0,
                floating_used: 0,
                closed: false,
                waiters: VecDeque::new(),
            },
        );
    }

    pub(super) fn unregister_table(
        &mut self,
        identity: &TableHistory,
        reason: EngineError,
        charges: &mut HashMap<Key, u64>,
    ) {
        if let Some(table) = self.tables.get_mut(identity) {
            table.closed = true;
            while let Some(waiter) = table.waiters.pop_front() {
                self.waiting_bytes = self.waiting_bytes.saturating_sub(waiter.raw_bytes);
                let _ = waiter.grant.send(Err(reason.clone()));
            }
            // Return unused exclusive allowance immediately back to floating pool.
            let unused = table.excl_avail();
            if unused > 0 {
                table.exclusive_limit -= unused;
                self.exclusive_allocated = self.exclusive_allocated.saturating_sub(unused);
                if let Some(cfg) = self.config {
                    self.floating_limit = cfg
                        .total_write_limit
                        .saturating_sub(self.exclusive_allocated);
                }
            }
        }
        self.rr_order.retain(|id| id != identity);
        self.gc_closed_table(identity);
        self.wake_waiters(charges, None, Instant::now());
    }

    fn gc_closed_table(&mut self, identity: &TableHistory) {
        let remove = self.tables.get(identity).is_some_and(|t| {
            t.closed && t.exclusive_used == 0 && t.floating_used == 0 && t.waiters.is_empty()
        });
        if remove
            && let Some(removed) = self.tables.remove(identity)
            && removed.exclusive_limit > 0
        {
            self.exclusive_allocated = self
                .exclusive_allocated
                .saturating_sub(removed.exclusive_limit);
            if let Some(cfg) = self.config {
                self.floating_limit = cfg
                    .total_write_limit
                    .saturating_sub(self.exclusive_allocated);
            }
        }
    }

    fn ensure_table(&mut self, identity: &TableHistory) {
        if self.enabled && !self.tables.contains_key(identity) {
            self.register_table(identity.clone());
        }
    }

    pub(super) fn table_max(&mut self, identity: &TableHistory) -> u64 {
        if !self.enabled {
            return u64::MAX;
        }
        self.ensure_table(identity);
        let excl = self.tables.get(identity).map_or(0, |t| t.exclusive_limit);
        excl.saturating_add(self.floating_limit)
    }

    pub(super) fn table_available(&mut self, identity: &TableHistory) -> u64 {
        if !self.enabled {
            return u64::MAX;
        }
        self.ensure_table(identity);
        let excl = self.tables.get(identity).map_or(0, TableCredit::excl_avail);
        excl.saturating_add(self.float_avail())
    }

    pub(super) fn has_waiters(&self, identity: &TableHistory) -> bool {
        self.tables
            .get(identity)
            .is_some_and(|t| !t.waiters.is_empty())
    }

    pub(super) fn try_charge(
        &mut self,
        identity: &TableHistory,
        amount: u64,
        allow_with_waiters: bool,
    ) -> Result<(), (u64, u64)> {
        if !self.enabled || amount == 0 {
            return Ok(());
        }
        self.ensure_table(identity);
        let float_avail = self.float_avail();
        let floating_limit = self.floating_limit;
        let table = self.tables.get_mut(identity).expect("ensured table");
        let available = table.excl_avail().saturating_add(float_avail);
        let limit = table.exclusive_limit.saturating_add(floating_limit);
        if (!allow_with_waiters && !table.waiters.is_empty()) || amount > available {
            return Err((available, limit));
        }
        table.charge(amount, &mut self.floating_used);
        Ok(())
    }

    pub(super) fn release_bytes(&mut self, identity: &TableHistory, amount: u64) {
        if !self.enabled || amount == 0 {
            return;
        }
        if let Some(table) = self.tables.get_mut(identity) {
            table.release(amount, &mut self.floating_used);
            if table.closed {
                let unused = table.excl_avail();
                if unused > 0 {
                    table.exclusive_limit -= unused;
                    self.exclusive_allocated = self.exclusive_allocated.saturating_sub(unused);
                    if let Some(cfg) = self.config {
                        self.floating_limit = cfg
                            .total_write_limit
                            .saturating_sub(self.exclusive_allocated);
                    }
                }
            }
        }
        self.gc_closed_table(identity);
    }

    pub(super) fn heaviest_floating_table(&self) -> Option<TableHistory> {
        self.tables
            .iter()
            .filter(|(_, t)| !t.closed && t.floating_used > 0)
            .max_by(|(id_a, a), (id_b, b)| {
                a.floating_used
                    .cmp(&b.floating_used)
                    .then_with(|| id_b.table_id.cmp(&id_a.table_id))
            })
            .map(|(id, _)| id.clone())
    }

    pub(super) fn expire_waiters(&mut self, now: Instant) {
        let mut empty_tables = Vec::new();
        for (id, table) in &mut self.tables {
            let before = table.waiters.len();
            table.waiters.retain(|w| {
                if w.deadline <= now {
                    self.waiting_bytes = self.waiting_bytes.saturating_sub(w.raw_bytes);
                    false
                } else {
                    true
                }
            });
            if before > 0 && table.waiters.is_empty() {
                empty_tables.push(id.clone());
            }
        }
        if !empty_tables.is_empty() {
            self.rr_order.retain(|id| !empty_tables.contains(id));
        }
    }

    pub(super) fn enqueue_waiter(
        &mut self,
        identity: &TableHistory,
        credit_needed: u64,
        raw_bytes: u64,
        claims: Vec<Claim>,
        deadline: Instant,
        now: Instant,
    ) -> Result<(u64, GrantReceiver), EngineError> {
        self.expire_waiters(now);
        let limit = self.config.map_or(64 << 20, |cfg| cfg.wait_bytes_limit);
        if self.waiting_bytes.saturating_add(raw_bytes) > limit {
            return Err(EngineError::ResourceExhausted {
                resource: "write backpressure wait bytes",
            });
        }
        self.ensure_table(identity);
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1).max(1);
        let id = self.next_waiter_id;
        let (tx, rx) = oneshot::channel();
        let table = self.tables.get_mut(identity).expect("ensured table");
        let was_empty = table.waiters.is_empty();
        table.waiters.push_back(WriteWaiter {
            id,
            credit_needed,
            raw_bytes,
            claims,
            deadline,
            grant: tx,
        });
        self.waiting_bytes = self.waiting_bytes.saturating_add(raw_bytes);
        if was_empty && !self.rr_order.iter().any(|queued| queued == identity) {
            self.rr_order.push_back(identity.clone());
        }
        Ok((id, rx))
    }

    pub(super) fn cancel_waiter(&mut self, identity: &TableHistory, waiter_id: u64) {
        let mut became_empty = false;
        if let Some(table) = self.tables.get_mut(identity)
            && let Some(pos) = table.waiters.iter().position(|w| w.id == waiter_id)
            && let Some(removed) = table.waiters.remove(pos)
        {
            self.waiting_bytes = self.waiting_bytes.saturating_sub(removed.raw_bytes);
            became_empty = table.waiters.is_empty();
        }
        if became_empty {
            self.rr_order.retain(|id| id != identity);
        }
    }

    /// Two-level wakeup:
    /// 1) Wake front waiters of `released_table` that fit purely in its own `M_exclusive`.
    /// 2) Round-robin across all waiting tables using `excl_avail + float_avail`.
    pub(super) fn wake_waiters(
        &mut self,
        charges: &mut HashMap<Key, u64>,
        released_table: Option<&TableHistory>,
        now: Instant,
    ) {
        if self.rr_order.is_empty() {
            return;
        }
        self.expire_waiters(now);

        // Step A: Own-table exclusive wakeup (never touches floating pool).
        if let Some(tid) = released_table {
            loop {
                let can_grant = self.tables.get(tid).and_then(|table| {
                    let front = table.waiters.front()?;
                    let credit_fits = !self.enabled || front.credit_needed <= table.excl_avail();
                    if credit_fits && claims_fit(charges, &front.claims) {
                        Some(())
                    } else {
                        None
                    }
                });
                if can_grant.is_none() {
                    break;
                }
                let table = self.tables.get_mut(tid).expect("checked table");
                let waiter = table.waiters.pop_front().expect("checked front");
                self.waiting_bytes = self.waiting_bytes.saturating_sub(waiter.raw_bytes);
                apply_claims(charges, &waiter.claims);
                if self.enabled && waiter.credit_needed > 0 {
                    table.charge(waiter.credit_needed, &mut self.floating_used);
                }
                let empty_now = table.waiters.is_empty();
                match waiter.grant.send(Ok(waiter.claims)) {
                    Ok(()) => {
                        if empty_now {
                            self.rr_order.retain(|id| id != tid);
                        }
                    }
                    Err(Ok(returned_claims)) => {
                        undo_claims(charges, &returned_claims);
                        if self.enabled && waiter.credit_needed > 0 {
                            self.release_bytes(tid, waiter.credit_needed);
                        }
                        if empty_now {
                            self.rr_order.retain(|id| id != tid);
                        }
                    }
                    Err(Err(_)) => unreachable!("sent Ok"),
                }
            }
        }

        // Step B: Cross-table round-robin wakeup across exclusive + floating.
        let mut remaining = self.rr_order.len();
        while remaining > 0 {
            let Some(tid) = self.rr_order.pop_front() else {
                break;
            };
            remaining -= 1;
            let float_avail = self.float_avail();
            let Some(table) = self.tables.get_mut(&tid) else {
                continue;
            };
            let Some(front) = table.waiters.front() else {
                continue;
            };
            let credit_fits = !self.enabled
                || front.credit_needed <= table.excl_avail().saturating_add(float_avail);
            if !(credit_fits && claims_fit(charges, &front.claims)) {
                self.rr_order.push_back(tid);
                continue;
            }
            let waiter = table.waiters.pop_front().expect("checked front");
            self.waiting_bytes = self.waiting_bytes.saturating_sub(waiter.raw_bytes);
            apply_claims(charges, &waiter.claims);
            if self.enabled && waiter.credit_needed > 0 {
                table.charge(waiter.credit_needed, &mut self.floating_used);
            }
            let has_more = !table.waiters.is_empty();
            match waiter.grant.send(Ok(waiter.claims)) {
                Ok(()) => {
                    if has_more {
                        self.rr_order.push_back(tid);
                        remaining = self.rr_order.len();
                    }
                }
                Err(Ok(returned_claims)) => {
                    undo_claims(charges, &returned_claims);
                    if self.enabled && waiter.credit_needed > 0 {
                        self.release_bytes(&tid, waiter.credit_needed);
                    }
                    if has_more {
                        self.rr_order.push_front(tid);
                        remaining = self.rr_order.len();
                    }
                }
                Err(Err(_)) => unreachable!("sent Ok"),
            }
        }
    }

    #[cfg(test)]
    pub(super) fn snapshot_for_test(&self, identity: &TableHistory) -> CreditSnapshot {
        let table = self.tables.get(identity);
        CreditSnapshot {
            total_write_limit: self.config.map_or(0, |c| c.total_write_limit),
            exclusive_limit: table.map_or(0, |t| t.exclusive_limit),
            exclusive_used: table.map_or(0, |t| t.exclusive_used),
            floating_limit: self.floating_limit,
            floating_used: self.floating_used,
            table_floating_used: table.map_or(0, |t| t.floating_used),
            waiting_bytes: self.waiting_bytes,
            waiters: table.map_or(0, |t| t.waiters.len()),
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CreditSnapshot {
    pub total_write_limit: u64,
    pub exclusive_limit: u64,
    pub exclusive_used: u64,
    pub floating_limit: u64,
    pub floating_used: u64,
    pub table_floating_used: u64,
    pub waiting_bytes: u64,
    pub waiters: usize,
}

fn claims_fit(charges: &HashMap<Key, u64>, claims: &[Claim]) -> bool {
    claims.iter().all(|claim| {
        let used = charges.get(&claim.key).copied().unwrap_or(0);
        claim.amount <= claim.limit.saturating_sub(used)
    })
}

fn apply_claims(charges: &mut HashMap<Key, u64>, claims: &[Claim]) {
    for claim in claims {
        *charges.entry(claim.key.clone()).or_default() += claim.amount;
    }
}

fn undo_claims(charges: &mut HashMap<Key, u64>, claims: &[Claim]) {
    for claim in claims {
        if claim.amount == 0 {
            continue;
        }
        if let Some(used) = charges.get_mut(&claim.key) {
            *used = used.saturating_sub(claim.amount);
            if *used == 0 {
                charges.remove(&claim.key);
            }
        }
    }
}

/// Outcome of attempting to acquire write capacity under `Ledger`.
pub(crate) enum WriteAdmission {
    Granted(Lease),
    Wait {
        waiter: WriteCreditWaiter,
        heaviest_floating: Option<TableHistory>,
    },
}

/// RAII handle for a queued writer. Dropping before `acquire` finishes removes
/// the queued waiter and immediately returns any race-granted `Lease`.
pub(crate) struct WriteCreditWaiter {
    ledger: Arc<Ledger>,
    identity: TableHistory,
    waiter_id: u64,
    credit_needed: u64,
    timeout: Duration,
    deadline: Instant,
    rx: oneshot::Receiver<Result<Vec<Claim>, EngineError>>,
    settled: bool,
}

impl WriteCreditWaiter {
    pub(crate) async fn acquire(mut self) -> Result<Lease, EngineError> {
        let outcome = time::timeout_at(self.deadline, &mut self.rx).await;
        match outcome {
            Ok(Ok(Ok(claims))) => {
                self.settled = true;
                Ok(Lease::from_reserved(self.ledger.clone(), claims))
            }
            Ok(Ok(Err(error))) => {
                self.settled = true;
                Err(error)
            }
            Ok(Err(_)) | Err(_) => {
                // Remove waiter from queue; if a grant raced right before drop,
                // refund it cleanly outside the lock.
                self.settled = true;
                let available_bytes = {
                    let mut tx = self.ledger.lock();
                    tx.cancel_write_waiter(&self.identity, self.waiter_id);
                    tx.available_write_credit(&self.identity)
                };
                if let Ok(Ok(claims)) = self.rx.try_recv() {
                    drop(Lease::from_reserved(self.ledger.clone(), claims));
                }
                Err(EngineError::AdmissionTimeout {
                    identity: self.identity.clone(),
                    waited: self.timeout,
                    needed_bytes: self.credit_needed,
                    available_bytes,
                })
            }
        }
    }
}

impl Drop for WriteCreditWaiter {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        {
            let mut tx = self.ledger.lock();
            tx.cancel_write_waiter(&self.identity, self.waiter_id);
        }
        if let Ok(Ok(claims)) = self.rx.try_recv() {
            drop(Lease::from_reserved(self.ledger.clone(), claims));
        }
    }
}

impl Transaction<'_> {
    pub(super) fn cancel_write_waiter(&mut self, identity: &TableHistory, id: u64) {
        self.state.write_credit.cancel_waiter(identity, id);
    }

    pub(super) fn available_write_credit(&mut self, identity: &TableHistory) -> u64 {
        self.state.write_credit.table_available(identity)
    }

    pub(super) fn has_write_waiters(&self, identity: &TableHistory) -> bool {
        self.state.write_credit.has_waiters(identity)
    }

    pub(super) fn heaviest_floating_table(&self) -> Option<TableHistory> {
        self.state.write_credit.heaviest_floating_table()
    }

    pub(super) fn try_grant_write(
        &mut self,
        identity: &TableHistory,
        claims: &[Claim],
        credit_needed: u64,
        now: Instant,
    ) -> bool {
        self.state.write_credit.expire_waiters(now);
        if self.has_write_waiters(identity)
            || !self.claims_fit(claims)
            || self
                .state
                .write_credit
                .try_charge(identity, credit_needed, false)
                .is_err()
        {
            return false;
        }
        self.apply_claims(claims);
        true
    }

    pub(super) fn enqueue_write(
        &mut self,
        identity: &TableHistory,
        credit_needed: u64,
        raw_bytes: u64,
        claims: Vec<Claim>,
        deadline: Instant,
        now: Instant,
    ) -> Result<(u64, GrantReceiver), EngineError> {
        self.state.write_credit.enqueue_waiter(
            identity,
            credit_needed,
            raw_bytes,
            claims,
            deadline,
            now,
        )
    }

    pub(super) fn check_write_credit(
        &mut self,
        identity: &TableHistory,
        credit_needed: u64,
        phase: &'static str,
    ) -> Result<u64, EngineError> {
        let table_max = self.state.write_credit.table_max(identity);
        if credit_needed > table_max {
            let available = self.available_write_credit(identity);
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: "write credit",
                    history: Some(identity.clone()),
                    required: credit_needed,
                    available,
                    limit: table_max,
                    phase,
                },
            )));
        }

        Ok(table_max)
    }
}

/// Check static hard limits, try the lock-fast path, or enqueue a waiter with
/// timeout when `timeout > Duration::ZERO`.
pub(crate) fn admit_write(
    ledger: &Arc<Ledger>,
    identity: &TableHistory,
    claims: Vec<Claim>,
    raw_bytes: u64,
    timeout: Duration,
    phase: &'static str,
) -> Result<WriteAdmission, EngineError> {
    let credit_needed = credit_bytes_for_claims(&claims).map_or(0, |(_, b)| b);
    let mut tx = ledger.lock();

    // Step 1: Validate duplicates and static hard limits (cannot ever succeed by waiting).
    for (index, claim) in claims.iter().enumerate() {
        if claims[..index].iter().any(|c| c.key == claim.key) {
            return Err(EngineError::InvalidInput {
                reason: "duplicate reservation dimension".into(),
            });
        }
        if claim.amount > claim.limit {
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: claim.key.dimension,
                    history: claim.key.history.clone(),
                    required: claim.amount,
                    available: tx.available(claim),
                    limit: claim.limit,
                    phase,
                },
            )));
        }
    }
    let table_max = tx.check_write_credit(identity, credit_needed, phase)?;

    // Step 2: Fast path (no queued waiters on this table and all claims + credits fit).
    let now = Instant::now();
    if tx.try_grant_write(identity, &claims, credit_needed, now) {
        return Ok(WriteAdmission::Granted(Lease::from_reserved(
            ledger.clone(),
            claims,
        )));
    }

    // Step 3: Non-blocking path (`timeout == 0`).
    if timeout.is_zero() {
        for claim in &claims {
            let available = tx.available(claim);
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
        let available = tx.available_write_credit(identity);
        return Err(EngineError::ReservationRejected(Arc::new(
            ResourceRejection {
                dimension: "write credit",
                history: Some(identity.clone()),
                required: credit_needed,
                available,
                limit: table_max,
                phase,
            },
        )));
    }

    // Step 4: Backpressure wait path (`timeout > 0`).
    use crate::common::metrics::Pressure;
    let blocker = if tx.has_write_waiters(identity) {
        Pressure::Fifo
    } else if let Some(c) = claims.iter().find(|c| c.amount > tx.available(c)) {
        match c.key.dimension {
            "accepted requests" => Pressure::AcceptedRequests,
            "accepted bytes" => Pressure::AcceptedBytes,
            RAW_RETAINED => Pressure::Raw,
            Q_RETAINED if c.key.history.is_some() => Pressure::History,
            Q_RETAINED => Pressure::Global,
            _ => Pressure::Credit,
        }
    } else {
        Pressure::Credit
    };
    let deadline = now + timeout;
    let (waiter_id, rx) =
        tx.enqueue_write(identity, credit_needed, raw_bytes, claims, deadline, now)?;
    blocker.add(1);
    let heaviest_floating = tx.heaviest_floating_table();
    drop(tx);
    Ok(WriteAdmission::Wait {
        waiter: WriteCreditWaiter {
            ledger: ledger.clone(),
            identity: identity.clone(),
            waiter_id,
            credit_needed,
            timeout,
            deadline,
            rx,
            settled: false,
        },
        heaviest_floating,
    })
}

pub(crate) fn waiting(ledger: &Ledger, identity: &TableHistory) -> bool {
    ledger.lock().has_write_waiters(identity)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table_id(name: &str) -> TableHistory {
        TableHistory {
            table_id: name.into(),
            history_id: "h1".into(),
        }
    }

    fn raw_claims(id: &TableHistory, bytes: u64, limit: u64) -> Vec<Claim> {
        vec![Claim::history(RAW_RETAINED, id, bytes, limit)]
    }

    #[tokio::test(start_paused = true)]
    async fn waiter_wakes_on_release_and_times_out_cleanly() {
        // 1000 B total -> 200 B exclusive pool (100 B/table for 2 logs), 800 B floating.
        let cfg = WriteCreditConfig::from_limits(1000, 2, 500);
        let ledger = Arc::new(Ledger::with_write_credit(1, cfg));
        let a = table_id("a");
        ledger.register_write_table(a.clone());

        // Consume all 900 B available to table A (100 exclusive + 800 floating).
        let holder = match admit_write(
            &ledger,
            &a,
            raw_claims(&a, 900, 1000),
            100,
            Duration::ZERO,
            "test",
        )
        .unwrap()
        {
            WriteAdmission::Granted(lease) => lease,
            WriteAdmission::Wait { .. } => panic!("expected immediate grant"),
        };

        // Timeout case: waiter with 2s timeout expires cleanly and zeros waiting_bytes.
        let waiter = match admit_write(
            &ledger,
            &a,
            raw_claims(&a, 200, 1000),
            120,
            Duration::from_secs(2),
            "test",
        )
        .unwrap()
        {
            WriteAdmission::Wait { waiter, .. } => waiter,
            WriteAdmission::Granted(_) => panic!("expected wait"),
        };
        assert_eq!(ledger.write_credit_snapshot(&a).waiting_bytes, 120);
        let task = tokio::spawn(waiter.acquire());
        time::advance(Duration::from_secs(2)).await;
        let err = task.await.unwrap().unwrap_err();
        assert!(matches!(
            err,
            EngineError::AdmissionTimeout {
                needed_bytes: 200,
                ..
            }
        ));
        assert_eq!(ledger.write_credit_snapshot(&a).waiting_bytes, 0);
        assert_eq!(ledger.write_credit_snapshot(&a).waiters, 0);

        // Wakeup case: waiter with 5s timeout wakes when holder drops at t = 1s.
        let waiter = match admit_write(
            &ledger,
            &a,
            raw_claims(&a, 200, 1000),
            120,
            Duration::from_secs(5),
            "test",
        )
        .unwrap()
        {
            WriteAdmission::Wait { waiter, .. } => waiter,
            WriteAdmission::Granted(_) => panic!("expected wait"),
        };
        let task = tokio::spawn(waiter.acquire());
        time::advance(Duration::from_secs(1)).await;
        drop(holder);
        let lease = task.await.unwrap().unwrap();
        assert_eq!(ledger.write_credit_snapshot(&a).waiting_bytes, 0);
        drop(lease);
        let snap = ledger.write_credit_snapshot(&a);
        assert_eq!((snap.exclusive_used, snap.floating_used), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_safety_and_wait_cap_and_multi_table_fairness() {
        // 1000 B total, 2 tables => exclusive_per_table = 100 B each, floating = 800 B, W_wait = 250 B.
        let cfg = WriteCreditConfig::from_limits(1000, 2, 250);
        let ledger = Arc::new(Ledger::with_write_credit(1, cfg));
        let a = table_id("a");
        let b = table_id("b");
        ledger.register_write_table(a.clone());
        ledger.register_write_table(b.clone());

        // Table A borrows all 800 B floating + its 100 B exclusive = 900 B.
        let hold_a = match admit_write(
            &ledger,
            &a,
            raw_claims(&a, 900, 1000),
            100,
            Duration::ZERO,
            "test",
        )
        .unwrap()
        {
            WriteAdmission::Granted(lease) => lease,
            WriteAdmission::Wait { .. } => panic!("expected immediate grant for A"),
        };
        assert_eq!(ledger.lock().heaviest_floating_table(), Some(a.clone()));

        // Table B STILL succeeds immediately using its own 100 B M_exclusive!
        let hold_b = match admit_write(
            &ledger,
            &b,
            raw_claims(&b, 100, 1000),
            50,
            Duration::ZERO,
            "test",
        )
        .unwrap()
        {
            WriteAdmission::Granted(lease) => lease,
            WriteAdmission::Wait { .. } => panic!("table B must use its M_exclusive immediately"),
        };

        // Now queue one waiter on A (150 B raw) and one waiter on B (100 B raw) => total 250 B == W_wait.
        let wait_a = match admit_write(
            &ledger,
            &a,
            raw_claims(&a, 200, 1000),
            150,
            Duration::from_secs(5),
            "test",
        )
        .unwrap()
        {
            WriteAdmission::Wait {
                waiter,
                heaviest_floating,
            } => {
                assert_eq!(heaviest_floating, Some(a.clone()));
                waiter
            }
            WriteAdmission::Granted(_) => panic!("expected A to wait"),
        };
        let wait_b = match admit_write(
            &ledger,
            &b,
            raw_claims(&b, 200, 1000),
            100,
            Duration::from_secs(5),
            "test",
        )
        .unwrap()
        {
            WriteAdmission::Wait { waiter, .. } => waiter,
            WriteAdmission::Granted(_) => panic!("expected B to wait"),
        };

        // W_wait overflow must fast-reject in 0 ms.
        let overflow = admit_write(
            &ledger,
            &b,
            raw_claims(&b, 50, 1000),
            1,
            Duration::from_secs(5),
            "test",
        );
        assert!(matches!(
            overflow,
            Err(EngineError::ResourceExhausted {
                resource: "write backpressure wait bytes"
            })
        ));

        // Cancel wait_a (dropping waiter before acquire) -> immediately frees 150 B of W_wait.
        drop(wait_a);
        assert_eq!(ledger.write_credit_snapshot(&a).waiting_bytes, 100);
        assert_eq!(ledger.write_credit_snapshot(&a).waiters, 0);

        // Queue another waiter on A, then drop hold_a: both B (earlier in RR) and A must wake cleanly!
        let wait_a2 = match admit_write(
            &ledger,
            &a,
            raw_claims(&a, 200, 1000),
            50,
            Duration::from_secs(5),
            "test",
        )
        .unwrap()
        {
            WriteAdmission::Wait { waiter, .. } => waiter,
            WriteAdmission::Granted(_) => panic!("expected A2 to wait"),
        };

        // Drop hold_a BEFORE dropping wait_b -> wait_b receives a race grant via oneshot!
        // Dropping wait_b without calling acquire() must refund its grant cleanly!
        drop(hold_a);
        drop(wait_b);
        let lease_a2 = wait_a2.acquire().await.unwrap();
        drop((hold_b, lease_a2));

        let snap_a = ledger.write_credit_snapshot(&a);
        let snap_b = ledger.write_credit_snapshot(&b);
        assert_eq!(
            (
                snap_a.exclusive_used,
                snap_a.floating_used,
                snap_a.waiting_bytes
            ),
            (0, 0, 0)
        );
        assert_eq!(
            (
                snap_b.exclusive_used,
                snap_b.floating_used,
                snap_b.waiting_bytes
            ),
            (0, 0, 0)
        );
    }
}
