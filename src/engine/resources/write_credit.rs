//! Process-wide credit-based write backpressure pool (exclusive + floating credits).
//!
//! All state lives under `Ledger`'s `std::sync::Mutex` (LockRank 0).
//! Waiting writers block asynchronously outside the mutex with a bounded
//! raw-byte waiter cap (`W_wait`) and RAII cancellation safety.
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Notify, oneshot};
use tokio::time::{self, Instant};

use super::{Claim, Key, Lease, Ledger, Transaction};
use crate::common::identity::TableHistory;
use crate::domain::error::{EngineError, ResourceRejection};

mod demand;
pub(crate) use demand::{Borrower, CreditDemand};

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

#[derive(Clone, Copy)]
pub(super) enum WaitKind {
    Admission(u64),
    // The commit owner already holds the accepted request and byte leases.
    Growth { limit: u64 },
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

#[derive(Debug, Default)]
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

    fn available(&self, floating: u64, headroom: u64) -> u64 {
        (self.excl_avail() + floating).min(headroom)
    }

    fn charge(&mut self, amount: u64, usage: &mut Usage) {
        let take_excl = amount.min(self.excl_avail());
        let take_float = amount - take_excl;
        self.exclusive_used += take_excl;
        self.floating_used += take_float;
        usage.floating += take_float;
        usage.total += amount;
    }

    /// Return freed bytes to the global floating pool first so hot tables
    /// cannot hoard floating credits after checkpoints.
    fn release(&mut self, amount: u64, usage: &mut Usage) {
        let rel_float = amount.min(self.floating_used);
        self.floating_used -= rel_float;
        usage.floating -= rel_float;
        usage.total -= amount;
        self.exclusive_used -= amount - rel_float;
    }
}

#[derive(Default, Debug)]
struct Usage {
    floating: u64,
    total: u64,
}

#[derive(Default, Debug)]
pub(super) struct WriteCreditState {
    #[cfg(test)]
    clock: Option<tokio::sync::watch::Sender<Instant>>,
    enabled: bool,
    config: Option<WriteCreditConfig>,
    exclusive_allocated: u64,
    floating_limit: u64,
    usage: Usage,
    waiting_bytes: u64,
    next_waiter_id: u64,
    demand_generation: u64,
    changed: Arc<Notify>,
    tables: HashMap<TableHistory, TableCredit>,
    rr_order: VecDeque<TableHistory>,
}

enum Front {
    Empty,
    Blocked,
    Delivered,
    Refunded,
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

    fn now(&self) -> Instant {
        #[cfg(test)]
        if let Some(clock) = &self.clock {
            return *clock.borrow();
        }
        Instant::now()
    }

    fn deadline(&self, timeout: Duration) -> CreditDeadline {
        CreditDeadline {
            at: self.now() + timeout,
            #[cfg(test)]
            clock: self.clock.as_ref().map(|c| c.subscribe()),
        }
    }

    fn float_avail(&self) -> u64 {
        self.floating_limit.saturating_sub(self.usage.floating)
    }

    pub(super) fn register_table(&mut self, identity: TableHistory) {
        let Some(cfg) = self.config else {
            return;
        };
        let table = self.tables.entry(identity).or_default();
        table.closed = false;
        let extra = (cfg.exclusive_per_table_cap - table.exclusive_limit)
            .min(cfg.exclusive_pool_limit - self.exclusive_allocated);
        table.exclusive_limit += extra;
        self.exclusive_allocated += extra;
        self.floating_limit -= extra;
        if extra != 0 && !self.rr_order.is_empty() {
            self.demand_changed();
        }
    }

    // Registration can reclaim a floor while another history still borrows
    // it. No grant can spend those bytes twice, even on the exclusive pass.
    fn headroom(&self) -> u64 {
        self.config
            .map_or(u64::MAX, |c| c.total_write_limit - self.usage.total)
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
        }
        self.rr_order.retain(|id| id != identity);
        self.gc_closed_table(identity);
        self.wake_waiters(charges, None);
    }

    fn gc_closed_table(&mut self, identity: &TableHistory) {
        let Some(table) = self.tables.get_mut(identity).filter(|t| t.closed) else {
            return;
        };
        // A closed table retains only the exclusive bytes still pinned.
        let unused = table.excl_avail();
        table.exclusive_limit -= unused;
        self.exclusive_allocated -= unused;
        self.floating_limit += unused;
        if table.exclusive_used == 0 && table.floating_used == 0 {
            debug_assert!(table.waiters.is_empty());
            self.tables.remove(identity);
        }
    }

    fn table_available(&self, identity: &TableHistory) -> u64 {
        if !self.enabled {
            return u64::MAX;
        }
        self.tables
            .get(identity)
            .filter(|t| !t.closed)
            .map_or(0, |t| t.available(self.float_avail(), self.headroom()))
    }

    fn has_waiters(&self, identity: &TableHistory) -> bool {
        self.tables
            .get(identity)
            .is_some_and(|t| !t.waiters.is_empty())
    }

    pub(super) fn try_charge(
        &mut self,
        identity: &TableHistory,
        amount: u64,
    ) -> Result<(), (u64, u64)> {
        if !self.enabled || amount == 0 {
            return Ok(());
        }
        let headroom = self.headroom();
        let floating = self.float_avail();
        let Some(table) = self.tables.get_mut(identity) else {
            return Err((0, 0));
        };
        let available = table.available(floating, headroom);
        if amount > available {
            return Err((available, table.exclusive_limit + self.floating_limit));
        }
        table.charge(amount, &mut self.usage);
        Ok(())
    }

    pub(super) fn release_bytes(&mut self, identity: &TableHistory, amount: u64) {
        if !self.enabled || amount == 0 {
            return;
        }
        if let Some(table) = self.tables.get_mut(identity) {
            table.release(amount, &mut self.usage);
        }
        self.gc_closed_table(identity);
    }

    fn expire_waiters(&mut self, charges: &mut HashMap<Key, u64>, now: Instant) {
        if self.prune_expired(now) {
            // Every observer of expiry must reconsider the new FIFO heads
            // before a fresh request can claim the released capacity.
            self.grant_waiters(charges, None);
        }
    }

    fn prune_expired(&mut self, now: Instant) -> bool {
        if self.rr_order.is_empty() {
            return false;
        }
        let mut expired = false;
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
            expired |= before != table.waiters.len();
            if before > 0 && table.waiters.is_empty() {
                empty_tables.push(id.clone());
            }
        }
        if !empty_tables.is_empty() {
            self.rr_order.retain(|id| !empty_tables.contains(id));
        }
        expired
    }

    fn enqueue_waiter(
        &mut self,
        identity: &TableHistory,
        credit_needed: u64,
        kind: WaitKind,
        claims: Vec<Claim>,
        deadline: Instant,
    ) -> Result<(u64, GrantReceiver, bool), EngineError> {
        let raw_bytes = match kind {
            WaitKind::Admission(raw) => raw,
            WaitKind::Growth { .. } => 0,
        };
        let limit = self.config.map_or(64 << 20, |cfg| cfg.wait_bytes_limit);
        if self.waiting_bytes.saturating_add(raw_bytes) > limit {
            return Err(EngineError::ResourceExhausted {
                resource: "write backpressure wait bytes",
            });
        }
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1).max(1);
        let id = self.next_waiter_id;
        let (tx, rx) = oneshot::channel();
        let table = self
            .tables
            .get_mut(identity)
            .filter(|t| !t.closed)
            .ok_or(EngineError::Closed)?;
        let was_empty = table.waiters.is_empty();
        let waiter = WriteWaiter {
            id,
            credit_needed,
            raw_bytes,
            claims,
            deadline,
            grant: tx,
        };
        // An accepted head precedes every request still awaiting admission.
        match kind {
            WaitKind::Admission(_) => table.waiters.push_back(waiter),
            WaitKind::Growth { .. } => table.waiters.push_front(waiter),
        }
        self.waiting_bytes = self.waiting_bytes.saturating_add(raw_bytes);
        if was_empty && !self.rr_order.iter().any(|queued| queued == identity) {
            self.rr_order.push_back(identity.clone());
        }
        self.demand_changed();
        Ok((id, rx, was_empty || matches!(kind, WaitKind::Growth { .. })))
    }

    fn cancel_waiter(
        &mut self,
        identity: &TableHistory,
        waiter_id: u64,
        charges: &mut HashMap<Key, u64>,
    ) {
        let exposed_head;
        if let Some(table) = self.tables.get_mut(identity)
            && let Some(pos) = table.waiters.iter().position(|w| w.id == waiter_id)
            && let Some(removed) = table.waiters.remove(pos)
        {
            self.waiting_bytes = self.waiting_bytes.saturating_sub(removed.raw_bytes);
            exposed_head = pos == 0 && !table.waiters.is_empty();
            if table.waiters.is_empty() {
                self.rr_order.retain(|id| id != identity);
            }
        } else {
            return;
        }
        if exposed_head {
            // A smaller successor may fit without another lease release.
            self.wake_waiters(charges, None);
        } else {
            self.demand_changed();
        }
    }

    /// Two-level wakeup:
    /// 1) Wake front waiters of `released_table` that fit purely in its own `M_exclusive`.
    /// 2) Round-robin across all waiting tables using `excl_avail + float_avail`.
    pub(super) fn wake_waiters(
        &mut self,
        charges: &mut HashMap<Key, u64>,
        released_table: Option<&TableHistory>,
    ) {
        if self.rr_order.is_empty() {
            return;
        }
        self.prune_expired(self.now());
        self.grant_waiters(charges, released_table);
    }

    fn grant_waiters(&mut self, charges: &mut HashMap<Key, u64>, released: Option<&TableHistory>) {
        self.demand_changed();
        // Drain the released table's exclusive floor before sharing the pool.
        if let Some(id) = released.filter(|id| self.has_waiters(id)) {
            loop {
                match self.try_grant_front(charges, id, 0) {
                    Front::Empty => {
                        self.rr_order.retain(|queued| queued != id);
                        break;
                    }
                    Front::Blocked => break,
                    Front::Delivered | Front::Refunded => {}
                }
            }
        }

        let mut remaining = self.rr_order.len();
        while remaining > 0 {
            let id = self.rr_order.pop_front().expect("remaining credit queues");
            remaining -= 1;
            match self.try_grant_front(charges, &id, self.float_avail()) {
                Front::Empty => {}
                Front::Blocked => self.rr_order.push_back(id),
                Front::Delivered => {
                    self.rr_order.push_back(id);
                    remaining = self.rr_order.len();
                }
                Front::Refunded => {
                    self.rr_order.push_front(id);
                    remaining = self.rr_order.len();
                }
            }
        }
    }

    fn try_grant_front(
        &mut self,
        charges: &mut HashMap<Key, u64>,
        id: &TableHistory,
        floating: u64,
    ) -> Front {
        let headroom = self.headroom();
        let Some(table) = self.tables.get_mut(id) else {
            return Front::Empty;
        };
        let Some(front) = table.waiters.front() else {
            return Front::Empty;
        };
        if (self.enabled && front.credit_needed > table.available(floating, headroom))
            || !claims_fit(charges, &front.claims)
        {
            return Front::Blocked;
        }
        let waiter = table.waiters.pop_front().expect("checked front");
        self.waiting_bytes -= waiter.raw_bytes;
        apply_claims(charges, &waiter.claims);
        if self.enabled {
            table.charge(waiter.credit_needed, &mut self.usage);
        }
        let result = match waiter.grant.send(Ok(waiter.claims)) {
            Ok(()) => Front::Delivered,
            Err(Ok(claims)) => {
                undo_claims(charges, &claims);
                if self.enabled {
                    table.release(waiter.credit_needed, &mut self.usage);
                }
                Front::Refunded
            }
            Err(Err(_)) => unreachable!("sent a grant"),
        };
        if table.waiters.is_empty() {
            Front::Empty
        } else {
            result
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
            floating_used: self.usage.floating,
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
    Wait { waiter: WriteCreditWaiter },
}

/// RAII handle for a queued writer. Dropping before `acquire` finishes removes
/// the queued waiter and immediately returns any race-granted `Lease`.
#[must_use]
pub(crate) struct WriteCreditWaiter {
    ledger: Arc<Ledger>,
    identity: TableHistory,
    waiter_id: u64,
    credit_needed: u64,
    timeout: Duration,
    deadline: CreditDeadline,
    rx: GrantReceiver,
    kind: WaitKind,
    settled: bool,
}

pub(crate) fn resize_retained(
    lease: &Lease,
    raw: u64,
    q: u64,
    timeout: Duration,
) -> Result<Option<WriteCreditWaiter>, EngineError> {
    let mut targets = [(RAW_RETAINED, raw), (Q_RETAINED, q)];
    let mut tx = lease.ledger.lock();
    let mut claims = lease.claims.lock().map_err(|_| Lease::poisoned_claims())?;
    let mine = claims.as_mut_slice();
    let waiter = if let Some(short) = tx.reserve_resize(mine, &targets, "decided mutation")? {
        if timeout.is_zero() || raw + q > short.limit {
            return Err(EngineError::ReservationRejected(Arc::new(short)));
        }
        let growth = split_growth(mine, &mut targets, short.required);
        Some(WriteCreditWaiter::enqueue(
            &mut tx,
            &lease.ledger,
            short.history.as_ref().expect("history credit"),
            short.required,
            WaitKind::Growth { limit: short.limit },
            growth,
            timeout,
        )?)
    } else {
        None
    };
    tx.apply_resize(mine, &targets);
    Ok(waiter)
}

/// Transfer existing credit first. Keep the positive net increment out of
/// the resized lease until the grant arrives, including both copies of Q.
fn split_growth(mine: &[Claim], targets: &mut [(&'static str, u64)], required: u64) -> Vec<Claim> {
    let mut remaining = required;
    let mut growth = Vec::new();
    for (dimension, amount) in targets.iter_mut() {
        let mut claims = mine.iter().filter(|c| c.key.dimension == *dimension);
        let first = claims.next().expect("retained reservation");
        let delta = remaining.min(amount.saturating_sub(first.amount));
        if delta != 0 {
            *amount -= delta;
            remaining -= delta;
            growth.extend(std::iter::once(first).chain(claims).map(|c| Claim {
                amount: delta,
                ..c.clone()
            }));
        }
    }
    growth
}

struct CreditDeadline {
    at: Instant,
    #[cfg(test)]
    clock: Option<tokio::sync::watch::Receiver<Instant>>,
}

impl CreditDeadline {
    async fn receive(&mut self, rx: &mut GrantReceiver) -> Option<Result<Vec<Claim>, EngineError>> {
        #[cfg(test)]
        if let Some(clock) = &mut self.clock {
            tokio::select! {
                biased;
                result = rx => return result.ok(),
                _ = clock.wait_for(|now| *now >= self.at) => return None,
            }
        }
        time::timeout_at(self.at, rx).await.ok()?.ok()
    }
}

impl WriteCreditWaiter {
    fn enqueue(
        tx: &mut Transaction<'_>,
        ledger: &Arc<Ledger>,
        identity: &TableHistory,
        credit_needed: u64,
        kind: WaitKind,
        claims: Vec<Claim>,
        timeout: Duration,
    ) -> Result<WriteCreditWaiter, EngineError> {
        let (waiter_id, rx, deadline) =
            tx.queue_write(identity, credit_needed, kind, claims, timeout)?;
        Ok(WriteCreditWaiter {
            ledger: ledger.clone(),
            identity: identity.clone(),
            waiter_id,
            credit_needed,
            timeout,
            deadline,
            rx,
            kind,
            settled: false,
        })
    }

    pub(crate) async fn acquire(mut self) -> Result<Lease, EngineError> {
        match self.deadline.receive(&mut self.rx).await {
            Some(result) => {
                self.settled = true;
                result.map(|claims| Lease::from_reserved(self.ledger.clone(), claims))
            }
            None => {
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
                if let WaitKind::Growth { limit } = self.kind {
                    return Err(EngineError::ReservationRejected(Arc::new(
                        ResourceRejection {
                            dimension: "write credit",
                            history: Some(self.identity.clone()),
                            required: self.credit_needed,
                            available: available_bytes,
                            limit,
                            phase: "decided mutation",
                        },
                    )));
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

pub(super) enum Immediate {
    Granted,
    Blocked { table_limit: u64 },
}

#[cfg(test)]
impl Ledger {
    // All executors on this ledger observe the same admission deadline.
    pub(crate) fn pause_credit_clock(&self) -> tokio::sync::watch::Sender<Instant> {
        let mut tx = self.lock();
        let credit = &mut tx.state.write_credit;
        let (clock, _) = tokio::sync::watch::channel(credit.now());
        credit.clock = Some(clock.clone());
        clock
    }
}

impl Transaction<'_> {
    pub(super) fn try_admission(
        &mut self,
        identity: &TableHistory,
        claims: &[Claim],
        needed: u64,
        phase: &'static str,
    ) -> Result<Immediate, EngineError> {
        let state = &mut *self.state;
        state
            .write_credit
            .try_grant_write(&mut state.charges, identity, claims, needed, phase)
    }

    fn queue_write(
        &mut self,
        identity: &TableHistory,
        credit_needed: u64,
        kind: WaitKind,
        claims: Vec<Claim>,
        timeout: Duration,
    ) -> Result<(u64, GrantReceiver, CreditDeadline), EngineError> {
        use crate::common::metrics::Pressure;
        let blocker = if let Some(c) = claims.iter().find(|c| c.amount > self.available(c)) {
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
        let deadline = self.state.write_credit.deadline(timeout);
        let (waiter_id, rx, first) = self.state.write_credit.enqueue_waiter(
            identity,
            credit_needed,
            kind,
            claims,
            deadline.at,
        )?;
        if first { blocker } else { Pressure::Fifo }.add(1);
        Ok((waiter_id, rx, deadline))
    }

    fn cancel_write_waiter(&mut self, identity: &TableHistory, id: u64) {
        let state = &mut *self.state;
        state
            .write_credit
            .cancel_waiter(identity, id, &mut state.charges);
    }

    pub(super) fn available_write_credit(&self, identity: &TableHistory) -> u64 {
        self.state.write_credit.table_available(identity)
    }
}

impl WriteCreditState {
    // Immediate admission and the queued path use the same accounting for
    // claims. Test FIFO eligibility and charge credit in this transaction.
    fn try_grant_write(
        &mut self,
        charges: &mut HashMap<Key, u64>,
        identity: &TableHistory,
        claims: &[Claim],
        credit_needed: u64,
        phase: &'static str,
    ) -> Result<Immediate, EngineError> {
        let table_limit = self.check_write_credit(identity, credit_needed, phase)?;
        self.expire_waiters(charges, self.now());
        if self.has_waiters(identity)
            || !claims_fit(charges, claims)
            || self.try_charge(identity, credit_needed).is_err()
        {
            return Ok(Immediate::Blocked { table_limit });
        }
        apply_claims(charges, claims);
        Ok(Immediate::Granted)
    }

    fn check_write_credit(
        &self,
        identity: &TableHistory,
        credit_needed: u64,
        phase: &'static str,
    ) -> Result<u64, EngineError> {
        if !self.enabled {
            return Ok(u64::MAX);
        }
        let table = self
            .tables
            .get(identity)
            .filter(|t| !t.closed)
            .ok_or(EngineError::Closed)?;
        let table_max = table.exclusive_limit + self.floating_limit;
        if credit_needed > table_max {
            let available = self.table_available(identity);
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
    let Immediate::Blocked {
        table_limit: table_max,
    } = tx.try_admission(identity, &claims, credit_needed, phase)?
    else {
        return Ok(WriteAdmission::Granted(Lease::from_reserved(
            ledger.clone(),
            claims,
        )));
    };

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
    let waiter = WriteCreditWaiter::enqueue(
        &mut tx,
        ledger,
        identity,
        credit_needed,
        WaitKind::Admission(raw_bytes),
        claims,
        timeout,
    )?;
    Ok(WriteAdmission::Wait { waiter })
}

#[cfg(test)]
mod tests;
